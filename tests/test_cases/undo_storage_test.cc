#include <cstring>
#include <sstream>
#include "storage/row_unlock_log.h"
#include "storage/row_update_log.h"
#include "common/fatal_checks.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <thread>
#include <iostream>
#include <sys/resource.h>
#include <sys/wait.h>
#include <brpc/server.h>
#include <brpc/controller.h>
#include "bufferpool.h"
#include "undo/config.h"
#include "undo/manager.h"
#include <limits>
#include "undo/redo.h"
#include "mvcc/row.h"
#include "storage/storage_rpc.h"
#include "storage/log_manager.h"
#include "workload/tpcc/tpcc_db.h"
#include "workload/smallbank/smallbank_db.h"
#include "workload/ycsb/ycsb_db.h"
namespace undo {
// Advance an unused test allocator without materializing millions of old pages.
struct ManagerAddressLimitTest {
    static void LeaveOnePage(Manager& manager) {
        CHECK(manager.AllocatedPages() == 0);
        manager.next_page_ = manager.addressable_pages_ - 1;
    }
};
}  // namespace undo
using namespace std::chrono_literals;
namespace {
const std::string epoch(16, 'u');
const mvcc::TxnId txn{0, 1};
const undo::PageKey key{undo::PageKind::Undo, epoch, 0, 1, 1};
const undo::RowId rid{0, 1, 0, 42};
std::string Encode(const LogRecord& record) {
    std::string bytes(record.log_tot_len_, '\0');
    record.serialize(bytes.data());
    return bytes;
}
undo::RowImage Old(size_t size = 664, char fill = 'a') {
    return {rid, {{}, true, false}, {}, std::string(size, fill)};
}
void Death(const std::function<void()>& fn) {
    const pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0) {
        rlimit lim{0, 0};
        setrlimit(RLIMIT_CORE, &lim);
        fn();
        _exit(0);
    }
    int status = 0;
    const auto waited = waitpid(pid, &status, 0);
    CHECK(waited == pid && WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
}
void CheckUndoFlush() {
    using namespace std::chrono_literals;
    auto until = [](auto ready) {
        const auto end = std::chrono::steady_clock::now() + 5s;
        while (!ready()) {
            CHECK(std::chrono::steady_clock::now() < end);
            std::this_thread::sleep_for(1ms);
        }
    };
    // Deliberately block the first sync to race it against a re-dirty and Drain.
    std::promise<int> entered;
    std::promise<void> release;
    auto resume = release.get_future();
    std::atomic<int> calls{0};
    storage::PageFlusher flusher({3 * PAGE_SIZE, 30s}, [&](int fd) {
        if (++calls == 1) {
            entered.set_value(fd);
            resume.wait();
        }
    });
    flusher.Mark(10, 0);
    flusher.Mark(10, 0);
    flusher.Mark(11, 63);
    CHECK(flusher.Stats().pending_bytes == 2 * PAGE_SIZE);
    auto started = entered.get_future();
    flusher.Mark(11, UINT32_MAX);
    CHECK(started.wait_for(5s) == std::future_status::ready);
    CHECK(started.get() == 11);
    flusher.Mark(11, 63);
    CHECK(flusher.Stats().inflight_bytes == 2 * PAGE_SIZE);
    CHECK(flusher.Stats().pending_bytes == 2 * PAGE_SIZE);
    auto drain = std::async(std::launch::async, [&] { flusher.SyncAll({10, 11}); });
    CHECK(drain.wait_for(10ms) == std::future_status::timeout);
    release.set_value();
    drain.get();
    CHECK(calls == 3 && !flusher.Stats().pending_bytes);
    CHECK(flusher.Stats().size_calls == 1 && flusher.Stats().submitted_bytes == 2 * PAGE_SIZE);
    flusher.Stop();
    flusher.Stop();
    std::atomic<int> last{-1};
    storage::PageFlusher timed({16 * PAGE_SIZE, 25ms}, [&](int fd) { last = fd; });
    timed.Mark(3, 64);
    until([&] { return timed.Stats().age_calls == 1; });
    CHECK(last == 3 && timed.Stats().pending_bytes == 0);
    // A partial generation survives a snapshot stop. No implicit full drain.
    storage::PageFlusher snapshot({16 * PAGE_SIZE, 30s}, [&](int) { CHECK(false); });
    snapshot.Mark(4, 42);
    snapshot.Stop();
    CHECK(snapshot.Stats().pending_bytes == PAGE_SIZE);
    // Both classes may reach the threshold while one file is in flight.
    // The shared worker must give the other class the next turn.
    std::promise<void> busy, finish;
    auto second = finish.get_future();
    std::vector<int> order;
    storage::PageFlusher shared({PAGE_SIZE, 30s, 2 * PAGE_SIZE}, [&](int fd) {
        order.push_back(fd);
        if (order.size() == 1) {
            busy.set_value();
            second.wait();
        }
    });
    shared.Mark(5, 0);
    CHECK(busy.get_future().wait_for(5s) == std::future_status::ready);
    shared.Mark(6, 1);
    shared.Mark(7, 1, storage::PageKind::Data);
    shared.Mark(7, 1, storage::PageKind::Data);
    CHECK(shared.Stats(storage::PageKind::Data).pending_bytes == PAGE_SIZE);
    shared.Mark(7, 2, storage::PageKind::Data);
    finish.set_value();
    until([&] { return shared.Stats().size_calls == 2 &&
                       shared.Stats(storage::PageKind::Data).size_calls == 1; });
    shared.Stop();
    CHECK((order == std::vector<int>{5, 7, 6}));
    std::cout << "PASS undo background sync threshold, bitmap, concurrent write, drain, age and stop\n";
}
void CheckDeltaChain() {
    auto original = Old(256, '\0');
    undo::Record full{1, {}, original};
    std::string legacy(8 + undo::kRefBytes, '\0');
    legacy[0] = 1;
    legacy += undo::EncodeRow(original);
    const auto compact = undo::EncodeRecord(full);
    CHECK(compact.size() + 111 == legacy.size());
    CHECK(undo::EncodeRecord(undo::DecodeRecord(legacy)) == legacy);
    CHECK(undo::EncodeRecord(undo::DecodeRecord(compact)) == compact);
    const undo::Ref nonempty{key, 0, 1, 2};
    for (const bool txn_ref : {false, true}) {
        for (const bool row_ref : {false, true}) {
            auto r = full;
            if (txn_ref) { r.sequence = 2; r.previous_txn = nonempty; }
            if (row_ref) r.old.previous = nonempty;
            const auto bytes = undo::EncodeRecord(r);
            CHECK(undo::EncodedRecordSize(r) == bytes.size());
            const auto decoded = undo::DecodeRecord(bytes);
            CHECK(decoded.previous_txn == r.previous_txn && decoded.old.previous == r.old.previous);
            r.fixed_refs_on_disk = true;
            CHECK(undo::EncodedRecordSize(r) == undo::EncodeRecord(r).size());
            CHECK(undo::EncodeRecord(r).size() - bytes.size() ==
                  (txn_ref && row_ref ? 0 : (!txn_ref + !row_ref) * undo::kRefBytes - 1));
        }
    }
    Death([&] { auto bad = compact; bad[8] = char(0x83); undo::DecodeRecord(bad); });
    auto page = undo::Initialize(key, txn, 1);
    auto next = original;
    for (uint32_t i = 0; i < 3; ++i) {
        undo::Record record{i + 1, next.previous, next};
        if (i == 0) next.value.assign(next.value.size(), 'x');
        if (i == 1) { next.value[20] = '\0'; next.value[29] = 'z'; }
        if (i == 2) next.version.deleted = true;
        record.CompactFor(next.value);
        CHECK(undo::EncodedRecordSize(record) == undo::EncodeRecord(record).size());
        CHECK(bool(record.delta) == (i != 0));
        if (i == 1) CHECK(record.old.value.size() == 10 && record.delta->offset == 20);
        if (i == 2) CHECK(record.old.value.empty());
        undo::Redo append(undo::Operation::Append, key, txn, i + 1, i, record);
        append.lsn_ = i + 2;
        auto wal = Encode(append);
        undo::Redo replay;
        replay.Decode(wal.data(), wal.size());
        const auto start = undo::Inspect(page).used + undo::kEntryBytes;
        auto relocated = page;
        replay.Apply(relocated, true);  // cached tail must work at a different address
        replay.Apply(page, true);
        CHECK(page == relocated);
        const auto wire = undo::EncodeRecord(record);
        CHECK(undo::Inspect(page).used == start + wire.size());
        CHECK(std::memcmp(page.data() + start, wire.data(), wire.size()) == 0);
        replay.Apply(page, true);
        next.previous = {key, i, 1, i + 2};
        next.version.creator = txn;
        next.version.initial = false;
    }
    Death([&] {
        undo::Inspect(page);
        // A changed non-tail slot must invalidate the parsed header cache.
        page[undo::kPageHeaderBytes + 12] ^= 1;
        undo::Inspect(page);
    });
    auto top = undo::Read(page, next.previous, rid);
    Death([&] { auto bad = next; bad.value.front() ^= 1; top.RestorePrevious(bad, next.previous); });
    Death([&] { auto bad = next; ++bad.id.key; top.RestorePrevious(bad, next.previous); });
    Death([&] { top.RestorePrevious(next, {key, 0, 1, 2}); });
    auto encoded = undo::EncodeRecord(top);
    Death([&] { encoded[8 + undo::kRefBytes + 8] = char(255);
                encoded[8 + undo::kRefBytes + 9] = char(255); undo::DecodeRecord(encoded); });
    Death([&] { encoded.pop_back(); undo::DecodeRecord(encoded); });
    for (int i = 2; i >= 0; --i) {
        const auto record = undo::Read(page, next.previous, rid);
        next = record.RestorePrevious(next, next.previous);
        CHECK(!next.version.deleted);
        if (i == 2) CHECK(next.value[20] == '\0' && next.value[29] == 'z');
        if (i == 1) CHECK(next.value == std::string(256, 'x'));
    }
    CHECK(undo::EncodeRow(next) == undo::EncodeRow(original));
    CHECK(!full.CompactFor("short"));
    CHECK(undo::EncodeRecord(full) == compact);
}
void CheckFormats() {
    static_assert(sizeof(DataItem) == 72 + sizeof(mvcc::RowFields));
    for (size_t size :
         {sizeof(tpcc_warehouse_val_t), sizeof(tpcc_district_val_t), sizeof(tpcc_customer_val_t),
          sizeof(tpcc_customer_index_val_t), sizeof(tpcc_history_val_t), sizeof(tpcc_new_order_val_t),
          sizeof(tpcc_order_val_t), sizeof(tpcc_order_index_val_t), sizeof(tpcc_order_line_val_t),
          sizeof(tpcc_item_val_t), sizeof(tpcc_stock_val_t), sizeof(smallbank_savings_val_t),
          sizeof(smallbank_checking_val_t), sizeof(ycsb_user_table_val)})
        CHECK(size <= undo::kMaxValueBytes);
    CHECK(undo::BufferSize(JsonConfig::load("{}", "test")) * uint64_t(PAGE_SIZE) == 5ULL * 1024 * 1024 * 1024);
    CHECK(undo::BufferSize(JsonConfig::load("{\"undo_buffer_pool_size_pages\":1}", "test")) == 1);
    undo::Record full{1, {}, Old(undo::kMaxValueBytes)};
    auto page = undo::Initialize(key, txn, 1);
    // The reserved tail is untouched on new pages and ignored on historical pages.
    CHECK(std::all_of(page.end() - undo::kReservedTailBytes, page.end(), [](char c) { return c == 0; }));
    auto legacy = page;
    legacy.back() = 'x';
    CHECK(undo::Inspect(legacy).count == 0);
    CHECK(undo::Fits(page, full));
    undo::Append(page, 0, full, 1, 2);
    CHECK(!undo::Fits(page, full));
    CHECK(std::all_of(page.end() - undo::kReservedTailBytes, page.end(), [](char c) { return c == 0; }));
    const undo::Ref ref{key, 0, 1, 2};
    CHECK(undo::Read(page, ref, rid).old.value.size() == undo::kMaxValueBytes);
    std::array<char, undo::kRefBytes> history;
    for (const auto& target : {ref, undo::Ref{}}) {
        history.fill('x');
        undo::EncodeRefTo(target, history);
        CHECK(std::string(history.data(), history.size()) == undo::EncodeRef(target));
    }
    // A changed value no longer trips a page hash. Entry structure and WAL are still checked.
    auto changed = page;
    changed[undo::Inspect(page).used - 1] ^= 1;
    CHECK(undo::Read(changed, ref, rid).old.value != full.old.value);
    undo::Seal(page, 2, 3);
    CHECK(undo::Read(page, ref, rid).old.value == full.old.value);
    undo::Redo original(undo::Operation::Append, key, txn, 1, 0, full);
    original.lsn_ = 2;
    auto bytes = Encode(original);
    undo::Redo copy;
    copy.Decode(bytes.data(), bytes.size());
    copy.Apply(page, true);
    Death([&] {
        auto bad = ref;
        bad.generation = 2;
        undo::Read(page, bad, rid);
    });
    Death([&] {
        auto bad = ref;
        bad.page.generation = 2;
        undo::Read(page, bad, rid);
    });
    Death([&] {
        auto bad = ref;
        bad.page.kind = undo::PageKind(2);
        undo::Read(page, bad, rid);
    });
    Death([&] {
        auto bad = rid;
        ++bad.key;
        undo::Read(page, ref, bad);
    });
    Death([&] {
        auto bad = ref;
        bad.slot = 1;
        undo::Read(page, bad, rid);
    });
    Death([&] {
        auto bad = ref;
        bad.lsn = 1;
        undo::Read(page, bad, rid);
    });
    Death([&] { undo::EncodeRow(Old(undo::kMaxValueBytes + 1)); });
    Death([&] { undo::Append(page, 1, full, 3, 4); });
    Death([&] {
        auto wrong = original;
        wrong.record.old.value[0] = 'z';
        wrong.Apply(page, true);
    });
    Death([&] {
        auto bad = bytes;
        bad.back() ^= 1;
        copy.Decode(bad.data(), bad.size());
    });
    Death([&] { copy.Decode(bytes.data(), bytes.size() - 1); });
    Death([&] {
        auto bad = page;
        bad[undo::kPageHeaderBytes + 4] = 0;
        undo::Inspect(bad);
    });
    Death([&] {
        auto bad = page;
        bad[undo::kPageHeaderBytes] = char(0xff);
        bad[undo::kPageHeaderBytes + 1] = char(0xff);
        undo::Inspect(bad);
    });
    Death([&] { undo::BufferSize(JsonConfig::load("{\"undo_buffer_pool_size_pages\":0}", "test")); });
    Death([&] {
        auto invalid = Old();
        invalid.id.page = 0;
        undo::EncodeRow(invalid);
    });
    std::cout << "PASS format: full 3750-byte value, all workload values, identity/bounds/completion; "
                 "death checks\n";
}
struct Scratch {
    std::filesystem::path previous = std::filesystem::current_path();
    std::string path;
    Scratch() {
        char name[] = "/tmp/undo-p2-test-XXXXXX";
        auto p = mkdtemp(name);
        CHECK(p);
        path = p;
        std::filesystem::current_path(path);
    }
    ~Scratch() {
        std::filesystem::current_path(previous);
        std::filesystem::remove_all(path);
    }
};
void CheckMainLayout() {
    Scratch scratch;
    DiskManager disk;
    StorageBufferPoolManager buffer(32, &disk);
    RmManager manager(&disk, &buffer);
    for (const size_t size :
         {sizeof(ycsb_user_table_val), sizeof(smallbank_savings_val_t), sizeof(tpcc_customer_val_t)}) {
        const std::string table = "layout_" + std::to_string(size);
        manager.create_file(table, sizeof(DataItem) + size);
        auto file = manager.open_file(table);
        const auto header = file->get_file_hdr();
        CHECK(header.format_ == RmFileHdr{}.format_ && header.num_records_per_page_ > 0);
        CHECK(sizeof(RmPageHdr) + header.bitmap_size_ +
                  header.num_records_per_page_ * (header.record_size_ + sizeof(itemkey_t)) <=
              PAGE_SIZE);
        DataItem item(0, size);
        memset(item.value, 'L', size);
        std::string bytes(item.GetSerializeSize(), '\0');
        item.Serialize(bytes.data());
        CHECK(*reinterpret_cast<uint8_t**>(bytes.data() + offsetof(DataItem, value)) == nullptr);
        Rid last{};
        for (int n = 0; n <= header.num_records_per_page_; ++n)
            last = file->insert_record(100 + n, bytes.data(), nullptr);
        CHECK(last.page_no_ == 2 && last.slot_no_ == 0);
        manager.close_file(file.get());
        const int fd = disk.open_file(table);
        undo::PageBytes page{};
        disk.read_page(fd, 1, page.data(), PAGE_SIZE);
        const undo::RowId id{0, 1, uint32_t(header.num_records_per_page_ - 1),
                             uint64_t(100 + header.num_records_per_page_ - 1)};
        auto row = mvcc::CopyRow(page.data(), header, id);
        CHECK(row.version.initial && row.previous.empty());
        CHECK(row.value == std::string(size, 'L'));
        auto* raw = mvcc::RowAt(page.data(), header, id);
        CHECK(undo::EncodeRow(mvcc::CopyRow(*raw, id)) == undo::EncodeRow(row));
        raw->lock = EXCLUSIVE_LOCKED;
        raw->timeStamp = 99;
        CHECK(undo::EncodeRow(mvcc::CopyRow(page.data(), header, id)) == undo::EncodeRow(row));
        row.version = {txn, false, true};
        row.previous = {key, 0, 1, 2};
        mvcc::InstallRow(*raw, row);
        CHECK(raw->lock == EXCLUSIVE_LOCKED && raw->timeStamp == 99);
        CHECK(undo::EncodeRow(mvcc::CopyRow(page.data(), header, id)) == undo::EncodeRow(row));
        // Older MVC3 pages may carry a timestamp from a previous version.
        raw->commitTimeStamp = 500;
        CHECK(!mvcc::CopyRow(page.data(), header, id).version.commit_hint);
        raw->mvcc.has_creator_stamp = 1;
        row = mvcc::CopyRow(page.data(), header, id);
        CHECK(row.version.commit_hint == 500);
        CHECK(!undo::DecodeRow(undo::EncodeRow(row)).version.commit_hint);
        mvcc::InstallRow(*raw, row);
        CHECK(!mvcc::CopyRow(page.data(), header, id).version.commit_hint);
        DataItem copied;
        mvcc::CopyToItem(copied, row);
        CHECK(!copied.valid && copied.mvcc.creator_local == txn.local);
        CHECK(mvcc::RowImageFromItem(copied, id).version.commit_hint == 500);
        auto* buffer = copied.value;
        copied.lock = EXCLUSIVE_LOCKED;
        copied.timeStamp = 99;
        copied.version = 3;
        row.version.commit_hint = 0;
        mvcc::SetPrivateRowHeader(copied, row);
        CHECK(copied.value == buffer && copied.lock == UNLOCKED && !copied.timeStamp && !copied.version);
        CHECK(!copied.commitTimeStamp && !copied.mvcc.has_creator_stamp);
        row.value.front() = 'M';
        mvcc::CopyToItem(copied, row);
        CHECK(copied.value == buffer && mvcc::RowImageFromItem(copied, id).value == row.value);
        row.value.pop_back();
        mvcc::CopyToItem(copied, row);
        CHECK(mvcc::RowImageFromItem(copied, id).value == row.value);
        Death([&] {
            raw->mvcc.creator_local = 0;
            mvcc::CopyRow(page.data(), header, id);
        });
        Death([&] {
            auto bad = id;
            ++bad.key;
            mvcc::CopyRow(page.data(), header, bad);
        });
        Death([&] {
            auto bad = header;
            bad.format_ = 0;
            mvcc::CopyRow(page.data(), bad, id);
        });
        Death([&] {
            raw->mvcc.format = 0;
            mvcc::CopyRow(page.data(), header, id);
        });
        disk.close_file(fd);
    }
    std::cout << "PASS MVC3 layout: real loader page boundary, max workload row, copy/serialize, creator "
                 "distinct from owner, invalid rows rejected\n";
}
class Server {
public:
    brpc::Server server;
    explicit Server(google::protobuf::Service& service) {
        int rc = server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE);
        CHECK(rc == 0);
        rc = server.Start("127.0.0.1:0", nullptr);
        CHECK(rc == 0);
    }
    ~Server() {
        server.Stop(0);
        server.Join();
    }
    std::string Address() { return "127.0.0.1:" + std::to_string(server.listen_address().port); }
};
void CheckReferenceReplay(bool main_first = false, bool legacy = false, bool wrong_successor = false,
                          storage::FlushOptions options = {}) {
    Scratch scratch;
    if (legacy) {
        for (int writer : {0, 1}) {
            const int fd = open(LogReplay::LogFilePath(writer).c_str(), O_CREAT | O_EXCL | O_RDWR, 0644);
            CHECK(fd >= 0);
            close(fd);
        }
    }
    DiskManager disk;
    const std::string table = "undo_ref_test";
    disk.create_file(table);
    const int fd = disk.open_file(table);
    const auto initial = Old(128);
    RmFileHdr file{};
    file.record_size_ = sizeof(DataItem) + initial.value.size();
    file.num_pages_ = 2;
    file.num_records_per_page_ = 1;
    file.bitmap_size_ = 1;
    undo::PageBytes page0{}, page1{};
    memcpy(page0.data() + OFFSET_FILE_HDR, &file, sizeof(file));
    RmPageHdr hdr{};
    hdr.num_records_ = 1;
    memcpy(page1.data(), &hdr, sizeof(hdr));
    const size_t offset = sizeof(RmPageHdr) + 1;
    Bitmap::set(page1.data() + sizeof(RmPageHdr), 0);
    memcpy(page1.data() + offset, &rid.key, sizeof(rid.key));
    DataItem item(0, initial.value.size());
    memcpy(item.value, initial.value.data(), initial.value.size());
    item.Serialize(page1.data() + offset + sizeof(rid.key));
    CHECK(undo::EncodeRow(mvcc::CopyRow(page1.data(), file, rid)) == undo::EncodeRow(initial));
    disk.write_page(fd, 0, page0.data(), PAGE_SIZE);
    disk.write_page(fd, 1, page1.data(), PAGE_SIZE);
    undo::Redo init(undo::Operation::Initialize, key, txn, 0);
    init.lsn_ = 1;
    undo::Record record{1, {}, initial};
    undo::Ref ref{key, 0, 1, 2};
    auto current = initial;
    current.previous = ref;
    current.version = {txn, false, false};
    current.value.replace(4, 4, "new!");
    record.fixed_refs_on_disk = legacy;
    if (!legacy) {
        record.CompactFor(current.value);
        CHECK(record.delta);
    }
    undo::Redo append(undo::Operation::Append, key, txn, 1, 0, record);
    append.lsn_ = 2;
    if (wrong_successor) current.value.back() ^= 1;
    auto next = page1;
    mvcc::InstallRow(*mvcc::RowAt(next.data(), file, rid), current);
    RmRecord rm(rid.key, file.record_size_, next.data() + offset + sizeof(rid.key));
    UpdateLogRecord full_update(0, 0, txn.local, rm, Rid{1, 0}, table);
    full_update.history = UpdateHistory::Install;
    RowUpdateLogRecord patch(0, txn.local, table, false, initial, current);
    LogRecord& update = legacy ? static_cast<LogRecord&>(full_update) : static_cast<LogRecord&>(patch);
    update.lsn_ = 3;
    update.prev_lsn_ = 0;
    if (main_first || wrong_successor) {
        {
            LogManager durable(&disk, nullptr);
            durable.write_batch_log_to_disk(main_first ? Encode(update) + Encode(init) + Encode(append)
                                                      : Encode(init) + Encode(append) + Encode(update));
        }
        LogReplay replay(&disk, nullptr, "ycsb"); // invalid same-stream order must fail
        return;
    }
    undo::PageBytes applied{};
    {
        LogReplay replay(&disk, nullptr, "ycsb", {}, options);
        LogManager durable(&disk, nullptr);
        LogManager reads(&disk, &replay);
        storage_service::StoragePoolImpl storage(&reads, &disk, nullptr, nullptr, 0, nullptr);
        Server server(storage);
        const auto main_bytes = Encode(update) + Encode(update), undo_bytes = Encode(init) + Encode(append);
        durable.write_batch_log_to_disk(undo_bytes);
        durable.write_batch_log_to_disk(main_bytes);
        CHECK(durable.get_fdatasync_count() == 2);
        replay.RegisterStream(0, 0, !legacy);
        const size_t header_bytes = legacy ? 0 : wal::kFrameHeaderSize;
        const auto undo_end = header_bytes + undo_bytes.size();
        const auto main_end = undo_end + header_bytes + main_bytes.size();
        // WAL is durable, but replay has not been allowed to consume it yet.
        CHECK(replay.PendingRecords() == 0);
        disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
        CHECK(applied == page1);
        auto reader = std::async(std::launch::async, [&] {
            brpc::Channel channel;
            brpc::ChannelOptions options;
            options.timeout_ms = 10000;
            const int rc = channel.Init(server.Address().c_str(), &options);
            CHECK(rc == 0);
            storage_service::StorageService_Stub stub(&channel);
            storage_service::GetUndoPageRequest req;
            req.set_key(undo::EncodeKey(key));
            req.set_require_lsn(ref.lsn);
            storage_service::GetUndoPageResponse out;
            brpc::Controller ctl;
            stub.GetUndoPage(&ctl, &req, &out, nullptr);
            CHECK(!ctl.Failed());
            CHECK(out.data().size() == PAGE_SIZE);
            undo::PageBytes result;
            memcpy(result.data(), out.data().data(), PAGE_SIZE);
            return undo::Read(result, ref, rid).RestorePrevious(current, ref).value;
        });
        const bool waiting = replay.UndoStore().WaitForReadWaits(1, 5s);
        CHECK(waiting);
        CHECK(reader.wait_for(0s) == std::future_status::timeout);
        replay.PublishDurable(0, undo_end, undo_bytes.size());
        CHECK(reader.get() == initial.value);
        if (options.undo_bytes) {
            const auto end = std::chrono::steady_clock::now() + 5s;
            while (!replay.BackgroundStats(storage::PageKind::Undo).size_calls) {
                CHECK(std::chrono::steady_clock::now() < end);
                std::this_thread::sleep_for(1ms);
            }
        }
        replay.Drain();
        CHECK(replay.BackgroundStats(storage::PageKind::Undo).pending_bytes == 0);
        CHECK(replay.BackgroundStats(storage::PageKind::Undo).inflight_bytes == 0);
        disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
        CHECK(applied == page1); // replaying undo alone must not install the main row
        replay.PublishDurable(0, main_end, main_bytes.size());
        if (options.data_bytes) {
            const auto end = std::chrono::steady_clock::now() + 5s;
            while (!replay.BackgroundStats(storage::PageKind::Data).size_calls) {
                CHECK(std::chrono::steady_clock::now() < end);
                std::this_thread::sleep_for(1ms);
            }
        }
        replay.Drain();
        CHECK(replay.BackgroundStats(storage::PageKind::Data).pending_bytes == 0);
        CHECK(replay.BackgroundStats(storage::PageKind::Data).inflight_bytes == 0);
        disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
        CHECK(undo::EncodeRow(mvcc::CopyRow(applied.data(), file, rid)) == undo::EncodeRow(current));
        auto next_record = record;
        next_record.sequence = 2;
        next_record.previous_txn = ref;
        undo::Redo orphan(undo::Operation::Append, key, txn, 2, 1, next_record);
        orphan.lsn_ = 4;
        const auto encoded = Encode(orphan);
        durable.write_batch_log_to_disk(encoded);
        replay.PublishDurable(0, main_end + header_bytes + encoded.size(), encoded.size());
        replay.Drain();
        undo::PageBytes after{};
        disk.read_page(fd, 1, after.data(), PAGE_SIZE);
        CHECK(after == applied);

        // A different home with the same local tx number clears a lock or
        // restores the old row. Its UPDATE retains writer 0's existing head.
        UpdateLogRecord retained(0, 1, txn.local, rm, Rid{1, 0}, table);
        retained.history = UpdateHistory::Retain;
        retained.prev_lsn_ = update.lsn_;
        retained.lsn_ = 5;
        reads.write_batch_log_to_disk(Encode(retained));
        replay.Drain();
        disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
        CHECK(reinterpret_cast<const RmPageHdr*>(applied.data())->LLSN_ == retained.lsn_);
        CHECK(undo::EncodeRow(mvcc::CopyRow(applied.data(), file, rid)) == undo::EncodeRow(current));

        // Handoff A -> B also stamps A's version. A replayed old handoff
        // must leave B's subsequent unlock and the installed value intact.
        const auto a = tx_id_t(256), b = tx_id_t(513);
        LockLogRecord acquired(0, 1, 1, 0, table, Rid{1, 0}, EXCLUSIVE_LOCKED, a, 0, 1);
        acquired.prev_lsn_ = 5; acquired.lsn_ = 6;
        RowUnlockLogRecord handoff(1, 1, 0, table, Rid{1, 0}, rid.key, a, b, 1, 1, 500, true, !legacy);
        handoff.prev_lsn_ = 6; handoff.lsn_ = 7;
        RowUnlockLogRecord release(1, 2, 0, table, Rid{1, 0}, rid.key, b, 0, 0, 0, 0, false);
        release.prev_lsn_ = 7; release.lsn_ = 8;
        reads.write_batch_log_to_disk(Encode(acquired) + Encode(handoff));
        replay.Drain();
        disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
        auto* row = mvcc::RowAt(applied.data(), file, rid);
        CHECK(row->lock == EXCLUSIVE_LOCKED && row->timeStamp == b && row->txn_home_node == 1 &&
              row->lock_wait_record_node == 1 && row->version == 500 && row->commitTimeStamp == 500);
        reads.write_batch_log_to_disk(Encode(release) + Encode(handoff));
        replay.Drain();
        disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
        row = mvcc::RowAt(applied.data(), file, rid);
        CHECK(row->lock == UNLOCKED && row->version == 500 && row->commitTimeStamp == 500);
        CHECK(mvcc::CopyRow(applied.data(), file, rid).version.commit_hint == (legacy ? 0 : 500));
        CHECK(undo::EncodeRow(mvcc::CopyRow(applied.data(), file, rid)) == undo::EncodeRow(current));

        if (!legacy) {
            RowUpdateLogRecord rollback(1, 2, table, true, current, initial);
            CHECK(rollback.span && rollback.offset == 4 && rollback.target.value.size() == 4);
            rollback.prev_lsn_ = 8; rollback.lsn_ = 9;
            // Crash window: the new version header and half the restored bytes
            // already reached storage, but the page still shows its predecessor.
            auto partial = applied;
            auto* partial_item = mvcc::RowAt(partial.data(), file, rid);
            mvcc::InstallRow(*partial_item, initial);
            auto* value = reinterpret_cast<char*>(partial_item) + sizeof(DataItem);
            memcpy(value + 6, current.value.data() + 6, 2);
            disk.write_page(fd, 1, partial.data(), PAGE_SIZE);
            reads.write_batch_log_to_disk(Encode(rollback) + Encode(rollback));
            replay.Drain();
            disk.read_page(fd, 1, applied.data(), PAGE_SIZE);
            CHECK(undo::EncodeRow(mvcc::CopyRow(applied.data(), file, rid)) == undo::EncodeRow(initial));
            row = mvcc::RowAt(applied.data(), file, rid);
            CHECK(row->lock == UNLOCKED && row->version == 500 && row->commitTimeStamp == 500);
            CHECK(!mvcc::CopyRow(applied.data(), file, rid).version.commit_hint);
        }
    }
    disk.write_page(fd, 1, page1.data(), PAGE_SIZE);
    std::filesystem::remove(undo::SpaceFile(key));
    for (int pass = 0; pass < 2; ++pass) {
        LogReplay replay(&disk, nullptr, "ycsb", {}, options);
        undo::PageBytes actual{};
        disk.read_page(fd, 1, actual.data(), PAGE_SIZE);
        CHECK(actual == applied);
        const auto record = undo::Read(replay.UndoStore().ReadPage(key, ref.lsn), ref, rid);
        CHECK(record.RestorePrevious(current, ref).value == initial.value);
        replay.Drain();
    }
    disk.close_file(fd);
    std::cout << "PASS MVC3 main redo: ordered WAL, storage RPC replay wait, orphan unchanged, rebuild "
                 "and duplicate replay\n";
}
void CheckPinnedFrameWait(bool drop) {
    BufferPool pool(1);
    const PageId resident{0, 1}, incoming{1, 1};
    undo::PageBytes bytes{};
    frame_id_t pinned = INVALID_FRAME_ID;
    CHECK(pool.checkIfDirectlyPutInBuffer(resident, pinned));
    pool.insert_or_replace(resident, pinned, false, {}, bytes.data());
    std::promise<void> started;
    auto pending = std::async(std::launch::async, [&] {
        frame_id_t frame = INVALID_FRAME_ID;
        started.set_value();
        const auto victim = pool.replace_page(incoming, frame, [](PageId) { return true; });
        CHECK(frame == pinned);
        return victim.first;
    });
    started.get_future().wait();
    CHECK(pending.wait_for(10ms) == std::future_status::timeout);
    if (drop) pool.release_page(resident);
    else pool.unpin_page(resident);
    CHECK(pending.wait_for(5s) == std::future_status::ready);
    CHECK(pending.get() == (drop ? PageId{} : resident));
}

class TestPages final : public undo::PageAccess {
public:
    bool local_x = true;
    unsigned rejected = 0;
    unsigned probes = 0;
    Page* TryFetchLocalUndoPage(const undo::PageKey& key) override {
        ++probes;
        if (local_x) return FetchUndoPage(key, true, false);
        ++rejected;
        return nullptr;
    }
    Page* FetchUndoPage(const undo::PageKey& key, bool exclusive, bool create) override {
        const PageId id{UNDO_TABLE_ID, undo::PageNumber(key)};
        if (!create) {
            CHECK(!exclusive || local_x);
            return pool.fetch_page(id);
        }
        undo::PageBytes unused;
        unused.fill('x');  // FirstAppend must initialize even the unused tail.
        frame_id_t frame = INVALID_FRAME_ID;
        CHECK(pool.checkIfDirectlyPutInBuffer(id, frame));
        return pool.insert_or_replace(id, frame, false, {}, unused.data());
    }
    void ReleaseUndoPage(const undo::PageKey& key, bool) override {
        pool.unpin_page({UNDO_TABLE_ID, undo::PageNumber(key)});
    }
    void ClearUndoCache() override {}
private:
    BufferPool pool{4};
};

void CheckAppendImages() {
    TestPages pages;
    undo::PageBytes replay{};
    uint64_t lsn = 0;
    undo::Manager manager(epoch, 0, {[&](std::unique_ptr<LogRecord> log) {
        auto& redo = static_cast<undo::Redo&>(*log);
        redo.lsn_ = ++lsn;
        redo.Apply(replay, redo.operation != undo::Operation::FirstAppend);
        return lsn;
    }}, pages);
    const mvcc::TxnId other{1, 2};
    CHECK(manager.AdmitNewWrite({txn, 0}) && manager.AdmitNewWrite({other, 0}));
    auto append = [&](const mvcc::TxnId& owner, size_t size, uint32_t slot) {
        const auto ref = manager.Append(owner, Old(size, char('a' + lsn)));
        CHECK(!ref.empty() && ref.slot == slot);
        auto* frame = pages.FetchUndoPage(ref.page, false, false);
        CHECK(memcmp(frame->get_data(), replay.data(), PAGE_SIZE) == 0);
        pages.ReleaseUndoPage(ref.page, false);
    };
    append(txn, 32, 0);
    append(other, 501, 1);
    append(txn, 3, 2);
    CHECK(pages.probes == 2);
    append(other, undo::kMaxValueBytes, 0);
    append(txn, 64, 0);
    CHECK(pages.probes == 2);  // Neither rollover should fetch the old page.
    append(other, 127, 1);
    CHECK(pages.probes == 3);
    CHECK(manager.AllocatedPages() == 3);
    manager.Finish(txn);
    manager.Finish(other);
    std::cout << "PASS every shared append and rollover matches full-page replay\n";
}

void CheckSharedAppend() {
    Scratch scratch;
    DiskManager disk;
    undo::Store store(disk);
    TestPages pages;
    std::vector<std::shared_ptr<undo::Redo>> redo;
    undo::Wal wal{[&](std::unique_ptr<LogRecord> log) {
        auto& r = static_cast<undo::Redo&>(*log);
        r.lsn_ = redo.size() + 1;
        const auto wire = Encode(r);
        auto saved = std::make_shared<undo::Redo>();
        saved->Decode(wire.data(), wire.size());
        redo.push_back(saved);
        return r.lsn_;
    }};
    const mvcc::TxnId other{1, txn.local+1};
    undo::Manager manager(epoch, 0, wal, pages);
    CHECK(manager.AdmitNewWrite({txn,0}) && manager.AdmitNewWrite({other,0}));
    const auto first = manager.Append(txn, Old(32));
    const auto second = manager.Append(other, Old(32));
    // Bytes outside the header and new entry must neither block an append nor be overwritten.
    constexpr size_t padding = PAGE_SIZE - undo::kReservedTailBytes - 1;
    auto* frame = pages.FetchUndoPage(first.page, true, false);
    frame->get_data()[padding] = 'x';
    pages.ReleaseUndoPage(first.page, true);
    const auto third = manager.Append(txn, Old(32));
    CHECK(first.page == second.page && second.page == third.page && third.slot == 2);
    frame = pages.FetchUndoPage(first.page, true, false);
    CHECK(frame->get_data()[padding] == 'x');
    frame->get_data()[padding] = 0;
    pages.ReleaseUndoPage(first.page, true);
    manager.Finish(other);
    CHECK(redo.size() == 3 && manager.ReadRollback(third, txn, 2).previous_txn == first);
    Death([&] { manager.ReadRollback(second, txn, 1); });
    // A locally retained permission must not hide a stale page LSN.
    Death([&] {
        auto* frame = pages.FetchUndoPage(first.page, true, false);
        constexpr size_t lsn_offset = 8 + undo::kKeyBytes + undo::kTxnBytes + sizeof(uint64_t);
        frame->get_data()[lsn_offset] ^= 1;
        pages.ReleaseUndoPage(first.page, true);
        manager.Append(txn, Old(32));
    });
    pages.local_x = false;
    const auto next = manager.Append(txn, Old(32));
    CHECK(!(next.page == first.page) && next.slot == 0 && pages.rejected == 1);
    manager.Finish(txn);
    CHECK(redo.size() == 4);
    for (auto it = redo.rbegin(); it != redo.rend(); ++it) store.Submit(*it);
    const auto bytes = store.ReadPage(first.page, third.lsn);
    auto* installed = pages.FetchUndoPage(first.page, false, false);
    CHECK(memcmp(installed->get_data(), bytes.data(), PAGE_SIZE) == 0);
    pages.ReleaseUndoPage(first.page, false);
    CHECK(undo::ReadRecord(bytes, second, &other).sequence == 1);
    CHECK(store.Submit(redo[1]) == 1);
    Death([&] { auto wrong = *redo[1]; wrong.segment = txn; wrong.log_tid_ = txn.local;
                auto copy = bytes; wrong.Apply(copy, true); });
    undo::Manager restarted(epoch, 0, wal, pages, 0, manager.AllocatedPages());
    CHECK(restarted.AdmitNewWrite({{0,txn.local+2},0}));
    CHECK(restarted.Append({0,txn.local+2}, Old(32)).page.number > next.page.number);
    std::cout << "PASS shared slots, local-only append, reverse replay and fresh page after restart\n";
}

void CheckDelegatedKeyLedger() {
    TestPages pages;
    uint64_t lsn = 0;
    undo::Manager manager(epoch, 2, {[&](std::unique_ptr<LogRecord>) { return ++lsn; }}, pages);
    const mvcc::Context ctx{txn, 0};
    const undo::Manager::LogicalKey granted{0, 0}, denied{0, 236};
    CHECK(manager.TakeLockedRows(txn).empty());  // Missing key, no lock taken.
    CHECK(manager.AdmitNewWrite(ctx, granted));
    auto before = Old();
    before.id = {0, 827, 1, 0};
    manager.RememberLockedRow(txn, granted, before);
    CHECK(manager.AdmitNewWrite(ctx, granted));
    auto second = before;
    second.value[0] = 'z';
    manager.RememberLockedRow(txn, granted, second);
    const auto row = manager.LockedRow(txn, granted);
    CHECK(row && row->id == before.id && row->value == before.value);
    CHECK(manager.AdmitNewWrite(ctx, denied));
    // The home sends no slots. Release must find the granted row even if
    // the transaction aborted before registering an update callback.
    const auto locks = manager.TakeLockedRows(txn);
    CHECK(locks.size() == 2 && locks.at(granted) == row && !locks.at(denied));
    manager.Finish(txn);
    CHECK(manager.AdmittedReservations() == 0 && lsn == 0);
}

void CheckLastUndoPage() {
    TestPages pages;
    uint64_t lsn = 0;
    const auto last = std::numeric_limits<page_id_t>::max();
    const auto writer = undo::PageIdentity(epoch, last).writer;
    undo::Manager manager(epoch, writer, {[&](std::unique_ptr<LogRecord>) { return ++lsn; }}, pages);
    undo::ManagerAddressLimitTest::LeaveOnePage(manager);
    const mvcc::TxnId other{1, 2};
    const mvcc::Context ctx{txn, 0}, other_ctx{other, 0};
    const undo::Manager::WriteSlot first{0, 1, 0}, second{0, 1, 1};
    CHECK(manager.AdmitNewWrite(ctx, first));
    CHECK(manager.AdmitNewWrite(ctx, first));
    CHECK(!manager.AdmitNewWrite(ctx, second));
    CHECK(!manager.AdmitNewWrite(other_ctx));
    manager.Finish(txn);
    CHECK(manager.AdmitNewWrite(other_ctx));
    const auto old = Old(undo::kMaxValueBytes);
    const auto ref = manager.Append(other, old);
    CHECK(!ref.empty() && undo::PageNumber(ref.page) == last);
    CHECK(manager.Append(other, old).empty());
    std::ostringstream stats;
    manager.DumpAppendStats(stats);
    CHECK(manager.AppendCount() == 2);
    CHECK(stats.str().find("undo_append_first_count=1\n") != std::string::npos);
    CHECK(stats.str().find("undo_append_rejected_count=1\n") != std::string::npos);
    manager.ResetBenchmarkStats();
    std::ostringstream reset;
    manager.DumpAppendStats(reset);
    CHECK(manager.AppendCount() == 0 && manager.AppendNs() == 0);
    CHECK(reset.str().find("undo_append_rejected_count=0\n") != std::string::npos);
    CHECK(manager.Tail(other) == ref);
    manager.Finish(other);
    CHECK(manager.ReadRollback(ref, other, 1).old.value == old.value);
}

void CheckChangedSpan() {
    for (size_t size : {0, 1, 31, 32, 33, 63, 64, 65, 1004}) {
        const std::string source(size + 1, '\0');
        auto copy = source;
        const std::string_view before(source.data() + 1, size), after(copy.data() + 1, size);
        CHECK(undo::ChangedSpan(before, after) == std::make_pair(size, size_t{0}));
        for (size_t i = 0; i < size; ++i) {
            copy[i + 1] = 'a';
            CHECK(undo::ChangedSpan(before, after) == std::make_pair(i, size_t{1}));
            const size_t j = size - 1 - i;
            copy[j + 1] = 'b';
            CHECK(undo::ChangedSpan(before, after) ==
                  std::make_pair(std::min(i, j), std::max(i, j) - std::min(i, j) + 1));
            copy[i + 1] = copy[j + 1] = 0;
        }
    }
    Death([] {
        undo::Record record;
        const std::string too_long(undo::kMaxValueBytes + 1, 'a');
        record.SetOldValue(too_long, too_long);
    });
}

void CheckSharedValueChange() {
    std::optional<undo::ValueChange> change;
    auto check = [&](size_t length, size_t first, size_t count, bool deleted = false) {
        TestPages pages;
        uint64_t lsn = 5;
        undo::Manager manager(epoch, 0, {[&](std::unique_ptr<LogRecord>) { return ++lsn; }}, pages);
        const mvcc::TxnId other{1, 2};
        CHECK(manager.AdmitNewWrite({other, 0}));
        const auto seed = manager.Append(other, Old(8));
        manager.Finish(other);
        CHECK(manager.AdmitNewWrite({txn, 0}));
        const auto before = Old(length, '\0');
        auto after = before;
        after.version = {txn, false, deleted};
        if (count) {
            after.value[first] = 'x';
            after.value[first + count - 1] = 'y';
        }
        after.previous = manager.Append(txn, before, after.value, &change);
        CHECK(after.previous.page == seed.page && after.previous.slot == 1);
        CHECK(bool(change) == (length > 16));
        if (change) {
            CHECK(change->span.first == (count ? first : length) && change->span.second == count);
            CHECK(bool(change->successor_crc) == (count + 16 < length));
        }
        const auto record = manager.ReadRollback(after.previous, txn, 1);
        undo::Record expected{1, {}, before};
        if (count + 16 < length) {
            expected.delta = undo::ValueDelta{uint32_t(length), uint32_t(count ? first : length),
                butil::crc32c::Value(after.value.data(), length)};
            expected.old.value = before.value.substr(first, count);
        }
        CHECK(undo::EncodeRecord(record) == undo::EncodeRecord(expected));
        if (length == 1004 && count == 1) {
            const auto entry = undo::kEntryBytes + undo::kTxnBytes + undo::EncodedRecordSize(record);
            CHECK(undo::kPageHeaderBytes + entry == 240);
        }
        CHECK(undo::EncodeRow(record.RestorePrevious(after, after.previous)) == undo::EncodeRow(before));
        RowUpdateLogRecord shared(0, txn.local, "t", false, before, after, change);
        RowUpdateLogRecord independent(0, txn.local, "t", false, before, after);
        shared.lsn_ = independent.lsn_ = 9;
        CHECK(shared.span == (!deleted && count + 4 < length));
        CHECK(shared.target.value == (shared.span ? after.value.substr(first, count) : after.value));
        const auto bytes = Encode(shared);
        CHECK(bytes == Encode(independent));
        // The queued record must own its payload after the caller reuses the row.
        auto original_value = after.value;
        std::fill(after.value.begin(), after.value.end(), 'z');
        CHECK(Encode(shared) == bytes);
        after.value = std::move(original_value);
        RowUpdateLogRecord decoded;
        decoded.Decode(bytes.data(), bytes.size());
        uint32_t verified_crc = 0;
        CHECK(undo::EncodeRow(decoded.Reconstruct(before.value, &verified_crc)) == undo::EncodeRow(after));
        CHECK(verified_crc == butil::crc32c::Value(after.value.data(), after.value.size()));
        record.CheckSuccessor(after.value, verified_crc);
        if (record.delta && length == 1004) {
            Death([&] { record.CheckSuccessor(after.value, verified_crc ^ 1); });
            Death([&] { record.CheckSuccessor("short", verified_crc); });
        }
        manager.Finish(txn);
    };
    check(64, 0, 0);
    check(64, 0, 1);
    check(64, 63, 1);
    check(64, 2, 47);
    check(64, 2, 48);  // Undo full, redo span.
    check(64, 2, 59);
    check(64, 2, 60);  // Both full at the redo threshold.
    check(64, 0, 64);
    check(64, 6, 1, true);
    check(1004, 8, 1);  // PointMix stock decrement without a borrow.
    check(1004, 8, 4);
    check(1004, 502, 1);
    check(undo::kMaxValueBytes, 1024, 1);
    check(16, 3, 1);   // No undo comparison. Redo can still use a span.
    check(4, 0, 0);
    std::cout << "PASS shared undo/row redo comparison, encoding thresholds and reconstruction\n";
}

void CheckRowUpdateFormat() {
    const auto before = Old(1004);
    auto after = before;
    after.previous = {key, 0, 1, 7};
    after.version = {txn, false, false};
    after.value.replace(4, 100, 100, 'b');
    RowUpdateLogRecord patch(0, txn.local, "t", false, before, after);
    patch.lsn_ = 9;
    const auto bytes = Encode(patch);
    RowUpdateLogRecord read;
    read.Decode(bytes.data(), bytes.size());
    CHECK(read.span && !read.rollback && read.offset == 4 && read.target.value.size() == 100);
    CHECK(undo::EncodeRow(read.Reconstruct(before.value)) == undo::EncodeRow(after));
    CHECK(read.Reconstruct(after.value).value == after.value);
    Death([&] { auto bad = before.value; bad.back() ^= 1; read.Reconstruct(bad); });
    Death([&] { read.Decode(bytes.data(), bytes.size() - 1); });

    auto wide = before;
    wide.value.assign(wide.value.size(), 'c');
    RowUpdateLogRecord full(1, 2, "t", true, after, wide);
    full.lsn_ = 10;
    auto full_bytes = Encode(full);
    read.Decode(full_bytes.data(), full_bytes.size());
    CHECK(!read.span && read.rollback && read.Reconstruct(before.value).value == wide.value);
    RowUpdateLogRecord no_value(1, 2, "t", true, after, after);
    CHECK(no_value.span && no_value.target.value.empty() && no_value.offset == 0);
    std::cout << "PASS row-update full/span, exact post-image, corrupt base and repeated apply\n";
}
void CheckCompactWal() {
    for (const auto& name : {std::string{}, std::string{"checking"}}) {
        for (const auto state : {UNLOCKED, EXCLUSIVE_LOCKED}) {
            LockLogRecord lock(0, 2, 17, 3, name, Rid{42, 3}, state, 812, 1, 2);
            const auto bytes = Encode(lock);
            LockLogRecord decoded;
            decoded.deserialize(bytes.data());
            CHECK(decoded.table_name_ == name && decoded.table_id_ == 3 && decoded.rid_.page_no_ == 42 &&
                  decoded.rid_.slot_no_ == 3 && decoded.lock_type_ == state && decoded.timeStamp_ == 812 &&
                  decoded.txn_home_node_ == 1 && decoded.lock_wait_record_node_ == 2 && Encode(decoded) == bytes);
            if (name.empty()) {
                CHECK(bytes.size() == 67);
                Death([&] { auto bad = bytes; bad[LOG_HEADER_SIZE + sizeof(table_id_t) + sizeof(Rid)] = 2;
                            decoded.deserialize(bad.data()); });
            }
        }
    }

    const mvcc::TxnId remote{1, 37};
    undo::Record first_record{1, {}, Old(undo::kMaxValueBytes)};
    undo::Redo first(undo::Operation::FirstAppend, key, remote, 0, 0, first_record);
    first.lsn_ = 10;
    const auto bytes = Encode(first);
    CHECK(bytes.size() == 108 + undo::EncodeRecord(first_record).size());
    undo::Redo decoded;
    decoded.Decode(bytes.data(), bytes.size());
    CHECK(decoded.page == key && decoded.segment == remote && Encode(decoded) == bytes);
    undo::PageBytes page{};
    decoded.Apply(page, false);
    undo::Redo seal(undo::Operation::Seal, key, remote, 10);
    seal.lsn_ = 20;
    seal.Apply(page, true);
    // Historical redo stored the full page and segment identities. Re-encoding
    // a queued duplicate must reproduce its original bytes, including the checksum.
    auto legacy = Encode(seal).substr(0, LOG_HEADER_SIZE);
    auto put = [&](uint64_t value, size_t width) {
        for (size_t i = 0; i < width; ++i) legacy.push_back(char(value >> (8 * i)));
    };
    put(undo::kFormat, 4);
    put(uint32_t(undo::Operation::Seal), 4);
    legacy += undo::EncodeKey(key) + undo::EncodeTxn(remote);
    put(0, 4);
    put(0, 4);
    const uint32_t length = legacy.size() + 8;
    memcpy(legacy.data() + OFFSET_LOG_TOT_LEN, &length, sizeof(length));
    put(undo::Checksum(legacy), 8);
    undo::Redo old_seal;
    old_seal.Decode(legacy.data(), legacy.size());
    CHECK(old_seal.page == key && old_seal.segment == remote && Encode(old_seal) == legacy &&
          old_seal.log_tot_len_ == seal.log_tot_len_ + undo::kTxnBytes);
    old_seal.Apply(page, true);
    const auto sealed = page;
    decoded.Apply(page, true);
    CHECK(page == sealed && undo::Read(page, {key, 0, 1, 10}, rid).old.value == first_record.old.value);
    Death([&] { auto other = decoded; other.record.old.value[0] ^= 1; other.Apply(page, true); });
    Death([&] { undo::Redo collision(undo::Operation::Initialize, key, remote, 0);
                collision.lsn_ = 10; collision.Apply(page, true); });
    std::cout << "PASS compact LOCK and first undo append: remote identity, maximum row and duplicate replay\n";
}
void CheckOutOfOrderReplay() {
    Scratch scratch;
    DiskManager disk;
    undo::Store store(disk);
    auto init = std::make_shared<undo::Redo>(undo::Operation::Initialize, key, txn, 0);
    init->lsn_ = 10;
    undo::Record rec{1, {}, Old()};
    auto append = std::make_shared<undo::Redo>(undo::Operation::Append, key, txn, 10, 0, rec);
    append->lsn_ = 20;
    auto seal = std::make_shared<undo::Redo>(undo::Operation::Seal, key, txn, 20);
    seal->lsn_ = 30;
    CHECK(store.Submit(seal) == 0);
    CHECK(store.Submit(append) == 0);
    CHECK(store.Submit(append) == 0);
    CHECK(store.Submit(init) == 4);
    CHECK(store.Submit(append) == 1 && store.Submit(init) == 1 && store.Submit(seal) == 1);
    const undo::Ref ref{key, 0, 1, 20};
    CHECK(undo::Read(store.ReadPage(key, 30), ref, rid).old.value == rec.old.value);
    store.Sync();
    std::cout << "PASS explicit reverse replay events, queued duplicates and immutable record checks\n";
}
}  // namespace
int main() {
    EnableFatalChecks();
    std::cout << std::unitbuf;
    CheckFormats();
    CheckCompactWal();
    CheckRowUpdateFormat();
    CheckChangedSpan();
    CheckSharedValueChange();
    CheckDeltaChain();
    Death([] { CheckReferenceReplay(false, false, true); });
    CheckMainLayout();
    Death([] { CheckReferenceReplay(true); });
    std::cout << "PASS main-before-undo WAL violates the replay invariant\n";
    CheckUndoFlush();
    CheckPinnedFrameWait(true);
    CheckPinnedFrameWait(false);
    CheckDelegatedKeyLedger();
    CheckLastUndoPage();
    CheckAppendImages();
    CheckSharedAppend();
    CheckOutOfOrderReplay();
    CheckReferenceReplay();
    CheckReferenceReplay(false, true);
    CheckReferenceReplay(false, false, false, {2 * PAGE_SIZE, 30s});
    CheckReferenceReplay(false, false, false, {2 * PAGE_SIZE, 30s, PAGE_SIZE});
    CheckReferenceReplay(false, false, false, {0, 30s, PAGE_SIZE});
    std::cout << "PASS undo P2 storage foundation (not business-row MVCC)\n";
}
