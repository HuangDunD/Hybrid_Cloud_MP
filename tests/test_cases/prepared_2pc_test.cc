#include "common/fatal_checks.h"
// Local format/state/replay checks only; no cluster or crash recovery test.
#include <cassert>
#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>
#include "storage/prepared_log_record.h"
#include "storage/logreplay.h"
#include "storage/log_manager.h"
#include "storage/row_update_log.h"
#include "storage/sql_recovery.h"
#include "undo/redo.h"
#include <sys/wait.h>
#include "compute_node/prepare_commit_config.h"

static twopc_service::PrepareRequest Request(uint32_t version = prepared_2pc::kProtocolVersion) {
    twopc_service::PrepareRequest r;
    r.set_protocol_version(version);
    r.set_transaction_id(42);
    r.mutable_identity()->set_coordinator_node(0);
    r.mutable_identity()->set_coordinator_incarnation(std::string(16, 'a'));
    r.mutable_identity()->set_local_tx_id(42);
    r.set_start_ts(100);
    r.set_commit_ts(200);
    r.add_participants(0);
    r.add_participants(1);
    r.set_participant_node(1);
    auto* w = r.add_writes();
    w->mutable_item_id()->set_table_id(0);
    w->mutable_item_id()->set_page_no(1);
    w->mutable_item_id()->set_slot_id(0);
    w->set_table_name("prepared_test_table");
    w->set_key(7);
    w->set_operation(twopc_service::PreparedWrite::UPDATE);
    w->set_value(std::string("new\0", 4));
    return r;
}

static std::string Encode(const LogRecord& record) {
    std::string bytes(record.log_tot_len_, '\0');
    record.serialize(&bytes[0]);
    return bytes;
}

static void CheckCompactVotes() {
    using Vote = twopc_service::PrepareRequest;
    auto recover = [](int votes, bool classic, bool backup, bool wrong_lsn = false) {
        SqlRecovery recovery;
        for (int node = 0; node < votes; ++node) {
            auto r = Request(classic ? prepared_2pc::kStampedReplyVersion : prepared_2pc::kStampedNotifyVersion);
            r.set_decision_rule(classic ? Vote::COORDINATOR_BACKUP : Vote::ALL_YES);
            r.set_participant_node(node);
            r.mutable_mvcc()->set_home(0);
            r.mutable_mvcc()->set_local_id(42);
            r.mutable_mvcc()->set_snapshot_ts(100);
            undo::Ref ref{{undo::PageKind::Undo, std::string(16, 'e'), uint32_t(node), 1, 1}, 0, 1, 10};
            r.mutable_writes(0)->clear_value();
            bool rejected = false;
            try { PreparedLogRecord invalid(r, 11); }
            catch (const std::invalid_argument&) { rejected = true; }
            CHECK(rejected);
            r.mutable_writes(0)->set_undo(undo::EncodeRef(ref));
            PreparedLogRecord full(r), small(r, 11);
            full.lsn_ = small.lsn_ = 12;
            PreparedLogRecord decoded;
            Vote wire;
            auto data = Encode(full);
            CHECK(decoded.Decode(data.data(), data.size(), &wire) && wire.writes_size() == 1);
            data = Encode(small);
            CHECK(data.size() < full.log_tot_len_ && r.writes_size() == 1);
            auto more = r.writes(0);
            more.mutable_item_id()->set_slot_id(1);
            more.set_key(8);
            *r.add_writes() = more;
            CHECK(PreparedLogRecord(r, 11).log_tot_len_ == small.log_tot_len_);
            CHECK(!decoded.Decode(data.data(), data.size() - 1));
            data.back() ^= 1;
            CHECK(!decoded.Decode(data.data(), data.size()));
            small.lsn_ = 11;
            data = Encode(small);
            CHECK(!decoded.Decode(data.data(), data.size()));
            small.lsn_ = 12;
            data = Encode(small);
            CHECK(decoded.Decode(data.data(), data.size(), &wire));
            CHECK(!wire.writes_size() && wire.last_install_lsn() == 11 && !prepared_2pc::ValidRequest(wire));

            undo::Redo redo;
            redo.log_type_ = LogType::UNDO_PAGE;
            redo.page = ref.page;
            redo.segment = {0, 42};
            redo.log_node_id_ = node;
            redo.log_tid_ = 42;
            redo.lsn_ = 10;
            recovery.ObserveBenchmark(redo);
            RowUpdateLogRecord update;
            update.log_node_id_ = node;
            update.log_tid_ = 42;
            update.lsn_ = 11;
            update.target.previous = ref;
            update.target.version.creator = {0, 42};
            if (!wrong_lsn) recovery.ObserveBenchmark(update);
            recovery.ObserveBenchmark(decoded);
        }
        if (backup) recovery.ObserveBenchmark(TwoPhaseDecisionLogRecord(0, 42, 200));
        recovery.FinishBenchmarkDecisions();
        storage_service::OpendbRequest req;
        req.set_node_id(0);
        req.set_cluster_boot(std::string(16, 'b'));
        req.set_startup_id(1);
        recovery.BeginBoot(req, 2);
        storage_service::SqlRecovery out;
        CHECK(recovery.Join(req, &out));
        if (votes == 2 && (!classic || backup)) {
            CHECK(out.writers_size() == 1 && out.writers(0).home() == 0);
            CHECK(out.writers(0).committed_size() == 1 && out.writers(0).committed(0).first() == 42 &&
                  out.writers(0).committed(0).first_commit_ts() == 200);
        } else CHECK(!out.writers_size());
        CHECK(std::filesystem::remove("benchmark_mvcc.boot"));
    };
    char scratch[] = "/tmp/wkg-compact-vote-XXXXXX";
    CHECK(mkdtemp(scratch));
    auto old = std::filesystem::current_path();
    std::filesystem::current_path(scratch);
    recover(1, false, false);
    recover(2, false, false);
    recover(2, true, false);
    recover(2, true, true);
    const pid_t child = fork();
    CHECK(child >= 0);
    if (!child) { recover(1, false, false, true); _exit(0); }
    int status = 0;
    CHECK(waitpid(child, &status, 0) == child && WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
    std::filesystem::current_path(old);
    std::filesystem::remove_all(scratch);
    std::cout << "PASS: compact votes, install prefix, Cornus and 2PC recovery decisions\n";
}

static void CheckConfigAndProtocolSelection() {
    assert(ReadCornusPrepareCommit(JsonConfig::load("{}", "test")));
    assert(ReadCornusPrepareCommit(JsonConfig::load(R"({"cornus_prepare_commit":1})", "test")));
    assert(!ReadCornusPrepareCommit(JsonConfig::load(R"({"cornus_prepare_commit":0})", "test")));
    for (const char* json : {R"({"cornus_prepare_commit":2})",
                             R"({"cornus_prepare_commit":-1})",
                             R"({"cornus_prepare_commit":"0"})",
                             R"({"cornus_prepare_commit":true})"}) {
        bool rejected = false;
        try { ReadCornusPrepareCommit(JsonConfig::load(json, "test")); }
        catch (const std::invalid_argument&) { rejected = true; }
        assert(rejected);
    }
    // MIX defaults to the storage-notified Cornus variant regardless of the
    // legacy switch; an explicit two_pc_variant still wins.
    assert(ReadTwoPCVariant(JsonConfig::load("{}", "test"), true) == "2pc-cornus-opt");
    assert(ReadTwoPCVariant(JsonConfig::load(R"({"cornus_prepare_commit":0})", "test"), true) ==
           "2pc-cornus-opt");
    assert(ReadTwoPCVariant(JsonConfig::load(R"({"two_pc_variant":"2pc"})", "test"), true) == "2pc");
    assert(ReadTwoPCVariant(JsonConfig::load("{}", "test"), false) == "2pc-cornus-opt");
    assert(ReadTwoPCVariant(JsonConfig::load(R"({"cornus_prepare_commit":0})", "test"), false) ==
           "2pc");
    assert(!TwoPCVariantConfigured(JsonConfig::load("{}", "test")));
    assert(TwoPCVariantConfigured(
        JsonConfig::load(R"({"two_pc_variant":"2pc-cornus-opt"})", "test")));
    twopc_service::PrepareRequest legacy;
    legacy.set_transaction_id(42);
    twopc_service::PrepareRequest wire;
    assert(wire.ParseFromString(legacy.SerializeAsString()));
    assert(prepared_2pc::IsLegacyPrepare(wire));
    assert(!prepared_2pc::ValidRequest(wire));
    assert(!prepared_2pc::IsLegacyPrepare(Request()));
    auto malformed = Request();
    malformed.set_protocol_version(0);
    assert(!prepared_2pc::IsLegacyPrepare(malformed));
    assert(!prepared_2pc::ValidRequest(malformed));
    // Single remote writers and the old ID-only protocol retain LEGACY Commit.
    // Multi-writer baseline v1 now uses the same durable write-set envelope as v2.
    auto baseline = Request(prepared_2pc::kParticipantReplyVersion);
    assert(wire.ParseFromString(baseline.SerializeAsString()));
    assert(prepared_2pc::ValidRequest(wire) && !prepared_2pc::IsLegacyPrepare(wire));
    assert(wire.writes(0).value() == baseline.writes(0).value());
    twopc_service::CommitRequest commit, commit_wire;
    commit.set_transaction_id(42);
    assert(commit_wire.ParseFromString(commit.SerializeAsString()));
    assert(commit_wire.kind() == twopc_service::CommitRequest::LEGACY);
    std::cout << "PASS: switch default/0/1 validation and legacy/prepared wire distinction\n";
}

static void CheckFormatAndContext(uint32_t version) {
    auto r = Request(version);
    PreparedLogRecord original(r);
    original.lsn_ = 11;
    auto bytes = Encode(original);
    PreparedLogRecord decoded;
    assert(decoded.Decode(bytes.data(), bytes.size()));
    assert(decoded.payload() == r.SerializeAsString());
    assert(decoded.lsn_ == 11 && decoded.log_node_id_ == 1);
    for (size_t n = 0; n < bytes.size(); ++n) assert(!decoded.Decode(bytes.data(), n));
    auto changed = bytes;
    changed[LOG_HEADER_SIZE + 5] ^= 1;
    assert(!decoded.Decode(changed.data(), changed.size()));
    changed = bytes;
    changed[OFFSET_LSN] ^= 1;
    assert(!decoded.Decode(changed.data(), changed.size()));
    auto invalid = r;
    invalid.add_participants(1);
    assert(!prepared_2pc::ValidRequest(invalid));
    invalid = r;
    *invalid.add_writes() = r.writes(0);
    assert(!prepared_2pc::ValidRequest(invalid));
    invalid = r;
    invalid.mutable_writes(0)->set_operation(twopc_service::PreparedWrite::UNSUPPORTED);
    assert(!prepared_2pc::ValidRequest(invalid));
    invalid = r;
    invalid.mutable_writes(0)->set_value(std::string(LOG_REPLAY_BUFFER_SIZE, 'x'));
    assert(!PreparedLogRecord::Fits(invalid));
    // Largest admitted logical record fits in one replay buffer.
    while (!PreparedLogRecord::Fits(invalid)) invalid.mutable_writes(0)->mutable_value()->pop_back();
    PreparedLogRecord largest(invalid);
    assert(largest.log_tot_len_ == LOG_REPLAY_BUFFER_SIZE);
    auto large_bytes = Encode(largest);
    assert(decoded.Decode(large_bytes.data(), large_bytes.size()));

    prepared_2pc::Registry registry;
    bool inserted = false;
    auto c = registry.Begin(r, &inserted);
    assert(c && inserted && !registry.IsPrepared(c));
    auto duplicate = registry.Begin(r, &inserted);
    assert(duplicate == c && !inserted);
    auto conflicting = r;
    conflicting.mutable_writes(0)->set_value("different");
    assert(!registry.Begin(conflicting, &inserted));
    registry.MarkPrepared(c, 11);
    assert(registry.IsPrepared(c));
    twopc_service::CommitRequest commit;
    commit.set_kind(twopc_service::CommitRequest::PREPARED);
    *commit.mutable_identity() = r.identity();
    commit.set_transaction_id(r.transaction_id());
    commit.set_start_ts(r.start_ts());
    commit.set_commit_ts(r.commit_ts() + 1);
    assert(!registry.TakeForCommit(commit));
    commit.set_commit_ts(r.commit_ts());
    assert(registry.TakeForCommit(commit) == c);
    assert(!registry.TakeForCommit(commit));
    registry.Erase(c);
    assert(!registry.TakeForCommit(commit));
    auto restarted = r;
    restarted.mutable_identity()->set_coordinator_incarnation(std::string(16, 'b'));
    assert(registry.Begin(restarted, &inserted) && inserted);
    assert(!registry.TakeForCommit(commit));

    // P5 idempotency: an applied prepared write set answers the same Commit
    // again, rejects another snapshot, and records exactly one Release.
    twopc_service::PrepareRequest mvcc_request = Request(version);
    mvcc_request.mutable_mvcc()->set_home(mvcc_request.identity().coordinator_node());
    mvcc_request.mutable_mvcc()->set_local_id(mvcc_request.transaction_id());
    mvcc_request.mutable_mvcc()->set_snapshot_ts(3);
    mvcc_request.clear_commit_ts(); // The final timestamp follows durable row installation.
    CHECK(prepared_2pc::ValidRequest(mvcc_request));
    // Old stamped WAL may contain full after-images. New votes omit them.
    auto stamped = mvcc_request;
    stamped.set_protocol_version(prepared_2pc::kStampedReplyVersion);
    stamped.set_decision_rule(twopc_service::PrepareRequest::ALL_YES);
    stamped.set_commit_ts(7);
    for (const auto& value : {std::string(1000, 'x'), std::string{}}) {
        stamped.mutable_writes(0)->set_value(value);
        const auto bytes = Encode(PreparedLogRecord(stamped));
        twopc_service::PrepareRequest parsed;
        CHECK(decoded.Decode(bytes.data(), bytes.size(), &parsed));
        CHECK(parsed.SerializeAsString() == stamped.SerializeAsString());
    }
    stamped.mutable_writes(0)->set_value(std::string(LOG_REPLAY_BUFFER_SIZE, 'x'));
    CHECK(!PreparedLogRecord::Fits(stamped) && PreparedLogRecord::FitsAfterInstall(stamped));
    stamped.mutable_writes(0)->set_table_name(std::string(LOG_REPLAY_BUFFER_SIZE, 't'));
    CHECK(!PreparedLogRecord::FitsAfterInstall(stamped));
    // Keep retry identity logical even after the participant fills in physical WAL fields.
    auto keyed = mvcc_request;
    keyed.set_keys_only(true);
    auto* write = keyed.mutable_writes(0);
    write->set_key(0);
    write->mutable_item_id()->clear_page_no();
    write->mutable_item_id()->clear_slot_id();
    CHECK(prepared_2pc::ValidRequest(keyed, true) && !prepared_2pc::ValidRequest(keyed));
    prepared_2pc::Registry key_registry;
    auto keyed_ctx = key_registry.Begin(keyed, &inserted);
    CHECK(keyed_ctx && inserted);
    keyed_ctx->request.clear_keys_only();
    keyed_ctx->request.mutable_writes(0)->mutable_item_id()->set_page_no(3);
    CHECK(prepared_2pc::ValidRequest(keyed_ctx->request));
    key_registry.MarkPrepared(keyed_ctx, 15);
    auto key_retry = key_registry.Begin(keyed, &inserted);
    CHECK(key_retry == keyed_ctx && !inserted && key_registry.PreparePrefix(key_retry) == 15);
    keyed.mutable_writes(0)->set_value("different");
    CHECK(!key_registry.Begin(keyed, &inserted));
    *keyed.add_writes() = keyed.writes(0);
    CHECK(!prepared_2pc::ValidRequest(keyed, true));
    prepared_2pc::Registry idempotent;
    auto applied = idempotent.Begin(mvcc_request, &inserted);
    assert(applied && inserted);
    auto duplicate_prepare = std::async(std::launch::async, [&] { return idempotent.PreparePrefix(applied); });
    idempotent.MarkPrepared(applied, 21);
    CHECK(duplicate_prepare.get() == 21);
    twopc_service::CommitRequest first;
    first.set_kind(twopc_service::CommitRequest::PREPARED);
    *first.mutable_identity() = mvcc_request.identity();
    first.set_transaction_id(mvcc_request.transaction_id());
    first.set_start_ts(mvcc_request.start_ts());
    first.set_commit_ts(mvcc_request.commit_ts());
    *first.mutable_mvcc() = mvcc_request.mvcc();
    auto taken = idempotent.TakeForCommit(first);
    assert(taken == applied);
    std::promise<void> retry_started;
    auto retry = std::async(std::launch::async, [&] {
        retry_started.set_value();
        return idempotent.TakeForCommit(first);
    });
    retry_started.get_future().wait();
    CHECK(retry.wait_for(std::chrono::milliseconds(10)) == std::future_status::timeout);
    auto bad_commit = first;
    bad_commit.mutable_mvcc()->set_snapshot_ts(4);
    CHECK(!idempotent.TakeForCommit(bad_commit));
    CHECK(idempotent.PreparePrefix(applied) == 21);
    idempotent.MarkApplied(taken, 22);
    CHECK(retry.get() == applied);
    assert(idempotent.TakeForCommit(first) == applied);
    CHECK(!idempotent.TakeForCommit(bad_commit));
    twopc_service::ReleaseRequest release;
    release.set_transaction_id(first.transaction_id());
    release.set_start_ts(first.start_ts());
    release.set_prepared(true);
    release.set_commit_ts(5);
    *release.mutable_mvcc() = first.mvcc();
    *release.mutable_identity() = first.identity();
    *release.add_item_id() = mvcc_request.writes(0).item_id();
    CHECK(idempotent.CanRelease(release));
    auto bad_release = release;
    bad_release.set_commit_ts(first.mvcc().snapshot_ts());
    CHECK(!idempotent.CanRelease(bad_release));

    prepared_2pc::Releases releases;
    bool owner = false;
    CHECK(releases.ExpectWriter(release.mvcc(), true));
    auto premature_drain = release;
    premature_drain.set_finish_only(true);
    premature_drain.set_prepared(false);
    premature_drain.set_commit_ts(0);
    premature_drain.clear_identity();
    CHECK(!releases.Begin(premature_drain, owner));
    auto first_release = releases.Begin(release, owner);
    CHECK(first_release && owner);
    CHECK(!releases.Begin(bad_release, owner));
    std::promise<void> draining;
    auto duplicate_release = std::async(std::launch::async, [&] {
        bool repeat_owner;
        draining.set_value();
        auto entry = releases.Begin(release, repeat_owner);
        CHECK(!repeat_owner);
        return entry;
    });
    draining.get_future().wait();
    CHECK(duplicate_release.wait_for(std::chrono::milliseconds(10)) == std::future_status::timeout);
    releases.Complete(first_release);
    CHECK(duplicate_release.get() == first_release);
    auto different_items = release;
    different_items.clear_item_id();
    CHECK(!releases.Begin(different_items, owner));
    CHECK(idempotent.PreparePrefix(applied) == 21);
    assert(idempotent.IsPrepared(applied) == false);

    // Single-writer shortcut: no Prepare, but a repeated Commit must return the
    // same durable prefix and a contradictory write set must fail.
    twopc_service::CommitRequest single;
    single.set_kind(twopc_service::CommitRequest::REMOTE_SINGLE);
    single.set_commit_ts(7);
    single.set_transaction_id(mvcc_request.transaction_id());
    single.set_start_ts(mvcc_request.start_ts());
    single.mutable_mvcc()->set_home(0);
    single.mutable_mvcc()->set_local_id(mvcc_request.transaction_id());
    single.mutable_mvcc()->set_snapshot_ts(3);
    auto* single_item = single.add_item_id();
    single_item->set_table_id(0);
    single_item->set_page_no(1);
    single_item->set_slot_id(0);
    single.add_data(std::string("new\0", 4));
    single.add_deleted(false);
    prepared_2pc::SingleWrites singles;
    auto one = singles.Begin(single, &inserted);
    assert(one && inserted);
    auto same = singles.Begin(single, &inserted);
    assert(same == one && !inserted);
    auto contradictory = single;
    contradictory.mutable_data(0)->assign("old\0", 4);
    assert(!singles.Begin(contradictory, &inserted));
    contradictory = single;
    contradictory.set_commit_ts(8);
    CHECK(!singles.Begin(contradictory, &inserted));
    release.clear_identity();
    release.set_prepared(false);
    release.set_commit_ts(7);
    uint64_t prefix = 0;
    CHECK(!singles.AppliedPrefix(one, &prefix) && !singles.CanRelease(release));
    std::promise<void> duplicate_started;
    auto single_retry = std::async(std::launch::async, [&] {
        duplicate_started.set_value();
        return singles.WaitApplied(same);
    });
    duplicate_started.get_future().wait();
    CHECK(single_retry.wait_for(std::chrono::milliseconds(10)) == std::future_status::timeout);
    singles.Applied(one, 31);
    CHECK(single_retry.get() == 31);
    CHECK(singles.AppliedPrefix(one, &prefix) && prefix == 31);
    CHECK(singles.CanRelease(release));
    auto wrong_cts = release;
    wrong_cts.set_commit_ts(8);
    CHECK(!singles.CanRelease(wrong_cts));
    release.mutable_mvcc()->set_snapshot_ts(4);
    CHECK(!singles.CanRelease(release));
    std::cout << "PASS: v" << version << " prepared format, capacity, identity and context lifecycle\n";
}

static void CheckOnlineReplay(uint32_t version) {
    auto previous_dir = std::filesystem::current_path();
    char scratch[] = "/tmp/prepared-2pc-test-XXXXXX";
    assert(mkdtemp(scratch));
    std::filesystem::current_path(scratch);
    DiskManager disk;
    const auto request = Request(version);
    const auto table = request.writes(0).table_name();
    disk.create_file(table);
    const int table_fd = disk.open_file(table);
    RmFileHdr file_hdr{};
    file_hdr.record_size_ = sizeof(DataItem) + 4;
    file_hdr.num_pages_ = 2;
    file_hdr.num_records_per_page_ = 1;
    file_hdr.bitmap_size_ = 1;
    std::string page0(PAGE_SIZE, '\0');
    memcpy(&page0[OFFSET_FILE_HDR], &file_hdr, sizeof(file_hdr));
    disk.write_page(table_fd, 0, page0.data(), PAGE_SIZE);
    std::string page1(PAGE_SIZE, '\0');
    RmPageHdr page_hdr{};
    page_hdr.LLSN_ = 10;
    page_hdr.num_records_ = 1;
    memcpy(&page1[0], &page_hdr, sizeof(page_hdr));
    Bitmap::set(&page1[sizeof(RmPageHdr)], 0);
    const int tuple_offset = sizeof(RmPageHdr) + 1;
    const itemkey_t key = 7;
    memcpy(&page1[tuple_offset], &key, sizeof(key));
    DataItem item;
    item.table_id = 0;
    item.value_size = 4;
    item.lock = EXCLUSIVE_LOCKED;
    item.timeStamp = request.start_ts();
    memcpy(&page1[tuple_offset + sizeof(key)], &item, sizeof(item));
    memcpy(&page1[tuple_offset + sizeof(key) + sizeof(item)], "old!", 4);
    disk.write_page(table_fd, 1, page1.data(), PAGE_SIZE);
    {
        LogReplay replay(&disk, nullptr, "ycsb");
        LogManager logs(&disk, &replay);
        auto append = [&](const LogRecord& record) {
            logs.write_batch_log_to_disk(Encode(record));
            assert(replay.WaitUntilReplayed(std::chrono::seconds(5)));
        };
        PreparedLogRecord prepare(request);
        prepare.lsn_ = 11;
        append(prepare);
        std::string actual(PAGE_SIZE, '\0');
        disk.read_page(table_fd, 1, &actual[0], PAGE_SIZE);
        assert(actual == page1); // includes bitmap, lock bytes and page LSN

        // Subsequent UPDATE and LOCK still follow the original page LSN chain.
        std::string new_item(sizeof(DataItem) + 4, '\0');
        item.lock = UNLOCKED;
        item.commitTimeStamp = request.commit_ts();
        memcpy(&new_item[0], &item, sizeof(item));
        memcpy(&new_item[sizeof(item)], request.writes(0).value().data(), 4);
        RmRecord value(key, new_item.size(), &new_item[0]);
        UpdateLogRecord update(0, 1, 42, value, Rid{1, 0}, table);
        update.lsn_ = 12;
        update.prev_lsn_ = 10; // PREPARED did not advance the page to 11
        append(update);
        disk.read_page(table_fd, 1, &actual[0], PAGE_SIZE);
        assert(memcmp(actual.data() + tuple_offset + sizeof(key) + sizeof(item), "new\0", 4) == 0);
        memcpy(&page_hdr, actual.data(), sizeof(page_hdr));
        assert(page_hdr.LLSN_ == 12 && page_hdr.pre_LLSN_ == 10);
        LockLogRecord lock(0, 1, 43, 0, table, Rid{1, 0}, EXCLUSIVE_LOCKED, 300, 0, 1);
        lock.lsn_ = 13;
        lock.prev_lsn_ = 12;
        append(lock);
        BatchEndLogRecord batch(44, 1, 42);
        batch.lsn_ = 14;
        append(batch);
        disk.read_page(table_fd, 1, &actual[0], PAGE_SIZE);
        memcpy(&page_hdr, actual.data(), sizeof(page_hdr));
        assert(page_hdr.LLSN_ == 13 && page_hdr.pre_LLSN_ == 12);
        // The original vote bytes remain in the WAL after replay progress moves.
        auto vote = Encode(prepare);
        wal::Reader reader(LogReplay::LogFilePath(1));
        std::vector<char> retained;
        uint64_t offset = 0;
        assert(reader.ReadBatch(offset, replay.StreamTail(1).offset, retained));
        assert(std::string(retained.begin(), retained.end()) == vote);
    }
    disk.close_file(table_fd);
    std::filesystem::current_path(previous_dir);
    std::filesystem::remove_all(scratch);
    std::cout << "PASS: v" << version << " online PREPARED replay leaves page unchanged and advances to UPDATE/LOCK/BATCHEND\n";
}

static void CheckMultiStreamReplay() {
    const auto old_dir = std::filesystem::current_path();
    char scratch[] = "/tmp/multi-stream-replay-XXXXXX";
    assert(mkdtemp(scratch));
    std::filesystem::current_path(scratch);
    DiskManager disk;
    RmFileHdr fh{};
    fh.record_size_ = sizeof(DataItem) + sizeof(int);
    fh.num_pages_ = 2; fh.num_records_per_page_ = 1; fh.bitmap_size_ = 1;
    std::string header(PAGE_SIZE, '\0');
    memcpy(&header[OFFSET_FILE_HDR], &fh, sizeof(fh));
    std::string initial(PAGE_SIZE, '\0');
    RmPageHdr ph{}; ph.num_records_ = 1;
    memcpy(&initial[0], &ph, sizeof(ph));
    Bitmap::set(&initial[sizeof(RmPageHdr)], 0);
    const int tuple = sizeof(RmPageHdr) + 1;
    const itemkey_t key = 7;
    memcpy(&initial[tuple], &key, sizeof(key));
    DataItem item; item.value_size = sizeof(int); item.lock = UNLOCKED;
    memcpy(&initial[tuple + sizeof(key)], &item, sizeof(item));
    int fds[2];
    for (int i = 0; i < 2; ++i) {
        const std::string name = "replay_table_" + std::to_string(i);
        disk.create_file(name); fds[i] = disk.open_file(name);
        disk.write_page(fds[i], 0, header.data(), PAGE_SIZE);
        disk.write_page(fds[i], 1, initial.data(), PAGE_SIZE);
    }
    auto update = [&](int node, int table, LLSN lsn, LLSN prev, int value) {
        std::string bytes(sizeof(DataItem) + sizeof(value), '\0');
        item.table_id = table;
        memcpy(&bytes[0], &item, sizeof(item));
        memcpy(&bytes[sizeof(item)], &value, sizeof(value));
        RmRecord image(key, bytes.size(), &bytes[0]);
        UpdateLogRecord r(0, node, lsn, image, Rid{1, 0}, "replay_table_" + std::to_string(table));
        r.lsn_ = lsn; r.prev_lsn_ = prev;
        return Encode(r);
    };
    auto page = [&](int table) {
        std::string bytes(PAGE_SIZE, '\0');
        disk.read_page(fds[table], 1, &bytes[0], PAGE_SIZE);
        return bytes;
    };
    auto check = [&](int table, LLSN lsn, int value) {
        auto bytes = page(table); RmPageHdr actual{}; int v;
        memcpy(&actual, bytes.data(), sizeof(actual));
        memcpy(&v, bytes.data() + tuple + sizeof(key) + sizeof(item), sizeof(v));
        assert(actual.LLSN_ == lsn && v == value);
    };
    // A shorter second run leaves a valid, aligned old frame on disk.
    // Only the freshly published prefix may reach the online replayer.
    std::filesystem::create_directory("pool");
    uint64_t old_end;
    {
        LogReplay replay(&disk, nullptr, "ycsb");
        LogManager logs(&disk, &replay, "pool/BENCH");
        logs.InitializeStreams(1);
        CHECK(logs.initialized_segments() == 2);
        LogManager::WriteTiming first, second;
        logs.write_batch_log_to_disk(update(0, 0, 10, 0, 111), &first);
        logs.write_batch_log_to_disk(update(0, 0, 20, 10, 222), &second);
        const auto slow = [](uint64_t ns) { return ns >= LogManager::kSlowBatchNs; };
        CHECK(logs.max_sync_ns() == std::max(first.sync_ns, second.sync_ns));
        CHECK(logs.slow_sync_batches() == slow(first.sync_ns) + slow(second.sync_ns));
        CHECK(logs.slow_sync_ns() == (slow(first.sync_ns) ? first.sync_ns : 0)
                                 + (slow(second.sync_ns) ? second.sync_ns : 0));
        logs.ResetBenchmarkStats();
        CHECK(!logs.slow_sync_batches() && !logs.slow_sync_ns() && !logs.max_sync_ns());
        CHECK(replay.WaitUntilReplayed(std::chrono::seconds(5)));
        old_end = replay.StreamTail(0).offset;
        check(0, 20, 222);
    }
    disk.write_page(fds[0], 1, initial.data(), PAGE_SIZE);
    {
        LogReplay replay(&disk, nullptr, "ycsb");
        LogManager logs(&disk, &replay, "pool/BENCH", 3 * wal::kSegmentSize);
        logs.InitializeStreams(1);
        CHECK(logs.initialized_segments() == 1);  // Only the additional segment.
        CHECK(replay.DurableOffsets().empty());
        logs.write_batch_log_to_disk(update(0, 0, 10, 0, 333));
        CHECK(replay.WaitUntilReplayed(std::chrono::seconds(5)));
        check(0, 10, 333);
        wal::Reader reader("pool/BENCH_0");
        std::vector<char> payload;
        uint64_t pos = replay.StreamTail(0).offset;
        CHECK(!reader.ReadBatch(pos, pos, payload));
        CHECK(reader.ReadBatch(pos, old_end, payload) && pos == old_end);
    }
    disk.write_page(fds[0], 1, initial.data(), PAGE_SIZE);
    std::string final_pages[2];
    {
        LogReplay replay(&disk, nullptr, "ycsb");
        LogManager logs(&disk, &replay);
        logs.write_batch_log_to_disk(update(1, 0, 20, 10, 20));
        const bool first_read = replay.WaitUntilRead(1, std::chrono::seconds(5));
        CHECK(first_read);
        assert(replay.PendingRecords() == 1); check(0, 0, 0);
        logs.write_batch_log_to_disk(update(2, 1, 20, 0, 120));
        // Same page number in a different table must not share its dependency.
        const bool other_read = replay.WaitUntilRead(2, std::chrono::seconds(5));
        CHECK(other_read);
        check(1, 20, 120); check(0, 0, 0);
        logs.write_batch_log_to_disk(update(0, 0, 10, 0, 10));
        assert(replay.WaitUntilReplayed(std::chrono::seconds(5))); check(0, 20, 20);
        logs.write_batch_log_to_disk(update(1, 0, 50, 40, 50));
        logs.write_batch_log_to_disk(update(0, 0, 40, 30, 40));
        const bool later_read = replay.WaitUntilRead(5, std::chrono::seconds(5));
        CHECK(later_read);
        assert(replay.PendingRecords() == 2);
        logs.write_batch_log_to_disk(update(2, 0, 30, 20, 30));
        assert(replay.WaitUntilReplayed(std::chrono::seconds(5))); check(0, 50, 50);
        // INSERT/DELETE/LOCK participate in the same cross-file page chain.
        std::string insert_bytes(sizeof(DataItem) + sizeof(int), '\0');
        item.table_id = 0; item.lock = UNLOCKED; const int inserted_value = 80;
        memcpy(&insert_bytes[0], &item, sizeof(item));
        memcpy(&insert_bytes[sizeof(item)], &inserted_value, sizeof(inserted_value));
        RmRecord inserted(key, insert_bytes.size(), &insert_bytes[0]);
        InsertLogRecord ins(0, 1, 80, inserted, 1, 0, "replay_table_0");
        ins.lsn_ = 80; ins.prev_lsn_ = 70;
        DeleteLogRecord del(0, 0, 70, 0, "replay_table_0", 1, 0);
        del.lsn_ = 70; del.prev_lsn_ = 60;
        LockLogRecord lock(0, 2, 60, 0, "replay_table_0", Rid{1, 0}, EXCLUSIVE_LOCKED, 60, 2, 2);
        lock.lsn_ = 60; lock.prev_lsn_ = 50;
        logs.write_batch_log_to_disk(Encode(ins));
        logs.write_batch_log_to_disk(Encode(del));
        logs.write_batch_log_to_disk(Encode(lock));
        assert(replay.WaitUntilReplayed(std::chrono::seconds(5))); check(0, 80, 80);
        auto inserted_page = page(0); RmPageHdr inserted_header{};
        memcpy(&inserted_header, inserted_page.data(), sizeof(inserted_header));
        assert(inserted_header.num_records_ == 1 && Bitmap::is_set(inserted_page.data() + sizeof(RmPageHdr), 0));
        // Cross the replay read-buffer boundary using actual serialized records.
        std::string batch;
        for (int i = 0; i < 2000; ++i) {
            BatchEndLogRecord r(i, 0, i); r.lsn_ = 100 + i; batch += Encode(r);
        }
        logs.write_batch_log_to_disk(batch);
        assert(replay.WaitUntilReplayed(std::chrono::seconds(5)));
        assert(replay.RecordsRead() == 2009 && replay.RecordsReplayed() == 2009);
        assert(replay.DurableBytes() == replay.ReadBytes());
        assert(logs.get_logwrite_count() == logs.get_fdatasync_count());
        replay.Drain();
        final_pages[0] = page(0); final_pages[1] = page(1);
    }
    // Rebuild data from its original image using all three files, then repeat
    // restart without resetting pages to verify idempotence byte-for-byte.
    for (int i = 0; i < 2; ++i) disk.write_page(fds[i], 1, initial.data(), PAGE_SIZE);
    for (int repeat = 0; repeat < 2; ++repeat) {
        LogReplay replay(&disk, nullptr, "ycsb");
        assert(replay.WaitUntilReplayed(std::chrono::seconds(5)));
        assert(page(0) == final_pages[0] && page(1) == final_pages[1]);
        assert(replay.RecordsRead() == 2009 && replay.PendingRecords() == 0);
    }
    // Partial final record is discarded on restart, complete records retained.
    const std::string path = LogReplay::LogFilePath(2);
    const auto tail = wal::Recover(path);
    int fd = open(wal::SegmentPath(path, tail.offset / wal::kSegmentSize).c_str(), O_WRONLY);
    assert(pwrite(fd, "partial", 7, tail.offset % wal::kSegmentSize) == 7); close(fd);
    { LogReplay replay(&disk, nullptr, "ycsb"); assert(replay.WaitUntilReplayed(std::chrono::seconds(5))); }
    assert(wal::Recover(path).offset == tail.offset);
    // A complete record with a missing predecessor must fail recovery, not be
    // skipped or reported as caught up. Run the real replayer in a child.
    const auto broken = update(3, 0, 90, 89, 90);
    int broken_fd = open(LogReplay::LogFilePath(3).c_str(), O_CREAT | O_WRONLY, 0644);
    assert(write(broken_fd, broken.data(), broken.size()) == broken.size()); close(broken_fd);
    const pid_t child = fork(); assert(child >= 0);
    if (child == 0) { LogReplay replay(&disk, nullptr, "ycsb"); _exit(0); }
    int status; assert(waitpid(child, &status, 0) == child);
    assert(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
    std::filesystem::remove(LogReplay::LogFilePath(3));
    for (int i = 0; i < 2; ++i) disk.close_file(fds[i]);
    std::filesystem::current_path(old_dir);
    std::filesystem::remove_all(scratch);
    std::cout << "PASS: independent WAL streams, page-chain reorder, table isolation, buffer boundary, full replay, restart and partial tail\n";
}

static void CheckCrossSegmentRecovery() {
    char directory[] = "/tmp/wal-cross-segment-XXXXXX";
    CHECK(mkdtemp(directory));
    const std::string path = std::string(directory) + "/LOG_FILE_0";
    // Leave eight bytes for the next frame header in segment zero.
    const std::string first(wal::kSegmentSize - wal::kFrameHeaderSize - 8, 'a');
    const std::string second("a complete batch across the boundary");
    uint64_t first_end, end;
    {
        wal::Writer writer(path, 0);
        writer.Preallocate(3 * wal::kSegmentSize, wal::kSegmentSize);
        CHECK(writer.initialized_segments() == 3 && writer.end() == 0);
        writer.Append(first.data(), first.size());
        first_end = writer.end();
        const auto cost = writer.Append(second.data(), second.size());
        CHECK(cost.sync_calls == 2);
        end = writer.end();
    }
    CHECK(wal::Recover(path).offset == end);
    {
        wal::Reader reader(path);
        std::vector<char> bytes;
        uint64_t offset = first_end;
        CHECK(reader.ReadBatch(offset, end, bytes));
        CHECK(std::string(bytes.begin(), bytes.end()) == second && offset == end);
    }
    // Damage only the final payload byte of the cross-segment frame.
    const int fd = open(wal::SegmentPath(path, 1).c_str(), O_RDWR);
    CHECK(fd >= 0 && pwrite(fd, "!", 1, end - wal::kSegmentSize - 1) == 1);
    CHECK(fdatasync(fd) == 0);
    close(fd);
    const auto tail = wal::Recover(path);
    CHECK(tail.offset == first_end && tail.payload_bytes == first.size());
    {
        wal::Writer writer(path, tail.offset);
        writer.Preallocate(3 * wal::kSegmentSize, 2 * wal::kSegmentSize);
        CHECK(writer.end() == first_end);
        writer.Append(second.data(), second.size());
    }
    CHECK(wal::Recover(path).offset == end);
    std::filesystem::remove_all(directory);
}

int main() {
    EnableFatalChecks();
    CheckCompactVotes();
    CheckConfigAndProtocolSelection();
    CheckMultiStreamReplay();
    CheckCrossSegmentRecovery();
    for (auto version : {prepared_2pc::kParticipantReplyVersion, prepared_2pc::kProtocolVersion}) {
        CheckFormatAndContext(version);
        CheckOnlineReplay(version);
    }
}
