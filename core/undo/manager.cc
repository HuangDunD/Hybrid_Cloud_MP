#include "undo/manager.h"
#include "dtx/benchmark_stats.h"
#include <butil/logging.h>
#include <limits>
#include <ostream>
namespace undo {
namespace {
struct OpTimer {
    uint64_t start;
    std::atomic<uint64_t>& ns;
    std::atomic<uint64_t>& count;
    ~OpTimer() {
        ns.fetch_add(benchmark_stats::NowNs() - start, std::memory_order_relaxed);
        count.fetch_add(1, std::memory_order_relaxed);
    }
};
}  // namespace
Manager::Manager(std::string epoch, uint32_t node, Wal wal, PageAccess& access,
                 uint64_t max_pages, uint32_t recovered_pages)
    : epoch_(std::move(epoch)), node_(node),
      addressable_pages_((uint64_t(std::numeric_limits<page_id_t>::max()) - node - 1) /
                         MAX_REMOTE_NODE_NUM + 1),
      wal_(std::move(wal)), access_(access),
      next_page_(recovered_pages), max_pages_(max_pages) {
    CHECK(recovered_pages <= addressable_pages_);
    Validate(PageKey{PageKind::Undo, epoch_, node_, 1, 1});
    CHECK(wal_.enqueue);
}
bool Manager::AdmitNewWrite(const mvcc::Context& context, std::optional<WriteAddress> slot) {
    benchmark_stats::ScopedTimer undo_admit_time(benchmark_stats::undo_admit);
    auto segment = BeginWrite(context);
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    CHECK(!segment->finished);
    if (slot && segment->write_slots.count(*slot)) return true;
    const bool first = segment->tail.empty() && !segment->admitted;
    if (!slot && !first) return true;
    std::lock_guard<std::mutex> capacity(capacity_mutex_);
    const auto budget = max_pages_.load();
    if ((first && budget && next_page_.load() + admitted_without_page_.load() >= budget) ||
        next_page_.load() + reserved_pages_ >= addressable_pages_) {
        ++capacity_rejects_;
        return false;
    }
    if (slot) segment->write_slots.try_emplace(*slot);
    if (first) {
        segment->admitted = true;
        ++admitted_without_page_;
    }
    ++segment->page_credits;
    ++reserved_pages_;
    return true;
}
void Manager::RememberLockedRow(const mvcc::TxnId& txn, WriteAddress address, RowImage row) {
    auto segment = Get(txn);
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    auto& before = segment->write_slots.at(address);
    if (!before) before = std::make_shared<const RowImage>(std::move(row));
}
std::shared_ptr<const RowImage> Manager::LockedRow(const mvcc::TxnId& txn, WriteAddress slot) {
    auto segment = Get(txn);
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    const auto it = segment->write_slots.find(slot);
    return it == segment->write_slots.end() ? nullptr : it->second;
}
// Release has won the idempotency gate and all execution RPCs have completed.
Manager::LockedRows Manager::TakeLockedRows(const mvcc::TxnId& txn) {
    std::shared_ptr<Segment> segment;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = segments_.find(txn);
        if (it == segments_.end()) return {}; // missing-key writer never admitted a row
        segment = it->second;
    }
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    return std::move(segment->write_slots);
}
std::shared_ptr<Manager::Segment> Manager::BeginWrite(const mvcc::Context& context) {
    Validate(context.id);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = segments_.find(context.id);
    if (it != segments_.end()) {
        CHECK(it->second->context.snapshot == context.snapshot);
        return it->second;
    }
    benchmark_stats::ScopedTimer timer(benchmark_stats::undo_begin);
    return segments_.emplace(context.id, std::make_shared<Segment>(context)).first->second;
}
std::shared_ptr<Manager::Segment> Manager::Get(const mvcc::TxnId& txn) {
    Validate(txn);
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = segments_.find(txn);
    CHECK(it != segments_.end()) << "undo Begin required";
    return it->second;
}
struct Manager::AppendTimer {
    Manager& owner;
    uint64_t shard;
    uint64_t start = benchmark_stats::NowNs(), last = start;
    Path path = Rejected;
    std::array<uint64_t, Parts> ns{};
    void End(Part part, uint64_t now = benchmark_stats::NowNs()) {
        ns[part] += now - last;
        last = now;
    }
    ~AppendTimer() {
        End(Other);  // Includes local destruction and segment unlock, even on rejection.
        auto& row = owner.append_stats_[shard % owner.append_stats_.size()][path];
        for (size_t i = 0; i < Parts; ++i)
            row.ns[i].fetch_add(ns[i], std::memory_order_relaxed);
        row.count.fetch_add(1, std::memory_order_relaxed);
        owner.append_ns_.fetch_add(last - start, std::memory_order_relaxed);
        owner.append_count_.fetch_add(1, std::memory_order_relaxed);
    }
};

void Manager::DumpAppendStats(std::ostream& out) const {
    constexpr const char* paths[] = {"first", "existing", "rollover", "rejected"};
    constexpr const char* parts[] = {"prepare", "fetch", "fit", "build_redo", "enqueue",
                                     "page_apply", "release", "other"};
    for (size_t p = 0; p < Paths; ++p) {
        uint64_t count = 0;
        std::array<uint64_t, Parts> ns{};
        for (const auto& shard : append_stats_) {
            count += shard[p].count.load();
            for (size_t i = 0; i < Parts; ++i) ns[i] += shard[p].ns[i].load();
        }
        const auto prefix = std::string("undo_append_") + paths[p] + "_";
        out << prefix << "count=" << count << '\n';
        for (size_t i = 0; i < Parts; ++i)
            out << prefix << parts[i] << "_ns=" << ns[i] << '\n';
    }
}

uint64_t Manager::Apply(const mvcc::TxnId& txn, const Record& record, size_t record_bytes,
                        AppendPage& page, Page* frame, AppendTimer& timer) {
    const auto& key = page.header().key;
    const auto previous = page.header().lsn;
    const auto slot = page.header().count;
    CHECK(key.writer == node_ && key.epoch == epoch_);
    CHECK(frame->get_page_id().table_id == UNDO_TABLE_ID &&
          frame->get_page_id().page_no == PageNumber(key));
    // The WAL owns one copy. The caller's record remains valid even if the
    // log thread serializes and destroys its copy immediately after enqueue.
    const auto op = slot ? Operation::Append : Operation::FirstAppend;
    auto redo = std::make_unique<Redo>(op, key, txn, previous, slot, record, true, record_bytes);
    const auto enqueue_start = benchmark_stats::NowNs();
    const uint64_t lsn = wal_.enqueue(std::move(redo));
    const auto enqueued = benchmark_stats::NowNs();
    CHECK(lsn > previous);
    const auto old_used = page.header().used;
    page.Apply(txn, record, slot, previous, lsn);
    auto* dest = frame->get_data();
    const auto* src = page.image().data();
    if (op == Operation::FirstAppend) {
        // A new frame also needs the zero-filled unused tail.
        memcpy(dest, src, PAGE_SIZE);
    } else {
        // Prior entries are immutable. Local X protects the verified append cursor.
        memcpy(dest, src, kPageHeaderBytes);
        memcpy(dest + old_used, src + old_used, page.header().used - old_used);
    }
    frame->set_dirty(true);  // normal Lazy eviction/push waits for this page's WAL
    const auto applied = benchmark_stats::NowNs();
    timer.End(BuildRedo, enqueue_start);
    timer.End(Enqueue, enqueued);
    timer.End(PageApply, applied);
    benchmark_stats::undo_page_apply.Add(applied - enqueued);
    benchmark_stats::undo_redo_enqueue.Add(enqueued - enqueue_start);
    return lsn;
}
Ref Manager::Append(const mvcc::TxnId& txn, const RowImage& old,
                    std::optional<std::string_view> successor, std::optional<ValueChange>* change) {
    AppendTimer timer{*this, txn.local};
    auto segment = Get(txn);
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    CHECK(!segment->finished);
    CHECK(old.previous.empty() || old.previous.page.epoch == epoch_);
    Record record{segment->sequence + 1, segment->tail, {old.id, old.version, old.previous, {}}};
    const auto compared = record.SetOldValue(old.value, successor);
    if (change) *change = compared;
    // The compacted record is immutable across page selection, rollover and WAL construction.
    const auto record_bytes = EncodedRecordSize(record);
    for (;;) {
        std::unique_ptr<AppendPage> page;
        {
            std::lock_guard<std::mutex> guard(append_pages_mutex_);
            if (!append_pages_.empty()) {
                page = std::move(append_pages_.back());
                append_pages_.pop_back();
            }
        }
        const bool create = !page;
        if (create) {
            std::lock_guard<std::mutex> capacity(capacity_mutex_);
            if (segment->page_credits) {
                --segment->page_credits;
                --reserved_pages_;
            } else if (next_page_.load() + reserved_pages_ >= addressable_pages_) {
                ++capacity_rejects_;
                timer.path = Rejected;
                timer.End(Prepare);
                return {};
            }
            if (segment->admitted) {
                segment->admitted = false;
                --admitted_without_page_;
            }
            const auto number = ++next_page_;
            page = std::make_unique<AppendPage>(PageKey{PageKind::Undo, epoch_, node_, uint32_t(number), 1});
        }
        timer.End(Prepare);
        // This cursor is exclusively checked out. If the record cannot fit,
        // retire it without fetching, pinning and releasing a full page.
        if (!create) {
            const bool fits = page->Fits(record_bytes);
            timer.End(Fit);
            if (!fits) {
                timer.path = Rollover;
                continue;
            }
        }
        const auto& key = page->header().key;
        Page* frame = create ? access_.FetchUndoPage(key, true, true)
                             : access_.TryFetchLocalUndoPage(key);
        timer.End(Fetch);
        if (!frame) {
            CHECK(!create);
            continue;
        }
        const auto slot = page->header().count;
        if (!create) {
            // Verify identity, LSN and append position without scanning old entries or padding.
            CHECK(memcmp(frame->get_data(), page->image().data(), kPageHeaderBytes) == 0)
                << "resident undo header changed since the last writer append";
            timer.path = Existing;
        } else if (timer.path != Rollover) timer.path = First;
        timer.End(create ? Other : Fit);
        const auto lsn = Apply(txn, record, record_bytes, *page, frame, timer);
        timer.End(Other);
        access_.ReleaseUndoPage(key, true);
        timer.End(Release);
        if (segment->admitted) {
            std::lock_guard<std::mutex> capacity(capacity_mutex_);
            segment->admitted = false;
            --admitted_without_page_;
        }
        segment->sequence = record.sequence;
        segment->tail = {key, slot, 1, lsn};
        {
            std::lock_guard<std::mutex> guard(append_pages_mutex_);
            append_pages_.push_back(std::move(page));
        }
        return segment->tail;
    }
}
void Manager::Finish(const mvcc::TxnId& txn) {
    std::shared_ptr<Segment> segment;
    {
        std::lock_guard<std::mutex> guard(mutex_);
        auto it = segments_.find(txn);
        if (it == segments_.end()) return; // Already finished.
        segment = it->second;
    }
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    if (segment->finished) return;
    if (segment->page_credits || segment->admitted) {
        std::lock_guard<std::mutex> capacity(capacity_mutex_);
        CHECK(reserved_pages_ >= segment->page_credits);
        reserved_pages_ -= segment->page_credits;
        segment->page_credits = 0;
        if (segment->admitted) {
            segment->admitted = false;
            --admitted_without_page_;
        }
    }
    segment->write_slots.clear();
    segment->finished = true;
    std::lock_guard<std::mutex> guard(mutex_);
    segments_.erase(txn);
}
PageBytes Manager::LoadRef(const Ref& ref) {
    Validate(ref);
    CHECK(!ref.empty() && ref.page.epoch == epoch_);
    Page* frame = access_.FetchUndoPage(ref.page, false);
    PageBytes bytes;
    memcpy(bytes.data(), frame->get_data(), PAGE_SIZE);
    const auto header = Inspect(bytes);
    CHECK(header.key == ref.page && header.lsn >= ref.lsn);
    access_.ReleaseUndoPage(ref.page, false);
    return bytes;
}
Record Manager::Read(const Ref& ref, const RowId& expected) {
    OpTimer timer{benchmark_stats::NowNs(), read_ns_, read_count_};
    return undo::Read(LoadRef(ref), ref, expected);
}
Record Manager::ReadRollback(const Ref& ref, const mvcc::TxnId& txn, uint64_t sequence) {
    benchmark_stats::ScopedTimer undo_rollback_read_time(benchmark_stats::undo_rollback_read);
    OpTimer timer{benchmark_stats::NowNs(), read_ns_, read_count_};
    CHECK(ref.page.writer == node_);
    auto bytes = LoadRef(ref);
    auto record = ReadRecord(bytes, ref, &txn);
    CHECK(record.sequence == sequence);
    return record;
}
void Manager::ClearCache() {
    access_.ClearUndoCache();
}
Ref Manager::Tail(const mvcc::TxnId& txn) {
    auto segment = Get(txn);
    std::lock_guard<bthread::Mutex> lock(segment->mutex);
    return segment->tail;
}
}  // namespace undo
