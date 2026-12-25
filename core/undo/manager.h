#pragma once
#include <array>
#include <iosfwd>
#include <functional>
#include <memory>
#include <map>
#include <mutex>
#include <atomic>
#include <optional>
#include <tuple>
#include <variant>
#include <vector>
#include <bthread/mutex.h>
#include "base/page.h"
#include "undo/redo.h"

// Each writer owns an interleaved sequence of undo pages; see PageNumber.
namespace undo {
struct Wal {
    std::function<uint64_t(std::unique_ptr<LogRecord>)> enqueue;
};
class PageAccess {
public:
    virtual ~PageAccess() = default;
    // Implemented by ComputeServer with rpc_lazy_fetch/release_*_page.
    // The returned frame remains protected until ReleaseUndoPage. The caller
    // must inspect the snapshot and check its key before using an existing page.
    virtual Page* FetchUndoPage(const PageKey&, bool exclusive, bool create = false) = 0;
    virtual Page* TryFetchLocalUndoPage(const PageKey&) = 0;
    virtual void ReleaseUndoPage(const PageKey&, bool exclusive) = 0;
    virtual void ClearUndoCache() = 0;
};
// One instance per compute node/epoch; its buffer is shared by all subsegments.
// It stores history, not transaction visibility or main-row write permissions.
class Manager {
public:
    Manager(std::string epoch, uint32_t node, Wal wal, PageAccess& access,
            uint64_t max_pages = 0, uint32_t recovered_pages = 0);
    Ref Append(const mvcc::TxnId& txn, const RowImage& old,
               std::optional<std::string_view> successor = std::nullopt,
               std::optional<ValueChange>* change = nullptr);
    void Finish(const mvcc::TxnId& txn);  // releases transaction-local chain and reservations
    Record Read(const Ref& ref, const RowId& expected);
    Record ReadRollback(const Ref& ref, const mvcc::TxnId& txn, uint64_t sequence);
    void ClearCache();
    Ref Tail(const mvcc::TxnId& txn);
    uint64_t AllocatedPages() const { return next_page_.load(); }
    // Admission is checked before a transaction's first write. Existing
    // segments with an undo page may keep appending (in-flight resources are
    // preserved); a new segment is refused once the configured page budget is
    // exhausted. It never overwrites or reuses an old page.
    using WriteSlot = std::tuple<table_id_t, page_id_t, int>;
    using LogicalKey = std::pair<table_id_t, itemkey_t>;
    using WriteAddress = std::variant<WriteSlot, LogicalKey>;
    using LockedRows = std::map<WriteAddress, std::shared_ptr<const RowImage>>;
    // A 2PC writer reserves one possible page for each distinct row before
    // Prepare. Lazy may still abort normally if a later append needs another page.
    bool AdmitNewWrite(const mvcc::Context& context, std::optional<WriteAddress> slot = std::nullopt);
    // A participant keeps the physical pre-image of a granted write until Release.
    void RememberLockedRow(const mvcc::TxnId&, WriteAddress, RowImage row);
    std::shared_ptr<const RowImage> LockedRow(const mvcc::TxnId&, WriteAddress);
    LockedRows TakeLockedRows(const mvcc::TxnId&);
    void SetCapacityForTest(uint64_t pages) { max_pages_ = pages; }
    bool HasPageBudget() const { return max_pages_.load(std::memory_order_relaxed) != 0; }
    uint64_t CapacityRejects() const { return capacity_rejects_.load(); }
    uint64_t AdmittedReservations() const { return admitted_without_page_.load(); }
    uint64_t AppendCount() const { return append_count_.load(); }
    uint64_t AppendNs() const { return append_ns_.load(); }
    uint64_t ReadCount() const { return read_count_.load(); }
    uint64_t ReadNs() const { return read_ns_.load(); }
    // Kept for compatibility with historical benchmark reports.
    uint64_t SealCount() const { return 0; }
    uint64_t SealNs() const { return 0; }
    void DumpAppendStats(std::ostream&) const;
    void ResetBenchmarkStats() {
        for (auto& paths : append_stats_)
            for (auto& path : paths) {
                path.count = 0;
                for (auto& ns : path.ns) ns = 0;
            }
        capacity_rejects_ = 0;
        append_count_ = 0;
        append_ns_ = 0;
        read_count_ = 0;
        read_ns_ = 0;
    }

private:
    friend struct ManagerAddressLimitTest;
    struct Segment {
        explicit Segment(mvcc::Context c) : context(std::move(c)) {}
        bthread::Mutex mutex;
        const mvcc::Context context;
        uint64_t sequence = 0;
        Ref tail;
        bool finished = false;
        bool admitted = false;
        uint64_t page_credits = 0;
        LockedRows write_slots;
    };
    std::shared_ptr<Segment> BeginWrite(const mvcc::Context& context);
    std::shared_ptr<Segment> Get(const mvcc::TxnId& txn);
    PageBytes LoadRef(const Ref& ref);
    enum Path { First, Existing, Rollover, Rejected, Paths };
    enum Part { Prepare, Fetch, Fit, BuildRedo, Enqueue, PageApply, Release, Other, Parts };
    struct alignas(64) AppendStats {
        std::atomic<uint64_t> count{0};
        std::array<std::atomic<uint64_t>, Parts> ns{};
    };
    // Spread writes across cache lines instead of serializing all workers on each part.
    std::array<std::array<AppendStats, Paths>, 32> append_stats_{};
    struct AppendTimer;
    uint64_t Apply(const mvcc::TxnId& txn, const Record& record, size_t record_bytes,
                   AppendPage& page, Page* frame, AppendTimer& timer);
    const std::string epoch_;
    const uint32_t node_;
    const uint64_t addressable_pages_;
    Wal wal_;
    PageAccess& access_;
    std::atomic<uint64_t> next_page_{0};
    std::atomic<uint64_t> max_pages_{0};
    std::atomic<uint64_t> admitted_without_page_{0};
    std::atomic<uint64_t> capacity_rejects_{0};
    std::atomic<uint64_t> append_count_{0}, append_ns_{0};
    std::atomic<uint64_t> read_count_{0}, read_ns_{0};
    // Checked out under this mutex, then visited through the local X fast path.
    // The pool starts empty after recovery; historical pages are never reopened.
    std::mutex append_pages_mutex_;
    std::vector<std::unique_ptr<AppendPage>> append_pages_;
    std::mutex capacity_mutex_;
    uint64_t reserved_pages_ = 0;  // protected by capacity_mutex_
    std::mutex mutex_;
    std::map<mvcc::TxnId, std::shared_ptr<Segment>> segments_;
};
}  // namespace undo
