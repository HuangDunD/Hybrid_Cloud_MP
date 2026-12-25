#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <vector>
#include "hybrid/transaction_templates.h"
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
#include "dtx/benchmark_stats.h"
#endif

namespace hybrid {
struct PermissionWindow {
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    uint64_t rows = 0;
    benchmark_stats::FetchBreakdown read, write;
#endif
};
inline uint64_t NowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

// One collector per compute process. No page locks, RPC or file I/O here.
class Collector {
    std::mutex mutex_;
    std::condition_variable opened_;
    std::atomic<uint64_t> active_{0};
    uint64_t id_ = 0, pending_ = 0, start_ns_ = 0, stop_ns_ = 0;
    uint64_t rule_version_ = 0;
    bool stopped_ = false;
    bool training_finished_ = false;
    TransactionTemplates templates_;
    std::vector<size_t> first_attempt_;
    std::vector<Transaction> transactions_;
    std::vector<PageCost> costs_;
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    PermissionWindow permissions_;
    bool permissions_logged_ = false;
#endif
public:
    uint64_t Active() const { return active_.load(std::memory_order_relaxed); }
    bool Start(uint64_t id, uint64_t rule_version = 0);
    bool Stop(uint64_t id, std::vector<PageCost> costs);
    // Close admissions before reading page-cost snapshots.
    bool Close(uint64_t id);
    uint64_t Begin(uint64_t rule_version = 0);
    // Admit before generating the next request. A successful reservation
    // counts as pending even if Close races with starting the MVCC snapshot.
    struct Admission {
        uint64_t epoch = 0, version = 0, time_ns = 0;
    };
    Admission WaitBegin(uint64_t deadline_ns);
    void FinishTraining();
    void Finish(Transaction transaction, const PermissionWindow* sample = nullptr);
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    bool TakePermissions(uint64_t id, PermissionWindow& out);
#endif
    void Read(const ReadRequest&, ReadReply&);
};
Collector& Local();

// Owned by the home DTX. Repeated TxExe calls append to the same observation.
class TransactionObservation {
    Transaction row_;
    Collector::Admission admission_;
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    PermissionWindow permissions_;
#endif
    std::map<std::pair<int, uint64_t>, int> keys_;
    uint64_t began_ = 0;
public:
    bool Active() const { return row_.hybrid_collect_epoch_id() != 0; }
    bool Reserved() const { return admission_.epoch != 0; }
    void CancelReservation() { admission_ = {}; }
    uint64_t ReserveUntil(uint64_t deadline_ns);
    uint64_t Id() const { return row_.hybrid_collect_epoch_id(); }
    void Begin(int home, uint64_t txn, int mode, const std::string& protocol, uint64_t rule_version = 0);
    void Visit(int table, uint64_t key, int page, int executor, bool write);
    void Changed(int table, uint64_t key, int page, int executor);
    template<class Timing> void RecordExecution(const Timing& timing) {
        auto* out = row_.mutable_execution_parts();
        out->Reserve(Timing::diagnostic_count);
        timing.ForEachDiagnostic([&](uint64_t ns) { out->Add(ns); });
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
        permissions_.read = timing.read;
        permissions_.write = timing.write;
#endif
    }
    void Finish(bool committed, uint64_t execute_ns, uint64_t commit_ns, uint64_t abort_ns,
                bool complete = true, uint64_t begin_ns = 0, uint64_t end_to_end_ns = 0);
};
} // namespace hybrid
