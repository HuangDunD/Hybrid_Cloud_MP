#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <vector>
#include "hybrid/collection.pb.h"

namespace hybrid {
inline uint64_t NowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

// One collector per compute process. No page locks, RPC or file I/O here.
class Collector {
    struct Holds { std::mutex mutex; std::vector<Hold> rows; };
    std::array<Holds, 64> holds_;
    std::mutex mutex_;
    std::atomic<uint64_t> active_{0};
    uint64_t id_ = 0, pending_ = 0, start_ns_ = 0, stop_ns_ = 0;
    bool stopped_ = false;
    std::vector<Transaction> transactions_;
    std::vector<Hold> finished_holds_;
    std::vector<PageCost> costs_;
public:
    uint64_t Active() const { return active_.load(std::memory_order_relaxed); }
    bool Start(uint64_t id);
    bool Stop(uint64_t id, std::vector<PageCost> costs);
    // Close admissions before reading page-cost snapshots.
    bool Close(uint64_t id);
    uint64_t Begin();
    void Finish(Transaction transaction);
    void RecordHold(Hold row);
    void Read(const ReadRequest&, ReadReply&);
};
Collector& Local();

// Owned by the home DTX. Repeated TxExe calls append to the same observation.
class TransactionObservation {
    Transaction row_;
    std::map<std::pair<int, uint64_t>, int> keys_;
    uint64_t began_ = 0;
public:
    bool Active() const { return row_.hybrid_collect_epoch_id() != 0; }
    uint64_t Id() const { return row_.hybrid_collect_epoch_id(); }
    void Begin(int home, uint64_t txn, int mode, const std::string& protocol);
    void Visit(int table, uint64_t key, int page, int executor, bool write);
    void Changed(int table, uint64_t key, int page, int executor);
    void Finish(bool committed, uint64_t execute_ns, uint64_t commit_ns, uint64_t abort_ns,
                bool complete = true);
};
} // namespace hybrid
