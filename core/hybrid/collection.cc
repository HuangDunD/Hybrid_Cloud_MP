#include "hybrid/collection.h"
#include <algorithm>
#include <set>

namespace hybrid {
Collector& Local() { static Collector collector; return collector; }

bool Collector::Start(uint64_t id) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!id) return false;
    if (id == id_) return Active() == id;
    if (Active() || pending_ || (id_ && !stopped_)) return false;
    transactions_.clear(); finished_holds_.clear(); costs_.clear();
    for (auto& part : holds_) {
        std::lock_guard<std::mutex> guard(part.mutex);
        part.rows.clear();
    }
    id_ = id; start_ns_ = NowNs(); stop_ns_ = 0; stopped_ = false;
    active_.store(id, std::memory_order_relaxed);
    return true;
}
bool Collector::Close(uint64_t id) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!id || id != id_) return false;
    if (!stop_ns_) stop_ns_ = NowNs();
    active_.store(0, std::memory_order_relaxed);
    return true;
}
bool Collector::Stop(uint64_t id, std::vector<PageCost> costs) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!id || id != id_) return false;
    if (stopped_) return true;
    active_.store(0, std::memory_order_relaxed);
    if (!stop_ns_) stop_ns_ = NowNs();
    costs_ = std::move(costs);
    for (auto& part : holds_) {
        std::lock_guard<std::mutex> guard(part.mutex);
        for (auto& row : part.rows) finished_holds_.push_back(std::move(row));
        part.rows.clear();
    }
    stopped_ = true;
    return true;
}
uint64_t Collector::Begin() {
    if (!Active()) return 0;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto id = Active();
    if (id) ++pending_;
    return id;
}
void Collector::Finish(Transaction row) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (row.hybrid_collect_epoch_id() != id_) return;
    transactions_.push_back(std::move(row));
    --pending_;
}
void Collector::RecordHold(Hold row) {
    const auto id = row.hybrid_collect_epoch_id();
    if (!id || id != Active()) return;
    auto& part = holds_[(uint64_t(uint32_t(row.table_id())) * 131 + row.page_id()) % holds_.size()];
    std::lock_guard<std::mutex> lock(part.mutex);
    if (Active() == id) part.rows.push_back(std::move(row));
}
void Collector::Read(const ReadRequest& request, ReadReply& reply) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!request.hybrid_collect_epoch_id() || request.hybrid_collect_epoch_id() != id_) {
        reply.set_error("unknown collection"); return;
    }
    reply.set_ok(true); reply.set_collecting(Active() != 0 || !stopped_);
    reply.set_pending_transactions(pending_);
    reply.set_start_ns(start_ns_); reply.set_stop_ns(stop_ns_);
    // Cursor reads are repeatable. Keep the window until the next StartCollect.
    auto append = [](const auto& source, uint64_t cursor, auto* dest) {
        const auto end = std::min<uint64_t>(source.size(), cursor + 128);
        for (; cursor < end; ++cursor) *dest->Add() = source[cursor];
        return end;
    };
    reply.set_transaction_cursor(append(transactions_, request.transaction_cursor(), reply.mutable_transactions()));
    reply.set_hold_cursor(append(finished_holds_, request.hold_cursor(), reply.mutable_holds()));
    reply.set_cost_cursor(append(costs_, request.cost_cursor(), reply.mutable_costs()));
    reply.set_done(stopped_ && !pending_ && reply.transaction_cursor() == transactions_.size() &&
                   reply.hold_cursor() == finished_holds_.size() && reply.cost_cursor() == costs_.size());
}

void TransactionObservation::Begin(int home, uint64_t txn, int mode, const std::string& protocol) {
    const auto id = Local().Begin();
    if (!id) return;
    row_.Clear(); keys_.clear(); began_ = NowNs();
    row_.set_hybrid_collect_epoch_id(id); row_.set_home(home); row_.set_transaction_id(txn);
    row_.set_system_mode(mode); row_.set_protocol(protocol);
}
void TransactionObservation::Visit(int table, uint64_t key, int page, int executor, bool write) {
    if (!Active()) return;
    auto [it, inserted] = keys_.emplace(std::make_pair(table, key), row_.accesses_size());
    if (inserted) {
        auto* access = row_.add_accesses();
        access->set_table_id(table); access->set_key(key); access->set_page_id(page);
        access->set_executor(executor);
    }
    auto* access = row_.mutable_accesses(it->second);
    if (page > 0) access->set_page_id(page);
    if (write) access->set_writes(access->writes() + 1);
    else access->set_reads(access->reads() + 1);
}
void TransactionObservation::Changed(int table, uint64_t key, int page, int executor) {
    if (!Active()) return;
    auto it = keys_.find({table, key});
    if (it == keys_.end()) {
        Visit(table, key, page, executor, true);
        it = keys_.find({table, key});
    }
    auto* access = row_.mutable_accesses(it->second);
    access->set_changed(true); access->set_executor(executor);
    if (page > 0) access->set_page_id(page);
}
void TransactionObservation::Finish(bool committed, uint64_t execute, uint64_t commit, uint64_t abort,
                                    bool complete) {
    if (!Active()) return;
    row_.set_committed(committed); row_.set_complete(complete);
    row_.set_execute_ns(execute); row_.set_commit_ns(commit); row_.set_abort_ns(abort);
    row_.set_total_ns(NowNs() - began_);
    std::set<int> writers;
    if (committed) for (const auto& access : row_.accesses()) if (access.changed()) writers.insert(access.executor());
    for (int node : writers) row_.add_writers(node);
    Local().Finish(std::move(row_));
    row_.Clear(); keys_.clear();
}
} // namespace hybrid
