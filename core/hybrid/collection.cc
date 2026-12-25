#include "hybrid/collection.h"
#include <algorithm>
#include <set>
#include <stdexcept>

namespace hybrid {
Collector& Local() { static Collector collector; return collector; }

bool Collector::Start(uint64_t id, uint64_t rule_version) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!id) return false;
    if (id == id_) return Active() == id && rule_version_ == rule_version;
    if (Active() || pending_ || (id_ && !stopped_)) return false;
    transactions_.clear(); costs_.clear();
    templates_ = {}; first_attempt_.clear();
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    permissions_ = {};
    permissions_logged_ = false;
#endif
    id_ = id; start_ns_ = NowNs(); stop_ns_ = 0; stopped_ = false;
    rule_version_ = rule_version;
    active_.store(id, std::memory_order_relaxed);
    opened_.notify_all();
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
    stopped_ = true;
    return true;
}
uint64_t Collector::Begin(uint64_t rule_version) {
    if (!Active()) return 0;
    std::lock_guard<std::mutex> lock(mutex_);
    if (rule_version_ && rule_version != rule_version_) return 0;
    const auto id = Active();
    if (id) ++pending_;
    return id;
}
Collector::Admission Collector::WaitBegin(uint64_t deadline_ns) {
    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::time_point(std::chrono::duration_cast<Clock::duration>(
        std::chrono::nanoseconds(deadline_ns)));
    std::unique_lock<std::mutex> lock(mutex_);
    if (!opened_.wait_until(lock, deadline, [this] { return training_finished_ || Active() != 0; })
        || training_finished_) return {};
    const auto now = NowNs();
    if (now >= deadline_ns) return {};
    ++pending_;
    return {id_, rule_version_, now};
}
void Collector::FinishTraining() {
    std::lock_guard<std::mutex> lock(mutex_);
    training_finished_ = true;
    opened_.notify_all();
}
uint64_t TransactionObservation::ReserveUntil(uint64_t deadline_ns) {
    if (Active() || Reserved()) throw std::logic_error("transaction already admitted");
    admission_ = Local().WaitBegin(deadline_ns);
    return admission_.time_ns;
}
void Collector::Finish(Transaction row, const PermissionWindow* sample) {
    const auto hash = TransactionTemplates::Hash(row);
    // Destroy redundant protobuf messages outside the collector lock.
    google::protobuf::RepeatedPtrField<Access> redundant;
    std::lock_guard<std::mutex> lock(mutex_);
    if (row.hybrid_collect_epoch_id() != id_) return;
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    // Reuse the existing finish lock. Only the per-attempt counters travel
    // through this call, with no extra protobuf payload retained in memory.
    if (sample && row.execution_parts_size()) {
        ++permissions_.rows;
        permissions_.read.Merge(sample->read);
        permissions_.write.Merge(sample->write);
    }
#endif
    const size_t slot = templates_.Intern(row, hash, first_attempt_.size(),
        [&](size_t i) -> const Transaction& { return transactions_[first_attempt_[i]]; });
    if (slot == first_attempt_.size()) first_attempt_.push_back(transactions_.size());
    else redundant.Swap(row.mutable_accesses());
    row.set_access_template(slot + 1);
    transactions_.push_back(std::move(row));
    --pending_;
}
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
bool Collector::TakePermissions(uint64_t id, PermissionWindow& out) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (id != id_ || !stopped_ || pending_ || permissions_logged_) return false;
    permissions_logged_ = true;
    out = permissions_;
    return true;
}
#endif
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
    if (!request.accept_templates()) {
        for (auto& row : *reply.mutable_transactions()) {
            if (!row.accesses_size()) {
                const auto& first = transactions_[first_attempt_.at(row.access_template() - 1)];
                row.mutable_accesses()->CopyFrom(first.accesses());
            }
            row.clear_access_template();
        }
    }
    reply.set_cost_cursor(append(costs_, request.cost_cursor(), reply.mutable_costs()));
    reply.set_done(stopped_ && !pending_ && reply.transaction_cursor() == transactions_.size() &&
                   reply.cost_cursor() == costs_.size());
}

void TransactionObservation::Begin(int home, uint64_t txn, int mode, const std::string& protocol, uint64_t rule_version) {
    if (Reserved() && admission_.version && admission_.version != rule_version)
        throw std::logic_error("Hybrid rules changed after admission");
    const auto id = Reserved() ? admission_.epoch : Local().Begin(rule_version);
    admission_ = {};
    if (!id) return;
    row_.Clear(); keys_.clear(); began_ = NowNs();
    row_.set_hybrid_collect_epoch_id(id); row_.set_home(home); row_.set_transaction_id(txn);
    row_.set_system_mode(mode); row_.set_protocol(protocol); row_.set_rule_version(rule_version);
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
                                    bool complete, uint64_t begin, uint64_t end_to_end) {
    if (!Active()) return;
    row_.set_committed(committed); row_.set_complete(complete);
    row_.set_execute_ns(execute); row_.set_commit_ns(commit); row_.set_abort_ns(abort);
    row_.set_total_ns(NowNs() - began_);
    row_.set_begin_ns(begin);
    row_.set_end_to_end_ns(end_to_end);
    std::set<int> writers;
    if (committed) for (const auto& access : row_.accesses()) if (access.changed()) writers.insert(access.executor());
    for (int node : writers) row_.add_writers(node);
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    Local().Finish(std::move(row_), &permissions_);
#else
    Local().Finish(std::move(row_));
#endif
    row_.Clear(); keys_.clear();
}
} // namespace hybrid
