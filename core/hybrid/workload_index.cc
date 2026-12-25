#include "hybrid/workload_index.h"
#include <array>
#include <iomanip>
#include <ostream>
#include <string_view>
#include <stdexcept>

namespace hybrid {
const Transaction& WorkloadIndex::AppendTransaction(int node, Transaction& record) {
    size_t number = transactions_.size();
    if (const auto id = record.access_template()) {
        auto& slots = wire_templates_[node];
        if (record.hybrid_collect_epoch_id() != epoch_ || id > slots.size() + 1)
            throw std::runtime_error("unknown Hybrid transaction template");
        if (id == slots.size() + 1) {
            slots.push_back(number);
        } else {
            number = slots[id - 1];
            if (record.accesses_size() || !SameTransactionKind(record, transactions_[number].record))
                throw std::runtime_error("inconsistent Hybrid transaction template");
        }
    } else {
        // Self-contained rows from older nodes or an offline recording.
        number = legacy_.Intern(record, TransactionTemplates::Hash(record), number,
            [&](size_t i) -> const Transaction& { return transactions_[i].record; });
    }
    if (record.complete() && record.committed()) {
        auto& sample = commits_[{record.protocol(), record.rule_version(), record.home(),
            std::set<int>(record.writers().begin(), record.writers().end())}];
        ++sample.count;
        sample.ns += record.commit_ns();
    }
    if (number == transactions_.size()) {
        transactions_.emplace_back();
        auto& entry = transactions_.back();
        entry.record.Swap(&record);
        std::map<PageKey, PageAccess> visits;
        for (const auto& access : entry.record.accesses()) {
            if (access.page_id() < 0) { ++entry.unresolved; continue; }
            const PageKey page{access.table_id(), access.page_id()};
            if (purpose_ == Purpose::PricesOnly) {
                // Preserve zero-cost rows in the page report without grouping
                // keys into page visits or keeping any replay postings.
                pages_[page].homes.insert(entry.record.home());
                continue;
            }
            auto& visit = visits[page];
            visit.page = page;
            visit.reads += access.reads();
            visit.writes += access.writes();
            visit.changed |= access.changed();
        }
        entry.pages.reserve(visits.size());
        for (const auto& [page, visit] : visits) {
            auto& dest = pages_[page];
            dest.homes.insert(entry.record.home());
            entry.pages.push_back(visit);
            dest.transactions.push_back(number);
            ++transaction_page_count_;
        }
    }
    auto& entry = transactions_[number];
    ++entry.count;
    ++attempts_;
    unresolved_access_count_ += entry.unresolved;
    return entry.record;
}

size_t WorkloadIndex::PageAttempts(PageKey page) const {
    size_t attempts = 0;
    for (auto id : pages_.at(page).transactions) attempts += transactions_[id].count;
    return attempts;
}

void WorkloadIndex::Seal() {
    legacy_ = TransactionTemplates{};
    wire_templates_.clear();
    // All attempts have been exported. Calibration needs only commit and page costs.
    if (purpose_ == Purpose::PricesOnly) std::vector<TransactionEntry>().swap(transactions_);
}

void WorkloadIndex::Append(int node, ReadReply& rows) {
    for (auto& row : *rows.mutable_transactions()) AppendTransaction(node, row);
    AppendCosts(node, rows);
}

void WorkloadIndex::AppendCosts(int node, ReadReply& rows) {
    for (auto& record : *rows.mutable_costs()) {
        auto& costs = pages_[{record.table_id(), record.page_id()}].costs;
        costs.push_back({node, {}});
        costs.back().record.Swap(&record);
    }
}

bool WorkloadIndex::WritePageCostReport(std::ostream& out) const {
    enum Route { Local, Ownership, Remote, RouteCount };
    static constexpr const char* names[RouteCount] = {"local_rw", "ownership_transfer", "2pc_remote_rw"};
    static const std::map<std::string_view, Route> routes = {
        {"local_read", Local}, {"local_write", Local}, {"txn_lock_local", Local},
        {"acquire_read", Ownership}, {"acquire_write", Ownership}, {"acquire_upgrade", Ownership},
        {"txn_lock_ownership", Ownership},
        {"remote_read", Remote}, {"remote_write", Remote}, {"remote_conflict_read", Remote},
        {"remote_conflict_write", Remote}, {"txn_lock_remote", Remote},
    };
    struct Totals {
        uint64_t calls = 0, ns = 0, log_wait_ns = 0, log_wait_count = 0;
        uint64_t storage_ns = 0, storage_count = 0;
        uint64_t lock_calls = 0, lock_ns = 0, rejected = 0, rejected_after_transfer = 0;
    };
    out << "node\ttable\tpage\toperation\tcount\ttotal_us\tus_per_call"
           "\ttxn_lock_acquire_count\ttxn_lock_acquire_us\ttxn_lock_us_per_acquire"
           "\tlock_rejected_count\trejected_after_page_transfer_count"
           "\tlog_wait_us\tlog_wait_us_per_call\tlog_wait_count"
           "\tstorage_fetch_count\tstorage_fetch_us\tnon_storage_us\tnon_storage_us_per_call\n"
        << std::fixed << std::setprecision(3);
    for (const auto& [page, entry] : pages_) {
        std::map<int, std::array<Totals, RouteCount>> by_home;
        for (auto home : entry.homes) by_home.try_emplace(home);
        for (const auto& [node, cost] : entry.costs) {
            const auto route = routes.find(cost.operation());
            if (route == routes.end()) return false;
            auto& sum = by_home[node][route->second];
            if (cost.operation().compare(0, 9, "txn_lock_") == 0) {
                sum.lock_calls += cost.count();
                sum.lock_ns += cost.total_ns();
                sum.rejected += cost.lock_rejected_count();
                sum.rejected_after_transfer += cost.rejected_after_page_transfer_count();
            } else {
                sum.calls += cost.count();
                if (cost.storage_fetch_ns() > cost.total_ns()) return false;
                sum.storage_ns += cost.storage_fetch_ns();
                sum.storage_count += cost.storage_fetch_count();
                sum.ns += cost.total_ns();
                sum.log_wait_ns += cost.log_wait_ns();
                sum.log_wait_count += cost.log_wait_count();
            }
        }
        for (const auto& [node, totals] : by_home) {
            for (size_t route = 0; route < totals.size(); ++route) {
                const auto& sum = totals[route];
                const auto total_us = sum.ns / 1000.0L;
                const auto lock_us = sum.lock_ns / 1000.0L;
                out << node << '\t' << page.first << '\t' << page.second << '\t' << names[route]
                    << '\t' << sum.calls << '\t' << total_us << '\t';
                if (sum.calls) out << total_us / sum.calls;
                out << '\t' << sum.lock_calls << '\t' << lock_us << '\t';
                if (sum.lock_calls) out << lock_us / sum.lock_calls;
                out << '\t' << sum.rejected << '\t' << sum.rejected_after_transfer;
                if (route == Ownership) {
                    const auto wait_us = sum.log_wait_ns / 1000.0L;
                    out << '\t' << wait_us << '\t';
                    if (sum.calls) out << wait_us / sum.calls;
                    out << '\t' << sum.log_wait_count;
                } else {
                    out << "\t\t\t";
                }
                const auto net_us = (sum.ns - sum.storage_ns) / 1000.0L;
                out << '\t' << sum.storage_count << '\t' << sum.storage_ns / 1000.0L << '\t' << net_us << '\t';
                if (sum.calls) out << net_us / sum.calls;
                out << '\n';
            }
        }
    }
    return out.good();
}
} // namespace hybrid
