#include "hybrid/workload_index.h"
#include <array>
#include <iomanip>
#include <ostream>
#include <string_view>

namespace hybrid {
void WorkloadIndex::Append(int node, ReadReply& rows) {
    for (auto& record : *rows.mutable_transactions()) {
        const size_t transaction = transactions_.size();
        transactions_.emplace_back();
        auto& entry = transactions_.back();
        entry.record.Swap(&record);
        std::map<PageKey, PageAccess> visits;
        for (const auto& access : entry.record.accesses()) {
            // Unresolved accesses remain in the original transaction, but must
            // not create a shared fictitious page in the inverted index.
            if (access.page_id() < 0) { ++unresolved_access_count_; continue; }
            const PageKey page{access.table_id(), access.page_id()};
            auto& visit = visits[page];
            visit.page = page;
            visit.reads += access.reads();
            visit.writes += access.writes();
            visit.changed |= access.changed();
        }
        for (const auto& [page, visit] : visits) {
            entry.pages.push_back(visit);
            pages_[page].transactions.push_back(transaction);
        }
        transaction_page_count_ += entry.pages.size();
    }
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
        for (const auto txn : entry.transactions) by_home.try_emplace(transactions_[txn].record.home());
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
