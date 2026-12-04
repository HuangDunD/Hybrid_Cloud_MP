#include "hybrid/workload_index.h"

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
} // namespace hybrid
