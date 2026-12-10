#pragma once

#include <iosfwd>
#include <map>
#include <utility>
#include <vector>
#include "hybrid/collection.pb.h"

namespace hybrid {
// One collected window, built by the coordinator and then shared read-only.
// Transaction numbers are vector offsets, never pointers into live DTX objects.
class WorkloadIndex {
public:
    using PageKey = std::pair<int, int>; // table_id, page_id
    struct PageAccess {
        PageKey page;
        uint64_t reads = 0, writes = 0;
        bool changed = false;
    };
    struct TransactionEntry {
        Transaction record; // Includes home, transaction ID, keys, executors and writers.
        std::vector<PageAccess> pages; // Unique pages; repeated visits retain their counts.
    };
    struct NodeCost { int node; PageCost record; };
    struct PageEntry {
        std::vector<size_t> transactions;
        std::vector<NodeCost> costs;
    };

    explicit WorkloadIndex(uint64_t epoch) : epoch_(epoch) {}
    // Consume each RPC cursor batch once, after any diagnostic export.
    void Append(int node, ReadReply& rows);
    bool WritePageCostReport(std::ostream& out) const;
    uint64_t Epoch() const { return epoch_; }
    const std::vector<TransactionEntry>& Transactions() const { return transactions_; }
    const std::map<PageKey, PageEntry>& Pages() const { return pages_; }
    size_t TransactionPageCount() const { return transaction_page_count_; }
    size_t UnresolvedAccessCount() const { return unresolved_access_count_; }

private:
    uint64_t epoch_;
    std::vector<TransactionEntry> transactions_;
    std::map<PageKey, PageEntry> pages_;
    size_t transaction_page_count_ = 0, unresolved_access_count_ = 0;
};
} // namespace hybrid
