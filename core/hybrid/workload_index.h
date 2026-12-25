#pragma once

#include <iosfwd>
#include <map>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>
#include "hybrid/transaction_templates.h"

namespace hybrid {
// One collected window, built by the coordinator and then shared read-only.
// Postings are template offsets. Attempts, visits and durations retain their
// original multiplicities even when many attempts have identical accesses.
class WorkloadIndex {
public:
    using PageKey = std::pair<int, int>; // table_id, page_id
    struct PageAccess {
        PageKey page;
        uint64_t reads = 0, writes = 0;
        bool changed = false;
    };
    struct TransactionEntry {
        Transaction record; // First observation, not an average latency.
        std::vector<PageAccess> pages;
        size_t count = 0;
        size_t unresolved = 0;
    };
    struct NodeCost { int node; PageCost record; };
    struct PageEntry {
        std::vector<size_t> transactions;
        std::vector<NodeCost> costs;
        std::set<int> homes;
    };
    using CommitKey = std::tuple<std::string, uint64_t, int, std::set<int>>; // protocol, version, home, writers
    struct CommitSample { uint64_t count = 0, ns = 0; };
    enum class Purpose { Replay, PricesOnly };

    explicit WorkloadIndex(uint64_t epoch, Purpose purpose = Purpose::Replay)
        : epoch_(epoch), purpose_(purpose) {}
    // The returned template is valid until the next append. Timing diagnostics
    // must be consumed before calling this method, which can take ownership.
    const Transaction& AppendTransaction(int node, Transaction& row);
    void AppendCosts(int node, ReadReply& rows);
    void Append(int node, ReadReply& rows);
    void Seal();
    bool WritePageCostReport(std::ostream& out) const;
    uint64_t Epoch() const { return epoch_; }
    const std::vector<TransactionEntry>& Transactions() const { return transactions_; }
    const std::map<PageKey, PageEntry>& Pages() const { return pages_; }
    const std::map<CommitKey, CommitSample>& Commits() const { return commits_; }
    size_t Attempts() const { return attempts_; }
    size_t PageAttempts(PageKey key) const;
    size_t TransactionPageCount() const { return transaction_page_count_; }
    size_t UnresolvedAccessCount() const { return unresolved_access_count_; }

private:
    uint64_t epoch_;
    Purpose purpose_;
    TransactionTemplates legacy_;
    std::map<int, std::vector<size_t>> wire_templates_;
    std::vector<TransactionEntry> transactions_;
    std::map<PageKey, PageEntry> pages_;
    std::map<CommitKey, CommitSample> commits_;
    size_t attempts_ = 0, transaction_page_count_ = 0, unresolved_access_count_ = 0;
};
} // namespace hybrid
