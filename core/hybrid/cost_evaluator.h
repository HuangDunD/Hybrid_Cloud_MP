#pragma once

#include <optional>
#include <set>
#include <string>
#include <tuple>
#include "hybrid/workload_index.h"

namespace hybrid {
using FixedRules = std::map<WorkloadIndex::PageKey, int>;

// Storage RPCs are a subset of the measured access, never a separate visit.
uint64_t PricedAccessNs(const PageCost& sample, bool exclude_storage_fetch);

struct FixCostTable {
    // Phase-two request-weighted mean by [remote][write]. No samples means no price.
    std::optional<double> access_ns[2][2];
    // Total commit-path cost for a chosen protocol/environment, not per-participant cost.
    // (0,false): read-only; (1,true): home-only; (1,false): one remote writer.
    using CommitKey = std::pair<size_t, bool>; // distinct writers, home is a writer
    std::map<CommitKey, double> commit_ns;
    std::string distributed_protocol;
    bool home_from_calibration = false;
    bool home_from_feedback = false;
    // Complete successful Home writers in the Fusion window, including
    // transactions that will never touch a candidate page.
    uint64_t baseline_home_count = 0;
    double baseline_home_ns = 0;
    double HomeShiftNs() const {
        if ((!home_from_calibration && !home_from_feedback) || !baseline_home_count) return 0;
        return baseline_home_count * (commit_ns.at({1, true}) - baseline_home_ns);
    }
};

struct FixEstimate {
    size_t affected_transactions = 0;
    size_t committed_transactions = 0;
    size_t aborted_transactions = 0;
    size_t participant_sets_changed = 0;
    size_t added_distributed_transactions = 0; // newly requires a remote writer
    size_t removed_distributed_transactions = 0;
    uint64_t reads = 0, writes = 0;
    double acquire_ns = 0; // Subset of observed_access_ns after the same storage adjustment.
    double transfer_log_wait_ns = 0; // Already included in acquire_ns; never added again.
    std::optional<double> observed_access_ns;
    std::optional<double> fixed_access_ns;
    std::optional<double> execution_saved_ns;
    std::optional<double> commit_added_ns;
    std::optional<double> net_saved_ns;
    std::vector<std::string> missing_costs;
    std::string error;
};

// All values describe cumulative transaction work in this collected window, not TPS.
// current_rules are hypothetical changes relative to the supplied observation.
// Other pages' execution costs and transaction outcomes are assumed unchanged.
class CostEvaluator {
    const WorkloadIndex& index_;
    const bool exclude_storage_fetch_;
    // SearchPlan alone has already validated these exact (page, target)
    // prices against this window. Always replay the joint commit cost.
    friend class Optimizer;
    FixEstimate ReplayCommits(const FixedRules&, const FixCostTable&, double execution) const;
public:
    explicit CostEvaluator(const WorkloadIndex& index, bool exclude_storage_fetch = true)
        : index_(index), exclude_storage_fetch_(exclude_storage_fetch) {}
    FixEstimate EvaluateFixNewPage(WorkloadIndex::PageKey page, int target_node,
                                  const FixedRules& current_rules,
                                  const FixCostTable& costs) const;
    // Counters cover touched transactions. The nonempty plan also pays the
    // window-wide Home shift once, including writers outside that set.
    FixEstimate EvaluateFixedPages(const FixedRules&, const FixCostTable&) const;
};
} // namespace hybrid
