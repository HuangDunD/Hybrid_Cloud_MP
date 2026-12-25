#include "hybrid/cost_evaluator.h"
#include <cmath>
#include <stdexcept>

namespace hybrid {
uint64_t PricedAccessNs(const PageCost& sample, bool exclude_storage_fetch) {
    if (sample.storage_fetch_ns() > sample.total_ns())
        throw std::runtime_error("Hybrid storage time exceeds enclosing page access");
    return sample.total_ns() - (exclude_storage_fetch ? sample.storage_fetch_ns() : 0);
}

namespace {
std::set<int> Writers(const Transaction& transaction, const FixedRules& rules,
                      std::optional<WorkloadIndex::PageKey> candidate = {}, int target = -1) {
    std::set<int> writers;
    for (const auto& access : transaction.accesses()) {
        if (!access.changed()) continue;
        int executor = access.executor();
        if (access.page_id() >= 0) {
            const WorkloadIndex::PageKey page{access.table_id(), access.page_id()};
            const auto fixed = rules.find(page);
            if (fixed != rules.end()) executor = fixed->second;
            if (candidate && page == *candidate) executor = target;
        }
        writers.insert(executor);
    }
    return writers;
}
bool Distributed(const std::set<int>& writers, int home) {
    for (int node : writers) if (node != home) return true;
    return false;
}
bool ValidCost(double ns) { return std::isfinite(ns) && ns >= 0; }
} // namespace

FixEstimate CostEvaluator::EvaluateFixNewPage(WorkloadIndex::PageKey page, int target_node,
        const FixedRules& current_rules, const FixCostTable& costs) const {
    FixEstimate result;
    const auto found = index_.Pages().find(page);
    if (page.first < 0 || page.second < 0 || target_node < 0) {
        result.error = "invalid page or target node"; return result;
    }
    if (current_rules.count(page)) {
        result.error = "candidate page is already fixed in current_rules"; return result;
    }
    if (found == index_.Pages().end() || found->second.transactions.empty()) {
        result.error = "page has no observed transactions"; return result;
    }
    for (const auto& [key, node] : current_rules) if (key.first < 0 || key.second < 0 || node < 0) {
        result.error = "invalid current rule"; return result;
    }

    // The candidate must be observed in Fusion. Remote participant-side Fetch
    // and caller-side RPC times overlap, so never sum those as a Fusion baseline.
    std::set<int> sampled_nodes;
    double observed = 0;
    for (const auto& sample : found->second.costs) {
        const auto& c = sample.record;
        if (!c.count()) continue;
        const auto& op = c.operation();
        if (op.compare(0, 7, "remote_") == 0) {
            result.error = "candidate has remote-access samples; a Fusion baseline is required";
            return result;
        }
        const bool acquire = op == "acquire_read" || op == "acquire_write" || op == "acquire_upgrade";
        if (!acquire && op != "local_read" && op != "local_write") continue;
        sampled_nodes.insert(sample.node);
        const auto ns = PricedAccessNs(c, exclude_storage_fetch_);
        observed += ns;
        if (acquire) {
            result.acquire_ns += ns;
            result.transfer_log_wait_ns += c.log_wait_ns();
        }
    }

    std::set<std::string> missing;
    std::map<int, std::pair<uint64_t, uint64_t>> demand;
    // Group commit-path transitions, looking up each empirical bucket only once.
    using Transition = std::pair<FixCostTable::CommitKey, FixCostTable::CommitKey>;
    std::map<Transition, size_t> transitions;
    for (size_t number : found->second.transactions) {
        const auto& entry = index_.Transactions()[number];
        const auto& t = entry.record;
        const auto weight = entry.count;
        if (!t.complete()) { result.error = "incomplete transaction in observation"; return result; }
        result.affected_transactions += weight;
        for (const auto& visit : entry.pages) if (visit.page == page) {
            demand[t.home()].first += weight * visit.reads;
            demand[t.home()].second += weight * visit.writes;
            result.reads += weight * visit.reads; result.writes += weight * visit.writes;
        }
        if (!t.committed()) { result.aborted_transactions += weight; continue; }
        result.committed_transactions += weight;
        const auto original = Writers(t, {});
        const std::set<int> recorded(t.writers().begin(), t.writers().end());
        if (original != recorded) {
            result.error = "changed accesses do not cover the recorded writer set"; return result;
        }
        const auto before = Writers(t, current_rules);
        const auto after = Writers(t, current_rules, page, target_node);
        if (before == after) continue;
        result.participant_sets_changed += weight;
        const bool was_distributed = Distributed(before, t.home());
        const bool now_distributed = Distributed(after, t.home());
        result.added_distributed_transactions += weight * (!was_distributed && now_distributed);
        result.removed_distributed_transactions += weight * (was_distributed && !now_distributed);
        const FixCostTable::CommitKey from{before.size(), before.count(t.home()) != 0};
        const FixCostTable::CommitKey to{after.size(), after.count(t.home()) != 0};
        if (from != to) transitions[{from, to}] += weight;
    }

    double fixed = 0;
    bool have_observed = true, have_fixed = true;
    for (const auto& [home, visits] : demand) {
        if (!sampled_nodes.count(home)) {
            have_observed = false;
            missing.insert("Fusion page-access samples: home=" + std::to_string(home));
        }
        for (bool write : {false, true}) {
            const uint64_t count = write ? visits.second : visits.first;
            if (!count) continue;
            const auto cost = costs.access_ns[home != target_node][write];
            if (!cost || !ValidCost(*cost)) {
                have_fixed = false;
                missing.insert("fixed logical access: home=" + std::to_string(home) +
                    " target=" + std::to_string(target_node) + (write ? " write" : " read"));
            } else fixed += count * *cost;
        }
    }
    if (have_observed) result.observed_access_ns = observed;
    if (have_fixed) result.fixed_access_ns = fixed;
    if (have_observed && have_fixed) result.execution_saved_ns = observed - fixed;

    // Only the first page crosses from the Fusion to the calibrated window.
    double commit = current_rules.empty() ? costs.HomeShiftNs() : 0;
    bool have_commit = true;
    for (const auto& [transition, count] : transitions) {
        auto lookup = [&](FixCostTable::CommitKey path) -> std::optional<double> {
            const auto cost = costs.commit_ns.find(path);
            if (cost != costs.commit_ns.end() && ValidCost(cost->second)) return cost->second;
            have_commit = false;
            missing.insert("commit path: writers=" + std::to_string(path.first) +
                " home_writes=" + std::to_string(path.second));
            return {};
        };
        const auto before = lookup(transition.first), after = lookup(transition.second);
        if (before && after) commit += count * (*after - *before);
    }
    if (have_commit) result.commit_added_ns = commit;
    result.missing_costs.assign(missing.begin(), missing.end());
    if (result.execution_saved_ns && result.commit_added_ns)
        result.net_saved_ns = *result.execution_saved_ns - *result.commit_added_ns;
    return result;
}
FixEstimate CostEvaluator::EvaluateFixedPages(const FixedRules& rules, const FixCostTable& costs) const {
    FixEstimate result;
    double execution = 0;
    for (const auto& [page, target] : rules) {
        // Only reuse the execution term here: a single-page commit bucket may be
        // missing even when the joint configuration has a measured bucket.
        const auto one = EvaluateFixNewPage(page, target, {}, costs);
        if (!one.error.empty()) { result.error = one.error; return result; }
        if (!one.execution_saved_ns) {
            result.error = "missing page-access calibration"; return result;
        }
        execution += *one.execution_saved_ns;
    }
    return ReplayCommits(rules, costs, execution);
}

FixEstimate CostEvaluator::ReplayCommits(const FixedRules& rules, const FixCostTable& costs,
                                         double execution) const {
    FixEstimate result;
    double commit = rules.empty() ? 0 : costs.HomeShiftNs();
    // Visit each affected template once, even when several selected pages hit it.
    std::vector<unsigned char> affected(rules.empty() ? 0 : index_.Transactions().size());
    for (const auto& rule : rules) {
        for (size_t number : index_.Pages().at(rule.first).transactions) {
            if (!affected[number]) result.affected_transactions += index_.Transactions()[number].count;
            affected[number] = 1;
        }
    }
    for (size_t number = 0; number < affected.size(); ++number) {
        if (!affected[number]) continue;
        const auto& entry = index_.Transactions()[number];
        const auto& t = entry.record;
        const auto weight = entry.count;
        if (!t.committed()) { result.aborted_transactions += weight; continue; }
        result.committed_transactions += weight;
        const auto before = Writers(t, {}), after = Writers(t, rules);
        if (before == after) continue;
        result.participant_sets_changed += weight;
        const FixCostTable::CommitKey from{before.size(), before.count(t.home()) != 0};
        const FixCostTable::CommitKey to{after.size(), after.count(t.home()) != 0};
        if (from == to) continue;
        const auto a = costs.commit_ns.find(from), b = costs.commit_ns.find(to);
        if (a == costs.commit_ns.end() || b == costs.commit_ns.end() ||
            !ValidCost(a->second) || !ValidCost(b->second)) {
            result.error = "missing commit-path calibration"; return result;
        }
        commit += weight * (b->second - a->second);
    }
    result.execution_saved_ns = execution;
    result.commit_added_ns = commit;
    result.net_saved_ns = execution - commit;
    return result;
}
} // namespace hybrid
