#include "hybrid/optimizer.h"
#include <algorithm>
#include <iomanip>
#include <cmath>
#include <random>
#include <stdexcept>

namespace hybrid {
namespace {
using Page = WorkloadIndex::PageKey;
struct Sample {
    uint64_t count = 0, ns = 0;
    void Add(uint64_t n, uint64_t time) { count += n; ns += time; }
    double Mean() const { return double(ns) / count; }
};

// A Fusion write starts at Home. For commit pricing two transactions are equivalent
// if the same candidate pages can move their writes and both retain (or lose)
// a Home writer. Compress those transactions once for all beam configurations.
class FusionRuleCosts {
    struct Writes {
        bool stays_at_home;
        std::vector<size_t> movable;
        size_t transactions;
    };
    std::map<Page, size_t> slots_;
    std::vector<size_t> target_;
    std::vector<double> saved_;
    std::vector<Writes> writes_;
    const FixCostTable& costs_;
public:
    FusionRuleCosts(const WorkloadIndex& baseline, const FixedRules& candidates,
                    const std::vector<std::pair<double, Page>>& ranked, const FixCostTable& costs)
        : costs_(costs) {
        std::map<int, size_t> nodes;
        for (const auto& [negative_saved, page] : ranked) {
            slots_[page] = target_.size();
            target_.push_back(nodes.emplace(candidates.at(page), nodes.size()).first->second);
            saved_.push_back(-negative_saved);
        }
        std::map<std::pair<bool, std::vector<size_t>>, size_t> counts;
        for (const auto& entry : baseline.Transactions()) {
            const auto& txn = entry.record;
            if (!txn.committed()) continue;
            bool home = false;
            std::vector<size_t> movable;
            for (const auto& a : txn.accesses()) {
                if (!a.changed()) continue;
                if (a.executor() != txn.home()) throw std::runtime_error("expected all-Fusion baseline");
                const Page page{a.table_id(), a.page_id()};
                const auto slot = slots_.find(page);
                if (slot == slots_.end() || candidates.at(page) == txn.home()) home = true;
                else movable.push_back(slot->second);
            }
            if (movable.empty()) continue;
            std::sort(movable.begin(), movable.end());
            movable.erase(std::unique(movable.begin(), movable.end()), movable.end());
            ++counts[{home, std::move(movable)}];
        }
        for (const auto& [key, count] : counts) writes_.push_back({key.first, key.second, count});
    }

    std::optional<double> Net(const FixedRules& rules) const {
        double saved = 0;
        std::vector<bool> fixed(target_.size());
        for (const auto& [page, node] : rules) {
            const auto slot = slots_.at(page);
            fixed[slot] = true;
            saved += saved_[slot];
        }
        // Distinct remote writers per transaction group, even when several pages share a target.
        std::vector<size_t> seen(target_.size());
        const auto before = costs_.commit_ns.find({1, true});
        for (size_t i = 0; i < writes_.size(); ++i) {
            const auto& w = writes_[i];
            size_t remote = 0;
            bool home = w.stays_at_home;
            for (auto slot : w.movable) {
                if (!fixed[slot]) home = true;
                else if (seen[target_[slot]] != i + 1) { seen[target_[slot]] = i + 1; ++remote; }
            }
            if (!remote) continue;
            const auto after = costs_.commit_ns.find({remote + home, home});
            if (before == costs_.commit_ns.end() || after == costs_.commit_ns.end()) return {};
            saved -= w.transactions * (after->second - before->second);
        }
        return saved;
    }
};
}

FixedRules Optimizer::Candidates() const {
    FixedRules selected;
    for (const auto& [page, entry] : baseline_.Pages()) {
        if (page.first >= 10000 || page.second <= 0 || entry.transactions.empty()) continue;
        std::map<int, uint64_t> demand;
        for (size_t number : entry.transactions) {
            const auto& t = baseline_.Transactions()[number];
            for (const auto& visit : t.pages) if (visit.page == page)
                demand[t.record.home()] += visit.reads + visit.writes;
        }
        int target = -1; uint64_t visits = 0;
        for (const auto& [node, count] : demand)
            if (count > visits) { target = node; visits = count; }
        if (target >= 0) selected[page] = target;
    }
    return selected;
}

// Sample distinct pages in proportion to the number of baseline transactions
// that touched them. Cold pages remain eligible without dominating the calibration.
FixedRules Optimizer::RandomPages(const FixedRules& candidates, size_t limit, double fraction, uint64_t seed) const {
    std::mt19937_64 random(seed);
    std::vector<std::pair<double, Page>> draw;
    for (const auto& [page, target] : candidates) {
        const double u = (1 + (random() >> 11)) / double(uint64_t(1) << 53);
        draw.emplace_back(-std::log(u) / baseline_.Pages().at(page).transactions.size(), page);
    }
    const auto n = std::min(limit, draw.size());
    std::partial_sort(draw.begin(), draw.begin() + n, draw.end());
    FixedRules sampled;
    for (size_t i = 0; i < n; ++i) {
        if (double(random() >> 11) / double(uint64_t(1) << 53) < fraction) {
            const auto page = draw[i].second;
            sampled.emplace(page, candidates.at(page));
        }
    }
    return sampled;
}

RuleSet Optimizer::Keys(const FixedRules& pages, uint64_t version, const std::string& protocol) const {
    RuleSet result; result.set_version(version); result.set_protocol(protocol);
    std::map<std::pair<int, uint64_t>, int> keys;
    for (const auto& [page, target] : pages)
        for (size_t number : baseline_.Pages().at(page).transactions)
            for (const auto& access : baseline_.Transactions()[number].record.accesses())
                if (access.table_id() == page.first && access.page_id() == page.second) {
                    const auto [it, inserted] = keys.emplace(std::make_pair(page.first, access.key()), target);
                    if (!inserted && it->second != target)
                        throw std::runtime_error("one observed key maps to conflicting page targets");
                }
    for (const auto& [id, target] : keys) {
        auto* key = result.add_keys(); key->set_table_id(id.first);
        key->set_key(id.second); key->set_target(target);
    }
    return result;
}

FixCostTable Optimizer::Calibrate(const WorkloadIndex& calibration, const FixedRules& pages,
        uint64_t version, const std::string& protocol, std::ostream& legacy,
        std::ostream& access_report, std::ostream& commit_report) const {
    FixCostTable result;
    result.distributed_protocol = protocol;
    legacy << "kind\ttable\tpage\thome\ttarget\twrite\tcount\tmean_ns\n" << std::setprecision(15);
    access_report << "route\toperation\tcount\ttotal_us\tus_per_call\n" << std::fixed << std::setprecision(6);
    commit_report << "phase\tprotocol\twriters\thome_writes\tcount\ttotal_us\tus_per_commit\n"
                  << std::fixed << std::setprecision(6);
    Sample samples[2][2];
    for (const auto& [page, target] : pages) {
        const auto entry = calibration.Pages().find(page);
        if (entry == calibration.Pages().end()) continue;
        for (const auto& [home, cost] : entry->second.costs) {
            const auto& op = cost.operation();
            const bool remote = home != target;
            const bool read = remote ? (op == "remote_read" || op == "remote_conflict_read")
                                     : (op == "local_read" || op == "acquire_read");
            const bool write = remote ? (op == "remote_write" || op == "remote_conflict_write")
                                      : (op == "local_write" || op == "acquire_write" || op == "acquire_upgrade");
            if (read || write) samples[remote][write].Add(cost.count(), cost.total_ns());
        }
    }
    for (bool remote : {false, true}) for (bool write : {false, true}) {
        const auto& sample = samples[remote][write];
        access_report << (remote ? "remote" : "local") << '\t' << (write ? "write" : "read")
                      << '\t' << sample.count << '\t' << sample.ns / 1e3 << '\t';
        if (sample.count) {
            result.access_ns[remote][write] = sample.Mean();
            access_report << *result.access_ns[remote][write] / 1e3;
            legacy << (remote ? "remote_access" : "local_access") << "\t-1\t-1\t-1\t-1\t"
                   << write << '\t' << sample.count << '\t' << sample.Mean() << '\n';
        } else {
            access_report << "N/A";
        }
        access_report << '\n';
    }
    for (bool fixed : {false, true}) {
        const auto& index = fixed ? calibration : baseline_;
        std::map<FixCostTable::CommitKey, Sample> commits;
        for (const auto& entry : index.Transactions()) {
            const auto& t = entry.record;
            if (!t.complete() || !t.committed()) continue;
            if (t.protocol() != protocol || (fixed && t.rule_version() != version))
                throw std::runtime_error("unexpected protocol or rule version in calibration");
            const std::set<int> writers(t.writers().begin(), t.writers().end());
            commits[{writers.size(), writers.count(t.home()) != 0}].Add(1, t.commit_ns());
        }
        for (const auto& [path, sample] : commits) {
            commit_report << (fixed ? "calibration" : "baseline") << '\t' << protocol << '\t'
                          << path.first << '\t' << path.second << '\t' << sample.count << '\t'
                          << sample.ns / 1e3 << '\t' << sample.Mean() / 1e3 << '\n';
            // Fusion supplies the original local path. Price every path with a remote
            // writer from the fixed calibration window. Both windows remain visible above.
            if (fixed == (path.first > size_t(path.second))) {
                result.commit_ns[path] = sample.Mean();
                legacy << "commit\t-1\t-1\t" << path.second << '\t' << path.first << "\t-1\t"
                       << sample.count << '\t' << sample.Mean() << '\n';
            }
        }
    }
    return result;
}

FixedRules Optimizer::Search(const FixedRules& candidates, const FixCostTable& costs,
        size_t limit, size_t group_size, size_t beam_width, std::ostream& out) const {
    CostEvaluator evaluator(baseline_);
    FixedRules usable;
    out << "kind\ttable\tpage\ttarget\texecution_saved_ns\tcommit_added_ns\tnet_saved_ns\treason\n";
    std::vector<std::pair<double, Page>> seeds;
    for (const auto& [page, target] : candidates) {
        const auto e = evaluator.EvaluateFixNewPage(page, target, {}, costs);
        out << "candidate\t" << page.first << '\t' << page.second << '\t' << target << '\t';
        auto emit = [&](const std::optional<double>& value) { if (value) out << *value; else out << "N/A"; out << '\t'; };
        emit(e.execution_saved_ns); emit(e.commit_added_ns); emit(e.net_saved_ns);
        out << e.error;
        for (const auto& missing : e.missing_costs) out << ' ' << missing;
        out << '\n';
        if (!e.error.empty() || !e.execution_saved_ns) continue;
        seeds.emplace_back(-*e.execution_saved_ns, page);
    }
    std::sort(seeds.begin(), seeds.end());
    if (seeds.size() > limit) seeds.resize(limit);
    for (const auto& seed : seeds) usable.emplace(seed.second, candidates.at(seed.second));
    const FusionRuleCosts score(baseline_, usable, seeds, costs);
    FixedRules best;
    double best_saved = 0;
    for (const auto& [_, seed] : seeds) {
        // Jointly reconsider pages sharing transactions, including already selected
        // pages. A seed need not remain Fixed in the winning configuration.
        std::map<Page, size_t> overlap;
        for (size_t number : baseline_.Pages().at(seed).transactions)
            for (const auto& visit : baseline_.Transactions()[number].pages)
                if (visit.page != seed && usable.count(visit.page)) ++overlap[visit.page];
        std::vector<std::pair<size_t, Page>> neighbors;
        for (const auto& [page, count] : overlap) neighbors.emplace_back(count, page);
        std::sort(neighbors.begin(), neighbors.end(), [](const auto& a, const auto& b) {
            return a.first != b.first ? a.first > b.first : a.second < b.second;
        });
        std::vector<Page> group{seed};
        for (const auto& [count, page] : neighbors) {
            if (group.size() == group_size) break;
            group.push_back(page);
        }
        struct State { FixedRules rules; std::optional<double> saved; };
        std::vector<State> beam{{best, best_saved}};
        for (const auto& page : group) {
            std::map<FixedRules, std::optional<double>> expanded;
            for (const auto& state : beam) for (bool fixed : {false, true}) {
                auto rules = state.rules;
                if (fixed) rules[page] = usable.at(page); else rules.erase(page);
                if (!expanded.count(rules)) expanded[rules] = score.Net(rules);
            }
            beam.clear();
            for (auto& [rules, saved] : expanded) beam.push_back({rules, saved});
            std::sort(beam.begin(), beam.end(), [](const State& a, const State& b) {
                if (bool(a.saved) != bool(b.saved)) return bool(a.saved);
                if (a.saved && a.saved != b.saved) return *a.saved > *b.saved;
                return a.rules < b.rules;
            });
            if (beam.size() > beam_width) beam.resize(beam_width);
        }
        if (!beam.empty() && beam.front().saved && *beam.front().saved > best_saved) {
            best = beam.front().rules; best_saved = *beam.front().saved;
        }
    }
    const auto exact = evaluator.EvaluateFixedPages(best, costs).net_saved_ns;
    if (!exact || std::abs(*exact - best_saved) > 1e-3 + 1e-8 * std::abs(best_saved))
        throw std::runtime_error("search gain disagrees with baseline transaction replay");
    out << "selected\t-1\t-1\t-1\tN/A\tN/A\t" << best_saved << "\tpages=" << best.size() << '\n';
    return best;
}
} // namespace hybrid
