#include "hybrid/optimizer.h"
#include <algorithm>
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
}

FixedRules Optimizer::RandomPages(size_t limit, double fraction, uint64_t seed) const {
    std::vector<std::pair<double, Page>> ranked;
    for (const auto& [page, entry] : baseline_.Pages()) {
        if (page.first >= 10000 || page.second <= 0 || entry.transactions.empty()) continue;
        double acquire = 0;
        for (const auto& sample : entry.costs)
            if (sample.record.operation().compare(0, 8, "acquire_") == 0)
                acquire += sample.record.total_ns();
        if (acquire > 0) ranked.emplace_back(-acquire, page);
    }
    std::sort(ranked.begin(), ranked.end());
    if (ranked.size() > limit) ranked.resize(limit);
    // Sample whole observed page-key groups. Independent key coins would mix
    // Fixed/Fusion on the same page and not calibrate the action we evaluate.
    std::mt19937_64 random(seed);
    FixedRules selected;
    for (const auto& [_, page] : ranked) {
        const double coin = double(random() >> 11) / double(uint64_t(1) << 53);
        if (coin >= fraction) continue;
        std::map<int, uint64_t> demand;
        for (size_t number : baseline_.Pages().at(page).transactions) {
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
        uint64_t version, const std::string& protocol, std::ostream& out) const {
    FixCostTable result; result.distributed_protocol = protocol;
    out << "kind\ttable\tpage\thome\ttarget\twrite\tcount\tmean_ns\n";
    for (const auto& [page, target] : pages) {
        std::map<std::pair<int, bool>, Sample> samples;
        const auto fixed = calibration.Pages().find(page);
        if (fixed != calibration.Pages().end()) {
            for (const auto& sample : fixed->second.costs) {
                const auto& c = sample.record;
                // Participant Fetch time is nested inside this remote timing.
                if (c.operation() == "remote_read" || c.operation() == "remote_write")
                    samples[{sample.node, c.operation() == "remote_write"}].Add(c.count(), c.total_ns());
            }
        }
        // Same-node accesses retain the existing local Fetch approximation.
        // No synthetic zero or cross-page fallback for unobserved combinations.
        for (const auto& sample : baseline_.Pages().at(page).costs) {
            const auto& c = sample.record;
            if (sample.node == target && (c.operation() == "local_read" || c.operation() == "local_write"))
                samples[{target, c.operation() == "local_write"}].Add(c.count(), c.total_ns());
        }
        for (const auto& [key, sample] : samples) if (sample.count) {
            result.access_ns[{page, key.first, target, key.second}] = sample.Mean();
            out << "access\t" << page.first << '\t' << page.second << '\t' << key.first << '\t'
                << target << '\t' << key.second << '\t' << sample.count << '\t' << sample.Mean() << '\n';
        }
    }
    std::map<FixCostTable::CommitKey, Sample> commits;
    auto observe = [&](const WorkloadIndex& index, bool baseline) {
        for (const auto& entry : index.Transactions()) {
            const auto& t = entry.record;
            if (!t.complete() || !t.committed()) continue;
            if (t.protocol() != protocol) throw std::runtime_error("mixed commit protocols in calibration");
            if (!baseline && t.rule_version() != version)
                throw std::runtime_error("transaction used a different calibration rule version");
            const std::set<int> writers(t.writers().begin(), t.writers().end());
            const bool local = writers.count(t.home());
            const bool distributed = writers.size() > size_t(local);
            // Keep the Fusion baseline for local paths, calibration for remote paths.
            if (distributed == baseline) continue;
            commits[{writers.size(), local}].Add(1, t.commit_ns());
        }
    };
    observe(baseline_, true); observe(calibration, false);
    for (const auto& [path, sample] : commits) {
        result.commit_ns[path] = sample.Mean();
        out << "commit\t-1\t-1\t" << path.second << '\t' << path.first << "\t-1\t"
            << sample.count << '\t' << sample.Mean() << '\n';
    }
    return result;
}

FixedRules Optimizer::Search(const FixedRules& candidates, const FixCostTable& costs,
        size_t group_size, size_t beam_width, std::ostream& out) const {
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
        usable[page] = target;
        seeds.emplace_back(-*e.execution_saved_ns, page);
    }
    std::sort(seeds.begin(), seeds.end());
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
                if (!expanded.count(rules)) expanded[rules] = evaluator.EvaluateFixedPages(rules, costs).net_saved_ns;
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
    out << "selected\t-1\t-1\t-1\tN/A\tN/A\t" << best_saved << "\tpages=" << best.size() << '\n';
    return best;
}
} // namespace hybrid
