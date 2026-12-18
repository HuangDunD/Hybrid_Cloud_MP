#include "hybrid/optimizer.h"
#include <algorithm>
#include <array>
#include <bitset>
#include <cmath>
#include <iomanip>
#include <limits>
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
    using Bitmap = std::bitset<Optimizer::kMaxCandidates>;
    std::vector<std::vector<size_t>> affected_; // candidate slot -> compressed write groups
    std::vector<size_t> page_order_;            // slots in FixedRules key order
    std::vector<std::array<std::optional<double>, 2>> delta_; // [remote writers][home writes]
    double rounding_unit_ = 0;

    // Page slots and writer IDs have unrelated cardinalities. The latter
    // are dense, so a small cluster needs just one word per writer set.
    template<size_t N>
    std::optional<double> Price(const Writes& w, const Bitmap& fixed) const {
        bool home = w.stays_at_home;
        std::bitset<N> seen;
        size_t remote = 0;
        for (auto slot : w.movable) {
            if (!fixed[slot]) home = true;
            else if (!seen[target_[slot]]) {
                seen.set(target_[slot]);
                ++remote;
            }
        }
        if (!remote) return 0.0;
        return delta_[remote][home];
    }

    std::optional<double> CommitDelta(const Writes& w, const Bitmap& fixed) const {
        if (delta_.size() <= 65) return Price<64>(w, fixed);
        return Price<Optimizer::kMaxCandidates>(w, fixed);
    }

public:
    FusionRuleCosts(const WorkloadIndex& baseline, const FixedRules& candidates,
                    const std::vector<std::pair<double, Page>>& ranked, const FixCostTable& costs)
        : affected_(ranked.size()) {
        if (ranked.size() > Optimizer::kMaxCandidates)
            throw std::invalid_argument("too many Hybrid search candidates");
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
        for (const auto& [key, count] : counts) {
            for (auto slot : key.second) affected_[slot].push_back(writes_.size());
            writes_.push_back({key.first, key.second, count});
        }
        for (const auto& entry : slots_) page_order_.push_back(entry.second);

        // Preprice each reachable writer count. A missing bucket must not
        // discard a partial state: another flip can make it priceable again.
        delta_.resize(nodes.size() + 1);
        const auto before = costs.commit_ns.find({1, true});
        double max_delta = 0;
        bool integral = true;
        for (size_t n = 1; n < delta_.size(); ++n) for (bool home : {false, true}) {
            const auto after = costs.commit_ns.find({n + home, home});
            if (before == costs.commit_ns.end() || after == costs.commit_ns.end()) continue;
            const double delta = after->second - before->second;
            delta_[n][home] = delta;
            max_delta = std::max(max_delta, std::abs(delta));
            integral &= std::trunc(delta) == delta;
        }
        // Bound roundoff per addition, including cancellation. Integer sums
        // that fit exactly need no slow path even on tie-heavy workloads.
        double magnitude = max_delta * baseline.Transactions().size();
        for (double value : saved_) {
            magnitude += std::abs(value);
            integral &= std::trunc(value) == value;
        }
        if (!integral || magnitude >= 0x1p52)
            rounding_unit_ = 8 * std::numeric_limits<double>::epsilon() * magnitude;
    }

    struct State {
        Bitmap fixed;
        double saved = 0;
        size_t missing = 0;
        size_t operations = 0;
        mutable std::optional<double> ordered;
    };

    size_t Slot(Page page) const { return slots_.at(page); }

    State Flip(const State& parent, size_t slot) const {
        State next = parent;
        next.fixed.flip(slot);
        next.ordered.reset();
        next.saved += next.fixed[slot] ? saved_[slot] : -saved_[slot];
        next.operations += 1 + 2 * affected_[slot].size();
        for (auto i : affected_[slot]) {
            const auto& w = writes_[i];
            if (auto old = CommitDelta(w, parent.fixed)) next.saved += w.transactions * *old;
            else --next.missing;
            if (auto now = CommitDelta(w, next.fixed)) next.saved -= w.transactions * *now;
            else ++next.missing;
        }
        return next;
    }

    // Preserve the original addition order for diagnostics and close calls.
    double Ordered(const State& state) const {
        if (state.ordered) return *state.ordered;
        double saved = 0;
        for (auto slot : page_order_) if (state.fixed[slot]) saved += saved_[slot];
        for (const auto& w : writes_)
            saved -= w.transactions * CommitDelta(w, state.fixed).value();
        state.ordered = saved;
        return saved;
    }

    int Compare(const State& a, const State& b) const {
        if (a.missing || b.missing) return int(!a.missing) - int(!b.missing);
        double x = a.saved, y = b.saved;
        if (rounding_unit_ && std::abs(x - y) <= rounding_unit_ *
            (a.operations + b.operations + 2 * (saved_.size() + writes_.size()))) {
            x = Ordered(a);
            y = Ordered(b);
        }
        return (x > y) - (x < y);
    }

    // Only group members can differ. Keep one common selected key after
    // each run of variable keys to distinguish a prefix from a later key.
    std::vector<size_t> TieOrder(const State& winner, const std::vector<Page>& group) const {
        Bitmap variable;
        for (const auto& page : group) variable.set(Slot(page));
        std::vector<size_t> order;
        order.reserve(2 * group.size());
        for (auto slot : page_order_) {
            if (variable[slot] || (winner.fixed[slot] && !order.empty() && variable[order.back()]))
                order.push_back(slot);
        }
        return order;
    }

    bool Better(const State& a, const State& b, const std::vector<size_t>& order) const {
        if (int cmp = Compare(a, b)) return cmp > 0;
        // FixedRules compares the sorted *selected* keys, including the case
        // where one list is a prefix of the other. Rank order is different.
        for (auto it = order.begin(); it != order.end(); ++it) {
            if (a.fixed[*it] == b.fixed[*it]) continue;
            const bool left = a.fixed[*it];
            const auto& other = left ? b.fixed : a.fixed;
            const bool more = std::any_of(it + 1, order.end(), [&](auto s) { return other[s]; });
            return left == more;
        }
        return false;
    }

    FixedRules Rules(const State& state, const FixedRules& candidates) const {
        FixedRules result;
        for (const auto& [page, slot] : slots_)
            if (state.fixed[slot]) result.emplace(page, candidates.at(page));
        return result;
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

FixedRules Optimizer::HotPages(const FixedRules& candidates, size_t limit) const {
    // WorkloadIndex counts each transaction once per page, including aborts.
    std::vector<std::pair<size_t, Page>> ranked;
    ranked.reserve(candidates.size());
    for (const auto& entry : candidates)
        ranked.emplace_back(baseline_.Pages().at(entry.first).transactions.size(), entry.first);
    const auto n = std::min(limit, ranked.size());
    std::partial_sort(ranked.begin(), ranked.begin() + n, ranked.end(), [](const auto& a, const auto& b) {
        return a.first != b.first ? a.first > b.first : a.second < b.second;
    });
    FixedRules sampled;
    for (size_t i = 0; i < n; ++i) {
        const auto& page = ranked[i].second;
        sampled.emplace(page, candidates.at(page));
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
        std::ostream& access_report, std::ostream& commit_report,
        bool calibration_home, uint64_t min_home_samples) const {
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
    std::map<FixCostTable::CommitKey, Sample> chosen;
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
            if (!fixed && path.first == 1 && path.second) {
                result.baseline_home_count = sample.count;
                result.baseline_home_ns = sample.Mean();
            }
            commit_report << (fixed ? "calibration" : "baseline") << '\t' << protocol << '\t'
                          << path.first << '\t' << path.second << '\t' << sample.count << '\t'
                          << sample.ns / 1e3 << '\t' << sample.Mean() / 1e3 << '\n';
            // Keep both raw windows in the report. Override only the Home-only
            // bucket when enough complete, successful samples were collected.
            if (fixed == (path.first > size_t(path.second))) {
                chosen[path] = sample;
            } else if (fixed && calibration_home && path.first == 1 && path.second &&
                       sample.count >= min_home_samples) {
                chosen[path] = sample;
                result.home_from_calibration = true;
            }
        }
    }
    for (const auto& [path, sample] : chosen) {
        result.commit_ns[path] = sample.Mean();
        legacy << "commit\t-1\t-1\t" << path.second << '\t' << path.first << "\t-1\t"
               << sample.count << '\t' << sample.Mean() << '\n';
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
    using State = FusionRuleCosts::State;
    // The Home shift is common to all nonempty plans. Charging it to the
    // first flip would prune sets of individually insufficient pages.
    const double shift = costs.HomeShiftNs();
    std::optional<State> best_nonempty;
    State winner;
    std::vector<State> beam, expanded;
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
        const auto tie_order = score.TieOrder(winner, group);
        beam.assign(1, winner);
        for (const auto& page : group) {
            const auto slot = score.Slot(page);
            expanded.clear();
            // Group pages are distinct. Keeping or flipping this new slot
            // cannot merge two different prefixes, so no dedup map is needed.
            for (const auto& state : beam) {
                expanded.push_back(state);
                expanded.push_back(score.Flip(state, slot));
            }
            std::sort(expanded.begin(), expanded.end(), [&](const State& a, const State& b) {
                return score.Better(a, b, tie_order);
            });
            // A cheaper calibrated window can make a slightly negative
            // relative score profitable, even when the empty prefix wins.
            if (shift < 0 && winner.fixed.none()) {
                for (const auto& state : expanded) {
                    if (state.missing || state.fixed.none()) continue;
                    if (!best_nonempty || score.Compare(state, *best_nonempty) > 0)
                        best_nonempty = state;
                    break;
                }
            }
            if (expanded.size() > beam_width) expanded.resize(beam_width);
            beam.swap(expanded);
        }
        if (!beam.empty() && score.Compare(beam.front(), winner) > 0) winner = beam.front();
    }
    if (winner.fixed.none() && best_nonempty) winner = *best_nonempty;
    auto best = score.Rules(winner, usable);
    const double relative = score.Ordered(winner);
    const double corrected = relative - (best.empty() ? 0 : shift);
    const auto exact = evaluator.EvaluateFixedPages(best, costs);
    if (!exact.net_saved_ns || std::abs(*exact.net_saved_ns - corrected) >
            1e-3 + 1e-8 * (std::abs(relative) + std::abs(shift)))
        throw std::runtime_error("search gain disagrees with baseline transaction replay");
    out << std::setprecision(15)
        << "proposal\t-1\t-1\t-1\t" << *exact.execution_saved_ns << '\t' << *exact.commit_added_ns
        << '\t' << *exact.net_saved_ns << "\tpages=" << best.size()
        << " home_shift_ns=" << (best.empty() ? 0 : shift) << '\n';
    if (*exact.net_saved_ns <= 0) best.clear();
    out << "selected\t-1\t-1\t-1\tN/A\tN/A\t" << (best.empty() ? 0 : *exact.net_saved_ns)
        << "\tpages=" << best.size() << '\n';
    return best;
}
} // namespace hybrid
