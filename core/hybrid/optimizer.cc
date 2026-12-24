#include "hybrid/optimizer.h"
#include "hybrid/search_groups.h"
#include <algorithm>
#include <array>
#include <bitset>
#include <chrono>
#include <cmath>
#include <iomanip>
#include <iostream>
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
    long double ordered_error_ = 0;
    long double increment_error_ = 0;
    mutable size_t full_scores_ = 0;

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
        // At each update a pattern contributes either its old charge, zero or
        // its new charge. This bounds the sums even during cancellation. Use
        // separate error budgets for a canonical double sum and the longer
        // incremental path. Both use the same double-valued terms.
        long double magnitude = static_cast<long double>(max_delta) * baseline.Transactions().size();
        for (double value : saved_) {
            magnitude += std::abs(value);
            integral &= std::trunc(value) == value;
        }
        if (!integral || magnitude >= 0x1p52) {
            ordered_error_ = 8 * std::numeric_limits<double>::epsilon() * magnitude *
                             (saved_.size() + writes_.size());
            increment_error_ = 8 * std::numeric_limits<long double>::epsilon() * magnitude;
        }
    }

    struct State {
        Bitmap fixed;
        long double saved = 0;
        size_t missing = 0;
        size_t operations = 0;
        mutable std::optional<double> ordered;
    };

    size_t Slot(Page page) const { return slots_.at(page); }
    size_t FullScores() const { return full_scores_; }
    double PageExecution(Page page) const { return saved_[Slot(page)]; }

    bool Independent(size_t slot) const {
        return affected_[slot].empty() && std::isfinite(saved_[slot]) &&
               std::abs(saved_[slot]) > 2 * ordered_error_;
    }

    bool AllIndependent() const {
        return writes_.empty() && std::all_of(page_order_.begin(), page_order_.end(),
                                             [&](size_t slot) { return Independent(slot); });
    }

    // Price the dense starting point once. Set only real slots, and count
    // unpriced writer patterns just as Flip does for a partial plan.
    State AllFixed() const {
        State state;
        for (auto slot : page_order_) {
            state.fixed.set(slot);
            state.saved += saved_[slot];
        }
        for (const auto& w : writes_) {
            if (auto delta = CommitDelta(w, state.fixed)) state.saved -= w.transactions * *delta;
            else ++state.missing;
        }
        state.operations = page_order_.size() + writes_.size();
        return state;
    }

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

    // With no movable writes in the entire group, each prefix has a unique
    // best choice if every page's gain exceeds the possible rounding error
    // of two canonical scores. This is also the prefix every beam retains.
    // Keep mixed groups and near-zero pages on the normal tie-breaking path.
    bool SolveIndependentGroup(State& winner, const std::vector<Page>& group) const {
        for (const auto& page : group) if (!Independent(Slot(page))) return false;
        for (const auto& page : group) {
            const auto slot = Slot(page);
            if (winner.fixed[slot] != (saved_[slot] > 0))
                winner = Flip(winner, slot);
        }
        return true;
    }

    double Execution(const State& state) const {
        double saved = 0;
        for (auto slot : page_order_) if (state.fixed[slot]) saved += saved_[slot];
        return saved;
    }

    // Preserve the original addition order for diagnostics and close calls.
    double Ordered(const State& state) const {
        if (state.ordered) return *state.ordered;
        ++full_scores_;
        double saved = Execution(state);
        for (const auto& w : writes_)
            saved -= w.transactions * CommitDelta(w, state.fixed).value();
        state.ordered = saved;
        return saved;
    }

    int Compare(const State& a, const State& b) const {
        if (a.missing || b.missing) return int(!a.missing) - int(!b.missing);
        long double x = a.saved, y = b.saved;
        if (ordered_error_ && std::abs(x - y) <=
            2 * ordered_error_ + increment_error_ * (a.operations + b.operations)) {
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
        bool calibration_home, uint64_t min_home_samples,
        const FixCostTable* previous, uint32_t feedback_min_samples) const {
    if (previous && (!feedback_min_samples || previous->distributed_protocol != protocol))
        throw std::invalid_argument("invalid feedback threshold or protocol");
    // Start from the first round. A rare or absent bucket keeps its prior price.
    FixCostTable result = previous ? *previous : FixCostTable{};
    result.distributed_protocol = protocol;
    legacy << "kind\ttable\tpage\thome\ttarget\twrite\tcount\tmean_ns\n" << std::setprecision(15);
    access_report << "route\toperation\tcount\ttotal_us\tus_per_call"
                     "\traw_total_us\tstorage_fetch_count\tstorage_fetch_us\n" << std::fixed << std::setprecision(6);
    commit_report << "phase\tprotocol\twriters\thome_writes\tcount\ttotal_us\tus_per_commit\n"
                  << std::fixed << std::setprecision(6);
    Sample samples[2][2];
    Sample storage[2][2];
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
            if (read || write) {
                samples[remote][write].Add(cost.count(), PricedAccessNs(cost, exclude_storage_fetch_));
                storage[remote][write].Add(cost.storage_fetch_count(), cost.storage_fetch_ns());
            }
        }
    }
    for (bool remote : {false, true}) for (bool write : {false, true}) {
        const auto& sample = samples[remote][write];
        access_report << (remote ? "remote" : "local") << '\t' << (write ? "write" : "read")
                      << '\t' << sample.count << '\t' << sample.ns / 1e3 << '\t';
        const bool update = sample.count && (!previous || sample.count >= feedback_min_samples);
        if (update) result.access_ns[remote][write] = sample.Mean();
        if (sample.count) access_report << sample.Mean() / 1e3;
        else access_report << "N/A";
        if (const auto price = result.access_ns[remote][write]) {
            legacy << (remote ? "remote_access" : "local_access") << "\t-1\t-1\t-1\t-1\t"
                   << write << '\t' << (update ? sample.count : 0) << '\t' << *price << '\n';
        }
        const auto& fetched = storage[remote][write];
        const auto raw = sample.ns + (exclude_storage_fetch_ ? fetched.ns : 0);
        access_report << '\t' << raw / 1e3 << '\t' << fetched.count << '\t' << fetched.ns / 1e3 << '\n';
    }
    std::map<FixCostTable::CommitKey, Sample> chosen;
    for (bool fixed : {false, true}) {
        if (previous && !fixed) continue; // Fusion totals are unchanged.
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
            commit_report << (previous ? "feedback" : fixed ? "calibration" : "baseline") << '\t' << protocol << '\t'
                          << path.first << '\t' << path.second << '\t' << sample.count << '\t'
                          << sample.ns / 1e3 << '\t' << sample.Mean() / 1e3 << '\n';
            // Keep both raw windows in the report. Override only the Home-only
            // bucket when enough complete, successful samples were collected.
            if (previous) {
                // An empty pilot supplies no observations of a non-empty plan.
                if (!pages.empty() && path.first && sample.count >= feedback_min_samples) {
                    chosen[path] = sample;
                    if (path == FixCostTable::CommitKey{1, true}) {
                        result.home_from_calibration = false;
                        result.home_from_feedback = true;
                    }
                }
            } else if (fixed == (path.first > size_t(path.second))) {
                chosen[path] = sample;
            } else if (fixed && calibration_home && path.first == 1 && path.second &&
                       sample.count >= min_home_samples) {
                chosen[path] = sample;
                result.home_from_calibration = true;
            }
        }
    }
    for (const auto& [path, sample] : chosen) result.commit_ns[path] = sample.Mean();
    for (const auto& [path, mean] : result.commit_ns) {
        legacy << "commit\t-1\t-1\t" << path.second << '\t' << path.first << "\t-1\t"
               << (chosen.count(path) ? chosen.at(path).count : 0) << '\t' << mean << '\n';
    }
    return result;
}

Optimizer::Plan Optimizer::SearchPlan(const FixedRules& candidates, const FixCostTable& costs,
        size_t limit, size_t group_size, size_t beam_width, std::ostream& out,
        const FusionWindow* check, double min_page_gain_us) const {
    CostEvaluator evaluator(baseline_, exclude_storage_fetch_);
    FixedRules usable;
    const auto attempts = std::max<size_t>(1, baseline_.Transactions().size());
    const double min_page_gain_ns = min_page_gain_us * 1000.0 * attempts;
    // The pilot's Home offset is common to the entire plan. Keep it in the
    // final replay, but do not charge every candidate for all Home commits.
    const double shared = costs.home_from_feedback ? costs.HomeShiftNs() : 0;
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
        const bool below_threshold = min_page_gain_us > 0 &&
            (!e.net_saved_ns || *e.net_saved_ns + shared < min_page_gain_ns);
        if (!e.error.empty() || !e.execution_saved_ns || below_threshold) continue;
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
    // If every group already takes SolveIndependentGroup, each visit sets
    // the same bit to the same value. Each slot occurs once as a seed, so
    // its appearances as a neighbor are redundant. Never filter individual
    // pages from a mixed workload: that could change the beam's neighbors.
    const bool independent = shift == 0 && score.AllIndependent();
    const auto groups = BuildSearchGroups(baseline_, seeds, independent ? 1 : group_size);
    auto search = [&](bool reverse) {
        using Clock = std::chrono::steady_clock;
        const auto start = Clock::now();
        State winner = reverse ? score.AllFixed() : State{};
        std::optional<State> best_nonempty;
        std::vector<State> beam, expanded;
        size_t independent_groups = 0;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& group = groups[reverse ? groups.size() - 1 - i : i];
            if (reverse && shift < 0 && !winner.missing && winner.fixed.any() &&
                (!best_nonempty || score.Compare(winner, *best_nonempty) > 0))
                best_nonempty = winner;
            // A negative shift may make a losing nonempty prefix profitable.
            // Until the first winner, let the beam track best_nonempty as usual.
            if (!winner.missing && (shift >= 0 || winner.fixed.any()) &&
                score.SolveIndependentGroup(winner, group)) {
                ++independent_groups;
                continue;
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
                    if (reverse && a.missing != b.missing) return a.missing < b.missing;
                    return score.Better(a, b, tie_order);
                });
                // A cheaper calibrated window can make a slightly negative
                // relative score profitable, even when the empty prefix wins.
                if (shift < 0 && (reverse || winner.fixed.none())) {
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
            if (beam.empty()) continue;
            const auto& next = beam.front();
            // An unpriced dense start can take several groups to repair.
            // Never cost a missing bucket at zero or compare its partial sum.
            if ((reverse && next.missing < winner.missing) || score.Compare(next, winner) > 0)
                winner = next;
        }
        if (best_nonempty && (winner.fixed.none() || score.Compare(*best_nonempty, winner) > 0))
            winner = *best_nonempty;
        const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
        out << std::setprecision(15) << (reverse ? "reverse" : "forward") << "\t-1\t-1\t-1\t";
        if (winner.missing) {
            out << "N/A\tN/A\tN/A";
        } else {
            const double execution = score.Execution(winner);
            const double net = score.Ordered(winner) - (winner.fixed.any() ? shift : 0);
            out << execution << '\t' << execution - net << '\t' << net;
        }
        out << "\tpages=" << winner.fixed.count() << " missing=" << winner.missing
            << " seconds=" << seconds << " independent_groups=" << independent_groups << '\n';
        return winner;
    };
    const auto forward = search(false);
    const auto reverse = search(true);
    auto gain = [&](const State& state) {
        return score.Ordered(state) - (state.fixed.any() ? shift : 0);
    };
    // The forward seed is always priceable. Keep the original rules on ties.
    const bool use_reverse = !reverse.missing && gain(reverse) > gain(forward);
    const auto& winner = use_reverse ? reverse : forward;
    std::clog << "hybrid_search seeds=" << seeds.size()
              << " compare_full_scores=" << score.FullScores() << '\n';
    auto best = score.Rules(winner, usable);
    const double relative = score.Ordered(winner);
    const double corrected = relative - (best.empty() ? 0 : shift);
    // Execution sums the original per-page prices in FixedRules key order.
    // Recompute the joint writer transitions independently of the beam.
    const auto exact = evaluator.ReplayCommits(best, costs, score.Execution(winner));
    if (!exact.net_saved_ns || std::abs(*exact.net_saved_ns - corrected) >
            1e-3 + 1e-8 * (std::abs(relative) + std::abs(shift)))
        throw std::runtime_error("search gain disagrees with baseline transaction replay");
    out << std::setprecision(15)
        << "proposal\t-1\t-1\t-1\t" << *exact.execution_saved_ns << '\t' << *exact.commit_added_ns
        << '\t' << *exact.net_saved_ns << "\tpages=" << best.size()
        << " home_shift_ns=" << (best.empty() ? 0 : shift)
        << " direction=" << (use_reverse ? "reverse" : "forward") << '\n';
    double saved = *exact.net_saved_ns;
    if (check && !best.empty()) {
        // Freeze the entire proposal, including targets. Selecting pages again on
        // this window would reintroduce selection bias. Only reprice execution:
        // the joint writer replay and the single Home shift stay on the baseline.
        const auto& window = check->calibration;
        const CostEvaluator second(window, exclude_storage_fetch_);
        const size_t n1 = baseline_.Transactions().size(), n2 = window.Transactions().size();
        size_t sampled = 0, checked = 0, absent = 0, invalid = 0;
        double retained_ns = 0, second_ns = 0;
        for (const auto& [page, target] : best) {
            if (check->sampled.count(page)) {
                ++sampled;
                retained_ns += score.PageExecution(page);
                continue;
            }
            auto it = window.Pages().find(page);
            if (it == window.Pages().end() || it->second.transactions.empty()) {
                ++absent; // zero demand, no credit for this page in the second window
                continue;
            }
            const auto one = second.EvaluateFixNewPage(page, target, {}, costs);
            if (!one.error.empty() || !one.execution_saved_ns) {
                ++invalid;
            } else {
                ++checked;
                second_ns += *one.execution_saved_ns;
            }
        }
        // Compare equal numbers of attempts, even if both windows last the same time.
        const bool valid = !invalid && (checked || !absent);
        out << "validation\t-1\t-1\t-1\t";
        if (valid) {
            const double execution = retained_ns + (checked ? second_ns * n1 / n2 : 0.0);
            saved = execution - *exact.commit_added_ns;
            out << execution << '\t' << *exact.commit_added_ns << '\t' << saved;
        } else {
            saved = 0;
            out << "N/A\t" << *exact.commit_added_ns << "\tN/A";
        }
        out << "\tchecked=" << checked << " sampled=" << sampled << " absent=" << absent
            << " invalid=" << invalid << " baseline_attempts=" << n1 << " calibration_attempts=" << n2
            << " retained_ns=" << retained_ns << " second_ns=" << second_ns << '\n';
    }
    if (*exact.net_saved_ns <= 0 || saved <= 0) {
        best.clear();
        saved = 0;
    }
    out << "selected\t-1\t-1\t-1\tN/A\tN/A\t" << saved
        << "\tpages=" << best.size() << '\n';
    return {std::move(best), saved};
}
} // namespace hybrid
