#include "hybrid/optimizer.h"
#include <initializer_list>
#include <sstream>
#include <stdexcept>

namespace {
using namespace hybrid;

// All transactions start at node 0. Use zero access prices so that the
// observed time of a page directly specifies its execution saving in ns.
struct Fixture {
    WorkloadIndex index{1};
    ReadReply rows;
    FixedRules targets;
    FixCostTable costs;

    Fixture() {
        for (auto& route : costs.access_ns) for (auto& price : route) price = 0;
        costs.commit_ns[{1, true}] = 100;
        costs.commit_ns[{1, false}] = 120;
        costs.commit_ns[{2, true}] = 160;
        costs.commit_ns[{2, false}] = 310;
    }
    void Page(int page, int target, int ns) {
        targets[{0, page}] = target;
        auto* c = rows.add_costs();
        c->set_page_id(page);
        c->set_operation("acquire_write");
        c->set_count(1);
        c->set_total_ns(ns);
    }
    void Write(std::initializer_list<int> pages) {
        auto* txn = rows.add_transactions();
        txn->set_committed(true);
        txn->set_complete(true);
        txn->set_transaction_id(rows.transactions().size());
        txn->add_writers(0);
        int key = 0;
        for (int page : pages) {
            auto* a = txn->add_accesses();
            a->set_key(10 * page + ++key);
            a->set_page_id(page);
            a->set_writes(1);
            a->set_changed(true);
        }
    }
    void Check(size_t group, const FixedRules& expected, double gain) {
        index.Append(0, rows);
        std::ostringstream log;
        const auto rules = Optimizer(index).Search(targets, costs, targets.size(), group, 8, log);
        if (rules != expected || CostEvaluator(index).EvaluateFixedPages(rules, costs).net_saved_ns != gain)
            throw std::runtime_error("unexpected Hybrid search result: " + log.str());
    }
};
} // namespace

int main() {
    {
        // Rank by distinct transactions, including aborts. Page 1 has four
        // keys but only one transaction. Page 2 wins the tie with page 4.
        Fixture f;
        f.Page(1, 1, 1);
        f.Page(2, 2, 1);
        f.Page(3, 1, 1);
        f.Page(4, 0, 1);
        f.Write({1, 1, 1, 1, 2, 3, 4});
        f.Write({2, 3, 4});
        f.Write({3});
        f.rows.mutable_transactions(2)->set_committed(false);
        f.index.Append(0, f.rows);
        const Optimizer opt(f.index);
        if (!opt.HotPages(f.targets, 0).empty() ||
            opt.HotPages(f.targets, 1) != FixedRules{{{0, 3}, 1}} ||
            opt.HotPages(f.targets, 2) != FixedRules{{{0, 2}, 2}, {{0, 3}, 1}} ||
            opt.HotPages(f.targets, 8) != f.targets)
            throw std::runtime_error("unexpected Hybrid calibration page ranking");
    }
    {
        Fixture f;
        f.Page(1, 1, 40);
        f.Write({1, 2});
        f.rows.mutable_transactions(0)->set_protocol("2pc-cornus");
        f.rows.mutable_transactions(0)->set_commit_ns(100);
        f.index.Append(0, f.rows);

        WorkloadIndex calibration{2};
        ReadReply rows;
        auto* op = rows.add_costs();
        op->set_operation("remote_write");
        op->set_page_id(1);
        op->set_count(1);
        op->set_total_ns(10);
        auto sample = [&](std::initializer_list<int> writers, int ns) {
            auto* t = rows.add_transactions();
            t->set_protocol("2pc-cornus");
            t->set_rule_version(2);
            t->set_committed(true);
            t->set_complete(true);
            for (int writer : writers) t->add_writers(writer);
            t->set_commit_ns(ns);
            return t;
        };
        sample({0}, 140);
        sample({0}, 160);
        sample({0}, 500)->set_committed(false);
        sample({0}, 500)->set_complete(false);
        sample({0, 1}, 170);
        sample({1}, 180);
        calibration.Append(0, rows);

        const Optimizer opt(f.index);
        auto prices = [&](auto... policy) {
            std::ostringstream legacy, access, commits;
            return opt.Calibrate(calibration, f.targets, 2, "2pc-cornus", legacy, access, commits, policy...);
        };
        const auto original = prices();
        const auto adjusted = prices(true, 2);
        if (original.commit_ns.at({1, true}) != 100 ||
            prices(true, 3).commit_ns != original.commit_ns ||
            adjusted.commit_ns.at({1, true}) != 150)
            throw std::runtime_error("unexpected Hybrid home-only calibration or fallback");
        for (const auto* table : {&original, &adjusted})
            if (table->commit_ns.at({2, true}) != 170 || table->commit_ns.at({1, false}) != 180 ||
                table->commit_ns.count({3, true}))
                throw std::runtime_error("unexpected Hybrid remote commit prices");

        // Page 2 stays at home. Moving page 1 saves 30 ns in access time,
        // against 70 ns of extra commit time by default or 20 ns when adjusted.
        std::ostringstream log;
        if (!opt.Search(f.targets, original, 1, 1, 8, log).empty() ||
            opt.Search(f.targets, adjusted, 1, 1, 8, log) != f.targets)
            throw std::runtime_error("unexpected Hybrid calibrated decision: " + log.str());
    }
    {
        // Neither single page is priceable. Both together have one remote
        // writer, even with repeated keys on a page and two identical patterns.
        Fixture f;
        f.Page(1, 1, 40);
        f.Page(2, 1, 50);
        f.Write({1, 1, 2});
        f.Write({1, 2});
        f.costs.commit_ns.erase({2, true});
        f.Check(2, f.targets, 50);
    }
    {
        // Seed order 1,3,2. The best goes {1} -> {1,3} -> {2,3}.
        // The last group must undo the old charge for both affected patterns.
        Fixture f;
        f.Page(1, 1, 100);
        f.Page(2, 2, 80);
        f.Page(3, 2, 90);
        f.Write({1, 2});
        f.Write({2, 3});
        f.Check(2, {{{0, 2}, 2}, {{0, 3}, 2}}, 90);
    }
    {
        // With equal scores, {1,2} precedes {2} and its extension {1,2,3}.
        Fixture f;
        f.Page(1, 0, 1);
        f.Page(2, 0, 10);
        f.Page(3, 0, 1);
        f.costs.access_ns[0][1] = 1;
        f.Write({1, 2, 3});
        f.Check(3, {{{0, 1}, 0}, {{0, 2}, 0}}, 9);
    }
    {
        // Page 20 stays selected outside the second group. A zero-saving
        // page 10 must precede that common suffix in the tied solution.
        Fixture f;
        f.Page(1, 0, 4);
        f.Page(10, 0, 1);
        f.Page(20, 0, 8);
        f.costs.access_ns[0][1] = 1;
        f.Write({1, 10});
        f.Write({20});
        f.Check(2, f.targets, 10);
    }
    {
        // A naive delta sum puts {1,2} one ULP ahead of {1}. In the
        // original page-then-commit order they tie, so keep the prefix.
        Fixture f;
        f.Page(1, 1, 3);
        f.Page(2, 1, 1);
        f.Write({1, 2});
        f.costs.access_ns[1][1] = 1.0 / 3;
        f.costs.commit_ns[{1, true}] = 0;
        f.costs.commit_ns[{2, true}] = 0.1;
        f.costs.commit_ns[{1, false}] = 0.1 + (1.0 - 1.0 / 3);
        f.Check(2, {{{0, 1}, 1}}, (3.0 - 1.0 / 3) - 0.1);
    }
    {
        Fixture f;
        for (int i = 1; i <= int(Optimizer::kMaxCandidates); ++i) {
            f.Page(i, 0, 1);
            f.Write({i});
        }
        f.Check(1, f.targets, Optimizer::kMaxCandidates);
    }
}
