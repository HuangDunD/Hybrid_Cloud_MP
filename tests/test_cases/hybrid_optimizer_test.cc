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
