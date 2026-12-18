#include "hybrid/optimizer.h"
#include "hybrid/phase_stats.h"
#include "hybrid/collection.h"
#include <cmath>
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
        PhaseStats stats;
        Transaction t;
        t.set_complete(true);
        t.set_end_to_end_ns(90000);
        t.set_execute_ns(88000);
        stats.Add(t);
        std::ostringstream empty;
        stats.Write(empty);
        if (empty.str() != "\tN/A\tN/A\tN/A\tN/A\t90\tN/A\tN/A\tN/A\tN/A")
            throw std::runtime_error("empty success population must report N/A");
        t.set_committed(true);
        t.set_begin_ns(1000); t.set_execute_ns(2000); t.set_commit_ns(3000);
        t.set_end_to_end_ns(7000); stats.Add(t);
        t.set_end_to_end_ns(11000); stats.Add(t);
        std::ostringstream values;
        stats.Write(values);
        if (values.str() != "\t1\t2\t3\t9\t90\t45\t7\t11\t11")
            throw std::runtime_error("incorrect Hybrid success denominator or percentile");
        t.set_end_to_end_ns(0);
        bool refused = false;
        try { stats.Add(t); } catch (const std::runtime_error&) { refused = true; }
        if (!refused) throw std::runtime_error("missing end-to-end timer accepted");
    }
    {
        auto& probe = Local();
        TransactionObservation observation;
        if (!probe.Start(17, 20)) throw std::runtime_error("cannot start test collection");
        observation.Begin(0, 42, 4, "2pc-cornus", 20);
        probe.Close(17);
        probe.Stop(17, {});
        observation.Finish(true, 2000, 3000, 0, true, 1000, 7000);
        ReadRequest request;
        request.set_hybrid_collect_epoch_id(17);
        ReadReply reply;
        probe.Read(request, reply);
        if (!reply.done() || reply.transactions_size() != 1 ||
            reply.transactions(0).begin_ns() != 1000 || reply.transactions(0).end_to_end_ns() != 7000)
            throw std::runtime_error("in-flight success lost at phase boundary");
    }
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

        // Page 2 stays at home. Moving page 1 saves 30 ns, but the
        // two-writer cost is 170 - 100 = 70 ns under either price table.
        const CostEvaluator evaluator(f.index);
        if (adjusted.HomeShiftNs() != 50 || prices(true, 3).HomeShiftNs() != 0 ||
            evaluator.EvaluateFixNewPage({0, 1}, 1, {}, adjusted).commit_added_ns != 70 ||
            evaluator.EvaluateFixedPages(f.targets, adjusted).net_saved_ns != -40 ||
            evaluator.EvaluateFixedPages({}, adjusted).net_saved_ns != 0)
            throw std::runtime_error("wrong commit baseline for calibrated Hybrid");
        std::ostringstream log;
        if (!opt.Search(f.targets, original, 1, 1, 8, log).empty() ||
            !opt.Search(f.targets, adjusted, 1, 1, 8, log).empty())
            throw std::runtime_error("unexpected Hybrid calibrated decision: " + log.str());
    }
    {
        // H1=500 us, H2=600 us, two writers=800 us, three writers=900 us.
        // Each row is a separate successful transaction in the same window.
        Fixture f;
        f.Page(1, 1, 500000);
        f.Page(2, 2, 500000);
        f.Write({3});          // Untouched Home writer pays 100 us.
        f.Write({1, 3});       // Two writers pay 300 us.
        f.Write({1, 1, 2, 3}); // Three writers pay 400 us, including the shift once.
        f.Write({1, 2, 3});
        f.rows.mutable_transactions(3)->set_committed(false);
        f.costs.home_from_calibration = true;
        f.costs.baseline_home_count = 3;
        f.costs.baseline_home_ns = 500000;
        f.costs.commit_ns[{1, true}] = 600000;
        f.costs.commit_ns[{2, true}] = 800000;
        f.costs.commit_ns[{3, true}] = 900000;
        f.Check(2, f.targets, 200000);
        const CostEvaluator evaluator(f.index);
        const FixedRules first{{{0, 1}, 1}};
        const auto before = evaluator.EvaluateFixedPages(first, f.costs);
        const auto next = evaluator.EvaluateFixNewPage({0, 2}, 2, first, f.costs);
        const auto both = evaluator.EvaluateFixedPages(f.targets, f.costs);
        if (before.commit_added_ns != 700000 || next.commit_added_ns != 100000 ||
            both.commit_added_ns != 800000 || both.aborted_transactions != 1 ||
            evaluator.EvaluateFixedPages({}, f.costs).commit_added_ns != 0)
            throw std::runtime_error("cross-phase commit cost counted per page or per attempt");
    }
    {
        // Neither page alone pays for the window shift. A transaction on
        // page 3 also waits for WAL, even though it touches no candidate.
        Fixture f;
        f.Page(1, 0, 80);
        f.Page(2, 0, 70);
        f.Write({1, 2});
        f.Write({3});
        f.costs.home_from_calibration = true;
        f.costs.baseline_home_count = 2;
        f.costs.baseline_home_ns = 50;
        f.Check(1, f.targets, 50);
        const CostEvaluator evaluator(f.index);
        if (evaluator.EvaluateFixNewPage({0, 1}, 0, {}, f.costs).net_saved_ns != -20 ||
            evaluator.EvaluateFixNewPage({0, 2}, 0, {{{0, 1}, 0}}, f.costs).commit_added_ns != 0)
            throw std::runtime_error("window shift must be charged only once");
    }
    {
        // A 30 ns fall at Home outweighs a 20 ns remote premium.
        Fixture f;
        f.Page(1, 1, 5);
        f.Write({1});
        f.costs.home_from_calibration = true;
        f.costs.baseline_home_count = 1;
        f.costs.baseline_home_ns = 130;
        f.Check(1, f.targets, 15);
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
        // Dense writer IDs 63/64 test the one-word/fallback boundary.
        // Their actual node IDs are sparse. The last two pages share
        // one transaction, so both remote writers must be counted.
        for (int nodes : {64, 65}) {
            Fixture f;
            for (int i = 1; i <= nodes; ++i) {
                f.Page(i, 10000 + 10 * i, 500);
                if (i <= nodes - 2) f.Write({i});
            }
            f.Write({nodes - 1, nodes});
            f.Check(2, f.targets, 500 * nodes - 20 * (nodes - 2) - 210);
        }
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
