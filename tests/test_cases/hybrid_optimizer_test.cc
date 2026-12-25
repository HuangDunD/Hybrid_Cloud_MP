#include "hybrid/optimizer.h"
#include "hybrid/search_groups.h"
#include "hybrid/page_rules.h"
#include "hybrid/rules.h"
#include "hybrid/saved_rules.h"
#include "hybrid/phase_stats.h"
#include "hybrid/collection.h"
#include "dtx/benchmark_stats.h"
#include <algorithm>
#include <cmath>
#include <initializer_list>
#include <map>
#include <random>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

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
    std::string Check(size_t group, const FixedRules& expected, double gain) {
        index.Append(0, rows);
        std::ostringstream log;
        const auto plan = Optimizer(index).SearchPlan(targets, costs, targets.size(), group, 8, log);
        if (plan.rules != expected || plan.estimated_saved_ns != gain ||
            CostEvaluator(index).EvaluateFixedPages(plan.rules, costs).net_saved_ns != gain)
            throw std::runtime_error("unexpected Hybrid search result: " + log.str());
        return log.str();
    }
};

// Independent oracle: count one vote per distinct page pair in each raw
// attempt, including the observed prefix of a transaction that aborted.
void CheckSearchGroups() {
    using Page = WorkloadIndex::PageKey;
    std::mt19937 rng(42);
    std::vector<std::pair<double, Page>> seeds;
    ReadReply rows;
    for (int i = 0; i < 30; ++i) {
        const Page page{i % 3, 1 + i / 3};
        seeds.emplace_back(i, page);
        auto* txn = rows.add_transactions();
        txn->set_complete(true);
        txn->set_committed(true);
        auto* a = txn->add_accesses();
        a->set_table_id(page.first);
        a->set_page_id(page.second);
        a->set_reads(1);
    }
    for (int i = 0; i < 64; ++i) {
        Transaction pattern;
        pattern.set_complete(true);
        pattern.set_committed(i % 3 != 0);
        const int length = 2 + rng() % 12;
        for (int j = 0; j < length; ++j) {
            const auto page = seeds[rng() % seeds.size()].second;
            auto* a = pattern.add_accesses();
            a->set_table_id(page.first);
            a->set_page_id(page.second);
            a->set_reads(1);
        }
        for (int repeat = 0; repeat <= i % 5; ++repeat)
            *rows.add_transactions() = pattern;
    }
    WorkloadIndex index(1);
    const auto raw = rows;
    index.Append(0, rows);
    // Rank order differs from the page-key order used to break ties.
    for (size_t limit : {30, 13, 2}) {
        seeds.resize(limit);
        std::set<Page> usable;
        for (const auto& seed : seeds) usable.insert(seed.second);
        std::map<Page, std::map<Page, int>> counts;
        for (const auto& txn : raw.transactions()) {
            std::set<Page> visited;
            for (const auto& a : txn.accesses()) {
                const Page page{a.table_id(), a.page_id()};
                if (usable.count(page)) visited.insert(page);
            }
            for (const auto& p : visited)
                for (const auto& q : visited) if (q != p) ++counts[p][q];
        }
        for (size_t width : {1, 2, 8, 0}) {
            std::vector<std::vector<Page>> expected;
            for (const auto& seed : seeds) {
                std::vector<std::pair<int, Page>> order;
                for (const auto& [other, count] : counts[seed.second])
                    order.emplace_back(-count, other);
                std::sort(order.begin(), order.end());
                expected.push_back({seed.second});
                for (const auto& neighbor : order) {
                    if (expected.back().size() == width) break;
                    expected.back().push_back(neighbor.second);
                }
            }
            if (BuildSearchGroups(index, seeds, width) != expected)
                throw std::runtime_error("Hybrid grouping changed seed order, neighbors or ties");
        }
    }
}

void CheckTemplateTransport() {
    Fixture f;
    f.Write({1, 2});
    auto row = f.rows.transactions(0);
    row.set_hybrid_collect_epoch_id(1);
    Collector node;
    if (!node.Start(1)) throw std::runtime_error("cannot start collection");
    for (int i = 1; i <= 129; ++i) {
        if (node.Begin() != 1) throw std::runtime_error("missed admission");
        row.set_transaction_id(i);
        row.set_commit_ns(i);
        node.Finish(row);
    }
    node.Close(1);
    node.Stop(1, {});
    auto read = [&](int epoch, int cursor, bool compact) {
        ReadRequest q;
        q.set_hybrid_collect_epoch_id(epoch);
        q.set_transaction_cursor(cursor);
        q.set_accept_templates(compact);
        ReadReply rows;
        node.Read(q, rows);
        if (!rows.ok() || rows.pending_transactions()) throw std::runtime_error("invalid collection");
        return rows;
    };
    auto first = read(1, 0, true);
    auto last = read(1, first.transaction_cursor(), true);
    auto full = read(1, 128, false);
    if (first.transactions_size() != 128 || first.transactions(0).accesses_size() != 2 ||
        last.transactions_size() != 1 || !last.done() || last.transactions(0).access_template() != 1 ||
        last.transactions(0).accesses_size() || last.transactions(0).commit_ns() != 129 ||
        read(1, 128, true).SerializeAsString() != last.SerializeAsString() ||
        full.transactions(0).SerializeAsString() != row.SerializeAsString())
        throw std::runtime_error("compact read lost a template, ID or individual time");
    f.index.Append(0, first);
    f.index.Append(0, last);
    auto other = row;
    other.set_home(1);
    other.set_access_template(1);
    f.index.AppendTransaction(1, other);
    if (f.index.Attempts() != 130 || f.index.Transactions().size() != 2 ||
        f.index.Transactions()[0].count != 129 || f.index.TransactionPageCount() != 4)
        throw std::runtime_error("template scope crossed a node or RPC boundary");
    auto reject = [&](Transaction t) {
        try { f.index.AppendTransaction(0, t); }
        catch (const std::runtime_error&) { return; }
        throw std::runtime_error("accepted inconsistent template reference");
    };
    row.set_access_template(3);
    reject(row);
    row.set_access_template(1);
    reject(row); // a reference must not redefine accesses
    row.clear_accesses();
    row.set_committed(false);
    reject(row);
    if (!node.Start(2) || node.Begin() != 2) throw std::runtime_error("failed to restart");
    row = full.transactions(0);
    row.set_hybrid_collect_epoch_id(2);
    node.Finish(row);
    node.Close(2);
    node.Stop(2, {});
    auto next = read(2, 0, true);
    if (next.transactions(0).access_template() != 1 || next.transactions(0).accesses_size() != 2)
        throw std::runtime_error("template dictionary survived a window change");
}

void CheckTemplateWeights() {
    Fixture f;
    f.Page(1, 1, 1000);
    f.Page(2, 1, 1000);
    f.Write({1, 2});
    auto tx = f.rows.transactions(0);
    f.rows.clear_transactions();
    PhaseStats stats;
    auto add = [&](int latency, bool success) {
        auto& t = *f.rows.add_transactions();
        t = tx;
        t.set_transaction_id(f.rows.transactions_size());
        t.set_execute_ns(latency);
        t.set_end_to_end_ns(2 * latency);
        t.set_committed(success);
        if (success) t.set_commit_ns(latency);
        else {
            t.clear_writers();
            t.mutable_accesses()->RemoveLast(); // never reached page 2
            t.mutable_accesses(0)->set_changed(false);
        }
        stats.Add(t);
    };
    add(100, true);
    add(50, false);
    add(300, true);
    add(70, false);
    auto raw = f.rows;
    f.index.Append(0, f.rows);
    f.index.Seal();
    if (f.index.Attempts() != 4 || f.index.Transactions().size() != 2 ||
        f.index.PageAttempts({0, 1}) != 4 || f.index.PageAttempts({0, 2}) != 2 ||
        f.index.TransactionPageCount() != 3 || stats.success.size() != 2 ||
        stats.attempt_execute != 520 || stats.execute != 400 || stats.failed != 240)
        throw std::runtime_error("incorrect attempt weights or failure prefix");
    const CostEvaluator evaluator(f.index);
    const auto one = evaluator.EvaluateFixNewPage({0, 1}, 1, {}, f.costs);
    const auto both = evaluator.EvaluateFixedPages(f.targets, f.costs);
    if (one.affected_transactions != 4 || one.aborted_transactions != 2 || one.writes != 4 ||
        one.added_distributed_transactions != 2 || one.net_saved_ns != 880 ||
        both.affected_transactions != 4 || both.aborted_transactions != 2 ||
        both.committed_transactions != 2 || both.participant_sets_changed != 2 ||
        both.commit_added_ns != 40 || both.net_saved_ns != 1960)
        throw std::runtime_error("weighted page or joint commit price is wrong");
    Optimizer opt(f.index);
    std::ostringstream log;
    if (opt.SearchPlan(f.targets, f.costs, 2, 2, 8, log).estimated_saved_ns != 1960 ||
        !opt.SearchPlan(f.targets, f.costs, 2, 2, 8, log, nullptr, 0.3).rules.empty())
        throw std::runtime_error("minimum gain must use attempts");
    WorkloadIndex prices(1, WorkloadIndex::Purpose::PricesOnly);
    prices.Append(0, raw);
    prices.Seal();
    std::ostringstream before, after, access, commits;
    f.index.WritePageCostReport(before);
    prices.WritePageCostReport(after);
    auto table = opt.Calibrate(prices, f.targets, 0, "", log, access, commits, true, 2);
    if (!prices.Transactions().empty() || prices.TransactionPageCount() || prices.Attempts() != 4 ||
        before.str() != after.str() || !table.home_from_calibration || table.baseline_home_count != 2 ||
        table.commit_ns.at({1, true}) != 200 || table.baseline_home_ns != 200)
        throw std::runtime_error("calibration lost individual commit samples or page totals");
}

void CheckTemplateIdentity() {
    Fixture f;
    f.Write({1, 2});
    auto original = f.rows.transactions(0);
    auto variant = [&]() {
        auto* t = f.rows.add_transactions();
        *t = original;
        return t;
    };
    variant()->set_home(1);
    variant()->set_rule_version(2);
    variant()->set_complete(false);
    variant()->add_writers(1);
    variant()->mutable_accesses(0)->set_changed(false);
    variant()->mutable_accesses(0)->set_reads(1);
    variant()->mutable_accesses(0)->set_executor(1);
    variant()->mutable_accesses(0)->set_key(33);
    variant()->mutable_accesses(0)->set_page_id(-1);
    variant()->mutable_accesses()->SwapElements(0, 1);
    const auto distinct = f.rows.transactions_size();
    variant()->mutable_accesses(0)->set_page_id(-1);
    f.index.Append(0, f.rows);
    if (f.index.Transactions().size() != size_t(distinct) || f.index.UnresolvedAccessCount() != 2)
        throw std::runtime_error("different observed access paths shared a template");
}

void CheckMinimumPageGain() {
    Fixture f;
    f.Page(1, 0, 1000);
    f.Write({1});
    f.index.Append(0, f.rows);
    std::ostringstream log;
    const auto filtered = Optimizer(f.index).SearchPlan(
        f.targets, f.costs, 1, 1, 8, log, nullptr, 2.0);
    if (!filtered.rules.empty())
        throw std::runtime_error("minimum page gain did not filter a low-gain page");
    const auto retained = Optimizer(f.index).SearchPlan(
        f.targets, f.costs, 1, 1, 8, log, nullptr, 0.5);
    if (retained.rules != f.targets)
        throw std::runtime_error("minimum page gain filtered a qualifying page");
}
void CheckSavedRules() {
    const std::vector<uint64_t> keys{0, 3, 6};
    const auto lookup = [&](int table, int page) {
        return table == 0 && page == 1 ? &keys : nullptr;
    };
    auto load = [&](const std::string& rows, uint64_t version = 42) {
        const auto input = JsonConfig::load(
            R"({"format":"hybrid-rules-v1","version":42,"node_count":3,"protocol":"2pc-cornus",)" + rows + "}", "test");
        return ReadSavedRules(input, "2pc-cornus", 3, version, lookup);
    };
    const std::string empty = R"("fix_all_page_keys":true,"selected_pages":0,"selected_keys":0,"pages":[],"keys":[])";
    const std::string page = R"("selected_pages":1,"pages":[[0,1,2]],)";
    RuleStore store;
    store.Install(load(empty));
    const auto t0 = store.Snapshot();
    if (!t0->Empty() || t0->version != 42 || t0->Executor(0, 3, 1) != 1)
        throw std::runtime_error("empty saved rules lost their version or home routing");
    store.Install(load(page + R"("fix_all_page_keys":true,"selected_keys":3,"keys":[[0,0,2],[0,3,2],[0,6,2]])"));
    auto routes = store.Snapshot();
    if (routes->Size() != 3 || routes->Executor(0, 3, 1) != 2 ||
        routes->Executor(0, 9, 1) != 1 || !t0->Empty())
        throw std::runtime_error("saved page routes are incorrect");
    const std::string partial = R"("selected_keys":1,"keys":[[0,0,2]])";
    if (load(page + R"("fix_all_page_keys":false,)" + partial).keys_size() != 1)
        throw std::runtime_error("lost observed-key rules");
    auto reject = [&](const std::string& text, uint64_t version = 42) {
        try { load(text, version); }
        catch (const std::runtime_error&) { return; }
        throw std::runtime_error("accepted incorrect saved rules");
    };
    reject(empty, 43);
    reject(page + R"("fix_all_page_keys":true,)" + partial);
    reject(page + R"("fix_all_page_keys":false,"selected_keys":2,"keys":[[0,3,2],[0,3,2]])");
    reject(page + R"("fix_all_page_keys":false,"selected_keys":1,"keys":[[0,3,3]])");
    reject(page + R"("fix_all_page_keys":false,"selected_keys":1,"keys":[[0,3,0]])");
    reject(page + R"("fix_all_page_keys":false,"selected_keys":1,"keys":[[0,7,2]])");

    Collector collector;
    const auto before = NowNs();
    std::thread stop([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        collector.FinishTraining();
    });
    const auto admission = collector.WaitBegin(before + 2000000000);
    stop.join();
    if (admission.epoch || NowNs() > before + 1000000000)
        throw std::runtime_error("training did not release a waiting PPS worker");
    benchmark_stats::Runtime runtime;
    runtime.Configure("time", 420, 0);
    runtime.Start(100);
    runtime.training_end_ns = 40000000100;
    runtime.Stop();
    if (runtime.MeasuredSeconds() != 40 || runtime.TryStart(0, 0, 40000000101))
        throw std::runtime_error("training counted the idle timeout");
    runtime.Configure("time", 20, 0);
    runtime.Start(100);
    if (runtime.MeasuredSeconds() != 20 || !runtime.TryStart(0, 0, 101))
        throw std::runtime_error("replay lost the normal measurement window");
}
} // namespace

int main() {
    CheckTemplateTransport();
    CheckTemplateWeights();
    CheckTemplateIdentity();
    CheckSavedRules();
    CheckSearchGroups();
    CheckMinimumPageGain();
    {
        // A missing price on the first writer transition must still report
        // the entire union of touched transactions, without double counting.
        Fixture f;
        f.Page(1, 1, 10);
        f.Page(2, 1, 20);
        f.Write({1, 2});
        f.Write({2});
        f.index.Append(0, f.rows);
        f.costs.commit_ns.erase({1, false});
        auto estimate = CostEvaluator(f.index).EvaluateFixedPages(f.targets, f.costs);
        if (estimate.net_saved_ns || estimate.error.empty() || estimate.affected_transactions != 2)
            throw std::runtime_error("incorrect coverage for unpriced plan");
    }
    {
        RuleStore store;
        const auto initial = store.Snapshot();
        RuleSet input;
        auto add = [&](int table, uint64_t key, int node) {
            auto* r = input.add_keys();
            r->set_table_id(table);
            r->set_key(key);
            r->set_target(node);
        };
        constexpr auto last = std::numeric_limits<uint64_t>::max();
        input.set_version(7);
        if (!initial->Empty() || initial->Size() != 0)
            throw std::runtime_error("empty Hybrid route snapshot is not empty");
        add(3, last, 1);
        add(3, last - 2, 254);
        add(3, last, 0);
        store.Install(input);
        const auto first = store.Snapshot();
        if (initial->version || initial->Executor(3, last, 8) != 8 ||
            first->version != 7 || first->Empty() || first->Size() != 2 ||
            first->Executor(3, last, 8) != 0 ||
            first->Executor(3, last - 1, 8) != 8 || first->Executor(3, last - 2, 8) != 254 ||
            first->Executor(3, 0, 8) != 8 || first->Executor(1, last, 8) != 8)
            throw std::runtime_error("incorrect dense Hybrid rule lookup");

        input.set_version(8);
        add(100003, last, 5);
        add(-2, 1, 255);
        add(100003, 0, 7);
        add(3, last, 2);
        add(-2, 2, 9001);
        add(100003, last, 6);
        store.Install(input);
        const auto second = store.Snapshot();
        input.Clear();
        if (first->Executor(3, last, 8) != 0 || second->version != 8 ||
            second->Executor(3, last, 8) != 2 || second->Executor(100003, last, 8) != 6 ||
            second->Executor(100003, 0, 8) != 7 || second->Executor(100003, 1, 8) != 8 ||
            second->Executor(-2, 1, 8) != 255 || second->Executor(-2, 2, 8) != 9001 ||
            second->Executor(4, last, 8) != 8 || second->Executor(100004, last, 8) != 8)
            throw std::runtime_error("incorrect mixed Hybrid rule lookup");

        store.Install(input);
        std::thread publisher([&] {
            for (int i = 1; i <= 256; ++i) {
                input.Clear();
                input.set_version(i);
                add(0, 42, i);
                store.Install(input);
            }
        });
        bool consistent = true;
        for (int i = 0; i < 1024; ++i) {
            const auto current = store.Snapshot();
            if (current->Executor(0, 42, 0) != int(current->version)) consistent = false;
        }
        publisher.join();
        if (!consistent || store.Snapshot()->Executor(0, 42, 0) != 256 ||
            second->Executor(3, last, 8) != 2)
            throw std::runtime_error("inconsistent Hybrid rule snapshot");
    }
    {
        // One joint transfer with two changed pages on the same remote writer.
        // Page 1 was sampled, so only page 2 can be repriced in calibration.
        Fixture f, v;
        f.Page(1, 1, 15);
        f.Page(2, 1, 40);
        f.Write({1, 2});
        f.index.Append(0, f.rows);
        v.Page(1, 1, 50000);
        v.rows.mutable_costs(0)->set_operation("remote_write");
        v.Page(2, 1, 1020);
        v.rows.mutable_costs(1)->set_storage_fetch_ns(1000);
        v.Write({2});
        v.Write({2});
        v.index.Append(0, v.rows);
        const FixedRules sampled{{{0, 1}, 1}};
        const Optimizer::FusionWindow window{v.index, sampled};
        const Optimizer opt(f.index);
        std::ostringstream original, checked;
        const auto before = opt.SearchPlan(f.targets, f.costs, 2, 2, 8, original);
        const auto after = opt.SearchPlan(f.targets, f.costs, 2, 2, 8, checked, &window);
        // (15 + 40) - 20 originally, then (15 + 20 / 2) - 20.
        if (before.rules != f.targets || before.estimated_saved_ns != 35 ||
            after.rules != f.targets || after.estimated_saved_ns != 5 ||
            original.str().find("validation") != std::string::npos ||
            checked.str().find("checked=1 sampled=1 absent=0 invalid=0") == std::string::npos ||
            checked.str().find("selected\t-1\t-1\t-1\tN/A\tN/A\t5\tpages=2") == std::string::npos)
            throw std::runtime_error("Fusion validation did not preserve the joint plan");
        f.costs.home_from_calibration = true;
        f.costs.baseline_home_count = 1;
        f.costs.baseline_home_ns = 95;
        const auto zero = opt.SearchPlan(f.targets, f.costs, 2, 2, 8, checked, &window);
        if (!zero.rules.empty() || zero.estimated_saved_ns != 0)
            throw std::runtime_error("Fusion validation ignored the Home shift");
    }
    {
        Fixture f, good, bad;
        f.Page(1, 1, 30);
        f.Write({1});
        f.index.Append(0, f.rows);
        good.Page(1, 1, 100);
        good.Write({1});
        good.index.Append(0, good.rows);
        bad.Page(1, 1, 100);
        bad.rows.mutable_costs(0)->set_operation("remote_write");
        bad.Write({1});
        bad.index.Append(0, bad.rows);
        const FixedRules none;
        const WorkloadIndex empty(2);
        const Optimizer opt(f.index);
        auto gain = [&](const WorkloadIndex& observed, const FixedRules& sampled) {
            const Optimizer::FusionWindow check{observed, sampled};
            std::ostringstream log;
            return opt.SearchPlan(f.targets, f.costs, 1, 1, 8, log, &check).estimated_saved_ns;
        };
        if (gain(empty, none) || gain(bad.index, none) || gain(bad.index, f.targets) != 10 ||
            gain(good.index, none) != 80)
            throw std::runtime_error("incorrect handling of missing or sampled Fusion pages");
        f.costs.home_from_calibration = true;
        f.costs.baseline_home_count = 1;
        f.costs.baseline_home_ns = 89;
        if (gain(good.index, none) != 0)
            throw std::runtime_error("a validation window must not revive a rejected proposal");
    }
    {
        // The same transaction should switch from profitable to unprofitable
        // when an incidental 1 ms storage RPC is removed from its Fusion cost.
        Fixture f;
        f.Page(1, 0, 1050000);
        f.Write({1});
        auto* first = f.rows.mutable_costs(0);
        first->set_storage_fetch_count(1);
        first->set_storage_fetch_ns(1000000);
        first->set_log_wait_ns(10000);
        f.rows.mutable_transactions(0)->set_protocol("2pc-cornus");
        f.index.Append(0, f.rows);
        WorkloadIndex calibration(2);
        auto sample = [&](int node, const char* op, uint64_t n, uint64_t total, uint64_t storage) {
            ReadReply rows;
            auto* c = rows.add_costs();
            c->set_page_id(1);
            c->set_operation(op);
            c->set_count(n);
            c->set_total_ns(total);
            c->set_storage_fetch_count(storage != 0);
            c->set_storage_fetch_ns(storage);
            calibration.Append(node, rows);
        };
        sample(0, "acquire_write", 2, 320000, 200000);
        sample(1, "remote_write", 1, 800000, 700000);
        sample(1, "remote_conflict_write", 1, 60000, 0);
        for (bool exclude : {false, true}) {
            Optimizer opt(f.index, exclude);
            std::ostringstream costs, access, commits, search;
            const auto table = opt.Calibrate(calibration, f.targets, 1, "2pc-cornus", costs, access, commits);
            const auto price = CostEvaluator(f.index, exclude).EvaluateFixNewPage({0, 1}, 0, {}, table);
            if (table.access_ns[0][1] != (exclude ? 60000 : 160000) ||
                table.access_ns[1][1] != (exclude ? 80000 : 430000) ||
                price.acquire_ns != (exclude ? 50000 : 1050000) ||
                price.transfer_log_wait_ns != 10000 ||
                price.execution_saved_ns != (exclude ? -10000 : 890000) ||
                opt.Search(f.targets, table, 1, 1, 8, search).empty() != exclude)
                throw std::runtime_error("Hybrid storage exclusion changed demand or mispriced a route");
        }
        std::ostringstream report;
        if (!f.index.WritePageCostReport(report) ||
            report.str().find("\t1\t1000.000\t50.000\t50.000\n") == std::string::npos)
            throw std::runtime_error("Hybrid raw and adjusted page times do not reconcile");
    }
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
        // Diagnostics belong to the window that admitted this transaction,
        // even if the collector was closed before the final result arrived.
        benchmark_stats::ExecutionTiming timer;
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
        timer.diagnose = true;
#endif
        timer.ns[benchmark_stats::ExecutionTiming::Other] = 2000;
        timer.rule_lookup_ns = 220;
        if (timer.diagnose) observation.RecordExecution(timer);
        observation.Finish(true, 2000, 3000, 0, true, 1000, 7000);
        ReadRequest request;
        request.set_hybrid_collect_epoch_id(17);
        ReadReply reply;
        probe.Read(request, reply);
        if (!reply.done() || reply.transactions_size() != 1 ||
            reply.transactions(0).begin_ns() != 1000 || reply.transactions(0).end_to_end_ns() != 7000)
            throw std::runtime_error("in-flight success lost at phase boundary");
        ReadReply wire;
        if (!wire.ParseFromString(reply.SerializeAsString()) || wire.transactions_size() != 1)
            throw std::runtime_error("cannot decode observed transaction");
        const auto& row = wire.transactions(0);
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
        if (row.execution_parts_size() != 44 || row.execution_parts(9) != 1780 ||
            row.execution_parts(15) != 220 || row.execute_ns() != 2000)
            throw std::runtime_error("wrong Hybrid diagnostic payload");
#else
        if (row.execution_parts_size()) throw std::runtime_error("unexpected Hybrid diagnostics");
#endif
        if (!probe.Start(18, 21)) throw std::runtime_error("cannot restart collection");
        observation.Begin(0, 43, 4, "2pc-cornus", 21);
        observation.Finish(false, 1000, 0, 300, true, 100, 1500);
        probe.Close(18);
        probe.Stop(18, {});
        request.set_hybrid_collect_epoch_id(18);
        ReadReply next;
        probe.Read(request, next);
        if (!next.done() || next.transactions_size() != 1 || next.transactions(0).transaction_id() != 43 ||
            next.transactions(0).execution_parts_size())
            throw std::runtime_error("old diagnostics leaked into new window");
    }
    {
        auto& probe = Local();
        TransactionObservation order;
        if (order.ReserveUntil(NowNs() + 1000000) || order.Reserved())
            throw std::runtime_error("PPS admitted between windows");
        std::thread opener([&] {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            if (!probe.Start(19, 22)) std::terminate();
        });
        const auto admitted = order.ReserveUntil(NowNs() + 2000000000);
        opener.join();
        if (!admitted || !order.Reserved() || order.Active())
            throw std::runtime_error("PPS reservation lost");
        // Close before the worker obtains its snapshot. Never count this
        // transaction in the next window or let the coordinator miss it.
        probe.Close(19);
        probe.Stop(19, {});
        if (probe.Start(20, 23)) throw std::runtime_error("advanced past pending PPS order");
        order.Begin(1, 99, 4, "2pc-cornus", 22);
        if (order.Reserved() || order.Id() != 19) throw std::runtime_error("wrong PPS window");
        order.Finish(true, 1200, 2000, 0, true, 100, 3300);
        ReadRequest request;
        request.set_hybrid_collect_epoch_id(19);
        ReadReply reply;
        probe.Read(request, reply);
        if (!reply.done() || reply.transactions_size() != 1 || reply.pending_transactions())
            throw std::runtime_error("PPS order missing or counted twice");
        if (!probe.Start(20, 23) || order.ReserveUntil(NowNs()))
            throw std::runtime_error("PPS admitted past outer deadline");
        probe.Close(20);
        probe.Stop(20, {});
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
        auto prior = original;
        prior.access_ns[1][1] = 15;
        prior.access_ns[0][0] = 3;
        prior.commit_ns[{2, true}] = 105;
        std::ostringstream pilot_log;
        if (opt.Search(f.targets, prior, 1, 1, 8, pilot_log) != f.targets)
            throw std::runtime_error("unexpected pilot selection");
        const auto sparse = prices(false, 1, &prior, 2);
        if (!sparse.home_from_feedback || sparse.HomeShiftNs() != 50 ||
            sparse.commit_ns.at({2, true}) != 105 || sparse.access_ns[1][1] != 15 ||
            sparse.access_ns[0][0] != 3 || sparse.baseline_home_count != 1)
            throw std::runtime_error("feedback must retain sparse buckets and the original baseline");
        const auto refreshed = prices(false, 1, &prior, 1);
        if (refreshed.commit_ns.at({2, true}) != 170 || refreshed.access_ns[1][1] != 10 ||
            !opt.Search(f.targets, refreshed, 1, 1, 8, pilot_log).empty() ||
            prior.commit_ns.at({2, true}) != 105)
            throw std::runtime_error("feedback reprice should remove an expensive remote write");
        std::ostringstream empty_log;
        const auto empty = opt.Calibrate(calibration, {}, 2, "2pc-cornus", empty_log,
                                         empty_log, empty_log, false, 1, &prior, 1);
        if (empty.home_from_feedback || empty.commit_ns != prior.commit_ns ||
            empty.access_ns[1][1] != prior.access_ns[1][1])
            throw std::runtime_error("empty pilot changed fixed prices");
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
        // At 30 ns per attempt, both pages pass the local 60 ns cutoff and
        // together cover the 100 ns Home shift. At 36 ns only page 1 passes.
        f.costs.home_from_calibration = false;
        f.costs.home_from_feedback = true;
        std::ostringstream log;
        auto feedback_plan = [&](double threshold_us) {
            return Optimizer(f.index).SearchPlan(f.targets, f.costs, 2, 1, 8, log, nullptr, threshold_us);
        };
        const auto accepted = feedback_plan(0.030);
        if (accepted.rules != f.targets || accepted.estimated_saved_ns != 50 ||
            !feedback_plan(0.036).rules.empty())
            throw std::runtime_error("feedback threshold charged the shared Home shift per page");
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
        // No set of up to eight pages pays the 392 us second-writer cost.
        // All ten pages also lose 1 us. Dropping page 10 from the full set
        // keeps the Home writer and saves 9 * 45 - 392 = 13 us.
        Fixture f;
        for (int i = 1; i <= 9; ++i) f.Page(i, 1, 45000);
        const FixedRules nine = f.targets;
        f.Page(10, 0, 1000);
        f.costs.access_ns[0][1] = 15000;
        f.costs.commit_ns[{2, true}] = 392100;
        f.Write({1, 2, 3, 4, 5, 6, 7, 8, 9, 10});
        const auto log = f.Check(8, nine, 13000);
        if (log.find("forward\t-1\t-1\t-1\t0\t0\t0\tpages=0") == std::string::npos ||
            log.find("reverse\t-1\t-1\t-1\t405000\t392000\t13000\tpages=9") == std::string::npos)
            throw std::runtime_error("reverse search failed to escape the empty plan: " + log);
    }
    for (int second : {30, 40}) {
        // Removing just one of pages 1 and 2 cannot eliminate the second
        // writer. Reverse retains both. Forward must win at 17 vs 7 ns
        // and keep its original rules when the two scores tie at 17 ns.
        Fixture f;
        f.Page(1, 1, 20);
        f.Page(2, 1, second);
        f.Page(3, 0, 17);
        f.Write({1, 2, 3});
        const auto log = f.Check(1, {{{0, 3}, 0}}, 17);
        const auto reverse = second == 30 ? "67\t60\t7" : "77\t60\t17";
        if (log.find("forward\t-1\t-1\t-1\t17\t0\t17\tpages=1") == std::string::npos ||
            log.find(std::string("reverse\t-1\t-1\t-1\t") + reverse + "\tpages=3") == std::string::npos)
            throw std::runtime_error("unexpected forward/reverse comparison: " + log);
    }
    {
        // The full placement and all one-page deletions lack a commit
        // bucket. Missing prices must not be mistaken for free commits.
        Fixture f;
        f.Page(1, 1, 500);
        f.Page(2, 1, 500);
        f.Page(3, 0, 17);
        f.Write({1});
        f.Write({2});
        f.Write({3});
        f.costs.commit_ns.erase({1, false});
        f.Check(1, {{{0, 3}, 0}}, 17);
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
        // Neither page 1 nor 2 covers the second writer's 60 ns alone.
        // Jointly they save 1 ns. Page 4 has positive execution savings
        // but its single remote commit costs 20 ns extra.
        Fixture f;
        f.Page(1, 1, 31);
        f.Page(2, 1, 30);
        f.Page(3, 0, 5);
        const FixedRules expected = f.targets;
        f.Page(4, 2, 5);
        f.Write({1, 2, 3});
        f.Write({4});
        f.Check(3, expected, 6);
    }
    {
        // The group is entirely local. Reconsidering it from different seeds
        // must keep just the two positive gains, without charging a commit.
        Fixture f;
        f.Page(1, 0, 11);
        f.Page(2, 0, 10);
        f.Page(3, 0, 30);
        f.costs.access_ns[0][1] = 10.25;
        f.Write({1, 2, 3});
        f.Check(3, {{{0, 1}, 0}, {{0, 3}, 0}}, 20.5);
    }
    {
        // No locally profitable page, but a negative Home shift pays for
        // fixing the least expensive nonempty prefix.
        Fixture f;
        f.Page(1, 0, 5);
        f.Page(2, 0, 7);
        f.costs.access_ns[0][1] = 10.25;
        f.costs.home_from_calibration = true;
        f.costs.baseline_home_count = 1;
        f.costs.baseline_home_ns = 130;
        f.Write({1, 2});
        f.Check(2, {{{0, 2}, 0}}, 26.75);
    }
    {
        // Page 2 saves 2^-28 ns in isolation. Adding it to 2^30 ns in
        // canonical double order ties the shorter plan, despite its sign.
        Fixture f;
        f.Page(1, 0, (1 << 30) + 1);
        f.Page(2, 0, 1);
        f.costs.access_ns[0][1] = 1.0 - 0x1p-28;
        f.Write({1, 2});
        f.Check(2, {{{0, 1}, 0}}, 1 << 30);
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
    {
        // Baseline saw two keys on page 1 and the same numeric key in another
        // table. Complete rules must also route key 13 without merging tables.
        Fixture f;
        f.Write({1, 1});
        auto* other = f.rows.mutable_transactions(0)->add_accesses();
        other->set_table_id(1); other->set_page_id(1); other->set_key(11); other->set_reads(1);
        f.index.Append(0, f.rows);
        const FixedRules pages{{{0, 1}, 2}, {{1, 1}, 0}};
        auto lookup = [](const PageKeysRequest& request, PageKeysReply& reply) {
            for (const auto& page : request.pages()) {
                auto* row = reply.add_pages();
                *row->mutable_page() = page;
                if (page.table_id() == 0) { row->add_keys(13); row->add_keys(12); }
                row->add_keys(11);
            }
        };
        const auto observed = Optimizer(f.index).Keys(pages, 2, "2pc");
        const auto full = FullPageRules(f.index, pages, 3, "2pc", lookup);
        if (observed.keys_size() != 3 || full.keys_size() != 4 || full.version() != 3 ||
            full.protocol() != "2pc" || full.keys(2).key() != 13 || full.keys(2).target() != 2 ||
            full.keys(3).table_id() != 1 || full.keys(3).key() != 11 || full.keys(3).target() != 0)
            throw std::runtime_error("incorrect Hybrid full-page rules");
        for (int failure = 0; failure < 3; ++failure) {
            try {
                FullPageRules(f.index, pages, 3, "2pc", [&](const auto& request, auto& reply) {
                    lookup(request, reply);
                    if (failure == 0) reply.mutable_pages()->RemoveLast();
                    if (failure == 1) reply.mutable_pages(0)->mutable_keys()->RemoveLast();
                    if (failure == 2) reply.mutable_pages(0)->add_keys(13);
                });
            } catch (const std::runtime_error&) { continue; }
            throw std::runtime_error("accepted malformed Hybrid page index");
        }
    }
    {
        Fixture f;
        for (int i = 1; i <= kPageBatchSize + 1; ++i) {
            f.Page(i, 1, 1);
            f.Write({i});
        }
        f.index.Append(0, f.rows);
        int calls = 0;
        auto lookup = [&](const PageKeysRequest& request, PageKeysReply& reply) {
            ++calls;
            for (const auto& page : request.pages()) {
                auto* row = reply.add_pages();
                *row->mutable_page() = page;
                row->add_keys(10 * page.page_id() + 1);
            }
        };
        const auto empty = FullPageRules(f.index, {}, 1, "2pc", lookup);
        const auto full = FullPageRules(f.index, f.targets, 2, "2pc", lookup);
        if (empty.keys_size() || calls != 2 || full.keys_size() != kPageBatchSize + 1)
            throw std::runtime_error("incorrect Hybrid page lookup batching");
    }
}
