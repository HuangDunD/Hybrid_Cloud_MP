#include "dtx/benchmark_stats.h"
#include <numeric>
#include <sstream>

static void TestExecutionBreakdown() {
    using E = benchmark_stats::ExecutionTiming;
    using F = benchmark_stats::FetchBreakdown;
    benchmark_stats::Attempt attempt;
    attempt.Start();
    auto& t = attempt.execution;
    // Two calls during the same attempt. The second starts after an idle gap.
    t.Start(10);
    t.Switch(E::LocalRecord, 30);
    t.Switch(E::RowCopy, 130);
    t.Stop(150);
    t.Start(200);
    t.Switch(E::Acquire, 210);
    t.Stop(300);
    t.rule_lookup_ns = 12;
    t.read.Record(false, 80, 17, 0);
    t.write.Record(true, 75, 11, 5);
    t.write.values[F::RpcCount] = 1;
    t.write.values[F::RpcNs] = 40;
    t.write.values[F::PendingCount] = 1;
    t.write.values[F::PendingNs] = 20;
    std::array<uint64_t, E::diagnostic_count> parts{};
    size_t n = 0;
    t.ForEachDiagnostic([&](uint64_t value) { parts.at(n++) = value; });
    constexpr size_t read = E::Count + 1, write = read + F::Count;
    if (n != parts.size() || std::accumulate(parts.begin(), parts.begin() + read, uint64_t{}) != 240 ||
        t.ns[E::Other] != 30 || parts[E::Other] != 18 || parts[E::Count] != 12 ||
        parts[E::LocalRecord] != 100 || parts[E::Acquire] != 90 ||
        parts[read + F::ReadyNs] != 80 || parts[read + F::LockNs] ||
        parts[write + F::PermissionNs] != 75 || parts[write + F::LockNs] != 11 ||
        parts[write + F::LogWaitNs] != 5)
        throw std::runtime_error("execution partition double-counts a nested interval");
    int calls = 0;
    F::Measure(nullptr, F::ManagerCount, [&] { ++calls; });
    if (F::Measure(&t.read, F::ManagerCount, [&] { return ++calls; }) != 2 ||
        t.read.values[F::ManagerCount] != 1)
        throw std::runtime_error("diagnostic wrapper changed call count or return value");
    attempt.Start();
    t.ForEachDiagnostic([](uint64_t value) {
        if (value) throw std::runtime_error("execution counters leaked into next attempt");
    });
}

int main() {
    TestExecutionBreakdown();
    using namespace benchmark_stats;
    Totals totals;
    Attempt a;
    // Use a short simulated measurement interval so this test does not
    // depend on the machine's uptime.
    constexpr uint64_t tick = 1000;
    const auto origin = NowNs() - 61 * tick;
    auto measure = [&](uint64_t offset, bool success) {
        a.Start();
        a.start_ns = origin + offset;
        a.stage_ns[Begin] = 200;
        a.stage_ns[Execute] = 300;
        a.stage_ns[Commit] = success ? 500 : 0;
        a.Finish(totals, 4, true, success);
        const auto elapsed = a.elapsed_ns;
        a.Finish(totals, 4, true, success);
        if (!elapsed || elapsed != a.elapsed_ns) throw std::runtime_error("attempt timer not retained");
        return elapsed;
    };
    runtime.Configure("time", 60 * tick / 1e9, 10);
    runtime.Start(origin);
    measure(45 * tick, true);
    runtime.phase = Runtime::Measure;
    measure(40 * tick - 1, true);
    const auto inside = measure(40 * tick, true);
    const auto failure = measure(60 * tick - 1, false);
    measure(60 * tick, false);
    runtime.Configure("count", 60, 0);
    measure(41 * tick, true);
    Totals merged;
    merged.Merge(totals);
    const auto& tail = merged.tail;
    if (tail.success != 1 || tail.failed != 1 ||
        tail.total_ns != inside || tail.failed_ns != failure ||
        tail.begin_ns != 200 || tail.execute_ns != 300 || tail.commit_ns != 500)
        throw std::runtime_error("incorrect last-third sampling or aggregation");
    std::ostringstream out;
    merged.Dump(out);
    if (out.str().find("stats_tail_success=1\n") == std::string::npos)
        throw std::runtime_error("tail totals missing from result");
}
