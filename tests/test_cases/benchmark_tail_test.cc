#include "dtx/benchmark_stats.h"
#include <sstream>

int main() {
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
