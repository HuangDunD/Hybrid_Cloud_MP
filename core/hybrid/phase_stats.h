#pragma once
#include "hybrid/collection.pb.h"
#include <algorithm>
#include <ostream>
#include <stdexcept>
#include <vector>

namespace hybrid {
// Derive all success-only metrics from the same complete observations. Retain
// the raw attempt columns for existing tools and never impute missing timers.
struct PhaseStats {
    std::vector<uint64_t> success;
    uint64_t begin = 0, execute = 0, commit = 0, total = 0;
    uint64_t aborts = 0, failed = 0;
    uint64_t attempt_execute = 0, attempt_commit = 0;

    void Add(const Transaction& t) {
        if (!t.complete() || !t.end_to_end_ns())
            throw std::runtime_error("incomplete Hybrid attempt or missing end-to-end timing");
        attempt_execute += t.execute_ns();
        attempt_commit += t.commit_ns();
        if (t.committed()) {
            success.push_back(t.end_to_end_ns());
            total += t.end_to_end_ns();
            begin += t.begin_ns();
            execute += t.execute_ns();
            commit += t.commit_ns();
        } else {
            ++aborts;
            failed += t.end_to_end_ns();
        }
    }

    void Write(std::ostream& out) {
        auto emit = [&](uint64_t ns, size_t n) {
            out << '\t';
            if (n) out << double(ns) / n / 1000;
            else out << "N/A";
        };
        const auto n = success.size();
        emit(begin, n); emit(execute, n); emit(commit, n); emit(total, n);
        emit(failed, aborts); emit(failed, n);
        std::sort(success.begin(), success.end());
        for (size_t p : {50, 95, 99}) emit(n ? success[(p * n + 99) / 100 - 1] : 0, n ? 1 : 0);
    }
};
} // namespace hybrid
