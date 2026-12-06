#pragma once
#include <array>
#include <atomic>
#include <cstdint>
#include <ostream>

namespace undo_create_stats {
// Only fresh page acquisitions, including rollover. The outer Append timer
// also covers caller checks and publishing these counters.
enum Part { LocalLock, Request, Permission, Blank, Buffer, Granted, Cleanup, Parts };
inline constexpr const char* names[] = {
    "local_lock", "request", "permission", "blank", "buffer", "granted", "cleanup"
};
struct alignas(64) Row {
    std::atomic<uint64_t> count{0};
    std::array<std::atomic<uint64_t>, Parts> ns{};
};
inline std::array<Row, 32> rows{};
inline void Record(uint64_t ordinal, const uint64_t (&marks)[Parts + 1]) {
    auto& row = rows[ordinal % rows.size()];
    for (size_t i = 0; i < Parts; ++i)
        row.ns[i].fetch_add(marks[i + 1] - marks[i], std::memory_order_relaxed);
    row.count.fetch_add(1, std::memory_order_relaxed);
}
inline void Reset() {
    for (auto& row : rows) {
        row.count = 0;
        for (auto& ns : row.ns) ns = 0;
    }
}
inline void Dump(std::ostream& out) {
    uint64_t count = 0;
    std::array<uint64_t, Parts> ns{};
    for (const auto& row : rows) {
        count += row.count.load();
        for (size_t i = 0; i < Parts; ++i) ns[i] += row.ns[i].load();
    }
    out << "undo_create_count=" << count << '\n';
    for (size_t i = 0; i < Parts; ++i)
        out << "undo_create_" << names[i] << "_ns=" << ns[i] << '\n';
}
}  // namespace undo_create_stats
