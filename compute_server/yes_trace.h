#pragma once
#include <array>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <string>
#include <vector>

// Short, opt-in trace. Match (home, commit timestamp, writer) offline.
// Only durations cross clock domains. No additional RPC or WAL fields.
namespace yes_trace {
inline bool enabled = false;
template <size_t N> struct Buffer {
    using Row = std::array<uint64_t, N>;
    std::mutex mu;
    std::vector<Row> rows;
    uint64_t dropped = 0;
    void append(Row row) {
        std::lock_guard<std::mutex> guard(mu);
        if (rows.size() < rows.capacity()) rows.push_back(row);
        else ++dropped;
    }
    void dump(const char* name, std::ostream& stats) {
        std::lock_guard<std::mutex> guard(mu);
        std::ofstream out(std::string(name) + ".bin", std::ios::binary);
        out.write(reinterpret_cast<const char*>(rows.data()), rows.size() * sizeof(Row));
        out.close();
        stats << name << "_rows=" << rows.size() << '\n'
              << name << "_dropped=" << dropped << '\n'
              << name << "_write_error=" << !out << '\n';
    }
};
inline Buffer<6> replies;
inline Buffer<15> participants;
inline void init() {
    auto flag = std::getenv("HYBRID_TRACE_YES");
    enabled = flag && std::string(flag) == "1";
    if (enabled) {
        replies.rows.reserve(500000);
        participants.rows.reserve(500000);
    }
}
}
