#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

namespace storage {

struct FlushOptions {
    uint64_t undo_bytes = 0;  // zero disables tracking for this file class
    std::chrono::milliseconds max_age{5000};
    uint64_t data_bytes = 0;
};

enum class PageKind { Undo, Data };

// Counts cover the entire process, including prewarm. Bytes count distinct
// modified pages per generation, not physical device traffic.
struct FlushStats {
    uint64_t size_calls = 0, age_calls = 0, submitted_bytes = 0;
    uint64_t total_ns = 0, max_ns = 0;
    uint64_t pending_bytes = 0, inflight_bytes = 0, peak_pending_bytes = 0;
};

// Fds must remain valid through Stop() or an explicit SyncAll before close.
// One worker serializes background syncs on the shared device.
class PageFlusher {
public:
    using SyncFile = std::function<void(int)>;
    static void SyncFd(int fd);
    explicit PageFlusher(FlushOptions options, SyncFile sync = SyncFd);
    ~PageFlusher();
    void Mark(int fd, uint32_t page, PageKind kind = PageKind::Undo);
    void Stop();
    void SyncAll(const std::vector<int>& fds);
    FlushStats Stats(PageKind kind = PageKind::Undo) const;

private:
    using Clock = std::chrono::steady_clock;
    struct Dirty {
        // Sparse bitmap: a high page number must not allocate a dense prefix.
        std::unordered_map<uint32_t, uint64_t> words;
        uint64_t bytes = 0;
        Clock::time_point first;
    };
    struct Group {
        explicit Group(uint64_t limit) : threshold(limit) {}
        const uint64_t threshold;
        std::map<int, Dirty> dirty;
        FlushStats stats;
    };
    void Run();
    const std::chrono::milliseconds max_age_;
    const SyncFile sync_;
    mutable std::mutex mutex_;
    std::condition_variable wake_;
    Group undo_, data_;
    bool stopping_ = false, draining_ = false;
    std::thread worker_;
};

}  // namespace storage
