#include "storage/page_flusher.h"

#include <algorithm>
#include <cerrno>
#include <unistd.h>
#include <utility>
#include <butil/logging.h>
#include "common.h"

namespace storage {

void PageFlusher::SyncFd(int fd) {
    int result;
    do {
        result = fdatasync(fd);
    } while (result < 0 && errno == EINTR);
    PCHECK(result == 0) << "replay fdatasync";
}

PageFlusher::PageFlusher(FlushOptions options, SyncFile sync)
    : max_age_(options.max_age), sync_(std::move(sync)),
      undo_(options.undo_bytes), data_(options.data_bytes) {
    CHECK((undo_.threshold || data_.threshold) && max_age_.count() > 0 && sync_);
    worker_ = std::thread(&PageFlusher::Run, this);
}

PageFlusher::~PageFlusher() { Stop(); }

void PageFlusher::Stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    wake_.notify_all();
    if (worker_.joinable()) worker_.join();
}

FlushStats PageFlusher::Stats(PageKind kind) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return (kind == PageKind::Undo ? undo_ : data_).stats;
}

void PageFlusher::Mark(int fd, uint32_t page, PageKind kind) {
    auto& group = kind == PageKind::Undo ? undo_ : data_;
    if (!group.threshold) return;
    std::lock_guard<std::mutex> lock(mutex_);
    auto& file = group.dirty[fd];
    auto& word = file.words[page / 64];
    const auto bit = uint64_t{1} << (page % 64);
    if (word & bit) return;
    word |= bit;
    if (!file.bytes) file.first = Clock::now();
    file.bytes += PAGE_SIZE;
    auto& pending = group.stats.pending_bytes;
    pending += PAGE_SIZE;
    group.stats.peak_pending_bytes = std::max(group.stats.peak_pending_bytes, pending);
    if (pending == PAGE_SIZE || (pending >= group.threshold && pending - PAGE_SIZE < group.threshold))
        wake_.notify_all();
}

void PageFlusher::Run() {
    std::unique_lock<std::mutex> lock(mutex_);
    Group* preferred = &undo_;
    while (!stopping_) {
        if (draining_ || (undo_.dirty.empty() && data_.dirty.empty())) {
            wake_.wait(lock);
            continue;
        }
        // Oldest expired file first. Otherwise alternate eligible groups and
        // choose the largest file within that group.
        Group* group = nullptr;
        int fd = -1;
        auto deadline = Clock::time_point::max();
        const auto now = Clock::now();
        for (auto* g : {preferred, preferred == &undo_ ? &data_ : &undo_}) {
            for (const auto& [id, file] : g->dirty) {
                const auto due = file.first + max_age_;
                if (due >= deadline) continue;
                deadline = due;
                if (due <= now) {
                    group = g;
                    fd = id;
                }
            }
            if (!group && g->threshold && g->stats.pending_bytes >= g->threshold) {
                group = g;
                fd = std::max_element(g->dirty.begin(), g->dirty.end(), [](const auto& a, const auto& b) {
                    return a.second.bytes < b.second.bytes;
                })->first;
            }
        }
        if (!group) {
            wake_.wait_until(lock, deadline);
            continue;
        }
        const bool expired = deadline <= now;
        preferred = group == &undo_ ? &data_ : &undo_;
        // Detach before unlocking. Even a concurrent rewrite of the same
        // page enters the next bitmap and survives completion of this sync.
        auto batch = group->dirty.extract(fd);
        const uint64_t bytes = batch.mapped().bytes;
        auto& stats = group->stats;
        stats.pending_bytes -= bytes;
        stats.inflight_bytes = bytes;
        lock.unlock();
        const auto start = Clock::now();
        sync_(fd);
        const uint64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now() - start).count();
        batch = {};
        lock.lock();
        stats.inflight_bytes = 0;
        ++(expired ? stats.age_calls : stats.size_calls);
        stats.submitted_bytes += bytes;
        stats.total_ns += ns;
        stats.max_ns = std::max(stats.max_ns, ns);
        if (draining_) wake_.notify_all();
    }
}

void PageFlusher::SyncAll(const std::vector<int>& fds) {
    // Drain and DDL quiesce the relevant replay writers first. Synchronize
    // even untracked files. Never hold a replay page or bitmap lock over I/O.
    std::unique_lock<std::mutex> lock(mutex_);
    wake_.wait(lock, [&] { return !draining_; });
    draining_ = true;
    wake_.wait(lock, [&] { return !undo_.stats.inflight_bytes && !data_.stats.inflight_bytes; });
    for (auto* group : {&undo_, &data_}) {
        for (int fd : fds) {
            auto it = group->dirty.find(fd);
            if (it == group->dirty.end()) continue;
            group->stats.pending_bytes -= it->second.bytes;
            group->dirty.erase(it);
        }
    }
    lock.unlock();
    for (int fd : fds) sync_(fd);
    lock.lock();
    draining_ = false;
    wake_.notify_all();
}

}  // namespace storage
