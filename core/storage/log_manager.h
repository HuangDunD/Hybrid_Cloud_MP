#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <bthread/mutex.h>
#include "common.h"
#include "storage/disk_manager.h"
#include "logreplay.h"
#include "wal_segments.h"

// Each compute node owns one append stream on shared storage. Different streams
// have independent file descriptors and synchronization; batching is at compute.
class LogManager {
public:
    LogManager(DiskManager* disk_manager, LogReplay* log_replay,
               std::string file_prefix = LOG_FILE_NAME, uint64_t preallocate_bytes = 0);
    ~LogManager();
    // Prepare current + next segments, optionally more capacity per stream,
    // before storage accepts benchmark RPCs.
    void InitializeStreams(int node_count, uint64_t startup_cache_bytes = 0,
                           bool reverse_order = false);
    // Quiesce all append streams at a benchmark phase boundary. This preserves
    // each stream offset and closes its active descriptor without deleting WAL.
    void IsolateBenchmarkPhase();
    void ResetBenchmarkStats();
    struct WriteTiming { uint64_t write_ns = 0, sync_ns = 0; };
    void write_batch_log_to_disk(const std::string& batch_log, WriteTiming* timing = nullptr);
    void write_batch_log_to_disk(char* batch_log, size_t size);
    void write_raft_log_to_disk(const std::string& batch_log);
    int64_t get_lseek_time_ns() const;
    int64_t get_write_time_ns() const;
    int64_t get_fdatasync_time_ns() const;
    int64_t get_logwrite_count() const;
    int64_t get_fdatasync_count() const;
    // Sum all fdatasync waits for a batch, including a possible segment split.
    static constexpr uint64_t kSlowBatchNs = 500000;
    uint64_t slow_sync_batches() const { return slow_sync_batches_.load(); }
    uint64_t slow_sync_ns() const { return slow_sync_ns_.load(); }
    uint64_t max_sync_ns() const { return max_sync_ns_.load(); }
    int64_t get_group_commit_logwrite_sum() const;
    uint64_t initialized_segments() const;
    uint64_t initialization_ns() const;
    LogReplay* log_replay_;
private:
    struct Stream {
        int fd = -1;
        uint64_t end = 0;
        std::unique_ptr<wal::Writer> segments;
        bthread::Mutex mutex;
        ~Stream() { if (fd >= 0) close(fd); }
    };
    Stream& GetStream(node_id_t node);
    void AppendAndSync(const char* data, size_t size, WriteTiming* timing = nullptr);
    std::string file_prefix_;
    const uint64_t preallocate_bytes_;
    mutable std::mutex streams_mutex_;
    std::unordered_map<node_id_t, std::unique_ptr<Stream>> streams_;
    std::atomic<int64_t> write_total_time_ns_{0};
    void RecordBatchSync(uint64_t ns);
    std::atomic<uint64_t> slow_sync_batches_{0}, slow_sync_ns_{0}, max_sync_ns_{0};
    std::atomic<int64_t> fdatasync_total_time_ns_{0};
    std::atomic<int64_t> logwrite_count_{0};
    std::atomic<int64_t> fdatasync_count_{0};
};
