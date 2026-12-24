#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <unistd.h>
#include <bthread/mutex.h>
#include <bthread/condition_variable.h>
#include "sm_manager.h"
#include "common.h"
#include "log_record.h"
#include "disk_manager.h"
#include "base/data_item.h"
#include "util/bitmap.h"
#include "storage/sql_recovery.h"
#include "wal_segments.h"
#include "storage/page_flusher.h"

// A shared replay scheduler reads independent node WALs. The ordering unit is
// (table, page): apply a record only after its prev_lsn, never by file arrival.
class LogReplay {
public:
    LogReplay(DiskManager* disk, SmManager* sm, const std::string mode,
              std::unordered_map<table_id_t, std::string> table_names = {},
              storage::FlushOptions flush = {});
    ~LogReplay();
    // Stop only the WAL replay worker. The page flusher remains active so
    // experiments can isolate replay CPU/read pressure from dirty-page writeback.
    void StopReplayWorker();
    // Sync page and undo writes already produced by replay while keeping the
    // background page flusher alive for the evaluation phase.
    void SyncBackgroundPages();
    // Finish the active replay pass and join the worker without consuming the remaining WAL.
    void StopBackgroundReplay();
    void RecoverAndStart(bool collect_sql_outcomes = false);
    std::map<int, uint64_t> DurableOffsets() const;
    static std::string LogFilePath(node_id_t node);
    void RegisterStream(node_id_t node, uint64_t durable_end, bool segmented = false, uint64_t payload_bytes = 0,
                        const std::string& segment_path = {});
    void PublishDurable(node_id_t node, uint64_t durable_end, uint64_t payload_bytes);
    wal::Tail StreamTail(node_id_t node) const;
    void Drain(bool report_progress = false); // called after compute nodes have flushed their final batches
    bool WaitUntilReplayed(std::chrono::milliseconds timeout);
    uint64_t RecordsRead() const { return records_read_.load(); }
    uint64_t RecordsReplayed() const { return records_replayed_.load(); }
    uint64_t PendingRecords() const { return pending_records_.load(); }
    bool WaitUntilRead(uint64_t count, std::chrono::milliseconds timeout);

    uint64_t DurableBytes() const;
    uint64_t ReadBytes() const;
    void WaitForPage(const std::string& table, page_id_t page, LLSN target);
    // Publish only after the data and page header writes have completed.
    void PublishPageApplied(const std::string& table, page_id_t page, LLSN lsn);
    void ForgetTableProgress(const std::string& table);
    // WAL byte counts/record progress remain lifetime diagnostics.
    void ResetBenchmarkStats() { page_wait_count_ = 0; page_wait_time_ns_ = 0; }
    uint64_t PageWaitCount() const { return page_wait_count_.load(); }
    uint64_t PageWaitTimeNs() const { return page_wait_time_ns_.load(); }
    void apply_undo_log(const LogRecord* log);
    void set_table_name_map(std::unordered_map<table_id_t, std::string> names);
    void BeginBenchmarkBoot(const storage_service::OpendbRequest& req, unsigned members);
    SqlRecovery& SqlImage() { return sql_recovery_; }
    storage::FlushStats BackgroundStats(storage::PageKind kind) const {
        return flusher_ ? flusher_->Stats(kind) : storage::FlushStats{};
    }
    undo::Store& UndoStore() { return undo_store_; }
private:
    SqlRecovery sql_recovery_;
    std::map<int, uint64_t> cold_offsets_;
    std::set<std::pair<std::string, page_id_t>> benchmark_pages_;
    struct Stream {
        node_id_t node;
        int fd = -1;
        std::atomic<uint64_t> durable_end{0};
        std::atomic<uint64_t> read_offset{0};
        std::atomic<uint64_t> durable_bytes{0}, read_bytes{0};
        std::unique_ptr<wal::Reader> segments;
        std::vector<char> buffer;
        ~Stream() { if (fd >= 0) close(fd); }
    };
    using PageKey = std::pair<std::string, page_id_t>;
    using Pending = std::map<LLSN, std::shared_ptr<LogRecord>>;
    struct PageProgress {
        bthread::Mutex mutex;
        bthread::ConditionVariable changed;
        LLSN applied = 0;
        bool initialized = false;
    };
    // Version metadata only: no data pages are cached here. Entries are created
    // on versioned fetch, and initialized from the file after restart.
    bthread::Mutex page_progress_mutex_;
    std::map<PageKey, std::shared_ptr<PageProgress>> page_progress_;
    std::atomic<uint64_t> page_wait_count_{0};
    std::atomic<uint64_t> page_wait_time_ns_{0};
    void replayFun();
    bool ReadStream(Stream& stream, bool recovering_sql = false, bool collect_sql_outcomes = false,
                    bool benchmark_image_only = false);
    void Dispatch(const std::shared_ptr<LogRecord>& log);
    void CheckHistory(const LogRecord& log);
    bool ShouldReplaySqlRecord(const LogRecord& log, uint64_t record_end) const;
    void apply_single_log(LogRecord* log);
    RmFileHdr RowFileHeader(int fd);
    std::unordered_map<int, RmFileHdr> row_file_headers_;
    bool PageForLog(const LogRecord& log, PageKey& key) const;
    bool CaughtUp() const; // streams_mutex_ held
    int ResolveTableFd(table_id_t table_id, const char* name, size_t size);
    std::string ResolveTableName(table_id_t table_id, const char* name, size_t size) const;

    DiskManager* disk_manager_;
    std::unique_ptr<storage::PageFlusher> flusher_;
    const bool flush_data_;
    undo::Store undo_store_;
    SmManager* sm_manager;
    std::string mode;
    std::unordered_map<table_id_t, std::string> table_name_map_;
    std::unordered_map<table_id_t, int> table_fd_cache_;
    std::mutex table_fd_mutex_;
    mutable std::mutex streams_mutex_;
    std::map<node_id_t, std::unique_ptr<Stream>> streams_;
    std::condition_variable cv_;
    std::atomic<bool> replay_stop_{false};
    std::thread replay_thread_;
    // Only the replay thread accesses page state and the dependency queues.
    std::map<PageKey, Pending> waiting_;
    std::set<int> replayed_files_;
    std::atomic<uint64_t> records_read_{0};
    std::atomic<uint64_t> records_replayed_{0};
    std::atomic<uint64_t> pending_records_{0};
};
