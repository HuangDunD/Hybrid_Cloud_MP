#pragma once

#include <array>
#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <ostream>
#include <map>
#include <string>
#include <sstream>
#include <stdexcept>
#include <thread>

// Coordinator-side measurements. Each DTX owns its counters; workers merge them
// under the existing statistics mutex after execution, never on the hot path.
namespace benchmark_stats {
inline uint64_t NowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}
enum Stage { Begin, Execute, Commit, Abort, StageCount };
inline constexpr const char* stages[] = {"begin", "execute", "commit", "abort"};
inline constexpr const char* paths[] = {"eager", "lazy", "2pc", "single", "mix_lazy", "mix_2pc"};

// One measurement clock per compute node, started after all local workers initialize.
// Outcome counters are updated by workload loops, never by participant RPCs/TxExe.
struct Runtime {
    bool timed = false;
    double run_seconds = 60, prewarm_seconds = 10;
    enum Phase { Prewarm, ResetWorkers, Measure };
    std::atomic<Phase> phase{Measure};
    std::atomic<unsigned> paused{0}, reset_done{0};
    uint64_t prewarm_attempts = 0, prewarm_commits = 0;
    std::atomic<unsigned> ready{0};
    std::atomic<uint64_t> start_ns{0}, last_finish_ns{0};
    // For rule generation only, run_seconds is a timeout. The coordinator
    // closes admissions after exporting the rules, including between windows.
    std::atomic<uint64_t> training_end_ns{0};
    std::atomic<uint64_t> attempts{0}, commits{0}, aborts{0};
    std::atomic<uint64_t> window_attempts{0}, window_commits{0}, window_aborts{0};
    // Hybrid pauses admissions while the storage layer checkpoints the end of
    // calibration. Attempts already in flight are allowed to finish.
    std::atomic<bool> admissions_paused{false};
    std::atomic<uint64_t> active_attempts{0};
    uint64_t end_ns = 0; // Written only after all workers have finished.
    void Configure(const std::string& mode, double seconds, double prewarm = 10) {
        if ((mode != "count" && mode != "time") || !(seconds > 0 && seconds <= 86400))
            throw std::invalid_argument("Invalid benchmark run mode/run time");
        if (!(prewarm >= 0 && prewarm <= 86400))
            throw std::invalid_argument("Invalid benchmark prewarm time");
        timed = mode == "time"; run_seconds = seconds; prewarm_seconds = prewarm;
        training_end_ns = 0;
        phase = prewarm > 0 ? Prewarm : Measure;
    }
    uint64_t Deadline() const {
        const bool warming = phase.load() == Prewarm;
        const auto limit = start_ns.load() + static_cast<uint64_t>((warming ? prewarm_seconds : run_seconds) * 1e9);
        const auto end = training_end_ns.load(std::memory_order_relaxed);
        return end && !warming ? std::min(end, limit) : limit;
    }
    void Start(uint64_t now = NowNs()) { start_ns.store(now); }
    bool WithinWindow(uint64_t now) const { return (!timed && phase.load() != Prewarm) || now < Deadline(); }
    bool TryStart(uint64_t local_attempts, uint64_t limit, uint64_t now = NowNs()) {
        if (admissions_paused.load(std::memory_order_acquire)) return false;
        if ((timed || phase.load() == Prewarm) ? !WithinWindow(now) : local_attempts >= limit) return false;
        active_attempts.fetch_add(1, std::memory_order_acq_rel);
        if (admissions_paused.load(std::memory_order_acquire)) {
            active_attempts.fetch_sub(1, std::memory_order_acq_rel);
            return false;
        }
        attempts.fetch_add(1, std::memory_order_relaxed);
        window_attempts.fetch_add(1, std::memory_order_relaxed);
        return true;
    }
    void Finish(bool success, uint64_t now = NowNs()) {
        (success ? commits : aborts).fetch_add(1, std::memory_order_relaxed);
        if (WithinWindow(now))
            (success ? window_commits : window_aborts).fetch_add(1, std::memory_order_relaxed);
        auto last = last_finish_ns.load();
        while (last < now && !last_finish_ns.compare_exchange_weak(last, now)) {}
        active_attempts.fetch_sub(1, std::memory_order_acq_rel);
    }
    void PauseAdmissions() { admissions_paused.store(true, std::memory_order_release); }
    void WaitAdmissionsIdle() const {
        while (active_attempts.load(std::memory_order_acquire) != 0) std::this_thread::yield();
    }
    void ResumeAdmissions() { admissions_paused.store(false, std::memory_order_release); }
    void Stop() { end_ns = std::max(last_finish_ns.load(), timed ? Deadline() : start_ns.load()); }
    double MeasuredSeconds() const {
        if (timed && training_end_ns.load())
            return static_cast<double>(std::max(Deadline(), start_ns.load()) - start_ns.load()) / 1e9;
        return timed ? run_seconds : static_cast<double>(end_ns - start_ns.load()) / 1e9;
    }
    void Dump(std::ostream& out) const {
        const double measured = MeasuredSeconds();
        const double elapsed = static_cast<double>(end_ns - start_ns.load()) / 1e9;
        out << "benchmark_run_mode=" << (timed ? "time" : "count") << '\n'
            << "benchmark_prewarm_seconds=" << prewarm_seconds << '\n'
            << "benchmark_prewarm_attempts=" << prewarm_attempts << '\n'
            << "benchmark_prewarm_commits=" << prewarm_commits << '\n'
            << "benchmark_run_seconds=" << run_seconds << '\n'
            << "benchmark_measurement_seconds=" << measured << '\n'
            << "benchmark_elapsed_seconds=" << elapsed << '\n'
            << "benchmark_drain_seconds=" << std::max(0.0, elapsed - measured) << '\n'
            << "benchmark_window_attempts=" << window_attempts.load() << '\n'
            << "benchmark_window_commits=" << window_commits.load() << '\n'
            << "benchmark_window_aborts=" << window_aborts.load() << '\n'
            << "benchmark_final_attempts=" << attempts.load() << '\n'
            << "benchmark_final_commits=" << commits.load() << '\n'
            << "benchmark_final_aborts=" << aborts.load() << '\n'
            << "benchmark_committed_tps=" << (measured > 0 ? window_commits.load() / measured : 0) << '\n'
            << "benchmark_completed_tps=" << (measured > 0 ? (window_commits.load() + window_aborts.load()) / measured : 0) << '\n';
    }
};
inline Runtime runtime;

struct Row {
    uint64_t completed = 0, committed = 0, aborted = 0;
    uint64_t total_ns = 0, committed_ns = 0, aborted_ns = 0;
    std::array<uint64_t, StageCount> stage_ns{};
    void Merge(const Row& other) {
        completed += other.completed; committed += other.committed; aborted += other.aborted;
        total_ns += other.total_ns; committed_ns += other.committed_ns; aborted_ns += other.aborted_ns;
        for (int i = 0; i < StageCount; ++i) stage_ns[i] += other.stage_ns[i];
    }
    void Dump(std::ostream& out, const std::string& prefix) const {
        out << prefix << "completed=" << completed << '\n'
            << prefix << "committed=" << committed << '\n'
            << prefix << "aborted=" << aborted << '\n'
            << prefix << "total_ns=" << total_ns << '\n'
            << prefix << "committed_ns=" << committed_ns << '\n'
            << prefix << "aborted_ns=" << aborted_ns << '\n';
        for (int i = 0; i < StageCount; ++i)
            out << prefix << stages[i] << "_ns=" << stage_ns[i] << '\n';
    }
};
// A transaction's coordinator observes durable YES replies on one clock.
struct PrepareSample {
    uint64_t count = 0, first_ns = 0, tail_ns = 0, all_ns = 0;
    void Merge(const PrepareSample& other) {
        count += other.count; first_ns += other.first_ns;
        tail_ns += other.tail_ns; all_ns += other.all_ns;
    }
    void Dump(std::ostream& out, const std::string& prefix) const {
        out << prefix << "prepare_sample_count=" << count << '\n'
            << prefix << "prepare_first_ns=" << first_ns << '\n'
            << prefix << "prepare_tail_ns=" << tail_ns << '\n'
            << prefix << "prepare_all_ns=" << all_ns << '\n';
    }
};

// Request-side, mutually exclusive page acquisition paths, not RTT estimates.
// A pending release can contain concurrent revocations and asynchronous pushes.
enum PagePath { LocalReady, LocalManager, OwnerManager, ForwardedPage,
                LocalUpgrade, StoragePage, PagePathCount };
inline constexpr const char* page_paths[] = {"local_ready", "local_manager", "owner_manager",
    "forwarded_page", "local_upgrade", "storage_page"};
inline constexpr const char* page_phases[] = {"begin", "execute", "commit", "abort", "unscoped"};
struct PageRow {
    std::atomic<uint64_t> count{0}, total_ns{0}, local_lock_ns{0}, transfer_log_wait_ns{0};
    std::atomic<uint64_t> transfer_log_wait_count{0};
    void Add(uint64_t ns, uint64_t wait_ns, uint64_t log_wait_ns = 0) {
        count.fetch_add(1, std::memory_order_relaxed);
        total_ns.fetch_add(ns, std::memory_order_relaxed);
        local_lock_ns.fetch_add(wait_ns, std::memory_order_relaxed);
        transfer_log_wait_ns.fetch_add(log_wait_ns, std::memory_order_relaxed);
        if (log_wait_ns > 0) transfer_log_wait_count.fetch_add(1, std::memory_order_relaxed);
    }
};
inline std::array<std::array<PageRow, PagePathCount>, StageCount + 1> page_access;
inline void DumpPageAccess(std::ostream& out) {
    for (size_t phase = 0; phase < page_access.size(); ++phase)
        for (size_t path = 0; path < PagePathCount; ++path) {
            const auto& row = page_access[phase][path];
            const std::string prefix = std::string("stats_lazy_page_") + page_phases[phase] + "_" + page_paths[path] + "_";
            out << prefix << "count=" << row.count.load() << '\n'
                << prefix << "ns=" << row.total_ns.load() << '\n'
                << prefix << "local_lock_ns=" << row.local_lock_ns.load() << '\n'
                << prefix << "transfer_log_wait_ns=" << row.transfer_log_wait_ns.load() << '\n'
                << prefix << "transfer_log_wait_count=" << row.transfer_log_wait_count.load() << '\n';
        }
}

enum CommitPath { ReadOnly, SingleLocal, SingleRemote, MultiWriter, CommitPathCount };
inline constexpr const char* commit_paths[] = {"read_only", "single_local", "single_remote", "multi_writer"};
inline constexpr const char* commit_parts[] = {"prepare", "decision_log", "final_commit"};
struct CommitRow {
    uint64_t count = 0, total_ns = 0, execute_ns = 0;
    std::array<uint64_t, 3> part_ns{};
    PrepareSample prepare;
    void Merge(const CommitRow& other) {
        count += other.count; total_ns += other.total_ns; execute_ns += other.execute_ns;
        prepare.Merge(other.prepare);
        for (size_t i = 0; i < part_ns.size(); ++i) part_ns[i] += other.part_ns[i];
    }
    void Dump(std::ostream& out, const std::string& prefix) const {
        out << prefix << "count=" << count << '\n'
            << prefix << "total_ns=" << total_ns << '\n'
            << prefix << "execute_ns=" << execute_ns << '\n';
        prepare.Dump(out, prefix);
        for (size_t i = 0; i < part_ns.size(); ++i)
            out << prefix << commit_parts[i] << "_ns=" << part_ns[i] << '\n';
    }
};

// Actual synchronous wait calls, including participant RPC handlers. These
// overlap coordinator phase times and are not a transaction critical path.
enum LogWait { CommitLog, PrepareLog, DecisionLog, AbortLog, PageLog, LogWaitCount };
inline constexpr const char* log_wait_names[] = {"commit_log", "prepare_log", "decision_log", "abort_log", "page_log"};
struct LogWaitRow;
inline void ObservePhaseNamedTiming(const LogWaitRow*, uint64_t);
struct LogWaitRow {
    std::atomic<uint64_t> count{0}, total_ns{0};
    void Add(uint64_t ns) {
        count.fetch_add(1, std::memory_order_relaxed);
        total_ns.fetch_add(ns, std::memory_order_relaxed);
        ObservePhaseNamedTiming(this, ns);
    }
    void Reset() { count = 0; total_ns = 0; }
    void Dump(std::ostream& out, const char* name) const {
        out << name << "_count=" << count.load(std::memory_order_relaxed) << '\n'
            << name << "_ns=" << total_ns.load(std::memory_order_relaxed) << '\n';
    }
};

// Phase-local instrumentation used by Hybrid's three collection windows.
// The normal benchmark counters remain lifetime totals.  These counters are
// reset at a phase boundary and are returned with the final collection cursor,
// so the optimizer can compare WAL pressure with its per-phase transaction
// timings without changing the transaction protocol.
enum class PhaseTimer { None, TsoCommitRpc };
inline void ObservePhaseTimer(PhaseTimer, uint64_t);
inline void ObservePhaseCommitWalWait(uint64_t);
inline void ObservePhaseWalFlush(uint64_t batch_bytes, uint64_t batch_records,
                                 uint64_t queued_ns);
inline void ObservePhaseWalFlushResult(uint64_t batch_bytes, uint64_t batch_records,
                                       uint64_t storage_ns, uint64_t write_ns,
                                       uint64_t sync_ns);
inline void ObservePhaseWalBatch(size_t bucket, uint64_t queue_ns, uint64_t rpc_ns,
                                 uint64_t resume_ns, uint64_t storage_ns,
                                 uint64_t write_ns, uint64_t sync_ns,
                                 uint64_t before_dequeue_ns,
                                 uint64_t previous_rpc_overlap_ns,
                                 uint64_t batch_bytes, uint64_t batch_records,
                                 int log_type);

// Elapsed wall time at the caller, including blocking and scheduling.
class ScopedTimer {
public:
    explicit ScopedTimer(LogWaitRow& row, PhaseTimer phase = PhaseTimer::None)
        : row_(row), phase_(phase), start_(NowNs()) {}
    ScopedTimer(const ScopedTimer&) = delete;
    ScopedTimer& operator=(const ScopedTimer&) = delete;
    ~ScopedTimer() {
        const auto elapsed = NowNs() - start_;
        row_.Add(elapsed);
        ObservePhaseTimer(phase_, elapsed);
    }
private:
    LogWaitRow& row_;
    PhaseTimer phase_;
    uint64_t start_;
};

inline std::array<LogWaitRow, LogWaitCount> log_waits;
inline LogWaitRow commit_wal_wait;
inline LogWaitRow tso_snapshot_rpc;
inline LogWaitRow tso_commit_rpc;
inline LogWaitRow tso_commit_retry; // subset of tso_commit_rpc
inline std::atomic<uint64_t> tit_push_bypass_count{0};
inline LogWaitRow tit_local_commit;
inline LogWaitRow tit_status_rpc;
inline LogWaitRow tit_pending_wait;
// Deferred record-lock owner resolution (ResolveFinishedWriter). The reader-side pair
// above answers "may I see this version"; this pair answers "may I clear this lock".
inline LogWaitRow tit_lock_local;
inline LogWaitRow tit_lock_rpc;
inline LogWaitRow remote_release_completion;
inline LogWaitRow cornus_notify_ahead, cornus_notify_behind;
inline LogWaitRow undo_begin;
inline LogWaitRow undo_admit;
inline LogWaitRow undo_redo_enqueue;
inline LogWaitRow undo_page_apply;
inline LogWaitRow undo_history_step;
inline LogWaitRow undo_rollback_read, undo_rollback_step;

struct NamedTiming {
    const char* name;
    LogWaitRow& row;
};

inline const NamedTiming mvcc_timings[] = {
    {"commit_wal_wait", commit_wal_wait},
    {"tso_snapshot_rpc", tso_snapshot_rpc},
    {"tso_commit_rpc", tso_commit_rpc},
    {"tso_commit_retry", tso_commit_retry},
    {"tit_local_commit", tit_local_commit},
    {"tit_status_rpc", tit_status_rpc},
    {"tit_pending_wait", tit_pending_wait},
    {"tit_lock_local", tit_lock_local},
    {"tit_lock_rpc", tit_lock_rpc},
    {"remote_release_completion", remote_release_completion},
    {"cornus_notify_ahead", cornus_notify_ahead},
    {"cornus_notify_behind", cornus_notify_behind},
    {"undo_begin", undo_begin},
    {"undo_admit", undo_admit},
    {"undo_redo_enqueue", undo_redo_enqueue},
    {"undo_page_apply", undo_page_apply},
    {"undo_history_step", undo_history_step},
    {"undo_rollback_read", undo_rollback_read},
    {"undo_rollback_step", undo_rollback_step},
};

inline void DumpMvccTimings(std::ostream& out) {
    for (const auto& timing : mvcc_timings) timing.row.Dump(out, timing.name);
    out << "tit_push_bypass_count=" << tit_push_bypass_count.load(std::memory_order_relaxed) << '\n';
}

inline LogWaitRow storage_undo_redo, storage_undo_validate;

// Each synchronous transaction WAL wait is attributed to the batch carrying its target record.
// All components use the same population; a shared batch is weighted per waiter.
struct LogDetailRow {
    std::atomic<uint64_t> count{0}, queue_ns{0}, rpc_ns{0}, resume_ns{0};
    std::atomic<uint64_t> storage_ns{0}, write_ns{0}, sync_ns{0};
    void Add(uint64_t queue, uint64_t rpc, uint64_t resume,
             uint64_t storage, uint64_t write, uint64_t sync) {
        count.fetch_add(1, std::memory_order_relaxed);
        queue_ns.fetch_add(queue, std::memory_order_relaxed);
        rpc_ns.fetch_add(rpc, std::memory_order_relaxed);
        resume_ns.fetch_add(resume, std::memory_order_relaxed);
        storage_ns.fetch_add(storage, std::memory_order_relaxed);
        write_ns.fetch_add(write, std::memory_order_relaxed);
        sync_ns.fetch_add(sync, std::memory_order_relaxed);
    }
    void Reset() {
        count = 0; queue_ns = 0; rpc_ns = 0; resume_ns = 0;
        storage_ns = 0; write_ns = 0; sync_ns = 0;
    }
    void Dump(std::ostream& out, const std::string& prefix) const {
        out << prefix << "count=" << count.load() << '\n'
            << prefix << "queue_to_rpc_ns=" << queue_ns.load() << '\n'
            << prefix << "rpc_ns=" << rpc_ns.load() << '\n'
            << prefix << "resume_ns=" << resume_ns.load() << '\n'
            << prefix << "storage_ns=" << storage_ns.load() << '\n'
            << prefix << "write_ns=" << write_ns.load() << '\n'
            << prefix << "fdatasync_ns=" << sync_ns.load() << '\n';
    }
};
inline std::array<LogDetailRow, LogWaitCount> log_details;
// Weight each batch by the local single-writer commits that actually waited for it.
struct HomeCommitBatchStats {
    LogDetailRow wait;
    std::atomic<uint64_t> previous_rpc_overlap_ns{0}, before_dequeue_ns{0};
    std::atomic<uint64_t> bytes{0}, records{0};
    void Reset() {
        wait.Reset();
        previous_rpc_overlap_ns = 0; before_dequeue_ns = 0; bytes = 0; records = 0;
    }
    void Dump(std::ostream& out, const std::string& prefix) const {
        wait.Dump(out, prefix);
        out << prefix << "previous_rpc_overlap_ns=" << previous_rpc_overlap_ns.load() << '\n'
            << prefix << "before_dequeue_ns=" << before_dequeue_ns.load() << '\n'
            << prefix << "batch_bytes=" << bytes.load() << '\n'
            << prefix << "batch_records=" << records.load() << '\n';
    }
};
inline constexpr std::array<uint64_t, 5> home_wal_byte_limits{4096, 8192, 12288, 16384, 32768};
inline std::array<HomeCommitBatchStats, home_wal_byte_limits.size() + 1> home_wal_batches;
inline std::array<LogWaitRow, 2> remote_fetch; // successful reply, conflict reply

struct PhaseWalBatchStats {
    std::atomic<uint64_t> count{0}, bytes{0}, records{0};
    std::atomic<uint64_t> queue_ns{0}, rpc_ns{0}, resume_ns{0};
    std::atomic<uint64_t> storage_ns{0}, write_ns{0}, fdatasync_ns{0};
    std::atomic<uint64_t> before_dequeue_ns{0}, previous_rpc_overlap_ns{0};
    void Reset() {
        count = 0; bytes = 0; records = 0;
        queue_ns = 0; rpc_ns = 0; resume_ns = 0;
        storage_ns = 0; write_ns = 0; fdatasync_ns = 0;
        before_dequeue_ns = 0; previous_rpc_overlap_ns = 0;
    }
};

// One row per actual ComputeServer::LogFlush invocation. The existing
// PhaseWalBatchStats rows are weighted by every waiter in a batch. These
// counters describe the actual flush stream and expose batches that cross a
// phase boundary.
struct PhaseFlushStats {
    // Timing returned by the storage ACK. A stream ACK may cover several
    // producer batches, so these counters describe actual durable writes.
    static constexpr size_t TimingBucketCount = 6;
    inline static constexpr const char* timing_bucket_names[TimingBucketCount] = {
        "le10us", "le20us", "le50us", "le100us", "le200us", "gt200us"};
    std::atomic<uint64_t> count{0}, bytes{0}, records{0};
    std::atomic<uint64_t> max_bytes{0}, max_records{0};
    std::atomic<uint64_t> queue_ns{0};
    std::atomic<uint64_t> result_count{0}, result_bytes{0}, result_records{0};
    std::atomic<uint64_t> result_storage_ns{0}, result_write_ns{0}, result_sync_ns{0};
    std::atomic<uint64_t> result_max_write_ns{0}, result_max_sync_ns{0};
    std::array<std::atomic<uint64_t>, TimingBucketCount> result_write_buckets{};
    std::array<std::atomic<uint64_t>, TimingBucketCount> result_sync_buckets{};
    void Reset() {
        count = 0; bytes = 0; records = 0;
        max_bytes = 0; max_records = 0; queue_ns = 0;
        result_count = 0; result_bytes = 0; result_records = 0;
        result_storage_ns = 0; result_write_ns = 0; result_sync_ns = 0;
        result_max_write_ns = 0; result_max_sync_ns = 0;
        for (auto& bucket : result_write_buckets) bucket = 0;
        for (auto& bucket : result_sync_buckets) bucket = 0;
    }
    void Add(uint64_t batch_bytes, uint64_t batch_records, uint64_t queued_ns) {
        count.fetch_add(1, std::memory_order_relaxed);
        bytes.fetch_add(batch_bytes, std::memory_order_relaxed);
        records.fetch_add(batch_records, std::memory_order_relaxed);
        queue_ns.fetch_add(queued_ns, std::memory_order_relaxed);
        auto update_max = [](std::atomic<uint64_t>& target, uint64_t value) {
            auto previous = target.load(std::memory_order_relaxed);
            while (previous < value &&
                   !target.compare_exchange_weak(previous, value,
                                                 std::memory_order_relaxed,
                                                 std::memory_order_relaxed)) {}
        };
        update_max(max_bytes, batch_bytes);
        update_max(max_records, batch_records);
    }
    static size_t TimingBucket(uint64_t ns) {
        constexpr uint64_t us = 1000;
        if (ns <= 10 * us) return 0;
        if (ns <= 20 * us) return 1;
        if (ns <= 50 * us) return 2;
        if (ns <= 100 * us) return 3;
        if (ns <= 200 * us) return 4;
        return 5;
    }
    void AddResult(uint64_t batch_bytes, uint64_t batch_records,
                   uint64_t storage_ns, uint64_t write_ns, uint64_t sync_ns) {
        result_count.fetch_add(1, std::memory_order_relaxed);
        result_bytes.fetch_add(batch_bytes, std::memory_order_relaxed);
        result_records.fetch_add(batch_records, std::memory_order_relaxed);
        result_storage_ns.fetch_add(storage_ns, std::memory_order_relaxed);
        result_write_ns.fetch_add(write_ns, std::memory_order_relaxed);
        result_sync_ns.fetch_add(sync_ns, std::memory_order_relaxed);
        auto update_max = [](std::atomic<uint64_t>& target, uint64_t value) {
            auto previous = target.load(std::memory_order_relaxed);
            while (previous < value &&
                   !target.compare_exchange_weak(previous, value,
                                                 std::memory_order_relaxed,
                                                 std::memory_order_relaxed)) {}
        };
        update_max(result_max_write_ns, write_ns);
        update_max(result_max_sync_ns, sync_ns);
        result_write_buckets[TimingBucket(write_ns)].fetch_add(1, std::memory_order_relaxed);
        result_sync_buckets[TimingBucket(sync_ns)].fetch_add(1, std::memory_order_relaxed);
    }
};

struct PhaseDiagnostics {
    LogWaitRow commit_wal_wait;
    LogWaitRow tso_commit_rpc;
    LogWaitRow tit_local_commit, tit_status_rpc, tit_pending_wait;
    LogWaitRow tit_lock_local, tit_lock_rpc, remote_release_completion;
    LogWaitRow cornus_notify_ahead, cornus_notify_behind;
    PhaseFlushStats flushes;
    std::array<PhaseWalBatchStats, home_wal_byte_limits.size() + 1> batches;
    std::array<std::array<PhaseWalBatchStats, home_wal_byte_limits.size() + 1>, LogWaitCount> log_batches;
    void Reset() {
        commit_wal_wait.Reset(); tso_commit_rpc.Reset();
        tit_local_commit.Reset(); tit_status_rpc.Reset(); tit_pending_wait.Reset();
        tit_lock_local.Reset(); tit_lock_rpc.Reset(); remote_release_completion.Reset();
        cornus_notify_ahead.Reset(); cornus_notify_behind.Reset();
        flushes.Reset();
        for (auto& batch : batches) batch.Reset();
        for (auto& log : log_batches)
            for (auto& batch : log) batch.Reset();
    }
};

inline constexpr const char* phase_diagnostic_names[] = {"baseline", "calibration", "optimized", "feedback"};
inline std::array<PhaseDiagnostics, std::size(phase_diagnostic_names)> phase_diagnostics;
inline std::atomic<int> active_phase_diagnostics{-1};

inline void ObservePhaseNamedTiming(const LogWaitRow* row, uint64_t elapsed_ns) {
    const int index = active_phase_diagnostics.load(std::memory_order_acquire);
    if (index < 0) return;
    auto add = [elapsed_ns](LogWaitRow& target) {
        target.count.fetch_add(1, std::memory_order_relaxed);
        target.total_ns.fetch_add(elapsed_ns, std::memory_order_relaxed);
    };
    // commit_wal_wait and tso_commit_rpc have dedicated phase timers below.
    // Avoid adding them here a second time.
    if (row == &tit_local_commit) add(phase_diagnostics[index].tit_local_commit);
    else if (row == &tit_status_rpc) add(phase_diagnostics[index].tit_status_rpc);
    else if (row == &tit_pending_wait) add(phase_diagnostics[index].tit_pending_wait);
    else if (row == &tit_lock_local) add(phase_diagnostics[index].tit_lock_local);
    else if (row == &tit_lock_rpc) add(phase_diagnostics[index].tit_lock_rpc);
    else if (row == &remote_release_completion) add(phase_diagnostics[index].remote_release_completion);
    else if (row == &cornus_notify_ahead) add(phase_diagnostics[index].cornus_notify_ahead);
    else if (row == &cornus_notify_behind) add(phase_diagnostics[index].cornus_notify_behind);
}

inline int PhaseDiagnosticIndex(const std::string& phase) {
    for (size_t i = 0; i < std::size(phase_diagnostic_names); ++i)
        if (phase == phase_diagnostic_names[i]) return static_cast<int>(i);
    return -1;
}

inline bool BeginPhaseDiagnostics(const std::string& phase) {
    const int index = PhaseDiagnosticIndex(phase);
    if (index < 0) return false;
    phase_diagnostics[index].Reset();
    active_phase_diagnostics.store(index, std::memory_order_release);
    return true;
}

inline std::string TakePhaseDiagnostics() {
    const int index = active_phase_diagnostics.exchange(-1, std::memory_order_acq_rel);
    if (index < 0) return {};
    const auto& phase = phase_diagnostics[index];
    auto load = [](const std::atomic<uint64_t>& value) {
        return value.load(std::memory_order_relaxed);
    };
    uint64_t batch_count = 0, batch_bytes = 0, batch_records = 0;
    uint64_t queue_ns = 0, rpc_ns = 0, resume_ns = 0, storage_ns = 0;
    uint64_t write_ns = 0, fdatasync_ns = 0, before_dequeue_ns = 0, overlap_ns = 0;
    std::ostringstream out;
    out << "phase=" << phase_diagnostic_names[index] << '\n'
        << "commit_wal_wait_count=" << load(phase.commit_wal_wait.count) << '\n'
        << "commit_wal_wait_ns=" << load(phase.commit_wal_wait.total_ns) << '\n'
        << "tso_commit_rpc_count=" << load(phase.tso_commit_rpc.count) << '\n'
        << "tso_commit_rpc_ns=" << load(phase.tso_commit_rpc.total_ns) << '\n';
    out << "phase_flush_count=" << load(phase.flushes.count) << '\n'
        << "phase_flush_bytes=" << load(phase.flushes.bytes) << '\n'
        << "phase_flush_records=" << load(phase.flushes.records) << '\n'
        << "phase_flush_max_bytes=" << load(phase.flushes.max_bytes) << '\n'
        << "phase_flush_max_records=" << load(phase.flushes.max_records) << '\n'
        << "phase_flush_queue_ns=" << load(phase.flushes.queue_ns) << '\n'
        << "phase_flush_result_count=" << load(phase.flushes.result_count) << '\n'
        << "phase_flush_result_bytes=" << load(phase.flushes.result_bytes) << '\n'
        << "phase_flush_result_records=" << load(phase.flushes.result_records) << '\n'
        << "phase_flush_result_storage_ns=" << load(phase.flushes.result_storage_ns) << '\n'
        << "phase_flush_result_write_ns=" << load(phase.flushes.result_write_ns) << '\n'
        << "phase_flush_result_sync_ns=" << load(phase.flushes.result_sync_ns) << '\n'
        << "phase_flush_result_max_write_ns=" << load(phase.flushes.result_max_write_ns) << '\n'
        << "phase_flush_result_max_sync_ns=" << load(phase.flushes.result_max_sync_ns) << '\n';
    for (size_t i = 0; i < PhaseFlushStats::TimingBucketCount; ++i) {
        out << "phase_flush_result_write_" << PhaseFlushStats::timing_bucket_names[i]
            << "=" << load(phase.flushes.result_write_buckets[i]) << '\n'
            << "phase_flush_result_sync_" << PhaseFlushStats::timing_bucket_names[i]
            << "=" << load(phase.flushes.result_sync_buckets[i]) << '\n';
    }
    auto dump_named = [&out, &load](const char* name, const LogWaitRow& row) {
        out << name << "_count=" << load(row.count) << '\n'
            << name << "_ns=" << load(row.total_ns) << '\n';
    };
    dump_named("tit_local_commit", phase.tit_local_commit);
    dump_named("tit_status_rpc", phase.tit_status_rpc);
    dump_named("tit_pending_wait", phase.tit_pending_wait);
    dump_named("tit_lock_local", phase.tit_lock_local);
    dump_named("tit_lock_rpc", phase.tit_lock_rpc);
    dump_named("remote_release_completion", phase.remote_release_completion);
    dump_named("cornus_notify_ahead", phase.cornus_notify_ahead);
    dump_named("cornus_notify_behind", phase.cornus_notify_behind);
    for (size_t i = 0; i < phase.batches.size(); ++i) {
        const auto& batch = phase.batches[i];
        const auto bucket = i < home_wal_byte_limits.size()
            ? "le" + std::to_string(home_wal_byte_limits[i]) : "larger";
        out << "wal_batch_" << bucket << "_count=" << load(batch.count) << '\n'
            << "wal_batch_" << bucket << "_bytes=" << load(batch.bytes) << '\n'
            << "wal_batch_" << bucket << "_records=" << load(batch.records) << '\n'
            << "wal_batch_" << bucket << "_fdatasync_ns=" << load(batch.fdatasync_ns) << '\n';
        batch_count += load(batch.count); batch_bytes += load(batch.bytes);
        batch_records += load(batch.records); queue_ns += load(batch.queue_ns);
        rpc_ns += load(batch.rpc_ns); resume_ns += load(batch.resume_ns);
        storage_ns += load(batch.storage_ns); write_ns += load(batch.write_ns);
        fdatasync_ns += load(batch.fdatasync_ns);
        before_dequeue_ns += load(batch.before_dequeue_ns);
        overlap_ns += load(batch.previous_rpc_overlap_ns);
    }
    out << "wal_batch_count=" << batch_count << '\n'
        << "wal_batch_bytes=" << batch_bytes << '\n'
        << "wal_batch_records=" << batch_records << '\n'
        << "wal_batch_queue_ns=" << queue_ns << '\n'
        << "wal_batch_rpc_ns=" << rpc_ns << '\n'
        << "wal_batch_resume_ns=" << resume_ns << '\n'
        << "wal_batch_storage_ns=" << storage_ns << '\n'
        << "wal_batch_write_ns=" << write_ns << '\n'
        << "wal_batch_fdatasync_ns=" << fdatasync_ns << '\n'
        << "wal_batch_before_dequeue_ns=" << before_dequeue_ns << '\n'
        << "wal_batch_previous_rpc_overlap_ns=" << overlap_ns << '\n';
    for (size_t log = 0; log < phase.log_batches.size(); ++log) {
        uint64_t log_count = 0, log_bytes = 0, log_records = 0;
        uint64_t log_queue = 0, log_rpc = 0, log_resume = 0;
        uint64_t log_storage = 0, log_write = 0, log_sync = 0;
        for (const auto& batch : phase.log_batches[log]) {
            log_count += load(batch.count); log_bytes += load(batch.bytes);
            log_records += load(batch.records); log_queue += load(batch.queue_ns);
            log_rpc += load(batch.rpc_ns); log_resume += load(batch.resume_ns);
            log_storage += load(batch.storage_ns); log_write += load(batch.write_ns);
            log_sync += load(batch.fdatasync_ns);
        }
        const std::string prefix = std::string("wal_log_") + log_wait_names[log] + "_";
        out << prefix << "batch_count=" << log_count << '\n'
            << prefix << "batch_bytes=" << log_bytes << '\n'
            << prefix << "batch_records=" << log_records << '\n'
            << prefix << "queue_ns=" << log_queue << '\n'
            << prefix << "rpc_ns=" << log_rpc << '\n'
            << prefix << "resume_ns=" << log_resume << '\n'
            << prefix << "storage_ns=" << log_storage << '\n'
            << prefix << "write_ns=" << log_write << '\n'
            << prefix << "fdatasync_ns=" << log_sync << '\n';
    }
    return out.str();
}

inline void ObservePhaseTimer(PhaseTimer timer, uint64_t elapsed_ns) {
    if (timer != PhaseTimer::TsoCommitRpc) return;
    const int index = active_phase_diagnostics.load(std::memory_order_acquire);
    if (index >= 0) phase_diagnostics[index].tso_commit_rpc.Add(elapsed_ns);
}

inline void ObservePhaseCommitWalWait(uint64_t elapsed_ns) {
    const int index = active_phase_diagnostics.load(std::memory_order_acquire);
    if (index >= 0) phase_diagnostics[index].commit_wal_wait.Add(elapsed_ns);
}

inline void ObservePhaseWalFlush(uint64_t batch_bytes, uint64_t batch_records,
                                 uint64_t queued_ns) {
    const int index = active_phase_diagnostics.load(std::memory_order_acquire);
    if (index >= 0)
        phase_diagnostics[index].flushes.Add(batch_bytes, batch_records, queued_ns);
}

inline void ObservePhaseWalFlushResult(uint64_t batch_bytes, uint64_t batch_records,
                                       uint64_t storage_ns, uint64_t write_ns,
                                       uint64_t sync_ns) {
    const int index = active_phase_diagnostics.load(std::memory_order_acquire);
    if (index >= 0)
        phase_diagnostics[index].flushes.AddResult(batch_bytes, batch_records,
                                                   storage_ns, write_ns, sync_ns);
}

inline void ObservePhaseWalBatch(size_t bucket, uint64_t queue_ns, uint64_t rpc_ns,
                                 uint64_t resume_ns, uint64_t storage_ns,
                                 uint64_t write_ns, uint64_t sync_ns,
                                 uint64_t before_dequeue_ns,
                                 uint64_t previous_rpc_overlap_ns,
                                 uint64_t batch_bytes, uint64_t batch_records,
                                 int log_type) {
    const int index = active_phase_diagnostics.load(std::memory_order_acquire);
    if (index < 0 || bucket >= phase_diagnostics[index].batches.size()) return;
    auto add = [&](PhaseWalBatchStats& stats) {
        stats.count.fetch_add(1, std::memory_order_relaxed);
        stats.bytes.fetch_add(batch_bytes, std::memory_order_relaxed);
        stats.records.fetch_add(batch_records, std::memory_order_relaxed);
        stats.queue_ns.fetch_add(queue_ns, std::memory_order_relaxed);
        stats.rpc_ns.fetch_add(rpc_ns, std::memory_order_relaxed);
        stats.resume_ns.fetch_add(resume_ns, std::memory_order_relaxed);
        stats.storage_ns.fetch_add(storage_ns, std::memory_order_relaxed);
        stats.write_ns.fetch_add(write_ns, std::memory_order_relaxed);
        stats.fdatasync_ns.fetch_add(sync_ns, std::memory_order_relaxed);
        stats.before_dequeue_ns.fetch_add(before_dequeue_ns, std::memory_order_relaxed);
        stats.previous_rpc_overlap_ns.fetch_add(previous_rpc_overlap_ns, std::memory_order_relaxed);
    };
    add(phase_diagnostics[index].batches[bucket]);
    if (log_type >= 0 && log_type < LogWaitCount)
        add(phase_diagnostics[index].log_batches[log_type][bucket]);
}

// No active transactions or statistics-producing RPCs at this boundary.
// Worker readiness/configuration are synchronization state, not measurements.
inline void ResetBenchmarkStats() {
    runtime.start_ns = 0; runtime.last_finish_ns = 0; runtime.end_ns = 0;
    runtime.attempts = 0; runtime.commits = 0; runtime.aborts = 0;
    runtime.window_attempts = 0; runtime.window_commits = 0; runtime.window_aborts = 0;
    runtime.admissions_paused = false; runtime.active_attempts = 0;
    for (auto& phase : page_access)
        for (auto& row : phase) {
            row.count = 0; row.total_ns = 0; row.local_lock_ns = 0;
            row.transfer_log_wait_ns = 0; row.transfer_log_wait_count = 0;
        }
    for (const auto& timing : mvcc_timings) timing.row.Reset();
    tit_push_bypass_count = 0;
    for (auto& row : log_waits) row.Reset();
    for (auto& row : remote_fetch) row.Reset();
    for (auto& row : log_details) row.Reset();
    for (auto& row : home_wal_batches) row.Reset();
    active_phase_diagnostics.store(-1, std::memory_order_release);
    for (auto& phase : phase_diagnostics) phase.Reset();
}
inline void DumpRemoteFetch(std::ostream& out) {
    for (size_t i = 0; i < remote_fetch.size(); ++i) {
        const std::string prefix = i ? "stats_remote_fetch_conflict_" : "stats_remote_fetch_success_";
        out << prefix << "count=" << remote_fetch[i].count.load() << '\n'
            << prefix << "ns=" << remote_fetch[i].total_ns.load() << '\n';
    }
}

inline void DumpLogWaits(std::ostream& out) {
    for (size_t i = 0; i < home_wal_batches.size(); ++i) {
        const auto bucket = i < home_wal_byte_limits.size() ? "le" + std::to_string(home_wal_byte_limits[i]) : "larger";
        home_wal_batches[i].Dump(out, "stats_home_commit_wal_" + bucket + "_");
    }
    for (size_t i = 0; i < log_waits.size(); ++i) {
        out << "stats_log_wait_" << log_wait_names[i] << "_count=" << log_waits[i].count.load() << '\n'
            << "stats_log_wait_" << log_wait_names[i] << "_ns=" << log_waits[i].total_ns.load() << '\n';
        if (i != PageLog)
            log_details[i].Dump(out, std::string("stats_log_detail_") + log_wait_names[i] + "_");
    }
}

// Subtotals of the calling DTX's local page fetches. Permission stages are
// disjoint except log_wait, which is reported by the push path itself.
struct FetchBreakdown {
    enum Item { ReadyCount, ReadyNs, PermissionCount, PermissionNs, LockNs,
                ManagerCount, ManagerNs, RpcCount, RpcNs, PushCount, PushNs,
                PendingCount, PendingNs, LogWaitNs, Count };
    static constexpr std::array<const char*, Count> names{
        "ready_count", "ready_ns", "permission_count", "permission_ns", "local_lock_ns",
        "manager_local_count", "manager_local_ns", "rpc_count", "rpc_ns", "push_count",
        "push_ns", "pending_count", "pending_ns", "log_wait_ns"};
    std::array<uint64_t, Count> values{};
    // These counters stay on the compute node. Only 'values' is serialized
    // to execution_parts.tsv. An Await can find the event already signalled.
    enum Event { Grant, Data, PushData, EventCount };
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    struct EventStats { uint64_t count = 0, blocked = 0, ns = 0; };
    std::array<EventStats, EventCount> events{};
    uint64_t ready_lock_ns = 0, handler_count = 0, handler_ns = 0;
    uint64_t rpc_pending_count = 0, rpc_pending_ns = 0, handler_pending_ns = 0;
    void Reply(uint64_t previous_rpc_ns, uint64_t service_ns, bool pending) {
        if (service_ns) ++handler_count;
        handler_ns += service_ns;
        if (pending) {
            ++rpc_pending_count;
            rpc_pending_ns += values[RpcNs] - previous_rpc_ns;
            handler_pending_ns += service_ns;
        }
    }
    void Merge(const FetchBreakdown& src) {
        for (size_t i = 0; i < Count; ++i) values[i] += src.values[i];
        for (size_t i = 0; i < EventCount; ++i) {
            events[i].count += src.events[i].count;
            events[i].blocked += src.events[i].blocked;
            events[i].ns += src.events[i].ns;
        }
        ready_lock_ns += src.ready_lock_ns;
        handler_count += src.handler_count;
        handler_ns += src.handler_ns;
        rpc_pending_count += src.rpc_pending_count;
        rpc_pending_ns += src.rpc_pending_ns;
        handler_pending_ns += src.handler_pending_ns;
    }
    void DumpPermissions(std::ostream& out, const char* side) const {
        for (size_t i = 0; i < Count; ++i) out << ' ' << side << names[i] << '=' << values[i];
        out << ' ' << side << "local_lock_count=" << values[PermissionCount]
            << ' ' << side << "ready_lock_ns=" << ready_lock_ns
            << ' ' << side << "handler_count=" << handler_count
            << ' ' << side << "handler_ns=" << handler_ns
            << ' ' << side << "rpc_pending_count=" << rpc_pending_count
            << ' ' << side << "rpc_pending_ns=" << rpc_pending_ns
            << ' ' << side << "handler_pending_ns=" << handler_pending_ns;
        const char* events_names[] = {"grant", "data", "push_data"};
        for (size_t i = 0; i < EventCount; ++i) {
            out << ' ' << side << events_names[i] << "_count=" << events[i].count
                << ' ' << side << events_names[i] << "_blocked_count=" << events[i].blocked
                << ' ' << side << events_names[i] << "_ns=" << events[i].ns;
        }
    }
#endif
    template<class F> static void AwaitEvent(FetchBreakdown* stats, Event which, bool ready, F&& run) {
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
        if (stats) {
            auto& event = stats->events[which];
            ++event.count;
            if (ready) return run();
            ++event.blocked;
            const auto start = NowNs();
            run();
            event.ns += NowNs() - start;
            return;
        }
#endif
        run();
    }
    void Record(bool permission, uint64_t elapsed, uint64_t lock_ns, uint64_t log_ns) {
        if (!permission) {
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
            ready_lock_ns += lock_ns;
#endif
            ++values[ReadyCount];
            values[ReadyNs] += elapsed;
            return;
        }
        ++values[PermissionCount];
        values[PermissionNs] += elapsed;
        values[LockNs] += lock_ns;
        values[LogWaitNs] += log_ns;
    }
    // Each count is followed by its elapsed time in this diagnostic schema.
    template<class F> static decltype(auto) Measure(FetchBreakdown* stats, Item item, F&& run) {
        if (!stats) return run();
        ++stats->values[item];
        struct Elapsed {
            uint64_t& value;
            uint64_t start;
            ~Elapsed() { value += NowNs() - start; }
        } timer{stats->values[item + 1], NowNs()};
        return run();
    }
};

// Home-thread elapsed time, partitioned by the innermost operation. No TLS:
// a coroutine may yield, and participant/parallel worker time must not be added.
struct ExecutionTiming {
    enum Part { Locate, Acquire, Check, Update, Undo, Release, Remote,
                LocalRecord, ParallelWait, Other,
                RowCopy, ReadVisibility, OldWriter, WriteLock, WriteConflictCheck, Count };
    static constexpr std::array<const char*, Count> names{
        "locate_record", "acquire_page", "check_record", "update_record", "undo",
        "release_page", "remote_access", "local_record_access", "parallel_fetch_wait", "other",
        "row_copy", "read_visibility", "old_writer", "write_lock", "write_conflict_check"};
    std::array<uint64_t, Count> ns{};
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    bool diagnose = false;
#else
    static constexpr bool diagnose = false;
#endif
    uint64_t rule_lookup_ns = 0;
    FetchBreakdown read, write;
    // Keep the original whole-run counters intact. Rule lookup is a subset
    // of Other. Fetch subtotals are nested in Acquire and LocalRecord.
    static constexpr int diagnostic_count = Count + 1 + 2 * FetchBreakdown::Count;
    template<class F> void ForEachDiagnostic(F emit) const {
        for (size_t i = 0; i < Count; ++i)
            emit(i == Other ? ns[i] - rule_lookup_ns : ns[i]);
        emit(rule_lookup_ns);
        for (auto v : read.values) emit(v);
        for (auto v : write.values) emit(v);
    }
    bool active = false;
    Part current = Other;
    uint64_t last = 0;
    void Start(uint64_t now) { active = true; current = Other; last = now; }
    void Switch(Part next, uint64_t now) {
        ns[current] += now - last; last = now; current = next;
    }
    void Stop(uint64_t now) { Switch(Other, now); active = false; }
    struct Scope {
        ExecutionTiming* timing;
        Part previous = Other;
        Scope(ExecutionTiming* value, Part part) : timing(value && value->active ? value : nullptr) {
            if (timing) { previous = timing->current; timing->Switch(part, NowNs()); }
        }
        ~Scope() { if (timing) timing->Switch(previous, NowNs()); }
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;
    };
    template<class F> decltype(auto) Measure(Part part, F&& call) {
        Scope scope(this, part);
        return call();
    }
};

// The last third of a timed benchmark is independent of Hybrid's collector.
// Classify by start time so long operations crossing the deadline still count.
struct TailStats {
    uint64_t success = 0, failed = 0, total_ns = 0, failed_ns = 0;
    uint64_t begin_ns = 0, execute_ns = 0, commit_ns = 0;
    void Merge(const TailStats& other) {
        success += other.success; failed += other.failed;
        total_ns += other.total_ns; failed_ns += other.failed_ns;
        begin_ns += other.begin_ns; execute_ns += other.execute_ns; commit_ns += other.commit_ns;
    }
    void Dump(std::ostream& out) const {
        out << "stats_tail_success=" << success << '\n'
            << "stats_tail_failed=" << failed << '\n'
            << "stats_tail_success_ns=" << total_ns << '\n'
            << "stats_tail_failed_ns=" << failed_ns << '\n'
            << "stats_tail_success_begin_ns=" << begin_ns << '\n'
            << "stats_tail_success_execute_ns=" << execute_ns << '\n'
            << "stats_tail_success_commit_ns=" << commit_ns << '\n';
    }
};
struct Totals {
    TailStats tail;
    std::array<uint64_t, ExecutionTiming::Count> execution_ns{};
    uint64_t mix_lazy_keys = 0, mix_remote_keys = 0;
    std::array<Row, 6> rows{};
    std::array<CommitRow, CommitPathCount> commits{};
    std::map<unsigned, CommitRow> writers;
    void Merge(const Totals& other) {
        tail.Merge(other.tail);
        for (size_t i = 0; i < execution_ns.size(); ++i) execution_ns[i] += other.execution_ns[i];
        mix_lazy_keys += other.mix_lazy_keys;
        mix_remote_keys += other.mix_remote_keys;
        for (size_t i = 0; i < rows.size(); ++i) rows[i].Merge(other.rows[i]);
        for (size_t i = 0; i < commits.size(); ++i) commits[i].Merge(other.commits[i]);
        for (const auto& entry : other.writers) writers[entry.first].Merge(entry.second);
    }
    void Dump(std::ostream& out) const {
        // Each interval belongs to the innermost scope. Preserve the inclusive
        // check_record counter for existing consumers; Check itself holds the remainder.
        uint64_t check_total = execution_ns[ExecutionTiming::Check];
        for (size_t i = ExecutionTiming::RowCopy; i < execution_ns.size(); ++i) {
            check_total += execution_ns[i];
            out << "stats_check_" << ExecutionTiming::names[i] << "_ns=" << execution_ns[i] << '\n';
        }
        out << "stats_check_other_ns=" << execution_ns[ExecutionTiming::Check] << '\n';
        for (size_t i = 0; i <= ExecutionTiming::Other; ++i) {
            const auto ns = i == ExecutionTiming::Check ? check_total : execution_ns[i];
            out << "stats_execute_" << ExecutionTiming::names[i] << "_ns=" << ns << '\n';
        }
        out << "stats_schema_version=1\n"
            << "stats_mix_lazy_keys=" << mix_lazy_keys << '\n'
            << "stats_mix_remote_keys=" << mix_remote_keys << '\n';
        Row all;
        for (size_t i = 0; i < rows.size(); ++i) {
            all.Merge(rows[i]);
            rows[i].Dump(out, std::string("stats_path_") + paths[i] + "_");
        }
        all.Dump(out, "stats_txn_");
        tail.Dump(out);
        for (size_t i = 0; i < commits.size(); ++i)
            commits[i].Dump(out, std::string("stats_commit_") + commit_paths[i] + "_");
        for (const auto& entry : writers) entry.second.Dump(out, "stats_writer_" + std::to_string(entry.first) + "_");
    }
};
struct Attempt {
    ExecutionTiming execution;
    bool remote_row_fetch = false;
    bool active = false;
    uint64_t start_ns = 0, elapsed_ns = 0;
    std::array<uint64_t, StageCount> stage_ns{};
    std::array<uint64_t, 3> commit_part_ns{};
    PrepareSample prepare;
    void Start() { execution = {}; remote_row_fetch = false; active = true; start_ns = NowNs(); elapsed_ns = 0; stage_ns.fill(0); commit_part_ns.fill(0); prepare = {}; }
    void ExecuteFinished(uint64_t start) {
        const auto now = NowNs();
        execution.Stop(now);
        if (active) stage_ns[Execute] += now - start;
    }
    void CommitFinished(Totals& totals, CommitPath path, uint64_t start, unsigned writers) {
        if (!active) return;
        const auto elapsed = NowNs() - start;
        stage_ns[Commit] += elapsed;
        CommitRow sample;
        sample.count = 1; sample.total_ns = elapsed; sample.execute_ns = stage_ns[Execute];
        sample.part_ns = commit_part_ns; sample.prepare = prepare;
        totals.commits[path].Merge(sample);
        totals.writers[writers].Merge(sample);
    }
    void Add(Stage stage, uint64_t start) {
        if (active) stage_ns[stage] += NowNs() - start;
    }
    void Finish(Totals& totals, int mode, bool distributed, bool success) {
        if (!active) return;
        const int path = mode == 4 ? (distributed ? 5 : 4) : mode;
        if (path < 0 || path >= 6) return;
        auto& row = totals.rows[path];
        const auto elapsed = NowNs() - start_ns;
        elapsed_ns = elapsed;
        if (runtime.timed && runtime.phase.load(std::memory_order_relaxed) == Runtime::Measure) {
            const auto origin = runtime.start_ns.load(std::memory_order_relaxed);
            const auto length = static_cast<uint64_t>(runtime.run_seconds * 1e9);
            if (origin && start_ns >= origin + length * 2 / 3 && start_ns < origin + length) {
                auto& tail = totals.tail;
                if (success) {
                    ++tail.success; tail.total_ns += elapsed;
                    tail.begin_ns += stage_ns[Begin]; tail.execute_ns += stage_ns[Execute];
                    tail.commit_ns += stage_ns[Commit];
                } else {
                    ++tail.failed; tail.failed_ns += elapsed;
                }
            }
        }
        ++row.completed; row.total_ns += elapsed;
        if (success) { ++row.committed; row.committed_ns += elapsed; }
        else { ++row.aborted; row.aborted_ns += elapsed; }
        for (int i = 0; i < StageCount; ++i) row.stage_ns[i] += stage_ns[i];
        for (size_t i = 0; i < execution.ns.size(); ++i) totals.execution_ns[i] += execution.ns[i];
        active = false;
    }
};
}  // namespace benchmark_stats
