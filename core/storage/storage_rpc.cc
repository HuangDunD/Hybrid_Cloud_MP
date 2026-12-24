#include "storage_rpc.h"
#include "storage/wal_stream.h"
#include "dtx/benchmark_stats.h"
#include "config.h"
#include "fsm_tree/s_fsm_tree.h"
#include "record/record.h"
#include "common.h"
#include "base/data_item.h"
#include "storage/blink_tree/blink_tree.h"
#include <cstdlib>
#include <fstream>
#include <unistd.h>

#include "core/index/bp_tree/bp_tree_defs.h"

namespace storage_service{

    StoragePoolImpl::StoragePoolImpl(LogManager* log_manager, DiskManager* disk_manager, RmManager* rm_manager, brpc::Channel* raft_channels, int raft_num , SmManager *sm_manager_, int sql_writer_count)
        :log_manager_(log_manager), disk_manager_(disk_manager), rm_manager_(rm_manager), raft_channels_(raft_channels), raft_num_(raft_num) , sm_manager(sm_manager_), sql_writer_count_(sql_writer_count), database_ready_(sql_writer_count == 0){

        };

    StoragePoolImpl::~StoragePoolImpl(){
        replay_stop_cancel_.store(true, std::memory_order_release);
        if (replay_stop_thread_.joinable()) replay_stop_thread_.join();
        std::call_once(shutdown_stats_, [this] {
            prepare_notifier_.Drain();
            DumpStorageStatsToFile();
        });
    };

    bool StoragePoolImpl::DatabaseReady(google::protobuf::RpcController* controller) const {
        if (database_ready_.load(std::memory_order_acquire)) return true;
        controller->SetFailed("SQL storage requires OpenDb before data or WAL access");
        return false;
    }

    // Durable positions include frame headers but exclude preallocated space.
    // DurableOffsets omits idle streams, including a fully read-only prewarm.
    static std::vector<uint64_t> BenchmarkWalOffsets(const LogReplay& replay, unsigned members) {
        const auto offsets = replay.DurableOffsets();
        std::vector<uint64_t> positions(members, 0);
        for (unsigned node = 0; node < members; ++node) {
            const auto it = offsets.find(static_cast<int>(node));
            if (it != offsets.end()) positions[node] = it->second;
        }
        return positions;
    }

    void StoragePoolImpl::ResetBenchmarkStats(::google::protobuf::RpcController*,
            const ResetBenchmarkStatsRequest*, ResetBenchmarkStatsResponse*,
            ::google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        prepare_notifier_.Drain();
        // Workers are paused, WAL flushed and votes drained. Disposable
        // benchmarks can keep replay running across the statistics boundary.
        // Never change replay offsets, pending predecessors or per-page fences.
        const char* setting = std::getenv("HYBRID_BENCHMARK_OVERLAP_REPLAY");
        overlap_replay_ = sql_writer_count_ == 0 && setting && std::string(setting) == "1";
        std::vector<uint64_t> wal_offsets;
        if (auto* replay = log_manager_->log_replay_) {
            if (sql_writer_count_ == 0) wal_offsets = BenchmarkWalOffsets(*replay, benchmark_members_);
            if (!overlap_replay_) {
                const auto start = std::chrono::steady_clock::now();
                replay->Drain();
                reset_replay_wait_ns_ = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - start).count();
            }
            const auto read = replay->ReadBytes();
            reset_unread_bytes_ = replay->DurableBytes() - read;
            reset_pending_records_ = replay->PendingRecords();
        }
        benchmark_stats::storage_undo_redo.Reset();
        benchmark_stats::storage_undo_validate.Reset();
        coalesced_wal_messages_.store(0);
        disk_manager_->ResetBenchmarkStats();
        log_manager_->ResetBenchmarkStats();
        if (log_manager_->log_replay_) log_manager_->log_replay_->ResetBenchmarkStats();
        prepare_notifier_.ResetBenchmarkStats();
        logwrite_rpc_total_time_ns_ = 0;
        log_pageid_update_total_time_ns_ = 0;
        std::lock_guard<std::mutex> guard(stat_mtx_);
        reset_wal_offsets_.swap(wal_offsets);
        fetch_start_tp_ = std::chrono::steady_clock::now();
        fetch_start_inited_ = true;
        ScheduleReplayStopFromBenchmarkReset();
    }

    void StoragePoolImpl::IsolateBenchmarkPhase(::google::protobuf::RpcController* controller,
            const IsolateBenchmarkPhaseRequest*, IsolateBenchmarkPhaseResponse* response,
            ::google::protobuf::Closure* done) {
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        StopReplayForBenchmark();
        if (log_manager_->log_replay_) log_manager_->log_replay_->SyncBackgroundPages();
        log_manager_->IsolateBenchmarkPhase();
        response->set_ok(true);
    }

    void StoragePoolImpl::StopReplayForBenchmark() {
        std::lock_guard<std::mutex> guard(replay_control_mutex_);
        if (log_manager_->log_replay_) log_manager_->log_replay_->StopReplayWorker();
    }

    void StoragePoolImpl::ScheduleReplayStopFromBenchmarkReset() {
        const char* setting = std::getenv("HYBRID_BENCHMARK_STOP_REPLAY_AFTER_MS");
        if (!setting || !*setting) return;
        char* end = nullptr;
        const auto delay_ms = std::strtoull(setting, &end, 10);
        if (!end || *end || delay_ms == 0 || delay_ms > 3600000) {
            LOG(WARNING) << "Ignoring invalid HYBRID_BENCHMARK_STOP_REPLAY_AFTER_MS=" << setting;
            return;
        }
        replay_stop_cancel_.store(true, std::memory_order_release);
        replay_stop_cv_.notify_all();
        if (replay_stop_thread_.joinable()) replay_stop_thread_.join();
        replay_stop_cancel_.store(false, std::memory_order_release);
        replay_stop_thread_ = std::thread([this, delay_ms] {
            std::unique_lock<std::mutex> wait_lock(replay_stop_wait_mutex_);
            const bool cancelled = replay_stop_cv_.wait_for(
                wait_lock, std::chrono::milliseconds(delay_ms), [this] {
                    return replay_stop_cancel_.load(std::memory_order_acquire);
                });
            wait_lock.unlock();
            if (cancelled) return;
            StopReplayForBenchmark();
            LOG(INFO) << "Benchmark WAL replay stopped after " << delay_ms << " ms";
        });
    }

    void StoragePoolImpl::MarkFetchStartIfNeeded() {
        bool expected = false;
        if (fetch_start_inited_.compare_exchange_strong(expected, true)) {
            std::lock_guard<std::mutex> lk(stat_mtx_);
            fetch_start_tp_ = std::chrono::steady_clock::now();
        }
    }

    double StoragePoolImpl::GetStorageRunTimeSec() const {
        if (!fetch_start_inited_.load()) {
            return 0.0;
        }
        std::lock_guard<std::mutex> lk(stat_mtx_);
        auto now = std::chrono::steady_clock::now();
        return std::chrono::duration_cast<std::chrono::duration<double>>(now - fetch_start_tp_).count();
    }

    std::string StoragePoolImpl::GetStatsOutputPath() const {
        char exe_path[4096];
        ssize_t len = readlink("/proc/self/exe", exe_path, sizeof(exe_path) - 1);
        if (len > 0) {
            exe_path[len] = '\0';
            std::string full_path(exe_path);
            size_t pos = full_path.find_last_of('/');
            if (pos != std::string::npos) {
                return full_path.substr(0, pos) + "/storage_timing_stats.txt";
            }
        }
        return "storage_timing_stats.txt";
    }

    void StoragePoolImpl::DumpStorageStatsToFile(const char* final_replay, uint64_t final_replay_ns) const {
        const double storage_runtime_sec = GetStorageRunTimeSec();
        const double lseek_time_sec = static_cast<double>(log_manager_->get_lseek_time_ns()) / 1000000000.0;
        const double write_time_sec = static_cast<double>(log_manager_->get_write_time_ns()) / 1000000000.0;
        const double fdatasync_time_sec = static_cast<double>(log_manager_->get_fdatasync_time_ns()) / 1000000000.0;
        const int64_t logwrite_count = log_manager_->get_logwrite_count();
        const double logwrite_rpc_total_sec = static_cast<double>(logwrite_rpc_total_time_ns_.load()) / 1000000000.0;
        const int64_t fdatasync_count = log_manager_->get_fdatasync_count();
        const int64_t group_commit_logwrite_sum = log_manager_->get_group_commit_logwrite_sum() + coalesced_wal_messages_.load();
        const double log_write_total_sec = lseek_time_sec + write_time_sec + fdatasync_time_sec;
        const double log_pageid_update_total_sec = static_cast<double>(log_pageid_update_total_time_ns_.load()) / 1000000000.0;
        const double avg_fdatasync_time_ms = fdatasync_count > 0 ? (fdatasync_time_sec * 1000.0) / static_cast<double>(fdatasync_count) : 0.0;
        const double avg_logwrite_per_fdatasync = fdatasync_count > 0 ? static_cast<double>(group_commit_logwrite_sum) / static_cast<double>(fdatasync_count) : 0.0;
        std::ofstream out(GetStatsOutputPath(), std::ios::out | std::ios::trunc);
        if (!out.is_open()) {
            return;
        }
        out << "storage_prewarm_replay_policy=" << (overlap_replay_ ? "overlap" : "drain") << '\n'
            << "storage_prewarm_replay_wait_ns=" << reset_replay_wait_ns_.load() << '\n'
            << "storage_prewarm_unread_bytes=" << reset_unread_bytes_.load() << '\n'
            << "storage_prewarm_pending_records=" << reset_pending_records_.load() << '\n';
        if (final_replay) {
            out << "storage_final_replay_policy=" << final_replay << '\n'
                << "storage_final_replay_wait_ns=" << final_replay_ns << '\n';
        }
        prepare_notifier_.DumpTiming(out);
        out << "storage_runtime_sec=" << storage_runtime_sec << std::endl;
        out << "storage_page_read_io=" << (disk_manager_->direct_page_reads() ? "direct" : "buffered") << std::endl;
        out << "storage_page_read_count=" << disk_manager_->page_read_count() << std::endl;
        out << "storage_page_read_bytes=" << disk_manager_->page_read_count() * PAGE_SIZE << std::endl;
        out << "storage_page_read_time_ns=" << disk_manager_->page_read_time_ns() << std::endl;
        out << "storage_logwrite_time_sec=" << logwrite_rpc_total_sec << std::endl;
        out << "storage_log_lseek_time_sec=" << lseek_time_sec << std::endl;
        out << "storage_log_write_time_sec=" << write_time_sec << std::endl;
        out << "storage_log_fdatasync_time_sec=" << fdatasync_time_sec << std::endl;
        out << "storage_logwrite_count=" << logwrite_count << std::endl;
        out << "storage_log_fdatasync_count=" << fdatasync_count << std::endl;
        out << "storage_log_avg_logwrite_per_fdatasync=" << avg_logwrite_per_fdatasync << std::endl;
        out << "storage_log_avg_fdatasync_time_ms=" << avg_fdatasync_time_ms << std::endl;
        out << "storage_wal_slow_threshold_ns=" << LogManager::kSlowBatchNs << '\n'
            << "storage_wal_slow_batches=" << log_manager_->slow_sync_batches() << '\n'
            << "storage_wal_slow_sync_ns=" << log_manager_->slow_sync_ns() << '\n'
            << "storage_wal_max_sync_ns=" << log_manager_->max_sync_ns() << '\n';
        out << "storage_wal_initialized_segments=" << log_manager_->initialized_segments() << std::endl;
        out << "storage_wal_initialization_ns=" << log_manager_->initialization_ns() << std::endl;
        out << "storage_log_pageid_update_time_sec=" << log_pageid_update_total_sec << std::endl;
        if (log_manager_->log_replay_) {
            const auto* replay = log_manager_->log_replay_;
            out << "storage_page_replay_wait_count=" << replay->PageWaitCount() << std::endl;
            out << "storage_page_replay_wait_time_ns=" << replay->PageWaitTimeNs() << std::endl;
            benchmark_stats::storage_undo_redo.Dump(out, "storage_undo_redo");
            benchmark_stats::storage_undo_validate.Dump(out, "storage_undo_validate");
            auto dump_flush = [&](const char* prefix, storage::PageKind kind) {
                const auto flush = replay->BackgroundStats(kind);
                out << prefix << "size_calls=" << flush.size_calls << '\n'
                    << prefix << "age_calls=" << flush.age_calls << '\n'
                    << prefix << "submitted_bytes=" << flush.submitted_bytes << '\n'
                    << prefix << "total_ns=" << flush.total_ns << '\n'
                    << prefix << "max_ns=" << flush.max_ns << '\n'
                    << prefix << "pending_bytes=" << flush.pending_bytes << '\n'
                    << prefix << "inflight_bytes=" << flush.inflight_bytes << '\n'
                    << prefix << "peak_pending_bytes=" << flush.peak_pending_bytes << '\n';
            };
            dump_flush("storage_undo_flush_", storage::PageKind::Undo);
            dump_flush("storage_data_flush_", storage::PageKind::Data);
            out << "storage_wal_durable_bytes=" << replay->DurableBytes() << std::endl;
            if (sql_writer_count_ == 0) {
                const auto end = BenchmarkWalOffsets(*replay, benchmark_members_);
                std::lock_guard<std::mutex> guard(stat_mtx_);
                out << "storage_wal_start_count=" << reset_wal_offsets_.size() << '\n';
                for (size_t i = 0; i < reset_wal_offsets_.size(); ++i)
                    out << "storage_wal_start_offset_node" << i << '=' << reset_wal_offsets_[i] << '\n';
                for (size_t i = 0; i < end.size(); ++i)
                    out << "storage_wal_end_offset_node" << i << '=' << end[i] << '\n';
            }
            out << "storage_replay_read_bytes=" << replay->ReadBytes() << std::endl;
            out << "storage_replay_records_read=" << replay->RecordsRead() << std::endl;
            out << "storage_replay_records_applied=" << replay->RecordsReplayed() << std::endl;
            out << "storage_replay_pending_records=" << replay->PendingRecords() << std::endl;
        }
        out.close();
    }

    static void LogOnRPCDone(storage_service::LogWriteResponse* response, brpc::Controller* cntl) {
        // unique_ptr会帮助我们在return时自动删掉response/cntl，防止忘记。gcc 3.4下的unique_ptr是模拟版本。
        std::unique_ptr<storage_service::LogWriteResponse> response_guard(response);
        std::unique_ptr<brpc::Controller> cntl_guard(cntl);
        if (cntl->Failed()) {
            // RPC失败了. response里的值是未定义的，勿用。
            LOG(ERROR) << "Fail to send log: " << cntl->ErrorText();
        } else {
            // RPC成功了，response里有我们想要的数据。开始RPC的后续处理。
        }
        // NewCallback产生的Closure会在Run结束后删除自己，不用我们做。
    }


    // 计算层向存储层写日志
    // bRPC serializes callbacks for one stream. While this callback syncs, the
    // transport queues subsequent messages and delivers them together next time.
    class WalReceiver final : public brpc::StreamInputHandler {
    public:
        WalReceiver(StoragePoolImpl* service, node_id_t producer, std::atomic<uint64_t>& coalesced)
            : service_(service), producer_(producer), coalesced_(coalesced) {}

        int on_received_messages(brpc::StreamId id, butil::IOBuf* const messages[], size_t count) override {
            LogWriteRequest request;
            auto* bytes = request.mutable_log();
            size_t total = 0;
            for (size_t i = 0; i < count; ++i) total += messages[i]->size();
            bytes->reserve(total);
            for (size_t i = 0; i < count; ++i) messages[i]->append_to(bytes);

            WalDurableAck ack;
            uint64_t records = 0;
            for (size_t offset = 0; offset < bytes->size();) {
                const char* record = bytes->data() + offset;
                uint32_t length;
                LLSN lsn;
                node_id_t producer;
                CHECK_GE(bytes->size() - offset, LOG_HEADER_SIZE);
                memcpy(&length, record + OFFSET_LOG_TOT_LEN, sizeof(length));
                memcpy(&producer, record + OFFSET_LOG_NODE_ID, sizeof(producer));
                memcpy(&lsn, record + OFFSET_LSN, sizeof(lsn));
                CHECK_EQ(producer, producer_);
                CHECK_GE(length, LOG_HEADER_SIZE);
                CHECK_LE(length, bytes->size() - offset);
                CHECK_GT(lsn, last_lsn_);
                last_lsn_ = lsn;
                offset += length;
                ++records;
            }
            // Reuse the synchronous durability path, including prepare votes and replication.
            brpc::Controller controller;
            service_->LogWrite(&controller, &request, ack.mutable_timing(), nullptr);
            if (controller.Failed()) {
                brpc::StreamClose(id);
                return 0;
            }
            coalesced_.fetch_add(count - 1, std::memory_order_relaxed);
            ack.set_durable_lsn(last_lsn_);
            ack.set_records(records);
            ack.set_bytes(bytes->size());
            butil::IOBuf reply;
            reply.append(ack.SerializeAsString());
            if (wal::WriteStreamMessage(id, reply)) brpc::StreamClose(id);
            return 0;
        }

        void on_idle_timeout(brpc::StreamId) override {}
        void on_closed(brpc::StreamId) override { delete this; }
    private:
        StoragePoolImpl* service_;
        node_id_t producer_;
        std::atomic<uint64_t>& coalesced_;
        LLSN last_lsn_ = 0;
    };

    void StoragePoolImpl::OpenWalStream(google::protobuf::RpcController* controller,
            const WalStreamRequest* request, WalStreamOpened*, google::protobuf::Closure* done) {
        brpc::ClosureGuard guard(done);
        if (!DatabaseReady(controller)) return;
        std::unique_ptr<WalReceiver> receiver(new WalReceiver(this, request->producer(), coalesced_wal_messages_));
        brpc::StreamOptions options;
        options.handler = receiver.get();
        brpc::StreamId id;
        if (brpc::StreamAccept(&id, *static_cast<brpc::Controller*>(controller), &options) != 0) {
            controller->SetFailed("could not accept WAL stream");
            return;
        }
        receiver.release(); // on_closed owns the handler after successful acceptance.
    }

    void StoragePoolImpl::LogWrite(::google::protobuf::RpcController* controller,
                       const ::storage_service::LogWriteRequest* request,
                       ::storage_service::LogWriteResponse* response,
                       ::google::protobuf::Closure* done){
        auto logwrite_rpc_begin = std::chrono::steady_clock::now();
            
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        LogManager::WriteTiming timing;
        log_manager_->write_batch_log_to_disk(request->log(), &timing);
                        
# if RAFT
        // write raft prepare log
        std::vector<brpc::CallId> cids1;
        for(int i=0; i<raft_num_; i++){
            storage_service::StorageService_Stub raft_node_stub(&raft_channels_[i]);
            storage_service::RaftLogWriteRequest raft_request;
            storage_service::LogWriteResponse* raft_response = new storage_service::LogWriteResponse();
            raft_request.set_raft_log(request->log());
            brpc::Controller* cntl = new brpc::Controller();
            cids1.push_back(cntl->call_id());
            raft_node_stub.RaftLogWrite(cntl, &raft_request, response, 
                brpc::NewCallback(LogOnRPCDone, raft_response, cntl));
        }
        for(auto cid:cids1){
            brpc::Join(cid);
        }

        // write raft commit log
        std::vector<brpc::CallId> cids2;
        for(int i=0; i<raft_num_; i++){
            storage_service::StorageService_Stub raft_node_stub(&raft_channels_[i]);
            storage_service::RaftLogWriteRequest raft_request;
            storage_service::LogWriteResponse* raft_response = new storage_service::LogWriteResponse();
            raft_request.set_raft_log(request->log());
            brpc::Controller* cntl = new brpc::Controller();
            cids2.push_back(cntl->call_id());
            raft_node_stub.RaftLogWrite(cntl, &raft_request, response, 
                brpc::NewCallback(LogOnRPCDone, raft_response, cntl));
        }
        for(auto cid:cids2){
            brpc::Join(cid);
        }
# endif

        // write_batch_log_to_disk has crossed fdatasync, and any configured
        // replication above has completed. Replay visibility alone is insufficient.
        prepare_notifier_.ObserveDurableBatch(request->log());
        log_pageid_update_total_time_ns_.fetch_add(0);

        // 添加模拟延迟
        if (NetworkLatency != 0)  usleep(NetworkLatency); 
        auto logwrite_rpc_end = std::chrono::steady_clock::now();
        int64_t logwrite_rpc_elapsed_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(logwrite_rpc_end - logwrite_rpc_begin).count();
        logwrite_rpc_total_time_ns_.fetch_add(logwrite_rpc_elapsed_ns);
        response->set_storage_ns(logwrite_rpc_elapsed_ns);
        response->set_write_ns(timing.write_ns);
        response->set_sync_ns(timing.sync_ns);
        return;
    };

    void StoragePoolImpl::RaftLogWrite(::google::protobuf::RpcController* controller,
                       const ::storage_service::RaftLogWriteRequest* request,
                       ::storage_service::LogWriteResponse* response,
                       ::google::protobuf::Closure* done){

        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        log_manager_->write_raft_log_to_disk(request->raft_log());

        // 添加模拟延迟
        // if (NetworkLatency != 0)  usleep(NetworkLatency); 
        return;
    };

    void StoragePoolImpl::GetPageWithLsn(::google::protobuf::RpcController* controller,
                       const ::storage_service::GetPageWithLsnRequest* request,
                       ::storage_service::GetPageWithLsnResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        MarkFetchStartIfNeeded();

        LLSN lsn = request->require_lsn();
        std::string return_data;
        for(int i = 0; i < request->page_id().size(); i++){
            std::string table_name = request->page_id()[i].table_name();
            int fd = disk_manager_->open_file(table_name);
            
            page_id_t page_no = request->page_id()[i].page_no();
            alignas(PAGE_SIZE) char data[PAGE_SIZE];
            log_manager_->log_replay_->WaitForPage(table_name, page_no, lsn);
            disk_manager_->read_page_for_fetch(fd, page_no, data, lsn);
            return_data.append(std::string(data, PAGE_SIZE));
        }

        response->set_data(return_data);

        if (NetworkLatency != 0){
            usleep(NetworkLatency);
        }

        return;
    }

    void StoragePoolImpl::GetPage(::google::protobuf::RpcController* controller,
                       const ::storage_service::GetPageRequest* request,
                       ::storage_service::GetPageResponse* response,
                       ::google::protobuf::Closure* done){

        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        MarkFetchStartIfNeeded();

        std::string return_data;
        for(int i = 0; i < request->page_id().size(); i++){
            std::string table_name = request->page_id()[i].table_name();
            int fd = disk_manager_->open_file(table_name);
            
            page_id_t page_no = request->page_id()[i].page_no();
            alignas(PAGE_SIZE) char data[PAGE_SIZE];


            disk_manager_->read_page_for_fetch(fd, page_no, data);
            return_data.append(std::string(data, PAGE_SIZE));
        }

        response->set_data(return_data);

        if (NetworkLatency != 0){
            usleep(NetworkLatency);
        }

        return;
    };

    void StoragePoolImpl::PrefetchIndex(::google::protobuf::RpcController* controller,
                       const ::storage_service::GetBatchIndexRequest* request,
                       ::storage_service::GetBatchIndexResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        std::unordered_map<std::string, int> table_fd_map;
        std::string table_name = request->table_name();
        std::string index_file_name = table_name + "_index.txt";
        std::ifstream file(index_file_name);
        int batch_id = request->batch_id();
        int offset_line = batch_id * BATCH_INDEX_PREFETCH_SIZE;
        // 定位到文件的行
        // Skip the first offset_line lines
        for (int i = 0; i < offset_line; ++i) {
            std::string line;
            std::getline(file, line);
        }
        // Read the next BATCH_INDEX_PREFETCH_SIZE lines
        std::string line;
        itemkey_t key;
        page_id_t page_id;
        int slot_id;
        int count = 0;
        while (std::getline(file, line)) {
            if (line.empty() || count >= BATCH_INDEX_PREFETCH_SIZE) {
                break;
            }
            count++;
            std::istringstream iss(line);
            iss >> key;
            iss >> page_id;
            iss >> slot_id;
            response->add_itemkey(key);
            response->add_pageid(page_id);
            response->add_slotid(slot_id);
            // std::cout << "Read line: " << line << std::endl;
        }
        file.close();
        return;
    };

    void StoragePoolImpl::WritePage(::google::protobuf::RpcController* controller,
                       const ::storage_service::WritePageRequest* request,
                       ::storage_service::WritePageResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;

        std::string table_name = request->page_id().table_name();
        int fd = disk_manager_->open_file(table_name);
        page_id_t page_no = request->page_id().page_no();

        const std::string& payload = request->data();
        assert(payload.size() == PAGE_SIZE);
        
        disk_manager_->write_page(fd, page_no, payload.data(), PAGE_SIZE);
        RmPageHdr header{};
        std::memcpy(&header, payload.data() + OFFSET_PAGE_HDR, sizeof(header));
        log_manager_->log_replay_->PublishPageApplied(table_name, page_no, header.LLSN_);

        return;
    };

    void StoragePoolImpl::OpenDb(::google::protobuf::RpcController* controller,
                       const ::storage_service::OpendbRequest* request,
                       ::storage_service::OpendbResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        std::lock_guard<bthread::Mutex> lk(mutex);
        
        if (!sm_manager && benchmark_members_ && request->db_name().empty() && !request->cluster_boot().empty()) {
            auto& replay = *log_manager_->log_replay_;
            if (!replay.SqlImage().BootStarted()) replay.BeginBenchmarkBoot(*request, benchmark_members_);
            if (!replay.SqlImage().Join(*request, response->mutable_recovery()))
                controller->SetFailed("benchmark recovery boot, epoch or member mismatch");
            return;
        }
        assert(sm_manager);
        std::string db_name = request->db_name();
        int node_id = request->node_id();

        // std::cout << "Node ID = " << node_id <<  " open DB : " << db_name << "\n";

        auto* replay = log_manager_->log_replay_;
        const bool cold = !request->cluster_boot().empty();
        SmManager::RecoverRow repair;
        if (cold) repair = [replay](DataItem& item, table_id_t table, const Rid& rid, itemkey_t key) {
            CHECK(item.value_size > 0);
            return replay->SqlImage().RecoverRow(item,
                {uint32_t(table), uint32_t(rid.page_no_), uint32_t(rid.slot_no_), key}, replay->UndoStore());
        };
        int error_code = sm_manager->open_db(db_name, [&] {
            replay->RecoverAndStart(cold);
            // Earlier catalogs stored no table-incarnation boundary. Once the old
            // heap is verified caught up, persist it as the base for future redo.
            bool adopted = false;
            const auto offsets = log_manager_->log_replay_->DurableOffsets();
            for (const auto& [table, meta] : sm_manager->db.m_tabs) {
                if (!sm_manager->db.wal_start.emplace(table, offsets).second) continue;
                const int fd = disk_manager_->open_file(table);
                CHECK(fdatasync(fd) == 0);
                adopted = true;
            }
            if (adopted) sm_manager->flush_meta();
            log_manager_->InitializeStreams(sql_writer_count_);
            if (cold) replay->SqlImage().BeginBoot(*request, sql_writer_count_);
        }, repair);
        if (cold && error_code == LJ::ErrorCode::SUCCESS &&
            !replay->SqlImage().Join(*request, response->mutable_recovery())) {
            controller->SetFailed("SQL recovery boot, epoch or member does not match this cluster");
            return;
        }
        if (error_code == LJ::ErrorCode::SUCCESS) database_ready_.store(true, std::memory_order_release);
        response->set_error_code(error_code);

        for (auto &entry : sm_manager->db.m_tabs) {
            response->add_table_names(entry.first);
            response->add_table_id(entry.second.get_table_id());
        }

        response->set_table_num(sm_manager->db.m_tabs.size());

        std::cout << "Node ID = " << node_id <<  " open DB : " << db_name << " error code : " << error_code << "\n";

        return;
    }

    void StoragePoolImpl::CreateTable(::google::protobuf::RpcController *controller,
                        const ::storage_service::CreateTableRequest *request ,
                        ::storage_service::CreateTableResponse *response ,
                      ::google::protobuf::Closure *done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        assert(sm_manager);

        std::lock_guard<bthread::Mutex> lk(mutex);

        std::string tab_name = request->tab_name();

        std::vector<ColDef> col_defs;
        std::string pri_key = "";

        for (int i = 0 ; i < request->cols_len_size() ; i++){
            int type = request->cols_type(i);
            std::string name = request->cols_name(i);
            int len = request->cols_len(i);

            ColType col_type;
            if (type == 0){
                col_type = ColType::TYPE_INT;
            }else if (type == 1){
                col_type = ColType::TYPE_FLOAT;
            }else if (type == 2){
                col_type = ColType::TYPE_STRING;
            }else if (type == 3){
                // 如果某个参数的类型是 TYPE_ITEMKEY，那就认为这列是主键
                // 主键不放在 DataItem里，元组的结构是 主键 + DataItem + 数据(DataItem 存的是 lock , version 那些东西)
                pri_key = name;
                col_type = ColType::TYPE_ITEMKEY;
            }else {
                assert(false);
            }

            ColDef col_def(name , col_type , len);
            col_defs.emplace_back(col_def);
        }

        int error_code = sm_manager->create_table(tab_name, col_defs, pri_key,
            log_manager_->log_replay_->DurableOffsets());
        response->set_error_code(error_code);
        if (error_code == LJ::ErrorCode::SUCCESS)
            response->set_table_id(sm_manager->db.get_table(tab_name).table_id);
    }

    void StoragePoolImpl::DropTable(::google::protobuf::RpcController* controller,
                       const ::storage_service::DropTableRequest* request,
                       ::storage_service::DropTableResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        std::lock_guard<bthread::Mutex> lk(mutex);
        assert(sm_manager);
        std::string tab_name = request->tab_name();


        if (auto* replay = log_manager_->log_replay_) {
            const bool drained = replay->WaitUntilReplayed(std::chrono::seconds(30));
            CHECK(drained) << "pre-DDL WAL prefix still pending";
            if (sm_manager->db.is_table(tab_name)) {
                replay->ForgetTableProgress(tab_name);
                replay->ForgetTableProgress(tab_name + "_fsm");
                if (!sm_manager->db.get_table(tab_name).primary_key.empty())
                    replay->ForgetTableProgress(tab_name + "_bl");
            }
        }
        int error_code = sm_manager->drop_table(tab_name);
        std::cout << "Drop Table : " << tab_name << " Error Code = " << error_code << "\n";
        response->set_error_code(error_code);
    }

    void StoragePoolImpl::TableExist(::google::protobuf::RpcController* controller,
                       const ::storage_service::TableExistRequest* request,
                       ::storage_service::TableExistResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        std::lock_guard<bthread::Mutex> lk(mutex);
        assert(sm_manager);
        std::string table_name = request->table_name();
        bool exist = sm_manager->db.is_table(table_name);
        response->set_ans(exist);
        if (exist){
            auto &tab = sm_manager->db.get_table(table_name);
            for (auto &col : tab.cols){
                response->add_col_names(col.name);
                response->add_col_lens(col.len);
                if (col.type == ColType::TYPE_FLOAT){
                    response->add_col_types("TYPE_FLOAT");
                }else if (col.type == ColType::TYPE_INT){
                    response->add_col_types("TYPE_INT");
                }else if (col.type == ColType::TYPE_STRING){
                    response->add_col_types("TYPE_STRING");
                }else if (col.type == ColType::TYPE_ITEMKEY){
                    response->add_col_types("TYPE_ITEMKEY");
                }else {
                    assert(false);
                }
            }

            response->set_table_id(tab.table_id);
            // assert(tab.primary_key != "");
            // std::cout << "Read Table Pkey = " << tab.primary_key << "\n";
            if (tab.primary_key != "") {
                response->add_primary(tab.primary_key);
            }
        }
        return;
    }

    void StoragePoolImpl::ShowTable(::google::protobuf::RpcController* controller,
                       const ::storage_service::ShowTableRequest* request,
                       ::storage_service::ShowTableResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;
        std::lock_guard<bthread::Mutex> lk(mutex);
        for (auto it : sm_manager->db.m_tabs){
            response->add_tab_name(it.first);
        }

        return ;
    }

    void StoragePoolImpl::ShutdownStorage(::google::protobuf::RpcController* controller,
                       const ::storage_service::ShutdownStorageRequest* request,
                       ::storage_service::ShutdownStorageResponse* response,
                       ::google::protobuf::Closure* done){
        brpc::ClosureGuard done_guard(done);
        std::call_once(shutdown_stats_, [this] {
            prepare_notifier_.Drain();
            const char* setting = std::getenv("HYBRID_BENCHMARK_SKIP_FINAL_REPLAY");
            const bool snapshot = sql_writer_count_ == 0 && setting && std::string(setting) == "1";
            const auto start = std::chrono::steady_clock::now();
            std::lock_guard<std::mutex> replay_guard(replay_control_mutex_);
            if (auto* replay = log_manager_->log_replay_) {
                if (snapshot) replay->StopBackgroundReplay();
                else replay->Drain(true);
            }
            const auto elapsed = std::chrono::steady_clock::now() - start;
            DumpStorageStatsToFile(snapshot ? "snapshot" : "drain",
                                   std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
        });
        response->set_ok(true);
        brpc::AskToQuit();
        return;
    }

    void StoragePoolImpl::CreatePage(::google::protobuf::RpcController* controller , 
                        const ::storage_service::CreatePageRequest *request ,
                        ::storage_service::CreatePageResponse *response , 
                        ::google::protobuf::Closure *done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;

        std::lock_guard<bthread::Mutex> guard(mutex);
        table_id_t table_id = request->table_id();
        std::string table_path = request->table_name();

        int fd = disk_manager_->open_file(table_path);
        // SQL heap allocation and DDL share this mutex. Prepare the new FSM
        // suffix before consuming its first heap ID, so a failed append can
        // be retried at the same boundary. Existing FSM pages stay untouched.
        const auto next = disk_manager_->get_fd2pageno(fd);
        if (next > 0 && next % fsm::kLeafSlots == 0 && table_id < 10000 &&
            sm_manager && sm_manager->db.is_table(table_path)) {
            int fsm_fd = disk_manager_->open_file(table_path + "_fsm");
            S_SecFSM::AppendSqlLeaf(*disk_manager_, fsm_fd, next / fsm::kLeafSlots);
        }
        page_id_t new_page_no = disk_manager_->allocate_page(fd);

        // 初始化整页为 0
        char zero_page[PAGE_SIZE];
        memset(zero_page, 0, PAGE_SIZE);
        disk_manager_->write_page(fd, new_page_no, zero_page, PAGE_SIZE);
        if (log_manager_->log_replay_)
            log_manager_->log_replay_->PublishPageApplied(table_path, new_page_no, 0);

        // 如果不是 fsm 或者 blink，写入 file_hdr
        if (table_id < 10000) {
            char page0_buf[sizeof(RmPageHdr) + sizeof(RmFileHdr)];
            disk_manager_->read_page(fd, RM_FILE_HDR_PAGE, page0_buf, sizeof(page0_buf));
            RmFileHdr* file_hdr = reinterpret_cast<RmFileHdr*>(page0_buf + sizeof(RmPageHdr));
            file_hdr->num_pages_ = new_page_no + 1;
            disk_manager_->update_value(fd, RM_FILE_HDR_PAGE, sizeof(RmPageHdr), reinterpret_cast<char*>(file_hdr), sizeof(RmFileHdr));
        }

        // std::cout << "Create a Page , table_id = " << table_id << " page_id = " << new_page_no << "\n";
        
        response->set_page_no(new_page_no);
        response->set_success(true);
        return;
    }

    void StoragePoolImpl::DeletePage(::google::protobuf::RpcController *controller , 
                const ::storage_service::DeletePageRequest *request ,
                ::storage_service::DeletePageResponse *response ,
                ::google::protobuf::Closure *done){
        brpc::ClosureGuard done_guard(done);
        if (!DatabaseReady(controller)) return;

        table_id_t table_id = request->table_id();
        page_id_t page_no = request->page_no();
        std::string table_path = request->table_name();

        std::cout << "Delete Page , page_no = " << page_no << "\n"; 

        int fd = disk_manager_->open_file(table_path);

        // 判断是否为 B+ 索引文件
        bool is_bp_index = (table_path.find("_bp") != std::string::npos);

        // 将整页清零
        char zero_page[PAGE_SIZE];
        memset(zero_page, 0, PAGE_SIZE);
        disk_manager_->write_page(fd, page_no, zero_page, PAGE_SIZE);
        if (log_manager_->log_replay_)
            log_manager_->log_replay_->PublishPageApplied(table_path, page_no, 0);

        if (!is_bp_index) {
            // RM 文件：维护页头和文件头的空闲链表
            // 读取 Page 0 获取当前的 first_free_page_no
            char page0_buf[sizeof(RmPageHdr) + sizeof(RmFileHdr)];
            disk_manager_->read_page(fd, PAGE_NO_RM_FILE_HDR, page0_buf, sizeof(page0_buf));
            RmFileHdr* file_hdr = reinterpret_cast<RmFileHdr*>(page0_buf + sizeof(RmPageHdr));
            int next_free = file_hdr->first_free_page_no_;

            // 将被删除页面的 next_free 指向旧的 first_free
            disk_manager_->update_value(fd, page_no, OFFSET_NEXT_FREE_PAGE_NO, reinterpret_cast<char*>(&next_free), sizeof(int));
        
            // 更新 Page 0 的 first_free 指向当前被删除的页面
            int new_first_free = static_cast<int>(page_no);
            disk_manager_->update_value(fd, PAGE_NO_RM_FILE_HDR, sizeof(RmPageHdr) + OFFSET_FIRST_FREE_PAGE_NO, reinterpret_cast<char*>(&new_first_free), sizeof(int));
        }

        // disk_manager_->close_file(fd);

        response->set_successs(true);
        return;
    }
}

// 获取 undo 的 page
// 其实功能和 GetPageWithLsn 那个差不多，就是等 lsn 到
void storage_service::StoragePoolImpl::GetUndoPage(google::protobuf::RpcController* controller,
    const GetUndoPageRequest* request, GetUndoPageResponse* response, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    if (!DatabaseReady(controller)) return;
    CHECK(log_manager_->log_replay_ && request->require_lsn()>0);
    const auto page=log_manager_->log_replay_->UndoStore().ReadPage(undo::DecodeKey(request->key()),request->require_lsn());
    response->set_data(page.data(),page.size());
}
