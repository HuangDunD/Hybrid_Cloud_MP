#pragma once
#include <butil/logging.h> 
#include <brpc/server.h>
#include <brpc/channel.h>
#include <gflags/gflags.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <string>
#include <mutex>
#include <thread>
#include <vector>
#include <bthread/mutex.h>

#include "storage_service.pb.h"
#include "log_manager.h"
#include "storage/prepare_notifier.h"
#include "disk_manager.h"
#include "record/rm_manager.h"
#include "common.h"
#include "sm_manager.h"

namespace storage_service{
class StoragePoolImpl : public StorageService{  
  public:
    StoragePoolImpl(LogManager* log_manager, DiskManager* disk_manager, RmManager* rm_manager, brpc::Channel* raft_channels_, int raft_num , SmManager *sm_manager, int sql_writer_count = 0);

    virtual ~StoragePoolImpl();
    void ConfigurePrepareNotifications(const std::vector<std::string>& ips,
                                       const std::vector<int>& ports, bool use_rdma) {
        benchmark_members_ = ips.size();
        prepare_notifier_.Configure(ips, ports, use_rdma);
    }

    void GetUndoPage(google::protobuf::RpcController*, const GetUndoPageRequest*,
                     GetUndoPageResponse*, google::protobuf::Closure*) override;
    void ResetBenchmarkStats(::google::protobuf::RpcController* controller,
                             const ResetBenchmarkStatsRequest* request,
                             ResetBenchmarkStatsResponse* response,
                             ::google::protobuf::Closure* done) override;
    void IsolateBenchmarkPhase(::google::protobuf::RpcController* controller,
                               const IsolateBenchmarkPhaseRequest* request,
                               IsolateBenchmarkPhaseResponse* response,
                               ::google::protobuf::Closure* done) override;
    void OpenWalStream(google::protobuf::RpcController*, const WalStreamRequest*,
                       WalStreamOpened*, google::protobuf::Closure*) override;

    // 计算层向存储层写日志
    virtual void LogWrite(::google::protobuf::RpcController* controller,
                       const ::storage_service::LogWriteRequest* request,
                       ::storage_service::LogWriteResponse* response,
                       ::google::protobuf::Closure* done);
    
    // 写Raft日志
    virtual void RaftLogWrite(::google::protobuf::RpcController* controller,
                       const ::storage_service::RaftLogWriteRequest* request,
                       ::storage_service::LogWriteResponse* response,
                       ::google::protobuf::Closure* done);

    // 计算层向存储层读数据页
    virtual void GetPage(::google::protobuf::RpcController* controller,
                       const ::storage_service::GetPageRequest* request,
                       ::storage_service::GetPageResponse* response,
                       ::google::protobuf::Closure* done);

    virtual void GetPageWithLsn(::google::protobuf::RpcController* controller,
                       const ::storage_service::GetPageWithLsnRequest* request,
                       ::storage_service::GetPageWithLsnResponse* response,
                       ::google::protobuf::Closure* done);

    virtual void PrefetchIndex(::google::protobuf::RpcController* controller,
                       const ::storage_service::GetBatchIndexRequest* request,
                       ::storage_service::GetBatchIndexResponse* response,
                       ::google::protobuf::Closure* done);

    // LJ
    virtual void WritePage(::google::protobuf::RpcController* controller,
                       const ::storage_service::WritePageRequest* request,
                       ::storage_service::WritePageResponse* response,
                       ::google::protobuf::Closure* done);
    virtual void CreatePage(::google::protobuf::RpcController* controller , 
                        const ::storage_service::CreatePageRequest *request ,
                        ::storage_service::CreatePageResponse *response , 
                        ::google::protobuf::Closure *done);
    virtual void DeletePage(::google::protobuf::RpcController *controller , 
                        const ::storage_service::DeletePageRequest *request ,
                        ::storage_service::DeletePageResponse *response ,
                        ::google::protobuf::Closure *done);

    // SQL
    virtual void OpenDb(::google::protobuf::RpcController* controller,
                       const ::storage_service::OpendbRequest* request,
                       ::storage_service::OpendbResponse* response,
                       ::google::protobuf::Closure* done);
    virtual void TableExist(::google::protobuf::RpcController* controller,
                       const ::storage_service::TableExistRequest* request,
                       ::storage_service::TableExistResponse* response,
                       ::google::protobuf::Closure* done);
    virtual void CreateTable(::google::protobuf::RpcController *controller,
                        const ::storage_service::CreateTableRequest *request ,
                        ::storage_service::CreateTableResponse *response ,
                      ::google::protobuf::Closure *done);
    virtual void DropTable(::google::protobuf::RpcController* controller,
                       const ::storage_service::DropTableRequest* request,
                       ::storage_service::DropTableResponse* response,
                       ::google::protobuf::Closure* done);
    virtual void ShowTable(::google::protobuf::RpcController* controller,
                       const ::storage_service::ShowTableRequest* request,
                       ::storage_service::ShowTableResponse* response,
                       ::google::protobuf::Closure* done);
    virtual void ShutdownStorage(::google::protobuf::RpcController* controller,
                       const ::storage_service::ShutdownStorageRequest* request,
                       ::storage_service::ShutdownStorageResponse* response,
                       ::google::protobuf::Closure* done);

  private:
    bool DatabaseReady(google::protobuf::RpcController* controller) const;
    void MarkFetchStartIfNeeded();
    double GetStorageRunTimeSec() const;
    std::string GetStatsOutputPath() const;
    void DumpStorageStatsToFile(const char* final_replay = nullptr, uint64_t final_replay_ns = 0) const;
    void ScheduleReplayStopFromBenchmarkReset();
    void StopReplayForBenchmark();
    std::atomic<uint64_t> coalesced_wal_messages_{0};
    std::once_flag shutdown_stats_;
    std::atomic<bool> overlap_replay_{false};
    std::atomic<uint64_t> reset_unread_bytes_{0}, reset_pending_records_{0}, reset_replay_wait_ns_{0};
    DurablePrepareNotifier prepare_notifier_;
    LogManager* log_manager_;
    DiskManager* disk_manager_;
    RmManager* rm_manager_;
    SmManager *sm_manager;
    brpc::Channel* raft_channels_;
    int raft_num_;
    int sql_writer_count_;
    unsigned benchmark_members_ = 0;
    std::atomic<bool> database_ready_;

    std::atomic<bool> fetch_start_inited_{false};
    std::atomic<bool> replay_stop_cancel_{false};
    std::condition_variable replay_stop_cv_;
    std::mutex replay_stop_wait_mutex_;
    std::mutex replay_control_mutex_;
    std::thread replay_stop_thread_;
    std::chrono::steady_clock::time_point fetch_start_tp_;
    std::vector<uint64_t> reset_wal_offsets_;  // Protected by stat_mtx_.
    std::atomic<int64_t> log_pageid_update_total_time_ns_{0};
    std::atomic<int64_t> logwrite_rpc_total_time_ns_{0};
    mutable std::mutex stat_mtx_;
    bthread::Mutex mutex;
  };
}
