#include "common/fatal_checks.h"
// Author: Chunyue Huang
// Copyright (c) 2024

#include "worker/handler.h"
#include "worker/worker.cc" // 包含worker.cc文件
#include <brpc/channel.h>
#include <gflags/gflags.h>
#include <thread>
#include <iomanip>

// 锁等待统计器
extern ComputeServer* g_compute_server;

extern int single_txn, distribute_txn;
extern int hybrid_2pc_commit_count, hybrid_lazy_commit_count;

// Entrance to run threads that spawn coroutines as coordinators to run distributed transactions
int main(int argc, char* argv[]) {
    EnableFatalChecks();

    std::string log_path = "./computeserver.log" + std::to_string(getpid()); // 设置日志路径

    if (std::ifstream(log_path)) { std::remove(log_path.c_str()); }
    ::logging::LoggingSettings log_setting;  // 创建LoggingSetting对象进行设置
    log_setting.log_file = log_path.c_str(); // 设置日志路径
    log_setting.logging_dest = logging::LOG_TO_FILE; // 设置日志写到文件，不写的话不生效
    ::logging::InitLogging(log_setting);     // 应用日志设置

    if (argc == 3){
        // SQL 模式，需要以下几个参数： 
        // 1. 当前节点 id
        // 2. 打开的数据库
        Handler handler;
        handler.ConfigureComputeNodeRunSQL();

        int node_id = std::stoi(argv[1]);
        std::string db_name = std::string(argv[2]);

        handler.StartDatabaseSQL(node_id , thread_num , SYSTEM_MODE , db_name);
    }else if (argc == 4 && std::string(argv[1]) == "interactive"){
        // 交互式负载模式 (WORKLOAD_MODE == 5)
        // 用法: <exe> interactive <bench_name> <node_id>
        // 例:   compute_server interactive ycsb 0
        // - bench_name 当前仅支持 ycsb (与 RunInteractiveYCSB 对应)
        // - node_id 表示当前计算节点 id
        // - 计算节点会监听 9115 + node_id 端口接收 TCP 连接，每个连接为一个事务会话
        Handler handler;
        handler.ConfigureComputeNodeRunSQL();   // 复用 SQL 模式的基础配置(SYSTEM_MODE=1 等)

        std::string bench_name = std::string(argv[2]);
        int node_id = std::stoi(argv[3]);

        // 从配置文件读取本机线程数
        std::string config_filepath = "../../config/compute_node_config.json";
        auto cfg = JsonConfig::load_file(config_filepath);
        int thread_num_local = (int)cfg.get("local_compute_node").get("thread_num_per_machine").get_int64();

        handler.StartInteractiveBench(node_id , thread_num_local , SYSTEM_MODE , bench_name);
    }else if (argc == 7) {
        // 负载运行模式
        Handler handler;
        handler.ConfigureComputeNodeRunBench(argc, argv);
        handler.GenThreads(std::string(argv[1]));

        std::cout << "Time taken by function: " << all_time / thread_num_per_node << "s" << std::endl;
        double throughtput = 0;
        for(auto tp: tp_vec) {
            throughtput += tp;
        }
        std::cout << "Legacy sum of worker TPS: " << throughtput << " Transactions Per Second\n";
        double lock_ratio = *lock_remote_vec.rbegin() / *fetch_all_vec.rbegin();
        std::cout << "Lock ratio: " << lock_ratio << std::endl;
        
        // 从远程计算节点、存储节点和本地缓存拉取的统计
        double total_fetch = *fetch_from_remote_vec.rbegin() + *fetch_from_storage_vec.rbegin() + *fetch_from_local_vec.rbegin();
        double from_remote_ratio = total_fetch > 0 ? *fetch_from_remote_vec.rbegin() / total_fetch : 0;
        double from_storage_ratio = total_fetch > 0 ? *fetch_from_storage_vec.rbegin() / total_fetch : 0;
        double from_local_ratio = total_fetch > 0 ? *fetch_from_local_vec.rbegin() / total_fetch : 0;
        const auto fetch_remote_cnt = static_cast<long long>(*fetch_from_remote_vec.rbegin());
        const auto fetch_storage_cnt = static_cast<long long>(*fetch_from_storage_vec.rbegin());
        const auto fetch_local_cnt = static_cast<long long>(*fetch_from_local_vec.rbegin());
        std::cout << std::fixed << std::setprecision(2);
        if (SYSTEM_MODE != 2){
            std::cout << "Fetch Page from remote compute count: " << fetch_remote_cnt << " (" << from_remote_ratio * 100 << "%)" << std::endl;
            std::cout << "Fetch Page from storage count : " << fetch_storage_cnt << " (" << from_storage_ratio * 100 << "%)" << std::endl;
            std::cout << "Fetch Page from local BufferPool count : " << fetch_local_cnt << " (" << from_local_ratio * 100 << "%)" << std::endl;
        }
        std::cout << "Evicted pages: " << *evict_page_vec.rbegin() << std::endl;
        
        if(std::string(argv[1]) == "smallbank") {
            for (int i = 0; i < SmallBank_TX_TYPES; i++) {
                std::cout << "SmallBank Type : " << SmallBank_TX_NAME[i] << " Total Transactions : " << total_try_times[i] << " Commit Transactions : " << total_commit_times[i] << " Abort Ratio : " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
            }
        } else if(std::string(argv[1]) == "tpcc") {
            for (int i = 0; i < TPCC_TX_TYPES; i++) {
                std::cout << "TPCC : " << TPCC_TX_NAME[i] << " Total Transactions : " << total_try_times[i] << " Commit Transactions : " << total_commit_times[i] << " Abort Ratio : " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
            }
        } else if(std::string(argv[1]) == "ycsb") {
            for (int i = 0; i < YCSB_TX_TYPES; i++) {
                std::cout << "YCSB : Total Run Transaction : " << total_try_times[i] << " Commit Transactions : " << total_commit_times[i] << " Abort Ratio : " << (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i] << std::endl;
            }
        } else if (oltp::Enabled(argv[1])) {
            const auto& names = oltp::Types(argv[1]);
            for (size_t i=0; i<names.size(); ++i)
                std::cout << names[i] << " attempted=" << total_try_times[i] << " committed=" << total_commit_times[i] << '\n';
        }else {
            assert(false);
        }

        std::ofstream result_file("result.txt");
        // Additive fields; the old result keys and their meanings are preserved.
        benchmark_node_stats.Dump(result_file);
        benchmark_stats::DumpLogWaits(result_file);
        benchmark_stats::DumpPageAccess(result_file);
        benchmark_stats::DumpRemoteFetch(result_file);
        result_file << "stats_log_wait_total_ns=" << global_wait_log_flush_time_ns.load() << '\n'
                    << "stats_log_wait_total_count=" << global_wait_log_flush_count.load() << '\n';
        benchmark_stats::runtime.Dump(result_file);
        result_file << "fetch_storage_page_time=" << (double)global_fetch_storage_page_time_ns / 1000000000.0 << '\n';
        result_file << "stats_thread_count=" << thread_num_per_node << '\n';
        if (g_compute_server != nullptr) {
            result_file << "stats_generate_log=" << g_compute_server->IsLogEnabled() << '\n';
            result_file << "hybrid_cost_active=" << g_compute_server->CostModelActive() << '\n';
            result_file << "hybrid_online_active=" << g_compute_server->OnlineCostActive() << '\n';
            if (g_compute_server->IsMvccWorkload()) {
                result_file << "mvcc_commit_protocol=remote_tso_tit" << '\n';
                benchmark_stats::DumpMvccTimings(result_file);
                result_file << "mvcc_epoch=" << g_compute_server->Mvcc().Epoch() << '\n';
                result_file << "undo_pages=" << g_compute_server->Mvcc().Undo().AllocatedPages() << '\n';
                result_file << "undo_evictions=" << g_compute_server->UndoEvictions() << '\n';
                result_file << "undo_permission_transfers="
                            << g_compute_server->undo_permission_transfers_.load() << '\n';
                result_file << "undo_remote_fetches="
                            << g_compute_server->undo_remote_fetches_.load() << '\n';
                result_file << "undo_wal_waits=" << g_compute_server->undo_wal_waits_.load() << '\n';
                result_file << "undo_wal_wait_ns=" << g_compute_server->undo_wal_wait_ns_.load() << '\n';
                result_file << "undo_fetch_count=" << g_compute_server->undo_fetch_count_.load() << '\n';
                result_file << "undo_fetch_ns=" << g_compute_server->undo_fetch_ns_.load() << '\n';
                result_file << "undo_append_count=" << g_compute_server->Mvcc().Undo().AppendCount() << '\n';
                result_file << "undo_append_ns=" << g_compute_server->Mvcc().Undo().AppendNs() << '\n';
                result_file << "undo_read_count=" << g_compute_server->Mvcc().Undo().ReadCount() << '\n';
                result_file << "undo_read_ns=" << g_compute_server->Mvcc().Undo().ReadNs() << '\n';
                result_file << "undo_seal_count=" << g_compute_server->Mvcc().Undo().SealCount() << '\n';
                result_file << "undo_seal_ns=" << g_compute_server->Mvcc().Undo().SealNs() << '\n';
                result_file << "undo_capacity_rejects="
                            << g_compute_server->Mvcc().Undo().CapacityRejects() << '\n';
                result_file << "undo_admitted_reservations="
                            << g_compute_server->Mvcc().Undo().AdmittedReservations() << '\n';
                result_file << "mvcc_visible_reads=" << g_compute_server->Mvcc().VisibleReads() << '\n';
                result_file << "mvcc_visible_ns=" << g_compute_server->Mvcc().VisibleNs() << '\n';
                result_file << "mvcc_history_steps=" << g_compute_server->Mvcc().HistorySteps() << '\n';
                result_file << "mvcc_si_conflicts=" << g_compute_server->Mvcc().SiConflicts() << '\n';
                result_file << "mvcc_lock_conflicts=" << g_compute_server->mvcc_lock_conflicts_.load() << '\n';
                result_file << "mvcc_prepared_contexts=" << g_compute_server->prepared_txns_.Size() << '\n';
                result_file << "mvcc_single_writes=" << g_compute_server->single_writes_.Size() << '\n';
                result_file << "mvcc_finished_participants=" << g_compute_server->MvccFinishedCount() << '\n';
            }
            g_compute_server->page_cost_model_.Dump(result_file);
            std::ofstream page_costs("page_cost.tsv");
            g_compute_server->get_node()->page_cost_stats_.DumpCosts(page_costs);
            result_file << "stats_page_cost_collected=1\npage_cost_scope=model_history_including_prewarm\n";
            if (SYSTEM_MODE == 1 || SYSTEM_MODE == 4) {
                std::ofstream global_holds("gplm_page_hold.tsv");
                g_compute_server->DumpGlobalPageHolds(global_holds);
                result_file << "stats_gplm_page_hold_collected=1\n";
                // Workers have crossed the finish barrier; unfinished holds stay open.
                std::ofstream page_holds("page_hold.tsv");
                page_holds << "table_id\tpage_id\tcompleted_holds\tcompleted_accesses\tcompleted_reused_holds"
                           << "\tmax_completed_accesses\tactive_accesses\tscope\n";
                page_cost::PageCostStats::HoldStats total;
                uint64_t observed_pages = 0, active_holds = 0;
                for (size_t table = 0; table < 10000; ++table) {
                    auto* locks = g_compute_server->get_node()->getLazyPageLockTable(table);
                    if (!locks) continue;
                    for (size_t page = 0; page < locks->capacity(); ++page) {
                        const auto h = g_compute_server->get_node()->page_cost_stats_.Snapshot(table, page).hold;
                        if (!h.completed_holds && !h.active_accesses) continue;
                        ++observed_pages;
                        active_holds += h.active_accesses > 0;
                        total.completed_holds += h.completed_holds;
                        total.completed_accesses += h.completed_accesses;
                        total.completed_reused_holds += h.completed_reused_holds;
                        total.active_accesses += h.active_accesses;
                        total.max_completed_accesses = std::max(total.max_completed_accesses, h.max_completed_accesses);
                        page_holds << table << '\t' << page << '\t' << h.completed_holds << '\t'
                                   << h.completed_accesses << '\t' << h.completed_reused_holds << '\t'
                                   << h.max_completed_accesses << '\t' << h.active_accesses << "\tmodel_history_including_prewarm\n";
                    }
                }
                result_file << "stats_page_hold_pages=" << observed_pages << '\n'
                    << "stats_page_hold_completed_count=" << total.completed_holds << '\n'
                    << "stats_page_hold_completed_accesses=" << total.completed_accesses << '\n'
                    << "stats_page_hold_completed_reused=" << total.completed_reused_holds << '\n'
                    << "stats_page_hold_active_count=" << active_holds << '\n'
                    << "stats_page_hold_active_accesses=" << total.active_accesses << '\n'
                    << "stats_page_hold_max_completed_accesses=" << total.max_completed_accesses << '\n';
            }
        }
        if (g_compute_server != nullptr) {
            auto* mgr = g_compute_server->lock_wait_mgr();
            // 与其它统计一致：stdout 打 "name: value"，result.txt 打 "name=value"
            auto emit_u = [&](const char* name, uint64_t v) {
                std::cout << name << ": " << v << std::endl;
                result_file << name << "=" << v << std::endl;
            };
            auto emit_s = [&](const char* name, uint64_t ns) {
                double v = (double)ns / 1000000000.0;
                std::cout << name << ": " << v << std::endl;
                result_file << name << "=" << v << std::endl;
            };

            // ---- 时间分解（秒）----
            emit_s("lock_wait_time", mgr->stat_wait_time_ns.load());
            emit_s("lock_wait_reg_time", mgr->stat_wait_reg_time_ns.load());
            emit_s("lock_wait_reg_rpc_time", mgr->stat_wait_reg_rpc_time_ns.load());
            emit_s("lock_wait_suspend_time", mgr->stat_wait_suspend_time_ns.load());
            emit_s("lock_wait_detect_time", mgr->stat_wait_detect_time_ns.load());
            emit_s("lock_wait_suspend_time_local_holder", mgr->stat_wait_suspend_local_ns.load());
            emit_s("lock_wait_suspend_time_remote_holder", mgr->stat_wait_suspend_remote_ns.load());
            // ---- 次数 ----
            emit_u("lock_wait_total", mgr->stat_wait_total.load());
            emit_u("lock_wait_suspended", mgr->stat_wait_suspended.load());
            emit_u("lock_wait_direct_granted_cnt", mgr->stat_wait_direct_granted.load());
            emit_u("lock_wait_forwarded_cnt", mgr->stat_wait_forwarded.load());
            emit_u("lock_wait_reg_fail_cnt", mgr->stat_wait_reg_fail.load());
            emit_u("lock_wait_woken_cnt", mgr->stat_wait_woken.load());
            emit_u("lock_wait_timeout_cnt", mgr->stat_wait_timeout.load());
            emit_u("lock_wait_victim_cnt", mgr->stat_wait_victim.load());
            emit_u("lock_wait_detect_cnt", mgr->stat_deadlock_check.load());
            // ---- 单次等待延迟（微秒；只统计真正挂起过的 episode）----
            emit_u("lock_wait_us_p50", mgr->WaitUsPercentile(0.50));
            emit_u("lock_wait_us_p90", mgr->WaitUsPercentile(0.90));
            emit_u("lock_wait_us_p99", mgr->WaitUsPercentile(0.99));
            emit_u("lock_wait_us_max", mgr->stat_wait_us_max.load());
            // ---- 锁过户观测 ----
            emit_u("lock_wait_handoff_cnt", mgr->stat_handoff.load());
            emit_u("lock_wait_wq_depth_max", mgr->stat_wq_depth_max.load());
        }

        std::cout << "tx_begin_time: " << tx_begin_time << std::endl;
        std::cout << "tx_exe_time: " << tx_exe_time << std::endl;
        double wait_log_flush_time = (double)global_wait_log_flush_time_ns / 1000000000.0;
        std::cout << "wait_log_flush_time: " << wait_log_flush_time << std::endl;
        std::cout << "wait_log_flush_push_page_time: " << (double)global_wait_log_flush_push_page_time_ns / 1000000000.0 << std::endl;
        std::cout << "wait_log_flush_count: " << global_wait_log_flush_count << std::endl;
        std::cout << "ownership_transfer_count: " << ownership_transfer_count << std::endl;
        std::cout << "ownership_transfer_time_total: " << (double)ownership_transfer_time_total / 1000000000.0 << std::endl;
        double avg_ownership_transfer_time_ms = 0.0;
        if (ownership_transfer_count > 0) {
            avg_ownership_transfer_time_ms = ((double)ownership_transfer_time_total / (double)ownership_transfer_count) / 1000000.0;
        }
        std::cout << "ownership_transfer_time_avg_ms: " << avg_ownership_transfer_time_ms << std::endl;
        std::cout << "notify_push_page_count: " << global_notify_push_page_count << std::endl;
        std::cout << "notify_push_page_time: " << (double)global_notify_push_page_time_ns / 1000000000.0 << std::endl;
        std::cout << "log_flush_count: " << global_log_flush_count << std::endl;
        std::cout << "log_flush_time: " << (double)global_log_flush_total_time_ns / 1000000000.0  << std::endl;
        std::cout << "log_flush_to_lock_done_time: " << (double)global_log_flush_to_lock_done_time_ns / 1000000000.0 << std::endl;
        std::cout << "log_flush_to_max_lsn_time: " << (double)global_log_flush_to_max_lsn_time_ns / 1000000000.0 << std::endl;
        std::cout << "log_flush_to_serialize_done_time: " << (double)global_log_flush_to_serialize_done_time_ns / 1000000000.0 << std::endl;
        std::cout << "log_flush_storage_rpc_time: " << (double)global_log_flush_storage_rpc_time_ns / 1000000000.0 << std::endl;
        std::cout << "log_flush_update_persist_lsn_time: " << (double)global_log_flush_update_persist_lsn_time_ns / 1000000000.0 << std::endl;
        std::cout << "log_flush_avg_batch_size: " << (global_log_flush_count > 0 ? (double)global_log_flush_total_batch_size / global_log_flush_count : 0) << std::endl;
        std::cout << "log_flush_max_batch_size: " << global_log_flush_max_batch_size << std::endl;
        std::cout << "log_flush_total_count: " << global_log_flush_total_batch_size << std::endl; 

        std::cout << "tx_fetch_exe_time: " << tx_fetch_exe_time << std::endl;
        std::cout << "tx_commit_time: " << tx_commit_time << std::endl;
        std::cout << "tx_commit_fetch_page_time: " << tx_commit_fetch_page_time << std::endl;
        std::cout << "tx_abort_time: " << tx_abort_time << std::endl;
        std::cout << "TxWaitAbortLogTime: " << TxWaitAbortLogTime << std::endl;
        std::cout << "commit_log_count: " << global_commit_log_count << std::endl;
        std::cout << "prepare_log_count: " << global_prepare_log_count << std::endl;
        std::cout << "backup_log_count: " << global_backup_log_count << std::endl;
        std::cout << "update_log_count: " << global_update_log_count << std::endl;
        if (SYSTEM_MODE == 4) {
            std::cout << "hybrid_2pc_commit_count: " << hybrid_2pc_commit_count << std::endl;
            std::cout << "hybrid_lazy_commit_count: " << hybrid_lazy_commit_count << std::endl;
        }
        std::cout << std::defaultfloat;

        result_file << "total_time_seconds=" << all_time / thread_num_per_node <<std::endl;
        result_file << "throughput=" << throughtput << std::endl;
        // result_file << fetch_remote_ratio << std::endl;
        result_file << "lock_ratio=" << lock_ratio << std::endl;
        result_file << "fetch_from_remote_count=" << *fetch_from_remote_vec.rbegin() << std::endl;
        result_file << "fetch_from_storage_count=" << *fetch_from_storage_vec.rbegin() << std::endl;
        result_file << "fetch_from_local_count=" << *fetch_from_local_vec.rbegin() << std::endl;
        result_file << "evicted_pages_count=" << *evict_page_vec.rbegin() << std::endl;
        result_file << "from_remote_ratio=" << from_remote_ratio << std::endl;
        result_file << "from_storage_ratio=" << from_storage_ratio << std::endl;
        result_file << "from_local_ratio=" << from_local_ratio << std::endl;
        // result_file << p50_latency << std::endl;
        // result_file << p90_latency << std::endl;
        if(std::string(argv[1]) == "smallbank") {
            for (int i = 0; i < SmallBank_TX_TYPES; i++) {
                result_file << SmallBank_TX_NAME[i] << "_try_commit=" << total_try_times[i] << " " << total_commit_times[i] << std::endl;
            }
            for (int i = 0; i < SmallBank_TX_TYPES; i++) {
                double rr = 0.0;
                if (total_try_times[i] > 0) {
                    rr = (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i];
                }
                result_file << SmallBank_TX_NAME[i] << "_rollback_rate=" << rr << std::endl;
            }
        } else if(std::string(argv[1]) == "tpcc") {
            for (int i = 0; i < TPCC_TX_TYPES; i++) {
                result_file << TPCC_TX_NAME[i] << "_try_commit=" << total_try_times[i] << " " << total_commit_times[i] << std::endl;
            }
            for (int i = 0; i < TPCC_TX_TYPES; i++) {
                double rr = 0.0;
                if (total_try_times[i] > 0) {
                    rr = (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i];
                }
                result_file << TPCC_TX_NAME[i] << "_rollback_rate=" << rr << std::endl;
            }
        } else if(std::string(argv[1]) == "ycsb") {
            for (int i = 0; i < YCSB_TX_TYPES; i++) {
                result_file << "ycsb_tx" << i << "_try_commit=" << total_try_times[i] << " " << total_commit_times[i] << std::endl;
            }
            for (int i = 0; i < YCSB_TX_TYPES; i++) {
                double rr = 0.0;
                if (total_try_times[i] > 0) {
                    rr = (double)(total_try_times[i] - total_commit_times[i]) / (double)total_try_times[i];
                }
                result_file << "ycsb_tx" << i << "_rollback_rate=" << rr << std::endl;
            }
        } else if (oltp::Enabled(argv[1])) {
            const auto& names = oltp::Types(argv[1]);
            for (size_t i=0; i<names.size(); ++i) {
                result_file << names[i] << "_try_commit=" << total_try_times[i] << ' ' << total_commit_times[i] << '\n';
                double rollback = total_try_times[i] ? 1.0 - double(total_commit_times[i])/total_try_times[i] : 0;
                result_file << names[i] << "_rollback_rate=" << rollback << '\n';
            }
            result_file << "oltp_all_local_attempts=" << oltp_local << '\n'
                        << "oltp_business_misses=" << oltp_business_misses << '\n'
                        << "oltp_zero_writer_attempts=" << oltp_no_writer << '\n'
                        << "oltp_single_writer_attempts=" << oltp_one_writer << '\n'
                        << "oltp_multi_writer_attempts=" << oltp_multi_writer << '\n'
                        << "oltp_read_checksum=" << oltp_checksum << '\n';
        } else {
            assert(false);
        }

        result_file << "tx_begin_time=" << tx_begin_time << std::endl;
        result_file << "tx_exe_time=" << tx_exe_time << std::endl;
        result_file << "tx_fetch_exe_time=" << tx_fetch_exe_time << std::endl;
        result_file << "tx_commit_fetch_page_time=" << tx_commit_fetch_page_time << std::endl;
        result_file << "wait_log_flush_time=" << wait_log_flush_time << std::endl;
        result_file << "wait_log_flush_push_page_time=" << (double)global_wait_log_flush_push_page_time_ns / 1000000000.0 << std::endl;
        result_file << "wait_log_flush_count=" << global_wait_log_flush_count << std::endl;
        result_file << "ownership_transfer_count=" << ownership_transfer_count << std::endl;
        result_file << "ownership_transfer_time_total=" << (double)ownership_transfer_time_total / 1000000000.0 << std::endl;
        result_file << "notify_push_page_count=" << global_notify_push_page_count << std::endl;
        result_file << "notify_push_page_time=" << (double)global_notify_push_page_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_count=" << global_log_flush_count << std::endl;
        result_file << "log_flush_time=" << (double)global_log_flush_total_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_to_lock_done_time=" << (double)global_log_flush_to_lock_done_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_to_max_lsn_time=" << (double)global_log_flush_to_max_lsn_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_to_serialize_done_time=" << (double)global_log_flush_to_serialize_done_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_storage_rpc_time=" << (double)global_log_flush_storage_rpc_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_update_persist_lsn_time=" << (double)global_log_flush_update_persist_lsn_time_ns / 1000000000.0 << std::endl;
        result_file << "log_flush_avg_batch=" << (global_log_flush_count > 0 ? (double)global_log_flush_total_batch_size / global_log_flush_count : 0) << std::endl;
        result_file << "log_flush_max_batch=" << global_log_flush_max_batch_size << std::endl;
        result_file << "log_flush_total_batch=" << global_log_flush_total_batch_size << std::endl;
        result_file << "log_bytes=" << global_log_bytes << std::endl;
        result_file << "tx_commit_time=" << tx_commit_time << std::endl;
        result_file << "tx_abort_time=" << tx_abort_time << std::endl;
        result_file << "TxWaitAbortLogTime=" << TxWaitAbortLogTime << std::endl;
        // result_file << tx_update_time << std::endl;
        result_file << "wait_commit_log_time=" << (double)global_wait_commit_log_time_ns / 1000000000.0 << std::endl;
        result_file << "wait_prepare_log_time=" << (double)global_wait_prepare_log_time_ns / 1000000000.0 << std::endl;
        result_file << "wait_backup_log_time=" << (double)global_wait_backup_log_time_ns / 1000000000.0 << std::endl;
        result_file << "commit_log_count=" << global_commit_log_count << std::endl;
        result_file << "prepare_log_count=" << global_prepare_log_count << std::endl;
        result_file << "backup_log_count=" << global_backup_log_count << std::endl;
        result_file << "tx_write_commit_log_time=" << tx_write_commit_log_time << std::endl;
        result_file << "tx_write_commit_log_time2=" << tx_write_commit_log_time2 << std::endl;
        result_file << "tx_write_prepare_log_time=" << tx_write_prepare_log_time << std::endl;
        result_file << "tx_write_backup_log_time=" << tx_write_backup_log_time << std::endl;
        result_file << "tx_get_timestamp_time1=" << tx_get_timestamp_time1 << std::endl;
        result_file << "tx_get_timestamp_time2=" << tx_get_timestamp_time2 << std::endl;
        result_file << "twopc_remote_fetch_time=" << (double)twopc_remote_fetch_time_ns / 1000000000.0 << std::endl;
        result_file << "twopc_remote_fetch_count=" << twopc_remote_fetch_count << std::endl;
        result_file << "update_log_count=" << global_update_log_count << std::endl;
        result_file << "single_txn_count=" << single_txn << std::endl;
        result_file << "distribute_txn_count=" << distribute_txn << std::endl;
        result_file << "hybrid_2pc_commit_count=" << hybrid_2pc_commit_count << std::endl;
        result_file << "hybrid_lazy_commit_count=" << hybrid_lazy_commit_count << std::endl;

        if (ownership_transfer_count > 0) {
            avg_ownership_transfer_time_ms = ((double)ownership_transfer_time_total / (double)ownership_transfer_count) / 1000000.0;
        }
        result_file << "ownership_transfer_time_avg_ms=" << avg_ownership_transfer_time_ms << std::endl;


        result_file.close();
    }else {
        std::cerr << "启动参数错误\n";
        assert(false);
    }


}
