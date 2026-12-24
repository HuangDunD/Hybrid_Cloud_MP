// Author: Chunyue Huang
// Copyright (c) 2024

#pragma once

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <functional>
#include <iostream>
#include <list>
#include <map>
#include <queue>
#include <random>
#include <string>
#include <thread>
#include <unordered_set>
#include <unordered_map>
#include <utility>
#include <vector>
#include <brpc/channel.h>

#include "common.h"
#include "dtx/benchmark_stats.h"
#include "compute_server/server.h"
#include "storage/txn_log.h"
#include "base/data_item.h"
#include "base/page.h"
#include "cache/index_cache.h"
#include "connection/meta_manager.h"
#include "util/json_config.h"
#include "storage/log_record.h"
#include "remote_page_table/timestamp_rpc.h"
#include "thread_pool.h"

struct ItemTableKeyHash {
  size_t operator()(const std::pair<itemkey_t, table_id_t>& p) const noexcept {
    size_t h1 = std::hash<itemkey_t>{}(p.first);
    size_t h2 = std::hash<table_id_t>{}(p.second);
    return h1 ^ (h2 + 0x9e3779b9 + (h1 << 6) + (h1 >> 2));
  }
};

struct DataSetItem {
  DataSetItem(DataItemPtr item) {
    item_ptr = std::move(item);
    is_fetched = false;
    is_logged = false;
  }
  DataItemPtr item_ptr;
  bool is_fetched;
  bool is_logged;
  node_id_t node_id = INVALID_NODE_ID;
  std::function<void(DataItem&)> update;
  bool update_done = false;
  bool value_installed = false;
  bool missing_rid = false;
  std::optional<undo::RowImage> mvcc_original;
};

class RmPageHdr; // forward declaration for page header

class DTX {
 public:
  /************ Interfaces for applications ************/
  void TxInit(tx_id_t txid);

  void TxBegin(tx_id_t txid);

  void AddToReadOnlySet(DataItemPtr item , itemkey_t key);
  void AddToReadWriteSet(DataItemPtr item, itemkey_t key,
                         std::function<void(DataItem&)> update = {});
  void AddToInsertSet(DataItemPtr item , itemkey_t key);
  void AddToDeleteSet(DataItemPtr item , itemkey_t key);

  void RemoveLastROItem();

  void ClearReadOnlySet();

  void ClearReadWriteSet();

  enum class FetchOrder { Default, IndependentRows };
  bool TxExe(bool fail_abort = true, FetchOrder order = FetchOrder::Default);

  bool TxCommit();
  bool TxCommitSingle();

  void TxAbortWorkLoad();


  // SQL
  void TxAbortSQL(); // SQL 模式的 Abort
  bool TxCommitSingleSQL();
  Rid ReserveSqlSlot(table_id_t table, itemkey_t& key, bool indexed, const RmFileHdr& file);
  DataItemPtr SqlVisibleRow(undo::RowImage row);
  void SqlWrite(table_id_t table, itemkey_t key, Rid rid, bool insert,
                const std::function<void(DataItem&)>& change);
  

  /*****************************************************/

 public:
  DTX(MetaManager* meta_man,
      t_id_t tid,
      t_id_t local_tid,
      coro_id_t coroid,
      IndexCache* index_cache,
      PageCache* page_cache,
      ComputeServer* compute_server,
      brpc::Channel* data_channel,
      brpc::Channel* log_channel,
      brpc::Channel* remote_server_channel,
      ThreadPool* thd_pool, 
      TxnLog* txn_log=nullptr);

    // SQL 使用，去掉一些无用的参数
    DTX(ComputeServer *server , brpc::Channel *data_channel , brpc::Channel *log_channel , brpc::Channel *remote_server_channel , TxnLog *txn_log = nullptr);

  ~DTX() {
    Clean();
  }

 public:
  TxnLog* txn_log;
  // for group commit
  uint32_t two_latency_c;

  brpc::Channel* storage_data_channel;
  brpc::Channel* storage_log_channel;
  brpc::Channel* remote_server_channel;

  // 计算事务的执行时间
  double tx_begin_time=0,tx_exe_time=0,tx_commit_time=0,tx_abort_time=0,tx_fetch_exe_time=0,tx_commit_fetch_page_time=0;
  double tx_get_timestamp_time1=0, tx_get_timestamp_time2=0, tx_write_commit_log_time=0, tx_write_commit_log_time2=0, tx_write_prepare_log_time=0, tx_write_backup_log_time=0;
  double TxWaitAbortLogTime=0;
  benchmark_stats::Attempt stats_attempt;
  benchmark_stats::Totals stats_totals;
  hybrid::TransactionObservation hybrid_observation_;
  std::shared_ptr<const hybrid::Rules> hybrid_rules_;
  // Captured once at TxBegin.  An empty rule snapshot in an evaluation window
  // can use the original Lazy path without creating route state per key.
  bool hybrid_route_enabled_ = false;
  void FinishHybridObservation(bool committed, bool complete = true) {
    if (!hybrid_observation_.Active()) return;
    // Ordinary benchmark paths finish the Attempt first. SQL has its own
    // lifetime and must sample the still-active attempt here.
    const auto elapsed = !complete ? 0 : stats_attempt.active
        ? benchmark_stats::NowNs() - stats_attempt.start_ns : stats_attempt.elapsed_ns;
    if (complete && stats_attempt.execution.diagnose)
      hybrid_observation_.RecordExecution(stats_attempt.execution);
    hybrid_observation_.Finish(committed, stats_attempt.stage_ns[benchmark_stats::Execute],
        stats_attempt.stage_ns[benchmark_stats::Commit], stats_attempt.stage_ns[benchmark_stats::Abort],
        complete, complete ? stats_attempt.stage_ns[benchmark_stats::Begin] : 0, elapsed);
  }
  int single_txn=0;
  int distribute_txn=0;
  // SYSTEM_MODE == 4 混合提交模式下，分别记录走 2PC / Lazy 提交的事务个数（用于调试）
  int hybrid_2pc_commit_cnt = 0;
  int hybrid_lazy_commit_cnt = 0;

  // Log count statistics for Coordinator
  int64_t cnt_commit_log = 0;
  int64_t cnt_backup_log = 0;

  void ResetBenchmarkStats() {
    stats_totals = {}; stats_attempt = {};
    tx_begin_time = tx_exe_time = tx_commit_time = tx_abort_time = 0;
    tx_fetch_exe_time = tx_commit_fetch_page_time = 0;
    tx_get_timestamp_time1 = tx_get_timestamp_time2 = 0;
    tx_write_commit_log_time = tx_write_commit_log_time2 = 0;
    tx_write_prepare_log_time = tx_write_backup_log_time = TxWaitAbortLogTime = 0;
    single_txn = distribute_txn = hybrid_2pc_commit_cnt = hybrid_lazy_commit_cnt = 0;
    cnt_commit_log = cnt_backup_log = 0;
  }

  void TxCommitOver();
  void TxAbortOver();

  NewPageLogRecord* GenNewPageLog(table_id_t table_id,
            int request_pages);
  FSMUpdateLogRecord* GenFSMUpdateLog(table_id_t table_id,
                    uint32_t page_id,
                    uint32_t free_space,
                    const std::string& table_name);
  std::vector<LogRecord*> temp_log;// 临时日志存储区
  DataItem* GetDataItemFromPageRO(table_id_t table_id, char* data, Rid rid , RmFileHdr::ptr file_hdr , itemkey_t& item_key);
  DataItem* GetDataItemFromPageRW(table_id_t table_id, char* data, Rid rid , RmFileHdr::ptr file_hdr , itemkey_t& item_key);

  DataItem* GetDataItemFromPage(table_id_t table_id , Rid rid , char *data , RmFileHdr::ptr file_hdr , itemkey_t &pri_key , bool is_w);

  // Rid insert_entry(DataItem *data_item , itemkey_t rid);
  // Rid delete_entry(table_id_t table_id , itemkey_t key);

 private:
  void Abort();
  void ApplyWriteOperation(DataSetItem& item, itemkey_t key, const Rid& rid,
                           Page* page = nullptr, DataItem* disk_item = nullptr);
  void UndoWorkloadUpdates();
  bool ExecuteLazy(bool fail_abort);
  // Old MIX remains available when Hybrid is disabled.  With Hybrid enabled,
  // an empty snapshot and no active collector select the pure-Lazy fast path.
  bool UsesMixRouting() const {
    return SYSTEM_MODE == 4 && (!compute_server->HybridEnabled() || hybrid_route_enabled_);
  }
  bool FetchMvccWrite(size_t index, itemkey_t key, const Rid& rid);
  using FetchTasks = std::vector<std::pair<size_t, Rid>>;
  void Fetch2pcMvccBatch(const FetchTasks& tasks, bool write, bool parallel);
  bool InstallMvcc(DataSetItem&, itemkey_t key, const Rid& rid);
  bool InstallLockedMvcc(DataSetItem&, const Rid&, undo::RowImage& before, Page&, DataItem& disk);
  bool CommitLazy();
  void AbortLazy();
  std::optional<undo::RowImage> PrivateMvcc(table_id_t table,itemkey_t key) const;
  std::optional<mvcc::Snapshot> mvcc_snapshot_;
  bool AdmitLazyUndo();
  bool mvcc_undo_requested_ = false;
  uint64_t mvcc_writes_ = 0;
  // First physical before-image per changed Lazy row. Move the already-read
  // image here at install; persisted undo remains authoritative on cache miss.
  std::vector<undo::RowImage> lazy_before_;
  undo::Ref mvcc_tail_;

  // P5: 2PC / mix-distributed execution and commit.
  struct MvccWrite {
    size_t index;
    Rid rid;
    itemkey_t key;
    table_id_t table;
  };
  bool ShouldFetchVia2PC(table_id_t table, itemkey_t key, const Rid& rid, bool write) const;
  node_id_t MixExecutor(table_id_t table, itemkey_t key, const Rid& rid, bool write);
  bool FlushLazyWrites();
  void RollbackLazyWrites();
  void EnqueueMvccAbort(const mvcc::Context& context);
  bool CheckMvccWriteCandidate(DataSetItem&, const Rid&, itemkey_t key, bool check_status);
  std::vector<MvccWrite> MvccWriteSet(bool changed_only);
  bool MvccWriteChanged(size_t index) const;
  undo::RowId MvccIdentity(table_id_t table, const Rid& rid, itemkey_t key) const;
  mvcc::Context ExportMvccParticipant(node_id_t node);
  std::set<node_id_t> MvccReleaseNodes(const std::vector<MvccWrite>& writes) const;
  std::map<node_id_t, std::vector<twopc_service::ItemID>> MvccItemMap(
      const std::vector<MvccWrite>& writes) const;
  std::map<node_id_t, std::vector<std::pair<table_id_t, Rid>>> MvccPairMap(
      const std::vector<MvccWrite>& writes) const;
  twopc_service::CommitRequest SingleWriteRequest(const std::vector<MvccWrite>& writes,
                                                 const mvcc::Context& context) const;
  LLSN CommitMvccWriter(const mvcc::Context& context);
  std::function<void()> TakeMvccReleaseCompletion(mvcc::State outcome);
  bool Commit2PCMvcc();
  void Abort2PCMvcc();
  std::set<node_id_t> mvcc_exports_;
  std::set<node_id_t> mvcc_changed_writers_;
  bool mvcc_commit_started_ = false;
 public:
  bool mvcc_write_conflict = false;
  bool mvcc_undo_full = false;
  mvcc::Timestamp SnapshotTs() const { CHECK(mvcc_snapshot_); return mvcc_snapshot_->context().snapshot; }
  uint64_t SnapshotLocalId() const {
    CHECK(mvcc_snapshot_);
    return mvcc_snapshot_->context().id.local;
  }
 private:
  std::vector<WriteRecord> workload_undo_;

  
  void Clean();  // Clean data sets after commit/abort

  
 
 private:  
  
  timestamp_t global_timestamp = 0;
  timestamp_t local_timestamp = 0;
  timestamp_t GetTimestampRemote();

  inline Rid GetRidFromIndexCache(table_id_t table_id, itemkey_t key) { return index_cache->Search(table_id, key); }
  inline Rid GetRidFromBLink(table_id_t table_id , itemkey_t key){
    Rid ret = compute_server->get_rid_from_blink(table_id , key);
    // test_blink_concurrency(table_id);
    return ret;
  }

  // 【修复】台账的键必须是 (table_id, itemkey)：smallbank 这类多表负载里不同表的 key 空间重叠
  // （都从 0 开始，accounts/savings/checking 各有 key=5），只按 itemkey 索引会让 table0:key5 与
  // table1:key5 互相覆盖，查出来的 Rid 属于另一张表 -> 解锁定位到错误的页/槽，
  // 于是 assert(*disk_key == item_key) 崩、且补解锁扫尾看到的是别表的元组（timeStamp 不匹配）而漏解锁。
  struct LockLedgerKey {
    table_id_t table_id;
    itemkey_t key;
    bool operator==(const LockLedgerKey& o) const {
      return table_id == o.table_id && key == o.key;
    }
  };
  struct LockLedgerKeyHash {
    size_t operator()(const LockLedgerKey& k) const {
      return std::hash<uint64_t>()((((uint64_t)(uint32_t)k.table_id) << 32) ^ std::hash<uint64_t>()(k.key));
    }
  };

  std::unordered_map<LockLedgerKey, std::vector<size_t>, LockLedgerKeyHash> mvcc_write_aliases_;

  struct MixAccess {
    node_id_t executor;
    undo::Ref installed;
    LLSN install_lsn = 0;
  };
  // Hybrid route decisions come from the immutable Rules snapshot.  This map
  // is only the transaction-local write ledger needed by prepare, commit and
  // rollback to carry Undo/WAL metadata.
  std::unordered_map<LockLedgerKey, MixAccess, LockLedgerKeyHash> mix_access_;
  std::function<bool(table_id_t, itemkey_t, const Rid&, bool)> mix_fetch_policy_;

  // 【修复】加锁时登记 (table_id, 真实 Rid)：提交/回滚的解锁集合以这张台账为准，
  // 避免"台账里持有、但解锁枚举没覆盖到"造成的漏解锁（元组永久锁死 + 等待队列排不空）。
  ALWAYS_INLINE
  void RecordLockedRid(table_id_t table_id, itemkey_t key, const Rid& rid) {
    locked_locks_[LockLedgerKey{table_id, key}] = rid;
  }

  // 【修复】解锁定位：优先用登记过的真实 Rid，查不到才退化成 B-link 反推
  ALWAYS_INLINE
  Rid RidForUnlock(table_id_t table_id, itemkey_t key) {
    benchmark_stats::ExecutionTiming::Scope timing(&stats_attempt.execution, benchmark_stats::ExecutionTiming::Locate);
    auto it = locked_locks_.find(LockLedgerKey{table_id, key});
    if (it != locked_locks_.end()) return it->second;
    return GetRidFromBLink(table_id, key);
  }

  inline page_id_t GetFreePageIDFromFSM(table_id_t table_id , uint32_t min_space_needed){
    return compute_server->search_free_page(table_id , min_space_needed);
  }
  inline void UpdatePageSpaceFromFSM(table_id_t table_id , uint32_t page_id , uint32_t free_space){
    compute_server->update_page_space(table_id , page_id , free_space);
    const table_id_t fsm_table_id = table_id + 20000;
    std::string table_name = global_meta_man->GetTableName(fsm_table_id);
    GenFSMUpdateLog(fsm_table_id, page_id, free_space, table_name);
  }

  void test_blink_concurrency(table_id_t table_id){
      if (table_id == 0){
          static std::atomic<int> cur_group{0};
          int now_cnt = cur_group.fetch_add(1);

          static std::mutex g_mtx;
          static std::vector<itemkey_t> g_inserted_keys;
          static std::unordered_map<itemkey_t , Rid> g_inserted_map;

          int node_id = compute_server->get_node()->get_node_id();
          int begin = node_id * 10000000 + now_cnt * 100 + 300000;
          int end = begin + 100;
          for (int i = begin ; i < end ; i++){
              Rid insert_rid = { .page_no_ = i % 100, .slot_no_ = (i / 100) % 100 };
              compute_server->insert_into_blink(table_id, i, insert_rid);

              {
                  std::lock_guard<std::mutex> lk(g_mtx);
                  g_inserted_keys.push_back(i);
                  g_inserted_map[i] = insert_rid;
              }
              
              auto res = compute_server->get_rid_from_blink(table_id, i);
              assert(res != INDEX_NOT_FOUND);
              assert(res.page_no_ == insert_rid.page_no_);
              assert(res.slot_no_ == insert_rid.slot_no_);
          }

          static thread_local std::mt19937_64 rng(std::random_device{}());
          itemkey_t check_key = 0;
          Rid expect_rid{};
          while (true) {
              std::lock_guard<std::mutex> lk(g_mtx);
              if (g_inserted_keys.empty()) {
                  // 没有可抽样的键，直接跳出（或根据需要继续下一批）
                  break;
              }
              std::uniform_int_distribution<size_t> dist(0, g_inserted_keys.size() - 1);
              check_key = g_inserted_keys[dist(rng)];
              // 修正：不要在内层重新定义 expect_rid；直接赋值到外层
              auto it = g_inserted_map.find(check_key);
              if (it != g_inserted_map.end()){
                  expect_rid = it->second;
                  g_inserted_map.erase(it);
                  break;
              }
          }

          if (check_key == 0){
            return;
          }

          auto res2 = compute_server->get_rid_from_blink(table_id , check_key);
          assert(res2 != INDEX_NOT_FOUND);
          if (check_key >= 300000){
            assert(res2.page_no_ == expect_rid.page_no_);
            assert(res2.slot_no_ == expect_rid.slot_no_);
          }
      }
  }

  bool TxPrepare(prepared_2pc::Requests& requests, bool storage_notification,
                 const std::vector<MvccWrite>& writes, LLSN& home_install);

  bool Tx2PCCommit();

  void Tx2PCCommitAll();
  void Tx2PCCommitLocal();

  void Tx2PCAbortAll();
  void Tx2PCAbortLocal();

  // 返回 read_write_set 中、按 (table_id, page_no, slot_no) 去重后的 index 列表，
  // 用于 commit/abort 阶段避免对同一 tuple 重复 unlock 触发 assert。
  std::vector<size_t> UniqueRWIndices();



  void ReleaseSPage(table_id_t table_id, page_id_t page_id , int type = -1);
  void ReleaseXPage(table_id_t table_id, page_id_t page_id , int type = -1); 

  DataItemPtr GetDataItemFromPageRO(table_id_t table_id, char* data, Rid rid , RmFileHdr *file_hdr , itemkey_t item_key);
  DataItemPtr GetDataItemFromPageRW(table_id_t table_id, char* data, Rid rid, DataItem*& orginal_item , RmFileHdr *file_hdr , itemkey_t item_key);
   

  LLSN GetLLSNFromPageRW(char* data);

 public:
  std::unordered_set<node_id_t> wait_ids;
  std::unordered_set<node_id_t> all_ids;
  // for debug
  std::unordered_set<node_id_t> another_wait_ids;
  bool has_send_read_set = false;

 public:
  tx_id_t tx_id;  // Transaction ID
  t_id_t t_id;  // Thread ID(global)
  t_id_t local_t_id;  // Thread ID(local)
  coro_id_t coro_id;  // Coroutine ID
  batch_id_t epoch_id; // epoch id
  uint64_t start_ts;    // start timestamp
  uint64_t commit_ts;   // commit timestamp

 public:
  // For statistics
  struct timespec tx_start_time;

  std::vector<uint64_t> lock_durations;  // us

  MetaManager* global_meta_man;  // Global metadata manager


  ComputeServer* compute_server;  // Compute server
  
 public:

  TXStatus tx_status;

  // 这个是跑 SmallBank 那些负载用的，SQL 模式不用这个
  std::vector<std::pair<itemkey_t , DataSetItem>> read_only_set;     // 本事务读取过的数据项集合
  std::vector<std::pair<itemkey_t , DataSetItem>> read_write_set;    // 本事务修改的数据项集合
  std::vector<std::pair<itemkey_t , DataSetItem>> insert_set;        // 本事务插入的数据项集合
  std::vector<std::pair<itemkey_t , DataSetItem>> delete_set;        // 本事务删除的页面集合

  // 【修复】本事务加锁过的 tuple：(table_id, item_key) -> Rid 定位台账。
  // 提交/回滚解锁时按它定位元组，保证"解锁的就是加锁时那一把"（B-link 反推可能给出别的槽）。
  // 线程私有（每线程一个 DTX），无锁。
  std::unordered_map<LockLedgerKey, Rid, LockLedgerKeyHash> locked_locks_;

  //-------------------

  // Optional policy injection for the cluster harness. Production uses lazy for every key.
  using MixFetchPolicy = std::function<bool(table_id_t, itemkey_t, const Rid&, bool)>;
  void SetMixFetchPolicy(MixFetchPolicy policy) { mix_fetch_policy_ = std::move(policy); }

  IndexCache* index_cache;
  PageCache* page_cache;

  std::unordered_set<node_id_t> participants; // Participants in 2PC, only use in 2PC
  // 2PC read-only optimization: 只记录有写操作的参与节点。
  // Prepare 阶段只发给写参与者，纯读节点（已在 fetch 阶段释放锁）不参与 2PC。
  std::unordered_set<node_id_t> write_participants;

  ThreadPool* thread_pool;
};


enum class CalvinStages {
  INIT = 0,
  READ,
  WRITE,
  FIN
};

class BenchDTX {
public:
    DTX *dtx;
    batch_id_t bid;
    node_id_t node_id;
    uint64_t seed;
    bool is_partitioned;

    bool volatile lock_ready;
    // for calvin
    CalvinStages stage;
    BenchDTX() {
      dtx = nullptr;
      stage = CalvinStages::INIT;
      lock_ready = false;
    }
    virtual ~BenchDTX() {}
    virtual bool StatCommit() = 0;
    virtual bool TxNeedWait() = 0;
};

/*************************************************************
 ************************************************************
 *********** Implementations of interfaces in DTX ***********
 ************************************************************
 **************************************************************/

ALWAYS_INLINE
void DTX::TxInit(tx_id_t txid) {
  Clean();  // Clean the last transaction states
  tx_id = txid;
  // start_ts = GetTimestampRemote();
}

// Lazy Begin fixes the snapshot separately from the transaction/lock identity.
ALWAYS_INLINE
void DTX::TxBegin(tx_id_t txid) {
    stats_attempt.Start();
    const auto stats_begin = benchmark_stats::NowNs();
    struct timespec start_time, end_time;
    clock_gettime(CLOCK_REALTIME, &start_time);
    
    Clean();  // Clean the last transaction states
    if (compute_server->HybridEnabled()) hybrid_rules_ = compute_server->hybrid_rules_.Snapshot();
    lazy_before_.clear();
    locked_locks_.clear();   // 【修复】清空上个事务的加锁台账
    tx_id = txid;
    struct timespec start_time1, end_time1;
    clock_gettime(CLOCK_REALTIME, &start_time1);
    if (compute_server->UsesMvcc()) {
        mvcc_snapshot_=compute_server->Mvcc().Begin();
        const auto context = mvcc_snapshot_->context();
        // The lock/wait-manager identity must not collide across homes that
        // happen to use the same local id. tx_id stays the logical transaction
        // identity; the low byte of start_ts carries the home node.
        CHECK(context.id.home < 256 && context.id.local < (UINT64_MAX >> 8));
        tx_id = context.id.local;
        start_ts = (context.id.local << 8) | context.id.home;
        CHECK(start_ts != 0 && (start_ts >> 8) == context.id.local &&
              (start_ts & 0xFF) == context.id.home);
    } else start_ts = GetTimestampRemote();
    // 把当前事务时间戳，登记到活跃事务列表里
    compute_server->txn_status()->OnTxnBegin(start_ts);
    if (compute_server->UsesMvcc() && (hybrid_observation_.Reserved() || hybrid::Local().Active()))
      hybrid_observation_.Begin(compute_server->getNodeID(), tx_id, SYSTEM_MODE,
          SYSTEM_MODE == 1 ? "lazy" : compute_server->IsCornusPrepareCommitEnabled() ? "2pc-cornus-opt"
            : compute_server->UsesCornusCommit() ? "2pc-cornus" : "2pc",
          hybrid_rules_ ? hybrid_rules_->version : 0);
    hybrid_route_enabled_ = SYSTEM_MODE == 4 && hybrid_rules_ &&
        (!hybrid_rules_->Empty() || hybrid_observation_.Active());
#ifdef HYBRID_EXECUTION_DIAGNOSTICS
    stats_attempt.execution.diagnose = SYSTEM_MODE == 4 && hybrid_observation_.Active();
#endif
    clock_gettime(CLOCK_REALTIME, &end_time1);
    tx_get_timestamp_time1 += (end_time1.tv_sec - start_time1.tv_sec) + (double)(end_time1.tv_nsec - start_time1.tv_nsec) / 1000000000;

    clock_gettime(CLOCK_REALTIME, &end_time);
    tx_begin_time += (end_time.tv_sec - start_time.tv_sec) + (double)(end_time.tv_nsec - start_time.tv_nsec) / 1000000000;

    stats_attempt.Add(benchmark_stats::Begin, stats_begin);
}

ALWAYS_INLINE
void DTX::AddToReadOnlySet(DataItemPtr item , itemkey_t key) {
  DataSetItem data_set_item(item);
  read_only_set.emplace_back(std::make_pair(key , data_set_item));
}

ALWAYS_INLINE
void DTX::AddToReadWriteSet(DataItemPtr item, itemkey_t key,
                            std::function<void(DataItem&)> update) {
  DataSetItem data_set_item(item);
  data_set_item.update = std::move(update);
  read_write_set.emplace_back(std::make_pair(key , data_set_item));
}

ALWAYS_INLINE
void DTX::AddToInsertSet(DataItemPtr item , itemkey_t key) {
  DataSetItem data_set_item(item);
  insert_set.emplace_back(std::make_pair(key , data_set_item));
}

ALWAYS_INLINE
void DTX::AddToDeleteSet(DataItemPtr item_ptr , itemkey_t key){
  DataSetItem data_set_item(item_ptr);
  delete_set.emplace_back(std::make_pair(key , data_set_item));
}

ALWAYS_INLINE
void DTX::ClearReadOnlySet() {
  read_only_set.clear();
}

ALWAYS_INLINE
void DTX::ClearReadWriteSet() {
  read_write_set.clear();
  mvcc_write_aliases_.clear();
}

ALWAYS_INLINE
void DTX::Clean() {
  // Covers an abandoned observation without calling it a completed transaction.
  FinishHybridObservation(false, false);
  CHECK(!mvcc_snapshot_) << "active MVCC transaction must commit/abort before Clean";
  CHECK(mvcc_exports_.empty()) << "participant contexts must drain before Clean";
  mvcc_undo_requested_ = false;
  mvcc_writes_=0;mvcc_tail_={};mvcc_write_conflict=false;mvcc_undo_full=false;mvcc_commit_started_=false;
  mvcc_changed_writers_.clear();
  hybrid_rules_.reset();
  hybrid_route_enabled_ = false;
  mix_access_.clear();
  mix_fetch_policy_ = {};
  read_only_set.clear();
  read_write_set.clear();
  mvcc_write_aliases_.clear();
  insert_set.clear();
  delete_set.clear();
  tx_status = TXStatus::TX_INIT;
  participants.clear();
  write_participants.clear();

  workload_undo_.clear();
}

ALWAYS_INLINE
void DTX::RemoveLastROItem() { read_only_set.pop_back(); }
