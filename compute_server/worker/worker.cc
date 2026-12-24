// Author: Chunyue Huang
// Copyright (c) 2024

#include "worker.h"
#include "handler.h"
#include <thread>
#include <time.h>

#include <atomic>
#include <array>
#include <random>
#include <cstdio>
#include <fstream>
#include <functional>
#include <memory>
#include <brpc/channel.h>
#include <unistd.h>

#include "compute_server/server.h"
#include "config.h"
#include "dtx/dtx.h"
#include "fiber/fiber.h"
#include "fiber/scheduler.h"
#include "fiber/thread.h"
#include "smallbank/smallbank_db.h"
#include "util/fast_random.h"
#include "storage/storage_service.pb.h"
#include "cache/index_cache.h"

#include "smallbank/smallbank_txn.h"
#include "ycsb/ycsb_db.h"
#include "workload/pps/orders.h"
#include "tpcc/tpcc_txn.h"
#include "oltp/transactions.h"
#include "workload/friend_graph.h"
#include "thread_pool.h"
#include "util/json_config.h"
#include "util/zipfan.h"

#include "sql_executor/analyze/analyze.h"
#include "sql_executor/parser/parser.h"
#include "sql_executor/optimizer/optimizer.h"
#include "sql_executor/portal.h"

using namespace std::placeholders;

// All the functions are executed in each thread
std::mutex mux;

extern std::atomic<uint64_t> tx_id_generator;
extern std::vector<double> lock_durations;
extern std::vector<t_id_t> tid_vec;
extern std::vector<double> attemp_tp_vec;
extern std::vector<double> tp_vec;
extern std::vector<double> ab_rate;
extern std::vector<double> medianlat_vec;
extern std::vector<double> taillat_vec;
extern std::set<double> fetch_all_vec;
extern std::set<double> lock_remote_vec;
extern std::set<double> fetch_from_remote_vec;
extern std::set<double> fetch_from_storage_vec;
extern std::set<double> fetch_from_local_vec;
extern std::set<double> evict_page_vec;
extern std::set<double> total_outputs;
extern double all_time;
extern double  tx_begin_time,tx_exe_time,tx_fetch_exe_time,tx_commit_time,tx_abort_time,tx_update_time,tx_commit_fetch_page_time;
extern double tx_get_timestamp_time1, tx_get_timestamp_time2, tx_write_commit_log_time, tx_write_commit_log_time2, tx_write_prepare_log_time, tx_write_backup_log_time;
extern double TxWaitAbortLogTime;

DEFINE_string(protocol, "baidu_std", "Protocol type");
DEFINE_string(connection_type, "", "Connection type. Available values: single, pooled, short");
DEFINE_int32(timeout_ms, 0x7fffffff, "RPC timeout in milliseconds");
DEFINE_int32(max_retry, 3, "Max retries(not including the first RPC)");
DEFINE_int32(interval_ms, 10, "Milliseconds between consecutive requests");

extern int single_txn, distribute_txn;
extern int hybrid_2pc_commit_count, hybrid_lazy_commit_count;

extern std::vector<uint64_t> total_try_times;
extern std::vector<uint64_t> total_commit_times;

// Changed ALL __thread to thread_local for Boost coroutine compatibility
// __thread is a GCC extension that doesn't work correctly with coroutine stack switching
thread_local uint64_t seed;                        // Thread-global random seed
thread_local FastRandom* random_generator = NULL;  // Per coroutine random generator
thread_local t_id_t thread_gid;
thread_local t_id_t thread_local_id;
thread_local t_id_t thread_num;

std::string bench_name;

thread_local SmallBank* smallbank_client = nullptr;
thread_local TPCC* tpcc_client = nullptr;
thread_local YCSB *ycsb_client = nullptr;

thread_local IndexCache* index_cache;
thread_local PageCache* page_cache;
thread_local MetaManager* meta_man;
thread_local ComputeServer* compute_server;

thread_local SmallBankTxType* smallbank_workgen_arr = nullptr;
thread_local TPCCTxType* tpcc_workgen_arr = nullptr;

thread_local coro_id_t coro_num;
// tagtag

thread_local std::vector<std::vector<ZipFanGen>> zipfan_gens;

// Fixed streams per worker; neither protocol nor thread count changes the seed.
static uint64_t WorkerRandomSeed(const thread_params* params, uint32_t stream,
                                 uint32_t node = 0, uint32_t table = 0) {
  std::seed_seq seeds{0x48434d50u ^ affinity::workload_seed, static_cast<uint32_t>(params->machine_id),
                      static_cast<uint32_t>(params->thread_id), stream, node, table};
  std::array<uint32_t, 2> state;
  seeds.generate(state.begin(), state.end());
  return ((static_cast<uint64_t>(state[0]) << 32) | state[1]) & ((1ULL << 48) - 1);
}

// Identical theta/key mapping across workers, independently owned RNG state.
static void InitZipfGenerators(const thread_params* params, int table_count, double theta) {
  zipfan_gens.clear();
  if (affinity::workload && !(ycsb_client && ycsb_client->fixedWriters())) return;
  zipfan_gens.resize(ComputeNodeCount);
  for (int node = 0; node < ComputeNodeCount; ++node) {
    auto& generators = zipfan_gens[node];
    generators.reserve(table_count);
    for (int table = 0; table < table_count; ++table) {
      const auto key_count = meta_man->GetNodeKeys(table, node).size();
      generators.emplace_back(key_count, theta, WorkerRandomSeed(params, 1, node, table), affinity::FiniteRanks());
    }
  }
}

// Performance measurement (thread granularity)
thread_local struct timespec msr_start, msr_end;

thread_local double* timer;
thread_local uint64_t latency_capacity = 0;
thread_local std::atomic<uint64_t> stat_attempted_tx_total{0}; // Issued transaction number
thread_local std::atomic<uint64_t> stat_committed_tx_total{0};// Committed transaction number
thread_local std::atomic<uint64_t> stat_enter_commit_tx_total{0}; // for group commit

thread_local brpc::Channel* data_channel;
thread_local brpc::Channel* log_channel;
thread_local brpc::Channel* remote_server_channel;

// thread_local DTX *dtx;

// Stat the commit rate
thread_local uint64_t* thread_local_try_times;
thread_local uint64_t* thread_local_commit_times;

// for thread group commit
thread_local bool just_group_commit = false;
thread_local std::vector<Txn_request_info>* txn_request_infos;
thread_local struct timespec last_commit_log_ts;
thread_local TxnLog* thread_txn_log = nullptr;

// thread pool per worker thread
thread_local ThreadPool* thread_pool = nullptr;

// SQL
thread_local Planner::ptr  sql_planner;
thread_local Optimizer::ptr sql_optimizer;
thread_local QlManager::ptr  sql_ql;

void FinalizeStats(double msr_sec , ComputeServer *compute_server) {
  // std::cout << "FinalizeStat\n";
  mux.lock();

  // 统计每个线程自身的一些变量
  double fetch_all = 0;
  double lock_remote = 0;
  double fetch_from_remote = 0;
  double fetch_from_storage = 0;
  double fetch_from_local = 0;
  double evict_page = 0;
  if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 4) {
    fetch_all = compute_server->get_node()->get_fetch_allpage_cnt();
    lock_remote = compute_server->get_node()->get_lock_remote_cnt();
    fetch_from_remote = compute_server->get_node()->get_fetch_from_remote_cnt();
    fetch_from_storage = compute_server->get_node()->get_fetch_from_storage_cnt();
    fetch_from_local = compute_server->get_node()->get_fetch_from_local_cnt();
    evict_page = compute_server->get_node()->get_evict_page_cnt();
  }

  tid_vec.push_back(thread_gid);
  
  fetch_all_vec.emplace(fetch_all);
  lock_remote_vec.emplace(lock_remote);
  fetch_from_remote_vec.emplace(fetch_from_remote);
  fetch_from_storage_vec.emplace(fetch_from_storage);
  fetch_from_local_vec.emplace(fetch_from_local);
  evict_page_vec.emplace(evict_page);
  all_time += msr_sec;

  double attemp_tput = (double)stat_attempted_tx_total / msr_sec;
  double tx_tput = (double)stat_committed_tx_total / msr_sec;
  double abort_rate = (double)(stat_attempted_tx_total - stat_committed_tx_total) / stat_attempted_tx_total;

  {
    uint64_t sort_len = std::min<uint64_t>(stat_committed_tx_total.load(), latency_capacity);
    if (sort_len > 0) {
      std::sort(timer, timer + sort_len);
    }
    double percentile_50 = sort_len > 0 ? timer[sort_len / 2] : 0;
    double percentile_90 = sort_len > 0 ? timer[sort_len * 90 / 100] : 0;
    medianlat_vec.push_back(percentile_50);
    taillat_vec.push_back(percentile_90);
  }


  attemp_tp_vec.push_back(attemp_tput);
  tp_vec.push_back(tx_tput);
  
  ab_rate.push_back(abort_rate);

  for (size_t i = 0; i < total_try_times.size(); i++) {
    total_try_times[i] += thread_local_try_times[i];
    total_commit_times[i] += thread_local_commit_times[i];
  }

  mux.unlock();
}

benchmark_stats::Totals benchmark_node_stats;

void RecordTpLat(double msr_sec, DTX* dtx) {
  mux.lock();
  benchmark_node_stats.Merge(dtx->stats_totals);
  all_time += msr_sec;
  tx_begin_time += dtx->tx_begin_time;
  tx_exe_time += dtx->tx_exe_time;
  tx_fetch_exe_time += dtx->tx_fetch_exe_time;
  tx_commit_fetch_page_time += dtx->tx_commit_fetch_page_time;
  tx_commit_time += dtx->tx_commit_time;
  tx_abort_time += dtx->tx_abort_time;
  tx_get_timestamp_time1 += dtx->tx_get_timestamp_time1;
  tx_get_timestamp_time2 += dtx->tx_get_timestamp_time2;
  tx_write_commit_log_time += dtx->tx_write_commit_log_time;
  tx_write_prepare_log_time += dtx->tx_write_prepare_log_time;
  tx_write_backup_log_time += dtx->tx_write_backup_log_time;
  tx_write_commit_log_time2 += dtx->tx_write_commit_log_time2;
  TxWaitAbortLogTime += dtx->TxWaitAbortLogTime;

  single_txn += dtx->single_txn;
  distribute_txn += dtx->distribute_txn;
  hybrid_2pc_commit_count += dtx->hybrid_2pc_commit_cnt;
  hybrid_lazy_commit_count += dtx->hybrid_lazy_commit_cnt;
  global_commit_log_count += dtx->cnt_commit_log;
  global_backup_log_count += dtx->cnt_backup_log;

  double attemp_tput = (double)stat_attempted_tx_total / msr_sec;
  double tx_tput = (double)stat_committed_tx_total / msr_sec;
  double abort_rate = (double)(stat_attempted_tx_total - stat_committed_tx_total) / stat_attempted_tx_total;

  // assert(dtx != nullptr);
  double fetch_all = 0;
  double lock_remote = 0;
  double fetch_from_remote = 0;
  double fetch_from_storage = 0;
  double fetch_from_local = 0;
  double evict_page = 0;
  if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 4) {
    fetch_all = (double)dtx->compute_server->get_node()->get_fetch_allpage_cnt();
    lock_remote = (double)dtx->compute_server->get_node()->get_lock_remote_cnt();
    fetch_from_remote = (double)dtx->compute_server->get_node()->get_fetch_from_remote_cnt();
    fetch_from_storage = (double)dtx->compute_server->get_node()->get_fetch_from_storage_cnt();
    fetch_from_local = (double)dtx->compute_server->get_node()->get_fetch_from_local_cnt();
    evict_page = (double)dtx->compute_server->get_node()->get_evict_page_cnt();
  }

  {
    uint64_t sort_len = std::min<uint64_t>(stat_committed_tx_total.load(), latency_capacity);
    if (sort_len > 0) {
      std::sort(timer, timer + sort_len);
    }
    double percentile_50 = sort_len > 0 ? timer[sort_len / 2] : 0;
    double percentile_90 = sort_len > 0 ? timer[sort_len * 90 / 100] : 0;
    medianlat_vec.push_back(percentile_50);
    taillat_vec.push_back(percentile_90);
  }


  tid_vec.push_back(thread_gid);
  attemp_tp_vec.push_back(attemp_tput);
  tp_vec.push_back(tx_tput);
  
  ab_rate.push_back(abort_rate);
  fetch_all_vec.emplace(fetch_all);
  lock_remote_vec.emplace(lock_remote);
  fetch_from_remote_vec.emplace(fetch_from_remote);
  fetch_from_storage_vec.emplace(fetch_from_storage);
  fetch_from_local_vec.emplace(fetch_from_local);
  evict_page_vec.emplace(evict_page);

  for (size_t i = 0; i < total_try_times.size(); i++) {
    total_try_times[i] += thread_local_try_times[i];
    total_commit_times[i] += thread_local_commit_times[i];
  }

  mux.unlock();
}

void RunSQL(int sock){
  TxnLog session_log;
  DTX session(meta_man, thread_gid, thread_local_id, -1, index_cache, page_cache,
              compute_server, data_channel, log_channel, remote_server_channel, thread_pool, &session_log);
  Analyze analyze(&session);
  Portal portal(&session);
  bool active = false;
  auto finish = [&](bool commit) {
      CHECK(active);
      bool committed = true;
      if (commit) committed = session.TxCommitSingleSQL();
      else session.TxAbortSQL();
      active = false;
      compute_server->LeaveSqlTransaction();
      if (!committed) throw std::runtime_error("Abort: commit could not install pending writes");
  };

  char buffer[10240];
  for (;;) {
      ssize_t bytes = read(sock, buffer, sizeof(buffer));
      if (bytes <= 0) break;
      std::string command(buffer, bytes);
      std::string response;
      try {
          auto tree = ParseSql(command.c_str());
          const bool ddl = std::dynamic_pointer_cast<ast::CreateTable>(tree) ||
                           std::dynamic_pointer_cast<ast::DropTable>(tree);
          const bool explicit_tx = active;
          if (ddl && active) throw std::logic_error("DDL requires autocommit");
          if (!ddl && !active) {
              compute_server->EnterSqlTransaction();
              session.TxBegin(0);
              active = true;
          }
          auto execute = [&] {
              auto explain = std::dynamic_pointer_cast<ast::Explain>(tree);
              auto query = analyze.do_analyze(explain ? explain->statement : tree);
              auto plan = sql_optimizer->plan_query(query);
              if (explain) {
                  response = Explain(*plan);
                  return run_stat::NORMAL;
              }
              auto stmt = portal.start(plan, &session);
              auto result = portal.run(stmt, sql_ql.get(), &session);
              response = sql_ql->getRes();
              return result;
          };
          if (ddl) {
              const auto create = std::dynamic_pointer_cast<ast::CreateTable>(tree);
              const auto name = create ? create->tab_name :
                  std::static_pointer_cast<ast::DropTable>(tree)->tab_name;
              compute_server->WithSqlDdl(name, [&] { execute(); });
          } else {
              auto result = execute();
              if (result == TXN_BEGIN) {
                  if (explicit_tx) throw std::logic_error("Repeated Begin");
              } else if (result == TXN_ABORT || result == TXN_ROLLBACK) finish(false);
              else if (result == TXN_COMMIT || !explicit_tx) finish(true);
          }
      } catch (const std::exception& error) {
          if (active) finish(false);
          response = dynamic_cast<const LJ::BaseError*>(&error) ? "fail" : error.what();
      }
      size_t sent = 0;
      while (sent < response.size()) {
          auto n = send(sock, response.data() + sent, response.size() - sent, MSG_NOSIGNAL);
          if (n <= 0) break;
          sent += n;
      }
      if (sent != response.size()) break;
  }
  if (active) finish(false);
}

// ===================================================================
// 交互式负载模式 (WORKLOAD_MODE == 5)
//   - 一个连接由独立的 fiber/线程处理
//   - 每行 = 一个完整事务 (类似存储过程)，由若干个操作用 ';' 串起来：
//
//       <op1> ; <op2> ; ... ; <opN>
//
//     每个 op 的格式：
//       <table_id>,<key>,<is_write>[,<write_value>]
//
//     * 读 (is_write=0)：不带 write_value
//     * 写 (is_write=1)：带 write_value
//         - YCSB:      write_value 是字符串，写到 file_0(100 字节)
//                      过短自动以 '\0' 右填充，过长截断
//         - SmallBank: write_value 是浮点数，写到 bal 字段
//
//   - 响应格式 (服务端为整个事务返回一行)：
//       OK: tx=N reads=R writes=W | R(t=0,k=100)=<value> | W(t=0,k=200)
//       ABORT: <reason>
//       ERR: <reason>
//
//   - 控制命令：
//       quit / exit                     断开连接
//
// 当前支持 bench_name = "ycsb" 或 "smallbank":
//   ycsb     -> 1 张表 (table_id=0)，元组 = ycsb_user_table_val
//   smallbank-> 2 张表: 0=savings, 1=checking
// ===================================================================
namespace {

// 去除首尾空白
inline std::string TrimWS(const std::string& s) {
  size_t l = 0;
  size_t r = s.size();
  while (l < r && (s[l] == ' ' || s[l] == '\t' || s[l] == '\r' || s[l] == '\n')) l++;
  while (r > l && (s[r - 1] == ' ' || s[r - 1] == '\t' || s[r - 1] == '\r' || s[r - 1] == '\n')) r--;
  return s.substr(l, r - l);
}

inline void SendLine(int sock, const std::string& msg) {
  std::string line = msg;
  if (line.empty() || line.back() != '\n') line.push_back('\n');
  send(sock, line.c_str(), line.length(), 0);
}

// 一个事务里的单步操作描述
struct InteractiveOp {
  int table_id = 0;
  uint64_t key = 0;
  bool is_write = false;
  std::string write_value;  // 仅当 is_write=true 时有效
  // 服务端运行时回填：用于事务结束统一打印 read 值
  size_t set_idx = 0;       // 对应在 read_only_set / read_write_set 中的索引
};

// 把单个 op 字符串按 ',' 切分；保留 write_value 中的逗号 (4 段时把后面合并)
//   "0,100,0"             -> {tid=0,key=100,is_write=false}
//   "0,100,1,hello,world" -> {tid=0,key=100,is_write=true, value="hello,world"}
bool ParseSingleOp(const std::string& raw, InteractiveOp& op) {
  // 拆出前 3 个 ',' 分隔字段，剩下整段作为 write_value
  std::string s = TrimWS(raw);
  if (s.empty()) return false;
  // 把 tab 视为空格(不动逗号语义)
  std::vector<std::string> parts;
  size_t pos = 0;
  for (int i = 0; i < 3 && pos != std::string::npos; i++) {
    size_t comma = s.find(',', pos);
    if (comma == std::string::npos) {
      parts.push_back(TrimWS(s.substr(pos)));
      pos = std::string::npos;
    } else {
      parts.push_back(TrimWS(s.substr(pos, comma - pos)));
      pos = comma + 1;
    }
  }
  if (parts.size() < 3) return false;
  try {
    op.table_id = std::stoi(parts[0]);
    op.key = std::stoull(parts[1]);
    op.is_write = (std::stoi(parts[2]) != 0);
  } catch (...) {
    return false;
  }
  if (op.is_write) {
    if (pos == std::string::npos) {
      // 写操作必须带 write_value
      return false;
    }
    op.write_value = s.substr(pos);  // 不再 trim，保留用户原始字节
  }
  return true;
}

// 解析一整行(一个事务)：op1 ; op2 ; ... ; opN
bool ParseInteractiveTxn(const std::string& line, std::vector<InteractiveOp>& ops) {
  ops.clear();
  std::string s = line;
  size_t start = 0;
  while (start <= s.size()) {
    size_t semi = s.find(';', start);
    std::string seg = (semi == std::string::npos)
                          ? s.substr(start)
                          : s.substr(start, semi - start);
    if (!TrimWS(seg).empty()) {
      InteractiveOp op;
      if (!ParseSingleOp(seg, op)) return false;
      ops.push_back(std::move(op));
    }
    if (semi == std::string::npos) break;
    start = semi + 1;
  }
  return !ops.empty();
}

// 校验 table_id 对当前 bench 是否合法
inline bool ValidateTableId(const std::string& bench_name, int table_id) {
  if (bench_name == "ycsb") return table_id == 0;
  if (bench_name == "smallbank") return table_id == 0 || table_id == 1;
  return false;
}

// 描述某条元组：读 / 写后渲染为返回字符串(不含 table/key 前缀)
std::string FormatValue(const std::string& bench_name, int table_id, DataItem* item) {
  std::ostringstream oss;
  if (bench_name == "ycsb") {
    auto* val = reinterpret_cast<ycsb_user_table_val*>(item->value);
    oss << "file_0=" << std::string(val->file_0, sizeof(val->file_0));
  } else if (bench_name == "smallbank") {
    if (table_id == 0) {
      auto* val = reinterpret_cast<smallbank_savings_val_t*>(item->value);
      oss << "bal=" << val->bal;
    } else {
      auto* val = reinterpret_cast<smallbank_checking_val_t*>(item->value);
      oss << "bal=" << val->bal;
    }
  }
  return oss.str();
}

// 校验元组 magic
bool CheckMagic(const std::string& bench_name, int table_id, DataItem* item) {
  if (item == nullptr || item->value == nullptr) return false;
  if (bench_name == "ycsb") {
    return reinterpret_cast<ycsb_user_table_val*>(item->value)->magic == ycsb_user_table_magic;
  }
  if (bench_name == "smallbank") {
    if (table_id == 0) {
      return reinterpret_cast<smallbank_savings_val_t*>(item->value)->magic == smallbank_savings_magic;
    }
    return reinterpret_cast<smallbank_checking_val_t*>(item->value)->magic == smallbank_checking_magic;
  }
  return false;
}

// 写路径：用用户提供的 write_value 在拉取到的元组上做 in-place 更新
//   ycsb:      write_value 当作字符串写到 file_0；过短右填充 '\0'，过长截断
//   smallbank: write_value 解析为 float 写到 bal
// 返回值：是否成功(对 smallbank 而言，无效浮点串会失败)
bool ApplyWriteUserValue(const std::string& bench_name, int table_id,
                         DataItem* item, const std::string& write_value) {
  if (bench_name == "ycsb") {
    auto* val = reinterpret_cast<ycsb_user_table_val*>(item->value);
    constexpr size_t kFieldLen = sizeof(val->file_0);
    memset(val->file_0, 0, kFieldLen);
    size_t copy_len = std::min(kFieldLen, write_value.size());
    if (copy_len > 0) memcpy(val->file_0, write_value.data(), copy_len);
    return true;
  }
  if (bench_name == "smallbank") {
    float new_bal = 0.0f;
    try {
      new_bal = std::stof(write_value);
    } catch (...) {
      return false;
    }
    if (table_id == 0) {
      reinterpret_cast<smallbank_savings_val_t*>(item->value)->bal = new_bal;
    } else {
      reinterpret_cast<smallbank_checking_val_t*>(item->value)->bal = new_bal;
    }
    return true;
  }
  return false;
}

// 元组 value_size：用于 std::make_shared<DataItem>(table_id, val_size)
inline int ValueSizeFor(const std::string& bench_name, int table_id) {
  if (bench_name == "ycsb") return (int)sizeof(ycsb_user_table_val);
  if (bench_name == "smallbank") {
    if (table_id == 0) return (int)sizeof(smallbank_savings_val_t);
    return (int)sizeof(smallbank_checking_val_t);
  }
  return 0;
}

}  // namespace

void RunInteractiveBench(int sock, const std::string& bench_name) {
  // bench_name 必须是支持的负载之一
  if (bench_name != "ycsb" && bench_name != "smallbank") {
    SendLine(sock, "FATAL: unsupported bench_name=" + bench_name);
    return;
  }

  // 与 RunSQL 类似：每个连接绑定一个 DTX。该 DTX 的 fiber/coroutine 调度依赖
  // initThread 中初始化的 thread_local 资源，因此调用前必须保证当前线程已 initThread。
  DTX* dtx = new DTX(meta_man,
                     thread_gid,
                     thread_local_id,
                     0,
                     index_cache,
                     page_cache,
                     compute_server,
                     data_channel,
                     log_channel,
                     remote_server_channel,
                     thread_pool,
                     thread_txn_log);


  char buffer[65536];

  while (true) {
    memset(buffer, 0, sizeof(buffer));
    ssize_t valread = read(sock, buffer, sizeof(buffer) - 1);
    if (valread <= 0) {
      break;
    }

    std::string line = TrimWS(std::string(buffer, valread));
    if (line.empty()) {
      SendLine(sock, "ERR: empty command");
      continue;
    }

    std::string cmd_lower = line;
    for (auto& c : cmd_lower) c = (char)std::tolower((unsigned char)c);

    if (cmd_lower == "quit" || cmd_lower == "exit") {
      SendLine(sock, "OK: bye");
      break;
    }

    // ============== 解析整个事务 ==============
    std::vector<InteractiveOp> ops;
    if (!ParseInteractiveTxn(line, ops)) {
      SendLine(sock, "ERR: bad command. usage: "
                     "<tid>,<key>,<is_write>[,<value>][;...] | quit");
      continue;
    }

    // 早期校验 table_id 合法性，避免提交 begin 后再 abort
    bool table_ok = true;
    for (auto& op : ops) {
      if (!ValidateTableId(bench_name, op.table_id)) {
        SendLine(sock, "ERR: invalid table_id=" + std::to_string(op.table_id) +
                          " for bench=" + bench_name);
        table_ok = false;
        break;
      }
    }
    if (!table_ok) continue;

    try {
      // ============== 事务 Begin ==============
      uint64_t iter = ++tx_id_generator;
      dtx->TxBegin(iter);

      // ============== 把所有 op 加到 dtx 的 read/write set ==============
      for (auto& op : ops) {
        int val_size = ValueSizeFor(bench_name, op.table_id);
        auto data_item = std::make_shared<DataItem>((table_id_t)op.table_id, val_size);
        if (op.is_write) {
          dtx->AddToReadWriteSet(data_item, (itemkey_t)op.key);
          op.set_idx = dtx->read_write_set.size() - 1;
        } else {
          dtx->AddToReadOnlySet(data_item, (itemkey_t)op.key);
          op.set_idx = dtx->read_only_set.size() - 1;
        }
      }

      // ============== 执行：拉取所有需要的页 / 元组 ==============
      bool exe_ok = dtx->TxExe(/*fail_abort=*/false);
      if (!exe_ok) {
        dtx->TxAbortWorkLoad();
        SendLine(sock, "ABORT: exec failed (tx=" + std::to_string(iter) + ")");
        continue;
      }

      // ============== 校验每个元组并应用写入 ==============
      bool fatal_err = false;
      std::string err_msg;
      for (auto& op : ops) {
        DataSetItem* item = nullptr;
        if (op.is_write) {
          if (op.set_idx < dtx->read_write_set.size())
            item = &dtx->read_write_set[op.set_idx].second;
        } else {
          if (op.set_idx < dtx->read_only_set.size())
            item = &dtx->read_only_set[op.set_idx].second;
        }
        if (item == nullptr || !item->is_fetched || item->item_ptr == nullptr ||
            item->item_ptr->value == nullptr) {
          err_msg = "key not found table=" + std::to_string(op.table_id) +
                    " key=" + std::to_string(op.key);
          fatal_err = true;
          break;
        }
        if (!CheckMagic(bench_name, op.table_id, item->item_ptr.get())) {
          err_msg = "corrupted tuple table=" + std::to_string(op.table_id) +
                    " key=" + std::to_string(op.key);
          fatal_err = true;
          break;
        }
        if (op.is_write) {
          if (!ApplyWriteUserValue(bench_name, op.table_id, item->item_ptr.get(),
                                   op.write_value)) {
            err_msg = "invalid write_value for table=" +
                      std::to_string(op.table_id) +
                      " key=" + std::to_string(op.key);
            fatal_err = true;
            break;
          }
        }
      }
      if (fatal_err) {
        dtx->TxAbortWorkLoad();
        SendLine(sock, "ABORT: " + err_msg + " (tx=" + std::to_string(iter) + ")");
        continue;
      }

      // ============== 在 commit 之前快照 read 结果 ==============
      // (这样即便 commit 失败也已经构造好返回串；commit 失败时整体 abort 即可)
      std::ostringstream summary;
      int read_cnt = 0, write_cnt = 0;
      for (auto& op : ops) {
        DataSetItem* item = op.is_write
                                ? &dtx->read_write_set[op.set_idx].second
                                : &dtx->read_only_set[op.set_idx].second;
        summary << " | ";
        if (op.is_write) {
          write_cnt++;
          summary << "W(t=" << op.table_id << ",k=" << op.key << ")";
        } else {
          read_cnt++;
          summary << "R(t=" << op.table_id << ",k=" << op.key << ")="
                  << FormatValue(bench_name, op.table_id, item->item_ptr.get());
        }
      }

      // ============== 事务 Commit ==============
      bool commit_ok = dtx->TxCommit();
      if (commit_ok) {
        std::ostringstream resp;
        resp << "OK: tx=" << iter << " reads=" << read_cnt
             << " writes=" << write_cnt << summary.str();
        SendLine(sock, resp.str());
      } else {
        SendLine(sock, "ABORT: commit failed (tx=" + std::to_string(iter) + ")");
      }
    } catch (std::exception& e) {
      if (dtx->tx_status != TXStatus::TX_COMMIT) {
        dtx->TxAbortWorkLoad();
      }
      SendLine(sock, std::string("ERR: ") + e.what());
    }
  }

  delete dtx;
}

// Called only between transactions. Keep the worker, RNG and reuse window alive.
static bool BeginBenchmarkAttempt(DTX* dtx, bool wait_for_window = false) {
  auto& runtime = benchmark_stats::runtime;
  auto try_start = [&] {
    if (runtime.admissions_paused.load(std::memory_order_acquire)) {
      if (wait_for_window) dtx->hybrid_observation_.CancelReservation();
      return false;
    }
    if (wait_for_window && runtime.phase.load() == benchmark_stats::Runtime::Measure) {
      // Wait outside the transaction timer. The outer deadline also wakes
      // workers if optimization fails or the last window is already over.
      const auto admitted = dtx->hybrid_observation_.ReserveUntil(runtime.Deadline());
      const auto started = admitted && runtime.TryStart(stat_attempted_tx_total.load(), ATTEMPTED_NUM, admitted);
      if (admitted && !started) dtx->hybrid_observation_.CancelReservation();
      return started;
    }
    return runtime.TryStart(stat_attempted_tx_total.load(), ATTEMPTED_NUM);
  };
  while (true) {
    if (try_start()) return true;
    if (runtime.admissions_paused.load(std::memory_order_acquire)) {
      while (runtime.admissions_paused.load(std::memory_order_acquire) &&
             runtime.WithinWindow(benchmark_stats::NowNs())) usleep(1000);
      if (!runtime.WithinWindow(benchmark_stats::NowNs())) return false;
      continue;
    }
    if (runtime.phase.load() != benchmark_stats::Runtime::Prewarm) return false;
    runtime.paused.fetch_add(1);
    while (runtime.phase.load() == benchmark_stats::Runtime::Prewarm) usleep(1000);
    dtx->ResetBenchmarkStats();
    affinity::partition_draws = affinity::local_draws = 0;
    affinity::follow = {};
    if (affinity::anchor_reuse_prob > 0) affinity::anchors.ResetCounts();
    stat_attempted_tx_total = 0; stat_committed_tx_total = 0;
    std::fill_n(thread_local_try_times, total_try_times.size(), 0);
    std::fill_n(thread_local_commit_times, total_commit_times.size(), 0);
    // Latency entries are overwritten from index zero; only the new count is read.
    runtime.reset_done.fetch_add(1);
    while (runtime.phase.load() != benchmark_stats::Runtime::Measure) usleep(1000);
    clock_gettime(CLOCK_REALTIME, &msr_start);
  }
}

// Counts refer to generated transaction attempts in the measurement window.
static std::atomic<uint64_t> oltp_local{0}, oltp_business_misses{0}, oltp_checksum{0};
static std::atomic<uint64_t> friend_fallback_draws{0}, friend_fallback_local{0};
static std::atomic<uint64_t> friend_edge_draws{0}, friend_cross_partition{0};
static std::atomic<uint64_t> friend_partition_draws{0}, friend_local_draws{0};
static std::atomic<uint64_t> friend_anchor_draws{0}, friend_anchor_reused{0}, friend_anchor_seen{0};
static std::atomic<uint64_t> oltp_no_writer{0}, oltp_one_writer{0}, oltp_multi_writer{0};

static void RunKeyWorkload(coro_id_t coro_id, oltp::Generator* generator){
  struct timespec tx_end_time;
  bool tx_committed = false;
  DTX* dtx = new DTX(meta_man,
    thread_gid,
    thread_local_id,
    coro_id,
    index_cache,
    page_cache,
    compute_server,
    data_channel,
    log_channel,
    remote_server_channel,
    thread_pool,
    thread_txn_log
  );
  
  clock_gettime(CLOCK_REALTIME, &msr_start);
  uint64_t run_seed = seed;
  IdReuseWindow id_window(seed);
  uint64_t local_attempts = 0, business_misses = 0, checksum = 0;
  std::array<uint64_t,3> writer_counts{};
  std::unique_ptr<ycsb_handoff::Cursor> handoff;
  std::unique_ptr<ycsb_chat::Cursor> chat;
  std::unique_ptr<ycsb_tenant::Cursor> tenant;
  std::unique_ptr<pps::Orders> orders;
  if (!generator && ycsb_client->PPSProducts()) {
    orders = std::make_unique<pps::Orders>(ycsb_client->PPSProducts(), ycsb_client->PPSSeed(),
                                          compute_server->getNodeID(), thread_local_id);
  }
  // Allow deterministic replay of each third of the measured request stream.
  // Count requested operations even if their transaction subsequently aborts.
  std::array<uint64_t, 3> tenant_attempts{}, tenant_checksums{};
  if (!generator && ycsb_client->Tenant()) {
    tenant = std::make_unique<ycsb_tenant::Cursor>(
        *ycsb_client->Tenant(), compute_server->getNodeID(), thread_local_id);
  }
  if (!generator && ycsb_client->Chat()) {
    chat = std::make_unique<ycsb_chat::Cursor>(
        *ycsb_client->Chat(), compute_server->getNodeID(), thread_local_id);
  }
  if (!generator && ycsb_client->Handoff()) {
    handoff = std::make_unique<ycsb_handoff::Cursor>(
        *ycsb_client->Handoff(), compute_server->getNodeID(), thread_local_id);
  }

  const bool wait_for_window = orders && compute_server->HybridEnabled() &&
      !compute_server->HybridSaved() && benchmark_stats::runtime.timed;
  while(true){
    if (!BeginBenchmarkAttempt(dtx, wait_for_window)) {
      break;
    }
    // 每笔事务一个新的全局 id：2PC 身份 (coordinator, incarnation, local_tx_id)
    // 依赖它唯一，coroutine 内复用会让存储端去重与协调者等待对不上。
    uint64_t iter = ++tx_id_generator;
    stat_attempted_tx_total++;

    Txn_request_info txn_meta;
    clock_gettime(CLOCK_REALTIME, &txn_meta.start_time);

    int type = 0;
    if (generator) {
      const auto before = generator->Checksum();
      const auto outcome = generator->Run(*dtx, iter);
      type = outcome.type;
      tx_committed = outcome.committed;
      if (benchmark_stats::runtime.phase.load() == benchmark_stats::Runtime::Measure) {
        local_attempts += outcome.local;
        business_misses += outcome.miss;
        checksum += generator->Checksum() - before;
        ++writer_counts[std::min(2u,outcome.writers)];
      }
    } else if (orders) {
      const bool measured = benchmark_stats::runtime.phase.load() == benchmark_stats::Runtime::Measure;
      const auto product = orders->Next(measured);
      tx_committed = ycsb_client->PPSOrder(product, iter, dtx, /*deduct_stock=*/measured);
    } else if (tenant) {
      const auto& runtime = benchmark_stats::runtime;
      const bool measured = runtime.phase.load() == benchmark_stats::Runtime::Measure;
      const auto keys = tenant->Next(measured);
      if (measured && runtime.timed && ycsb_client->Tenant()->pattern != ycsb_tenant::WritePattern::Random) {
        const auto elapsed = benchmark_stats::NowNs() - runtime.start_ns.load();
        const auto slot = std::min<uint64_t>(2, elapsed * 3 / static_cast<uint64_t>(runtime.run_seconds * 1e9));
        ++tenant_attempts[slot];
        for (auto key : keys) tenant_checksums[slot] = tenant_checksums[slot] * 1000003 + key + 1;
      }
      tx_committed = ycsb_client->YCSB_Multi_RW(&run_seed, iter, dtx, zipfan_gens, id_window, false, &keys);
    } else if (chat) {
      const auto& runtime = benchmark_stats::runtime;
      const bool measuring = runtime.phase.load() == benchmark_stats::Runtime::Measure;
      const auto start = runtime.start_ns.load();
      const auto now = benchmark_stats::NowNs();
      const auto& keys = chat->Next((now >= start ? now-start : 0) / 1000000, measuring);
      tx_committed = ycsb_client->YCSB_Multi_RW(&run_seed, iter, dtx, zipfan_gens, id_window, false, &keys);
      chat->Finish(tx_committed);
    } else if (handoff) {
      const auto& keys = handoff->Next(txn_meta.start_time.tv_sec,
          benchmark_stats::runtime.phase.load() == benchmark_stats::Runtime::Measure);
      tx_committed = ycsb_client->YCSB_Multi_RW(&run_seed, iter, dtx, zipfan_gens, id_window, false, &keys);
      handoff->Finish(tx_committed);
    } else {
      const bool is_partitioned = !affinity::workload && FastRand(&run_seed) % 100 > (LOCAL_TRASACTION_RATE * 100);
      tx_committed = ycsb_client->YCSB_Multi_RW(&run_seed, iter, dtx, zipfan_gens, id_window, is_partitioned);
    }
    thread_local_try_times[type]++;
    if (tx_committed){
      thread_local_commit_times[type]++;
      clock_gettime(CLOCK_REALTIME, &tx_end_time);
      double tx_usec = (tx_end_time.tv_sec - txn_meta.start_time.tv_sec) * 1000000 + (double)(tx_end_time.tv_nsec - txn_meta.start_time.tv_nsec) / 1000;
      uint64_t idx = stat_committed_tx_total.load();
      if (idx < latency_capacity) {
        timer[idx] = tx_usec;
      }
      stat_committed_tx_total++;
    }

    benchmark_stats::runtime.Finish(tx_committed);
    if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4){
      if (Scheduler* s = Scheduler::GetThis()) s->YieldToReadyIfBusy();
    }else {
      assert(false);
    }
  }

  if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4){
    clock_gettime(CLOCK_REALTIME, &msr_end);
    // double msr_usec = (msr_end.tv_sec - msr_start.tv_sec) * 1000000 + (double) (msr_end.tv_nsec - msr_start.tv_nsec) / 1000;
    double msr_sec = (msr_end.tv_sec - msr_start.tv_sec) + (double)(msr_end.tv_nsec - msr_start.tv_nsec) / 1000000000;
    RecordTpLat(msr_sec,dtx);
  }else {
    assert(false);
  }
  if (orders) {
    std::ofstream sample("pps_sample_" + std::to_string(thread_local_id) + ".tsv");
    orders->Write(sample, *ycsb_client);
    sample.close();
    CHECK(sample.good()) << "Cannot write PPS input sample";
  }
  if (tenant) {
    std::ofstream sample("ycsb_tenant_sample_" + std::to_string(thread_local_id) + ".tsv");
    tenant->Write(sample);
    sample.close();
    CHECK(sample.good()) << "Cannot write YCSB tenant sample";
    for (int i = 0; i < 3; ++i) {
      if (tenant_attempts[i])
        std::fprintf(stderr, "TENANT_WINDOW %d %d %llu %llu\n", int(thread_local_id), i,
                     (unsigned long long)tenant_attempts[i], (unsigned long long)tenant_checksums[i]);
    }
  }
  if (chat) {
    const auto suffix = std::to_string(thread_local_id) + ".tsv";
    std::ofstream counts("ycsb_chat_counts_" + suffix), sample("ycsb_chat_sample_" + suffix);
    chat->Write(counts,sample);
    counts.close();
    sample.close();
    CHECK(counts.good() && sample.good()) << "Cannot write chat statistics";
    if (thread_local_id == 0 && compute_server->getNodeID() == 0) {
      std::ofstream groups("ycsb_chat_groups.tsv");
      ycsb_client->Chat()->WriteGroups(groups);
      groups.close();
      CHECK(groups.good()) << "Cannot write chat memberships";
    }
  }
  if (handoff) {
    std::ofstream trace("ycsb_handoff_" + std::to_string(thread_local_id) + ".tsv");
    handoff->Write(trace);
    trace.close();
    CHECK(trace.good()) << "Cannot write YCSB handoff counts";
  }
  if (generator) {
    oltp_local += local_attempts;
    oltp_business_misses += business_misses;
    oltp_checksum += checksum;
    oltp_no_writer += writer_counts[0];
    oltp_one_writer += writer_counts[1];
    oltp_multi_writer += writer_counts[2];
  }
  delete dtx;
}

void RunSmallBank(coro_id_t coro_id) {
  // std::cout << "RunSmallBank\n";

  struct timespec tx_end_time;
  bool tx_committed = false;
  /*
    要完善一下 2PC，这里总结下 2PC 的流程，其实用了 2PC 之后，这个系统就不是一个多写的系统了，更像是一个分布式数据库
    单个事务可能由多个主节点一起完成：
    1. 和其它模式一样，先获取到这个事务的全部将要读写的页面集合
    2. 根据 get_node_id_by_page_id，确定数据所在的节点 ID，加入到 participants 集合
    3. 如果是远程节点，调用 Get_2pc_Remote_page，让远程把页面传过来，然后我做完任务之后，再把页面传回去更新
  */
  DTX* dtx = new DTX(meta_man,
                     thread_gid,
                     thread_local_id,
                     coro_id,
                     index_cache,
                     page_cache,
                     compute_server,
                     data_channel,
                     log_channel,
                     remote_server_channel,
                     thread_pool,
                     thread_txn_log
    );
    
  clock_gettime(CLOCK_REALTIME, &msr_start);
  uint64_t run_seed = seed;
  IdReuseWindow id_window(seed);

  SmallBankDTX* bench_dtx = new SmallBankDTX();
  bench_dtx->dtx = dtx;
  std::unique_ptr<smallbank_payment::Cursor> payments;
  if (smallbank_client->payments) {
    payments = std::make_unique<smallbank_payment::Cursor>(
        *smallbank_client->payments, compute_server->getNodeID(), thread_local_id);
  }

  while (true) {
    // 如果本节点已经完成了全部的事务，那就退出
    if (!BeginBenchmarkAttempt(dtx)) {
      break;
    }

    const bool is_partitioned = !payments && !affinity::workload && FastRand(&run_seed) % 100 > (LOCAL_TRASACTION_RATE * 100);
    SmallBankTxType tx_type = payments ? SmallBankTxType::kSendPayment
                                       : smallbank_workgen_arr[FastRand(&run_seed) % 100];

    uint64_t iter = ++tx_id_generator;  // Global atomic transaction id
    stat_attempted_tx_total++;
    
    Txn_request_info txn_meta;
    clock_gettime(CLOCK_REALTIME, &txn_meta.start_time);
    // tx_type = SmallBankTxType::kBalance;
    switch (tx_type) {
      case SmallBankTxType::kAmalgamate: {
          thread_local_try_times[uint64_t(tx_type)]++;
          if (smallbank_client->use_zipfian == 1){
            tx_committed = bench_dtx->TxAmalgamate(smallbank_client, &run_seed, iter, dtx, is_partitioned , &zipfan_gens, &id_window);
          }else if (smallbank_client->use_zipfian == 0){
            tx_committed = bench_dtx->TxAmalgamate(smallbank_client, &run_seed, iter, dtx, is_partitioned , nullptr, &id_window);
          }else {
            assert(false);
          }
          
          if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
        break;
      }
      case SmallBankTxType::kBalance: {
          thread_local_try_times[uint64_t(tx_type)]++;
          if (smallbank_client->use_zipfian == 1){
            tx_committed = bench_dtx->TxBalance(smallbank_client, &run_seed, iter, dtx,is_partitioned , &zipfan_gens, &id_window);
          }else {
            tx_committed = bench_dtx->TxBalance(smallbank_client, &run_seed, iter, dtx,is_partitioned , nullptr, &id_window);
          }
          if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
        break;
      }
      case SmallBankTxType::kDepositChecking: {
          thread_local_try_times[uint64_t(tx_type)]++;
          if (smallbank_client->use_zipfian == 1){
            tx_committed = bench_dtx->TxDepositChecking(smallbank_client, &run_seed, iter, dtx,is_partitioned , &zipfan_gens, &id_window);
          }else {
            tx_committed = bench_dtx->TxDepositChecking(smallbank_client, &run_seed, iter, dtx,is_partitioned , nullptr, &id_window);
          }
          if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
        break;
      }
      case SmallBankTxType::kSendPayment: {
          thread_local_try_times[uint64_t(tx_type)]++;
          if (payments) {
            const auto pair = payments->Next(
                benchmark_stats::runtime.phase.load() == benchmark_stats::Runtime::Measure);
            tx_committed = bench_dtx->TxSendPayment(smallbank_client, &run_seed, iter, dtx, false,
                                                    nullptr, nullptr, &pair);
          } else if (smallbank_client->use_zipfian == 1){
            tx_committed = bench_dtx->TxSendPayment(smallbank_client, &run_seed, iter, dtx,is_partitioned , &zipfan_gens, &id_window);
          }else {
            tx_committed = bench_dtx->TxSendPayment(smallbank_client, &run_seed, iter, dtx,is_partitioned , nullptr, &id_window);
          }
          if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
        break;
      }
      case SmallBankTxType::kTransactSaving: {
          thread_local_try_times[uint64_t(tx_type)]++;
          if (smallbank_client->use_zipfian == 1){
            tx_committed = bench_dtx->TxTransactSaving(smallbank_client, &run_seed, iter, dtx,is_partitioned , &zipfan_gens, &id_window);
          }else {
            tx_committed = bench_dtx->TxTransactSaving(smallbank_client, &run_seed, iter, dtx,is_partitioned , nullptr, &id_window);
          }
          if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
        break;
      }
      case SmallBankTxType::kWriteCheck: {
          thread_local_try_times[uint64_t(tx_type)]++;
          if (smallbank_client->use_zipfian == 1){
            tx_committed = bench_dtx->TxWriteCheck(smallbank_client, &run_seed, iter, dtx,is_partitioned , &zipfan_gens, &id_window);
          }else {
            tx_committed = bench_dtx->TxWriteCheck(smallbank_client, &run_seed, iter, dtx,is_partitioned , nullptr, &id_window);
          }
          
          if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
        break;
      }
      default:
        printf("Unexpected transaction type %d\n", static_cast<int>(tx_type));
        abort();
    }
    /********************************** Stat begin *****************************************/
    if (tx_committed) {
      clock_gettime(CLOCK_REALTIME, &tx_end_time);
      double tx_usec = (tx_end_time.tv_sec - txn_meta.start_time.tv_sec) * 1000000 + (double)(tx_end_time.tv_nsec - txn_meta.start_time.tv_nsec) / 1000;
      uint64_t idx = stat_committed_tx_total.load();
      if (idx < latency_capacity) {
        timer[idx] = tx_usec;
      }
      stat_committed_tx_total++;
    }
    /********************************** Stat end *****************************************/
    benchmark_stats::runtime.Finish(tx_committed);
    if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4){
      if (Scheduler* s = Scheduler::GetThis()) s->YieldToReadyIfBusy();
    }else {
      assert(false);
    }
  }
  clock_gettime(CLOCK_REALTIME, &msr_end);
  // double msr_usec = (msr_end.tv_sec - msr_start.tv_sec) * 1000000 + (double) (msr_end.tv_nsec - msr_start.tv_nsec) / 1000;
  double msr_sec = (msr_end.tv_sec - msr_start.tv_sec) + (double)(msr_end.tv_nsec - msr_start.tv_nsec) / 1000000000;
  RecordTpLat(msr_sec, dtx);
  if (payments) {
    std::ofstream sample("smallbank_payment_sample_" + std::to_string(thread_local_id) + ".tsv");
    payments->Write(sample);
    sample.close();
    CHECK(sample.good()) << "Cannot write SmallBank payment samples";
  }
  delete bench_dtx;
}

void RunTPCC(coro_id_t coro_id) {
    // Each coroutine has a dtx: Each coroutine is a coordinator
    DTX* dtx = new DTX(meta_man,
                       thread_gid,
                       thread_local_id,
                       coro_id,
                       index_cache,
                       page_cache,
                       compute_server,
                       data_channel,
                       log_channel,
                       remote_server_channel,
                       thread_pool,
                       thread_txn_log);
    struct timespec tx_end_time;
    bool tx_committed = false;

    // Running transactions
    uint64_t start_attempt_cnt = stat_attempted_tx_total;
    uint64_t start_commit_cnt = stat_committed_tx_total;
    clock_gettime(CLOCK_REALTIME, &msr_start);
    uint64_t run_seed = seed;

    while (true) {
        if (!BeginBenchmarkAttempt(dtx)) break;
        // 是否是跨分区事务
        const bool warehouse_owners = tpcc_client->UseWarehouseOwners(compute_server);
        bool is_partitioned = false;
        if (!affinity::workload) {
            const auto draw = FastRand(&run_seed) % 100;
            is_partitioned = warehouse_owners ? draw < LOCAL_TRASACTION_RATE * 100
                                              : draw > LOCAL_TRASACTION_RATE * 100;
        }
        TPCCTxType tx_type;
        /*
          对于 TPCC 来说，如果是本分区内的事务，那所有的事务都能做，因此随机选个就行
          但是，只有 NewOrder 和 Payment 涉及到跨仓库的东东
        */
        if (warehouse_owners || !is_partitioned) {
            tx_type = tpcc_workgen_arr[FastRand(&run_seed) % 100];
        } else {
            tx_type = tpcc_workgen_arr[100 - FastRand(&run_seed) % 88];
        }
        uint64_t iter = ++tx_id_generator;  // Global atomic transaction id
        stat_attempted_tx_total++;

        Txn_request_info txn_meta;
        clock_gettime(CLOCK_REALTIME, &txn_meta.start_time);

        switch (tx_type) {
            case TPCCTxType::kDelivery: {
                thread_local_try_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "] [Delivery] thread id: " << thread_gid << " coro id: " << coro_id;
                tx_committed = TxDelivery(tpcc_client, random_generator, iter, dtx, !warehouse_owners || is_partitioned);
                if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "]>>>>>>>>>>>>>>>>>>>>>> coro " << coro_id << " commit? " << tx_committed;
            } break;
            case TPCCTxType::kNewOrder: {
                thread_local_try_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "] [NewOrder] thread id: " << thread_gid << " coro id: " << coro_id;
                tx_committed = TxNewOrder(tpcc_client, random_generator, iter, dtx, is_partitioned);
                if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "]>>>>>>>>>>>>>>>>>>>>>> coro " << coro_id << " commit? " << tx_committed;
            } break;
            case TPCCTxType::kOrderStatus: {
                thread_local_try_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "] [OrderStatus] thread id: " << thread_gid << " coro id: " << coro_id;
                tx_committed = TxOrderStatus(tpcc_client, random_generator, iter, dtx, !warehouse_owners || is_partitioned);
                if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "]>>>>>>>>>>>>>>>>>>>>>> coro " << coro_id << " commit? " << tx_committed;
            } break;
            case TPCCTxType::kPayment: {
                thread_local_try_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "] [Payment] thread id: " << thread_gid << " coro id: " << coro_id;
                tx_committed = TxPayment(tpcc_client, random_generator, iter, dtx,is_partitioned);
                if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "]>>>>>>>>>>>>>>>>>>>>>> coro " << coro_id << " commit? " << tx_committed;
            } break;
            case TPCCTxType::kStockLevel: {
                thread_local_try_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "] [StockLevel] thread id: " << thread_gid << " coro id: " << coro_id;
                tx_committed = TxStockLevel(tpcc_client, random_generator, iter, dtx, !warehouse_owners || is_partitioned);
                if (tx_committed) thread_local_commit_times[uint64_t(tx_type)]++;
                // RDMA_LOG(DBG) << "Tx[" << iter << "]>>>>>>>>>>>>>>>>>>>>>> coro " << coro_id << " commit? " << tx_committed;
            } break;
            default: 
                printf("Unexpected transaction type %d\n", static_cast<int>(tx_type));
                abort();
        }
        /********************************** Stat begin *****************************************/
        // Stat after one transaction finishes
        if (tx_committed) {
          clock_gettime(CLOCK_REALTIME, &tx_end_time);
          double tx_usec = (tx_end_time.tv_sec - txn_meta.start_time.tv_sec) * 1000000 + (double)(tx_end_time.tv_nsec - txn_meta.start_time.tv_nsec) / 1000;
          uint64_t idx = stat_committed_tx_total.load();
          if (idx < latency_capacity) {
            timer[idx] = tx_usec;
          }
          stat_committed_tx_total++;
        }
        /********************************** Stat end *****************************************/
        benchmark_stats::runtime.Finish(tx_committed);
        if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4){
          if (Scheduler* s = Scheduler::GetThis()) s->YieldToReadyIfBusy();
        }else {
          assert(false);
        }
    }
    if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4){

  }else{
    assert(false);
  }
    clock_gettime(CLOCK_REALTIME, &msr_end);
    // double msr_usec = (msr_end.tv_sec - msr_start.tv_sec) * 1000000 + (double) (msr_end.tv_nsec - msr_start.tv_nsec) / 1000;
    double msr_sec = (msr_end.tv_sec - msr_start.tv_sec) + (double)(msr_end.tv_nsec - msr_start.tv_nsec) / 1000000000;
    RecordTpLat(msr_sec,dtx);
    delete dtx;
}

// 初始化 thread_local 的一些变量
void initThread(thread_params* params,
              SmallBank* smallbank_cli,
              TPCC* tpcc_cli,
              YCSB *ycsb_cli){
    static std::atomic<int> cnt{1};
    int thread_id_logic = cnt++;
    bench_name = params->bench_name;
    std::string config_filepath = "../../config/" + bench_name + "_config.json";
    double smallbank_zipf_theta = 0.50;
  
  
    // 根据 bench 类型，生成长度 100 的事务类型概率数组，随机抽事务类型
    if (bench_name == "smallbank") { 
      auto json_config = JsonConfig::load_file(config_filepath);
      auto conf = json_config.get(bench_name);
      ATTEMPTED_NUM = conf.get("attempted_num").get_uint64();
      if (!smallbank_cli->payments) smallbank_zipf_theta = conf.get("zipf_theta").get_double(0.50);
      assert(affinity::FiniteRanks() || smallbank_zipf_theta == -1.0 || (smallbank_zipf_theta >= 0.0 && smallbank_zipf_theta < 1.0) || smallbank_zipf_theta >= 40.0);
      assert(ATTEMPTED_NUM > 0);
      smallbank_client = smallbank_cli;
      smallbank_workgen_arr = smallbank_client->payments ? nullptr : smallbank_client->CreateWorkgenArray(WR_TXN_RATE);
      thread_local_try_times = new uint64_t[SmallBank_TX_TYPES]();
      thread_local_commit_times = new uint64_t[SmallBank_TX_TYPES]();
    } else if(bench_name == "tpcc") { // TPCC benchmark
      auto json_config = JsonConfig::load_file(config_filepath);
      auto conf = json_config.get(bench_name);
      ATTEMPTED_NUM = conf.get("attempted_num").get_uint64();
      assert(ATTEMPTED_NUM > 0);
      tpcc_client = tpcc_cli;
      tpcc_workgen_arr = tpcc_client->CreateWorkgenArray(WR_TXN_RATE);
      thread_local_try_times = new uint64_t[TPCC_TX_TYPES]();
      thread_local_commit_times = new uint64_t[TPCC_TX_TYPES]();
    } else if (bench_name == "ycsb"){
      auto json_config = JsonConfig::load_file(config_filepath);
      auto conf = json_config.get(bench_name);
      ATTEMPTED_NUM = conf.get("attempted_num").get_uint64();
      assert(ATTEMPTED_NUM > 0);
      ycsb_client = ycsb_cli;
      thread_local_try_times = new uint64_t[YCSB_TX_TYPES]();
      thread_local_commit_times = new uint64_t[YCSB_TX_TYPES]();
    } else {
      // SQL 模式会走到这里，啥都不做就行了
    }

    thread_gid = thread_id_logic;
    thread_local_id = params->thread_id;
    thread_num = params->thread_num_per_machine;
    meta_man = params->global_meta_man;
    index_cache = params->index_cache;
    page_cache = params->page_cache;
    compute_server = params->compute_server;
    if (bench_name == "ycsb" || bench_name == "smallbank") seed = WorkerRandomSeed(params, 0);


    sql_planner = std::make_shared<Planner>(compute_server);
    sql_optimizer = std::make_shared<Optimizer>(compute_server , sql_planner);
    sql_ql = std::make_shared<QlManager>(compute_server);

    /*
        如果直接用 Zipfian，那页面访问会集中在部分页面，且这部分页面会集中在某个分区内
        这样就导致所有的节点都在时间片 0 才会做一大堆事情，需要把分区和 ZipFian 结合在一起
        目前的想法是，就用 ZipFian 生成 0~单个分区大小的随机数，然后随机数再根据是否跨分区的策略，得到一个真正要去访问的页面
    */
    if (WORKLOAD_MODE == 0){
      if (!smallbank_client->payments && smallbank_client->use_zipfian == 1) InitZipfGenerators(params, 2, smallbank_zipf_theta);
    }else if (WORKLOAD_MODE == 2){
      if (!ycsb_client->Tenant() && ycsb_client->usesZipfian()) InitZipfGenerators(params, 1, ycsb_client->getZipfTheta());
    }else if (WORKLOAD_MODE == 1){
      // TPCC 不走 initThread
      assert(false);
    }else if (WORKLOAD_MODE == 4){
      // 不考虑
    }else {
      assert(false);
    }
    
    
    data_channel = new brpc::Channel();
    log_channel = new brpc::Channel();
    remote_server_channel = new brpc::Channel();

    // Init Brpc channel
    brpc::ChannelOptions options;
    // brpc::Channel channel;
    SET_BRPC_RDMA_OPTION(options, use_rdma);
    options.protocol = FLAGS_protocol;
    options.connection_type = FLAGS_connection_type;
    options.timeout_ms = FLAGS_timeout_ms;
    options.max_retry = FLAGS_max_retry;

    std::string storage_node = meta_man->remote_storage_nodes[0].ip + ":" + std::to_string(meta_man->remote_storage_nodes[0].port);
    if(data_channel->Init(storage_node.c_str(), &options) != 0) {
        LOG(FATAL) << "Fail to initialize channel";
    }
    if(log_channel->Init(storage_node.c_str(), &options) != 0) {
        LOG(FATAL) << "Fail to initialize channel";
    }
    std::string remote_server_node = meta_man->remote_server_nodes[0].ip + ":" + std::to_string(meta_man->remote_server_nodes[0].port);
    if(remote_server_channel->Init(remote_server_node.c_str(), &options) != 0) {
        LOG(FATAL) << "Fail to initialize channel";
    }

    latency_capacity = benchmark_stats::runtime.timed ? 100000 : ATTEMPTED_NUM + 50;
    timer = new double[latency_capacity]();
}

void run_thread(thread_params* params,
                SmallBank* smallbank_cli,
                TPCC* tpcc_cli ,
                YCSB *ycsb_cli) {
  bench_name = params->bench_name;
  std::string config_filepath = "../../config/" + bench_name + "_config.json";
  double smallbank_zipf_theta = 0.50;
  // std::cout << "running threads\n";

  auto json_config = JsonConfig::load_file(config_filepath);
  auto conf = json_config.get(bench_name);
  ATTEMPTED_NUM = conf.get("attempted_num").get_uint64();


  // 根据 bench 类型，生成长度 100 的事务类型概率数组，随机抽事务类型
  if (bench_name == "smallbank") { 
    smallbank_client = smallbank_cli;
    if (!smallbank_cli->payments) smallbank_zipf_theta = conf.get("zipf_theta").get_double(0.50);
    assert(affinity::FiniteRanks() || smallbank_zipf_theta == -1.0 || (smallbank_zipf_theta >= 0.0 && smallbank_zipf_theta < 1.0) || smallbank_zipf_theta >= 40.0);
    smallbank_workgen_arr = smallbank_client->payments ? nullptr : smallbank_client->CreateWorkgenArray(WR_TXN_RATE);
    thread_local_try_times = new uint64_t[SmallBank_TX_TYPES]();
    thread_local_commit_times = new uint64_t[SmallBank_TX_TYPES]();
  } else if(bench_name == "tpcc") { // TPCC benchmark
    tpcc_client = tpcc_cli;
    tpcc_workgen_arr = tpcc_client->CreateWorkgenArray(WR_TXN_RATE);
    thread_local_try_times = new uint64_t[TPCC_TX_TYPES]();
    thread_local_commit_times = new uint64_t[TPCC_TX_TYPES]();
  } else if (bench_name == "ycsb"){
    ycsb_client = ycsb_cli;
    thread_local_try_times = new uint64_t[YCSB_TX_TYPES]();
    thread_local_commit_times = new uint64_t[YCSB_TX_TYPES]();
  }else {
    if (!oltp::Enabled(bench_name)) LOG(FATAL) << "Unsupported benchmark: " << bench_name;
    const auto count = oltp::Types(bench_name).size();
    thread_local_try_times = new uint64_t[count]();
    thread_local_commit_times = new uint64_t[count]();
  }

  if (PARALLEL_PAGE_FETCH != 0) {
    thread_pool = new ThreadPool(ThreadPoolSizePerWorker, params->thread_id);
  } else {
    thread_pool = nullptr;
  }

  thread_gid = params->thread_global_id;
  thread_local_id = params->thread_id;
  thread_num = params->thread_num_per_machine;
  meta_man = params->global_meta_man;
  index_cache = params->index_cache;
  page_cache = params->page_cache;
  compute_server = params->compute_server;

  coro_num = (coro_id_t)params->coro_num;
  // Init coroutines
  if(SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4) coro_num = 1;// 0-5只使用一个协程

  latency_capacity = benchmark_stats::runtime.timed ? 100000 : ATTEMPTED_NUM + 50;
  timer = new double[latency_capacity]();
  
  // Init coroutine random gens specialized for TPCC benchmark
  random_generator = new FastRandom[coro_num];

  // Guarantee that each thread has a global different initial seed
  seed = (bench_name == "ycsb" || bench_name == "smallbank" || oltp::Enabled(bench_name))
      ? WorkerRandomSeed(params, 0) : 0xdeadbeef + thread_gid;
  if (affinity::workload) affinity::locality_seed = WorkerRandomSeed(params, 3);
  if (affinity::anchor_reuse_prob > 0)
      affinity::anchors = affinity::AnchorHistory{IdReuseWindow(WorkerRandomSeed(params, 2))};
  {
    // 协程调度已迁到 Scheduler + Fiber：这里只保留随机数种子初始化。
    // coro_num 恒为 1（每线程一个 fiber），coro_id 恒为 0。
    for (coro_id_t coro_i = 0; coro_i < coro_num; coro_i++) {
      uint64_t coro_seed = static_cast<uint64_t>((static_cast<uint64_t>(thread_gid) << 32) | static_cast<uint64_t>(coro_i));
      random_generator[coro_i].SetSeed(coro_seed);
    }
  }

  std::unique_ptr<oltp::Generator> generator;
  if (oltp::Enabled(bench_name)) {
    generator = std::make_unique<oltp::Generator>(bench_name, conf, meta_man, compute_server, seed);
  } else if (bench_name == "smallbank"){
    if (!smallbank_client->payments && smallbank_client->use_zipfian == 1) InitZipfGenerators(params, 2, smallbank_zipf_theta);
  }else if (bench_name == "tpcc"){
    // TODO
  }else if (bench_name == "ycsb"){
    if (!ycsb_client->Tenant() && ycsb_client->usesZipfian()) InitZipfGenerators(params, 1, ycsb_client->getZipfTheta());
  }else {
    assert(false);
  }
  data_channel = new brpc::Channel();
  log_channel = new brpc::Channel();
  remote_server_channel = new brpc::Channel();

  // Init Brpc channel
  brpc::ChannelOptions options;
  // brpc::Channel channel;
  SET_BRPC_RDMA_OPTION(options, use_rdma);
  options.protocol = FLAGS_protocol;
  options.connection_type = FLAGS_connection_type;
  options.timeout_ms = FLAGS_timeout_ms;
  options.max_retry = FLAGS_max_retry;
  
  std::string storage_node = meta_man->remote_storage_nodes[0].ip + ":" + std::to_string(meta_man->remote_storage_nodes[0].port);
  if(data_channel->Init(storage_node.c_str(), &options) != 0) {
      LOG(FATAL) << "Fail to initialize channel";
  }
  if(log_channel->Init(storage_node.c_str(), &options) != 0) {
      LOG(FATAL) << "Fail to initialize channel";
  }
  std::string remote_server_node = meta_man->remote_server_nodes[0].ip + ":" + std::to_string(meta_man->remote_server_nodes[0].port);
  if(remote_server_channel->Init(remote_server_node.c_str(), &options) != 0) {
      LOG(FATAL) << "Fail to initialize channel";
  }

  
  benchmark_stats::runtime.ready.fetch_add(1);
  while (benchmark_stats::runtime.start_ns.load() == 0) usleep(1000);

  if (SYSTEM_MODE == 0 || SYSTEM_MODE == 1 || SYSTEM_MODE == 2 || SYSTEM_MODE == 3 || SYSTEM_MODE == 4) {
      // // Link all coroutines via pointers in a loop manner

      // 本线程的 fiber 直接跑完整轮负载（1 fiber/线程）
      if (bench_name == "smallbank") {
        RunSmallBank(0);
      } else if (bench_name == "tpcc") {
        RunTPCC(0);
      } else if (bench_name == "ycsb" || generator) {
        RunKeyWorkload(0, generator.get());
      } else {
        LOG(FATAL) << "Unsupported benchmark: " << bench_name;
      }
      if (affinity::local_ratio >= 0) {
        friend_partition_draws += affinity::partition_draws;
        friend_local_draws += affinity::local_draws;
        friend_fallback_draws += affinity::follow.fallbacks;
        friend_fallback_local += affinity::follow.local;
        friend_edge_draws += affinity::follow.friends;
        friend_cross_partition += affinity::follow.cross_partition;
      }
      if (affinity::anchor_reuse_prob > 0) {
        friend_anchor_draws += affinity::anchors.draws;
        friend_anchor_reused += affinity::anchors.reused;
        friend_anchor_seen += affinity::anchors.seen;
      }
      // Wait for all coroutines to finish
      // Clean
      delete[] timer;
      if (smallbank_workgen_arr) delete[] smallbank_workgen_arr;
      if (random_generator) delete[] random_generator;
      delete[] thread_local_try_times;
      delete[] thread_local_commit_times;
  }else {
    assert(false);
  }
}
