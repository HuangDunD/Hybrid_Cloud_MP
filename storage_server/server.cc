#include "oltp/catalog.h"
#include "common/fatal_checks.h"
// Author: Huang Chunyue 
// Copyright (c) 2024

#include "server.h"
#include "oltp/load.h"
#include "common/rpc_transport.h"

#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/file.h>
#include <chrono>

#include <thread>
#include <filesystem>
#include <butil/logging.h>

#include "util/json_config.h"
#include "util/bitmap.h"
#include "storage/sm_manager.h"

// 检查给定的若干张表的数据文件是否已生成且数据页数量正确。
// expected_pages[i] == -1 表示不校验确切页数，仅要求 num_pages_ > 1（至少装载过数据）。
// 同时要求每张表对应的 _bl 文件存在。
static bool data_files_already_built(RmManager* rm_manager,
                                     const std::vector<std::string>& tables,
                                     const std::vector<int>& expected_pages,
                                     const std::vector<int>& expected_record_sizes = {}) {
  auto* dm = rm_manager->get_diskmanager();
  for (size_t i = 0; i < tables.size(); ++i) {
    const std::string& name = tables[i];
    if (!dm->is_file(name)) {
      std::cout << "[storage] data file missing: " << name << ", will regenerate\n";
      return false;
    }
    if (!dm->is_file(name + "_bl")) {
      std::cout << "[storage] index file missing: " << name + "_bl" << ", will regenerate\n";
      return false;
    }
    auto fh = rm_manager->open_file(name);
    int actual = (int)fh->get_file_hdr().num_pages_;
    int actual_rs = (int)fh->get_file_hdr().record_size_;
    rm_manager->close_file(fh.get());
    if (expected_pages[i] >= 0) {
      if (actual != expected_pages[i]) {
        std::cout << "[storage] page count mismatch on " << name
                  << ": actual=" << actual << " expected=" << expected_pages[i]
                  << ", will regenerate\n";
        return false;
      }
    } else {
      if (actual <= 1) {
        std::cout << "[storage] page count too small on " << name
                  << ": actual=" << actual << ", will regenerate\n";
        return false;
      }
    }
    if (i < expected_record_sizes.size() && expected_record_sizes[i] >= 0) {
      if (actual_rs != expected_record_sizes[i]) {
        std::cout << "[storage] record_size mismatch on " << name
                  << ": actual=" << actual_rs << " expected=" << expected_record_sizes[i]
                  << " (DataItem layout changed?), will regenerate\n";
        return false;
      }
    }
  }
  return true;
}

void LoadData(node_id_t machine_id,
                      node_id_t machine_num,  // number of memory nodes
                      std::string& workload,
                      RmManager* rm_manager, const JsonConfig& compute_config, bool recovering,
                      std::unordered_map<table_id_t, std::string>& replay_tables) {
  std::cout << "Begin Init Data...\n";
  // 读取存储节点配置中的 random_generate 选项
  bool random_generate = false;
  {
    std::string storage_config_path = "../../config/storage_node_config.json";
    auto storage_cfg = JsonConfig::load_file(storage_config_path);
    auto local_node_cfg = storage_cfg.get("local_storage_node");
    random_generate = (bool)local_node_cfg.get("random_generate").get_bool();
  }

  const auto config = JsonConfig::load_file("../../config/" + workload + "_config.json").get(workload);
  const bool pps = workload == "ycsb" && config.get("pps_products").exists();
  // PPS compares all protocols on the same physical pages. Execution routing
  // remains a compute-side decision.
  const bool by_key = pps || compute_config.get("local_compute_node").get("txn_system").get_int64() == 2;
  key_partition::Layout layout;
  std::string signature = by_key ? "key-modulo-v1 " : "page-v1 ";
  std::vector<std::string> tables;
  std::vector<int> widths;
  if (workload == "ycsb") {
    tables = {"ycsb_user_table"};
    widths = {sizeof(DataItem) + sizeof(ycsb_user_table_val)};
    signature += std::to_string(config.get("num_record").get_int64());
    if (pps) {
      CHECK(compute_config.get("remote_compute_nodes").get("remote_compute_node_ips").size() == 3);
      CHECK(config.get("pps_catalog").is_array());
      signature += " pps-v1 " + std::to_string(config.get("pps_seed").get_uint64());
      const auto items = config.get("pps_items").get_uint64(6);
      const auto external = config.get("pps_external").get_int64(-1);
      if (items != 6 || external != -1) {
        signature += " items=" + std::to_string(items) + " external=" + std::to_string(external);
      }
    }
  } else if (workload == "smallbank") {
    tables = {"smallbank_savings", "smallbank_checking"};
    widths = {sizeof(DataItem) + sizeof(smallbank_savings_val_t), sizeof(DataItem) + sizeof(smallbank_checking_val_t)};
    signature += std::to_string(config.get("num_accounts").get_int64());
  } else if (workload == "tpcc") {
    tables = {"tpcc_warehouse", "tpcc_district", "tpcc_customer", "tpcc_customerhistory",
              "tpcc_ordernew", "tpcc_order", "tpcc_orderline", "tpcc_item", "tpcc_stock",
              "tpcc_customerindex", "tpcc_orderindex"};
    for (const std::string name : {"warehouse", "district", "customer", "item", "stock"}) {
      const auto scale = JsonConfig::load_file("../../workload/tpcc/tpcc_tables/" + name + ".json");
      signature += std::to_string(scale.get("table").get("bkt_num").get_int64()) + " ";
    }
  } else {
    CHECK(oltp::Enabled(workload));
    tables = oltp::Tables(workload);
    signature += std::to_string(config.get(workload == "tatp" ? "subscribers" : "table_size").get_int64());
  }
  for (size_t i = 0; i < tables.size(); ++i) replay_tables.emplace(i, "../storage_server/" + tables[i]);
  signature += " " + std::to_string(random_generate);
  if (by_key) {
    layout.nodes = compute_config.get("remote_compute_nodes").get("remote_compute_node_ips").size();
    layout.pages = compute_config.get("partition_size_per_table").get_int64();
    CHECK(layout.nodes > 0 && layout.pages > 0);
    signature += " " + std::to_string(layout.nodes) + " " + std::to_string(layout.pages);
  }
  const auto manifest = tables.front() + ".layout";
  std::string previous;
  std::ifstream signature_file(manifest);
  std::getline(signature_file, previous);
  if (pps && previous == signature) {
    std::string stored_catalog;
    std::getline(signature_file, stored_catalog);
    CHECK(stored_catalog == config.get("pps_catalog").dump()) << "PPS catalog differs from persisted data";
  }
  signature_file.close();
  if (recovering) {
    CHECK(previous == signature || (!pps && !by_key && !std::filesystem::exists(manifest)))
        << workload << " WAL layout mismatch: stored " << previous << ", requested " << signature;
    return;
  }
  // Older page-partitioned SmallBank/TPC-C runs predate the layout manifest.
  const bool legacy = !by_key && !std::filesystem::exists(manifest) &&
                      (workload == "smallbank" || workload == "tpcc");
  std::vector<int> expected_pages(tables.size(), -1);
  if (legacy && workload == "smallbank") {
    const auto rows = config.get("num_accounts").get_int64();
    const auto width = widths.front();
    const int capacity = (BITMAP_WIDTH * (PAGE_SIZE - 1 - sizeof(RmFileHdr)) + 1) /
                         (1 + (width + sizeof(itemkey_t)) * BITMAP_WIDTH);
    std::fill(expected_pages.begin(), expected_pages.end(), 1 + (rows + capacity - 1) / capacity);
  }
  // TATP and Sysbench start fresh when the benchmark runner removes the WAL.
  if (!oltp::Enabled(workload) && (previous == signature || legacy) &&
      data_files_already_built(rm_manager, tables, expected_pages, widths)) {
    std::cout << "[" << workload << "] reuse " << signature << std::endl;
    return;
  }
  std::ofstream(manifest, std::ios::trunc).close();
  if (workload == "smallbank") {
    SmallBank bank(rm_manager, 50, 0, random_generate);
    bank.layout = layout;
    bank.LoadTable(machine_id, machine_num);
  } else if (workload == "tpcc") {
    TPCC tpcc(rm_manager, random_generate);
    tpcc.layout = layout;
    tpcc.LoadTable(machine_id, machine_num);
  } else if (workload == "ycsb") {
    YCSB ycsb(rm_manager, config.get("num_record").get_int64(), -1, 0, 10, 90, 100, 60, 0.70, random_generate);
    if (pps) ycsb.EnablePPS(config);
    ycsb.LoadTable(layout);
  } else {
    oltp::Load(workload, rm_manager, random_generate, layout);
  }
  rm_manager->get_bufferPoolManager()->flush_all_pages();
  std::ofstream output(manifest);
  output << signature << std::endl;
  if (pps) output << config.get("pps_catalog").dump() << std::endl;
  CHECK(output.good());
  std::cout << "[" << workload << "] loaded " << signature << std::endl;
}

void Server::SendMeta(node_id_t machine_id, size_t compute_node_num, std::string workload) {
  // Prepare LockTable meta
  char* storage_meta_buffer = nullptr;
  size_t total_meta_size = 0;
  PrepareStorageMeta(machine_id, workload, &storage_meta_buffer, total_meta_size);
  assert(storage_meta_buffer != nullptr);
  assert(total_meta_size != 0);

  // Send memory store meta to all the compute nodes via TCP
  SendStorageMeta(storage_meta_buffer, total_meta_size, compute_node_num);
  free(storage_meta_buffer);
}

void Server::PrepareStorageMeta(node_id_t machine_id, std::string workload, char** storage_meta_buffer, size_t& total_meta_size) {
  // Get LockTable meta
  int table_num;

  // 我们项目里，每个表的 B+ 树和 FSM 都视为一个单独的表
  // 所以这里 table_num 是物理上的表数量，用户看到的数量是 table_num / 3
  // 也就是 smallbank 两张，saving 和 checking，tpcc 11 张，ycsb 1 张 user_table
  if (oltp::Enabled(workload)) {
    table_num = 3 * oltp::Tables(workload).size();
  } else if(workload == "smallbank") {
    table_num = 6;
  }else if(workload == "tpcc") {
    table_num = 33;
  } else if (workload == "ycsb"){
    table_num = 3;
  }else {
    assert(false);
  }
  
  std::vector<int> init_page_num_per_table(table_num, 0);
  int record_per_page;
  // 读取 random_generate 配置（YCSB 等负载根据该参数决定 key 的生成模式）
  int random_generate_flag = 0;
  {
    std::string storage_config_path = "../../config/storage_node_config.json";
    auto storage_cfg = JsonConfig::load_file(storage_config_path);
    auto local_node_cfg = storage_cfg.get("local_storage_node");
    random_generate_flag = local_node_cfg.get("random_generate").get_bool() ? 1 : 0;
  }
  // meta 布局：[table_num][init_page_num_per_table * table_num][record_per_page][random_generate_flag][workload_str(kWorkloadStrLen)]
  // 末尾追加 workload 标识符（定长，'\0' 填充），让计算层启动时校验自身与存储层启动方式是否一致。
  constexpr int kWorkloadStrLen = 32;
  int storage_meta_len = sizeof(int) + table_num * sizeof(int) + sizeof(int) + sizeof(int) + kWorkloadStrLen;
  std::vector<char> storage_meta(storage_meta_len);
  // 预先准备 workload 字符串
  char workload_buf[kWorkloadStrLen];
  memset(workload_buf, 0, sizeof(workload_buf));
  // 限制：超过 31 字节会被截断
  strncpy(workload_buf, workload.c_str(), kWorkloadStrLen - 1);

  if(workload == "smallbank") {
    std::vector<std::string> sb_tables = {"smallbank_savings", "smallbank_checking"};
    for(int i = 0; i < 2; ++i) {
        // 1. Data Table (ID: i)
        std::unique_ptr<RmFileHandle> table_file = rm_manager_->open_file(sb_tables[i]);
        init_page_num_per_table[i] = table_file->get_file_hdr().num_pages_;
        // std::cout << "File Size = " << max_page_num_per_table[i] << "\n";
        if(i == 0) record_per_page = table_file->get_file_hdr().num_records_per_page_;

        // 2. B-Link Tree (ID: i + 4)
        std::string bl_name = sb_tables[i] + "_bl";
        int bl_size = rm_manager_->get_diskmanager()->get_file_size(bl_name);
        init_page_num_per_table[i + 2] = (bl_size == -1) ? 0 : (bl_size / PAGE_SIZE);

        // 3. FSM
        std::string fsm_name = sb_tables[i] + "_fsm";
        // int fsm_size = rm_manager_->get_diskmanager()->get_file_size(fsm_name);
        // max_page_num_per_table[i + 4] = (fsm_size == -1) ? 0 : (fsm_size / PAGE_SIZE);
    }

    // Fill storage meta
    memcpy(storage_meta.data(), &table_num, sizeof(int));
    memcpy(storage_meta.data() + sizeof(int), init_page_num_per_table.data(), table_num * sizeof(int));
    memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int), &record_per_page, sizeof(int));
    memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int) + sizeof(int), &random_generate_flag, sizeof(int));
    memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int) + sizeof(int) + sizeof(int), workload_buf, kWorkloadStrLen);

  }else if(workload == "tpcc" || oltp::Enabled(workload)) {
      const std::vector<std::string> tables = oltp::Enabled(workload) ? oltp::Tables(workload) :
          std::vector<std::string>{"tpcc_warehouse", "tpcc_district", "tpcc_customer", "tpcc_customerhistory",
              "tpcc_ordernew", "tpcc_order", "tpcc_orderline", "tpcc_item", "tpcc_stock",
              "tpcc_customerindex", "tpcc_orderindex"};
      for (size_t i = 0; i < tables.size(); ++i) {
          auto table = rm_manager_->open_file(tables[i]);
          init_page_num_per_table[i] = table->get_file_hdr().num_pages_;
          if (i == 0) record_per_page = table->get_file_hdr().num_records_per_page_;
          int index_size = rm_manager_->get_diskmanager()->get_file_size(tables[i] + "_bl");
          init_page_num_per_table[i + tables.size()] = index_size == -1 ? 0 : index_size / PAGE_SIZE;
      }

      // Fill storage meta
      memcpy(storage_meta.data(), &table_num, sizeof(int));
      memcpy(storage_meta.data() + sizeof(int), init_page_num_per_table.data(), table_num * sizeof(int));
      memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int), &record_per_page, sizeof(int));
      memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int) + sizeof(int), &random_generate_flag, sizeof(int));
      memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int) + sizeof(int) + sizeof(int), workload_buf, kWorkloadStrLen);
  } else if (workload == "ycsb"){
    std::string ycsb_table = "ycsb_user_table";
    for (int i = 0 ; i < 1 ; i++){
        std::unique_ptr<RmFileHandle> table_file = rm_manager_->open_file(ycsb_table);
        init_page_num_per_table[i] = table_file->get_file_hdr().num_pages_;
        if(i == 0) record_per_page = table_file->get_file_hdr().num_records_per_page_;

        // 2. B-Link Tree (ID: i + 22)
        std::string bl_name = ycsb_table + "_bl";
        int bl_size = rm_manager_->get_diskmanager()->get_file_size(bl_name);
        init_page_num_per_table[i + 1] = (bl_size == -1) ? 0 : (bl_size / PAGE_SIZE);
        
        // std::cout << "Init Page Num = " << init_page_num_per_table[i] << " " << "Init BLink = " << init_page_num_per_table[i + 1] << "\n";
        // 3. FSM
        std::string fsm_name = ycsb_table + "fsm";
        // int fsm_size = rm_manager_->get_diskmanager()->get_file_size(fsm_name);
        // max_page_num_per_table[i + 22] = (fsm_size == -1) ? 0 : (fsm_size / PAGE_SIZE);
        init_page_num_per_table[i + 2] = 0;
    }
    memcpy(storage_meta.data(), &table_num, sizeof(int));
    memcpy(storage_meta.data() + sizeof(int), init_page_num_per_table.data(), table_num * sizeof(int));
    memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int), &record_per_page, sizeof(int));
    memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int) + sizeof(int), &random_generate_flag, sizeof(int));
    memcpy(storage_meta.data() + sizeof(int) + table_num * sizeof(int) + sizeof(int) + sizeof(int), workload_buf, kWorkloadStrLen);
  } else {
    LOG(ERROR) << "Unsupported workload: " << workload;
    assert(false);
  }

  total_meta_size = sizeof(machine_id) + storage_meta_len + sizeof(MEM_STORE_META_END);

  *storage_meta_buffer = (char*)malloc(total_meta_size);

  char* local_buf = *storage_meta_buffer;

  // Fill primary hash meta
  *((node_id_t*)local_buf) = machine_id;
  local_buf += sizeof(machine_id);
  
  memcpy(local_buf, storage_meta.data(), storage_meta_len);

  local_buf += storage_meta_len;
  // EOF
  *((uint64_t*)local_buf) = MEM_STORE_META_END;
}

void Server::SendStorageMeta(char* hash_meta_buffer, size_t total_meta_size, size_t clients) {
  //> Using TCP to send hash meta
  /* --------------- Initialize socket ---------------- */
  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(local_meta_port_);    // change host little endian to big endian
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);  // change host "0.0.0.0" to big endian
  int listen_socket = socket(AF_INET, SOCK_STREAM, 0);

  // The port can be used immediately after restart
  int on = 1;
  setsockopt(listen_socket, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

  if (listen_socket < 0) {
    LOG(ERROR) << "Server creates socket error: " << strerror(errno);
    close(listen_socket);
    return;
  }
  // std::cout << "Server creates socket success";
  if (bind(listen_socket, (const struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
    LOG(ERROR) << "Server binds socket error: " << strerror(errno);
    close(listen_socket);
    return;
  }
  // std::cout << "Server binds socket success";
  // Keep the listener open across all clients. Rebinding per client drops
  // queued connections when compute nodes start concurrently.
  CHECK_EQ(listen(listen_socket, SOMAXCONN), 0);
  std::cout << "Storage Server Start Over , Ready For Connect...." << std::endl;
  constexpr char ack[] = "[ACK]hash_meta_received_from_client";
  for (size_t i = 0; i < clients; ++i) {
    int peer;
    do { peer = accept(listen_socket, nullptr, nullptr); } while (peer < 0 && errno == EINTR);
    CHECK_GE(peer, 0);
    CHECK_EQ(send(peer, hash_meta_buffer, total_meta_size, MSG_NOSIGNAL), total_meta_size);
    char reply[sizeof(ack)];
    CHECK_EQ(recv(peer, reply, sizeof(reply), MSG_WAITALL), sizeof(reply));
    CHECK_EQ(memcmp(reply, ack, sizeof(ack)), 0);
    close(peer);
    std::cout << "Connect Success" << std::endl;
  }
  close(listen_socket);
}

bool Server::Run() {
  // Now server just waits for user typing quit to finish
  // Server's CPU is not used during one-sided RDMA requests from clients
  printf("====================================================================================================\n");
  printf(
      "Server now runs as a disaggregated mode. No CPU involvement during RDMA-based transaction processing\n"
      "Type c to run another round, type q if you want to exit :)\n");
  while (true) {
    char ch;
    scanf("%c", &ch);
    if (ch == 'q') {
      return false;
    } else if (ch == 'c') {
      return true;
    } else {
      printf("Type c to run another round, type q if you want to exit :)\n");
    }
    usleep(2000);
  }
}

// The runner owns a private slot: case/build/storage_server and wal-pool.
// Claim a fresh case exactly once, before opening any data or undo files.
static bool ClaimBenchmarkWal(bool reuse, const std::string& mode) {
    namespace fs = std::filesystem;
    const char* ready = ".benchmark-wal-ready";
    const char* started = ".benchmark-wal-started";
    if (fs::exists(started)) return false;
    if (!reuse) return !fs::exists(ready);
    if (mode == "sql" || !fs::is_regular_file(ready)) return false;
    for (const auto& e : fs::directory_iterator(".")) {
        const auto name = e.path().filename();
        if (name != ready && name != "storage_pool" && name != "storage_boot.log") return false;
    }
    // Keep this exclusive lock until process exit, including abrupt termination.
    const char* pool = "../../../wal-pool";
    int lock = open(pool, O_DIRECTORY | O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (lock < 0 || flock(lock, LOCK_EX | LOCK_NB) != 0) return false;
    for (const auto& e : fs::directory_iterator(pool)) {
        const std::string name = e.path().filename();
        unsigned long node;
        if (name.rfind("BENCH_", 0) != 0 || !wal::IsSegment(name.substr(6), node) ||
            !fs::is_regular_file(e.symlink_status()) || e.hard_link_count() != 1 ||
            e.file_size() != wal::kSegmentSize) return false;
    }
    if (!fs::create_directory(started)) return false;
    int dir = open(".", O_DIRECTORY | O_RDONLY);
    if (dir < 0 || fsync(dir) != 0) return false;
    close(dir);
    return true;
}

int main(int argc, char* argv[]) {
    EnableFatalChecks();
    // 默认以 SQL 交互模式启动
    std::string mode;
    if (argc == 1){
      std::cerr << "Please Input Mode\n";
      std::cerr << "Mode : sql , smallbank , tpcc , ycsb , tatp , sysbench\n";
      std::cerr << "Example : ./storage_pool sql\n";
      exit(-1);
    } else if (argc > 2 && (argc != 3 || std::string(argv[2]) != "--reuse-wal-files")){
      std::cerr << "Error\n";
      exit(-1);
    }

    mode = std::string(argv[1]);
    if (mode != "smallbank" && mode != "tpcc" && mode != "ycsb" && mode != "sql" && !oltp::Enabled(mode)){
      std::cerr << "Invalid Mode\n";
      std::cerr << "Mode : sql , smallbank , tpcc , ycsb , tatp , sysbench\n";
      exit(-1);
    }

    const bool reuse_wal = argc == 3;
    const auto claim_start = std::chrono::steady_clock::now();
    if (!ClaimBenchmarkWal(reuse_wal, mode)) {
      std::cerr << "Invalid or already started benchmark WAL case. Recreate the entire case.\n";
      return 1;
    }
    const auto claim_time = std::chrono::steady_clock::now() - claim_start;
    std::string log_path = "./storageserver.log" + std::to_string(getpid()); // 设置日志路径

    if (std::ifstream(log_path)) { std::remove(log_path.c_str()); }
    ::logging::LoggingSettings log_setting;  // 创建LoggingSetting对象进行设置
    log_setting.log_file = log_path.c_str(); // 设置日志路径
    log_setting.logging_dest = logging::LOG_TO_FILE; // 设置日志写到文件，不写的话不生效
    ::logging::InitLogging(log_setting);     // 应用日志设置

    // Configure of this server
    std::string config_filepath = "../../config/storage_node_config.json";
    auto json_config = JsonConfig::load_file(config_filepath);
    auto local_node = json_config.get("local_storage_node");
    node_id_t machine_num = (node_id_t)local_node.get("machine_num").get_int64();
    node_id_t machine_id = (node_id_t)local_node.get("machine_id").get_int64();
    assert(machine_id >= 0 && machine_id < machine_num);
    int local_rpc_port = (int)local_node.get("local_rpc_port").get_int64();
    int local_meta_port = (int)local_node.get("local_meta_port").get_int64();
    auto compute_config = JsonConfig::load_file("../../config/compute_node_config.json");
    ConfigureRpcTransport(compute_config.get("use_rdma").get_bool(false));
    auto compute_nodes = compute_config.get("remote_compute_nodes");
    auto compute_node_ips = compute_nodes.get("remote_compute_node_ips");
    size_t compute_node_num = compute_node_ips.size();

    std::vector<std::string> compute_ip_list;
    std::vector<int> compute_ports_list;
    for(size_t i=0; i<compute_node_ips.size(); i++){
      compute_ip_list.push_back(compute_nodes.get("remote_compute_node_ips").get(i).get_str());
      compute_ports_list.push_back(compute_nodes.get("remote_compute_node_port").get(i).get_int64());
    }

    const std::string page_read_io = local_node.get("page_read_io").get_str("buffered");
    CHECK(page_read_io == "buffered" || page_read_io == "direct")
        << "page_read_io must be buffered or direct";
    LOG(INFO) << "Storage page reads: " << page_read_io;
    auto disk_manager = std::make_shared<DiskManager>(page_read_io == "direct");

    auto buffer_mgr = std::make_shared<StorageBufferPoolManager>(RM_BUFFER_POOL_SIZE, disk_manager.get());
    auto rm_manager = std::make_shared<RmManager>(disk_manager.get(), buffer_mgr.get());

    SmManager *sm_manager = new SmManager(rm_manager.get() , rm_manager->get_bufferPoolManager());

    // Retained WAL belongs to the existing data set. Benchmark generation must
    // never replace that data before recovery, even if its config has changed.
    bool recovering = false;
    const std::string wal_prefix = std::string(LOG_FILE_NAME) + "_";
    for (const auto& entry : std::filesystem::directory_iterator(".")) {
      const std::string name = entry.path().filename().string();
      if (!entry.is_regular_file() || name.compare(0, wal_prefix.size(), wal_prefix) != 0) continue;
      const std::string suffix = name.substr(wal_prefix.size());
      unsigned long segment_node;
      if ((!suffix.empty() && suffix.find_first_not_of("0123456789") == std::string::npos) ||
          wal::IsSegment(suffix, segment_node))
        recovering = true;
    }
    CHECK(!reuse_wal || !recovering);
    if (recovering) {
      std::cout << "[storage] Recovering existing node WAL; preserve data files.\n";
    }
    std::unordered_map<table_id_t, std::string> replay_tables;
    if (mode != "sql") {
      LoadData(machine_id, machine_num, mode, rm_manager.get(), compute_config, recovering, replay_tables);
    }

    storage::FlushOptions flush;
    auto threshold = [&](const std::string& prefix, bool enabled_by_default, int64_t default_mb) -> uint64_t {
      if (!local_node.get(prefix + "_flush_enabled").get_bool(enabled_by_default)) return 0;
      const auto mb = local_node.get(prefix + "_flush_threshold_mb").get_int64(default_mb);
      CHECK(mb > 0 && mb <= (1LL << 30)) << "invalid " << prefix << "_flush_threshold_mb";
      return uint64_t(mb) << 20;
    };
    flush.undo_bytes = threshold("undo", true, 16);
    flush.data_bytes = threshold("data", false, 50);
    if (flush.undo_bytes || flush.data_bytes) {
      const auto age = local_node.get("undo_flush_max_interval_ms").get_int64(5000);
      CHECK(age > 0 && age <= 86400000) << "invalid undo_flush_max_interval_ms";
      flush.max_age = std::chrono::milliseconds(age);
      LOG(INFO) << "Replay background sync: undo=" << flush.undo_bytes << " data=" << flush.data_bytes
                << " bytes, max age=" << age << " ms";
    }
    auto log_replay = std::make_shared<LogReplay>(disk_manager.get(), sm_manager, mode,
                                                  std::move(replay_tables), flush);
    const auto wal_preallocate_size = local_node.get("wal_preallocate_size");
    const double wal_preallocate_bytes = wal_preallocate_size.get_size_bytes();
    CHECK_LT(wal_preallocate_bytes, std::ldexp(1.0, 64));
    LOG(INFO) << "WAL startup preallocation per stream: " << wal_preallocate_size.get_str("0MB");
    auto log_manager = std::make_shared<LogManager>(disk_manager.get(), log_replay.get(),
        reuse_wal ? "../../../wal-pool/BENCH" : LOG_FILE_NAME, static_cast<uint64_t>(wal_preallocate_bytes));
    if (mode != "sql") {
      const auto start = std::chrono::steady_clock::now();
      const auto cache = local_node.get("wal_startup_cache_size").get_size_bytes();
      CHECK_LT(cache, std::ldexp(1.0, 64));
      LOG(INFO) << "Benchmark WAL startup cache per stream (bytes, 0 disables hints): " << cache;
      const bool reverse_order = local_node.get("benchmark_reverse_wal_order").get_bool(false);
      log_manager->InitializeStreams(compute_node_num, static_cast<uint64_t>(cache), reverse_order);
      const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - start + claim_time).count();
      if (reuse_wal) CHECK(log_replay->DurableOffsets().empty());
      std::cout << "wal_startup reuse=" << int(reuse_wal)
                << " initialized=" << log_manager->initialized_segments()
                << " elapsed_us=" << elapsed << std::endl;
    }

    if (mode == "sql"){
      auto server = std::make_shared<Server>(machine_id, local_rpc_port, local_meta_port, use_rdma, 
                      compute_node_num, compute_ip_list, compute_ports_list,
                      disk_manager.get(), log_manager.get(), rm_manager.get(), sm_manager);
    } else {
      // 如果是负载模式，那就硬加载数据到存储里
      auto server = std::make_shared<Server>(machine_id, local_rpc_port, local_meta_port, use_rdma, 
                      compute_node_num, compute_ip_list, compute_ports_list,
                      disk_manager.get(), log_manager.get(), rm_manager.get(), mode);
    }
    
    return 0;
}
