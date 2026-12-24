// Author: Chunyue Huang
// Copyright (c) 2024

#pragma once

#include <atomic>
#include <unordered_map>
#include <unordered_set>
#include <string>

#include "common.h"
#include "cache/index_cache.h"
#include "tpcc/zipf.h"
#include "record/rm_file_handle.h"

struct RemoteNode {
  node_id_t node_id;
  std::string ip;
  int port;
};

class MetaManager {
 public:
  MetaManager(std::string bench_name, IndexCache* index_cache , PageCache* page_cache , int node_id , int system_mode);

  node_id_t GetRemoteStorageMeta(std::string& remote_ip, int remote_port); 

  /*** Node ID Metadata ***/
  ALWAYS_INLINE
  node_id_t GetPrimaryNodeID(const table_id_t table_id) const {
    auto search = primary_table_nodes.find(table_id);
    assert(search != primary_table_nodes.end());
    return search->second;
  }

  ALWAYS_INLINE
  node_id_t GetStorageNodeID() const {
    return remote_storage_nodes[0].node_id;
  }

  /*** Table Meta ***/
  const std::string GetTableName(const table_id_t table_id) const {
    return table_name_map.at(table_id);
  }

  int GetTablePageNum(const table_id_t table_id) const {
    return page_num_per_table[table_id];
  }
  void initParSize(){
    par_size_per_table = std::vector<int>(30000 , 0);
  }
  int GetPartitionSizePerTable(table_id_t table_id) const {
    // par_size_per_table = page_num / ComputeNodeCount
    return par_size_per_table[table_id];
  }

  // 获取分区的数量
  int GetParCnt(table_id_t table_id){
    int partition_size = GetPartitionSizePerTable(table_id);     // 分区大小
    int now_page_num = GetTablePageNum(table_id);                // 该表页面数量
    return now_page_num / partition_size + 1;  
  }

  // 获取到 table_id 对应的表中，node_id 管理的页面数量
  int GetPageNumPerNode(node_id_t node_id , table_id_t table_id , int node_cnt){
    int partition_size = GetPartitionSizePerTable(table_id);     // 分区大小
    int now_page_num = GetTablePageNum(table_id);                // 该表页面数量
    int par_cnt = now_page_num / partition_size + 1;                                                                // 总分区数量

    int node_page_cnt = 0;
    node_page_cnt += ((par_cnt - 1) / node_cnt) * partition_size;
    if (node_id < (par_cnt - 1) % node_cnt){
        node_page_cnt += partition_size;
    }else if (node_id == (par_cnt - 1) % node_cnt){
        node_page_cnt += now_page_num % partition_size;
    }

    return node_page_cnt;
  }
  int GetTableNum() const {
    return table_name_map.size();
  }
  //prefetch index
  void PrefetchIndex(const int &table_id, std::vector<itemkey_t>* load_order = nullptr);

  IndexCache *get_index_cache() const {
    return index_cache_;
  }

  // Built once from the prefetched benchmark index, independent of page residency.
  const std::vector<itemkey_t>* GetPageKeys(table_id_t table, page_id_t page) const {
    if (!page_cache_) return nullptr;
    const auto& tables = page_cache_->getPageCache();
    const auto it = tables.find(table);
    if (it == tables.end()) return nullptr;
    const auto row = it->second.find(page);
    return row == it->second.end() ? nullptr : &row->second;
  }

  // 是否启用随机生成的 key（与存储层 storage_node_config.json 中的 random_generate 一致）
  bool GetRandomGenerate() const { return random_generate_; }

  // 存储层报告的 workload 标识（来自 storage_server 启动参数）。
  // 计算层启动时会校验它与本端 bench_name 是否一致，不一致则 assert(false)。
  const std::string& GetStorageWorkload() const { return storage_workload_str_; }

  // === 节点本地 key 列表 ===
  // 用途：为 zipfian 等 key-level 热点访问模式提供一份「该节点拥有的全部真实 key」的列表。
  // 这样 zipfian 的 next() 直接给出索引 → 取出真实 key，无论 random_generate 是 true 还是 false 都正确。
  // 必须在 par_size_per_table 完成初始化，且 PrefetchIndex/page_cache 已填充之后调用。
  void BuildNodeKeyLists(int node_count, int mix_hot_top_n);
  const std::vector<itemkey_t>& GetNodeKeys(table_id_t table_id, node_id_t node_id) const {
    auto it = node_key_lists_.find(table_id);
    assert(it != node_key_lists_.end());
    assert((int)it->second.size() > node_id);
    return it->second[node_id];
  }
  bool HasNodeKeyLists() const { return !node_key_lists_.empty(); }
  const tpcc::WarehouseDomain& ZipfWarehouses() const { return tpcc_warehouses_; }
  bool IsMixZipfHot(table_id_t table, itemkey_t key) const {
    const auto it = mix_zipf_hot_keys_.find(table);
    return it != mix_zipf_hot_keys_.end() && it->second.count(key);
  }

 private:
  IndexCache* index_cache_;
  PageCache* page_cache_;
  bool random_generate_ = false;
  // 存储层在 meta 中报告的 workload 字符串（"smallbank"/"tpcc"/"ycsb"/"sql"）
  std::string storage_workload_str_;
  // [table_id][node_id] -> 该节点持有的全部真实 key（按 page_id, slot 顺序追加）
  std::unordered_map<table_id_t, std::vector<std::vector<itemkey_t>>> node_key_lists_;
  std::unordered_map<table_id_t, std::unordered_set<itemkey_t>> mix_zipf_hot_keys_;
  std::unordered_map<itemkey_t, itemkey_t> tpcc_index_customers_;
  tpcc::WarehouseDomain tpcc_warehouses_;

 private:
  std::unordered_map<table_id_t, node_id_t> primary_table_nodes;
  std::unordered_map<table_id_t, std::string> table_name_map;

 public:
  node_id_t local_machine_id;
  Rid Fetchrid(const int &table_id,itemkey_t key);
 public:
  std::vector<RemoteNode> remote_compute_nodes; // remote compute nodes
  std::vector<RemoteNode> remote_server_nodes; // remote server nodes
  int remote_server_meta_port; // remote server meta port
  std::vector<RemoteNode> remote_storage_nodes; // remote storage nodes
  std::vector<int> page_num_per_table;    // 每张表的当前持有页面的数量
  std::vector<int> par_size_per_table;               // 每张表的分区大小

  int64_t txn_system;
};
