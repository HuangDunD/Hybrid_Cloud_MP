#pragma once

#include "workload/friend_graph.h"
#include "workload/ycsb/handoff.h"
#include "workload/ycsb/friend_chat.h"
#include "workload/ycsb/tenant.h"
#include <array>
#include <cstring>
#include <memory>
#include <cassert>
#include <algorithm>
#include <cstdint>
#include <vector>
#include <fstream>
#include <cstdint>

#include "base/data_item.h"
#include "common.h"
#include "config.h"
#include "util/fast_random.h"
#include "util/json_config.h"
#include "record/rm_manager.h"
#include "record/rm_file_handle.h"
#include "storage/blink_tree/blink_tree.h"
#include "storage/fsm_tree/s_fsm_tree.h"
#include "dtx/dtx.h"
#include "util/zipfan.h"
#include "id_reuse.h"
#include "workload/key_partition.h"

#define YCSB_TX_TYPES 1     //只有一个事务类型

union user_table_key_t {
  uint64_t user_id;
  uint64_t item_key;

  user_table_key_t() {
    item_key = 0;
  }
};

// 编译阶段检查
static_assert(sizeof(user_table_key_t) == sizeof(uint64_t), "");

// magic ，可以简单验证下读取上来的是这个表的数据
#define YCSB_MAGIC 123
#define ycsb_user_table_magic (YCSB_MAGIC + 2)

// 表结构，magic 是用来检验的
struct ycsb_user_table_val {
    uint32_t magic;
    char file_0[100];
    char file_1[100];
    char file_2[100];
    char file_3[100];
    char file_4[100];
    char file_5[100];
    char file_6[100];
    char file_7[100];
    char file_8[100];
    char file_9[100];
};

class YCSB {
public:
    YCSB(RmManager* rm_manage_ , int record_cnt , int hot_record_cnt_ , int access_pattern_
        , int read_cnt = 10 , int update_cnt = 90 , int filed_len_ = 100 , int TX_HOT_ = 60 , double zipf_theta_ = 0.70 , bool random_generate_ = false, int write_owner_count_ = 0,
        double id_reuse_prob_ = 0.0, int id_reuse_window_size_ = 64)
        :rm_manager(rm_manage_),
         record_count(record_cnt),
         access_pattern(access_pattern_),
         read_percent(read_cnt),
         update_percent(update_cnt),
         field_len(filed_len_),
         hot_record_cnt(hot_record_cnt_),
         tx_hot_rate(TX_HOT_),
         zipf_theta(zipf_theta_),
         random_generate(random_generate_),
         write_owner_count(write_owner_count_),
         id_reuse_prob(id_reuse_prob_),
         id_reuse_window_size(id_reuse_window_size_){
        assert(read_cnt + update_cnt == 100);
        int total_keys = 10;
        now_account.store(record_cnt + 1);
        // 下面这个看着挺复杂的，其实就是 total_keys * (read_percent / 100.0)
        read_op_per_txn = std::max(0 , std::min(total_keys , (int)std::round(total_keys * (read_percent / 100.0))));
        write_op_per_txn = total_keys - read_op_per_txn;
        CHECK(write_owner_count == 0 ||
              (access_pattern == 1 && write_owner_count > 0 &&
               write_owner_count <= ComputeNodeCount && write_owner_count <= write_op_per_txn))
            << "write_owner_count requires Zipfian access and enough nodes/write operations";
        CHECK(id_reuse_prob >= 0.0 && id_reuse_prob <= 1.0);
        CHECK(id_reuse_prob == 0.0 || (access_pattern == 1 && id_reuse_window_size > 0))
            << "ID reuse requires Zipfian access and a positive window size";
        rw_flags = std::vector<bool>(total_keys , false);
        for (int i = read_op_per_txn ; i < total_keys ; i++){
            rw_flags[i] = true;
        }

        tuple_size = sizeof(DataItem) + sizeof(ycsb_user_table_val);

        num_records_per_page = (BITMAP_WIDTH * (PAGE_SIZE - 1 - (int)sizeof(RmFileHdr)) + 1) / (1 + (tuple_size + sizeof(itemkey_t)) * BITMAP_WIDTH);
        num_pages = (record_count + num_records_per_page - 1) / num_records_per_page;

        // 在整个项目会创建两个 YCSB 实例，一个是在存储层初始化，导入数据的时候，一个是在计算层，用来生成 YCSB 负载
        if (rm_manage_){
            // 存储层初始化 BLink
            bl_indexes.emplace_back(new S_BLinkIndexHandle(rm_manager->get_diskmanager() , rm_manager->get_bufferPoolManager() , 10000 , "ycsb"));

            // fsm
            fsm_trees.emplace_back(new S_SecFSM(rm_manager->get_diskmanager(),rm_manager->get_bufferPoolManager() , 20000 , "ycsb"));

        }

        bench_name = "ycsb";
    }

    ~YCSB() = default; 

    // 给存储层用的，用来构建初始的表数据和 B+ 树
    void LoadTable(const key_partition::Layout& layout = {});
    void VerifyData();

    void EnableHandoff(int nodes, int workers, int shared_percent, int bank, bool shuffle,
                       int swap_writes, bool independent) {
        CHECK(!affinity::workload && !write_owner_count && id_reuse_prob == 0);
        handoff_ = std::make_unique<ycsb_handoff::Plan>(nodes, workers, record_count,
            num_records_per_page, random_generate, write_op_per_txn, shared_percent, bank, shuffle,
            swap_writes, independent);
    }
    const ycsb_handoff::Plan* Handoff() const { return handoff_.get(); }
    void EnableChat(int nodes, double locality, double probability, uint32_t seed,
                    uint32_t session_ms, std::vector<int> active, bool stable = false) {
        CHECK(affinity::workload && !handoff_ && !write_owner_count && id_reuse_prob == 0);
        chat_ = std::make_unique<ycsb_chat::Plan>(record_count, nodes, write_op_per_txn, zipf_theta,
            locality, probability, seed, affinity::workload_seed, session_ms, std::move(active), stable);
    }
    const ycsb_chat::Plan* Chat() const { return chat_.get(); }
    void EnableTenant(int nodes, int shared_percent, uint32_t seed,
                      ycsb_tenant::WritePattern pattern = ycsb_tenant::WritePattern::Random,
                      int write_local_percent = -1) {
        CHECK(!affinity::workload && !handoff_ && !chat_ && !write_owner_count && id_reuse_prob == 0);
        CHECK(access_pattern == 1 && !random_generate && num_records_per_page > 0 &&
              ycsb_tenant::kRows % num_records_per_page == 0)
            << "YCSB tenant requires ordered, page-aligned tenant ranges";
        CHECK(pattern == ycsb_tenant::WritePattern::Random ||
              (read_op_per_txn == 3 && write_op_per_txn == 7 && num_records_per_page == ycsb_tenant::kNodes))
            << "Controlled tenant writes require 3 reads, 7 writes and 3 rows per page";
        tenant_ = std::make_unique<ycsb_tenant::Plan>(nodes, record_count, shared_percent, zipf_theta,
                                                     seed, pattern, write_local_percent);
    }
    const ycsb_tenant::Plan* Tenant() const { return tenant_.get(); }

    // PPS uses the same physical heap, indexes and routing as the existing
    // benchmark. Product keys follow all inventory keys on a page boundary.
    void EnablePPS(const JsonConfig& ycsb_config);
    int PPSProducts() const { return static_cast<int>(pps_catalog_.size()); }
    uint32_t PPSSeed() const { return pps_seed_; }
    const std::vector<uint32_t>& PPSParts(uint32_t product) const {
        return pps_catalog_.at(product);
    }

    // Experimental transactional YCSB. Reuse the deterministic request tape,
    // but never access a product row. The first N keys are read-modify-writes.
    bool PointMix(const std::vector<uint32_t>& keys, tx_id_t tx_id, DTX* dtx, bool measured) {
        dtx->TxBegin(tx_id);
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto key = keys[i];
            auto row = std::make_shared<DataItem>(0);
            if (measured && i < static_cast<size_t>(point_updates_)) {
                dtx->AddToReadWriteSet(row, key, [key](DataItem& item) {
                    auto data = ReadPPSRow<PPSPart>(item, key);
                    --data.stock;
                    std::memcpy(item.value, &data, sizeof(data));
                });
            } else {
                dtx->AddToReadOnlySet(row, key);
            }
        }
        if (!dtx->TxExe()) return false;
        if (dtx->tx_status == TXStatus::TX_VAL_NOTFOUND) {
            dtx->TxAbortWorkLoad();
            return false;
        }
        for (const auto& entry : dtx->read_only_set) {
            CHECK(entry.second.is_fetched);
            ReadPPSRow<PPSPart>(*entry.second.item_ptr, entry.first);
        }
        return dtx->TxCommit();
    }

    bool PPSOrder(uint64_t product, tx_id_t tx_id, DTX* dtx, bool deduct_stock) {
        CHECK(product < pps_catalog_.size());
        if (point_updates_ >= 0)
            return PointMix(PPSParts(product), tx_id, dtx, deduct_stock);
        dtx->TxBegin(tx_id);
        const itemkey_t product_key = kPPSParts + product;
        auto row = std::make_shared<DataItem>(0);
        dtx->AddToReadOnlySet(row, product_key);
        if (!dtx->TxExe()) return false;

        // Issue the dependent accesses using the list retrieved in this
        // transaction. The input catalog is only an integrity check here.
        const auto recipe = ReadPPSRow<PPSProduct>(*row, product_key);
        const auto& expected = PPSParts(product);
        CHECK(std::equal(expected.begin(), expected.end(), recipe.parts.begin()))
            << "Unexpected PPS parts list";
        if (!deduct_stock) {
            // Prewarm the same rows through each protocol's normal snapshot reads.
            // A write-set entry without an update would still acquire a logged lock.
            for (size_t i = 0; i < expected.size(); ++i)
                dtx->AddToReadOnlySet(std::make_shared<DataItem>(0), recipe.parts[i]);
            if (!dtx->TxExe()) return false;
            CHECK(dtx->read_write_set.empty() && dtx->read_only_set.size() == 1 + expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto& item = dtx->read_only_set[i + 1].second;
                CHECK(item.is_fetched);
                ReadPPSRow<PPSPart>(*item.item_ptr, recipe.parts[i]);
            }
            return dtx->TxCommit();
        }
        bool out_of_stock = false;
        for (size_t i = 0; i < expected.size(); ++i) {
            const auto key = recipe.parts[i];
            dtx->AddToReadWriteSet(std::make_shared<DataItem>(0), key,
                [key, &out_of_stock](DataItem& item) {
                    auto part = ReadPPSRow<PPSPart>(item, key);
                    if (part.stock <= 0) {
                        out_of_stock = true;
                        return;
                    }
                    --part.stock;
                    std::memcpy(item.value, &part, sizeof(part));
                });
        }
        if (!dtx->TxExe()) return false;
        if (out_of_stock || dtx->tx_status == TXStatus::TX_VAL_NOTFOUND) {
            dtx->TxAbortWorkLoad();
            return false;
        }
        return dtx->TxCommit();
    }

    // 事务生成函数，生成多个读集和写集
    bool YCSB_Multi_RW(uint64_t *seed , tx_id_t tx_id , DTX *dtx , std::vector<std::vector<ZipFanGen>>& zip_fans,
                      IdReuseWindow& id_window, bool is_partitioned = false,
                      const ycsb_handoff::Keys* planned = nullptr){
        dtx->TxBegin(tx_id);

        // 1. 生成 10 个 key，放在 vec 里
        std::vector<itemkey_t> keys(10);
        if (planned) std::copy(planned->begin(), planned->end(), keys.begin());
        else generate_ten_keys(keys , seed , is_partitioned , dtx, zip_fans, id_window);

        for (int i = 0 ; i < 10 ; i++){
            if (rw_flags[i]){
                auto rw_user_id = std::make_shared<DataItem>(0);
                dtx->AddToReadWriteSet(rw_user_id, keys[i], [this, dtx, tx_id](DataItem& item) {
                    auto* val = reinterpret_cast<ycsb_user_table_val*>(item.value);
                    if (val->magic != ycsb_user_table_magic) {
                        LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
                    }
                    std::string rand_str = ramdom_string(field_len);
                    memcpy(val->file_0, rand_str.c_str(), field_len);
                });
            }else {
                auto ro_user_id = std::make_shared<DataItem>(0);
                dtx->AddToReadOnlySet(ro_user_id , keys[i]);
            }
        }

        // 现在的 insert 和 delete 应该是不会回滚的
        if (!(dtx->TxExe())){
            return false;
        }
        
        for (auto& item : dtx->read_only_set) {
            if (item.second.is_fetched) {
                ycsb_user_table_val* val = (ycsb_user_table_val*)item.second.item_ptr->value;
                assert(val);
                if (val->magic != ycsb_user_table_magic){
                    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
                    assert(false);
                }
            }
        }

        bool commit_stat = dtx->TxCommit();
        return commit_stat;
    }
    
    // 生成 10 个 key，生成时需要注意两个规则
    // 1. 是否是热点数据(ZipFian 不需要这个规则)
    // 2. 是否是跨分区访问数据
    void generate_ten_keys(std::vector<itemkey_t> &keys , uint64_t *seed , bool is_partitioned , DTX *dtx,
                           std::vector<std::vector<ZipFanGen>>& zip_fans, IdReuseWindow& id_window){
        if (affinity::workload && !write_owner_count) {
            auto draw = [&] { return FastRand(seed) / 4294967296.0; };
            keys[0] = affinity::PickAnchor(record_count, hot_record_cnt, tx_hot_rate, draw);
            for (int i = 1; i < 10; ++i)
                keys[i] = affinity::PickId(int(keys[0]), record_count, hot_record_cnt, tx_hot_rate, draw);
            return;
        }
        int belonged_node_id = dtx->compute_server->getNodeID();
       
        page_id_t page_id;

        int partition_size = dtx->compute_server->get_node()->getMetaManager()->GetPartitionSizePerTable(0);
        int now_page_num = dtx->compute_server->get_node()->getMetaManager()->GetTablePageNum(0);
        int par_cnt = now_page_num / partition_size + 1;
        int node_page_num;
        // Controlled experiment: rotate the owner set independently of home.
        // Reads retain the same random-owner distribution for every writer count.
        const int first_writer = write_owner_count ? FastRand(seed) % ComputeNodeCount : 0;

        for (int i = 0 ; i < 10 ; i++){
            int target_node_id;
            if (write_owner_count) {
                target_node_id = rw_flags[i]
                    ? (first_writer + (i - read_op_per_txn) % write_owner_count) % ComputeNodeCount
                    : FastRand(seed) % ComputeNodeCount;
            }else if (ComputeNodeCount == 1){
                // 如果只有一个节点，那就无所谓是否分区了
                target_node_id = dtx->compute_server->getNodeID();
            }else if (is_partitioned){
                target_node_id = FastRand(seed) % ComputeNodeCount;
            }else {
                target_node_id = belonged_node_id;
            }
            if (i > 0 && affinity::graph.enabled()) {
                const int id = affinity::graph.Pick(keys[0], [&] { return FastRand(seed) / 4294967296.0; },
                    [&](int key) {
                        return affinity::owner[key] == target_node_id &&
                               std::find(keys.begin(), keys.begin() + i, key) == keys.begin() + i;
                    });
                if (id >= 0) {
                    keys[i] = id;
                    continue;
                }
            }
            int account_cnt_per_page = PAGE_SIZE / tuple_size;
            // slot_in_page：仅在 access_pattern==1 (zipfian) 时由 zipfian 输出决定页内偏移；
            // 其他模式下回退为页内随机
            int slot_in_page = -1;
            if (access_pattern == 1){
                auto* mm = dtx->compute_server->get_node()->getMetaManager();
                const auto& node_keys = mm->GetNodeKeys(0, target_node_id);
                assert(!node_keys.empty());
                uint64_t idx = 0;
                // Membership only enforces the original fixed-owner choice.
                // No physical page is selected or expanded into neighboring keys.
                bool reused = id_window.Select(id_reuse_prob, [&](itemkey_t id) {
                    if (write_owner_count &&
                        std::find(keys.begin(), keys.begin() + i, id) != keys.begin() + i)
                        return false;
                    if (dtx->compute_server->UsesKeyRouting())
                        return dtx->compute_server->KeyOwner(0, id) == target_node_id;
                    return dtx->compute_server->get_node_id_by_page_id(0, mm->Fetchrid(0, id).page_no_) == target_node_id;
                }, keys[i]);
                if (!reused) {
                    do {
                        idx = zip_fans[target_node_id][0].next();
                        if (idx >= (uint64_t)node_keys.size()) idx %= (uint64_t)node_keys.size();
                        keys[i] = node_keys[idx];
                    } while (write_owner_count &&
                             std::find(keys.begin(), keys.begin() + i, keys[i]) != keys.begin() + i);
                }
                continue;
            }
            // 不用 zipfian，但是页面的 key 是随机分布的
            if (access_pattern == 0 && (random_generate || dtx->compute_server->UsesKeyRouting())){
                // Uniform + random_generate：page 反映射不再可靠（key 在页面间随机分布，
                // 旧的 partition 映射可能落到 PageCache 中无 key 的物理页，触发 -1 断言）。
                // 同样改用「节点 key 列表」做热/冷拆分：
                //   - 节点本地的热 key 数量按整体热点比例换算：node_keys.size() * hot_record_cnt / record_count
                //   - 前 num_hot_keys 个为热 key，其余为冷 key（与按 page 排序的旧语义一致）
                auto* mm = dtx->compute_server->get_node()->getMetaManager();
                const auto& node_keys = mm->GetNodeKeys(0, target_node_id);
                assert(!node_keys.empty());
                uint64_t total_keys = node_keys.size();
                uint64_t num_hot_keys = (record_count > 0)
                    ? (uint64_t)((double)total_keys * ((double)hot_record_cnt / (double)record_count))
                    : 0;
                if (num_hot_keys == 0) num_hot_keys = 1;          // 防御：避免 % 0
                if (num_hot_keys > total_keys) num_hot_keys = total_keys;
                uint64_t idx;
                if (FastRand(seed) % 100 < (uint64_t)tx_hot_rate){
                    idx = FastRand(seed) % num_hot_keys;
                } else {
                    uint64_t cold_cnt = total_keys - num_hot_keys;
                    if (cold_cnt == 0){
                        idx = FastRand(seed) % num_hot_keys;
                    } else {
                        idx = num_hot_keys + (FastRand(seed) % cold_cnt);
                    }
                }
                keys[i] = node_keys[idx];
                continue;
            }
            assert(access_pattern == 0);
            // 页面的 key 是顺序排列的，且不用 zipfian
            {
                // 根据 is_partition 和 TX_HOT 以及热点事务的比例来生成一个 page_id
                node_page_num = dtx->compute_server->get_node()->getMetaManager()->GetPageNumPerNode(target_node_id , 0 , ComputeNodeCount);
                int num_hot_this_node = (int)((double)node_page_num * ((double)hot_record_cnt / (double)record_count));
                if (num_hot_this_node <= 0) num_hot_this_node = 1;          // 防御
                if (num_hot_this_node >= node_page_num) num_hot_this_node = node_page_num;
                if (FastRand(seed) % 100 < tx_hot_rate){
                    // 热点事务，需要访问热点页面
                    page_id = FastRand(seed) % num_hot_this_node;
                }else {
                    int cold_pages = node_page_num - num_hot_this_node;
                    if (cold_pages <= 0){
                        page_id = FastRand(seed) % num_hot_this_node;
                    } else {
                        page_id = (FastRand(seed) % cold_pages) + num_hot_this_node;
                    }
                }
            }

            int debug_page_id = page_id;
            
            // 前面得到的 page_id 是逻辑上的 page_id，表示的是页面在本节点管理分区内的偏移量，需要再映射到具体的页面上
            // 举个例子，分区大小 1000，三个节点，然后 page_id = 1020，那映射到之后的 page_id 就是 1000 + 1000 + 1000 + 20 = 3020
            // 在比如 page_id = 3020，那映射之后就是 9020
            page_id = (page_id / partition_size) * (ComputeNodeCount * partition_size)
                    + (target_node_id * partition_size)
                    + page_id % partition_size
                    + 1;
            
            assert(page_id > 0);
            assert(page_id <= now_page_num);

            // 顺序生成模式下 key = (page_id-1)*account_cnt_per_page + slot_in_page
            int slot = (slot_in_page >= 0) ? slot_in_page : (int)(FastRand(seed) % account_cnt_per_page);
            keys[i] = (page_id - 1) * account_cnt_per_page + slot;
        }
        // Generated targets, including reads and aborted attempts, drive locality.
        // Neither cache residency nor transaction outcome affects the next workload.
        if (id_reuse_prob > 0.0) {
            for (auto id : keys) id_window.Remember(id, id_reuse_window_size);
        }
    }

public:
    int getRecordCount() const {
        return record_count;
    }
    int getAccessPattern() const {
        return access_pattern;
    }
    int getReadPercent() const {
        return read_percent;
    }
    int getUpdatePercent() const {
        return update_percent;
    }
    int getFiledLen() const {
        return field_len;
    }

private:
    Rid LoadRecord(RmFileHandle *file_handle ,
        itemkey_t item_key , void *val_ptr , 
        size_t val_size , table_id_t table_id ,
        std::ostream &index_file);

private:
    RmManager* rm_manager;
    // Prefix of the existing row value. memcpy avoids assuming that an
    // inventory quantity is aligned in a serialized DataItem.
    static constexpr uint32_t kPPSParts = 9000;
    static constexpr size_t kMaxPPSItems = 24;
    struct PPSProduct {
        uint32_t magic, key;
        // All products in a run use the same prefix length. The remaining
        // slots are zero, preserving the original six-item on-disk layout.
        std::array<uint32_t, kMaxPPSItems> parts;
    };
    struct PPSPart {
        uint32_t magic, key;
        int64_t stock;
    };
    static_assert(sizeof(PPSPart) <= sizeof(ycsb_user_table_val));
    static_assert(sizeof(PPSProduct) <= sizeof(ycsb_user_table_val));
    uint32_t pps_seed_ = 0;
    int point_updates_ = -1;
    std::vector<std::vector<uint32_t>> pps_catalog_;
    template<class T>
    static T ReadPPSRow(const DataItem& item, itemkey_t key) {
        CHECK(item.valid && item.value && item.value_size == sizeof(ycsb_user_table_val));
        T row;
        std::memcpy(&row, item.value, sizeof(row));
        CHECK(row.magic == ycsb_user_table_magic && row.key == key) << "Unexpected PPS row";
        return row;
    }
    std::unique_ptr<ycsb_handoff::Plan> handoff_;
    std::unique_ptr<ycsb_chat::Plan> chat_;
    std::unique_ptr<ycsb_tenant::Plan> tenant_;
    std::string bench_name;
    std::vector<S_BLinkIndexHandle*> bl_indexes;
    std::vector<S_SecFSM*> fsm_trees;

private:
    int record_count;           // 总记录数量
    int access_pattern;         // 0：每个页面被访问的概率一样，1：zipfian
    int read_percent;           // 读比例
    int update_percent;         // 写比例
    int field_len;              // 每个字段的长度，默认 100
    int hot_record_cnt;         // 热点账户数量
    int tx_hot_rate;                 // 访问热点账户的事务占比
    double zipf_theta;
    bool random_generate;       // true: key 在页面间随机分布；false: key 顺序生成（页面 0 存 0..N-1, 页面 1 存 N..2N-1）
    int write_owner_count;      // 0: original locality policy; >0: exact fixed-owner count for writes
    double id_reuse_prob;     // Probability of selecting from the worker's recent IDs.
    int id_reuse_window_size;

public:
    bool getRandomGenerate() const { return random_generate; }
    bool usesZipfian() const { return access_pattern == 1; }
    bool fixedWriters() const { return write_owner_count != 0; }
    double getZipfTheta() const { return zipf_theta; }

    int read_op_per_txn;        // 单个事务要做几次读操作，这个值是根据 read_percent 计算的
    int write_op_per_txn;       // 同上
    std::vector<bool> rw_flags; // 假如 read_op_per_txn = 9 , write_op_per_txn = 1，那这个数组的值就是 0000000001

    int tuple_size;

    std::atomic<int> now_account{0};

    //fsm 使用
    int num_records_per_page;
    int num_pages;
    
    const static std::string ramdom_string(int len){
        static thread_local std::mt19937 rng{std::random_device{}()};
        static const char alphanum[] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        std::uniform_int_distribution<int> dist(0, (int)sizeof(alphanum) - 2);
        std::string s;

        s.reserve(len);
        for (int i = 0; i < len; ++i) {
            s.push_back(alphanum[dist(rng)]);
        }
        return s;
    }
    
};
