#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <unordered_set>

#include "common.h"
#include "compute_node/compute_node.pb.h"

// 事务在本节点的最终/进行中状态。TXN_UNKNOWN 不是终态：它表示本节点没有这个
// start_ts 的记录（既没登记活跃，也没有结果），调用方不能据此判断提交或回滚。
struct TxnStatus {
    compute_node_service::TxnState state = compute_node_service::TXN_UNKNOWN;
    uint64_t commit_ts = 0;
    bool participant_commit = false;
    bool Finished() const {
        return state == compute_node_service::TXN_COMMITTED ||
               state == compute_node_service::TXN_ABORTED;
    }
};

// (表, 页, 槽) 行标识。TIT 的 abort 前镜像缓存按它寻址；行锁解析
// （ResolveFinishedWriter）也用它定位“这一行的锁属于谁”。
struct RowSlotKey {
    table_id_t table_id = 0;
    page_id_t  page_no  = 0;
    int        slot_no  = 0;

    bool operator==(const RowSlotKey& o) const {
        return table_id == o.table_id && page_no == o.page_no && slot_no == o.slot_no;
    }
};

struct RowSlotKeyHash {
    size_t operator()(const RowSlotKey& k) const {
        uint64_t h = 1469598103934665603ULL;   // FNV-1a
        auto mix = [&h](uint64_t v) { h ^= v; h *= 1099511628211ULL; };
        mix((uint64_t)k.table_id);
        mix((uint64_t)k.page_no);
        mix((uint64_t)(uint32_t)k.slot_no);
        return (size_t)h;
    }
};

// 本节点的最小 TIT（transaction information table）。
//
// Lazy/MIX 的行锁可能留在页上（页被迁走、提交清理没来得及做、事务已中止），
// 后来的写者看到一把“别人的锁”时，必须问清楚原 holder 是活着、提交了还是回滚了：
//   - ACTIVE    -> 保持锁冲突，本事务失败；
//   - COMMITTED -> 用 commit_ts 盖版本后清锁；
//   - ABORTED   -> 用 abort 前镜像恢复并清锁；
//   - UNKNOWN   -> 无法判定，保守失败。
// 因此这张表与“锁等待”无关，是 Lazy 记录锁清理的正确性依赖，不能随 WAIT_DETECT 删除。
// 结果按进程生命周期保留：迁走的页可能永远引用任意一个已经结束的 holder，
// 目前没有重启恢复/在线 GC。
class TxnStatusTable {
public:
    // 事务开始钩子（DTX::TxBegin）
    void OnTxnBegin(uint64_t start_ts) {
        std::lock_guard<std::mutex> lk(mtx_);
        active_txs_.insert(start_ts);
    }

    TxnStatus QueryTxnStatus(uint64_t start_ts) {
        std::lock_guard<std::mutex> lk(mtx_);
        const auto block = outcomes_.find(BlockKey(start_ts));
        if (block != outcomes_.end()) {
            const auto& outcome = block->second[Slot(start_ts)];
            if (outcome) return *outcome;
        }
        return {active_txs_.count(start_ts) ? compute_node_service::TXN_ACTIVE
                                           : compute_node_service::TXN_UNKNOWN, 0};
    }

    void PublishTxnStatus(uint64_t start_ts, TxnStatus outcome) {
        std::lock_guard<std::mutex> lk(mtx_);
        StoreOutcome(start_ts, outcome);
    }

    // 事务收尾：先发布结果（可选），再注销活跃身份。
    // 发布必须发生在提交日志持久化屏障之后；否则别的节点可能读到尚未落盘的提交。
    void FinishTx(uint64_t start_ts, std::optional<TxnStatus> outcome = std::nullopt) {
        std::lock_guard<std::mutex> lk(mtx_);
        if (outcome) StoreOutcome(start_ts, *outcome);
        active_txs_.erase(start_ts);
    }

private:
    // MVCC 的 start_ts = (local_id << 8) | home。同一节点连续的 128 个
    // local_id 共用一个块。只取出槽号所在的位，其余位全保留，因此普通
    // 时间戳、恢复后很大的起始编号和不同节点的同号事务也能独立寻址。
    static constexpr uint64_t kBlockSize = 128;
    static constexpr uint64_t kSlotMask = kBlockSize - 1;
    static uint64_t BlockKey(uint64_t ts) { return ts & ~(kSlotMask << 8); }
    static uint64_t Slot(uint64_t ts) { return (ts >> 8) & kSlotMask; }
    using OutcomeBlock = std::array<std::optional<TxnStatus>, kBlockSize>;

    // 调用者持有 mtx_。有序目录按需分配固定大小的块，增长时不再
    // 持锁重排全部历史结果。空槽和已发布但 commit_ts 为 0 的结果不同。
    void StoreOutcome(uint64_t ts, TxnStatus outcome) {
        outcomes_[BlockKey(ts)][Slot(ts)] = outcome;
    }

    std::mutex mtx_;
    // 本节点活跃事务（TxBegin 登记，FinishTx 注销）。查询时用它判断 holder 是否还活着。
    std::unordered_set<uint64_t> active_txs_;
    // 已结束事务的结果。COMMITTED 需要 commit_ts，ABORTED 也允许带 0。
    std::map<uint64_t, OutcomeBlock> outcomes_;
};
