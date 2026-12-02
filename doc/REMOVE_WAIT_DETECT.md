# 移除 WAIT_DETECT：只保留「冲突即回滚」

日期：2026-12-01。状态：已实施。

## 1. 结论

项目不再有 `lock_mode` 配置和 `WAIT_DETECT` 代码路径。所有事务在遇到其他事务持有的
元组写锁时，立即失败并回滚；死锁不可能发生（没有等待），也不需要检测器或锁过户。

保留的语义与 2026-12-01 之前的 **NO_WAIT** 完全一致：

- `FetchMvccWrite` 发现行锁冲突 → `return false` → `TxAbortWorkLoad`；
- Lazy 使用延迟回滚（`UsesDeferredAbort()` 现在只看 `SYSTEM_MODE == 1`）；
- 回滚/提交后行锁直接置 `UNLOCKED`，不再有过户（handoff）；
- TIT 保留，用于让后续写者清理「已结束事务遗留的物理行锁」。

## 2. 删除了什么

| 模块 | 内容 |
|---|---|
| 等待 | `WaitForLock`、`LockWaitManager` 的队列/唤醒/预留/超时/看门狗 |
| 死锁检测 | 惰性链式走查、`QueryWaiterHolder`、退避检查 |
| 锁过户 | `PrepareHandoff`、`DeliverHandoff`、`TryAcceptHandoff`、`FetchForUnlock`、两阶段 RESERVE/PUBLISH |
| RPC | `RegisterTupleWait`、`QueryWaiterHolder`、`HandoffQueue`、`UpdateWaiterHolder`、`NotifyTxnFinished` |
| 配置 | `lock_mode`、`lock_wait_timeout_ms`、`deadlock_check_interval_ms`、`LOCK_MODE` 等全局量 |
| 观测 | `lock_wait_*` 全部指标、`sql_writer_queue_depth_max` bvar、报告里的 `lock_wait_stats` 表 |
| 测试 | `tests/test_cases/lock_wait_test`、测试节点的 `QUEUE_DEPTH` / `WRITE_FIBER` 钩子、SQL/2PC 集成里的等待场景 |
| 文档/脚本 | `test_multi_node.py` 的 `lock_modes` 维度、`--wait-writers` 场景、相关说明 |

## 3. 为什么必须保留 TIT

`LockWaitManager` 里混着与等待无关、但 Lazy/MIX 正确性依赖的最小 TIT：

- `active_txs_`：判断行锁持有者是否还活着；
- `txn_outcomes_`：提交时间戳 / 回滚结果；
- `QueryTxnStatus`（RPC + 本地）；
- `abort_images_`：回滚前镜像缓存（延迟回滚用）。

页迁移、提交清理未完成或 LOOK 清理失败时，行上会残留一把旧锁。后续写者通过
`ResolveFinishedWriter` 查询原 holder 的状态：ACTIVE 则按锁冲突失败，COMMITTED 则盖
commit_ts 后清锁，ABORTED 则用前镜像恢复后清锁。删掉 TIT 会让这些行永久锁死或读到
未回滚数据。现在它位于 `core/dtx/txn_status.h`，类名为 `TxnStatusTable`。

## 4. 有意保留的存储字段

以下字段**没有**从行格式或 WAL 中删除，只是不再产生新语义：

- `DataItem::lock_wait_record_node`：仍写入「管理这把锁的节点」；2PC 参与者用它标记
  远端持锁者，MIX 的 `ResolveFinishedWriter` 仍按它跳过本地解析。
- `RowUnlockLogRecord` 的 `Handoff` 标志与 `next_holder/next_home/next_queue`：新代码
  永远不置位，但保留解码逻辑，保证旧 WAL 仍可回放。
- `LockLogRecord` 的 `lock_wait_record_node`：同上。

删除这些字段需要同时升级行格式、WAL 格式和恢复逻辑，并处理旧数据页/旧 WAL；不在本次
范围内。`undo_storage_test` 仍保留带 Handoff 标志的 WAL 解码用例，作为格式兼容回归。

## 5. 行为与性能

对原来的 NO_WAIT 运行，语义不变；变快的地方是纯开销：

- 每笔事务少两次 `TxnStatusTable` 之外的 `LockWaitManager` 互斥 + 一次 `forwarded_keys_`
  集合分配/释放（`OnTxnBegin/FinishTx`）；
- **每解锁一行**少两次互斥和一次 `forwarded_keys_[holder].insert(key)`（`PrepareHandoff`）；
- 2PC 参与者解锁少一次「先读 owner、可能放页/重取」的 `FetchXPageForUnlock` 流程；
- 少全部等待相关的 RPC 与统计分支。

对原来使用 `LOCK_MODE=1` 的运行，语义变为 NO_WAIT（包括 Lazy 的延迟回滚），这是本次
删除的预期结果。

## 6. 兼容性

- 所有计算节点的二进制必须一起升级；等待/过户 RPC 已删除，混合版本会在旧节点上得到
  “Method not implemented”。
- 旧的 `case_plan.tsv` 仍可读取：`test_multi_node.py` 会忽略已删除的 `lock_mode` 列，
  并在目录名校验时容忍旧的 `-lockN` 后缀；历史 `result_*` 目录不迁移。
- `config/compute_node_config.json` 中已删除三个键；旧配置里若仍保留会被忽略。

## 7. 验证

- 全量编译；
- `lazy_mvcc_test`、`mvcc_cluster_test`、`undo_storage_test`、`lazy_page_queue_test`、
  `prepare_notification_test`；
- `run_lazy_mvcc_cluster.py`、`run_lazy_mvcc.py --workload`、`run_twopc_mvcc_cluster.py`、
  `run_sql_mvcc.py`、`run_mvcc_multinode_workload.py`；
- `test_multi_node.py` 正常模式（短矩阵）跑通 Lazy/2PC-Cornus/MIX。

## 8. 回滚

删除前的实现可从标签 `pre-remove-wait-detect` 取回（该标签指向删除前最后一次提交）。
注意：删除包含未提交的工作区改动，标签只能恢复已提交部分。
