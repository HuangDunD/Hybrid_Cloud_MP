# 2PC 与 Lazy 行更新日志核查报告

**确认存在同一行先写 `LOCK`、再写 `ROW_UPDATE` 的现象。当前 Lazy 也写这两条。** 在纯 2PC 的多写节点事务中，参与者在执行阶段取得行锁，在 Prepare 阶段收到新值并更新主行。Lazy 带更新回调时，可以在一次持有页写权限期间完成这两个动作，但仍然逐条写日志。两者在这里的差异是新值何时到达、由哪个节点写入，以及多写节点提交需要哪些投票记录。

核查范围为 2026 年 11 月 30 日当前工作树（基于 `dab70fc`，包含未提交改动）中开启 WAL 的基准负载，比较纯 2PC 与纯 Lazy 对已有行的更新。下文计数来自源码调用路径，性能和刷盘次数未经实测。[执行入口](../core/dtx/dtx_exe.cc#L18) · [2PC 提交入口](../core/dtx/dtx_exe.cc#L608) · [Lazy 提交入口](../core/dtx/dtx_exe.cc#L363)

## 远程行从取数到投票

1. **执行阶段，参与者取得行锁并返回原值。** 协调者发送 `GetDataItem`，请求带行标识、事务上下文和 `lock_data`。当行由空闲转为独占时，参与者写入持锁者信息，调用 `AddLockLog`，复制并记住当前行，再把数据返回。业务更新回调在协调者的私有副本上执行，此时参与者的主行仍保留原业务值。[取数请求](../compute_server/twopc_fetch_server.cc#L92) · [参与者加锁](../compute_server/twopc_server.cc#L670) · [保留原行](../compute_server/twopc_server.cc#L690) · [协调者执行回调](../core/dtx/dtx_twopc_mvcc.cc#L98)
2. **提交阶段，协调者按实际写节点并行发送 Prepare。** 协调者从最终发生修改的行生成写集，按节点分组，将每行完整的新业务值放入 `PreparedWrite.value`。至少两个节点有实际修改才进入这一分支。普通 2PC 先异步发出各请求，再统一等待响应。只读节点不参与投票。[写节点选择](../core/dtx/dtx_twopc_mvcc.cc#L386) · [组装新值](../core/dtx/dtx_exe.cc#L549) · [并行发送与等待](../compute_server/twopc_fetch_server.cc#L248)
3. **参与者在返回 YES 前逐行安装新版本，再为本次投票写一条记录。** 参与者校验写集后，为每个修改行追加 undo、核对原行和锁持有者，写入新值并调用 `AddMvccUpdateLog`。处理完自己的所有行后，参与者追加一条 `PREPARED` 并等待持久化。主行此时已装入暂定版本，事务发布发生在投票之后。普通 2PC 还会先持久化协调者决议。[Prepare 处理](../compute_server/twopc_server.cc#L347) · [写入主行和日志](../compute_server/twopc_server.cc#L754) · [协调者决议与发布](../core/dtx/dtx_twopc_mvcc.cc#L463)

## Lazy 为什么也有两条记录

Lazy 的 `FetchMvccWrite` 在行从空闲转为独占时，先调用 `AddLockLog`。若行有更新回调，它随后在同一次持有页写权限期间运行回调，调用 `InstallLockedMvcc`。只要业务值或删除标记有变化，后者就追加 undo、安装新版本，再调用 `AddMvccUpdateLog`。如果调用方在取数后自行修改副本，则由提交前的 `FlushLazyWrites` 补做安装。[加锁与回调](../core/dtx/dtx_mvcc.cc#L149) · [变化检查与主行日志](../core/dtx/dtx_mvcc.cc#L241) · [提交前补写](../core/dtx/dtx_mvcc.cc#L288)

两条记录各自获得日志序号（LSN），各自进入节点 WAL 队列。存储回放 `LOCK` 时恢复锁状态、持有者和等待队列所在节点。回放 `ROW_UPDATE` 时恢复业务值、版本创建者和 undo 引用，保留页面上已有的锁字段。因此，这两条记录有各自的恢复用途。后台可以把它们放进同一批次逐条序列化，一次发给存储。记录条数不能直接换算为同步刷盘次数。[更新日志入队](../compute_server/server.cc#L1205) · [锁日志入队](../compute_server/server.cc#L1237) · [逐条序列化](../compute_server/server.h#L1952) · [主行回放](../core/storage/logreplay.cc#L420) · [锁字段回放](../core/storage/logreplay.cc#L617)

## 用一笔跨节点转账核对计数

以 SmallBank 的 `TxSendPayment` 为例。假设转出账户余额充足，两行初始均未加锁，各改一次，事务成功。在纯 2PC 下，两行分别归属两个写节点。下表只计所列三种 WAL 记录。[转账的两个更新回调](../workload/smallbank/smallbank_txn.cc#L234)

| 该笔事务产生的记录 | 纯 2PC | 纯 Lazy |
|---|---:|---:|
| 取得行锁的 `LOCK` | 2，每行一条 | 2，每行一条 |
| 安装新版本的 `ROW_UPDATE` | 2，在 Prepare 时生成 | 2，在执行更新回调时生成 |
| 持久化参与者投票的 `PREPARED` | 2，每个写节点一条 | 0 |

**与这次疑问直接相关的额外数据量在 `PREPARED` 中。** 参与者把包含完整新业务值的写集序列化进投票记录，即使该值已由逐行 `ROW_UPDATE` 记录过。`ROW_UPDATE` 可只编码变化的字节区间，而 `PREPARED` 仍保留完整新值。两条记录覆盖了部分相同的业务数据。存储回放用 `ROW_UPDATE` 更新主行，用 `PREPARED` 作为投票证据，同一笔转账的扣款只应用一次。[投票记录载荷](../core/storage/prepared_log_record.h#L19) · [主行更新编码](../core/storage/row_update_log.h#L12) · [投票记录的页面回放行为](../core/storage/logreplay.cc#L567) · [恢复时收集投票](../core/storage/sql_recovery.cc#L150)

计数还取决于访问结果。仅有一个远端节点实际写入时，协调者用 `REMOTE_SINGLE` 提交并携带新值，跳过 Prepare。只加写锁而最终值未变的行可以留下 `LOCK`，无需生成业务 `ROW_UPDATE`。完整事务还涉及 undo 页日志、事务结束记录以及解锁或交接锁时的日志，所以上表只适合比较这次关注的加锁、主行更新和投票。[单写节点提交](../core/dtx/dtx_twopc_mvcc.cc#L408) · [合并同一键并筛选修改](../core/dtx/dtx_twopc_mvcc.cc#L240) · [undo 页日志](../core/undo/manager.cc#L162) · [2PC 释放行锁](../compute_server/twopc_server.cc#L985) · [Lazy 清理行锁](../compute_server/server.cc#L629)

## Lazy 在什么条件下可以合并

**建议在已有行上采用一条同时记录加锁和更新的主行 WAL，条件是本次刚取得行锁，并在交还同一主页面的写权限前成功安装了新版本。** 当前实现用 `HeldWritePage` 持有主页面直至回调与安装结束。集群测试也专门断言一次内联修改只获取一次主页面写权限。在此期间可以把这次加锁和安装作为一次主页面变更回放。独立 undo 页仍先写日志，事务提交和后续解锁仍有各自的持久化语义。[持页作用域](../core/dtx/dtx_mvcc.cc#L151) · [安装与 undo 顺序](../core/dtx/dtx_mvcc.cc#L249) · [已有测试断言](../tests/integration/run_lazy_mvcc_cluster.py#L244)

| 情形 | 本次应如何记主行日志 |
|---|---|
| 新取得行锁，回调当场改值或改变删除标记，且安装成功 | 一条带“本次取得独占锁”标志的 `ROW_UPDATE`。例如余额充足时的 SmallBank 普通转账。[业务回调](../workload/smallbank/smallbank_txn.cc#L241) |
| 新取得行锁，但没有安装新版本 | 放页前保留一条 `LOCK`。普通转账余额不足时，两个回调都可能不改值。其他出口还有已删除行、加锁后快照冲突、undo 容量不足、回调抛异常。若冲突发生在取得行锁之前，则当前事务没有加锁动作可记。[加锁后的分支](../core/dtx/dtx_mvcc.cc#L161) · [无变化与 undo 失败](../core/dtx/dtx_mvcc.cc#L245) · [SQL 重复主键异常](../core/dtx/dtx_mvcc.cc#L415) |
| 新取得行锁，业务代码稍后才给出新值 | 第一次放页前记 `LOCK`，后续实际安装时记普通 `ROW_UPDATE`。sysbench 在 `TxExe()` 返回后才修改主表和索引副本，Lazy 提交时重新获取页面写权限。[sysbench 取数](../workload/oltp/transactions.h#L243) · [sysbench 修改](../workload/oltp/transactions.h#L272) · [重新取页安装](../core/dtx/dtx_mvcc.cc#L202) |
| 事务已持有这把行锁，或刚接过前一持有者交接的锁 | 每次实际安装只记普通 `ROW_UPDATE`。同一行的第二次修改仍有自己的 undo 记录。回滚按相反顺序恢复各版本，直至释放或交接行锁。前一持有者的解锁或交接记录也须保留。[自持锁分支](../core/dtx/dtx_mvcc.cc#L149) · [逐次回滚](../core/dtx/dtx_mvcc.cc#L334) · [交接锁](../core/dtx/dtx_mvcc.cc#L389) |
| 2PC 或 MIX 中通过远程取数访问的行 | 参与者返回取数结果前已释放页写权限，行锁则持续到提交或回滚。新值在另一次请求才到达，无法跨这两次持页合并。MIX 交由本节点走 Lazy 的行可逐行按上述条件判断。[取数放页](../compute_server/twopc_server.cc#L690) · [MIX 分流](../core/dtx/dtx_mvcc.cc#L110) |

还有两处边界容易遗漏。Lazy 清理前一个已提交写者留下的锁时，可能先补写旧版本的提交时间戳，再记 `ROW_UNLOCK`。即使接下来在同一页上马上加锁并更新，新记录也只覆盖本事务的取得行锁和安装动作。SQL 新插入分配槽位时，`INSERT` 已经记录了占用槽位、带锁的初始行，随后放页并通过 `SqlWrite` 安装业务值。这条路径保留 `INSERT` 的独立语义。[旧持有者清理](../compute_server/server.cc#L586) · [SQL 分配槽位](../core/dtx/dtx_mvcc.cc#L462) · [SQL 写入新行](../core/sql_executor/execution/ExecutorInsert.h#L55)

## 合并后如何保证可以恢复

1. **在第一次放页前完成日志选择。** 只将本次新取得的行锁暂缓记日志，成功安装时写合并记录，凡保留新锁但未安装的出口都补一条 `LOCK`，包括异常退栈。日志必须先入队、更新页 LSN，再允许该页被转交或淘汰。Lazy 释放页写权限时就可能向等待节点推页，等到事务提交再补锁日志已经太晚。[异常时释放页](../core/dtx/dtx_mvcc.cc#L13) · [释放时推页](../compute_server/lazyrelease_server.cc#L469) · [淘汰等待页面 WAL](../compute_server/server.h#L1319)
2. **让合并记录能恢复锁和版本两种状态。** 当前 `ROW_UPDATE` 的回放从已有页面保留锁字段，写盘区间甚至从 `valid` 开始，位于 `lock` 字段之后。新编码可在现有标志字节中标识“本次取得独占锁”。对于这条 Lazy 路径，持锁者的 `start_ts` 可以从新版本创建者的事务 ID 和 home 重建，等待队列也在 home。回放须实际写出锁状态与归属、版本和值，最后推进一次主页面 LSN。该 LSN 的前驱指向主页面上一次变更，undo 页的 redo 仍排在本次安装之前。若回放中途崩溃，同一条记录重放应得到相同结果。[行布局](../core/base/data_item.h#L15) · [持锁者编码](../core/dtx/dtx.h#L537) · [现有标志与解码](../core/storage/row_update_log.h#L37) · [当前回放写入范围](../core/storage/logreplay.cc#L430)
3. **恢复扫描同时登记持锁者和版本，并能读取旧 WAL。** SQL 和基准恢复各有一个扫描入口。启动清理遇到独占锁时，会核对 WAL 是否提供了持锁者的证据。新格式需要在两个入口都登记这次加锁，并照常登记版本安装。旧格式的 `LOCK` 和无加锁标志的 `ROW_UPDATE` 继续按原语义解码。最有区分度的验证点是锁与版本写到一半时重放、提交前页面迁移后回滚，以及只加锁就退出时重启。[SQL 扫描](../core/storage/sql_recovery.cc#L40) · [基准扫描](../core/storage/sql_recovery.cc#L113) · [重启校验持锁者](../core/storage/sql_recovery.cc#L298) · [已有迁移与回滚场景](../tests/integration/run_lazy_mvcc_cluster.py#L274)

在基准负载的紧凑格式下，现有测试把一条独立 `LOCK` 的序列化长度固定为 **67 字节**。如果合并只占用 `ROW_UPDATE` 已有标志字节的一位，每命中一行理论上可少一条 WAL、少 67 字节，并少回放一次主页面变更。整笔事务的收益取决于实际命中行数和刷盘批次。本节是静态设计评估，未实现合并或进行故障注入、性能测试。[锁记录长度断言](../tests/test_cases/undo_storage_test.cc#L632) · [紧凑格式的选择条件](../compute_server/server.cc#L1234)
