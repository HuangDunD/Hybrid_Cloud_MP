# 实验结果与 stats.log

## 精简 Prepare 日志（2026-12-16）

- `compute_node_config.json` 顶层开关 `compact_prepare_log` 默认开启。已在投票前安装行版本的 v3/v4 多写者事务，每个参与者的 PREPARED 保留事务身份、时间戳、参与者、提交规则、MVCC 上下文和本节点最后一条行安装日志的 LSN。行更新和 Undo 由原有日志恢复。RPC 和运行时写集、等待投票持久化、Cornus 集齐所有 YES、普通 2PC 额外等待协调者决议的规则均不变。v1/v2 继续写完整格式。
- 新程序能读两种格式。部署时先升级存储和恢复程序，再启用精简写入。关闭开关只影响后续写入，已有精简日志仍需新版读端。
- 三台计算节点的 `result.txt` 分别记录开关、`prepared_log_bytes` 和 `log_bytes`。后两项按序列化记录长度累计，含记录头和校验，不含 WAL 分段预留空间、批次封装及网络开销。各节点字节数先求和再相除得到投票占比。使用 v3/v4 的 YCSB 可用投票总字节除以 `prepare_log_count`，若混入事务 ID 旧协议，应另核对真实 PREPARED 条数。WAL 总量除以成功数包括失败尝试的开销。

## 成功事务端到端耗时（2026-12-16）

- `hybrid/<阶段>/transactions.tsv` 的末尾增加 `begin_ns`、`end_to_end_ns`。后者复用基准程序的 Attempt 计时，从 TxBegin 开始，到事务执行结束时记录结果，包含清理、获取快照、执行、提交或回滚和阶段之间的时间。历史列 `total_ns` 仍从取得快照后开始，两者不能相加。
- `hybrid/phases.tsv` 的 `success_begin_us`、`success_execute_us`、`success_commit_us`、`success_total_us` 都只对本阶段完整成功的事务按笔平均。总时间直接取端到端计时。P50、P95、P99 对三节点的成功样本合并排序，取第 ⌈p × N⌉ 个值。分母为零时填 `N/A`。旧的 `mean_execute_ms`、`mean_commit_ms` 仍以全部尝试为分母。
- `abort_total_us` 是一次失败的平均端到端时间，`abort_per_success_us` 为累计失败时间除以成功笔数。按启动观察时所在的阶段和规则版本采集，关闭窗口后仍等已接纳的事务结束。原有 `commit_rate` 为接纳样本中成功数除以请求秒数，实际每节点采集起止时间见 `nodes.tsv`。
- 独立对照优先比较同一时段的 `node*/result.txt`。时间模式的 `stats_tail_*` 取正式运行最后三分之一内开始的尝试，含到期后才结束的尝试，排除预热。将三节点 `stats_tail_success_ns` 求和，除以三节点 `stats_tail_success` 的总和，再除以 1,000 得到微秒。该区间不依赖采集器，需确认规则已发布。全程时延用 `stats_txn_committed_ns` 和 `stats_txn_committed` 计算。严格的提交 TPS 仍按时间窗内实际提交计数计算。
- 使用相同版本构建所有参与采集的节点。新版汇总遇到缺少端到端计时的样本会报错，避免把旧记录误当作零耗时。

## Cornus 收票诊断

每个模式的 `stats.log` 包含以下三张表，旧结果缺少的测量显示为 `N/A`。

- `storage_prepare_timing` 用存储端单调时钟测量 WAL 持久化之后的同步处理。表内 `batch` 是总耗时。`decode`（校验、首次解码、复制）和 `parse`（再次解析 Prepare）在两种 Cornus 中都有；`encode`、`vote_lock_wait` 和 `vote_lock_hold` 分别计量 opt 的打包、登记投票时获得互斥锁的等待和持锁时间。`dispatch` 计至异步通知发起返回，`scan_other` 是总量扣除上述阶段的剩余时间，包含扫日志头和释放临时对象。同一行的 `us_per_call` 使用该阶段的调用数，跨阶段比较占比请看 `us_per_batch`。原始纳秒计数在 `storage/storage_timing_stats.txt`。
- `cornus_notify_timing` 用协调者自己的单调时钟配对同一笔 opt 事务的两个时刻。`net_lead_us_per_txn` 为最后一个 Prepare 回复回调开始时间减去首次有效 AllPrepared 通知唤醒等待者的时间，正值表示通知先到。两个回调均沿用异步路径。每节点的提前、落后次数和累计纳秒在 `node*/result.txt`。
- `storage_cpu` 取各计算节点 TPS 窗口的公共采样区间，给出存储进程平均占用的逻辑核数、最高采样间隔占用核数，以及整机忙碌和虚拟机 steal 百分比。进程 CPU 覆盖 WAL、回放及其余线程；各处理阶段的 `us_per_call` 是经过时间，包含线程被抢占的时间。

## 运行配置

运行入口是 `python3 test_multi_node.py`。日常修改脚本前部的“实验配置”区后直接运行；
类和函数集中在配置区之后。续跑时读取已保存的计划参数。`summary_human.txt` 保留 key=value 组织形式；
失效的重复 RTT 字段见文末说明。`stats.log` 直接读取各节点原始数据，不沿用旧摘要的平均规则。

Lazy 的 `page_hold_stats` 汇总数据页连续持有期间的普通 Fetch 次数（排除 Commit 阶段及可选本地清理），分别列出已结束和仍持有的周期；
每节点的逐页历史保存在 `nodeN/page_hold.tsv`。口径与验证见
[页面持有统计](PAGE_HOLD_STATS_EXPERIMENT_20261117.md)，尚未接入混合决策。

### 节点统一缓冲池

业务数据页、索引页和 FSM 页共享节点缓冲池。undo 页使用 `undo_buffer_pool_size_pages` 单独限容，淘汰时等待对应 WAL 持久化并交还页权限。

`config/compute_node_config.json` 使用带单位的字符串配置每个计算节点的页面缓存容量，
例如 `"buffer_pool_size": "128MB"` 或 `"buffer_pool_size": "1GB"`。
支持 `kB`、`MB`、`GB`（大小写同 PostgreSQL），按 1024 换算，支持小数及数字与单位之间的空格；
内部取最近的整数页。配置不再接受无单位的页面数量。
所有表的数据、索引和 FSM 页面共享这一容量及现有分区 LRU；不同节点仍各自管理缓存。
默认 `"1953.125MB"`，即每节点 500,000 个 4 KiB 页框（约 1.91 GiB）。独立 undo 缓冲池默认 1,310,720 页（5 GiB）。
旧实验配置同时提供三个 `*_buffer_pool_size_per_table` 字段时，程序在缺少 `buffer_pool_size` 的情况下沿用三者之和。

页面映射使用 `(table_id, page_no)`，不同表的同号页面可以同时驻留。空闲 frame 可跨分区借用，
淘汰可跨表、跨数据/索引/FSM 类型；释放权限和写回路径按 victim 的身份选择。
2PC 数据页仍沿用本地页锁路径，索引/FSM 仍沿用原有 Lazy 权限路径；事务提交语义未变。
淘汰尝试跳过忙碌的页锁 mutex，避免两个缺页请求互相等待对方正在持有的 mutex。

交互式建表只注册元数据和锁表，不再分配新的页面池；删表在原有 DDL 同步保护下
移除该表的数据、索引和 FSM 缓存映射，将 frame 归还共享池，其他表缓存保留。
锁表、逐页成本数组仍按表维护，其内存不包含在 `buffer_pool_size` 中。

服务器验证：SmallBank Lazy/Cornus 使用每节点 256 页共享池、2 worker、每 worker 100 次尝试，
TPC-C Lazy 使用 1,024 页、每 worker 5 次尝试；9 份节点输出均完成并通过逐页统计对账。
独立 SQL 数据库使用 32 页共享池，创建两张表并交替插入各 100 行（CHAR(900)），
经淘汰后顺序扫描核对早期/中间/末尾记录；删除 A 后 B 仍可读，新建 C 复用表号后可正常写读及删除。
索引/FSM 淘汰写回改用现有统一表名查询，以支持 SQL 动态表名；淘汰计入 victim 表的 DDL 使用计数。
删除表同时回收该表的逐页统计，避免表号复用残留。
SQL 主键查询执行器的 `Next()` 是已有未实现分支，本次保留，读验证使用顺序扫描。
结果在 `result/unified_buffer_validation_20261123/`；没有本地编译、运行测试或新增仓库测试脚本。

统一池与跨表预加载分别提交；下面描述当前跨表选择策略。

### 启动时随机预加载

`config/compute_node_config.json` 的 `local_compute_node.benchmark_preload_pages`
控制存储过程负载的预加载，当前配置为 `true`；设为 `false` 可恢复空数据缓存启动，
旧配置缺少该字段时也按关闭处理。适用于 Lazy、2PC/Cornus 及 MIX，不用于交互式 SQL。

每个节点把所有业务表中归属自己的、尚未缓存的数据页视作一个候选集合，
进行等概率的 reservoir sampling，再打乱入池顺序。不同表按候选页数量自然分享机会，
不设置每表固定配额，也不让第一张表优先占满池。采样只保存最多一个缓存预算的候选页，
额外空间为 O(空闲 frame 数)，支持数据量大于内存，不创建全库候选页数组。

预加载预算为共享池的空闲 frame 数，减去所有尚未缓存的业务表文件头页数。
已缓存的数据、索引和 FSM 页面已经占用容量，不会被预加载淘汰；本次只主动加载业务数据页。
候选页不足时全部加载，不去填充其他节点的归属页。空闲空间不足以预留文件头时不再预加载。
随机种子由节点号固定生成，与业务随机序列独立；同一布局、已有缓存状态和容量下可复现，
不依赖 Lazy/Cornus 模式。每表的 `Preload:` 行继续记录候选数、加载数和选择校验值。

跨表预加载验证：SmallBank Lazy/Cornus、3 节点、每节点 256 页共享池、2 worker、
每 worker 100 次尝试。预留两个表头后，各节点加载 254 个数据页；两表分配分别为
127/127、127/127、126/128，各节点在两种模式下的 `selection_hash` 完全一致。
6 份节点输出均完成 200 次尝试并通过逐页成本/持有/时间分解对账。
结果在 `result/global_preload_validation_20261123/`；未增加负载维度或本地测试。

Lazy 使用正常读页路径建立共享权限，2PC 使用归属节点本地读页路径；不修改业务数据、
不写事务日志。预加载在计算服务接受请求前完成，各节点通过原有启动汇合点后才允许
事务执行。原来的固定启动等待改为等待服务实际就绪，不使用固定 sleep 猜测加载完成。
预加载只建立初始页面分布；下面的事务预热进一步运行真实业务。

预加载走正常采集路径，不在取页函数、读盘函数或 RPC 中携带“正在预加载”的标记。
启动汇合点采用 `到齐 → 重置 → 确认 → 开始`：各节点完成预加载和主线程初始化后，
分别调用两个独立接口：

- `ResetBenchmarkStats()`：清计算侧报表计数、时间分解、锁等待及汇总数据。
  节点 0 同时通过独立控制 RPC 清存储侧取页、日志写入/同步、回放等待等测量值，重启统计时钟。
- `PageCostStats::ResetPageCostStats()`：清逐页成本样本、近期均值和持有访问历史，保留页面数组及参数。
  已驻留页面仍保留原权限，但持有访问数从预热/正式访问重新累计。

所有节点确认重置完成后才放行事务；两个接口互不调用，预热结束仅重置报表统计。
缓存内容、页锁权限、事务状态、LSN、日志尾部和回放进度均不清零。
存储 WAL 累计字节、回放记录数和待回放数量仍是进程生命周期诊断，不属于本次清零的时间统计。
设备原始采样仍记录真实 I/O；`stats.log` 的设备 IOPS 按现有 TPS 共同时间窗口裁剪。
正式放行后发生的文件头读取等操作仍正常计数。

这些 Reset 要在没有事务和相关 RPC 在途的同步边界调用。启动预加载和事务预热结束
均使用这一原则；后者还重置 worker 的 DTX/线程私有测量统计。

Reset 版本只跑一个服务器配置：YCSB Lazy、3 节点、每节点 2 worker、每 worker
100 次尝试、缓存 10,000 页。各节点预加载 9,999 页，随后各完成 200 次尝试；
正式逐页访问计数分别为 1,998、2,002、2,007，与持有历史及时间分解对账一致，
未混入预加载计数。存储读页 1,124 次（包含元数据页），未包含预加载的 29,997 次数据页读取。
正式数据页访问中本地命中合计 3,472 次，确认重置未清空缓存。结果位于
`result/preload_reset_validation_20261123/`；本地未编译或运行测试。

以下为之前预加载版本的行为验证记录（当时使用预加载标记排除统计）：
2026-11-23 服务器验证：YCSB 单事务检查、关闭预加载对照、重复运行、大小缓存
Lazy/Cornus 短测，以及 SmallBank Lazy/Cornus、TPC-C Lazy 单事务启动检查完成，
共 33 份节点输出通过原有逐页统计对账。相同布局与缓存容量下，各模式和重复运行的
`selection_hash` 一致；未在本地编译或运行测试。
YCSB 100,000 条记录共 33,334 个数据页，三个节点分别归属 11,200、11,200、10,934 页。
缓存 10,000 页时各加载 9,999 页；10 秒运行中 Lazy/Cornus 仍分别淘汰 67,221/64,292 页。
缓存 40,000 页时加载各自完整分区，两种模式均无淘汰，集群存储取页仅剩一次文件头读取。
这些是预加载行为验证，不是新的吞吐优劣结论；TPC-C 只覆盖启动和单事务，未验证完整负载。
结果与验证记录位于本地/开发机 `result/preload_validation_20261123/`。

### 事务预热与正式测量

存储端的 `local_storage_node.wal_preallocate_size` 是每条写节点 WAL 流的启动预分配容量。仓库配置为 `8GB`，三个写节点合计 24 GiB。压测在启动时初始化流，SQL 在打开对应数据库并定位其 WAL 后初始化。

Linux 压测可通过 `wal_startup_cache_size` 调整每路 WAL 初始化时保留在内核页缓存中的范围。示例配置每路预分配 8 GiB，保留前 5 GiB 的缓存，三路合计向内核申请释放 9 GiB 空段缓存。该值按 16 MiB 日志段向上取整，至少保留当前段和下一段。设为 `"0MB"` 或省略键即可关闭此优化。

新建段写零并完成 `fsync` 后，存储节点仅对范围外的新临时文件调用 `POSIX_FADV_DONTNEED`。内核可忽略此建议。磁盘预分配量、已存在的日志段、运行期扩容、SQL 启动及提交的同步规则均保持原样。若单路实际写入超过保留范围，后续日志段可能需要重新读取。长测应结合各路写入量和可用内存重新选取范围。复用已有预分配文件时不会对旧文件重复发送建议。

在 `storage_timing_stats.txt` 中可直接查看 WAL 长尾。统计在预热结束时清零，覆盖正式运行的整个时间窗口，包含 Hybrid 阶段之间的时间。每一批的同步时间是该批所有 `fdatasync` 调用的耗时之和，跨段也只计一个批次。

| 统计项 | 含义 |
| --- | --- |
| `storage_wal_slow_threshold_ns` | 慢批次判定阈值，当前为 500,000 纳秒 |
| `storage_wal_slow_batches` | 同步时间达到阈值的批次数，除以 `storage_logwrite_count` 可得占比 |
| `storage_wal_slow_sync_ns` | 慢批次累计同步纳秒数，换算为秒后除以 `storage_log_fdatasync_time_sec` 可得慢批次耗时占比 |
| `storage_wal_max_sync_ns` | 单批累计同步时间的最大值，单位为纳秒 |

多路 WAL 可并发落盘，累计同步时间允许超过运行时长。需要区分三个阶段时，应开启批次跟踪并按各阶段的采集时间窗口统计。

脚本前部 `prewarm_seconds = 10`、`run_seconds = 60` 分别控制预热和正式测量；
写入节点配置的 `benchmark_prewarm_seconds`、`benchmark_run_seconds`。`prewarm_seconds = 0` 关闭预热。
两个值保存到 case plan、配置快照和报表中，resume 使用原计划。count 模式也可以先按秒预热，
之后重新计数，执行配置的正式事务尝试数。

流程为：preload → 全节点重置两类统计 → 真实事务预热 → 全节点完成在途事务/RPC →
各节点排空日志 → 重置计算/存储测量统计 → 同步开始正式测量。
worker 在事务边界暂停，重置 DTX 累积时间、延迟和事务计数；保留原 worker、随机序列、
ID 复用窗口和事务 ID 生成器。预热产生的业务修改保留，不恢复数据库或缓存。
开始正式测量后每两秒输出 TPS，事务收尾完毕时补输出一次。设备 IOPS 和带宽共用各计算节点 TPS 时间段的交集。
默认 60 秒后停止发起事务，已发起事务正常结束；TPS 与结束边界的统计口径沿用现有实现。

逐页成本按采集窗口记录在 `<case>/<模式>/page_cost_*.tsv`，纯 2PC 默认在预热结束后自动采 10 秒，
Hybrid 按三个阶段分别输出。每个请求节点对每页分为本地读写（`local_rw`）、所有权转移（`ownership_transfer`）和 2PC 远程读写（`2pc_remote_rw`）。远程读写包含冲突请求。耗时单位统一为微秒，`us_per_call = total_us / count`。所有权转移行的日志等待均值也以 `count` 为分母。同一请求节点对每个已观测页面固定输出三行。每行分别列出该分支的行锁申请次数、累计耗时、每次申请的平均耗时、拒绝数及其中收到其他计算节点推页后被拒绝的请求数。零样本分支保留，均值分母为零时留空。远端行锁时间已含在远程访问时间内。
页面持有统计继续包含预热，保存在各节点的 `page_hold.tsv.gz`。
配置及文件命名见[逐页成本文件](HYBRID_GROUP_OPTIMIZATION_PLAN.md#逐页成本文件)。

### 2026-12-04：Hybrid 按需采集

逐页成本现在仅在 meta server 发起采集后启用，周期字段为
`hybrid_collect_epoch_id`。原有事务时间分解、吞吐与普通持有访问监控不依赖此开关。
停止时不补报未释放页，也不拆分持有期；本轮已接纳事务可继续完成后上报。
入口、文件和实现边界见 [实施方案当前实现](HYBRID_GROUP_OPTIMIZATION_PLAN.md#0-当前实现meta-server-控制按需采集)。
下文 2026-11 的逐页“始终采集／包含预热”说明保留为历史口径；当前窗口文件
带采集周期 ID，不可跨周期直接做差。旧 MIX 选择器自己的历史更新逻辑保留。

2026-12-05 新增 `hybrid` 模式的三阶段入口，详见实施方案。`remote_read/write` 仍是
调用方观察到的取行调用。页面成本只记录本节点作为 Home 的访问：参与者替远程请求
获取页面不另存成本，已包含在 Home 的 remote_* 中。普通 Fetch 时间分解和持有次数仍包含参与者工作。
`hybrid/phases.tsv` 分别记录基线、随机固定、优化后窗口；普通 stats.log 覆盖整轮运行，
不能作为仅优化后结果。事务摘要新增 rule_version，保证同一事务使用一份不可变规则。

### GPLM 持有摘要已移除（2026-12-04）

`297b1ef` 引入的 unlock 持有摘要汇总链路已删除。当前由计算节点直接向 meta server
提交事务观察和 PageCostStats，不再维护 GPLM HoldHistory、统计 hold_epoch 或 DTX
持有期去重，不再生成 gplm_page_hold.tsv 或采集目录中的 page_holds.tsv。
普通 `nodeN/page_hold.tsv` 和 `stats.log` 的 page_hold_stats 保留，仍统计本地 Fetch 复用；
权限交接、锁等待和日志等待的监控保持原口径。

### 逐页成本与复用（2026-11-23）

每个计算节点的 `PageCostStats` 集中保存页面成本和持有历史：按表分配页面数组，
使用 64 个分区锁。页锁只报告持有结束事件，统计不进入数据页或 WAL，缓存淘汰不删除历史。
普通 Lazy、2PC、Cornus 路径直接采集，不要求开启旧 MIX 选择器；原时间分解保持独立。

每个节点新增 `page_cost.tsv`，与 `page_hold.tsv` 按 `(table_id, page_id)` 关联。
只输出有样本的行；没有样本代表未观察到该路径，不补零成本或节点平均值。

| operation | access / outcome | 口径 |
| --- | --- | --- |
| lazy_acquire | read / write / upgrade；success | 本次 Fetch 发起了权限申请，包含本地等待、协调、推页或存储读页，不等于纯网络迁移 |
| lazy_local | read / write；success | 本次 Fetch 未发起权限申请，仍可能等待其他本地线程完成获取或释放 latch |
| remote_fetch | read / write；success / conflict | 发起端 GetDataItem 调用与原有远程访问计时一致，含返回后的数据提取；不含外层收到冲突后的处理 |

Lazy 的两类成本均排除 Commit 阶段，与持有访问计数一致；包括 Begin、Execute、Abort 和未标记阶段。
`count`、`total_ns` 是包含预热的模型累计观测；`recent_ms` 是逐次 EWMA，使用已有 `ewma_alpha`，
长于 `history_ttl_ms` 的采样间隔会重置均值。`last_sample_ns` 是本机单调时钟，
不能跨机器比较；输出的近期均值是最后一次更新值，不能视作一直有效的预测。
`local_lock_ns`、`page_transfer_log_wait_ns/count` 仅对 lazy_acquire 有意义，其余行输出 0。
分解直接复用现有计时，不额外发送 RPC；总耗时减日志等待也不能解释为纯网络时间。

可按以下关系对账：最终逐页 `lazy_acquire + lazy_local` 的次数等于模型持有历史中的
`completed_accesses + active_accesses`。开启预热时，先减去 `page_cost_prewarm.tsv` 的
累计基线，再与正式阶段的非 Commit Lazy 路径次数、耗时对齐；remote_fetch 的
success/conflict 次数和耗时也按同样方式减基线后与正式远程访问统计对齐。
关闭预热时直接对账，无需差分。完整预热及冷热页面实验见
[事务预热与全缓存逐页成本实验](PREWARM_PAGE_HEAT_EXPERIMENT_20261123.md)。

保留 `page_cost_model.h` 文件名，原 `Model` 类明确命名为 `PageCostModel`，
保留旧选择公式和配置名称；它需要的历史也由 PageCostStats 保存。
旧选择器的 acquisition 历史还包含本地权限不可立即使用时的等待及 Commit 阶段采样，
故与新导出的非 Commit、实际权限申请成本分开保存，避免悄悄更改旧选择口径。
旧 `max_entries` 配置只保留解析兼容，不再控制逐页历史容量；容量随各表页锁数组，
不再 FIFO 淘汰历史。没有引入机器学习、复用预测或新的混合选择规则。

服务器验证结果保存在 `result/page_cost_stats_20261123/`：YCSB、SmallBank 的
Lazy/2PC/Cornus/Cornus-opt，以及旧 MIX 选择器短测完成；最终命名版本又复验了两负载
Lazy/Cornus 和 YCSB MIX。共核对 57 份节点输出，逐页成本次数、耗时、日志等待及持有
访问数与原汇总一致。三个计算节点的 bRPC 连接均观察到 `rdma_state=ON` 和
`handshake_state=ESTABLISHED`。服务器编译及两个已有成本模型测试通过；本地未运行测试。

每节点 8 worker、θ=0.6、local_ratio=0.5、写比例 0.8、10 秒短测中，ID 复用概率
从 0 提高到 0.9，YCSB 的已结束持有期平均访问数从 2.01 增至 8.16，SmallBank 从
1.74 增至 6.34。这验证集中采集后仍能反映复用变化，不作为吞吐收益结论。
TPC-C 与交互式路径本轮仅编译，未做运行验证。日志仍有此前已有的收尾提示
`Fail to shutdown remote server`，未发现新的断言或检查失败。

集群 IP 也在脚本前部配置：`compute_server_hostnames` 按顺序对应计算节点 0、1、2，
`remote_server_host` 是同机部署的 `storage_pool` 和 `remote_node` 地址。
镜像克隆后的实际 IP 以脚本顶部配置为准。修改地址时直接编辑这两个变量；
RDMA 使用对应启用 ERI 的网卡地址。
脚本将这些地址同时用于 SSH、部署、计划配置快照以及下发的 `compute_node_config.json`，
无需再手动修改 JSON 中的 IP。其他配置仍从 JSON 读取，源码目录的 JSON 不被改写。
直接启动 C++ 程序时仍使用它所在目录的 JSON。更换集群地址后应创建新计划。

当前脚本默认先跑 YCSB，再跑 SmallBank，两轮都用 Lazy。每轮 3 个计算节点，每节点 2 个线程，
测量 60 秒，合计 2 分钟，另加部署、编译和初始化时间。两轮均使用 Zipf theta 0.60 和 NO_WAIT。
写比例 0.8 在 YCSB 中对应每笔事务 2 读、8 写，在 SmallBank 中对应 20% 的 Balance 和 80% 的写事务类型。
本地事务比例参数为 0.5。当前生成器从 0 至 99 抽数，0 至 50 按本节点选键，51 至 99 允许从全部节点选择。
保持 `generate_log=1`、`parallel_page_fetch=0`，
确认节点正常结束、计时覆盖完整，并比较 `stats.log` 的 execute、commit、abort、other 和 total。
直接在脚本顶部 `modes` 选择协议，不再手动切换同名 2pc 结果背后的开关。
短测用于验证环境和统计，不据此作性能结论。
修改脚本参数后直接运行会创建新计划；续跑旧计划仍使用旧计划的参数。

| 模式 / 结果目录 | Prepare 完成条件 | 协调者决议日志 | 最终 Commit |
| --- | --- | --- | --- |
| `lazy` | 单节点提交 | 不适用 | 本地提交等待 |
| `2pc` | 完整写集持久化后，等待参与者 YES | 等待 | 等待全部 Prepared Commit RPC |
| `2pc-cornus` | 同上，等待参与者 YES | 省去 | 同上 |
| `2pc-cornus-opt` | 存储汇总持久化 YES，通知协调者 | 省去 | 同上 |

三种 2PC 都沿用新基线完整 Prepare 写集，多写参与者的最终 Commit 不再单独等待结束日志。
单写参与者快速路径保持不变。`2pc-cornus` 是本次补齐的中间正常路径，
用于分离“省去决议日志”与“存储通知”两项收益；尚未实现完整 Cornus 的 LogOnce、故障恢复和接管。
脚本下发 `local_compute_node.two_pc_variant`，并同步旧 `cornus_prepare_commit` 字段。
直接启动旧配置时仍兼容原开关（0=2pc，1=2pc-cornus-opt）；显式模式优先。
`mix` 的分布式分支默认使用 `2pc-cornus-opt`：未配置 `two_pc_variant` 时，`SYSTEM_MODE=4`
不再受旧 `cornus_prepare_commit` 开关影响；`test_multi_node.py` 也会为 `mix` 显式写入该变体，
避免继承上一模式残留的值。`hybrid_cost_model.enabled=1` 仍只按 baseline 2PC 标定：
未显式指定变体时 `mix` 自动回退 `2pc` 并在启动日志给出 warning，显式指定 Cornus 变体则启动失败。
`stats.log`、`comparison.csv` 使用独立模式名；comparison 另列 execute、commit、Prepare、Backup 和最终 Commit 耗时。

首次部署会先创建目标父目录，再将源码复制到明确的 `Hybrid_Cloud_MP` 目录；
通过 `cmake -S ... -B ...` 创建并配置构建目录，不要求镜像预先带有 build 目录。
计算节点只编译 `compute_server`，服务节点编译 `storage_pool` 和 `remote_node`。


## Case plan 与目录

参考 `run_fastlog_iteration.sh`，先将完整实验计划写入文件，再按 case 顺序执行。
每个 case 表示一组负载参数，负载名统一使用 ycsb/smallbank/tpcc 小写，
下面按 lazy/2pc/mix 等模式分别存结果。已有计划继续使用其保存的目录名。
同一个 case/mode 只执行一次，不创建负载分类、round、repeat 或 legacy 目录。

```text
result/benchmark_results_<运行时间>/
  case_plan.tsv                  # 带列名的完整计划；编号从 001 开始
  case_plan.md                   # 同一份计划的可读表格
  case_status.tsv                # 每个 case/mode 的执行状态
  config.json                    # 基础配置、源码指纹、计划指纹（去除凭据）
  comparison.csv                 # 每个已完整结束的 case/mode 一行
  case_001-ycsb-t10-theta0.95-lr0.5-wr0.9-mix_thres0.2-topn100-lock1/
    lazy/
      metadata.json
      stats.log
      summary_human.txt
      summary_matrix.txt
      node0/result.txt
      node0/compute.out           # 实时运行日志，含每 2 秒的 TPS 采样和标准输出/错误
      node0/effective_config.json
      node1/...
      node2/...
      storage/storage_timing_stats.txt
    2pc/...
    mix/...
  case_002-ycsb-t10-theta0.95-lr0.5-wr0.5-mix_thres0.2-topn100-lock1/...
  case_013-smallbank-t10-theta0.95-lr0.5-wr0.9-mix_thres0.2-topn100-lock1/...
```

模式来自生成计划时的 `modes`，只创建实际执行的模式目录；上图展示可用的组织形式。
完整参数包括节点数和每线程尝试数保存在 case_plan.tsv，不依赖解析目录名。
目录名中的 `mix_thres0.2` 表示混合模式的选择阈值，`theta0.95` 表示负载的 Zipf 参数。
运行时长和尝试数保留在计划与报表中，不写入目录名。
summary_human.txt 继续使用原来的 key=value 字段结构（其中 round=0 仅为字段兼容），
stats.log 和 comparison.csv 使用 case_id。旧 final_human/final_matrix 的跨参数平均不再生成。
历史结果不移动，tools/benchmark/report.py 仍能读取历史原始结果。
旧版绘图和专项比较脚本已移除，新计划的比较数据统一使用 comparison.csv。

## TSO 和 undo 耗时

事务身份现为 `TxnId = (home, local)`：节点号加本地事务编号。Begin、TIT 查找、版本 creator、参与者 MVCC Context 和 undo 的事务身份均不再保存或比较 epoch 字符串。数据库身份仍用于打开/恢复校验和 undo 物理页命名；同一数据库重启时从恢复结果接续本地事务编号。本轮不改变快照可见性、行锁或 Cache Fusion 协议。

2026-12-06 的数值事务 ID 修改同时缩小了行头：`RowFields` 为 80 字节，`DataItem` 为 152 字节；主行/文件格式为 MVC3/RMV3，undo 页与完整记录格式为 3、紧凑 redo 为 4。各节点需统一更新二进制，旧格式数据需重新生成；不支持用本版直接续跑旧数据文件。

Lazy、2PC、mix 和 Hybrid 的事务均向 `remote_server` 获取时间戳。每笔事务在 Home 节点 Begin 时取一次快照 S，参与节点复用同一事务的 S。写事务提交时申请 C，只读提交不申请 C。从旧协议升级时整集群停机并统一替换二进制。SQL 重启时沿用数据库 WAL 和 remote_server 工作目录，`mvcc_tso.watermark` 保存预留编号上限。

`compute_node_config.json` 中的 `local_compute_node.mvcc_commit_ts_push` 默认开启。
在 Home 处理首次取号回复前，读者可提高提交下界并读旧版本。若候选号不大于下界，写者补取一次。
设置为 `false` 后只保留写事务自身快照提供的下界。每个计算节点在 `result.txt` 输出实际开关值。

| 输出字段 | 计时范围 |
| --- | --- |
| `tso_snapshot_rpc` | Begin 向 remote_server 取 S，在调用端从进入取号函数到拿到回复 |
| `tso_commit_rpc` | 向 remote_server 申请写事务时间戳的所有请求，包含补取 |
| `tso_commit_retry` | 因读者提高下界而补取的请求，已计入上一行 |
| `commit_wal_wait` | 写事务带 C 的提交记录从入队到拿回持久化应答 |
| `tit_local_commit` | 在 home 把事务标记为已提交并通知等待者 |
| `tit_status_rpc`、`tit_pending_wait` | 跨节点查创建者状态的往返耗时、在创建者节点等待确定状态的耗时 |

`stats.log` 的 `mvcc_commit_ts_push` 表汇总各节点的 `tit_push_bypass_count`、首次取号数、补取数和补取百分比。
读者计数按 Home 状态查询统计，只计 S 高于写者快照且借助提高后的下界提前返回的查询，包含补取期间复用下界的查询。
同一事务可能查询多次。补取百分比为 `100 × 补取数 / (取号总数 - 补取数)`，无首次请求时显示 N/A。
`comparison.csv` 对应字段为 `tit_push_bypass_count`、`tso_commit_retry_count` 和 `tso_commit_retry_pct`。

每个计算节点的 `node*/result.txt` 记录 `*_count` 和累计 `*_ns`。终端和 `stats.log` 的 `mvcc_timing` 表列出 `calls`、`total_ms`、`us_per_call` 和 `us_per_attempt`。跨节点的每次调用均值为累计纳秒之和除以调用次数之和，再除以 1000。每次尝试分摊值的分母包括回滚。调用数为零时，每次调用均值显示 `N/A`。`summary_human.txt` 和 `comparison.csv` 也包含两种取号的 `*_us_per_call`。

| undo 环节 | 指标 |
| --- | --- |
| 写入 | `undo_begin` 开启或复用事务的 undo 段，`undo_admit` 检查或预留容量，`undo_append` 追加旧版本，`undo_redo_enqueue` 为 undo 页生成 redo 并入队，`undo_page_apply` 更新页并标脏，`undo_seal` 封口 |
| 读历史 | `mvcc_visible` 完整的版本可见性解析，`undo_history_step` 向前走一个版本，`undo_read` 读取一条 undo 记录，含历史读和回滚 |
| 回滚 | `undo_rollback_step` 统计主动沿事务链撤销或 Lazy 接手写者缓存未命中后沿行链恢复的一步。本地镜像恢复和缓存命中不走 undo 链。`undo_rollback_read` 仅统计主动沿事务链读取的时间，接手写者的行链读取计入 `undo_read`。 |
| 页与 WAL | `undo_fetch` 获取 undo 页，包含本地命中和取权限；`undo_wal_wait` 统计脏 undo 页交接或淘汰时的 WAL 等待，原始次数字段为 `undo_wal_waits` |
| 存储回放 | `storage_undo_redo` 提交 undo 页 redo 给回放器，包含当场完成的应用；`storage_undo_validate` 在回放行更新时验证它引用的 undo 记录。原始值在 `storage/storage_timing_stats.txt` |

每个负载目录的 `stats.log` 还包含 `undo_activity` 表，逐行显示计算节点的原始值和集群合计，包括已分配页数 `undo_pages`、页淘汰次数 `undo_evictions`、取权限次数 `undo_permission_transfers`、远端取页次数 `undo_remote_fetches`、容量拒绝次数 `undo_capacity_rejects`、当前已获准但尚未分配首页的预留数 `undo_admitted_reservations`，以及遍历的历史版本总步数 `mvcc_history_steps`。

表中 `end gauge` 是负载结束时各节点的状态，已分配页数包含预热留下的页。`counter` 是累计发生次数。字段实测为零时显示 0，缺字段的节点显示 `N/A`；只要缺少一个预期节点或该节点的某项数据，该项集群合计也显示 `N/A`。未使用 MVCC 的负载和旧版结果也展示两张表，便于按同名字段查找。

完整事务、可见性解析、读记录和取页的计时彼此嵌套。存储的 `storage_page_replay_wait` 包含所有页类型。

## 按数量或时间运行与 TPS

SmallBank 的 SendPayment 在余额不足时不修改余额，仍走正常提交并返回实际提交结果；
长事务中只要有一笔余额不足，整笔长事务都不修改余额。取数和加锁流程保持不变，
业务余额不足不再触发回滚，执行或提交失败仍按实际结果统计。

原有三个负载循环只支持每线程固定尝试数，原 TPS 输出由 TxExe 触发，
且最终 throughput 是各线程 TPS 之和。现在 YCSB、SmallBank、TPCC 均支持：

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| run_mode | time | count 按每线程尝试数；time 按测量时长 |
| run_seconds | 30 | time 模式的测量秒数；该模式忽略尝试数上限 |
| prewarm_seconds | 10 | 事务预热秒数；0 关闭，不计入正式测量 |

这些配置可在 test_multi_node.py 中设置；run_mode/run_seconds 也可用命令行参数覆盖，
生成计划时固定下来。远端对应 local_compute_node 中的 benchmark_run_mode、
benchmark_run_seconds、benchmark_prewarm_seconds。TPS 输出间隔固定为 2 秒，无需配置。
JSON 中显式保存默认值，手动启动计算程序时直接使用它们；通过 test_multi_node.py 运行时，
以脚本配置生成的 case plan 为准，启动各节点前将该 case 的值写入远端 JSON。
因此日常从脚本跑实验只需改脚本前部配置，不必同时改两处。

参考 MP-Router 的独立周期采样与窗口计数方式，计算节点等本地所有 worker 初始化完毕，
再统一开始计时。控制线程每隔约 2 秒采样一次，即使工作线程全在等锁也会输出 0 TPS。
日志采用 MP-Router 的逐行风格，以节点本地日期时间开头（精确到毫秒），
显示节点编号、提交 TPS、完成 TPS、累计提交/回滚数，不打印采样间隔或阶段标签。
TPS 仍使用实际经过的单调时钟时长作分母；末尾另输出不足一个周期的尾段。
committed_tps 为成功提交增量/经过秒数；completed_tps 包括回滚。
控制脚本将计算节点输出实时写入结果目录中的 nodeN/compute.out 并刷新文件，不在终端打印节点 TPS。
结束后采集节点完整 compute.out，最终 TPS 汇总写入 stats.log。不再单独生成 tps.log，也不添加 [TPS] 前缀。

内置负载每个工作线程顺序执行事务，完成当前事务后才发起下一笔，没有预生成的大批事务队列。
time 到期后停止发起新事务，在途事务继续收尾。正式汇总 committed_tps 为
**截止前完成的提交数 / 配置的测量秒数**，截止后的提交只进入 final_commits，
不回填窗口 TPS。stats.log 的 node_throughput 显示测量时长、收尾时长、窗口计数、
最终计数；throughput_summary 的 sum_node_window_tps 为各节点窗口 TPS 之和。
预热结束经全节点屏障放行后，各节点按本机单调时钟开始测量；网络和调度仍会带来少量起跑偏差。
跨截止点的采样段可能包含两侧的事务，
最终汇总单独使用按完成时刻判断的窗口计数，不对实时采样行求平均。

每个工作线程完成当前事务后检查时间，到时便退出负载循环；主线程等所有 worker 自然结束。
不设置额外的收尾超时，也不因运行时间到期强制终止计算进程。
run_seconds 不包含建库、部署、初始化、预热、事务收尾和结束握手。

事务 breakdown 仍覆盖所有完整结束的尝试，包含收尾阶段，不能直接拿窗口提交数作为它的分母。
time 模式的旧延迟百分位仅保留每线程最先完成的最多 100000 个成功事务样本，
并非整个时间窗口的无偏样本；事务计数和新 breakdown 累计值没有此上限。

## 时间口径

新编译的计算节点使用单调时钟：每次从 TxBegin 入口开始，到提交/回滚完成结束。
主表分母是**已完整测量的事务尝试数（成功 + 回滚）**，不是 commit log 数，
不是 TxExe 调用数，也不是只除以成功提交数。coverage_pct 检查测量数与负载尝试数是否一致。

- begin：清理前次事务、初始化、获取开始时间戳等。
- execute：所有 TxExe 调用之和；同一事务多次调用也只算一次事务。
- commit：TxCommit 内耗时，包括该函数内部提交失败后的收尾。
- abort：显式 TxAbortWorkLoad 内耗时，与 execute/commit 计时不重叠。
- other：端到端减去上述四项，包括 workload 在 DTX 调用外的 key 生成、业务计算和计时开销。
- total：端到端平均耗时；五项相加应等于 total。

execution_path_timing 对 eager/lazy/2pc/single/mix_lazy/mix_2pc 分别统计，
**各行除以本路径的完整尝试数**，包含执行期回滚。outcome_latency 则按成功/回滚各自的数目计算。
execution_path_timing 放在 commit_path_stats 之后、混合策略统计之前，便于对照 MIX 的实际执行路径。
page_access_stats 只展示操作总次数及每次事务尝试的平均次数（包括回滚），不再重复展示时间；耗时见 time_details。
报告在 run_settings 后依次展示 node_throughput、outcome_latency、txn_time_breakdown、time_details、page_access_stats，再展示页面持有、提交路径、混合策略及日志统计。txn_summary、throughput_summary 和 node_summary 放在末尾供核对总量。
路径在事务收尾时按实际选择确定；mix_2pc 不等于一定执行多参与者 Prepare。
每条路径也单独列出 other_ms，避免把未落在 DTX 方法里的业务时间遗漏。

time_details 在同一张表内以树形缩进展示三个根节点，不新增表，summary_human.txt 保持原格式：

- transaction_stages：协调者 begin / execute / commit 时间。execute 按处理步骤分解，commit 保留写参与者分类：只读为 0 个实际写参与者；单写分 local / remote；多写为超过 1 个实际写参与者。Lazy 的写事务实际在 home 提交，因此属于 single_writer/local，不能按之前接触过的页面所属节点数误归为多写。
- execute 包含成功与失败尝试，分为 locate_record（索引/RID）、acquire_page（业务页获取）、check_record（复制、锁及可见性/SI 检查）、update_record（业务回调、undo、安装及 redo）、release_page 和 other。update_record 下再列 undo 与 other。新增 `stats_execute_*_ns` 在 home 的 DTX 中累计，以最内层操作归属计时；例如检查旧锁时重新取页/释放页面，会暂停检查计时，不重复相加。commit 只统计进入 TxCommit 的事务，包含该函数内失败收尾。
- 2PC 的顺序代执行计为 remote_access（请求至返回）；同节点记录服务计为 local_record_access，包含其内部定位、取页、检查和释放，不冒充纯取页。并行取数只计 home 的 parallel_fetch_wait，不把工作线程的 RPC 时间之和加到执行延迟。参与者在 prepare 中安装更新，因此其 undo 仍保留在底层诊断中。
- 新分项的 count 均为全部完成尝试数，avg_ms 是每事务分摊，所有一级执行分项之和等于 execute，update_record 的两个子项之和等于该项。旧数据缺少分项时显示 N/A，不能从重叠诊断反推。取页路径分析保留在 lazy_page_paths，移除重复的 lazy_page_access 及其按阶段子行；内部计时边界比包围整个 Fetch 调用的 acquire_page 略窄，原始计数不变。
- multi_writer 的 commit 再分 prepare、decision_log、final_commit、other。前三项使用单调时钟测量互不重叠的实际代码区间；other 为总提交时间减去这三项，包含提交时间戳获取和其余协调工作。Cornus 的 decision_log 为零。
- log_waits：所有节点同步 wait_log_flush 调用的累计等待，细分 commit_log / prepare_log / decision_log / page_log / abort_log。page_log 来自纯同步页面日志等待，不使用混有页面接收/锁等待的旧 wait_log_flush_push_page_time。所有 LSN 等待调用都必须显式指定分类；异步推页调度器挂起时间不包含在该组。
- overlapping_diagnostics：保留原来的取页、锁等待、所有权转移等诊断量。这些行可能互相重叠，不能与事务阶段或日志等待相加。

列为 slice、count、total_s、avg_ms、meaning。事务组 count 为对应路径事务数；Prepare 等子阶段同除以多写事务数；日志组 count 为实际同步等待调用次数（包括目标 LSN 已持久化而快速返回的调用）；诊断组仍按 issued attempts 归一化。零次数时 avg_ms 为 N/A。
父子关系要求 total_s 对账，路径的 avg_ms 需按次数加权；多写提交的子阶段因分母相同，avg_ms 才能直接相加。日志等待有独立的原始总次数和总纳秒计数，与各分类合计校验；参与者可并行等待，因此不能把这一组当成协调者的串行提交时间。
旧结果缺少这些分类耗时和调用次数时保留原 time_details 展示，不从旧的 single_txn_count（包含只读）推算新分类。原始 result.txt 字段继续保留，新增 stats_commit_* 和 stats_log_wait_* 字段。

`mvcc_timing` 不再重复显示已在主表中的 txn_begin、txn_commit、tso_snapshot_rpc；已有日志分解时也不重复 commit_wal_wait。新版 Lazy 把执行期 undo 放到 update_record 下，不再重复 undo_append。更细的版本状态查询、undo 取页/编码/应用及存储回放计时继续保留；这些是重叠诊断，不能再次加到 execute。

旧二进制仅有累计阶段计时：可计算每次 issued attempt 的阶段时间；端到端、other、
按执行路径的时间均为 N/A。不可从现有几项凑出 total。
旧 throughput 是各线程吞吐之和，报表明确标注 legacy_sum_worker_tps；
total_time_seconds 是各工作线程运行时长的平均值，不是整个实验墙钟。

## 汇总规则

计数/累计耗时相加；均值用累计耗时除以对应次数；回滚率用总回滚/总尝试；
最大值取最大值。各节点百分位不能平均，故保留节点 P50/P99，集群百分位为 N/A。
缺失字段/存储统计/旧二进制未采集的字段显示 N/A；缺失计算节点时集群数值也显示 N/A。
日志构造次数不代表真正落盘次数，尤其 generate_log=0 时。

config.json 是源配置快照；nodeN/effective_config.json 是命令行覆盖后的远端实际配置。
旧结果中的 run.json 仍可读取和续跑。
源码指纹不证明部署二进制一致；只有重新构建的新二进制才输出 stats_schema_version 与新计时。
本次不改变日志、事务、锁或持久化协议。

## 生成、执行与续跑

```bash
# 只保存计划，不连接远端、不编译、不压测（可省略 --result-dir 使用时间戳目录）
python3 test_multi_node.py --plan-only --result-dir result/my_plan

# 生成每个模式测量 60 秒、每 2 秒输出 TPS 的计划
python3 test_multi_node.py --plan-only --run-mode time --run-seconds 60 \
  --result-dir result/time_60s

# 执行或续跑这份按时间运行的计划
python3 test_multi_node.py --resume-result-dir result/time_60s

# 查看 case_plan.md 后，执行这份计划；中断后再次使用同一命令即可续跑
python3 test_multi_node.py --resume-result-dir result/my_plan

# 从 case 007 开始，仍跳过已经完整结束的模式
python3 test_multi_node.py --resume-result-dir result/my_plan --resume-from-case 7

# 仅打印计划，不创建任何结果文件
python3 test_multi_node.py --dry-run

# 不带参数：生成新的时间戳计划，然后开始执行
python3 test_multi_node.py

# 重新生成报表，支持新旧目录；不改写旧摘要
python3 -m tools.benchmark.report result/my_plan
```

续跑直接读取保存的 case_plan.tsv：即使修改了脚本顶部的负载、线程数、模式或参数扫描列表，
原计划的编号、参数和模式也保持不变。基础配置或数据库源码改变时会拒绝混用结果；
需还原配置/源码，或创建新计划。计划文件也有指纹校验，不应在执行中修改。

case_status.tsv 中的 pending/running/complete/failed/interrupted 分别表示未开始、运行中、
已完成、失败和用户中断；完成标记存在但结果丢失/不完整时显示 incomplete。
完成判断需要匹配的元数据、非空摘要/stats.log/节点 compute.out，以及所有节点完整的最终计数。
按数量模式要求达到计划尝试数；按时间模式校验测量秒数，不要求达到固定事务数。
程序被杀或机器掉电留下 running，也会在续跑时重跑该模式；已经完成的其他模式保留。
未完成模式重新运行时，清理该模式的旧采集文件，避免混入上次的半份结果。
关键计划、状态和完成元数据通过临时文件、fsync、原子替换保存；同一计划禁止并发执行。
`.run.lock` 是同一结果目录的进程互斥锁文件，防止两个脚本同时运行同一计划。
进程退出时系统释放锁；空文件可以保留，文件存在不代表实验正在运行。

RESUME_FROM 环境变量仍是 --resume-result-dir 的别名。
需要主动重跑已完成项时可用 --rerun-completed（或 SKIP_COMPLETED=0）。
AUTO_BOOTSTRAP=0 沿用原脚本的含义：使用已部署的程序，跳过部署和编译；
默认 AUTO_BOOTSTRAP=1。计划预览以及全部完成后的续跑都不会部署或连接集群。
使用已部署程序时，先重新编译本轮修改，再执行实验。
续跑不允许用命令行覆盖已保存的停止策略，应创建新计划。
旧目录没有 case_plan.tsv，只支持生成报表，不自动转换成可续跑的计划。
存储统计在每个模式启动前清除旧文件，结束后收集；缺失时报告 N/A。

## Python 文件职责

本次将独立的 benchmark_plan.py 合回 test_multi_node.py：计划、续跑、配置、远端启动与采集
都由同一个运行入口负责。报表实现放在 tools/benchmark/report.py，由主脚本自动调用；
也可通过上述模块命令独立生成报告。
旧版绘图和专项比较入口已删除，不建立 legacy/archive 代码目录。
独立交互压测客户端 interactive_bench_loadgen.py 属于另一条运行流程。

## 验证

此类修改以服务器上的真实编译和运行验证为主，不因本地缺少运行环境增加模拟测试文件。
在服务器的独立目录中完整构建，确认空闲后运行少量真实 case，核对：

- 按数量模式能达到计划尝试数，按时间模式能在截止后停止发起新事务。
- 每个计算节点约每 2 秒输出 TPS，最终窗口计数和原始结果一致。
- 到期后当前事务自然结束，收尾事务单独计数，不计入窗口 TPS。
- 中断后可以使用原计划续跑，已经完整结束的模式被跳过。

语法检查或计划预览不能代替真实负载验证。

2026-10-22 已在真实集群验证提交 99837f2：31 上完整构建 compute_server、storage_pool、
remote_node，部署到 31/32/33 三个计算节点与 34 存储/元信息节点。
采用 YCSB lazy、每节点 2 个线程、generate_log=0：

- 时间模式：各节点测量 10 秒，约每 2 秒输出 TPS，全部自然结束并返回 0。
  窗口内提交 9749 笔，收尾另完成 6 笔；节点窗口 TPS 之和为 974.9。
  总尝试 10587 次，breakdown 覆盖率 100%。
- 数量模式：每线程 100 次，各节点均完成 200 次尝试，全部正常结束。
- 再次续跑已完成的时间计划，直接跳过，没有重启集群。

服务器结果位于 result/timed_smoke_20261022 和
count_smoke_20261022。以上为功能短测，不代表正式性能结论；本次未验证其他模式、负载、
开启日志、等待锁策略或中途故障恢复。

### 2026-11-04 阿里云首次部署与短测

压测主机运行控制脚本、storage_pool 和 remote_node；
另外三台主机为计算节点。开发目录为 $PROJECT_ROOT，
部署目录为 $DEPLOY_ROOT。

首次部署失败的原因是 scp 仅指定父目录，父目录不存在时源码落在 $DEPLOY_PARENT 本身，
构建命令却进入 $DEPLOY_ROOT/build。脚本已修复为先创建父目录、
复制到完整项目路径，再用 cmake -S/-B 创建构建目录。构建输出先读取再等待退出，失败时保留输出尾部。
开发节点已安装 python3-paramiko 和 sshpass；四台机器原有 BRPC 和编译工具可用。

已通过脚本完成清理、复制、四节点编译、启动、采集全过程。结果保存在 压测主机：
result/benchmark_results_20261104_132649。
YCSB、SmallBank 各运行 Lazy 和新基线 2PC，每节点 2 线程、20 秒，日志开启，
cornus_prepare_commit=0。四次运行全部 complete，12 份节点结果齐全，计时覆盖率均为 100%。
短测只验证环境、路径和统计，不作为正式性能结论；当前未验证优化版 2PC。

### 2026-11-04 四模式时间分解探索（半小时）

本次在 压测主机 控制的 3 个计算节点上实跑。每节点 8 vCPU / 32 GB；统一 Debug / -O0 构建，日志开启，NO_WAIT，parallel_page_fetch=0，每次测量 20 秒，无预热。基础刷日志间隔 3 ms，批量触发 16、通知阈值 4；存储 group commit 默认等待 150 us。

模式定义：2pc 是已经前置完整 Prepare 写集、取消多写参与者 Commit 结束日志等待的新基线；2pc-cornus 使用相同 Prepare，但取消协调者 Backup 决议日志；2pc-cornus-opt 进一步使用存储 AllPrepared 通知。两种 Cornus 都是正常路径原型，没有补齐 LogOnce、故障恢复或接管。单写参与者路径不变。

负载参数 local_ratio=0.5 是近似本地事务比例，并非每条记录有一半本地访问。YCSB 的 wr0.8 对应每事务 2 读 8 写；SmallBank 对应约 80% 写事务。不要混淆两种负载的写比例含义。

时间均为 ms/完整尝试（成功+回滚），按节点累计时间/累计次数计算；总时间包含 begin、execute、commit、abort、other。高冲突时这些值不是仅成功事务的延迟。TPS 是节点测量窗口 TPS 之和。

| 负载 / 每节点线程 / θ | Lazy E / C | 2PC E / C | Cornus E / C | Cornus-opt E / C |
| --- | ---: | ---: | ---: | ---: |
| ycsb / 2 / 0.6 | 0.823 / 3.799 | 0.397 / 4.714 | 0.370 / 3.138 | 0.382 / 3.194 |
| ycsb / 10 / 0.6 | 1.530 / 3.143 | 0.413 / 5.209 | 0.436 / 5.711 | 0.431 / 6.054 |
| ycsb / 10 / 0.95 | 7.134 / 2.329 | 0.299 / 2.176 | 0.324 / 1.832 | 0.328 / 2.168 |
| smallbank / 2 / 0.6 | 0.218 / 3.122 | 0.159 / 3.676 | 0.146 / 2.812 | 0.146 / 2.837 |
| smallbank / 10 / 0.6 | 0.236 / 2.472 | 0.129 / 3.418 | 0.131 / 2.588 | 0.130 / 2.657 |
| smallbank / 10 / 0.95 | 1.755 / 3.552 | 0.125 / 3.335 | 0.127 / 2.530 | 0.127 / 2.654 |

| 负载 / 每节点线程 / θ | Lazy TPS | 2PC TPS | Cornus TPS | Cornus-opt TPS |
| --- | ---: | ---: | ---: | ---: |
| ycsb / 2 / 0.6 | 1283.05 | 1145.60 | 1661.75 | 1639.70 |
| ycsb / 10 / 0.6 | 5908.85 | 4777.20 | 4393.50 | 4168.05 |
| ycsb / 10 / 0.95 | 1077.30 | 2837.25 | 3728.15 | 3519.25 |
| smallbank / 2 / 0.6 | 1792.15 | 1561.15 | 2023.15 | 2005.95 |
| smallbank / 10 / 0.6 | 11024.05 | 8429.90 | 10990.80 | 10724.30 |
| smallbank / 10 / 0.95 | 5461.35 | 8307.70 | 10888.20 | 10418.75 |

初步结论：

- 低并发下，取消协调者 Backup 已足以让 Cornus 超过 Lazy。YCSB 基线 Backup 约 1.59 ms/尝试，取消后提交从约 4.71 降到 3.14 ms；不要把这一收益全部归因于存储通知。
- 10 线程强热点 θ=0.95 下，Lazy 执行耗时明显增加：YCSB 约 7.13 ms，2PC 约 0.30 ms；两者回滚率都约 58%，不能只用回滚次数解释差距。SmallBank 也出现类似执行阶段差额。
- 10 线程、中等热点下，Lazy 在两轮 YCSB 中都领先；SmallBank 的 Lazy 与普通 Cornus 接近持平。这组探索存在不同的优势区域，不能由低并发短测推出“优化 2PC 总能替代 Lazy”。
- 主矩阵六组条件均未看到存储通知版超过普通 Cornus。当前毫秒级持久化/组批等待大于可节省的通知转发成本；最终 Commit 仍可能等待参与者本地准备状态。该解释是待进一步细分验证的机制推断。
- 反向顺序复测中，普通 Cornus 的中等热点 YCSB 从约 4394 升至 5653 TPS，每次 fdatasync 合并的 LogWrite 数从 1.61 升至 2.39；Lazy 与基线 2PC 基本稳定。排序变化同时也是重复运行，不能单独归因为运行顺序，但它证明单次结果不足以确定固定的提交成本。

最后两组核验（YCSB，10 线程，θ=0.6）：

| 实验 | 模式 | TPS | Execute ms | Commit ms | Prepare ms | Backup ms | 最终 Commit ms | LogWrite / fdatasync | fdatasync ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3ms 反向顺序 | 2pc-cornus-opt | 4142.100 | 0.433 | 6.127 | 2.787 | 0.000 | 0.144 | 1.500 | 1.525 |
| 3ms 反向顺序 | 2pc-cornus | 5653.050 | 0.439 | 4.378 | 1.998 | 0.000 | 0.090 | 2.388 | 1.604 |
| 3ms 反向顺序 | 2pc | 4723.100 | 0.411 | 5.277 | 1.566 | 1.795 | 0.095 | 2.990 | 1.578 |
| 3ms 反向顺序 | lazy | 5909.650 | 1.539 | 3.139 | 0.000 | 0.000 | 0.000 | 2.994 | 1.540 |
| 1ms 刷日志间隔 | lazy | 5943.850 | 1.535 | 3.111 | 0.000 | 0.000 | 0.000 | 2.995 | 1.527 |
| 1ms 刷日志间隔 | 2pc | 4686.450 | 0.373 | 4.291 | 1.125 | 1.290 | 0.066 | 2.988 | 1.567 |
| 1ms 刷日志间隔 | 2pc-cornus | 4923.850 | 0.432 | 5.072 | 2.346 | 0.000 | 0.085 | 1.916 | 1.552 |
| 1ms 刷日志间隔 | 2pc-cornus-opt | 4147.050 | 0.432 | 6.097 | 2.773 | 0.000 | 0.140 | 1.501 | 1.520 |

1 ms 核验没有改变“Lazy 在该 YCSB 条件下领先、存储通知未显示收益”的结论。
普通 Cornus 为 4923.85 TPS，处于两次 3 ms 运行的 4393.50 与 5653.10 之间，
每次刷盘合并 LogWrite 数也处于中间（1.92）；这不能证明仅调短刷新间隔就能解决波动。
基线 2PC 的 commit/尝试从约 5.21 降到 4.29 ms，但回滚率从 6.36% 升至 18.30%，
TPS 没有提高（4777.20 → 4686.45）。阶段平均值必须与回滚率、成功吞吐共同解释。
敏感性组完成后，开发目录的原始 JSON 已原样恢复，基础刷日志间隔仍为 3 ms。

服务器结果目录（均位于 $PROJECT_ROOT/result）：

- `protocol_compare_20261104_t10`
- `protocol_compare_20261104_t10_flush1`
- `protocol_compare_20261104_t10_reverse`
- `protocol_compare_20261104_t2`

当前记录 32 次已完成运行。原始统计摘要及图：result/protocol_exploration_20261104/metrics.json、phase_breakdown.png / .svg。源码修改记录 protocol_changes.patch。

这些是有明确协议边界的探索性实验，不是统计显著性或完整容错结论。下一步应固定构建配置、加入预热并重复少量代表点，优先解释组批/排队如何改变 Prepare 和单写事务日志等待，再评价存储通知增益。

### 2026-11-04 AutoPL 同配置复测

用户将存储节点云盘从 PL0 改为 AutoPL，并报告预配置 IOPS 为 6200。本次在 15:25:40–15:40:53（UTC+8）复跑上一轮主矩阵，共 24 次，72 份计算节点结果全部完整，计时覆盖率均为 100%。云盘规格来自用户报告，本次未通过云控制台 API 独立核验。

保持三计算节点、原二进制（Debug / -O0）、20 秒运行、无预热、日志开启、NO_WAIT、local_ratio=0.5、wr0.8、刷日志间隔 3 ms、批量触发 16、通知阈值 4 和存储 group commit 150 us。2 线程测试 θ=0.6；10 线程测试 θ=0.6/0.95；YCSB、SmallBank 均按 lazy → 2pc → 2pc-cornus → 2pc-cornus-opt 顺序运行。未复跑上一轮反序组与 1 ms 刷日志敏感性组。

运行前后基础 JSON 均与上一轮一致；各模式三个节点的关键生效参数与旧记录逐项一致。使用现有二进制，不重新部署或编译，运行前后二进制哈希一致。清理 ._* 后源码目录指纹与旧记录不同；协议三个 C++ 文件的 Git patch SHA256 与上一轮保存的 protocol_changes.patch 完全一致，且其余受版本管理的核心代码无修改。详见 environment.json。

时间口径：Execute / Commit 是累计阶段时间除以完整尝试数（含回滚），单位 ms；fdatasync 是存储侧实际同步调用平均时间，单位 ms；TPS 是三个节点测量窗口成功 TPS 之和。箭头表示 PL0 → AutoPL；每个条件各一次短测，不作统计显著性判断。

| 负载 / 线程 / θ | 模式 | Execute ms | Commit ms | fdatasync ms | Commit TPS | 回滚率 % |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| ycsb / 2 / 0.6 | lazy | 0.823 → 0.759 | 3.799 → 2.119 | 1.419 → 0.560 | 1283.0 → 2053.8 | 0.26 → 0.25 |
| ycsb / 2 / 0.6 | 2pc | 0.397 → 0.359 | 4.714 → 2.484 | 1.411 → 0.597 | 1145.6 → 2049.0 | 1.17 → 1.26 |
| ycsb / 2 / 0.6 | 2pc-cornus | 0.370 → 0.355 | 3.138 → 1.681 | 1.435 → 0.649 | 1661.8 → 2862.4 | 1.11 → 0.80 |
| ycsb / 2 / 0.6 | 2pc-cornus-opt | 0.382 → 0.360 | 3.194 → 1.703 | 1.443 → 0.633 | 1639.7 → 2825.2 | 0.76 → 0.79 |
| smallbank / 2 / 0.6 | lazy | 0.218 → 0.199 | 3.122 → 1.864 | 1.273 → 0.454 | 1792.1 → 2897.8 | 0.00 → 0.00 |
| smallbank / 2 / 0.6 | 2pc | 0.159 → 0.135 | 3.676 → 2.142 | 1.322 → 0.441 | 1561.1 → 2627.2 | 0.01 → 0.01 |
| smallbank / 2 / 0.6 | 2pc-cornus | 0.146 → 0.125 | 2.812 → 1.556 | 1.324 → 0.451 | 2023.2 → 3556.8 | 0.00 → 0.01 |
| smallbank / 2 / 0.6 | 2pc-cornus-opt | 0.146 → 0.125 | 2.837 → 1.590 | 1.330 → 0.467 | 2006.0 → 3484.4 | 0.01 → 0.01 |
| ycsb / 10 / 0.6 | lazy | 1.530 → 1.255 | 3.143 → 1.895 | 1.539 → 0.772 | 5908.9 → 8827.3 | 4.16 → 3.75 |
| ycsb / 10 / 0.6 | 2pc | 0.413 → 0.378 | 5.209 → 2.822 | 1.557 → 0.803 | 4777.2 → 7506.8 | 6.36 → 13.25 |
| ycsb / 10 / 0.6 | 2pc-cornus | 0.436 → 0.449 | 5.711 → 2.767 | 1.510 → 0.781 | 4393.5 → 8428.1 | 5.12 → 4.88 |
| ycsb / 10 / 0.6 | 2pc-cornus-opt | 0.431 → 0.406 | 6.054 → 3.371 | 1.511 → 0.766 | 4168.1 → 7152.5 | 5.11 → 5.10 |
| ycsb / 10 / 0.95 | lazy | 7.134 → 3.924 | 2.329 → 1.194 | 1.403 → 0.587 | 1077.3 → 2041.1 | 57.75 → 57.36 |
| ycsb / 10 / 0.95 | 2pc | 0.299 → 0.289 | 2.176 → 1.260 | 1.521 → 0.757 | 2837.2 → 4665.1 | 58.49 → 58.71 |
| ycsb / 10 / 0.95 | 2pc-cornus | 0.324 → 0.316 | 1.832 → 1.030 | 1.604 → 0.784 | 3728.2 → 6113.2 | 50.91 → 51.40 |
| ycsb / 10 / 0.95 | 2pc-cornus-opt | 0.328 → 0.320 | 2.168 → 1.206 | 1.546 → 0.801 | 3519.2 → 5930.6 | 48.23 → 48.48 |
| smallbank / 10 / 0.6 | lazy | 0.236 → 0.217 | 2.472 → 1.057 | 1.386 → 0.495 | 11024.0 → 23343.4 | 0.01 → 0.00 |
| smallbank / 10 / 0.6 | 2pc | 0.129 → 0.117 | 3.418 → 1.558 | 1.387 → 0.490 | 8429.9 → 17811.5 | 0.04 → 0.04 |
| smallbank / 10 / 0.6 | 2pc-cornus | 0.131 → 0.121 | 2.588 → 1.219 | 1.389 → 0.516 | 10990.8 → 22244.7 | 0.03 → 0.03 |
| smallbank / 10 / 0.6 | 2pc-cornus-opt | 0.130 → 0.122 | 2.657 → 1.304 | 1.391 → 0.531 | 10724.3 → 20898.9 | 0.02 → 0.03 |
| smallbank / 10 / 0.95 | lazy | 1.755 → 0.930 | 3.552 → 1.581 | 1.389 → 0.467 | 5461.3 → 11510.3 | 1.88 → 1.87 |
| smallbank / 10 / 0.95 | 2pc | 0.125 → 0.113 | 3.335 → 1.527 | 1.396 → 0.497 | 8307.7 → 17470.0 | 2.48 → 2.58 |
| smallbank / 10 / 0.95 | 2pc-cornus | 0.127 → 0.118 | 2.530 → 1.216 | 1.388 → 0.531 | 10888.2 → 21641.7 | 1.85 → 1.89 |
| smallbank / 10 / 0.95 | 2pc-cornus-opt | 0.127 → 0.118 | 2.654 → 1.274 | 1.424 → 0.529 | 10418.8 → 20792.7 | 1.77 → 1.71 |

结果解释：

- 所有 24 个点平均 fdatasync 延迟下降 48.2%–66.7%，提交时间/尝试下降 39.7%–57.2%，成功 TPS 上升 49.4%–111.7%。这支持持久化路径是上一轮的重要性能因素，但不能仅据此断言旧盘具体是 IOPS 还是带宽限流。
- 多数 2PC 执行阶段变化较小；强热点 Lazy 执行阶段明显改善。YCSB θ=0.95、10 线程 Execute 7.134 → 3.924 ms，SmallBank 1.755 → 0.930 ms。名为 wait_log_flush_push_page_time 的页面交接混合计时分别从 1.910 → 0.964、0.423 → 0.191 ms/尝试；后续代码审查发现它还包含接收页面及远端锁等待，不能作为纯 WAL 等待证据。这些量也不能与主阶段相加。
- YCSB θ=0.6、10 线程，2PC Prepare 1.542 → 0.755 ms，Backup 1.775 → 0.912 ms；执行 0.413 → 0.378 ms。持久化优化主要落在提交路径。该点回滚率也从 6.36% 升至 13.25%，因此阶段均值下降包含尝试组成变化；累计 worker 时间/成功提交仍由 6.278 降到 3.994 ms，成功 TPS 4777.2 → 7506.8。
- 升级后仍有不同优势区域：2 线程两负载普通 Cornus 最快；10 线程 θ=0.6 两负载 Lazy 最快；10 线程 θ=0.95 两负载普通 Cornus 最快。SmallBank 中等热点旧盘 Lazy/Cornus 基本持平，新盘本轮 Lazy 领先约 4.9%，单次结果不足以判断这种小差异是否稳定。
- 六组条件中，存储通知版仍均未超过普通 Cornus。YCSB θ=0.6、10 线程，普通 Cornus 每次 fdatasync 合并的 LogWrite 由 1.606 变成 2.028，通知版约 1.500 → 1.507；两者本轮 fdatasync 分别为 0.781/0.766 ms，但 Prepare 为 1.288/1.575 ms、Commit 为 2.767/3.371 ms。盘速不能单独解释通知版的剩余差距，需继续分析日志批次形成、排队和通知后的提交等待。普通 Cornus 之前反序复测已有波动，因此其本次涨幅不能全部归为磁盘变化。

存储节点监控：iostat 每 2 秒采样，设备为 /dev/nvme0n1（项目位于其 ext4 根分区）。每个模式按三节点 TPS 时间戳的共同内部窗口筛选，排除初始化/收集区间，取得 8 个完整采样区间。各模式平均写吞吐约 22.7–149.7 MiB/s，块设备写请求约 3183–5036 次/s，平均队列长度约 0.48–0.94。%util 约 98%–100%；这表示该采样窗口持续有 I/O 活动，不能单独证明 NVMe/云盘已达到吞吐上限。块设备请求次数、fdatasync 次数、LogWrite RPC 数与云盘规格的 IOPS 不是同一口径。旧轮没有同口径 iostat，因此本轮无法给出 IOPS/带宽限流的前后归因。每模式的窗口与均值/最大值保存在 comparison.json。

下一步优先固定 AutoPL 环境，在 YCSB 10 线程 θ=0.6 上重复普通 Cornus 与通知版，分析 compute 端批次形成时间、storage RPC/落盘等待和 AllPrepared 后至最终 Commit 的等待。先解释合批差异，再决定是否修改协议；不要继续用单次吞吐差直接判断通知机制优劣。两种 Cornus 仍仅验证正常路径，故障恢复边界同上。

结果保存在本地及 压测主机 的对应 result/ 目录：

- protocol_compare_autopl_20261104_t2：8 次低并发原始统计。
- protocol_compare_autopl_20261104_t10：16 次高并发原始统计。
- autopl_comparison_20261104：metrics.json、comparison.json、environment.json、iostat.txt、两张对比图及 SVG。

![执行与提交时间对比](../result/autopl_comparison_20261104/phase_comparison.png)

![日志落盘延迟对比](../result/autopl_comparison_20261104/fdatasync_comparison.png)

### 2026-11-04 日志刷新语义审查（只审查，未改运行代码）

检查范围：Lazy/2PC 单写节点结束日志、2PC Prepare/Backup、多写节点 Prepared Commit、计算侧日志线程、存储 group commit，以及页面交接的刷新请求。对照本地 PostgreSQL 16.2 的 XLogFlush 与 PostgreSQL 16 官方文档。此次未运行新实验、未改 C++ 或配置。

发现与证据：

1. **所有模式共用刷新实现，但同步需求没有独立的立即推进语义。** TxCommitOver → wait_log_flush、Prepare handler → wait_log_flush、Backup → wait_log_flush 都进入 compute_server/server.h 的相同刷新队列和 LogFlush。wait_log_flush 调用 NotifyLogFlush 后睡在 persist_lsn_cond；NotifyLogFlush 只有累计通知达到阈值才 signal。实验配置阈值为 4（代码默认值为 3），定时周期为 3 ms，队列达到 16 条也贡献通知。当待同步日志已经入队而通知未达阈值时，事务仍可能等待后台定时器。一次通知并不必然使刷新线程运行；不同日志条数、请求到达顺序和参与者并发会产生不同等待。定位：server.h:1652、2033、2171。

2. **Lazy 的异步推页路径还有另一种等待方式。** compute_server/server.cc 的 PushPageToOther 在 push_page_with_scheduler 开启时，把 wait_lsn 挂到推页调度器，未在该入队点向日志刷新线程请求推进；调度器靠 LogFlush 完成后 markPushReady 才放行。直接推页分支则调用 wait_log_flush(Page*)。因此统一刷新逻辑时，应覆盖“异步任务等待 WAL”的调用方，不能只改阻塞式提交等待。定位：server.cc:619–659、core/fiber/scheduler.cc:190。

3. **存储层也主动延迟，且 urgent 字段没有形成有效通路。** LogWrite 始终进入 append_and_group_sync；leader 默认 usleep(150 us) 后才 fdatasync。这才更接近有意的 group commit delay，默认值来自 log_manager.h:47，也可由 LOG_GROUP_COMMIT_WAIT_US 改写。计算端 LogFlush 固定 set_urgent(0)，存储 LogWrite handler 不读取该字段。不能只把 urgent 改为 1 就认为实现了立即同步。

4. **普通日志 RPC 失败仍可能被确认持久化。** server.h:1944–1962 对含 PREPARED 的失败批次 fail-fast；普通批次仅记录错误，随后仍按 max_lsn 更新 persist_lsn 并通知等待者。storage_ok 目前只保护在线成本采样，没有保护持久化水位。该差异违反统一的持久化确认语义；未做失败注入，不能说本轮实验触发过它。

5. **先分配 LSN 后入队，会使 max_lsn 水位越过尚未入队的记录。** Lazy/单写路径 AddUpdateLog(generate_next=true) 在 log_mtx 下预留结束日志 LSN，但 TxCommitOver 稍后才把该记录入队；Backup/Abort 也有先 generate_next_llsn_with_lock 再 AddToLog 的调用。一个可行的交错是：A 预留结束记录 L，B 入队 L+1，后台刷出 B 并把 persist_lsn 置为 L+1，A 入队结束记录并等待 L 时直接通过。该结论来自锁和调用顺序审查，未做并发交错实跑复现。已有 AddMetadataLog 把分配与入队置于同一 log_mtx 临界区，可作为统一修正的基础；不能把“批次最大 LSN”无条件等同于“所有先前已分配记录均持久化”。定位：server.cc:953–963、dtx_exe.cc:689–707、dtx_log.cc:27–45、server.h:1957–1962/2005。

6. **诊断计时名称与内容不一致。** wait_log_flush_push_page_time 除 wait_log_flush(Page*) 外，还累计 lazyrelease_server.cc:102、116、251、277 的 TryGetPushData / TryRemoteLockSuccess 等接收页面及远端锁等待。此前 1.910 → 0.964 ms 等数值是混合的页面交接等待诊断量，不能解释为纯 WAL 等待。主 Execute/Commit 计时和存储 fdatasync 计时不因此失效。应在分析中纠正口径，后续只补必要的纯日志队列/持久化分段计时，避免继续用该混合指标归因。

PostgreSQL 对照：

- 同步提交调用 XLogFlush(target LSN)。它先检查已持久化位置；未满足则等待 WAL 写锁或由自己推进写入与同步；取得锁后复查，可能由前一个执行者顺带完成。写出前还等待目标范围内的日志插入完成。它不依赖后台 WAL writer 周期。
- wal_writer_delay 是后台 WAL writer 的调度周期；commit_delay 是刷盘前主动合批的可选延迟，默认 0，设置为正时还受 commit_siblings 等条件约束。两个参数不能混用。
- commit_delay=0 仍可以自然 group commit：一次 I/O 期间到达的其他请求可以被后续批次覆盖，或已经被同一次刷新覆盖，不必为每个事务单独执行一次 fsync。

来源：[PG 16 WAL 参数](https://www.postgresql.org/docs/16/runtime-config-wal.html)、[PG 16 group commit 说明](https://www.postgresql.org/docs/16/wal-configuration.html)、[官方 XLogFlush 源码](https://github.com/postgres/postgres/blob/REL_16_STABLE/src/backend/access/transam/xlog.c)。本地源码：postgresql-16.2-fastlog/src/backend/access/transam/xlog.c:2555。

建议修改边界（尚未实施）：

- 保留一个公共日志队列和后台刷新线程，后台周期只处理没有紧急持久化需求的日志。
- Commit、Prepare、Backup、Abort 及等待 WAL 的页面交接统一登记请求的目标 LSN，并立即唤醒刷新线程；这类请求绕过通知计数/批量阈值。
- 同步请求应作为受锁保护的持久状态保留，不能只 signal 一下；当前 I/O 未覆盖目标时，完成后应立即处理下一批，不能再次等 3 ms。已覆盖目标则复用结果返回；保持合批而不是每事务独立发一个 RPC。
- 先统一 LSN 分配与入队、成功持久化确认的规则。RPC 失败时不得推进持久化水位或把任务标为 ready。
- 无人为延迟的对照应把存储 group commit delay 设为 0；自然合批保留。不要把后台 interval 简单设为 0，以免空闲忙轮询，也不要将通知阈值调成 1 当作完整语义修复。
- 修复后先在服务器复测 YCSB θ=0.6 的 2/10 线程代表点。记录纯入队至发出、LogWrite RPC、存储 fdatasync 和端到端同步等待；有时间时再做短故障/并发交错验证。无需为此新增一批本地模拟测试文件。

审查结论：现有代码已经支持“相同协议外的刷新调度差异可能污染提交成本比较”的判断；尚不能量化这些问题解释了 Lazy/Cornus 差额的多少，也不能预先保证统一刷新后 Lazy 必然更快。


### 2026-11-04 统一日志持久化服务（实现与服务器验证）

本节接续上述审查。没有引入 ELOG/FastLog 的提前日志生成或执行—持久化重叠；只复用目标 LSN 请求、专用刷新线程、自然合批和成功后发布持久化水位的设计。各协议仍在原有位置生成日志、等待自己的证据。

实现边界：

- `wait_log_flush(target)` 和异步推页等待均调用 `RequestLogFlush(target)`。请求以最大目标 LSN 保存在 `persist_lsn_mtx` 下，通知刷新线程后仍保留；正在进行的 RPC 未覆盖它时，下一轮立即继续刷新。已覆盖的请求直接复用持久化水位。
- 3 ms 后台周期和 16 条批量触发继续用于后台工作，同步请求绕过这两个条件。删除 `log_flush_notify_threshold`，不再累计若干次通知才唤醒。没有新增配置项。
- 更新日志与元数据日志均在日志互斥锁内完成 LSN 分配和入队。Lazy/单写节点结束日志不再提前预留 LSN；Prepare、Backup、Abort 和参与者结束记录使用同一个 `AddMetadataLog`。日志可以因页面 LSN 推进而跳号，但不会用较大水位越过一条尚未入队的本节点记录。
- 所有 `LogWrite` RPC 成功后才推进 `persist_lsn`、唤醒等待者和放行推页；普通日志与 Prepare 不再有不同的错误确认行为。错误时终止进程，不把错误伪装为持久化成功。
- 存储端沿用同一个 append/group-sync 服务，处理部分写入和 EINTR，完整写入后才登记序号；`fdatasync` 成功后才发布 durable 序号。默认人为合批等待由 150 us 改为 0，仍保留自然合批及已有环境变量。删除无效 `urgent` 字段，保留其 protobuf 字段号。
- 关闭日志时不提交持久化请求，也不让异步推页等待无法推进的 WAL 水位。该模式仅用于已有的 Lazy/基础 2PC 无日志比较；Cornus 仍要求日志开启。

协议区别没有消除：Lazy 等待自己的结束记录；基础 2PC 保留 Prepare/Backup；Cornus 跳过 Backup；通知版仍走存储持久投票通知。Prepared Commit 的参与者结束日志仍沿用原有不等待方式，没有人为追加一个持久化阶段。共享的服务承诺是“等待的目标已真实持久化”，并不要求四种模式每事务产生同样条数、同样字节数或同样轮数的日志。

真实服务器验证：压测主机 为 storage_pool + remote_node，另外三台主机为计算节点；沿用 AutoPL、Debug 构建、日志开启、NO_WAIT 和每节点单协程配置。

- 四节点真实环境编译通过。常规矩阵 24/24 次运行完成：YCSB/SmallBank，2 线程 θ=0.6，以及 10 线程 θ=0.6/0.95，各自四模式、每节点 20 秒。三节点统计覆盖率均为 100%。
- 每次运行后扫描存储端实际 LOG_FILE，跳过 16 字节文件头，校验记录边界、节点编号和每节点严格递增的 LSN。24 次合计 38,662,725 条日志全部通过；这是实际并发运行的检查，不等于对所有线程交错的形式证明。
- 将后台周期临时改为 5000 ms、批量触发设为 100,000,000，四模式各跑 8 秒，均正常完成且实际日志顺序检查通过。用于验证主动请求能绕过定时/批量条件，配置随后恢复。
- 上述 24+4 次源代码指纹为 `409965873da8558723d00586a29d9a0a641df075b8f1ef65870a4e957daf9396`。之后补了关闭日志时异步推页的两处 `IsLogEnabled()` 判断，并根据故障实测将错误分支改为显式终止。正常日志开启路径的调度与持久化顺序不变；最终源码指纹与补充验证单独记录。

低并发结果（每节点 2 线程、θ=0.6、20 秒；执行/提交均为累计阶段时间除以事务尝试数）：

| 负载 | 模式 | Execute ms | Commit ms | fdatasync ms/次 | Commit TPS |
| --- | --- | ---: | ---: | ---: | ---: |
| YCSB | Lazy | 0.797 | 1.550 | 0.499 | 2500.9 |
| YCSB | 2PC | 0.372 | 2.558 | 0.495 | 1971.2 |
| YCSB | Cornus | 0.366 | 1.976 | 0.542 | 2487.1 |
| YCSB | Cornus-opt | 0.367 | 1.988 | 0.542 | 2464.2 |
| SmallBank | Lazy | 0.190 | 1.045 | 0.384 | 4831.9 |
| SmallBank | 2PC | 0.131 | 1.328 | 0.380 | 4095.9 |
| SmallBank | Cornus | 0.126 | 1.002 | 0.378 | 5290.4 |
| SmallBank | Cornus-opt | 0.127 | 1.002 | 0.375 | 5284.4 |

与上一轮同盘配置相比，YCSB Lazy Commit 为 2.119 → 1.550 ms，Cornus 为 1.681 → 1.976 ms。本轮 YCSB 中 Lazy 执行较慢、提交较快；SmallBank 中 Lazy 与 Cornus 提交接近。结果支持刷新服务会影响协议成本比较，但修改同时包括唤醒、LSN/错误确认修正和去除存储人为等待，且只有一次矩阵运行，不能拆分其独立贡献或据此断言协议必然排名。fdatasync 是每次同步调用的均值，与每事务提交时间口径不同，不应直接相减推导网络/协议时间。

原始结果目录为 `result/protocol_compare_unified_20261104_t2`、`result/protocol_compare_unified_20261104_t10`；主动请求验证为 `result/unified_log_request_only_20261104`。汇总在 `result/unified_log_validation_20261104/metrics.json`，每模式包含 `durable_order_audit.json`。

该修改没有补齐 Cornus 的 LogOnce、崩溃恢复和接管协议；故障处理目标是拒绝错误持久化确认，不能解释为故障后继续提交或完整恢复能力。RAFT 关闭的真实测试也不能替代复制/共识路径验证。

故障验证中间发现：第一次注入第 500 次 WAL `fdatasync` 返回 EIO，存储打印了 `Check failed ... WAL fdatasync failed`，但计算节点仍正常退出，计划被报告完成。该真实结果说明本环境不能用 `CHECK` 日志本身保证停止执行。于是三个持久化错误分支（WAL write、fdatasync、计算节点 LogWrite RPC）改为明确记录错误并 `std::abort()`，确保不能继续发布水位。原始失败验证保留在服务器 `result/unified_log_fault_20261104_lazy_sync_check_only`；它是发现问题的证据，不计入通过测试。没有为此增加生产配置开关或仓库模拟测试文件。

最终验证完成：

- 两处关闭日志推页判断补齐后，Lazy/基础 2PC 的无日志短测 2/2 通过（`unified_log_disabled_20261104`）；四模式的 5 秒后台周期复测 4/4 通过（`unified_log_final_20261104`）。
- 显式错误终止修正后的四模式正常短测 4/4 通过（`unified_log_verified_20261104`），三节点统计覆盖率均为 100%。
- 四模式分别注入第 500 次 WAL fdatasync 返回 EIO，另对 Lazy 注入第 500 次 WAL write 返回 EIO。5/5 均观察到存储错误、计算节点 `LogFlush failed` 和运行失败；错误不再被报告成成功。注入只作用于本次 storage_pool 进程的 LOG_FILE，没有修改生产故障配置。原始 case 状态保留 failed，`fault_verdicts.json` 标记这是预期失败通过；不把 failed 状态伪改为 complete。
- 故障验证只说明失败批次不能沿原路径被确认持久化；已经完成持久化的事务仍可能在故障后短时间内收尾。这不是“故障发生后任何事务都不能完成”的测试，也不是崩溃恢复测试。
- 最终源码指纹为 `879927a372f236d6eeddb0c3e41eeabdedcc0c27c1266b8b1d347148510adf1e`。本地、开发目录及四部署目录的 9 个本次 C++/proto 文件哈希一致；三个计算节点二进制一致。`final_deployment.json` 保存具体哈希。所有测试进程已结束，节点配置恢复 generate_log=1、后台周期 3 ms、批量触发 16 和原运行时间配置。

完整验证证据在 `result/unified_log_validation_20261104`：`metrics.json` 为 24 次常规矩阵；`request_and_final_metrics.json` 为主动请求及最终正常短测；`fault_verdicts.json` 为五项预期失败验证；`final_deployment.json` 为最终部署核验。原始统计与故障记录均同步到本地 result 对应目录。以上没有新增仓库测试脚本，也未提交或推送 Git。


### 2026-11-04 每节点独立 WAL 与跨文件回放

本节接续上一节统一刷新服务，进一步将共享单文件改为共享存储上的每节点独立文件。共享可访问不要求共同 append 同一个文件。

设计参考 [PolarDB-MP 论文 §4.5（LLSN 与恢复）](https://zhangyingqiang.com/paper/PolarDB_Multi_Primary.pdf)：同一页面的日志必须遵守生成顺序，不同页面不要求全局总序。本实现沿用项目已有的节点 LLSN 和页面 prev_lsn，采用按页面前驱链调度；没有照搬论文的 LLSN_bound 分块归并算法。

当前实现：

- 计算侧仍按原位置产生日志、分配 LLSN、合批并请求持久化，各协议等待条件不变。没有引入提前日志生成。
- 存储按记录头中的生产节点路由到 `LOG_FILE_0`、`LOG_FILE_1`、`LOG_FILE_2`。一次 RPC 只能包含同一生产节点的完整记录。文件使用独立 fd 和互斥锁，各自 append → fdatasync → 回复成功；创建文件时同步目录项。
- 不再跨节点合并 fdatasync，不再维护共享文件的 written_seq/durable_seq 或人为合批等待。`LOG_GROUP_COMMIT_WAIT_US` 已移除。计算侧 3 ms 后台周期、16 条触发和目标 LSN 主动唤醒保留。原报告中的 LogWrite/fdatasync 合批比例列保留，当前应为 1；这不等于一次同步调用只产生一次设备 I/O。
- 只有成功 fdatasync 后，存储才向回放器公布该节点文件的可读范围。回放器逐流读取完整记录，以 `(表名, 页号)` 为页面标识：`prev_lsn == page.LLSN` 时应用；前驱尚未应用时排队；前驱到达后继续唤醒同页链条；已被页面 LLSN 覆盖的记录按幂等 redo 跳过。不同表相同页号不能共用等待队列。
- UPDATE、LOCK、INSERT、DELETE 共用该排序入口；Prepare/事务结束等元数据保留在自己的 WAL 中，不作为页面修改应用。修正 DELETE 回放后的页面记录数。
- 启动时扫描所有节点文件的完整记录前缀，从头重放，删除原先“启动时直接认为文件末尾之前已回放”的逻辑。只截去不完整的最后一条记录；前驱缺失或链条矛盾不能报告恢复成功。存储接受客户端请求前先完成已有日志的页面回放。
- 正常关闭前，计算侧完成最后日志刷新和屏障；存储等待所有已持久化记录回放完成并同步修改过的数据文件，再输出统计和回复关闭成功。缺失前驱或关闭失败时实验失败。
- 当前不保存可跨崩溃信任的回放 checkpoint，因此重启会重新扫描保留的 WAL，依靠页面 LLSN 幂等处理。旧实现每应用一条记录就两次写入共享 WAL 文件头的行为也已取消；性能变化包含这一部分，不能全部归因于文件拆分。还没有加入日志切段、回收和 checkpoint 优化。新文件是纯日志记录，不再包含旧单文件的 16 字节回放进度头；测试脚本启动新 case 时清理旧单文件和本轮节点文件，历史 result 目录不动。

验证方法：扩展已有 `tests/test_cases/prepared_2pc_test.cc`，在服务器真实存储代码上验证跨文件乱序、不同表相同页号隔离、UPDATE/LOCK/DELETE/INSERT 链、跨读取缓冲区边界、从初始数据完整重放、重复重启、部分尾记录及缺失前驱的失败处理；原 `prepare_notification_test` 同时验证持久投票通知路径。没有增加一批本机 mock 测试文件。

真实负载的每次实验结束后另用独立解析器扫描三个 WAL：检查文件归属及每节点 LLSN 递增；按页面 LLSN 排列后检查 prev_lsn 连续性；检查落地页面的最终 LLSN/pre_LLSN；根据每个元组最后的 UPDATE 与 LOCK 日志重建预期字节并与数据文件逐字节核对。还核对存储已持久化字节、已读取字节、日志记录数、已应用记录数及 pending=0。该解析器只用于服务器实验验证，放在 /tmp，不作为新的仓库运行入口。

源码指纹：`2c1a2c9809448971063fd90d62cf2429e1c9022b4a8c2bc883336112ebc121f0`。单文件对照为上一节 `protocol_compare_unified_20261104_t2/t10`。本轮四节点构建及上述原生测试通过；8 次短测及 24 次同配置比较矩阵的实际核验记录保存在各模式 `replay_audit.json`。性能表与后续恢复验证见本节下文。

本轮 SSH 初次启动曾被开发节点公网的持续失败登录占用未认证连接影响，两个启动尝试失败。之后临时使用仅监听 127.0.0.1 的 SSH 管理端口供该机脚本连接自身，集群数据 IP、RPC 路径和负载参数未变；实验结束后移除。此措施不代表消除了公网后台活动对机器的所有影响，因此性能仍按单轮比较解释。

这里验证的是多日志流的物理 redo 与页面依赖正确性，包括已有数据上的幂等重放；不把它描述为完整的事务恢复。Cornus 决议恢复、未提交事务 undo、撕裂页面修复等原有未实现部分不由文件拆分补齐。现有 SQL NEWPAGE 路径原本即禁用，本轮未将其改成可用功能。

同配置矩阵结果（均为 20 秒、3 个计算节点、写比例 0.8、本地比例 0.5；执行/提交为每次事务尝试的阶段均值，TPS 为三节点提交 TPS 之和）：

| 负载 | 线程/θ | 模式 | Execute ms 前→后 | Commit ms 前→后 | fdatasync ms/次 前→后 | TPS 前→后 |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| ycsb | 2/0.6 | Lazy | 0.797→0.790 | 1.550→1.402 | 0.499→0.644 | 2501→2674 |
| ycsb | 2/0.6 | 2PC | 0.372→0.380 | 2.558→2.330 | 0.495→0.670 | 1971→2150 |
| ycsb | 2/0.6 | Cornus | 0.366→0.368 | 1.976→1.864 | 0.542→0.746 | 2487→2605 |
| ycsb | 2/0.6 | Cornus-opt | 0.367→0.374 | 1.988→1.882 | 0.542→0.770 | 2464→2578 |
| smallbank | 2/0.6 | Lazy | 0.190→0.190 | 1.045→0.842 | 0.384→0.490 | 4832→5781 |
| smallbank | 2/0.6 | 2PC | 0.131→0.128 | 1.328→1.095 | 0.380→0.465 | 4096→4880 |
| smallbank | 2/0.6 | Cornus | 0.126→0.127 | 1.002→0.847 | 0.378→0.502 | 5290→6126 |
| smallbank | 2/0.6 | Cornus-opt | 0.127→0.125 | 1.002→0.853 | 0.375→0.460 | 5284→6097 |
| ycsb | 10/0.6 | Lazy | 1.244→1.225 | 2.062→1.823 | 0.617→0.855 | 8450→9168 |
| ycsb | 10/0.6 | 2PC | 0.407→0.407 | 3.272→2.940 | 0.653→0.832 | 7249→7961 |
| ycsb | 10/0.6 | Cornus | 0.989→0.421 | 2.510→2.287 | 0.658→0.857 | 7781→9848 |
| ycsb | 10/0.6 | Cornus-opt | 0.925→0.427 | 2.627→2.397 | 0.677→0.828 | 7674→9456 |
| ycsb | 10/0.95 | Lazy | 3.677→3.323 | 1.195→1.101 | 0.496→0.672 | 2139→2328 |
| ycsb | 10/0.95 | 2PC | 0.286→0.283 | 1.297→1.125 | 0.611→0.815 | 4226→4660 |
| ycsb | 10/0.95 | Cornus | 0.302→0.304 | 1.091→0.963 | 0.640→0.823 | 5362→5872 |
| ycsb | 10/0.95 | Cornus-opt | 0.302→0.309 | 1.192→1.006 | 0.683→0.805 | 5182→5826 |
| smallbank | 10/0.6 | Lazy | 0.210→0.212 | 1.276→1.042 | 0.460→0.619 | 20041→23702 |
| smallbank | 10/0.6 | 2PC | 0.115→0.115 | 1.735→1.473 | 0.458→0.564 | 16132→18787 |
| smallbank | 10/0.6 | Cornus | 0.116→0.115 | 1.309→1.199 | 0.460→0.609 | 20920→22690 |
| smallbank | 10/0.6 | Cornus-opt | 0.116→0.114 | 1.320→1.232 | 0.453→0.614 | 20756→22138 |
| smallbank | 10/0.95 | Lazy | 0.760→0.631 | 1.506→1.211 | 0.420→0.504 | 12797→15735 |
| smallbank | 10/0.95 | 2PC | 0.111→0.111 | 1.602→1.411 | 0.439→0.561 | 16699→18801 |
| smallbank | 10/0.95 | Cornus | 0.112→0.112 | 1.242→1.156 | 0.445→0.599 | 21299→22695 |
| smallbank | 10/0.95 | Cornus-opt | 0.111→0.111 | 1.292→1.189 | 0.453→0.630 | 20581→22188 |

24 组的平均提交时间均下降，提交 TPS 均提高；统计覆盖率均为 100%。低并发 YCSB 仍表现为 Lazy 执行较慢、提交较快；低并发 SmallBank 的 Lazy/Cornus 提交现在接近（0.842/0.847 ms）。10 线程 θ=0.6 的 SmallBank 中 Lazy TPS 本轮超过 Cornus，但 θ=0.95 时仍落后；不能从一个点推广协议优劣。

单次 fdatasync 平均耗时不一定下降：独立文件允许不同节点并发同步，去掉了共享文件的排队/合批关系，且回放不再每条记录两次改写 WAL 头。因而不能用 fdatasync 均值直接解释每事务提交均值，也不能把全部收益归为文件拆分。YCSB 10 线程 θ=0.6 的 Cornus 执行时间变化较大，单轮对照无法拆分其原因。完整值与配置一致性核对见 `result/per_node_wal_validation_20261104/metrics.json` 和 `comparison.json`。

恢复入口补充：检测到现存的 `LOG_FILE_<node>` 时保留已有数据文件，跳过 benchmark 数据生成。原 `LoadData` 的页数检查可能因配置或计数差异重新生成文件，不能让该逻辑在 redo 前覆盖恢复基线。没有 WAL 的新 case 仍按原流程准备数据。此修复只改变保留 WAL 的启动分支，24 次性能矩阵使用的正常启动及运行路径未变。

完整恢复验证使用 `per_node_wal_restore_final_20261104`：YCSB、SmallBank × 四模式各跑 6 秒。计算节点启动前复制数据文件；运行结束后把三个 WAL 放到副本的相同相对目录结构中，用实际 `storage_pool` 启动恢复。8/8 的全部业务数据文件 SHA-256 与原运行结束文件一致，之后每组再由实际 LogReplay 重启两次，哈希不变，读取/回放记录数相等且 pending=0。这里验证从运行前副本恢复，而不只是对已经回放完成的数据重放一遍。

首次恢复验证因临时快照目录扁平化而失败：真实日志保存的表名为 `../storage_server/...`，验证目录缺少该布局，打开表返回 ENOENT。保留原失败记录 `per_node_wal_restore_20261104` 和 `post_layout_failure.json`；随后修正临时目录并完整重跑，不将原失败计作通过。验证用辅助程序和脚本留在服务器 `/tmp`，没有新增仓库运行入口或本机 mock 测试。

最终验证与部署核验：

- 8 次短测、24 次同配置矩阵、8 次恢复负载全部成功。逐流独立核对共 47,580,113 条日志记录、4,225,649 次元组最终字节检查，所有运行的页面链、最终页面 LLSN、持久化/读取字节及回放完成状态一致。
- 8 次实际 storage_pool 从运行前副本恢复，以及 16 次随后重复回放均通过整文件哈希核对。现有原生 prepared_2pc_test 与 prepare_notification_test 通过；缺失前驱子进程预期 SIGABRT，不是测试意外崩溃。
- 四模式分别注入 WAL fdatasync 失败，加上 Lazy 的 WAL write 失败，5/5 均观察到注入、计算节点拒绝失败 RPC 和 runner 失败。对应 case 状态保留 failed，预期失败结论见 fault_verdicts.json。
- 最终源码指纹 `95b75dc204e40c0db3bc0434e7eefc323e261514f7d8b08c12547d674968cbb6`，性能矩阵指纹 `2c1a2c9809448971063fd90d62cf2429e1c9022b4a8c2bc883336112ebc121f0`；两者之间仅补了上述存储启动恢复分支。开发目录和四部署目录的八个本轮 C++ 文件哈希一致，三个计算节点二进制一致。最终恢复负载已用新入口实跑。
- 节点配置恢复日志开启、3 ms 后台周期、16 条批量触发及开发目录原运行时间设置。所有压测、存储、远程服务进程已结束。iostat 仅覆盖性能矩阵后半段，不能用它进行完整的逐组磁盘归因。

证据汇总位于 `result/per_node_wal_validation_20261104`：completion_audit.json、deployment_audit.json、replay_tests.log、metrics.json、comparison.json、fault_verdicts.json；各 case 另有 replay_audit.json，恢复组另有 restore_audit.json 与实际启动日志。没有提交或推送 Git。


### 2026-11-05 time_details 父子结构与提交路径计时

本轮仅修改统计与报告：在原 time_details 中展示事务路径、日志等待及重叠诊断，不新增统计表、不修改提交协议和刷盘调度、不改变 summary_human.txt。原始兼容计数 single_txn_count 仍包含只读；新路径计时使用独立 stats_commit_* 字段，不重解释旧数据。

三个真实计算节点构建成功，开发目录和四部署目录的七个代码文件哈希一致，三个计算二进制哈希一致。YCSB / SmallBank × Lazy / 2PC / Cornus / Cornus-opt，2 线程、θ=0.6、8 秒，共 8 次运行、24 份节点结果通过逐节点核验：

- Commit 累计纳秒等于只读、本地单写、远端单写、多写的总和；多写各顺序子阶段不超过多写总时间，差值作为 other。
- 执行时间按进入提交的路径归集，剩余执行时间归入 before_commit_abort；本轮观察到 845 次未进入提交的回滚。
- 四类提交路径均有实际样本：只读 38,483、本地单写 135,935、远端单写 35,426、多写 64,684。2PC 的新路径计数与原有单/多写计数交叉核对一致；Lazy 不产生远端单写或多写提交样本。
- 五类日志等待均有实际调用：Commit 171,361、Prepare 160,114、决议日志 18,746、同步页面日志 67,592、Abort 1,167。各分类累计次数和纳秒数与独立总计精确一致。
- Cornus 两种模式的决议日志子阶段为零。旧的真实结果仍可按原报告口径生成，不伪造缺失的新分类。

结果位于 result/time_details_validation_20261105，各模式有 stats.log 和 time_details_audit.json；validation.json、deployment_audit.json 保存完整核验及源码/二进制证据。短测用于统计正确性验证，不据此判断性能变化。显示值保留三位小数，精确对账使用原始纳秒值。运行时配置已恢复，未新增本地 mock 测试文件。
## eRDMA 接入（2026-11-05）

本轮只替换 bRPC 传输，保留事务协议、页面所有权和日志刷盘语义。运行入口仍是 `test_multi_node.py`，顶部 `use_rdma` 控制所有进程；脚本写入各节点 `compute_node_config.json` 的顶层 `use_rdma`。原 storage JSON 的独立开关已删除，避免计算端与存储端选用不同传输。结果 `config.json`、每模式 `metadata.json` 和 `stats.log` 保存传输选择。

开发机运行 storage_pool 和 remote_node，另外三台主机分别运行 compute 0、1、2。四台主机均使用 eth0 管理、eth1（ERI）运行实验。

四台均为 Ubuntu 22.04、ecs.g9i.2xlarge。新增 ERI 后，在 `/etc/netplan/60-hcmp-erdma.yaml` 为 eth1 启用 DHCP，并为另外三个实验 IP 配置走 eth1 的 /32 路由。辅助网卡不接管默认路由和 DNS。TCP 与 RDMA 对照均使用相同实验 IP；SSH 也可经这些私网地址访问，原 压测主机 管理入口继续可用。

运行条件：

- eRDMA 驱动 `compat_mode=Y`，配置保存在 `/etc/modprobe.d/hcmp-erdma.conf` 并更新 Ubuntu initramfs。当前四台均有 `erdma_0`、PORT_ACTIVE，GID index 1 为各自 ERI 的 IPv4 地址。
- root 的 memlock 限制设置在 `/etc/security/limits.d/90-hcmp-rdma.conf`。实例间需允许应用端口及 eRDMA Compat 建链端口；本轮没有修改云安全组。
- bRPC 1.9.0 以 `WITH_RDMA=ON` 构建，源码和构建目录为 `/opt/src/brpc-1.9.0`，独立安装目录 `/opt/brpc-1.9.0-rdma`，同时安装到四台 `/usr/local` 供原一键构建使用。旧安装备份 `/opt/hcmp-brpc-before-rdma.tar.gz`。
- 保留原环境 `bthread/condition_variable.h` 的 `wait(lock, predicate)` 模板兼容接口。官方 1.9.0 原版没有这个重载，重装依赖时不能漏掉；没有修改项目锁算法。
- 统一初始化位于 `common/rpc_transport.cc`，设置 `rdma_gid_index=1`、`rdma_max_sge=4`、`rdma_prepared_qp_cnt=0`。使用现有 flag 限制 SGE，无需修改 bRPC 的 GetRdmaMaxSge 源码。若以后换网卡或增加多个 RDMA 设备，应重新核对 GID/设备选择。

覆盖路径：计算节点间 RPC、日志和页面存储 RPC、索引预取、remote_node RPC，以及 Cornus 存储通知。启动元信息和 barrier 的原始 TCP socket 保留；它们不是事务数据 RPC。bRPC 本身也用 TCP 交换 RDMA 建链参数，因此不能用“存在 TCP 连接”判断 RDMA 未生效。

验证证据统一放在开发机 `result/erdma_validation_20261105`。三个计算节点到存储的官方 bRPC 1 KiB 回显测试均成功，双方日志记录 `Handshake ends (use rdma)`。配置里的 `rpc_transport=rdma` 只表示选用 RDMA，仍需检查实际连接是否 ESTABLISHED，不能忽略 bRPC 自动回退 TCP 的可能。

参考：[阿里云 bRPC/eRDMA 接入](https://help.aliyun.com/zh/ecs/user-guide/deploy-brpc-applications-with-high-network-performance-based-on-erdma)、[ERI 配置](https://help.aliyun.com/zh/ecs/user-guide/elastic-rdma-network-interface-card-eri)、[已有网卡属性修改限制](https://help.aliyun.com/zh/ecs/developer-reference/api-ecs-2014-05-26-modifynetworkinterfaceattribute)。已有网卡切换通信模式的 API 当前文档仍标注邀测；本轮采用新增辅助 ERI，不依赖该功能。

本轮验证完成：TCP、RDMA 各 8/8 组（YCSB / SmallBank × Lazy / 2PC / Cornus / Cornus-opt，每节点 2 线程、每组 5 秒）。48 份节点输出、147,159 次事务尝试完成核对：事务尝试/提交/回滚计数一致，四提交路径耗时之和等于总 commit 时间，五类同步日志等待的次数和纳秒值分别等于全局总计。`validation.json` 保存结论和逐组结果。

实际数据库连接采样覆盖四种模式、三个计算服务、storage_pool 和 remote_node：852 次业务 socket 观测均为 `rdma_state=ON`、`handshake_state=ESTABLISHED`，各端均有非零发送 WR 计数。原始证据为 `project_rdma_connections.jsonl`。初始采集因 bRPC 对 Python User-Agent 返回 HTML，没有解析出 socket ID；切换为纯文本后获得上述观测，先前 HTML 快照也保留。这里的 852 是采样次数，不是独立连接数。

脚本默认 `use_rdma = True`；切回 TCP 只需改为 `False`，运行命令仍是 `python3 test_multi_node.py`。本轮短测指定 `--run-seconds 5`，未改默认运行时长；没有新增仓库测试脚本。两种传输使用同一组 ERI IP、同一版支持 RDMA 的 bRPC 和同一组项目二进制。短测只用于功能与统计验证，RDMA 轮还采集了调试接口，不能用其吞吐或时延直接下性能结论。正式对照应关闭连接采样并延长测量。

## 页面获取与多写提交成本

`log_time_details` 紧接 `time_details`，单独展示事务日志等待，按 commit_log、prepare_log、decision_log、abort_log 的等待用途分组，不按 UPDATE 等物理记录类型分组。每组从该元数据记录进入计算节点日志缓冲区计时，到同步等待返回结束；比旧 `log_waits` 的“开始调用等待到返回”多覆盖入队后、开始等待前的一小段时间。原始旧计时仍保留。异步结束日志没有同步等待，不纳入这些样本。

- `queue_to_rpc`：入队到包含它的批次开始 LogWrite RPC，包含等上一批完成、本批组批和序列化；不是纯存储端排队。
- `rpc`：这一批 RPC 的完整往返。其下 `storage` 使用存储端随同一响应返回的处理时长，再拆为 write、fdatasync、other；剩余 `transport_and_rpc` 包含网络、框架与调度，不能当成纯网络 RTT。存储端计时从处理函数入口开始，不覆盖进入处理函数前的框架调度。
- `resume`：RPC 返回到同步等待者返回，包含发布持久化进度、唤醒和调度。

表首 `storage_device_io` 行的 title 为 `IOPS`，后续时间分解行仍为 `log_time_details`。该行是整块存储盘的背景压力，不归属于 commit_log：runner 每秒读取日志目录所在块设备的 sysfs 读/写完成请求数，原始快照保存在 `storage/disk_io.jsonl`。报告选各计算节点首次至末次 TPS 输出的共同内部窗口，使用完全落在该窗口内的采样点，预热及首条 TPS 之前的样本会被排除，末段可能包含在途事务收尾；要求机器时钟及时区一致。count 为窗口读写请求增量，total_s 为实际采样墙钟时长，meaning 给出平均读/写/总 IOPS 和最高采样区间 IOPS。没有采样或短测没有足够共同窗口时显示 N/A，不用 fdatasync 次数推算。设备包括该盘上的其他进程、页面读写和文件系统 I/O；不重复计数分区，不把 flush 命令加进读写 IOPS。该值可辅助观察压力，但不是阿里云限额计费/拆分口径，不自动判定超限；云上是否触顶仍需对照云盘监控。计数定义见 [Linux 块设备统计](https://docs.kernel.org/block/stat.html)。

同一份 `stats.log` 的 `storage_device_bytes` 表展示相同窗口首尾样本之间的物理 `read_bytes`、`write_bytes` 增量。读、写 MiB/s 分别是对应增量除以 1,048,576 和实际采样时长 `sample_s`。旧样本缺少某方向的字节计数时，该方向的增量和带宽显示 `N/A`，已采样且没有 I/O 时显示零。

每组所有父子行均除以该组的同步等待次数，`queue_to_rpc + rpc + resume` 等于该组总时间。多个事务共用一个批次时，对应批次耗时分别归属各等待者，所以此处的 RPC/存储平均值按等待者加权，与 compute_log_stats/storage_log_stats 的“每批次平均”不同。共享的计时对象只活到该记录刷盘和等待结束，不进入 WAL 格式，没有新增 RPC 或刷盘。

新报告不再在 time_details 重复显示 log_waits。`page_log` 是旧的页面级同步等日志调用，可能来自推页或淘汰，不是独立物理日志类型，也不等同于 page_transfer_log_wait（后者还覆盖异步推页）。其原始计数保留，页面转移代价看取页路径下的子项。缺少新埋点的历史结果保留旧 log_waits，不推算排队或唤醒时间。

`time_details` 沿用原表，增加请求端取页路径和 Prepare 首尾回复时间。
主阶段是协调者的互斥耗时；页面、日志和参与者工作是解释主阶段的诊断值，不能再次相加。

- `lazy_page_access` 按 begin/execute/commit/abort/unscoped 区分同一批取页调用。
- `lazy_page_paths` 将这些调用按六条互斥路线分类：本地可用、本地 manager、页面发送者与 manager 同节点、第三方转发、本地副本升级、存储读页。需要等待释放的调用，在收到授权及页面后按实际发送节点归类，不再单列 `wait_release`。
- 每条路线下的 `page_transfer_log_wait`：`count` 是实际发生日志等待的获取次数（等待时长大于零）；`avg_ms` 仍使用父行的全部 Fetch 次数作分母，无日志等待的获取按零计入。旧结果缺少等待次数时显示 N/A，不用父行次数代替。它记录对应页面发送者从发现页面 LSN 未持久化，到本节点发布覆盖该 LSN 的持久化水位之间的时间；同步、异步推页都覆盖，不包含持久化后等待唤醒/推页调度的时间。时长随现有 PushPage 消息返回，没有增加 RPC，也不比较跨机器时间戳。
- 子行是父行内的诊断量，不能另加到总耗时。父减子表示扣除这次直接发送者日志依赖后的剩余获取时间，包含权限申请、排队、通信及本地处理；不能解释成纯网络 RTT，或消除日志等待后的精确性能收益，因为其他持有者的撤权可能与其并行。只归属实际传来页面的发送者，不累加其他持有者的并行工作，也不把上一跳的等待反复继承到后续 Shared 转发。
- 本地命中、没有传页的权限升级和存储读页的此子项为零；本地命中可能等待同节点另一个获取者，这种间接依赖仍在父行中。存储回放等待不属于页面发送前的日志持久化等待。
- 历史结果仍保留原 `wait_release`（整次获取耗时），不会改名成日志等待或凭空分配到六条路线；旧数据不生成缺失的日志等待子项。
- `lazy_local_lock_call` 已包含在上述取页时间内；它包含无争用锁操作的耗时，不是纯阻塞等待。
- `remote_fetch_success/conflict` 复用原远程 fetch 的计时边界，按结果拆分。单次 RPC 包含回复处理，当前实现返回整页。
- `commit_by_writer_count` 按实际写参与者数汇总同一批 commit。Lazy 的写事务归到 1 writer；只读归到 0。

`local_ready` 表示本次调用最终无需自行请求远端权限，不保证进入调用时立即可用。
`LockShared/LockExclusive` 仍可能等待本地使用者、同节点正在进行的权限获取或回收，因此热点下该路径也可能很慢。

普通 2PC 与 Cornus 的多写 `prepare` 下，`first_yes` 是开始发送请求到第一个成功回复回调的时间，
`first_to_last_yes` 是最后一个减第一个回调时间，`setup_and_join` 是外层请求构造及剩余协调工作。
回调时间在协调者同一个单调时钟上记录，不按 Join 顺序模拟完成顺序。
首尾差包括请求发出时差、服务端排队、持久化与回复网络的影响，不能称为纯刷盘尾延迟，
也不能直接当成相对 Lazy 的全部提交增量。各 writer 数的原始计数和时间同时保存在节点 result.txt 中。

Cornus-opt 以存储通知推进，报告 `storage_first_to_last_yes`：存储观察到首票至末票的间隔。
它包含日志解析和汇总的观察时差，不与协调者时间相减，也不伪装成协调者收到全部 Prepare 回调的关键路径。

旧的 `lazy_2RTT_count/3RTT_count` 与 `lazy_getpage_dire/wait` 在请求端和服务端有重复或不一致的事件口径，
本轮停止生成，使用上述请求端路径替代；summary_human.txt 保留原组织形式，移除这四个失效字段。
历史文件不改写，旧字段仍可读取。路径名称描述控制流，不把异步 Push、多持有者回收和本地调用强行换算成固定 RTT 数。


## 2026-11-18：WAL 文件初始化同盘对照

目的：解释 Hybrid 的 fdatasync 约 0.66 ms 与 elog 曾实测约 0.2 ms 的差异，先隔离文件分配方式；本轮未修改事务协议、日志内容或主日志写入实现。

对照本地 PG 的 `src/backend/access/transam/xlog.c:3090`：默认 wal_init_zero=true，段初始化使用 pg_pwrite_zeros，随后 pg_fsync；正常 WAL 使用偏移写。elog 的 `logicalfast.c:27885` 同样先 FileZero、同步，再按段内偏移写，注释明确指出仅 fallocate 的 unwritten extent 转换仍可能使小同步写支付元数据成本。初始化同步与常规 writer_sync 计时分开。

存储节点的项目盘为 nvme0n1/ext4，同一轮无数据库实验并行。临时新文件位于 build/storage_server 下，与 WAL 同盘；每次写 12 KiB 随机字节，随后 fdatasync。分别用 1/3 个独立文件并发，每个文件 2000 次写入，总长度 23.4375 MiB；两轮反向排列 append/fallocate/zero 顺序。三种方案分别是 O_APPEND 持续增长、posix_fallocate+fsync 后 pwrite、实际写零+fsync 后 pwrite。初始化费用单列，没有计入以下常规 fdatasync 均值。

| 文件方式 | 单流 fdatasync ms | 三流 fdatasync ms |
|---|---:|---:|
| 持续追加 | 0.424 | 0.615 |
| fallocate 后偏移写 | 0.387 | 0.594 |
| 写零并同步后偏移写 | 0.132 | 0.165 |

表中是两轮等样本数均值。三流写零方案两轮分别为 0.179/0.151 ms，持续追加为 0.616/0.613 ms。初始化每个 23.4375 MiB 文件约 20–22 ms；三文件合计约 61–64 ms。初始化成本被前移，并未消失。临时文件已删除。原始数据、日志和脚本保存在本地/开发机 `result/wal_io_probe_20261118/`。

结论：同样 12 KiB 下，仅改变文件准备方式就能显著降低同步延迟；当前追加扩展路径是优先改进点，不能把全部延迟归因于批大小或云盘配额。该测试不含真实 RPC、回放和事务工作，也不代表完成集成后的 TPS 或尾延迟收益。

统一方案的实现边界：保留每个计算节点一条 WAL 流、现有 UPDATE/PREPARED 内容和 fdatasync 后才发布持久进度的顺序；文件空间按固定大小真正写零并同步，正常路径按有效写入偏移 pwrite。还必须区分已初始化容量、实际日志终点、已持久化终点。当前 LogReplay 启动按文件长度扫描并截断不完整尾部，不能直接将预留零区当成记录；预分配尾部还会掩盖仅凭文件长度识别的部分写入，因此有效尾部识别/完整性校验需要与写入路径一同设计。此次仅完成同盘探索，尚未引入新文件格式或修改恢复逻辑。

## 2026-11-18：集成 PG/elog 风格的预初始化 WAL 段

PG 的 `PreallocXlogFiles`（本地 PG 源码 `xlog.c:3516`）在当前段使用到约 75% 时预建下一段，由恢复结束、checkpoint/restartpoint 等路径调用；它不是每次提交都创建文件。elog 的 `LogicalFastMaybePrecreateNextSegment`（`logicalfast.c:27857`）在半段处触发。Hybrid 本轮参考后者的提前量，使用独立后台线程准备下一段，不引入 checkpoint/recycling 协议。

实现位置：`core/storage/wal_segments.{h,cc}` 负责物理文件，`log_manager.cc` 保持每节点串行刷批、不同节点独立刷盘，`logreplay.cc` 负责批次解包后沿用原记录回放。没有改变计算侧组提交、UPDATE/PREPARED 内容、Lazy/2PC/Cornus 的提交规则。

- 每个计算节点仍是一条逻辑 WAL 流，新文件为 `LOG_FILE_<node>.<segment>`，段号从 0 开始，固定 16 MiB。
- 存储启动接受请求前，为配置中的各节点准备当前段及下一段；三节点全新启动合计预初始化 96 MiB。当前段用到一半时通知后台准备下一段。已有的下一段不会重复初始化。
- 初始化实际写满零，随后 fsync、rename 安装并同步目录；普通写入使用段内 pwrite + fdatasync。只做 fallocate 不等价于初始化完成。
- 下一段尚未准备好时，切段调用等待/完成准备；不会跳过持久化。正常批次一次 fdatasync，跨段批次对涉及的各段同步后，才发布完整批次的持久水位并允许回放/回复。跨段时 fdatasync_calls 可以略多于 logwrite_calls。
- 每个原始 RPC 批次外加 32 字节物理头，包含位置、长度、头部及内容 CRC32C；批次内部日志字节不变。校验信息与数据一同写入，不额外增加一次正常路径同步。它用于识别预留零区和未写完整的尾部，不能用文件长度代表 WAL 终点。
- 重启扫描完整可校验批次，清除未完成尾部并从有效终点继续；读取系统调用错误和缺段会失败，不能当成空日志重新生成数据。随后仍从头回放，依靠已有 page LLSN 避免重复应用。这不是新增完整故障恢复/事务状态服务，也未实现旧段回收。
- 已有未分段 `LOG_FILE_<node>` 保持旧读写格式，避免无声迁移；全新实验使用分段格式。旧二进制不支持新段格式，不能直接用旧程序打开新版日志。benchmark runner 原有清理模式已覆盖段文件与初始化临时文件。

统计口径：`storage_wal_durable_bytes` / `storage_replay_read_bytes` 继续表示原始日志内容字节，不计零填充和 32 字节批次头；回放记录数不计物理头。`storage_log_stats` 增加 `initialized_segments`、`init_total_s`，统计启动及运行中全部新段初始化的次数/累计耗时，包含初始化同步与目录同步；它不是事务平均延迟，不能加到主阶段时间上。正常 write/fdatasync 计时仍只统计实际日志写入/同步；前台切段等待初始化、CRC/复制等处理落在 storage 的 other 差额内。后台初始化消耗的设备 I/O 仍在磁盘采样中，初始化成本只是前移，没有消失。

实跑对照：同一组 RDMA 主机，YCSB 100,000 行、每节点 2 worker、20 秒、θ=0.6、local_ratio=0.5、80% 写、ID 复用概率 0、NO_WAIT。旧版基线为 357b619；最终新版为本节描述的分段实现，源码指纹见验证归档。除存储 WAL 文件实现外，业务与协议配置相同。下表提交/执行时间来自 txn_time_breakdown，分母为完成的事务尝试（含回滚）；fdatasync 为存储实际同步调用均值，TPS 为三个节点窗口 Commit TPS 之和。

| 模式 | 文件方案 | 执行 ms/attempt | 提交 ms/attempt | fdatasync ms/call | Commit TPS |
|---|---|---:|---:|---:|---:|
| Lazy | 追加扩展 | 0.894 | 1.418 | 0.708 | 2540.55 |
| Lazy | 预初始化分段 | 0.855 | 0.450 | 0.174 | 4477.80 |
| Cornus | 追加扩展 | 0.470 | 1.734 | 0.688 | 2657.70 |
| Cornus | 预初始化分段 | 0.443 | 0.682 | 0.170 | 5180.05 |

新版 Lazy 初始化 110 段，累计 1.542 秒；Cornus 初始化 95 段，累计 1.333 秒，均含启动及后台工作。早一轮新版短测 fdatasync 分别为 0.170/0.159 ms，方向一致。最终表采用 `after_final`，不是将几轮平均值混算。旧版只有一轮基线，这些数据用于机制验证，不能代替充分重复的性能实验。

结论：真实事务路径也能接近此前 elog 约 0.2 ms 的同步延迟。此前约 0.7 ms 并非协议本身不可避免的刷盘成本，持续扩展文件的分配/元数据路径是重要影响因素。两种模式都受益；本负载中新版 Lazy 提交阶段更短，Cornus 执行阶段更短，总体仍是 Cornus 吞吐较高。后续混合代价比较应使用统一后的日志基线。

原始数据：本地/开发机 `result/wal_segments_validation_20261118/`，其中 before 为旧版，after 为初次集成结果，after_final 为最终版本复核；validation 归档脚本、构建日志、源码指纹和结果摘要。独立文件探针验证跨段头部/内容、完整头部但不完整内容的尾部校验、恢复后继续追加、进程退出后重开、缺段明确失败；已有 prepared_2pc_test、prepare_notification_test 在服务器通过。本地未编译或运行负载，未新增仓库测试脚本；已有测试仅调整了物理文件读取位置。

负载覆盖：YCSB 的 Lazy/普通 2PC/Cornus/Cornus-opt，以及 SmallBank Lazy 短测通过。TPC-C Cornus 虽完成运行，但三节点都在未改动的 `core/dtx/dtx_exe.cc:1132` 报 `item.valid && !item.user_insert && item.value != nullptr` 失败；换回旧存储二进制、相同配置仍复现（分别 95/85/90 次）。因此这项不能作为正确性或性能通过证据，保留为既有 TPC-C 写集/Prepare 约束问题，本轮没有扩大范围修改业务语义。对照完成后已恢复新版存储二进制。

## 2026-11-18：预初始化触发点 50% 与 75% 对照

同一组 RDMA 机器，16 MiB 段，YCSB θ=0.6、local_ratio=0.5、80% 写、ID 复用概率 0、NO_WAIT；每节点 2/8 worker，Lazy/Cornus，每组 20 秒、正反顺序各一轮，共 16 次。两个临时存储二进制只有触发点不同，均加了相同的低频切段诊断。首次 INFO 诊断被过滤的轮次保留在 diagnostic_attempt_no_trace，不计入对照。实验结束恢复原始正式二进制及源码，默认保持 50%。

| 每节点 worker | 模式 | 50% Commit TPS | 75% Commit TPS | 50% 提交 ms/attempt | 75% 提交 ms/attempt |
|---:|---|---:|---:|---:|---:|
| 2 | Lazy | 4377.58 | 4389.83 | 0.4712 | 0.4691 |
| 2 | Cornus | 5112.05 | 5066.95 | 0.6977 | 0.7063 |
| 8 | Lazy | 9791.52 | 10016.55 | 1.0384 | 1.0457 |
| 8 | Cornus | 12669.23 | 12517.47 | 1.2189 | 1.2587 |

TPS 是两轮集群 Commit TPS 的算术均值；提交时间按完成尝试数加权，包含回滚样本。75% 相比 50% 的 TPS 差异分别为约 +0.28%、−0.88%、+2.30%、−1.20%，没有一致的性能提升方向；每组只有两轮，不据此声称统计显著或完全无影响。8 worker Cornus 提交时间在 75% 下约高 3.3%，同时实际同步延迟也有变化，不能把全部差额归为切段阻塞。

关键的配对证据：共观察到 **2626 次切段，0 次初始化未完成，0 次等待准备互斥锁，0 次前台补建**。8 worker 下，50% 的最短触发到切段间隔约 101 ms，75% 约 50 ms；按每个段配对计算，初始化完成至需要该段的最小余量分别约 83 ms 和 35 ms。不能把不同事件的最短提前量与最长初始化时长直接相减。所有切段的 Prepare 调用最长约 0.021 ms，主要是检查已有文件。

解释：50% 留下 8 MiB 的当前段可写空间，75% 留下 4 MiB。只要下一段及时准备完成，正常批次的 pwrite/fdatasync 路径不变；稳定连续写入时，需要初始化的段数主要由日志量决定，50% 不会使同一个段多初始化一次。更早触发主要提供调度/存储长尾余量，可能在写入暂停时多提前准备一个尚未使用的段。当前负载中它是次要参数，保持 50% 即可。若持续写入速度快到初始化经常赶不上，也可能变成持续瓶颈，而不只是偶发停顿。

原始结果和逐段诊断位于本地/开发机 `result/wal_threshold_20261118/`；measurements.json 保存每轮吞吐、提交/同步时间、提前量、完成余量和设备 I/O 采样摘要，validation 保存实验脚本、日志及恢复状态证明。实验未修改配置文件、未增加正式代码参数或永久诊断输出；正式实现保持 50% 触发点。
