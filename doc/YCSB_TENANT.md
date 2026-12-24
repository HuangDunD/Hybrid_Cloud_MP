# 多租户 YCSB

这是基于本项目 YCSB 的事务型变体。使用原有单表、字段、索引和事务执行代码，替换生成 10 个 key 的步骤。默认的普通 YCSB、Friend、Chat 和 Handoff 保持原样。

## 一笔事务怎么生成

以 50% 共享、每笔 3 读 7 写为例。表中 300 个租户各有 96 个连续 key。租户 0 到 149 跨节点共享，150 到 299 由各自的首选节点独享。租户号除以 3 的余数对应首选节点 A、B、C。

1. A 上的线程随机选一组相邻的 3 个租户。100 组等概率。假设抽中了 6、7、8，这三个租户都共享。A 以 50%、25%、25% 的概率分别选中 6、7、8。B 选中它们的概率为 25%、50%、25%，C 为 25%、25%、50%。
2. 假设 A 选中了租户 7。它从 key 672 到 767 中按 Zipf 权重无放回抽 10 个，再随机打乱。可能读 675、735、704，写 691、763、746、727、750、711、689。只将这 10 个逻辑 key 传给原来的 YCSB 事务。
3. 如果第一步抽中 156、157、158，它们都独享。A 一定选 156，B 一定选 157，C 一定选 158。同一租户仍然随机选 10 个 key。

三节点的发起总量相等时，租户 7 的请求长期约有一半来自 B，其余各四分之一来自 A 和 C。实际份额还受各节点速度影响。各租户内部的热点排名在一次运行中保持不变。相关的记录会反复一起写，具体的 10 个 key 每笔重新抽。该设计只对租户内访问作出约束，不保证精确的下一笔请求、锁等待或权限转移次数。

## 调整参数

| 选项 | 默认 | 含义 |
|---|---|---|
| `--tenant-shared-percent` | 50 | 0 到 100 的整数。设为 50 时，150 个租户共享，预计约一半事务访问它们 |
| `--write-txn-ratios` | 0.5 | 每笔写操作占比，按 0.1 递增。例如 0.7 表示每笔写 7 条，其余 3 条只读 |
| `--zipf-theta` | 0.6 | 租户内部的 key 偏斜，取值大于等于 0 且小于 1。0 为均匀抽取 |
| `--tenant-seed` | 42 | 32 位无符号数，同时决定每个租户内部的热点排名和各线程的请求流 |
| `--tenant-write-pattern` | `random` | 原始抽样。可改为 `matched`、`split`、`single` 做 3 读 7 写对照 |
| `--tenant-write-local-percent` | 不指定 | 只用于 `single`，整数 0 到 100。指定后，控制唯一写分区等于发起节点的概率 |

选择 3 个计算节点。该变体单独生成计划，自动关闭 ID 复用。采用顺序装载，当前每页 3 条，每个租户覆盖 32 个 Lazy 或 Hybrid 数据页。Cornus 仍按原有 key 分区装载。一个租户内可同时抽到同页的不同 key。任何模式都不预设固定规则，优化器读不到租户标签。计划中的 `local_ratio` 记录发起节点恰为租户首选节点的期望比例，不能解释为物理本地命中率。

## 只改变写入分区的对照

原始 `random` 允许一笔事务访问同页的多个 key。新增的三个模式都从同一个租户抽取 10 个不同的逻辑页，每页访问一条记录。按原有 Zipf 权重抽 key，遇到已选的逻辑页就重抽，然后打乱顺序。前三个 key 用于读取。后七个只保留逻辑页号，用另一条随机流选择页内的写入位置。由此保留页级热点，写入 key 的分布与原始模式有所不同。比较写入集中度时使用 `matched` 作对照。

假设节点 A 发起一笔事务，选中的一个写页含 key 690、691、692。Cornus 按 `key % 3` 将这三条记录分别分给 A、B、C。若决定这次写 B，则事务写 691。Lazy 也收到同一个 key。这里的“页”按顺序装载时每 3 个连续 key 定义，Cornus 的实际物理页布局可能不同。

| 写入模式 | 七个写 key 的选择 |
|---|---|
| `matched` | 每个写页独立等概率选择 A、B、C |
| `split` | 随机选择两个不同分区，随机分配 5 个写页给主分区，其余 2 个给另一个分区 |
| `single` | 等概率选择一个分区，7 个写页都选择该分区的 key。设 `--tenant-write-local-percent 80` 时，若 A 发起，选 A、B、C 的概率变为 80%、10%、10% |

不指定写分区本地比例时，三种模式每笔事务预期有约 6.67 个 key 归属远端。显式提高本地比例会同时减少远程访问，应单独分析。同一种子和共享比例下，每线程对应位置的租户、逻辑页顺序和读 key 保持一致。参数只控制请求生成，数据库仍按原有规则执行。

时间模式下，新增模式在各节点的 `compute.out` 记录 `TENANT_WINDOW 线程号 窗口号 请求数 校验值`。窗口按正式运行总时长三等分，从 0 起编号。按每个线程的请求数回放 `Cursor::Next(true)`，在每个窗口从 0 开始将 10 个 key 依次累加为 `h = h * 1000003 + key + 1`，使用无符号 64 位整数。统计对象是生成的请求，含后来中止的事务。Hybrid 的三个采集阶段与总时长的三个等分窗口不同。

## 运行与核对

按仓库说明配置三台计算节点和存储节点。该负载在时间模式下默认用 30 秒测独立基线。包含 Hybrid 时，计划内每个模式的总运行时间默认为 420 秒，Hybrid 的采集、标定、评估各 30 秒，留出其余时间供导出、联合搜索和发布规则。为保持基线和第三阶段同为 30 秒，分别创建两个计划。以下命令只生成计划，每次测量使用新的结果目录。

```bash
python3 test_multi_node.py --plan-only --workloads ycsb-tenant --tenant-shared-percent 50 \
  --tenant-seed 42 --zipf-theta 0.6 --write-txn-ratios 0.7 --threads 8 \
  --modes lazy 2pc-cornus --run-mode time --run-seconds 30 --result-dir result/tenant-base
python3 test_multi_node.py --plan-only --workloads ycsb-tenant --tenant-shared-percent 50 \
  --tenant-seed 42 --zipf-theta 0.6 --write-txn-ratios 0.7 --threads 8 \
  --modes hybrid --run-mode time --run-seconds 420 --baseline-seconds 30 \
  --calibration-seconds 30 --evaluation-seconds 30 --calibration-pages grouped \
  --search-pages 8192 --exclude-storage-fetch --fix-all-page-keys --no-validate-fusion \
  --result-dir result/tenant-hybrid
```

用 `python3 test_multi_node.py --resume-result-dir result/tenant-base` 执行基线计划，对 Hybrid 目录执行同样操作。比较时独立模式取各节点成功提交 TPS 之和，Hybrid 只取第三阶段各节点成功数除以各自实测时长后求和。

将 `grouped` 换成 `hot` 可复现原有的纯热点选页方式。使用 `grouped` 时，1,000 页的预算最多用 480 页整组采样，其余按热度补齐。
如果第一阶段观察到每组 32 页，且三个目标节点都有足够的跨节点写入组，则每个目标节点各选 5 组。优化器仅使用共同写入记录和各页面的访问统计。

每个节点的 `ycsb_tenant_sample_线程号.tsv` 保存正式窗口前 32 次尝试。使用同一构建、相同参数和种子时，应逐线程核对三个方案的样本。预热转正式时切换一次随机流，之后跨阶段连续推进。按时间运行时，不同方案的总笔数及线程间交错仍会不同。实际节点偏好可以在各阶段的 `accesses.tsv` 中按 page、home 汇总，并对共享和独享页面分别比较。
