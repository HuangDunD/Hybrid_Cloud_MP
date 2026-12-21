# 好友图负载

这组实验检验 Hybrid 能否利用发起节点偏好和稳定的联合访问关系。设节点 0 发起一笔 YCSB-Friend 事务，本地比例为 0.5，好友概率为 0.9。

1. 首 key 按 50%、25%、25% 的概率选择逻辑分区 0、1、2。假设选中分区 2，就在分区 2 的 key 列表内按 Zipf 抽首 key。
2. 后续每个位置独立决定是否选好友。选中好友时，从首 key 的好友里按权重抽取。好友与首 key 同城、同分区，因此这里一定落在分区 2。
3. 没选好友或没有可用好友时，重新按 50%、25%、25% 选择分区，再在选中分区内按 Zipf 取值。此时本地仍指节点 0。

这个例子中，如果有可用好友，给定首 key 属于分区 2，后续每个位置属于分区 2 的概率是 90% + 10% × 25% = 92.5%。首 key 和后续普通抽样共享本地概率，各自独立抽签。逻辑分区由数据布局确定，Hybrid 固定位置、当前页权限和缓存状态都不参与抽样。实际取页命中率和整笔事务的本地率需要另行统计。

## 运行

从仓库根目录执行以下命令可以预览 30 组参数，每组包括 3 种协议。正式运行时去掉 `--dry-run`，另选空的结果目录。名称中的 `-friend` 由 `test_multi_node.py` 处理，服务进程仍接收原有的表名和负载名。

```bash
python3 test_multi_node.py --dry-run \
  --workloads ycsb-friend smallbank-friend tpcc-friend tatp-friend sysbench-friend \
  --modes lazy 2pc-cornus hybrid --run-mode time --run-seconds 60 \
  --friend-local-ratios 0.5 --friend-zipf-theta 0.8 --affinity-txn-ratios 0 0.2 0.4 0.6 0.8 1 --friend-seed 42
```

| 参数 | 默认值 | 含义 |
| ---- | ---- | ---- |
| `--friend-local-ratios` | 0.5 | 首个对象及每个未选好友的位置抽取 Home 分区的概率。其余概率均分给其他节点。可指定多个值，也可用单数 `--friend-local-ratio` |
| `--friend-global-anchors` | 关闭 | 复现旧版全局抽样及不限制分区的同城图，与上一选项互斥 |
| `--affinity-txn-ratios` | 0.8 | 每次有资格选好友时的抽取概率，也接受单数选项 `--affinity-txn-ratio` |
| `--friend-zipf-theta` | 0.8 | 首个对象和普通抽样的偏斜，支持多个值 |
| `--friend-seed` | 42 | 建图种子，所有节点和三阶段使用同一张图 |
| `--friend-anchor-reuse-probs` | 0 | 每次生成首个对象时，从本线程历史窗口选取的概率，支持多档 |
| `--friend-anchor-reuse-window-size` | 64 | 每个工作线程保留的最近不同首对象数 |
| `--write-txn-ratios` | 0.6 | 写比例，YCSB 按每笔十个操作中的写操作占比计算 |
| `--threads` | 8 | 每个计算节点的工作线程数，对所有所选负载生效 |
| `--smallbank-accounts` | 300000 | 覆盖 SmallBank 的账户数，存储与计算使用同一配置 |

参考 MP-Router 仓库的[图 6 取数脚本](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/draw/revison_draw/extracted_data/extract_fig6_affinity.py#L28-L40)，固定 θ 为 0.8，改变好友比例。[图 4 取数脚本](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/draw/revison_draw/extracted_data/extract_fig4_overall.py#L39-L45)的 SmallBank 实验固定好友比例为 0.8，改变 θ。两个轴分别扫描即可，同时传多个值会产生笛卡尔积。下例同时选用取数脚本中的 1000 万账户和 16 线程参数，建图和加载成本也会随规模增加。实验集群拓扑、数据库协议和事务比例沿用本项目设置。

```bash
python3 test_multi_node.py --dry-run --workloads smallbank-friend \
  --modes lazy 2pc-cornus hybrid --run-seconds 60 \
  --friend-zipf-theta 0.1 0.6 0.8 0.9 1.1 --affinity-txn-ratio 0.8 \
  --smallbank-accounts 10000000 --threads 16
```

## 本地比例与数据布局

`--friend-local-ratios 0.9 0.5 0.1` 生成三档本地比例，和好友概率、首 key 复用概率做笛卡尔积。设为 0 时只选其他节点，设为 1 时只选本节点。单节点时始终选自己。普通负载使用独立的 `local_ratios`。没有 `friend_local_ratio` 的旧配置仍从全局抽样。

首 key 和普通位置都从元数据的 `GetNodeKeys` 列表中按分区内排名抽取。若协议改变了数据布局，相同参数下的实际 key 序列可能不同。每个参与抽样的节点都需要有对应的数据。

- YCSB 的 10 个位置依次取值。首 key 可以复用，后续位置可重复。
- SmallBank 的转账和账户合并使用支票账户表建图和抽取两个账号。合并时访问的同账号储蓄记录可能属于其他分区。普通抽样若遇到同一个账号，在所选分区内重抽不同账号。单账户操作按首次访问的表取值。
- Sysbench 使用首个点查作为起点。其余点查、范围起点和写入都按好友或普通规则抽样，连续范围本身可以跨分区。TATP 每两个请求组成一对，第二个订户按好友或普通规则抽取。
- TPC-C 使用本地比例选择业务仓库。NewOrder 独立地按商品表分区抽取首件商品，后续商品按好友或普通规则抽样。库存的仓库选择保持原有规则。

## 首个 key 跨事务复用

好友概率控制同一个首 key 会带出哪些关联对象。首 key 复用概率独立控制最近访问过的首对象能否再次成为访问起点。各线程维护自己的窗口，只有首对象进入窗口，抽到的好友不进入。重复的首对象移到最近位置，容量不足时移除最早的对象。生成时就更新历史，后续提交或中止不改变历史。

例如，某线程窗口中有 100、200、300，只有 200、300 属于刚选中的分区。复用概率为 0.9 时，有 90% 的机会从 200、300 中等概率选择，其他情况保留该分区刚抽到的 key。没有符合条件的旧 key 时也使用新 key。若选中 200，后续九个位置仍按好友概率决定是否从 200 的好友中选取。即使复用了首 key，其他节点仍可能在两次访问之间拿走页面权限。

以下命令预览 3 档首 key 复用概率和 3 种协议。普通模式的 ID 窗口保持独立。包含非零复用概率的计划会把 `friend_anchor_reuse_prob` 和 `friend_anchor_reuse_window_size` 写入计划、计算节点配置及结果，并在 Friend 目录名中附加 `-anchor0.9-win64` 等标记。只设置 0 时保留原计划格式。YCSB 的固定写者实验要求关闭首 key 复用，并使用 `--friend-global-anchors` 让指定写者逻辑独立选择分区。

```bash
python3 test_multi_node.py --dry-run --workloads ycsb-friend \
  --modes lazy hybrid 2pc-cornus --run-mode time --run-seconds 70 \
  --friend-zipf-theta 0.95 --write-txn-ratios 0.9 --affinity-txn-ratios 0.9 \
  --friend-anchor-reuse-probs 0.9 0.5 0.1 --friend-anchor-reuse-window-size 64
```

## 取样规则

借鉴 MP-Router 的[同城好友生成](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/friend_simulate.cc#L16-L177)、[双账户取样](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/smallbank.h#L182-L226)和[长事务取样](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/smallbank.cc#L1051-L1076)。按逻辑 ID 连续分成 11 个城市，MP-Router 从 5 到 15 均匀抽取每个账号的目标好友数。本项目将目标统一设为 10。每个城市按逻辑分区分组，组内不足 10 个其他对象时取全部。每个对象只补足缺少的好友，组内双向连边，双方各有自己的偏好权重。其他对象也会主动加好友，所以最终好友数可以超过 10。每个计算进程在工作线程启动前按种子建图，相同种子、数据规模和分区映射生成相同的图。采用不同分区布局的协议可能生成不同好友图。原项目的静态图使用随机种子并发生成，这里固定了建图次序和随机流。

| 名称 | 首个对象 | 后续哪些操作选好友 |
| ---- | ---- | ---- |
| `ycsb-friend` | 第 1 个 key | 后 9 个 key 分别抽取，保留原读写位置和指定写者数的约束 |
| `smallbank-friend` | 第 1 个账号 | 转账和账户合并的第 2 个账号，保留转账方向和双账号互异约束 |
| `tpcc-friend` | NewOrder 第一件商品 | 后续订单行选关联商品，保留库存去重和订单行数 |
| `sysbench-friend` | 第 1 个点查 ID | 其余点查、范围起点和写入 ID，范围仍按连续 ID 扫描 |
| `tatp-friend` | 同一工作线程每两笔中的第 1 个订户 | 第 2 笔选关联订户。每笔仍只访问一个订户，只引入跨事务关联 |

好友以首 key 的分区为准。没有合适好友时按发起节点的本地比例独立抽样。若显式设置 YCSB 的 `write_owner_count > 0`，仍执行专门的固定写者数量实验，按指定写者筛选，默认值为 0。

TPC-C 选好业务仓库后采用 [MP-Router 的供货和支付规则](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/tpcc.cc#L1385-L1431)。有多个仓库时，NewOrder 每行有 1% 概率从其他仓库供货，Payment 使用业务仓库同一区的客户。不同仓库可以属于同一个计算节点。

## 对照口径

- 用同名 `*-friend` 的好友概率 0 做无好友对照。所有比例统一使用有限 Zipf 累积分布，沿用本项目的精确前缀表实现。YCSB 和 SmallBank 的旧 ID 复用窗口关闭。原负载仍可单独选择。
- 报告中按相同的负载、首 key 本地比例、好友概率、首对象复用概率和窗口、种子、偏斜、线程数和写入比例比较 Lazy、Cornus 和 Hybrid。关注成功 TPS、成功事务时间和多写者占比。YCSB 和 Sysbench 允许同一事务多次访问同一个对象，改变好友比例可能同时改变不同 key 的数量和实际写集合大小。
- 首对象复用概率大于 0 时，各节点 `result.txt` 记录首对象生成次数 `friend_anchor_draws`、主动从窗口抽取的次数 `friend_anchor_reused` 和命中窗口的次数 `friend_anchor_seen`。分别合计各节点的次数，再除以首对象生成总数。后者包含普通抽样自然命中。预热结束时只清零计数，保留各线程窗口。Hybrid 这里覆盖预热后整个运行过程。
- Lazy 执行期直接本地取页比例按三节点 `stats_lazy_page_execute_local_ready_count` 之和除以执行阶段六类取页调用总数计算。每次持页的平均访问次数用 `stats_page_hold_completed_accesses` 之和除以 `stats_page_hold_completed_count` 之和，含首次、预热和同笔重复。Hybrid 全程的统计含三阶段切换，不能用作第三阶段独立统计。Cornus 按 key 路由，比较时另看远程行访问。
- TATP 只测相邻事务关联。要检验同一事务内的联合选页，建议先看 YCSB、SmallBank 的双账号事务和 TPC-C 的 NewOrder。
- `case_plan.tsv` 的 `local_ratio` 列记录普通抽样和首 key 的本地概率，结果目录包含 `-lr0.5` 等标记。全局抽样时该列留空。计算节点的 `effective_config.json` 保存实际下发的配置。旧版目录中同名字段可能含义不同，比较时核对版本。
- 指定本地概率后，在三个节点的 `result.txt` 中分别加总 `friend_local_draws` 和 `friend_partition_draws`，再用两者相除得到实测首对象本地比例。计数从预热结束开始，包含回滚事务。TPC-C 的首对象计数包括业务仓库和 NewOrder 首件商品，TATP 只统计每对请求的第一个订户。
- `friend_fallback_local / friend_fallback_draws` 衡量后续普通抽样选择 Home 的比例。实际抽中好友的次数由 `friend_edge_draws` 统计，跨首 key 分区的次数 `friend_cross_partition` 应为 0。以 YCSB 为例，每笔尝试在执行前生成全部 10 个位置，后两类计数之和等于首 key 计数的 9 倍。访问轨迹只包括实际到达的操作，回滚可能让后续 key 根本没有执行。
