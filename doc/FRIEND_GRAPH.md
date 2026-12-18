# 好友图负载

这组实验检验 Hybrid 能否利用稳定的联合访问关系。以 `ycsb-friend` 为例，无论事务由哪个节点发起，首个 key 都从全表逻辑 ID 按 Zipf 抽取。若抽到 100，且 100 的好友有 121、307、608 等，后续每个位置独立地以 80% 的概率从这组好友按权重抽取，其余从全表按 Zipf 取值。下一笔以 100 开头的事务仍会用同一组好友。单个好友可以重复出现。

五种 `*-friend` 均跳过本地事务比例，好友概率为 0 的对照组也遵守这个规则。实际有多少操作在本节点执行，取决于抽到的 ID、数据布局和执行协议。普通负载继续使用 `local_ratios`。例如设为 `[0.1, 0.5, 0.9]`，其他参数只给一个值，普通 YCSB 生成 3 组，YCSB-Friend 生成 1 组。

## 运行

从仓库根目录执行以下命令可以预览 30 组参数，每组包括 3 种协议。正式运行时去掉 `--dry-run`，另选空的结果目录。名称中的 `-friend` 由 `test_multi_node.py` 处理，服务进程仍接收原有的表名和负载名。

```bash
python3 test_multi_node.py --dry-run \
  --workloads ycsb-friend smallbank-friend tpcc-friend tatp-friend sysbench-friend \
  --modes lazy 2pc-cornus hybrid --run-mode time --run-seconds 60 \
  --friend-zipf-theta 0.8 --affinity-txn-ratios 0 0.2 0.4 0.6 0.8 1 --friend-seed 42
```

| 参数 | 默认值 | 含义 |
| ---- | ---- | ---- |
| `--affinity-txn-ratios` | 0.8 | 每次有资格选好友时的抽取概率，也接受单数选项 `--affinity-txn-ratio` |
| `--friend-zipf-theta` | 0.8 | 首个对象和普通抽样的偏斜，支持多个值 |
| `--friend-seed` | 42 | 建图种子，所有节点和三阶段使用同一张图 |
| `--threads` | 8 | 每个计算节点的工作线程数，对所有所选负载生效 |
| `--smallbank-accounts` | 300000 | 覆盖 SmallBank 的账户数，存储与计算使用同一配置 |

参考 MP-Router 仓库的[图 6 取数脚本](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/draw/revison_draw/extracted_data/extract_fig6_affinity.py#L28-L40)，固定 θ 为 0.8，改变好友比例。[图 4 取数脚本](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/draw/revison_draw/extracted_data/extract_fig4_overall.py#L39-L45)的 SmallBank 实验固定好友比例为 0.8，改变 θ。两个轴分别扫描即可，同时传多个值会产生笛卡尔积。下例同时选用取数脚本中的 1000 万账户和 16 线程参数，建图和加载成本也会随规模增加。实验集群拓扑、数据库协议和事务比例沿用本项目设置。

```bash
python3 test_multi_node.py --dry-run --workloads smallbank-friend \
  --modes lazy 2pc-cornus hybrid --run-seconds 60 \
  --friend-zipf-theta 0.1 0.6 0.8 0.9 1.1 --affinity-txn-ratio 0.8 \
  --smallbank-accounts 10000000 --threads 16
```

## 取样规则

借鉴 MP-Router 的[同城好友生成](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/friend_simulate.cc#L16-L177)、[双账户取样](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/smallbank.h#L182-L226)和[长事务取样](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/smallbank.cc#L1051-L1076)。按逻辑 ID 连续分成 11 个城市，MP-Router 从 5 到 15 均匀抽取每个账号的目标好友数。本项目将目标统一设为 10，城市内不足 10 个其他对象时取全部。每个对象只补足缺少的好友，同城双向连边，双方各有自己的偏好权重。其他对象也会主动加好友，所以最终好友数可以超过 10。每个计算进程在工作线程启动前按种子建图，跨协议保持逻辑关系相同。原项目的静态图使用随机种子并发生成，这里固定了建图次序和随机流。

| 名称 | 首个对象 | 后续哪些操作选好友 |
| ---- | ---- | ---- |
| `ycsb-friend` | 第 1 个 key | 后 9 个 key 分别抽取，保留原读写位置和指定写者数的约束 |
| `smallbank-friend` | 第 1 个账号 | 转账和账户合并的第 2 个账号，保留转账方向和双账号互异约束 |
| `tpcc-friend` | NewOrder 第一件商品 | 后续订单行选关联商品，保留库存去重和订单行数 |
| `sysbench-friend` | 第 1 个点查 ID | 其余点查、范围起点和写入 ID，范围仍按连续 ID 扫描 |
| `tatp-friend` | 同一工作线程每两笔中的第 1 个订户 | 第 2 笔选关联订户。每笔仍只访问一个订户，只引入跨事务关联 |

好友选择不按发起节点筛选。没有合适好友时回到普通全局取样。若显式设置 YCSB 的 `write_owner_count > 0`，仍执行专门的固定写者数量实验，按指定写者筛选，默认值为 0。

TPC-C 在所有仓库中抽取业务仓库，采用 [MP-Router 的供货和支付规则](https://github.com/HuangDunD/MP-Router/blob/f8e0256fd593314b67cc61c2729f44db5f4e17d9/serve/test/tpcc.cc#L1385-L1431)。有多个仓库时，NewOrder 每行有 1% 概率从其他仓库供货，Payment 使用业务仓库同一区的客户。不同仓库可以属于同一个计算节点。

## 对照口径

- 用同名 `*-friend` 的比例 0 做无好友对照。所有比例统一使用有限 Zipf 累积分布，沿用本项目的精确前缀表实现。YCSB 和 SmallBank 的旧 ID 复用窗口关闭。原负载仍可单独选择。
- 报告中按相同的负载、好友概率、种子、偏斜、线程数和写入比例比较 Lazy、Cornus 和 Hybrid。关注成功 TPS、成功事务时间和多写者占比。YCSB 和 Sysbench 允许同一事务多次访问同一个对象，改变好友比例可能同时改变不同 key 的数量和实际写集合大小。
- TATP 只测相邻事务关联。要检验同一事务内的联合选页，建议先看 YCSB、SmallBank 的双账号事务和 TPC-C 的 NewOrder。
- `case_plan.tsv`、结果目录、`metadata.json` 和汇总表记录好友比例及种子。共享表格中的 `local_ratio` 列在新 Friend 行留空，结果目录不带 `-lr`。旧目录带 `-lr` 的 Friend 实验使用不同的抽样方式，应单独比较。每个计算节点的 `effective_config.json` 保存实际下发的配置。
