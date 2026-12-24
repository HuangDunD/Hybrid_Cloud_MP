# YCSB-Friend-Chat 群聊负载

原来的 [YCSB-Friend](FRIEND_GRAPH.md) 仍用 `--workloads ycsb-friend`。选择 `ycsb-friend-chat` 可以让同一批写入对象重复出现，并独立调整发言人数与会话时长。两种负载都调用现有的 YCSB 事务执行函数。优化器不读取群成员、活跃人数或会话时间表。

## 一笔事务怎样生成

以三节点、10 万个 key、5 读 5 写为例。

1. 用 `--friend-seed` 洗牌所有逻辑 key，轮流分到 2499 个不重叠的群，每群 40 或 41 人。每个热度排名对应三个群，各偏好一个节点。群的生成不查询页号或物理分区。
2. 每笔事务按 Zipf 抽一个热度排名，再从该排名的活跃发言位置中均匀抽一个。每个位置在一个会话内只有一个发起节点。三个同排名的群做相同的循环偏移，确保每个节点每次都能找到对应的群。不同排名的会话切换时间错开。
3. 读发言人，再从群内抽取其他四个成员。每笔事务按指定概率共同写入这个群的前五个成员。其余事务的每个写位置各自按热度和偏好选群，再在群内抽成员。一笔内十个 key 互异。写数为 w 时，读数为 10−w，联合写集合为群内前 w 个成员。
4. 例如群 G 的联合写集合为 13、27、66、72、95。只有一名发言人时，A 上的多笔事务能在一段时间里反复写这五个 key。下一段时间可能改由 B 发起，也可能仍是 A。三名发言人时，A 和 B 可能在同一时间交替写这五个 key。三人也可能来自同一个节点。

群成员随机分布在物理页上，同页其他 key、回退写入与多个发言位置都可能改变页的实际共享程度。需要通过访问记录确认哪些页适合固定。

## 稳定对照负载

选择 `ycsb-friend-chat-stable`。保留原群成员、热度排名和联合写集合，按发起节点和线程各自的请求序号安排访问。预热结束时重置序列。固定图种子、负载种子和线程编号后，同一线程第 n 笔请求不会随执行快慢、成功与否、阶段切换或优化结果而改变。

- 单人群只有所属节点能发起该群的请求，回退写也遵守此限制。群的写集合可以在一个节点上持续复用。
- 共享群每个计算节点有一个固定发言人。以三节点、`--friend-local-ratios 0.5` 为例，每个线程对同一共享热度排名连续选择四次主群，偏好本节点的群占两次，另两个群各占一次。联合写事务反复更新同一组 key。各节点进度接近时，某个群的请求来源约为 50%、25%、25%。
- 每个线程分批将 Zipf 累积分布划为 128 层，每层取一点并打乱顺序。每个主群按独立计数安排联合写。当联合写比例为 0.9 时，每十次访问该群有九次联合写。回退写有单独的热度序列。读成员按群轮转。
- `--chat-active-users` 在稳定模式下可取 1 或计算节点数，默认两种都用。三节点时可指定 `1`、`3` 或 `1 3`。`--chat-session-ms` 仍随计划保存，稳定模式忽略其值。计算节点配置通过 `chat_stable=1` 识别稳定模式。

不同事务会被打断或提前失败，每个节点的吞吐也不同。逻辑成员仍随机散落在物理页上，同一页可能同时包含本地群和共享群成员。因此每个窗口的实际请求比例只能接近目标。评估时需检查逐页节点分布、固定规则的远程访问占比和联合写集合整体固定率。负载生成器不读取任何固定规则。

```bash
python3 test_multi_node.py --plan-only --result-dir ./stable-chat-plan \
  --workloads ycsb-friend-chat-stable --modes lazy hybrid 2pc-cornus \
  --threads 8 --run-mode time --run-seconds 105 \
  --baseline-seconds 30 --calibration-seconds 10 --evaluation-seconds 20 \
  --friend-seed 42 --friend-workload-seed 122101 --friend-zipf-theta 0.8 \
  --friend-local-ratios 0.5 --write-txn-ratios 0.5 --affinity-txn-ratios 0.9 \
  --chat-active-users 1 3 --friend-anchor-reuse-probs 0 --id-reuse-probs 0 \
  --calibration-pages hot --search-pages 8192 --exclude-storage-fetch \
  --fix-all-page-keys --no-validate-fusion
```

## 原版参数和示例

| 参数 | 含义 |
| --- | --- |
| `--chat-active-users 1 3` | 默认值。按相邻热度排名随机分配 1 人或 3 人，各占约半数的群。请求占比还受热度影响。可单独给 1 或 3，也可指定多个不重复的 1 至 10 的整数。 |
| `--chat-session-ms 1000` | 默认 1000 毫秒。按测量开始后的时间更新发言人，预热随机流与正式测量隔离。 |
| `--friend-local-ratios 0.5` | 单个发言位置有 50% 的概率来自群偏好节点。其余概率均分给其他节点。该比例不直接指定页命中率。 |
| `--affinity-txn-ratios 0.9` | Chat 对整笔写集合抽一次。旧版 Friend 对首 key 之后的每个位置独立抽，二者数值相同也不能解释成同一负载。 |
| `--friend-zipf-theta 0.8` | Chat 以群的热度排名为抽样单位。 |
| `--friend-workload-seed 122101` | 控制各线程抽样和发言节点的切换。群成员、活跃人数分配和会话错开的时间由图种子决定。 |

在 Linux 仓库根目录预览计划。部署和准入条件沿用 `test_multi_node.py`。配置计算和存储节点后，去掉 `--dry-run` 并指定新的结果目录即可执行。

```bash
python3 test_multi_node.py --dry-run --workloads ycsb-friend-chat \
  --modes lazy 2pc-cornus hybrid --threads 8 --run-mode time --run-seconds 85 \
  --write-txn-ratios 0.5 --friend-zipf-theta 0.8 --friend-local-ratios 0.5 \
  --friend-seed 42 --friend-workload-seed 122101 --affinity-txn-ratios 0.9 \
  --chat-active-users 1 3 --chat-session-ms 1000 --friend-anchor-reuse-probs 0 \
  --baseline-seconds 10 --calibration-seconds 10 --evaluation-seconds 20 \
  --calibration-home --calibration-pages hot --search-pages 8192 \
  --exclude-storage-fetch --fix-all-page-keys --no-validate-fusion
```

Chat 要求时间模式、Zipf 采样、每笔写入 1 至 9 次、关闭首 key 复用、`write_owner_count=0`。至少需要 `10 × 节点数 × (节点数 + 1)` 条记录。对照实验可分开运行两个基线 20 秒，给 Hybrid 预留 85 秒用于三个阶段以及搜索、切换和采集。比较稳态吞吐时取第三阶段每个节点成功数除以各自实测窗口长度再相加。Hybrid 的整轮 TPS 还包括前两个阶段和窗口外的事务。

## 可核对的结果

- 每个模式的 `node0/ycsb_chat_groups.tsv` 记录群、偏好节点、活跃人数和有序成员列表。
- 各节点 `ycsb_chat_counts_线程号.tsv` 记录正式测量期间每群的尝试数、联合写尝试数、提交数、联合写提交数和成员分配指纹。这里的联合写描述生成意图，失败事务可能只执行部分写入。
- 各节点 `ycsb_chat_sample_线程号.tsv` 记录每线程最早的 32 个测量样本，含相对毫秒时间、群、位置、是否联合写和实际生成的十个 key。同一构建和种子下可以根据样本时间重放。不同吞吐会导致各模式第 n 笔事务的发起时间不同。
- Hybrid 的实际写入、执行节点和最终规则见 `hybrid/*/accesses.tsv`、`hybrid/*/transactions.tsv` 与 `hybrid/optimized_rules.tsv`。用第三阶段规则回放第一阶段的成功事务，可以检验优化器预测的写者分布。
