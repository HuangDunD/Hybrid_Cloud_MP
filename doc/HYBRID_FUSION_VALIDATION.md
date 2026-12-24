# 复核未固定页的 Fusion 执行收益

这是可选实验开关，默认关闭。启用后仍然采集三个窗口，第一阶段生成候选页和目标节点，第二阶段固定标定页，第三阶段执行最终规则。联合搜索、Beam 宽度、提交定价、固定页的 key 展开方式保持原样。

## 动机

在短窗口中，部分页面刚好多发生几次写入或权限申请，按第一阶段执行耗时排序会倾向选中这些页。第二阶段没有参与标定的页面仍走 Fusion，它们的执行耗时和访问分布可用来检查第一阶段挑出的方案能否持续获益。第二阶段有一部分页面已经固定，整个集群的排队、负载和标定价格都可能发生变化，所以这次复核仍有误差。

## 计算方法

设原搜索提出方案 S，其中第二阶段已经固定过的页面集合为 A，其余页面集合为 B。N₁ 和 N₂ 分别是两个阶段的事务尝试数，含失败事务。Gᵢ 为第 i 阶段的 Fusion 访问总耗时减去按固定单价计算的访问总耗时。固定单价一律来自原标定表。每个页面一直使用第一阶段确定的目标节点。

| 量 | 累计纳秒，按第一阶段的尝试数换算 |
|---|---|
| 原执行收益 | G₁(A) + G₁(B) |
| 复核执行收益 | G₁(A) + G₂(B) × N₁ / N₂ |
| 两个方案共同的提交增量 | 第一阶段按实际 changed 写集合联合回放的提交增量，含一次全局 Home 修正 |
| 预计净收益 | 执行收益减去提交增量 |

例如，第一阶段共 20 万笔，第二阶段共 18 万笔。A 在第一阶段节省 0.1 秒，B 在第一阶段节省 3.6 秒，在第二阶段多花 1.8 秒。原提交增量为 1.5 秒。原方案每笔预计节省 11 微秒，复核后每笔预计多花 17 微秒。第三阶段回到全 Fusion。

- 两次净收益都严格大于零才发布原方案。复核一次完整方案，不用第二阶段再次挑选页面。这样可以保留页面间的写者关联，并避免把第二阶段中偶然昂贵的页再次挑出来。
- 已标定的 A 不能用第二阶段耗时充当 Fusion 样本。A 保留原估计。若全在 A 中，复核等价于原估计。
- B 中没有命中第二阶段的页按零访问处理。若 B 非空却全部缺失，或观测到无法定价的访问，复核判为不可用，最终不固定页面。
- 复核只更换执行收益一项。若写者组合、事务中止行为或提交延迟发生变化，仍可能产生预测偏差。两阶段都参与了标定或建模，模型外检验应看第三阶段及独立的对照。

## 复现实验

使用已经配置好内网地址和凭据的集群。存储、计算和远端协调服务要使用同一次构建，更新 collection.proto 后重新运行 CMake。下面是 456 的单次示例，图种子为 42，工作线程种子为 122101。

```sh
python3 test_multi_node.py --workloads ycsb-friend --modes hybrid --threads 8 \
  --run-mode time --run-seconds 85 --baseline-seconds 10 --calibration-seconds 10 \
  --evaluation-seconds 20 --calibration-home --calibration-pages hot --search-pages 8192 \
  --friend-local-ratio 0.5 --affinity-txn-ratio 0.9 --friend-seed 42 \
  --friend-workload-seed 122101 --friend-anchor-reuse-probs 0 --friend-zipf-theta 0.8 \
  --write-txn-ratios 0.1 --exclude-storage-fetch --fix-all-page-keys \
  --reuse-wal-files --validate-fusion --result-dir results_456_v10
```

将开关改为 `--no-validate-fusion` 并换一个结果目录，可运行原版对照。要加长采样，分别设置前两阶段秒数，给 `--run-seconds` 留出采集、搜索和发布开销。评估阶段保持 20 秒。本实验对 30 / 30 / 20 和 60 / 60 / 20 分别留出 145 和 240 秒的正式运行时间。

`--friend-workload-seed` 控制 Friend 工作线程的随机流，范围为 0 到 4294967295，默认 0 复用原有的生成序列。`--friend-seed` 仍控制好友图。每组对照可以共用工作线程种子，重复轮次更换该种子。按时间运行时，协议吞吐与线程调度不同，实际处理的事务序列仅部分重合。

## 读日志

- `hybrid/request.json` 中的 `validate_fusion` 记录生效开关。节点的 `effective_config.json` 中可查 `friend_workload_seed`。
- `hybrid/search.tsv` 中 `proposal` 保留原始估计。启用复核且方案非空时追加 `validation`，其中 `checked` 是有效复核的页数，`sampled` 是沿用第一阶段估计的标定页数，`absent` 是无访问的页数，`invalid` 是定价失败的页数。`retained_ns` 和 `second_ns` 分别记录 G₁(A) 和未换算的 G₂(B)。
- `selected` 与 `hybrid_reply.json` 使用最终发布决定和对应收益。若未固定页面，预计净收益为 0。读取 `optimized_rules.tsv` 可核对实际 key 规则。
- `hybrid/phases.tsv` 的 `optimized.commit_rate` 按设定秒数计算。实际吞吐对照用下述逐节点口径。按第一阶段与第三阶段的 `mean_execute_ms + mean_commit_ms` 之差估算实测节省，含失败尝试，不含 Begin。每笔预计节省微秒数为所选方案净纳秒数除以第一阶段尝试数，再除以 1000。

原方案若被拒绝，实测只反映全 Fusion 的性能。即使判断正确，也不能把回退到全 Fusion 记作固定页带来的加速。为了比较预测误差，可用关闭复核时实际发布的方案，离线计算同一组页面的两种估计，并与同一段第三阶段结果对照。

## 按节点实测时间复算 TPS

协调端依次启动各节点，等所有节点启动后才开始计算设定的秒数，停止时也逐节点发 RPC。每个节点在开启新窗口前需要清空上一个窗口的记录。因此各节点采集长度可能不同，特别是上一阶段采集了大量事务时。按统一设定秒数除总提交数会高估吞吐。

以下命令只读取原始结果，在标准输出生成 CSV。参数可以是含有 phases.tsv 的目录，或它的上级目录。可以将多个结果目录作为参数一起传给工具。

```sh
python3 tools/benchmark/hybrid_window_tps.py results_456_v10/case_*/hybrid
```

工具先检查每个节点的采集批次、结束状态、事务完成标记和规则版本，再与 phases.tsv 核对总尝试数与提交数。保留按配置秒数得到的 `nominal_tps`，另算 `sum_node_window_tps`。后一列按 transactions.tsv 的 home 序号分开统计成功事务，分别除以同一节点在 nodes.tsv 中的 `(stop_ns - start_ns) / 1e9` 再相加。

测试脚本对独立 Lazy 和 Cornus 也按各节点速率求和。窗口的边界仍有细微区别。Hybrid 收集窗口内开始的事务并等待完成，独立对照只计入截止前完成的提交。3 节点、每节点 8 线程、每线程 1 个在途事务，窗口至少 20 秒时，结束边界最多涉及 24 笔，折合至多 1.2 TPS。各节点起止时刻没有严格同步，无法仅用这些日志截取一个所有节点完全相同的时间段。第三阶段吞吐也没有包含前两阶段的采集、搜索和切换代价。
