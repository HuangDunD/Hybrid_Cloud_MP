# PPS 下单事务

本实验选择 [PPS 的 OrderProduct 事务](https://www.vldb.org/pvldb/vol10/p553-harding.pdf#page=5)。产品、零件和用料关系参照 [Deneva 的装载器](https://github.com/mitdbg/deneva/blob/master/benchmarks/pps_wl.cpp#L207-L226) 和[本地产品请求生成器](https://github.com/mitdbg/deneva/blob/master/benchmarks/pps_query.cpp#L312-L331)。本变体专门测下单，省略供应商查询与修改配方等事务。各产品的用料清单在本轮内保持不变。

## 一笔订单（默认配置）

三个节点均匀分配产品，产品号从 0 开始。节点 A 的编号为 0，选择 0、3、6 等产品之一。订单发起方只受产品号影响，与零件所在位置无关。

1. 在同一事务中先读一条产品记录，取出其中的 6 个零件编号。
2. 按清单对 6 种不同的零件各扣减 1 件库存。若出现库存不足则中止，正常情况下整体提交。
3. 另一种产品可能用到相同零件，也可能用到和它同页的其他零件。两种情况都会增加页面被不同节点写入的机会。

## 数据和路由

保留 YCSB 的堆表、索引、记录宽度和装载路径，以便复用协议实现。存储、计算进程的底层参数仍为 `ycsb`。新工作负载使用独立的请求生成器和事务函数。库存键为 0 到 8,999，每种初始库存 10 亿。产品和它的用料清单合并在一行，键为 9,000 加产品号。每行开头存储类型校验值、键和库存量或固定清单。

三个方案共用 Cornus 的物理布局。装载器按键对 3 取模分组，每组内按键升序装页，每页最多 3 行。每组轮流占用一段连续的页，段长由 `partition_size_per_table` 指定。段长为 400 时，第 1 页装 0、3、6，第 401 页装 1、4、7，第 801 页装 2、5、8。装载时逐键校验页号和槽位。分区尾段可能有空页，按页内实际的键区分库存和只读清单，不能把前 3,000 个页号直接当作全部库存页。

统一装页只影响 PPS。Cornus 仍按键路由，Lazy 在发起节点按页取权限，Hybrid 仍由优化器根据采集到的访问统计选择固定页及目标节点。旧版 Lazy 和 Hybrid 使用顺序装页，切换到此版时须新建 PPS 数据与 WAL。

## 参数和重现

| 参数 | 默认值 | 说明 |
|---|---|---|
| `--pps-products` | 300 1500 6000 | 正整数，每个值都是 3 的倍数 |
| `--pps-seed` | 42 | 生成静态清单和线程输入流的种子 |
| `--pps-items` | 6 | 每单扣减的不同零件数，允许 1 到 24 |
| `--pps-external` | -1 | 默认全库存均匀抽样，或指定 0 到清单长度之间的外采件数 |

默认配置下，Python 驱动用 `random.Random(seed).sample(range(9000), 6)` 的连续调用生成清单，将它保存到本次实验计划。每档都取相同目录的前缀。每线程使用独立随机流均匀抽取本节点产品。预热结束时重置订单流，Hybrid 的三个阶段连续推进。脚本核对各节点生效的清单摘要和每线程的前 32 笔正式请求。脚本级本地比例 1 指产品在发起节点，写事务比例 1 指每笔都含写入。每笔订单读 1 份清单，更新的库存行数由 `--pps-items` 决定。

### 只读预热和阶段切换

三个方案的 PPS 预热都读取产品清单和所有对应的库存记录，不扣库存。库存记录只加入读集，不获取行写锁，不创建更新版本。预热结束后继续使用相同的页缓存，正式订单流从各线程的测量种子开始。首次正式写入可能需要升级预热留下的共享权限。

默认连续运行的 PPS Hybrid 只在采集窗口内发起新订单。工作线程先在采集器中登记，再生成订单和获取快照。关窗后已登记的订单继续完成，后续订单等下一次开窗。导出、搜索、发布规则和最后阶段结束后的等待期间，节点仍可处理 RPC 和刷新日志。外层计时需要容纳全部窗口和统计导出，否则驱动会报采集不完整。比较时只使用最后一个 `optimized` 窗口的成功 TPS。

核验时，逐节点比较 `result.txt` 的 `benchmark_window_attempts` 和三个阶段的事务尝试数之和。使用独立初始化的 WAL 时，预热结束后 `storage/storage_timing_stats.txt` 的 `storage_wal_start_offset_nodeN` 应为零。第三阶段后不再发起订单，全部在途事务及日志排空后的 `storage_wal_end_offset_nodeN` 是对应流持久化到的字节位置，含帧头，不含预分配的空白空间。应分别与各流的缓存阈值比较。

按仓库说明配置三台计算节点和一台存储节点。以下示例分别生成两条基线及 Hybrid 的计划。各基线测量 30 秒。

```bash
python3 test_multi_node.py --plan-only --workloads pps --pps-products 300 1500 6000 \
  --pps-seed 42 --modes lazy 2pc-cornus --threads 8 --run-mode time --run-seconds 30 \
  --result-dir result/pps-base
python3 test_multi_node.py --plan-only --workloads pps --pps-products 300 1500 6000 \
  --pps-seed 42 --modes hybrid --threads 8 --run-mode time --run-seconds 180 \
  --baseline-seconds 25 --calibration-seconds 25 --evaluation-seconds 25 \
  --calibration-pages grouped --candidate-pages 5000 --calibration-group-percent 95 \
  --search-pages 8192 --exclude-storage-fetch --fix-all-page-keys --no-validate-fusion \
  --result-dir result/pps-hybrid
```

执行时去掉 `--plan-only`，并将 `--result-dir` 改成新目录。每次独立运行新建 WAL，关闭 `--reuse-wal-files`。连续运行的 Hybrid 各阶段共用该轮 WAL。

源代码中 `tests/test_benchmark_pps.py` 检查计划和请求，CMake 目标 `pps_order_test` 检查产品分布、预热隔离和采样。

## 分两次运行 Hybrid

第一次只生成规则。下面沿用一次 T0 实验的配置。将 `result/old-t0` 换成包含原始 `config.json` 的结果目录。`--pps-from-plan` 只取 PPS 清单、规模、种子和读写配置。历史 T0 与 T100 都有 6000 个模板、种子 42、每笔 14 写 10 读，实际清单不同。普通 PPS 可以把第一条命令的 `--pps-from-plan result/old-t0` 换为 `--workloads pps --pps-products 6000`。

```bash
python3 test_multi_node.py --pps-from-plan result/old-t0 --threads 8 \
  --hybrid-train-only --baseline-seconds 20 --calibration-seconds 20 \
  --feedback-seconds 10 --feedback-min-samples 100 --run-seconds 240 \
  --calibration-pages grouped --calibration-group-percent 95 \
  --candidate-pages 5000 --search-pages 8192 --min-page-gain-us 0.1 \
  --result-dir result/train

python3 test_multi_node.py --pps-from-plan result/train --threads 8 \
  --hybrid-rules result/train --modes hybrid lazy 2pc-cornus \
  --run-seconds 20 --result-dir result/measure
```

- 第一次的 240 秒是超时上限。采样 20 秒、标定 20 秒、试跑 10 秒，加上导出和两次搜索，完成后立即退出。省略两个 `--feedback-*` 参数即可跳过试跑。此例 `calibration_hot_pages=true`、`calibration_home=false`，组大小和束宽均为 8。生成总耗时和搜索耗时分别见 `training.csv` 的 `training_seconds` 和 `search_seconds`，均不含启动和事务预热。
- 每个用例生成 `result/train/<用例>/hybrid/hybrid_rules.json`。`pages` 每行按表号、页号、目标节点排列，`keys` 每行按表号、键、目标节点排列。第二次可传这个文件，或传整次生成结果目录按负载匹配。驱动核对文件摘要、协议、节点数和负载，将规则存入本次计划后分发。各节点在事务预热前核对页面和键。旧实验的裸 TSV 缺少这些校验信息。
- 第二次为每个方案重启服务并独立初始化 WAL，禁止 `--reuse-wal-files`。按当前默认值先预热 10 秒，再计时 20 秒。Hybrid 直接执行保存的规则。例如节点 0 的事务访问页 1 和页 2，页 1 固定到节点 2，页 2 未固定，则页 1 交给节点 2 执行，页 2 按 Lazy 处理。合法的零页规则让整笔事务走 Lazy。
- 正式成功 TPS 看 `result/measure/comparison.csv` 的 `sum_node_window_tps`。加载模式跳过采集和搜索。每个节点在 `result.txt` 中记录加载的版本和键数，驱动会拒绝版本或键数不符、完全没有事务尝试的结果。分开启动能隔离前序负载，操作系统仍可能回收 WAL 文件缓存。

## 可控外采实验

本扩展用零件编号对 3 取模表示供货分区。产品 0 在节点 0 下单，若指定 `--pps-items 4 --pps-external 1`，一份可能的清单是 6、10、21、30。其中 6、21、30 来自分区 0，10 来自分区 1。生成器从外采池、本地池分别无放回抽样，再打乱本单的顺序。所有协议读相同的配方，事务执行器不接收分区偏好提示。

Cornus 按键路由，本例成功时有两个写者。Lazy 下，零件 9、12、15 在同一页。若节点 0 和节点 1 的订单分别写 9 和 12，仍可能引起页面迁移。Hybrid 的固定目标同样以页为单位。外采件数决定了一个键与其产品之间的分区关系，不能直接当作 Lazy 的迁页次数或 Hybrid 的远程访问次数。失败订单可能提前中止。

用下列选项分别替换上面两条计划命令的产品数部分，并为每次实验选择未使用过的结果目录。

| 产品数 | 每单零件数 | 外采件数 | 参数 |
|---|---|---|---|
| 30 | 18 | 16 | `--pps-products 30 --pps-items 18 --pps-external 16` |
| 90 | 18 | 16 | `--pps-products 90 --pps-items 18 --pps-external 16` |
| 6000 | 18 | 1 | `--pps-products 6000 --pps-items 18 --pps-external 1` |

30 与 90 两组仅改变目录规模。6,000 组还改变了外采件数，和前两组的差异无法归因于单个参数。固定的配方允许对每个产品精确重放写者集合。实际页面访问顺序、冲突、中止和延迟仍随并发执行变化。
