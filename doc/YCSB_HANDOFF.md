# YCSB 页面交接实验

如果两页在节点 0、1、2 的访问占比都接近 50%、20%、30%，仅改变访问先后顺序，Hybrid 会选出不同的规则吗？这个实验用固定的事务模板来检验这一点。

## 两种顺序

对于某一组 key，节点按 `0, 2, 0, 1, 0, 2, 0, 1, 0, 2` 循环发起事务。十个时刻中，节点 0 占五次，节点 1 占两次，节点 2 占三次。其他组会平移序列并轮换节点编号，以平衡各节点的负载。

- **按秒交接**以发起事务时的 Unix 整秒为时钟。同一秒内只有一个节点发起对某组 key 的访问。交接时上一秒已发出的事务可能还没结束。测试前检查三台计算节点的时钟同步。
- **频繁共享**以各工作线程遍历一轮 16 个模板为时钟。线程各自推进，多个节点会在同一秒内访问同一组 key。没有跨机的逐笔同步，也不保证每次访问都要重新申请权限。

这里控制的是发起节点。Hybrid 的执行节点由发布的路由决定。负载生成器不会把页面类别、偏好节点或未来访问序列交给优化器。实际访问占比受每个节点完成事务的速度、冲突和采样边界影响。

## 生成与布局

每个线程有 16 个模板，每个模板有 3 组 key，每组对应一种节点偏好。每次先选模板，再根据本节点和当前时刻选其中一组。8 线程时共有 384 组，每组访问 10 个不同的 key。写比例 0.5 时，前 5 个操作读，后 5 个操作写。每页只用一个 key，避免其他 key 的访问干扰交接规律。

模板按 Lazy 和 Hybrid 的装表顺序选择每页第一条记录。启用随机装表时沿用装表种子 `0xC0FFEE`。同一批次的三种协议使用相同的逻辑 key 和读写位置。Cornus 仍用自己的按 key 分区布局，物理页号不要求相同。时间制压测下各协议发出的请求总数不同。

## 启用方法

按项目文档配置三台计算节点和一台存储节点。先用 `--plan-only` 检查配置，在各节点时钟同步后再去掉这个选项。下列命令分别生成两组独立对照和一次 Hybrid 的计划。实际执行时把 `refs` 和 `hybrid` 换成新的结果目录名。

```bash
common=(--workloads ycsb --threads 8 --run-mode time --write-txn-ratios 0.5 \
        --ycsb-shared-percent 50 --ycsb-page-bank 0 --reuse-wal-files)
python3 test_multi_node.py "${common[@]}" --modes lazy 2pc-cornus \
    --run-seconds 20 --result-dir refs --plan-only
python3 test_multi_node.py "${common[@]}" --modes hybrid --run-seconds 85 \
    --baseline-seconds 10 --calibration-seconds 10 --evaluation-seconds 20 \
    --calibration-home --calibration-pages hot --search-pages 8192 \
    --exclude-storage-fetch --fix-all-page-keys --no-validate-fusion \
    --result-dir hybrid --plan-only
```

| 参数 | 用途 |
|---|---|
| `--ycsb-shared-percent` | 指定用频繁共享方式的模板百分比，可选 0、25、50、75、100。省略时使用原有 YCSB 生成逻辑。 |
| `--ycsb-page-bank` | 选择互不重叠的一批页面，从 0 开始。10 万条记录、每页 3 条、8 线程时可选 0 至 7。 |
| `--ycsb-shuffle` | 每轮随机打乱 16 个模板，每个模板仍出现一次。 |
| `--ycsb-independent` | 每笔有放回地抽取模板和频繁共享页的轮换位置，允许连续抽到同一组。按秒交接的页仍用当前时间。与上一项互斥。 |
| `--ycsb-swap-writes` | 只适用于 50% 频繁共享、每笔写 5 个 key。相邻一快一慢两种模板互换前 0、1 或 2 个写位置，保留总写比例、每个 key 的读写属性和发起节点规律。 |

0 个交换位置时，一半模板写 5 个频繁共享页，另一半写 5 个按秒交接页。交换 2 个后，两种模板分别写 3 快 2 慢和 2 快 3 慢。若刚好跨越整秒，按各笔真正的发起时间确定交接节点。读位置始终保留原组。默认关闭所有交换。

实验要求使用时间模式、普通 `ycsb`、`write_owner_count=0` 和每笔 1 至 9 个写操作。启用时关闭原 Zipf 和 ID 复用抽样。普通 YCSB 命令中保留的本地比例参数不参与模板选取。相同批次使用固定伪随机种子，预热之后重置模板序列。

## 核对数据

- `node*/ycsb_handoff_*.tsv` 记录预热结束后的整段压测，按发起秒、线程和模板统计尝试数与成功数。每行的 `last_write_key` 用于识别模板，事务中止时可能尚未执行到该 key。开启交换时 `donor_group` 指出换入写位置来自哪一组。
- 复核交接时可按 `utc_second` 和 `group` 聚合，数出每秒有几个不同的 `home`。用 `hybrid/*/accesses.tsv` 核对实际访问和执行节点，用 `hybrid/*/page_costs.tsv` 核对权限申请和远程操作。权限申请次数与实际传输的数据页数量是两个指标。
- 比较稳态吞吐量时，独立对照读 `comparison.csv` 的 `sum_node_window_tps`。Hybrid 按 `hybrid/optimized/transactions.tsv` 中各发起节点的成功数，分别除以 `nodes.tsv` 中该节点最终的 `(stop_ns - start_ns) / 1e9` 再求和。Hybrid 自身 `comparison.csv` 为整段结果，包括统计、标定和阶段间隔。
- 用 `cmake --build build --target ycsb_handoff_test && ./build/tests/ycsb_handoff_test` 检查模板顺序、节点占比、交换前后的写集合和预热重置。脚本测试可用 `python3 -B -m unittest discover -s tests -p 'test*.py'`。
