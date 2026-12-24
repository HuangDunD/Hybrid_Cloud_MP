# SmallBank 的 SendPayment 单事务实验

`--workloads smallbank-payment` 复用 SmallBank 的原始账户数据和 SendPayment 存储过程。论文中建议写作「SmallBank，100% SendPayment，本分区均匀付款、全局 Zipf 收款」，与原版六类事务的混合结果分开报告。原来的 `smallbank` 和 `smallbank-friend` 仍可单独运行。

## 一笔转账

1. 线程在节点 A 上启动。按原始 Checking 表的插入顺序把账户均分给计算节点。30 万个账户、3 个节点时，A 从前 10 万个位置等概率选出付款账号。开启原有随机装载后，这些位置对应的账号并不连续。
2. 从全部 30 万个账户中选择收款账号。账号 i 的抽样权重为 `(i+1)^(-θ)`，排除付款账号。θ 为 0 时收款人均匀分布，θ 越大，转账越集中到少数账号。
3. 执行原有 SendPayment。余额足够时，付款方 Checking 余额减少 5，收款方 Checking 余额增加 5。原始余额为 10000。Savings 表仍然装载。

该模式固定 `local_ratio=1`、`write_txn_ratio=1`、`id_reuse_prob=0`。这里的本地比例只说明付款人属于发起节点的**逻辑分区**。每个节点都能给任一账户转账。即使付款人分区固定，作为收款人时仍可能被其他节点更新。

每个线程独立抽样。正式测量开始时重置一次请求序列，Hybrid 内部阶段切换不重置。相同构建下，同一节点、同一线程、同一请求序号应产生相同的两个账号。原始装载顺序沿用 C++ 标准库洗牌，跨标准库实现对照时需额外核对样本。

## 复现实验

在已配置集群和构建环境的仓库根目录运行。下面先给出生成实验计划的命令。实际运行时分别使用新的结果目录并移除 `--plan-only`。

```bash
python3 test_multi_node.py --plan-only --result-dir ./payment-baselines \
  --workloads smallbank-payment --smallbank-accounts 300000 --threads 8 \
  --zipf-theta 0.6 0.9 --run-mode time --run-seconds 20 --modes lazy 2pc-cornus

python3 test_multi_node.py --plan-only --result-dir ./payment-hybrid \
  --workloads smallbank-payment --smallbank-accounts 300000 --threads 8 \
  --zipf-theta 0.6 0.9 --run-mode time --run-seconds 105 --modes hybrid \
  --baseline-seconds 30 --calibration-seconds 10 --evaluation-seconds 20 \
  --calibration-pages hot --search-pages 8192 --exclude-storage-fetch \
  --fix-all-page-keys --no-validate-fusion
```

## 核对结果

- `node*/smallbank_payment_sample_*.tsv` 记录各线程正式测量最初的 32 对账号。比较相同 θ 下的样本，同时核对 `node*/effective_config.json` 和各类型的尝试次数。
- Hybrid 取 `hybrid/optimized` 下各节点成功事务数除以各自实际窗口时间后求和。基线取 `comparison.csv` 中的 `sum_node_window_tps`。
- 付款人分区按原有装载顺序划分，可能与 Lazy、Hybrid 的物理页更吻合。Cornus 按账号分配执行节点，逻辑付款人本地不保证物理本地。该对照测量各协议原生布局下的表现，不能单独归因于优化器。
- 该实验没有人为绑定经常共同写入的账号。强偏斜可能造成同一收款行上的写冲突，建议同时报告中止率和多写者比例。
