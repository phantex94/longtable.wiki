# Researcher 3：TC-B1..B6 工作负载基准优化与同口径实测

TC-B1..B6 是面向真实滚动窗口与多输出研究场景的端到端基准套件（[`quant_engine/eval/access/workload.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/eval/access/workload.py)）。本页说明每项测试的业务用途、合成数据规模、早期瓶颈、优化手段、同口径前后实测结果及局限。

## 1. 数据规模与 5 源异构特征

`realistic` 基准使用 5 个异构 Data Family（`seed = 261219`、`N = 5,000` 个永久标的、`300` 个使用日 `2023-06-21`..`2024-08-13`、回看窗口 `W = 120`、421 个物理交易日、2,120 个 Parquet 文件、209.1 MB、`ideal_opens = 2,111`）：

| 数据集 | 粒度 | 日均覆盖 | 异构与边界特征 |
|---|---|---:|---|
| `mkt/ohlcv` (`D1`) | `daily` | 98.18% | `Date` 列，含新上市 (+628)、退市 (105) 与周期性停牌 |
| `mkt/microstructure` (`D2`) | `daily` | 96.01% | ISO `String` 日期，含 3 个零成交触发日（触发除零 `±inf`） |
| `mkt/valuation` (`D3`) | `daily` | 93.74% | `Int64 YYYYMMDD` 日期，独立缺失子集 |
| `fund/events` (`D4`) | `sparse_event` | 4.92% / 日 | `Date` 列，95,968 条事件、月中 `r1` 修订、3,336 条晚到行（`known_at > cutoff`） |
| `alt/sentiment` (`D5`) | `daily` | 84.83% | ISO `String` 日期，更稀疏的标的覆盖 |

`tiny` 基准使用 `N = 500`、`30` 个使用日、`W = 20`（257 个文件、3.1 MB、`ideal_opens = 248`）。

## 2. 六项用例定义、瓶颈与优化

| 用例 | 业务用途 | 早期（M1）核心瓶颈 | 关键优化（至 M5） |
|---|---|---|---|
| **TC-B1** (`1×1`) | 单个 5 源滚动窗口因子全周期基线 | `_asof`（`quant_engine/access/context.py`）每日对 96k 条稀疏事件重复排序 120 次（占 353.4 ms/day 中的 254.2 ms，即 72%） | 预构建并缓存稀疏 as-of 索引；引入 `RollingDailyPanel` 连续步进单行 gather |
| **TC-B2** (`10×1` / `50×1`) | 同日多因子线性扩展（共享读取） | 每因子重复执行 `gather`（1,217 ms/d）与 `align`（1,241 ms/d），50 因子达 922.9 s | `shared_day` 融合轴 + `RollingDailyPanel` 共享只读切片，消除重复 gather 与对齐拷贝 |
| **TC-B3** (`1×10` loop / vec) | 10 个相关变体合并为单次多输出 Alpha | 朴素向量化面板拼接额外拷贝约 67 MB/日，RSS 偏高（6,944 MiB） | 提供 `with_values`、`last()` 与 `xs_*` 零多余拷贝路径，独立复测峰值 RSS 降 47.4% |
| **TC-B4** (`1×10` stress) | 紧内存（64 MiB）+ 修订 + 晚到行 + 除零 `±inf` 压力 | Ring 颠簸（2.46M 淘汰、495.8× halo）；单列 `±inf` 导致整组 10 列被 `QUARANTINED` | 改进预算淘汰与日缓存释放；计算侧 `±inf` 消毒为 `NaN` 并记录 `inf_sanitized`，健康兄弟列保持 `FRESH` |
| **TC-B5** (`backfill` 拓扑) | 300 天历史回填：单进程 vs 冷分片 vs 连续分片 | `_asof` 耗时掩盖了冷分片 5.46× 的 I/O 放大 | 修复 `_asof` 后，连续 4 分片（2.060× halo）相对 30 个冷分片（11.247×）显著更快更省内存 |
| **TC-B6** (`50×1` 重计算短窗) | 1 天 / 5 天批跑 50 个重计算因子 | M1 未覆盖此场景；朴素 `1-alpha/task` 导致 50× 物理打开放大 | `run_groups_dask(..., chunks=P, read_mode="shared_day")` 按因子分块共享轴与 Ring |

## 3. 同口径优化前后实测对比

测试环境：12 核 arm64 / 32 GiB RAM，Python 3.13，NumPy 2.5.5，Polars 2.2.0，PyArrow 26.0.1，Dask 2026.11.0，BLAS 与 Polars 固定单线程；Realistic Dask 使用 4 个 worker 进程。

### A. Tiny 全量对比（`N=500, 30d, W=20`，单位：ms）

| 用例 | 变体 | 模式 | M1 ms | M5 ms | 变化倍数 |
|---|---|---|---:|---:|---:|
| TC-B1 | `1x1` | `single_process` | 299.74 | 172.78 | 1.73× |
| TC-B2 | `10x1` | `single_process` | 1,139.98 | 374.14 | 3.05× |
| TC-B2 | `50x1` | `single_process` | 4,700.91 | 1,399.72 | 3.36× |
| TC-B3 | `1x10_loop` | `single_process` | 323.39 | 222.29 | 1.45× |
| TC-B3 | `1x10_vec` | `single_process` | 325.49 | 231.16 | 1.41× |
| TC-B4 | `1x10_stress` | `single_process` | 510.93 | 317.98 | 1.61× |
| TC-B5 | `B1_1x1` | `dask_cold_shards` | 295.06 | 229.97 | 1.28× |
| TC-B5 | `B1_1x1` | `dask_contiguous_ranges` | 217.83 | 121.01 | 1.80× |
| TC-B5 | `B3_1x10_vec` | `dask_cold_shards` | 339.16 | 233.18 | 1.45× |
| TC-B5 | `B3_1x10_vec` | `dask_contiguous_ranges` | 202.75 | 133.04 | 1.52× |

注：Tiny 的 TC-B4 在 M1 下因历史 `±inf` 隔离策略保留 28 个 `FRESH` 与 2 个 `QUARANTINED` 日；M5 消毒计算侧 `±inf` 后全部 30 天保持 `FRESH`。

### B. Realistic 同窗口对比（`N=5,000, W=120`，单位：秒）

| 对比范围 | 用例 | M1 s | M5 s | 加速比 |
|---|---|---:|---:|---:|
| 300 天全量 | `TC-B1` `1×1` | 121.032 | 26.253 | **4.61×** |
| 前 5 日同窗 | `TC-B2` `10×1` | 6.044 | 1.478 | **4.09×** |
| 前 5 日同窗 | `TC-B2` `50×1` | 21.907 | 2.226 | **9.84×** |
| 前 5 日同窗 | `TC-B3` `1×10_loop` | 1.741 | 1.179 | **1.48×** |
| 前 5 日同窗 | `TC-B3` `1×10_vec` | 1.939 | 1.117 | **1.74×** |

上述同窗对比的状态、键与 NaN 位置完全一致，最大绝对差为 `0.0`，最小日截面 Spearman Rank IC `>= 0.9999999999999998`。

独立新进程复测 `B3_1x10_vec` 峰值 RSS：M4 为 **5,125.1 MiB**，M5 为 **2,696.5 MiB**（降低 **47.4%**，含分配器水位效应）。

### C. M5 Realistic 全量 21 行实测摘要（总耗时 507.16 s，全部 `parity_ok = True`）

| 用例 | 变体 | 模式 | 总耗时 (ms) | Opens | Worker 峰值 (MiB) | 聚合 RSS (MiB) |
|---|---|---|---:|---:|---:|---:|
| TC-B1 | `1x1` | `single_process` | 26,252.78 | 2,111 | 2,342.4 | 2,286.8 |
| TC-B2 | `10x1` | `single_process` | 34,672.93 | 2,111 | 2,781.8 | 2,520.7 |
| TC-B2 | `50x1` | `single_process` | 71,202.66 | 2,111 | 3,504.8 | 3,353.2 |
| TC-B3 | `1x10_loop` | `single_process` | 24,167.18 | 2,111 | 3,504.8 | 3,304.6 |
| TC-B3 | `1x10_vec` | `single_process` | 24,282.72 | 2,111 | 3,544.5 | 3,148.2 |
| TC-B4 | `1x10_stress` | `single_process` | 103,139.07 | 227,405 | 3,678.0 | 3,491.1 |
| TC-B5 | `B1_1x1` | `dask_cold_shards` | 9,921.61 | 23,743 | 1,413.0 | 8,268.0 |
| TC-B5 | `B1_1x1` | `dask_contiguous_ranges` | 6,728.60 | 4,348 | 1,758.2 | 7,801.8 |
| TC-B5 | `B3_1x10_vec` | `dask_cold_shards` | 10,979.76 | 23,743 | 1,758.2 | 8,888.6 |
| TC-B5 | `B3_1x10_vec` | `dask_contiguous_ranges` | 7,445.02 | 4,348 | 1,875.3 | 7,205.4 |
| TC-B5 | `B5_heavy_1x1` | `single_process` | 44,985.42 | 2,111 | 4,574.1 | 4,524.8 |
| TC-B5 | `B5_heavy_1x1` | `dask_cold_shards` | 19,281.33 | 23,743 | 1,875.3 | 8,158.9 |
| TC-B5 | `B5_heavy_1x1` | `dask_contiguous_ranges` | 17,339.73 | 4,348 | 1,956.2 | 6,886.0 |
| TC-B6 | `heavy_50x1_1d` | `single_process_shared_day` | 5,142.52 | 900 | 4,574.1 | 2,469.7 |
| TC-B6 | `heavy_50x1_1d` | `dask_1_alpha_per_task` | 11,124.16 | 45,000 | 946.5 | 6,215.8 |
| TC-B6 | `heavy_50x1_1d` | `dask_chunked_shared_day` | 2,468.65 | 3,600 | 950.0 | 6,224.2 |
| TC-B6 | `heavy_50x1_5d` | `single_process_shared_day` | 27,173.51 | 917 | 4,574.1 | 2,636.6 |
| TC-B6 | `heavy_50x1_5d` | `dask_1_alpha_per_task` | 25,398.08 | 45,850 | 1,360.6 | 7,441.2 |
| TC-B6 | `heavy_50x1_5d` | `dask_chunked_shared_day` | 10,546.66 | 3,668 | 1,362.6 | 7,379.7 |

关键数字：`TC-B4` 在 64 MiB 紧预算下从 M1 的 471.66 s / 1,046,694 次打开 / 2.46M 淘汰降至 M5 的 103.14 s / 227,405 次打开 / 820,100 次淘汰，且消毒 9 个计算 `±inf` 后保留全部 300 天 `FRESH`。

## 4. 测量局限

- 数据全部为合成数据集（seed `261219`）。
- 测量期间单机存在 OS 页面缓存与并发任务干扰，单次比值代表本次测量观察，不应作为无缓存隔离环境下的纯内核加速承诺。
- `Driver peak` 记录的是同一进程从启动到当前测试的历史最高水位，单臂内存对比需看 `Worker peak` 与 `Aggregate RSS`。
- `TC-B6` 在 M1 未实现，仅提供 M5 内部 `single_process_shared_day`、`dask_1_alpha_per_task` 和 `dask_chunked_shared_day` 的同口径比较。

## 5. 复现入口

```bash
python -m quant_engine access workload -c configs/access/workload_tiny.yaml
python -m quant_engine access workload -c configs/access/workload_realistic.yaml
python -m quant_engine alpha check -c configs/alpha/check_tiny.yaml
```
