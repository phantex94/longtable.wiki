# Researcher 2：Dask 并行拓扑、Halo 成本与内存调度

LongTable 的 Dask 并行不是无条件提速工具。收益取决于切分维度（时间 vs 因子）、回看窗口重叠（halo）和每个任务的计算密度。本页给出成本模型、调度与内存规则、单进程拐点，以及 CLI 与 Python 入口的边界。实测对照表见 [TC-B1..B6 基准优化与实测](Researcher-TC-B1-B6-Benchmarks)。

## 1. 两种并行切分拓扑

| 场景 | 切分维度 | 函数 / 拓扑 | 适用条件 |
|---|---|---|---|
| **长区间回填（时间并行）** | 按连续日期区间切分为 $P$ 份（`contiguous_ranges(days, P)`） | `backfill` / `book.backfill(..., topology="contiguous")` | 使用日 $T \ge 20$ 且（因子数 $A \le 10$ 或 $T \ge 2A$） |
| **短窗重计算（因子并行）** | 按连续因子组切分为 $P$ 块（`partition_groups(groups, P)`） | `utils.execution.run_groups_dask(..., chunks=P)` | 短窗（1–5 天）、$A \ge 2$ 且单因子单日计算耗时 $\ge 5$ ms |
| **轻量单日 / 短任务** | 不启动进程池，单进程 `shared_day` | `daily` / `run_groups(eng, groups, day)` | 单因子单日计算 $< 5$ ms 或日期/因子总数很小 |

两种反模式已被实测证伪：
- **冷小时间分片（`cold_shards`）**：将 300 天切成 30 个 10 天冷分片（窗口 $W = 120$）会重复加载 120 天回看区间，halo 放大达 **11.247×**（23,743 次打开 vs 连续 4 分片的 4,348 次 / **2.060×**）。
- **单因子单任务（`1-alpha/task`）**：1 天或 5 天跑 50 个因子时，每个任务各自打开全部分片，物理打开放大 **50×**（45,000 次 vs `chunked_shared_day` 4 块的 3,600 次），总耗时反而慢于单进程（11.12 s vs 5.14 s）。

## 2. 共享读取与 Halo 重叠成本

设回看窗口长度为 $W$、物理数据源数为 $D$、使用日总数为 $T$、理想每分片只开一次的打开数为 `ideal_opens`（约 $D \cdot (T + W)$）：

- **单进程 `shared_day`（连续推进）**：`opens ≈ ideal_opens`，halo 比率 **1.000×**。
- **时间切分为 $S$ 个冷分片**：每个分片必须额外加载 $W$ 个前置交易日，理论物理打开约为 $D \cdot (T + S \cdot W)$。因此

$$\text{halo\_ratio} \approx \frac{T + S \cdot W}{T + W}$$

代入 TC-B5 规模（$T = 300, W = 120$）：
- 连续 4 分片（$S = 4$）：理论 $\frac{300 + 480}{300 + 120} = 1.86\times$（含稀疏源和边界实测 **2.060×**，读取 334.8 MB）。
- 30 个冷分片（$S = 30$）：理论 $\frac{300 + 3600}{300 + 120} = 9.29\times$（实测 **11.247×**，读取 1,743.8 MB）。

- **因子切分为 $P$ 块（`chunked_shared_day`）**：每块独立执行一次 `prepare_day`，因此跨块 halo 为 $P\times$；块内所有因子共享轴、布局与原始 Ring Buffer。合并成 `1×K` 多输出组可进一步把读放大和输出文件数再降 $K$ 倍。

## 3. 调度、线程与内存硬规则

以下规则写死在 `guide sizing`（[`eval/guide.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/eval/guide.py)）与 [`utils/execution.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/utils/execution.py) 的 `local_client`（[`chain.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/chain.py) 的 Barra 因子簿回填经此启动进程集群）；含 Ridge 的组合链各车道使用 `dask.compute(scheduler=run.scheduler)`，随附 YAML 为 `threads`：

| 参数 | 规则 | 原因 |
|---|---|---|
| 任务数 | 始终保持 `tasks == P` | 最小化跨进程调度与 halo 放大 |
| Worker 进程数上限 | $P \le \min(\text{cores},\ \max(1,\ \lfloor \text{RAM\_GB} / 2.0 \rfloor))$ | 每个 worker 预留 2.0 GB（TC-B5 `B5_heavy` 实测单 worker 峰值约 1.96 GB，见 [TC-B1..B6 实测](Researcher-TC-B1-B6-Benchmarks)） |
| 进程模式 | `processes=True`、`threads_per_worker=1` | 规避 GIL 与共享可变状态竞争 |
| 底层线程钉死 | `utils.environment.blas_env(1)`：`OPENBLAS_NUM_THREADS`、`OMP_NUM_THREADS`、`MKL_NUM_THREADS`、`VECLIB_MAXIMUM_THREADS`、`POLARS_MAX_THREADS`、`NUMEXPR_NUM_THREADS` 均为 `1` | 防止多进程 × 多线程过度订阅 |
| 缓存预算 | `raw_budget_mb = max(256, ceil(2 * W * N * C * 8 / 1e6 * 1.35))` | 低于单窗口工作集将触发 Ring 颠簸（TC-B4 在 64 MB 下出现 820k 次淘汰、慢 4×） |
| 清理动作 | 任务结束必须调用 `release_engine(eng)` | 清空四级 Ring 与滚动面板，断开 `Engine <-> Planner` 循环引用 |

## 4. 单进程优势区间与实测拐点

- **进程池与 IPC 成本**：`LocalCluster` 启动本身需要 ~240–350 ms；任务提交、序列化和收集开销随任务数上升。
- **实测拐点（M5 合成基准，4 workers）**：
  - `TC-B6` `heavy_50x1_1d`：单进程 `shared_day` 5.14 s，`dask_chunked_shared_day` 2.47 s（**2.08×**），但 `dask_1_alpha_per_task` 为 11.12 s（**0.46×**，慢于单进程）。
  - `TC-B1` Tiny（30 天、500 标的、轻量算子）：单进程 `172.78 ms`，`dask_cold_shards` `229.97 ms`（慢于单进程），`dask_contiguous_ranges` `121.01 ms`。
  - 结论：轻量算子、短日期或内存紧张（`< 4 GB`，锁定 $P = 1$）直接使用单进程 `shared_day`。

## 5. CLI 与 Python 入口对照

| 能力 | CLI 入口 | Python 入口 |
|---|---|---|
| 组合链单日增量（单进程） | `python -m quant_engine daily -c configs/pipeline/tiny.yaml --date 2020-01-10` | `chain.daily(cfg, day)` |
| 组合链连续区间回填（Dask） | `python -m quant_engine backfill -c configs/pipeline/tiny.yaml --start 2020-01-02 --end 2020-01-09` | `chain.backfill(cfg, start, end)` / `lifecycle.run_backfill(...)`（Ridge 车道 `scheduler` 取自 `run.scheduler`） |
| 任意自选因子集合短窗并发 | 无直接 CLI | `quant_engine.utils.execution.run_groups_dask(client, engine_factory, groups, days, chunks=P, read_mode="shared_day")` |
| Barra 因子簿单日多组并行 | 无直接 CLI（通过 `benchmark` 评测） | `quant_engine.book.update_dask(client, book, store, day, chunks=P)` |
| 并行参数与内存预算计算 | `python -m quant_engine guide sizing --tickers 5000 --days 300 --backdays 120 --alphas 1 --kernel-ms 80 --ram-gb 32` | `quant_engine.eval.guide.sizing_guide(...)` |
