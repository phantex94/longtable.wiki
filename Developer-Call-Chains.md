# Developer 2：核心功能启动链路

所有 CLI 命令共享同一入口 [`quant_engine/cli.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/cli.py) 与注册表 [`quant_engine/registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py)。本页追踪 `pipeline`、`daily` / `backfill`、`alpha check`、`ridge fit` / `ridge infer` 和 `barra residualize` / `dump` 的函数级调用链、签名、输入输出与运行逻辑。

## 统一启动骨架（`cli.main`）

```text
python -m quant_engine <command> [<action>] -c <yaml> [--date D | --start D --end D] [--dry-run]
  → quant_engine/__main__.py
  → cli.main(argv: list[str] | None = None) -> int
      1. cli.parser().parse_args(argv)         # 遍历 registry.COMMANDS 构建子命令
      2. cli.configure(args)                   # 调用 Command.configure(args) -> (cfg, run_record_dir)
      3. 若 --dry-run：输出 {command, action, valid: true, config} 并返回 0
      4. cli.execute(args, cfg)                # @fallback_logging.operation()；调用 Command.execute(args, cfg) -> dict
                                               # 结束时若复用了已提交 FALLBACK，stderr 输出一次 FALLBACK reuse count=N
      5. folder 非 None 时 cli.record(...) 写出 <folder>/<cmd>-<utc>-pid<pid>.json
      6. cli._succeeded(...) 检查 all_pass / parity_ok / parity_all / parity_numeric_all /
         numeric_tolerance_pass / passed / ok（access grid 另查 FAILED/TIMEOUT 与 cells_measured）-> 退出码 0/1
```

配置校验异常（`ConfigError`）与目录归属异常（`NotOwned`）统一在 `cli.main` 捕获，输出 stderr JSON 并返回退出码 `2`。

## 链路 1：`pipeline`

| 阶段 | 文件与函数签名 | 输入 → 输出 | 运行逻辑 |
|---|---|---|---|
| 注册适配 | [`registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py) `_shared_config(args)` | `args.config` → `(PipelineConfig, cfg.work_dir / "runs")` | 调用 `config.load(args.config, "pipeline")` 校验 YAML |
| 适配器 | `registry._chain(args, cfg)` | `PipelineConfig` → `dict` | 转入 `chain.run(cfg)` |
| 建夹具 | [`chain.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/chain.py) `build_fixture(cfg: PipelineConfig) -> Path` | `PipelineConfig` → 合并目录路径 | 分别生成/复用 Barra 与 Ridge 部件，`chain.merge` 符号链接为一个目录、`partitions.jsonl` 与 `families/` |
| 装链 | `chain.lab_of(cfg: PipelineConfig) -> RidgeLab` | `PipelineConfig` → `RidgeLab` | 将 `extra_l1=partial(_book_specs, book_of(cfg))` 注入 `RidgeLab`，Barra 组与 Ridge 共享同一 `Dag` 和 `Engine` |
| 执行 | `lifecycle.run_full(lab, days, block_days=...)` / `run_incremental` / `run_sharded` | `RidgeLab, list[date]` → 无 | 含 Ridge 时按 `cfg.run.mode` 调度（`sharded` 忽略 `run.topology`）；无 Ridge 时 `full` → `book.backfill`、`incremental` → 逐日 `daily_update`、`sharded` → `_book_sharded(topology="cold_shards")`。每次 `commit_batch` 对新提交的 alpha `FALLBACK` 调 `fallback_logging.published`（stderr `WARNING` + `store/alpha/fallback.jsonl`） |
| 汇总 | `chain.status_counts(cfg) -> dict[str, int]` | `store/alpha/receipts.jsonl` → 分组状态计数 | 按输出组前缀与 `status` 汇总，返回 `{command, mode, fixture, store, use_days, elapsed_ms, status_counts}` |

## 链路 2：`daily` 与 `backfill`

`daily` 和 `backfill` 复用 `registry._shared_config`（`case="pipeline"`）和 `registry._chain`，分叉在 `chain.py`：

### `daily`（单日单进程增量）

```text
chain.daily(cfg: PipelineConfig, day: date) -> dict
  1. build_fixture(cfg) 并校验 day ∈ use_days(cfg)
  2. lab = lab_of(cfg); eng = lab.engine()
  3. utils.execution.run_groups(eng, l1_groups(eng), day, read_mode=cfg.read_mode)
       → eng.prepare_day(day)（shared_day 融合扫描 + 共享轴）
       → 逐组 eng.stage_group(g, day, fast=True)
       → eng.store.commit_batch(staged_items)（单次 fsync；之后对新 FALLBACK 调 fallback_logging.published）
  4. for s in lab.series: lab.fit_day(eng, s, day)   # 仅在锚点或待重试日拟合与发布 pin
  5. lifecycle.execution.run_upper(eng, day)         # 跑 L2 infer 与 L3 mean
  6. 返回 {command, date, fixture, pid, wall_ms, stages_ms, peak_rss_mb, current_rss_mb, status_counts}
```

无 Ridge 配置时直接走 `book.daily_update(book_of(cfg), store_root(cfg) / "alpha", day)`。

### `backfill`（区间 Dask 并行回填）

```text
chain.backfill(cfg: PipelineConfig, start: date | None, end: date | None) -> dict
  1. build_fixture(cfg) 并过滤 days = [d for d in use_days(cfg) if start <= d <= end]
  2. topo = cfg.run.topology  # 默认 "contiguous"
  3. 含 Ridge：lifecycle.run_backfill(lab_of(cfg), days, workers=..., topology="contiguous"|"shuffled", ...)
       → 车道顺序：L1 并行 → plan → prepare 并行（写 ridge_daily_stats）→ run_fits 按日期串行（保证 pin 顺序）→ L2/L3 infer 并行
       → 各车道 dask.compute(scheduler=cfg.run.scheduler, num_workers=workers)（随附 YAML 为 threads），
         worker 结果经 fallback_logging.gather 合并复用计数
  4. 无 Ridge：chain._book_sharded(...) → with utils.execution.local_client(workers) as client
       （LocalCluster(processes=True, threads_per_worker=1, env=blas_env(1))，上下文退出自动关闭）
       → book.backfill(book, store, days, client=client, topology="contiguous"|"cold_shards", ...)
  5. 返回 {command, topology, first, last, use_days, workers, shard_days, elapsed_ms, status_counts}
```

## 链路 3：`alpha check`

| 阶段 | 文件与函数签名 | 输入 → 输出 | 运行逻辑 |
|---|---|---|---|
| 配置 | [`registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py) `_alpha_config(args)` → [`eval/alpha_check.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/eval/alpha_check.py) `load_config(path) -> CheckConfig` | YAML → `CheckConfig` | 加载目标 `Alpha`（JSON 或 `module`/`class`/`meta`）、可选 `upstream`、日期区间与 `raw_budget_mb` |
| 执行 | `eval.alpha_check.run_check(cfg: CheckConfig) -> dict` | `CheckConfig` → `{ok, artifact}` | 若配置 `fixture.workload`，先调用 `build_workload_fixture` 构建/复用夹具 |
| 三路运行 | 内部调用 `Engine` / `utils.execution.run_groups` | 3 份独立 store：`full` / `incremental` / `independent` | `full` 预加载日期块；`incremental` 每日新建引擎；`independent` 每组独立读取 |
| 等价对比 | `utils.comparison.compare_stores(...)` | 两对 store → 差异报告 | 分别输出 `full vs incremental` 与 `shared day vs independent` 的 `max_abs_diff`、`min Spearman Rank IC`、`semantic`、`parity`、`bitwise` |
| 质量与预算 | 统计 PIT 台账、覆盖率、`observed`/`filled`/`absent`/`NaN`、`inf_sanitized`、`\|z\|>5%`、`lag-1` 与 `raw_budget_mb` | 写入 `work_dir/alpha_check.json` | 终端打印表格；任一目标日非 `FRESH`、任一 `parity` 为假或共享视图非只读时返回 `ok=False`（退出码 `1`） |

## 链路 4：`ridge fit` 与 `ridge infer`

| 阶段 | 文件与函数签名 | 输入 → 输出 | 运行逻辑 |
|---|---|---|---|
| 配置 | `registry._ridge_config(args)` → [`models/ridge/config.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/models/ridge/config.py) `load_config(path, base=ROOT) -> RidgePipelineConfig` | YAML → 配置对象 | 校验 `fixture`、`out`、`inputs`、`profile`、`series`、`run` |
| 造数 | `registry._ridge(args, cfg)` | 若缺 `run_manifest.json` | 调用 `mock/generate.py --case ridge` 生成夹具 |
| 构建 Lab | [`models/ridge/lab.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/models/ridge/lab.py) `lab_from_config(cfg) -> RidgeLab` | 配置 → `RidgeLab` | `_check_spec()` 校验输出目录未混入不同特征或样本策略 |
| `ridge fit` | `lifecycle.execution.run_l1(lab, days)` → `run_fits(lab, days)` | `RidgeLab, days` → `{l1, fit}` | 先提交 `l1_pv`、`l1_alt`；再按锚点/重试日调用 `RidgeLab.day_input` / `prepare_batch` 写 `ridge_daily_stats`，并按 `checkpoint → model → pin → fit_attempt` 顺序提交 |
| `ridge infer` | `lifecycle.execution.run_infer(lab, days)` | `RidgeLab, days` → `{book_reads, opens}` | 通过 `ModelBook` 只读 `fit_attempt`、`pin` 与 `model`；`InferIsolation` 校验特征列序后调用 `RidgePredictor.predict`，写 L2 `l2_<series>` 与 L3 `l3_combo`。不读标签、权重或 Gram |

## 链路 5：`barra residualize` 与 `barra dump`

| 阶段 | 文件与函数签名 | 输入 → 输出 | 运行逻辑 |
|---|---|---|---|
| 配置 | `registry._barra_config(args)` → `operators.barra.config.load_config(path)` | YAML → `BarraConfig` | `residualize` / `dump` 强制要求存在 `run:` 块 |
| 执行 | `eval.barra.pipeline.residualize(cfg)` / `dump(cfg)` | `BarraConfig` → 摘要 dict | `residualize` 按 `run.path`（`B0..B3`）用 `BarraRunner` 按月块 `prepare_block` 预加载、逐日 `stage_group`、每块一次 `commit_batch`，全部完成后 `commit_routes` 提交 `barra_route` 路由表；`dump` 按 `output_group`、`snapshot`、`operator_version` 导出 Parquet 及 `*_receipts.parquet` |

## 核心接口速查

| 文件 | 关键签名 | 输入 → 输出 |
|---|---|---|
| [`quant_engine/api.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/api.py) | `open_context(cfg_or_fixture, alpha, day, *, snapshot=None, raw_budget_mb=512.0) -> AlphaContext` | 夹具/配置 + Alpha + `DI` → 实时 PIT 上下文 |
| [`quant_engine/api.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/api.py) | `project_panel(store, group, days, tickers, *, fields=None, snapshot=None, dtype=np.float64, mmap_path=None, include_masks=False, squeeze=False)` | 已提交标量 store → `ndarray` 或 `ProjectedPanel` |
| [`quant_engine/runtime.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/runtime.py) | `run_use_day(engine, di)` | `Engine, date` → `dict[str, Receipt]` |
| [`quant_engine/utils/execution.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/utils/execution.py) | `run_groups(eng, groups, day, *, read_mode="shared_day", release=True) -> dict` | 同日多组原子 `commit_batch` 与阶段计时 |
| [`quant_engine/utils/execution.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/utils/execution.py) | `run_groups_dask(client, engine_factory, groups, days, *, chunks=None, read_mode="shared_day", block_days=None, preload_blocks=True) -> dict` | 分块因子并行执行与聚合统计 |
| [`quant_engine/models/ridge/kernel.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/models/ridge/kernel.py) | `daily_gram(x, y, w) -> (j, n_used, mask)`、`solve_ridge(s, lam) -> (beta, info)` | 数值内核，无 I/O |
| [`quant_engine/utils/fallback_logging.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/utils/fallback_logging.py) | `operation()`、`worker(fn)`、`gather(results)`、`reused(root, receipt)`、`trigger(plan) -> dict`、`published(root, receipt, trigger)` | 新提交 alpha `FALLBACK` → stderr `WARNING` + `fallback.jsonl`；复用 → 操作级 `FALLBACK reuse count=N` |

## Fallback 事件在链路中的位置

```text
Engine._prepare_output → (FALLBACK) Engine._carry_output
  → fallback_logging.trigger(plan)               # 请求日原因：sources / parents / model
  → StagedOutput.fallback_trigger
OutputStore.commit_batch                         # with fallback_logging.operation()
  → 追加 receipts.jsonl + fsync（持锁）
  → fallback_logging.published(root, receipt, trigger)
       → stderr WARNING "FALLBACK output_group=… requested_di=… …"
       → root/fallback.jsonl 追加一行
已提交回执被复用（Engine.stage_group / Engine.run / commit_batch 命中已存在回执）
  → fallback_logging.reused(root, receipt)       # 只计数
最外层 operation() 退出（cli.execute、chain.run/daily、run_use_day、run_groups、lifecycle 各入口）
  → stderr INFO "FALLBACK reuse count=N"
```

Dask 路径（`run_groups_dask`、`book` 的 worker/block 任务、`lifecycle.run_backfill`）用 `@fallback_logging.worker` 包装任务、driver 侧 `fallback_logging.gather(...)` 合并计数。字段判读与 `jq` 配方见 [Fallback 可观测性](User-Operations-and-Troubleshooting#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl)。
