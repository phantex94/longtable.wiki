# User 2：单案例调用、排查与验收

本页继续按“目标结果 → 完整 YAML → 关键字段 → CLI → 实际输出 → 取用方式”覆盖其余全部命令。下文出现的 `data/…`、`results/…` 均为运行时产物，已被主仓库 `.gitignore` 忽略、可随时重建（`results/` 下只跟踪 `REPORT.md` 与 `DECISIONS.md`）。安装与组合链见 [端到端调用场景](User-Quickstart)，25 份 YAML 逐项差异见 [25 份 YAML 配置逐份说明](User-YAML-Configs)，全量 24 条路径见 [CLI 全量操作地图](User-CLI-Operations-Map)。

## 场景 2：Barra 残差化（`residualize → dump` vs `evaluate`）

完整 YAML（对应 [`configs/barra/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/barra/tiny.yaml)）：

```yaml
case: barra
profile: tiny
seed: 261217
work_dir: data/barra/tiny
out_dir: results/barra/tiny
evaluation:
  paths: [B1, B2, B3]
  variants:
    - {name: base, scenario: base, mask_case: shared, coverage: null}
    - {name: independent, scenario: base, mask_case: independent, coverage: null}
    - {name: high_leverage_missing, scenario: base, mask_case: high_leverage_missing, coverage: null}
    - {name: empty, scenario: base, mask_case: empty, coverage: null}
    - {name: exact_zero, scenario: base, mask_case: exact_zero, coverage: null}
    - {name: rank_deficient, scenario: base, mask_case: rank_deficient, coverage: null}
    - {name: near_threshold, scenario: base, mask_case: near_threshold, coverage: null}
    - {name: timing, scenario: timing, mask_case: shared, coverage: null}
    - {name: invalid, scenario: invalid, mask_case: shared, coverage: null}
    - {name: cov010, scenario: base, mask_case: shared, coverage: 0.1}
    - {name: cov050, scenario: base, mask_case: shared, coverage: 0.5}
    - {name: cov095, scenario: base, mask_case: shared, coverage: 0.95}
    - {name: cov100, scenario: base, mask_case: shared, coverage: 1.0}
timing:
  paths: [B0, B1, B2, B3]
  warmup_runs: 1
  repetitions: 5
dask:
  workers: [1, 4]
  shard_days: [1, 4]
  threads_per_worker: 1
policy:
  rcond: 1.0e-12
  weighted_budget: 1.0e-8
  raw_budget: 1.0e-8
  certificate_safety: 0.1
  gram_ratio_floor: 1.0e-8
  mp_max_size: 13000
  mp_max_cols: 16
  dense_coverage: 0.5
run:
  variant: base
  path: B3
  store: data/barra/tiny/stores/cli-base-B3
  dump: data/barra/tiny/dump/base-B3.parquet
```

关键差异：`residualize` 与 `dump` **强制要求 `run:` 块**，只跑并导出单个 `(variant, path)`；`evaluate` 不依赖 `run:`，遍历 `evaluation.variants` × `evaluation.paths` 与 `timing` / `dask` 矩阵，把报告表写入 `out_dir`。

```bash
python -m quant_engine barra residualize -c configs/barra/tiny.yaml
python -m quant_engine barra dump -c configs/barra/tiny.yaml
python -m quant_engine barra evaluate -c configs/barra/tiny.yaml --dry-run
```

可验证输出：`residualize` 返回 `status_counts: {"FRESH": 8}`、`partition_reads: 24`、`basis_builds: 8`；`dump` 返回 `rows: 96`、`receipts: 8`，产物位于 `data/barra/tiny/dump/base-B3.parquet` 和 `data/barra/tiny/dump/base-B3_receipts.parquet`。

```python
import polars as pl
print(pl.read_parquet("data/barra/tiny/dump/base-B3.parquet").shape)          # (96, 14)
print(pl.read_parquet("data/barra/tiny/dump/base-B3_receipts.parquet").shape) # (8, 10)
```

## 场景 3：Ridge（`fit → infer` vs `run`）

完整 YAML（对应 [`configs/ridge/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/ridge/tiny.yaml)）：

```yaml
case: ridge
fixture: data/ridge_tiny_base
out: data/runs/ridge_tiny
inputs:
  registry: configs/families
  pv: ridge/raw/pv
  alt: ridge/raw/alt
  label: ridge/label
  weight: ridge/weight
  sample_policy: observed
  feature_fill: null
profile:
  name: tiny
  days: 16
  k: 3
  rolling_L: 4
  warmup: 4
  gap: 2
  label_horizon: 1
  lambda: 1.0
  refit_every: 4
series:
  - {mode: expanding, lambda: 1.0}
  - {mode: rolling, lambda: 1.0}
run:
  mode: full
  workers: 4
  shard_days: 3
  scheduler: threads
  seed: 0
bench:
  warmup_runs: 1
  repetitions: 5
  workers: [1, 4, 8]
  paths: [R0_raw_reference_refit, R1_stream_window_gram, R2_cold_pipeline, R3_warm_refit, R4_dask_sharded]
```

关键差异：`fit` 只跑 L1 + `J_t` + 拟合发布 pin；`infer` 仅凭生效 pin 跑 L2/L3（不读标签/权重/Gram）；`run` 按 `run.mode` 一次性执行全链。`series[]` 内不同 `lambda` 共享同一份 `J_t` 缓存。

```bash
python -m quant_engine ridge fit -c configs/ridge/tiny.yaml
python -m quant_engine ridge infer -c configs/ridge/tiny.yaml
python -m quant_engine ridge run -c configs/ridge/tiny.yaml
```

可验证输出：`ridge fit` 返回 `cache_hits: 27`、`train_label: 13`、`train_weight: 13`；`ridge infer` 返回 `book_reads: 31`、`opens: {"integrity": 31}`（无标签/权重读取）；`ridge run` 返回 `fits: 7`、`blocked_attempts: 4`、`anchors: ["2020-01-07", "2020-01-13", "2020-01-17", "2020-01-24"]`、`l2_expanding_lam1:FRESH=13`、`l2_rolling_lam1:FRESH=9`、`l3_combo:FRESH=9`。

```python
from quant_engine.api import OutputStore

rstore = OutputStore("data/runs/ridge_tiny/ridge")
models = [r for r in rstore.receipts("ridge_model") if r.output_group == "expanding_lam1"]
print(len(models), rstore.read(models[-1]).shape)   # 4, (3, 2)

astore = OutputStore("data/runs/ridge_tiny/alpha")
l3 = [r for r in astore.receipts("alpha") if r.output_group == "l3_combo" and r.status.value == "FRESH"]
print(len(l3), astore.read(l3[-1]).shape)           # 9, (6, 3)
```

## 场景 4：单 Alpha 检查与矩阵投影（`alpha check`）

完整 YAML（对应 [`configs/alpha/check_tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/alpha/check_tiny.yaml)）：

```yaml
case: alpha_check
work_dir: data/alpha/check_tiny
fixture:
  workload: configs/access/workload_tiny.yaml
start: "2023-02-13"
end: "2023-02-17"
raw_budget_mb: 128
alpha:
  module: quant_engine.eval.access.workload_alphas
  class: MultiOutputVecAlpha
  meta:
    name: check_signals
    version: "1"
    level: L1
    outputs: [sig_00, sig_01, sig_02, sig_03, sig_04, sig_05, sig_06, sig_07, sig_08, sig_09]
    reads:
      - {family: mkt/ohlcv, fields: [close, open, volume], lookback: 20}
      - {family: mkt/microstructure, fields: [spread, imbalance, signed_vol, trade_vol], lookback: 20}
      - {family: mkt/valuation, fields: [pe, pb, mkt_cap], lookback: 20}
      - {family: fund/events, fields: [eps, rev_growth], lookback: 20}
      - {family: alt/sentiment, fields: [sentiment, buzz], lookback: 20}
    params: {backdays: 20, allow_inf: true}
```

关键字段：`fixture.workload` 自动引用 `configs/access/workload_tiny.yaml` 生成夹具；检查自定义 Alpha 时把 `alpha:` 整块改为 JSON 路径并配对应 `fixture` 目录。

```bash
python -m quant_engine alpha check -c configs/alpha/check_tiny.yaml --dry-run
python -m quant_engine alpha check -c configs/alpha/check_tiny.yaml
```

可验证输出：`FRESH=5`、`130 manifest versions`、`28 late rows dropped`、`max_abs_diff=0`、`min Spearman Rank IC=1.000000`、`bitwise=True`、`sig_09` 的 `inf_sanitized=3`，stdout 末尾 `"ok": true`。产物在 `data/alpha/check_tiny/alpha_check.json` 和 `stores/{full,incremental,independent}/`。

```python
import json
from pathlib import Path
from quant_engine.api import project_panel

report = json.loads(Path("data/alpha/check_tiny/alpha_check.json").read_text())
days = [row["day"] for row in report["pit"]]
panel = project_panel(
    Path(report["store"]) / "full", "check_signals", days, [5, 1, 9999],
    fields=["sig_03", "sig_00"], include_masks=True,
)
print(panel.values.shape, int(panel.present.sum()), panel.present[:, 2].tolist())
# (5, 3, 2) 10 [False, False, False, False, False]
```

## 场景 5：TC04 分析师 EPS 多值案例（`multivalue`）

完整 YAML（对应 [`configs/multivalue/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/multivalue/tiny.yaml)）：

```yaml
case: multivalue
profile: tiny
fixture: data/multivalue/tiny/fixture
work_dir: data/multivalue/tiny
out_dir: results/multivalue/tiny
mock:
  profile: tiny
  seed: 261219
  faults: []
alpha:
  fields: [eps, price_target]
  lookback: 6
  staleness_days: 7
  shift: null
  aggregates:
    n: {how: count}
    mean: {how: mean, field: eps}
    median: {how: median, field: eps}
    dispersion: {how: dispersion, field: eps}
    latest: {how: latest, field: eps}
    trimmed_fy1: {how: "custom:quant_engine.operators.multivalue.alphas:trimmed_mean", field: eps, fiscal: fy1}
    target_mean: {how: mean, field: price_target}
run:
  mode: full
  workers: 4
  shard_days: 7
  scheduler: processes
latency:
  history_days: 10
  days: 5
  warmup_runs: 1
  repetitions: 5
  threads: 1
  fresh_process: true
```

关键字段：`alpha.lookback` 覆盖的日历天数必须 `>= alpha.staleness_days`；`mock.faults` 可填 `missing@12`、`late@12` 等注入故障；`latency:` 块为 `multivalue latency` 必填。

```bash
python -m quant_engine multivalue prepare -c configs/multivalue/tiny.yaml
python -m quant_engine multivalue run -c configs/multivalue/tiny.yaml
python -m quant_engine multivalue daily -c configs/multivalue/tiny.yaml --date 2021-01-04
python -m quant_engine multivalue latency -c configs/multivalue/tiny.yaml --dry-run
```

可验证输出：`prepare` 产出 `sessions: 45`、`instruments: 24`、`rows: 604`；`run` 四组各 `FRESH: 39`、`UNAVAILABLE: 6`；`daily --date 2021-01-04` 返回 `fresh: 4`、`active_rows: 56`、`bytes_read: 32941`。

```python
from quant_engine.api import OutputStore

mv = OutputStore("data/multivalue/tiny/store")
mv_agg = [r for r in mv.receipts("alpha") if r.output_group == "mv_agg" and r.status.value == "FRESH"]
print(len(mv_agg), mv.read(mv_agg[-1]).shape)   # 39, (24, 23)
```

## 场景 6：`access grid` 与 `access workload` 配置差异

两个子命令共用一级命令 `access`，但 YAML 结构完全不同、不能混用：

| 对比项 | `access grid`（A13 规模网格） | `access workload`（TC-B1..B6 工作负载） |
|---|---|---|
| 配置示例 | `configs/access/grid_smoke.yaml` / `grid.yaml` | `configs/access/workload_tiny.yaml` / `workload_realistic.yaml` |
| 顶层 `case:` 字段 | **无 `case:`**（18 个字段全部必填） | `case: access_workload` |
| 测量对象 | `grid` 5 维笛卡尔积 × `routes`（独立/共享扫描/映射/块/环/Dask 切片） | 5 源异构滚动窗口与多输出用例 `TC-B1..TC-B6` |
| 产出位置 | `out_dir/scale_grid.csv` + `data/runs/access-*.json` | `work_dir/workload_metrics.csv` + `workload_summary.json` + `work_dir/runs/access-*.json` |

```bash
python -m quant_engine access grid -c configs/access/grid_smoke.yaml --dry-run
python -m quant_engine access workload -c configs/access/workload_tiny.yaml
```

`access workload` 实测输出：`ok: true`、`cases_run: ["TC-B1".."TC-B6"]`、`rows_count: 21`、`suite_wall_s: 5.98`。

## 场景 7：`mock`、`sweep` 与 `benchmark`

### `mock`（批量生成种子夹具，[`configs/mock/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/mock/tiny.yaml)）

```bash
python -m quant_engine mock -c configs/mock/tiny.yaml
```

实测生成 6 套 `tiny` 夹具（`barra_tiny_{base,timing,invalid,near_threshold}` 与 `ridge_tiny_{base,timing}`），已完整存在的目录返回 `kept (complete)` 不覆盖。

### `sweep`（Ridge `K` 扫描，[`configs/sweep/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/sweep/tiny.yaml)）

```bash
python -m quant_engine sweep -c configs/sweep/tiny.yaml
```

实测输出：`runs: 22`、`parity_semantic_all: true`、`parity_numeric_all: true`、`parity_all: true`、`bitwise_all: true`，并报告 `k=3` 与 `k=4` 的单进程与 Dask 交叉点 `crossover`。

### `benchmark`（单日延迟与回填扩展，[`configs/benchmark/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/benchmark/tiny.yaml)）

```bash
python -m quant_engine benchmark -c configs/benchmark/tiny.yaml --dry-run
python -m quant_engine benchmark -c configs/benchmark/tiny.yaml
```

输出写入配置指定的 `out_dir/`（`results/s4/tiny/daily_latency.csv` 等）。

## 场景 8：Fallback 可观测性（stderr `WARNING` 与 `fallback.jsonl`）

实现位于 [`quant_engine/utils/fallback_logging.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/utils/fallback_logging.py)，依赖 `loguru>=0.7,<0.9`（已列入 [`requirements-dev.txt`](https://github.com/phantex94/longtable/blob/main/requirements-dev.txt)）。每个**新提交**的整组 alpha `FALLBACK` 同时写出两份记录；CLI stdout 仍只输出 JSON，日志全部走 stderr：

| 通道 | 何时写 | 内容与位置 |
|---|---|---|
| stderr `WARNING` | 每个新提交的 `FALLBACK` 回执一行 | `FALLBACK output_group=… requested_di=… resolved_di=… fallback_depth=… fallback_reason=… snapshot=… commit_seq=… [model_ref=…] origin_data_day=… source=<dataset>@<failed_file_day>(<reason>) parent=<group>(<status>)` |
| `fallback.jsonl` | 同上，每个新 `FALLBACK` 追加一行 UTF-8 JSON | 与该 store 的 `receipts.jsonl` 同目录；`pipeline` / `daily` / `backfill` 为 `<work_dir>/store/alpha/fallback.jsonl` |
| stderr `INFO` | 重放时每次操作一行（仅 N > 0 时） | `FALLBACK reuse count=N`（N 为去重后复用的已提交 `FALLBACK` 输出数，不含本次新提交）；**不**追加 `fallback.jsonl` |

规划阶段与稀疏源（`grain: sparse_event`）的正常 as-of 结转不产生任何日志。

### 复现：tiny `timing` 场景

复制 [`configs/pipeline/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/pipeline/tiny.yaml)，改 `scenario: timing` 与新的 `work_dir`（例如 `data/pipeline/timing`），对同一份 YAML 连跑两次：

```bash
python -m quant_engine pipeline -c <timing.yaml> 2> run1.err
python -m quant_engine pipeline -c <timing.yaml> 2> run2.err
grep -c ' | WARNING | FALLBACK ' run1.err
```

实测：首跑 stdout `status_counts` 含 `book:FALLBACK: 6`、`l1:FALLBACK: 3`、`l2:FALLBACK: 3`；`run1.err` 有 12 行 `WARNING`，`fallback.jsonl` 12 行（`missing_partition` 6、`not_available_at_cutoff` 3、`model_not_ready` 2、`parent_degraded` 1）。重跑 `run2.err` 只有一行 `FALLBACK reuse count=12`，`fallback.jsonl` 与 `receipts.jsonl` 字节不变。首跑其中一行 `WARNING`：

```text
<time> | WARNING | FALLBACK output_group=l1_pv requested_di=2020-01-06 resolved_di=2020-01-03 fallback_depth=1 fallback_reason=missing_partition snapshot=tiny-timing-16d-barra2x3-tiny-ridge commit_seq=12 origin_data_day=2020-01-02 source=ridge/raw/pv@2020-01-03(missing_partition)
```

### 事件字段：请求日触发原因 vs 被沿用的输出

| 字段 | 描述对象 | 含义 |
|---|---|---|
| `output_group`、`requested_di`、`snapshot`、`commit_seq` | 回执键 | 与同目录 `receipts.jsonl` 中对应回执一致，用于关联 |
| `trigger.sources[]` | 请求日 | 未就绪的原始源：`dataset`、`file_days`、`failed_file_day`（已知时为首个失败文件日）、`reason` |
| `trigger.parents[]` | 请求日 | 非 `FRESH` 的父组：`output_group`、`status`、`reason` |
| `trigger.model` | 请求日 | 仅 `model_not_ready`（尚无生效 pin）时出现 |
| `trigger: null` | — | 无计划的直接 store 写入；stderr 显示 `trigger=unknown` |
| `resolved_di`、`fallback_depth`、`origin_data_day` | 被沿用的输出 | 实际沿用的合法日、回退深度与其数据日 |
| `source_file_days`、`source_snapshots`、`parents` | 被沿用的输出 | 被沿用日实际读取的文件日、快照与父回执 |
| `model_ref` | 被沿用的输出 | 被沿用日所用模型 pin（如 `expanding_lam1:2020-01-07`） |
| `fallback_reason`、`timestamp` | 回执 / 发布 | 回退原因；UTC 发布时间 |

判读示例：`l1_pv` 在 `requested_di=2020-01-06` 因 `ridge/raw/pv` 文件日 `2020-01-03` 缺失（`trigger.sources[0].failed_file_day`）而回退；被沿用的输出来自 `resolved_di=2020-01-03`，其输入文件日为 `2020-01-02`（`source_file_days`）。

### `jq` 查询配方

以下配方已在 tiny `timing` 场景逐条实跑；`work_dir` 取 YAML 中的 `work_dir`：

```bash
events="$work_dir/store/alpha/fallback.jsonl"
receipts="$work_dir/store/alpha/receipts.jsonl"

# 某请求日受影响的输出组、原因与沿用日
jq -c 'select(.requested_di == "2020-01-09") | [.output_group,.fallback_reason,.resolved_di]' "$events"

# 单个输出组的历史：请求日触发原因 vs 被沿用输入的文件日
jq -c 'select(.output_group == "l1_pv") | [.requested_di,.trigger,.source_file_days]' "$events"

# 按回退原因计数
jq -r '.fallback_reason' "$events" | sort | uniq -c

# 沿用模型 pin 的回退
jq -c 'select(.model_ref != null) | [.output_group,.requested_di,.fallback_reason,.model_ref]' "$events"

# 通过 commit_seq 关联回执
jq -c --slurpfile ev "$events" '.commit_seq as $s | select(any($ev[]; .commit_seq == $s)) | [.commit_seq,.output_group,.status,.use_day,.resolved_di,.row_count]' "$receipts"

# 审计缺口：有 FALLBACK 回执却无事件行（正常为空）
jq -c --slurpfile ev "$events" 'select(.kind == "alpha" and .status == "FALLBACK") | .commit_seq as $s | select(all($ev[]; .commit_seq != $s)) | [.commit_seq,.output_group,.requested_di]' "$receipts"
```

tiny `timing` 实测：第一条输出 `book_0000`、`book_0001`、`l1_pv`（`not_available_at_cutoff`，沿用 `2020-01-08`）与 `l2_expanding_lam1`（`parent_degraded`）；`commit_seq` 关联返回 12 条 `FALLBACK` 回执；审计缺口配方输出为空。

### 权威性与缺口

- `receipts.jsonl` 是唯一的提交可见性来源。`fallback.jsonl` 是审计旁路：`OutputStore.commit_batch` 在回执已 durable 落盘、仍持 store 锁时追加。
- 两次写之间崩溃，或追加失败（stderr `ERROR`：`fallback.jsonl append failed for <key> in <root>: …`）会留下缺口；重放只打印 `reuse` 汇总，**不会**补写事件。用上面的“审计缺口”配方定位。
- 私有 Loguru logger 使用独立 `Core`，不改动、不复制应用自己的 Loguru sink。
- 回归测试：`python -m pytest -q tests/test_cli.py -k timing_fallback` 与 [`tests/core/test_fallback_log.py`](https://github.com/phantex94/longtable/blob/main/tests/core/test_fallback_log.py)。

## 故障状态速查

| 现象 / 状态 | 直接原因 | 处置 |
|---|---|---|
| 退出码 `2`，报字段错误 | YAML 缺键、错键或类型错误 | 按 stderr 的文件名与点分字段名修正后重跑 `--dry-run` |
| 退出码 `2`，报 `no .quant_engine_owned` | 目标目录非空且非引擎创建（[`owned.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/owned.py)） | 改用新目录或空目录 |
| `CONTENT_CONFLICT` | 复用旧 store 时参数、策略、父版本或快照不一致 | 指定新的输出目录 |
| `FALLBACK` | 必需输入缺失/晚到/未提交，或 Ridge 尚无生效 pin（`model_not_ready`） | 看 stderr `WARNING` 或 `fallback.jsonl` 的 `trigger`；回执字段 `requested_di`、`resolved_di`、`fallback_depth`、`fallback_reason`、`model_ref`（见 [场景 8](#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl)） |
| `UNAVAILABLE` | 无可用前驱日（常见于首日或 warmup 期） | 检查是否位于区间起点或前日 `QUARANTINED` |
| `QUARANTINED` | 重复键、原始分片 `±inf`、负权重、算子数值拒绝 | 读回执 `diagnostics`（原始 `±inf` 含 `inf_columns`、`inf_by_column`） |
| `EXCLUDED` | 训练样本标签未成熟或 L1 特征日降级 | 等待后续交易日重训自动重试 |
| `ModuleNotFoundError: No module named 'yaml'` | 使用了未装依赖的解释器 | 切换到安装了 `requirements-dev.txt` 的 `.venv/bin/python` |

## 验收与验证范围

全量必选验收（61 项必选 ID）：

```bash
python -m quant_engine acceptance -c configs/acceptance/tiny.yaml
```

单案例验收（写入独立目录，不覆盖仓库根 `results/REPORT.md`）：

```bash
python -m quant_engine.acceptance --case ridge --profile tiny --out data/acceptance/ridge_tiny
```

> **验证范围（全站仅在此说明一次）**：本 Wiki 的 CLI、示例与基准数据均来自合成数据（`tiny` / `dev` / `realistic`），并在隔离临时副本以 `requirements-dev.txt`（Python 3.11+）复核。历史基线 61 项必选验收在研究容差门禁（`parity_ok`）下通过；严格生产门禁（跨机/多线程 `bitwise_ok` 证明与 `max_fallback_depth` 策略）保持 `NOT_APPROVED`，未接入生产数据。
