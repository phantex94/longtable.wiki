# CLI、配置与 Python API 对照

统一入口为 `python -m quant_engine <command> [<action>] -c <yaml> [--dry-run]`。
共 **13 个一级命令、24 条调用路径**，与 [`quant_engine/registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py) 和 `python -m quant_engine guide commands` 逐条一致。
逐条操作顺序、产物路径与双向反查见 [CLI 全量操作地图](User-CLI-Operations-Map)；逐份 YAML 字段与差异见 [25 份 YAML 配置逐份说明](User-YAML-Configs)。

退出码：`0` 成功；`1` 运行、一致性或验收失败；`2` 配置非法或拒绝执行。

输出通道：stdout 只输出 JSON 摘要（并写 `<work_dir>/runs/*.json`）；引擎 Loguru 日志只走 stderr。每个新提交的整组 alpha `FALLBACK` 产生一行 stderr `WARNING` 并追加到 `receipts.jsonl` 同目录的 `fallback.jsonl`（`pipeline` / `daily` / `backfill` 为 `<work_dir>/store/alpha/fallback.jsonl`）；重放只打一行 `FALLBACK reuse count=N`。详见 [Fallback 可观测性](User-Operations-and-Troubleshooting#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl)。

## 13 个一级命令与 24 条调用路径

| 一级命令 | 动作 / 子路径 | 路径数 | 必需 `-c` | 作用与关键参数 |
|---|---|---:|:---:|---|
| `guide` | `commands` \| `configs` \| `layers` \| `sizing` | 4 | 否 | 只读索引与资源估算（`--tickers`、`--days`、`--backdays`、`--alphas`、`--daily-fields`、`--kernel-ms`、`--ram-gb`、`--cores`） |
| `alpha` | `check` | 1 | 是 | 检查单个 Alpha 的 PIT、full/incremental/independent 一致性、输出质量与 `raw_budget_mb` |
| `mock` | — | 1 | 是 | 按配置调用 `mock/generate.py` 生成合成数据 |
| `barra` | `residualize` \| `dump` \| `evaluate` | 3 | 是 | 残差化、导出 Parquet、数值误差/路由/一致性评估 |
| `ridge` | `fit` \| `infer` \| `run` | 3 | 是 | 训练与发布 pin、仅推理、完整运行 |
| `pipeline` | — | 1 | 是 | 组合链全量运行（Barra + Ridge `L1 → L2 → L3`） |
| `daily` | — | 1 | 是 | 组合链单日增量更新（必传 `--date YYYY-MM-DD`） |
| `backfill` | — | 1 | 是 | 组合链区间回填（`--start` / `--end`，默认 `topology=contiguous`） |
| `benchmark` | — | 1 | 是 | 单日延迟拆分、Dask 扩展与回填基准 |
| `sweep` | — | 1 | 是 | Ridge 不同 `K` 下的单进程 vs Dask 线程/进程扫描 |
| `acceptance` | — | 1 | 是 | 按矩阵执行全部必选验收并写出 `results/` |
| `access` | `grid` \| `workload` | 2 | 是 | LT-003 规模网格（A13）与工作负载基准（TC-B1..B6） |
| `multivalue` | `prepare` \| `run` \| `daily` \| `latency` | 4 | 是 | TC04 分析师 EPS 多值案例准备、全量、单日（`--date`）与延迟测量 |

总计：`4 + 1 + 1 + 3 + 3 + 1 + 1 + 1 + 1 + 1 + 1 + 2 + 4 = 24`。

## 25 份 YAML 配置索引（`configs/`）

随时可用 `python -m quant_engine guide configs` 输出最新 JSON 清单。

| 命令 | 配置文件 |
|---|---|
| `acceptance` (3) | `configs/acceptance/tiny.yaml`、`configs/acceptance/dev.yaml`、`configs/acceptance/realistic.yaml` |
| `access grid` (2) | `configs/access/grid_smoke.yaml`、`configs/access/grid.yaml` |
| `access workload` (2) | `configs/access/workload_tiny.yaml`、`configs/access/workload_realistic.yaml` |
| `alpha check` (1) | `configs/alpha/check_tiny.yaml` |
| `barra` (3) | `configs/barra/tiny.yaml`、`configs/barra/dev.yaml`、`configs/barra/realistic.yaml` |
| `benchmark` (3) | `configs/benchmark/tiny.yaml`、`configs/benchmark/dev.yaml`、`configs/benchmark/realistic.yaml` |
| `mock` (1) | `configs/mock/tiny.yaml` |
| `multivalue` (3) | `configs/multivalue/tiny.yaml`、`configs/multivalue/dev.yaml`、`configs/multivalue/realistic.yaml` |
| `pipeline` / `daily` / `backfill` (2) | `configs/pipeline/tiny.yaml`、`configs/pipeline/dev.yaml` |
| `ridge` (3) | `configs/ridge/tiny.yaml`、`configs/ridge/dev.yaml`、`configs/ridge/realistic.yaml` |
| `sweep` (2) | `configs/sweep/tiny.yaml`、`configs/sweep/realistic.yaml` |

同一 `configs/` 目录还存放 Data Family 与实验参数 JSON（不属于 25 份 CLI YAML）：`configs/lab.json`（日期契约与 `barra` / `ridge` / `benchmark` / `mock` 规模档）、`configs/datasets.json`（旧版逐源 shift、grain 与更新日程，`catalog`、`scale` 与造数器读取）、`configs/families/{analyst,aux,barra,ridge}/*.json`（Data Family 注册表，YAML 中以 `registry: configs/families` 引用）。

## 仅 Python 可用的能力

CLI 覆盖内置流程与诊断；以下场景直接调用 Python（核心入口在 [`quant_engine/api.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/api.py)）：

| 能力 | Python 入口 | 适用场景 |
|---|---|---|
| 编写单/多输出与多值 Alpha | `quant_engine.access.Alpha`、`load_alpha`、`xs_demean` / `xs_rank` / `xs_zscore` | 定义自定义研究因子与元数据 JSON |
| 任意因子集合执行与并发编排 | `Engine`、`run_use_day`、`quant_engine.utils.execution.run_groups` / `run_groups_dask` | 批跑自选因子集合、按组并发（`daily`/`backfill` 只跑配置好的组合链） |
| 交互式 PIT 窗口取数 | `quant_engine.api.open_context` | REPL/Notebook 里检查某日对齐后的输入窗口与 `effective_valid` |
| 矩阵投影 | `quant_engine.api.project_panel` | 把已提交标量 Parquet 投影为 `[T, N, C]` 数组和 `present`/`filled`/`absent` 掩码 |
| 扩展新模型 | `quant_engine.lifecycle.Lifecycle`、`Trainer`、`Predictor`、`run_full` / `run_incremental` / `run_sharded` | 接入 Ridge 之外的新模型，复用样本筛选、重训计划与 pin 隔离 |
| 跨版本等价对照 | `python -m quant_engine.eval.access.parity --base-rev <rev> --work <dir>` | 开发者比较两个代码版本的 Barra/Ridge 输出与回执 |
| 单案例验收 | `python -m quant_engine.acceptance --case core\|barra\|ridge\|access --profile tiny` | 调试单个验收子集（可加 `--out <dir>` 与 `--no-timings`） |
| Fallback 审计事件 | `quant_engine.utils.fallback_logging`（`published` / `reused` / `operation` / `worker` / `gather` / `trigger`）与 `fallback.jsonl` | 引擎内部自动调用；自定义批跑沿用 `OutputStore.commit_batch`、`run_use_day`、`run_groups` / `run_groups_dask` 即自动获得告警、事件与重放汇总 |
| 特征分组元数据导出（对接 Endless） | `longtable.utils.dictionary.export_feature_groups`（导出 `feature_groups.json`，`schema_version=1`） | 只读从 `alpha_dictionary.json` 按 Alpha 组名或受控标签切面（`tag:<facet>`）与层级（`L1`/`L2`）导出确定性分组清单，供 Endless 可配置专家路由消费（LongTable 保持零 PyTorch 依赖） |

## 能力成熟度一览

| 范畴 | 状态 | 说明 |
|---|---|---|
| CLI 13 命令 / 24 路径、组合链、多值、研究 API | **已实现** | 全部由当前 `quant_engine/` 代码提供 |
| 合成数据基准与验收矩阵（tiny / dev / realistic） | **研究验证** | 61 项必选验收 ID 在研究容差门禁下通过，覆盖合成数据 |
| 严格生产实盘发布（`bitwise_ok` 跨机证明、`max_fallback_depth`） | **生产未批准** | 保持 `NOT_APPROVED`，未接入生产数据 |

> 本 Wiki 与主仓库 `main` 同步；如有冲突，以代码、[`AGENTS.md`](https://github.com/phantex94/longtable/blob/main/AGENTS.md) 列出的规范优先级与 `quant_engine/registry.py` 为准。
