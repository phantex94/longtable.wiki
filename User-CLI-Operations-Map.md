# User：CLI 全量操作地图（13 组 / 24 条路径）

统一入口：`python -m quant_engine <command> [<action>] [-c <yaml>] [flags] [--dry-run]`。
内容与 `python -m quant_engine guide commands`、`--help`、[`quant_engine/registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py) 和 [`quant_engine/cli.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/cli.py) 逐条核对一致。

逐份 YAML 字段与差异见 [25 份 YAML 配置逐份说明](User-YAML-Configs)。

## 1. 通用参数、运行记录与退出码

- `-c <yaml>` / `--config <yaml>`：除 `guide` 外所有命令必填。
- `--dry-run`：仅解析参数并校验 YAML，不执行任务、不写产物，返回 `{"command": ..., "action": ..., "valid": true, "config": ...}`。
- 运行记录：除 `guide` 外每次执行都在 `<work_dir>/runs/`（`mock` 和 `access grid` 在 `data/runs/`）写出 `<cmd>-<utc>-pid<pid>.json`，含 `argv`、YAML 原文与摘要 JSON。
- 退出码：`0` 成功；`1` 运行/一致性/验收失败；`2` 配置非法、缺必需参数或目录归属被拒（`.quant_engine_owned`）。

## 2. 全部 24 条调用路径操作表

| # | 命令路径 | 功能 | 必需 / 常用参数 | 接受的 YAML | 执行顺序与核心产物位置 | 读取方式 |
|---:|---|---|---|---|---|---|
| 1 | `guide commands` | 列出 13 个命令、动作、可用配置与退出码 | 可省略 `commands`；无需 `-c` | 无 | 只读 → stdout JSON | 管道接 `jq` 或 `json.loads` |
| 2 | `guide configs` | 按命令分组列出 `configs/` 下 25 份 YAML | 无需 `-c` | 无 | 只读 → stdout JSON | 同上 |
| 3 | `guide layers` | 输出四层架构模块归属与导入约束 | 无需 `-c` | 无 | 只读 → stdout JSON | 同上 |
| 4 | `guide sizing` | 按规模与内存估算 `workers`、`raw_budget_mb` 与推荐拓扑 | `--tickers`、`--days`、`--backdays`、`--alphas`、`--daily-fields`、`--kernel-ms`、`--ram-gb`、`--cores` | 无 | 只读 → stdout JSON | 读取 `budget` 与 `recommendation` |
| 5 | `alpha check` | 检查单个 Alpha 的 PIT、三路等价、列质量与预算 | `-c` | `configs/alpha/check_tiny.yaml`（`case: alpha_check`） | 建/复用夹具 → 跑 `full`/`incremental`/`independent` → 写 `work_dir/alpha_check.json` 与 `work_dir/stores/` | `json.loads` 读报告；`project_panel` 读 `stores/full` |
| 6 | `mock` | 批量生成 `mock/generate.py` 合成夹具 | `-c` | `configs/mock/tiny.yaml`（`case: mock`） | 逐项生成（完整目录保留不覆盖）→ `fixtures[].out` + `data/runs/mock-*.json` | 供其他测试或自定义 `fixture` 路径读取 |
| 7 | `barra residualize` | 按 `run.variant` 与 `run.path` 跑残差化 | `-c` | `configs/barra/*.yaml`（须含 `run:`） | 建/复用夹具 → 逐日运行 `BarraRunner` → `run.store`（含 `barra_route` 路由表与 `receipts.jsonl`） | `OutputStore(run.store)` 或接着跑 `barra dump` |
| 8 | `barra dump` | 将 `run.store` 中指定组/快照/版本导出为 Parquet | `-c` | `configs/barra/*.yaml`（须含 `run:`） | 校验 `(use_day, instrument_id)` 唯一 → 写 `run.dump` 与 `*_receipts.parquet` | `polars.read_parquet(run.dump)` |
| 9 | `barra evaluate` | 跑全变体误差/路由/耗时/B4 Dask 一致性评估 | `-c` | `configs/barra/*.yaml`（可无 `run:`） | 遍历 `evaluation.variants` × `paths` → 写 `out_dir/`（`correctness.csv`、`errors_summary.csv`、`routes.csv`、`timings.csv`、`parity.json`） | `polars.read_csv` / `json.loads` |
| 10 | `ridge fit` | 运行 Ridge L1 + `J_t` + 拟合发布 pin | `-c` | `configs/ridge/*.yaml`（`case: ridge`） | 自动造数（若缺）→ `run_l1` → `run_fits` → `out/alpha/`（L1）与 `out/ridge/`（统计/checkpoint/model/pin/attempt） | `OutputStore(out/ridge)` |
| 11 | `ridge infer` | 仅凭生效 pin 执行 L2 预测与 L3 组合 | `-c` | `configs/ridge/*.yaml`（须先执行 `ridge fit`） | 读 `fit_attempt`/`pin`/`model` → 写 `out/alpha/`（`l2_<series>`、`l3_combo`），不读标签/权重/Gram | `OutputStore(out/alpha)` |
| 12 | `ridge run` | 按 `run.mode` 一次性执行 L1 + fit + infer | `-c` | `configs/ridge/*.yaml` | `full` / `incremental` / `sharded` 跑完全程 → `out/alpha/` 与 `out/ridge/` | 同上 |
| 13 | `pipeline` | 按 `run.mode` 运行 Barra + Ridge 组合链全量 | `-c` | `configs/pipeline/*.yaml`（`case: pipeline`） | 建/合并夹具 → 装配同 DAG → 跑 `full`/`incremental`/`sharded` → `work_dir/store/{alpha,ridge}/`（新 `FALLBACK` 追加 `work_dir/store/alpha/fallback.jsonl`） | `OutputStore(work_dir/store/alpha)` |
| 14 | `daily` | 组合链单日增量更新（单进程，按 YAML `read_mode`，内置为 `shared_day`） | `-c`、`--date YYYY-MM-DD`（必填） | `configs/pipeline/*.yaml` | 校验日期 ∈ `use_days` → 跑当日 L1 → fit 判断 → L2/L3 → 更新 `work_dir/store/`（新 `FALLBACK` 追加 `store/alpha/fallback.jsonl`） | 读取 stdout `stages_ms` / `status_counts` 与 `runs/daily-*.json` |
| 15 | `backfill` | 组合链日期区间并行回填 | `-c`、`--start D`、`--end D`（可选，默认全区间） | `configs/pipeline/*.yaml` | 按 `run.topology`（默认 `contiguous`）开 Dask → 并发 L1 → 串行 fit → 并发 L2/L3 → `work_dir/store/`（新 `FALLBACK` 追加 `store/alpha/fallback.jsonl`） | 读取 `status_counts` 与 `OutputStore` |
| 16 | `benchmark` | 测量单日延迟、Dask 扩展与回填曲线 | `-c` | `configs/benchmark/*.yaml`（`case: benchmark`） | 准备多布局夹具 → 预热/重复计时 → 写 `out_dir/`（`daily_latency.csv` 等） | `polars.read_csv` |
| 17 | `sweep` | Ridge 不同 `K` 下单进程 vs Dask 线程/进程扫描 | `-c` | `configs/sweep/*.yaml`（`case: sweep`） | 逐 `K` 建夹具并跑矩阵 → 核对语义/容差/逐位一致性 → 写 `out_dir/` | 读取 stdout `crossover` 与 `out_dir/` |
| 18 | `acceptance` | 执行全部必选验收套件并汇总 `results/` | `-c` | `configs/acceptance/*.yaml`（`case: acceptance`） | 依配置调 core/barra/ridge/chain/benchmark/access/sweep/multivalue → 写 `results/{correctness.csv,timings.csv,run_manifest.json,REPORT.md}` | 查看退出码与 `results/REPORT.md` |
| 19 | `access grid` | LT-003 A13 多维规模网格基准 | `-c` | `configs/access/grid_smoke.yaml`、`configs/access/grid.yaml`（无 `case:`） | 按预算由小到大跑 `grid` × `routes` → 写 `out_dir/scale_grid.csv` | `polars.read_csv` |
| 20 | `access workload` | Issue #5 滚动窗口与多输出基准（TC-B1..B6） | `-c` | `configs/access/workload_tiny.yaml`、`configs/access/workload_realistic.yaml`（`case: access_workload`） | 建 5 源夹具 → 跑 `cases[]` → 写 `work_dir/workload_metrics.csv`、`workload_summary.json` | `polars.read_csv` / `json.loads` |
| 21 | `multivalue prepare` | 生成/复用 TC04 分析师 EPS 多值夹具 | `-c` | `configs/multivalue/*.yaml`（`case: multivalue`） | 调 `mock/tc04.py`（核对规格不匹配时分配兄弟快照）→ `fixture/` | 供 `run`/`daily`/`latency` 使用 |
| 22 | `multivalue run` | 按 `run.mode` 跑四组（`mv_active`/`mv_direct`/`mv_agg`/`mv_spread`） | `-c` | `configs/multivalue/*.yaml` | 准备夹具 → 全量/增量/分片跑四组 → `work_dir/store/` | `OutputStore(work_dir/store)` |
| 23 | `multivalue daily` | 更新 TC04 单个使用日 | `-c`、`--date YYYY-MM-DD`（必填） | `configs/multivalue/*.yaml` | 增量更新指定日四组 → 更新 `work_dir/store/` | 读 stdout `active_rows` / `bytes_read` / `statuses` |
| 24 | `multivalue latency` | 测量 TC04 单日更新（进程内 + 新解释器）延迟 | `-c`（须含 `latency:` 块） | `configs/multivalue/*.yaml` | 建 `history_days` 基础 store → 计 `days` 延迟 → `out_dir/daily_latency.csv` | `polars.read_csv` |

凡写 `OutputStore` 的命令（`barra residualize`、`ridge fit/infer/run`、`pipeline`、`daily`、`backfill`、`multivalue run/daily`、`alpha check` 等），每新提交一个整组 alpha `FALLBACK` 就在 stderr 打一行 `WARNING`，并在该 store 的 `receipts.jsonl` 同目录追加 `fallback.jsonl`；重放只打一行 `FALLBACK reuse count=N`。stdout 始终是 JSON。见 [Fallback 可观测性](User-Operations-and-Troubleshooting#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl)。

## 3. 双向反查索引

### 3.1 从配置目录反查可用命令

| 配置路径 / 文件 | 可直接搭配的命令 |
|---|---|
| `configs/pipeline/{tiny,dev}.yaml` | `pipeline`、`daily --date D`、`backfill [--start D --end D]` |
| `configs/barra/{tiny,dev,realistic}.yaml` | `barra residualize`、`barra dump`、`barra evaluate` |
| `configs/ridge/{tiny,dev,realistic}.yaml` | `ridge fit`、`ridge infer`、`ridge run` |
| `configs/alpha/check_tiny.yaml` | `alpha check` |
| `configs/mock/tiny.yaml` | `mock` |
| `configs/multivalue/{tiny,dev,realistic}.yaml` | `multivalue prepare`、`multivalue run`、`multivalue daily --date D`、`multivalue latency` |
| `configs/access/{grid_smoke,grid}.yaml` | `access grid`（不可传给 `access workload`） |
| `configs/access/workload_{tiny,realistic}.yaml` | `access workload`（不可传给 `access grid`） |
| `configs/benchmark/{tiny,dev,realistic}.yaml` | `benchmark` |
| `configs/sweep/{tiny,realistic}.yaml` | `sweep` |
| `configs/acceptance/{tiny,dev,realistic}.yaml` | `acceptance` |

### 3.2 按目的选命令与配置

| 目标结果 | 首选命令 + 配置 | 补充入口 |
|---|---|---|
| 查看环境可跑什么、估算并发与预算 | `guide commands` / `configs` / `layers` / `sizing` | 无需 YAML |
| 跑通 Barra + Ridge 组合链并日常更新 | `pipeline` → `daily --date` / `backfill` + `configs/pipeline/tiny.yaml` | 见 [端到端调用场景](User-Quickstart) |
| 单独验证 Barra 残差并导 Parquet | `barra residualize` → `barra dump` + `configs/barra/tiny.yaml` | 评估误差用 `barra evaluate` |
| 单独验证 Ridge 训练与推理隔离 | `ridge fit` → `ridge infer` + `configs/ridge/tiny.yaml` | 一次跑完用 `ridge run` |
| 体检单个自定义 Alpha 并抽矩阵 | `alpha check -c configs/alpha/check_tiny.yaml` | Python `open_context` / `project_panel` |
| 验证多值记录（分析师 EPS）全链 | `multivalue prepare` → `run` → `daily --date` + `configs/multivalue/tiny.yaml` | 测单日延迟用 `multivalue latency` |
| 测不同访问路由 / 5 源基准 | `access grid`（`grid_smoke.yaml`） / `access workload`（`workload_tiny.yaml`） | 两类 YAML 结构不同，不可混用 |
| 测单日延迟 / Ridge K 维度并发拐点 | `benchmark -c configs/benchmark/tiny.yaml` / `sweep -c configs/sweep/tiny.yaml` | — |
| 执行全部 61 项必选验收 | `acceptance -c configs/acceptance/tiny.yaml` | 单案例调试：`python -m quant_engine.acceptance --case ridge --profile tiny --out data/acceptance/ridge_tiny` |
