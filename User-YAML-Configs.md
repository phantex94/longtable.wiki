# User：25 份 YAML 配置逐份说明与字段手册

`configs/` 下共 **25 份 YAML**，分属 11 个配置族。引擎加载时严格校验：缺必填字段、写错键名、类型不符或越界都会直接以退出码 `2` 报错，并指出文件名与点分字段名。

本页先给 25 份文件的完整对照表，再按配置族逐层解释字段含义、取值、单位、必填/默认与跨文件引用，最后给可直接替换的改前/改后示例。命令侧对照见 [CLI 全量操作地图](User-CLI-Operations-Map)。

## 1. 全部 25 份 YAML 一览（含同组差异与前置依赖）

| 文件 | `case` / 族 | 匹配命令 | 数据规模（关键参数） | 与同组其他配置的差异 | 前置依赖 |
|---|---|---|---|---|---|
| `configs/pipeline/tiny.yaml` | `pipeline` | `pipeline`、`daily`、`backfill` | 16 日；Barra `2×3`（`N=12, p=3`）+ Ridge `K=3` | `tiny` 规模，`workers=4`、`shard_days=3`，引用 `barra/tiny.yaml` 与 `ridge/tiny.yaml` | 首次运行自动建夹具；依赖 `barra.policy_from` 与 `ridge` 指向文件存在 |
| `configs/pipeline/dev.yaml` | `pipeline` | `pipeline`、`daily`、`backfill` | 760 日；Barra `4×16`（`N=1000, p=30`）+ Ridge `K=20` | `dev` 业务时钟（warmup 512、gap 6、季末重训），`workers=8`、`shard_days=20`，引用 `barra/dev.yaml` 与 `ridge/dev.yaml` | 同上 |
| `configs/barra/tiny.yaml` | `barra` | `barra residualize\|dump\|evaluate` | 8 日、`N=12, p=3, m=6`、3 掩码组、覆盖 75% | 13 个 variant（含 4 个覆盖率 `0.1/0.5/0.95/1.0`）；`timing` 含 `B0..B3`（5 次重复）；`dask` 为 `[1,4]` workers / `[1,4]` shard_days | 首次运行自动调用 `mock/generate.py`；`residualize`/`dump` 依赖 `run:` 块 |
| `configs/barra/dev.yaml` | `barra` | `barra residualize\|dump\|evaluate` | 60 日、`N=1000, p=30, m=64`、8 掩码组、覆盖 95% | 15 个 variant（比 `tiny` 多 `cov080` 与 `cov099`）；`dask` 扩为 `[1,4,8]` workers / `[1,20,60]` shard_days | 同上 |
| `configs/barra/realistic.yaml` | `barra` | `barra residualize\|dump\|evaluate` | `days=300` 覆盖 `lab.json` 默认 252；`N=3000, p=60, m=400`、20 掩码组、覆盖 95% | 仅测 2 个 variant（`base`/`timing`）与 `B3` 评估；`reference_every=30`（前 10 日 + 每 30 日做 oracle 核对）；`timing` 仅 `B2/B3` 且 `repetitions=3` | 同上 |
| `configs/ridge/tiny.yaml` | `ridge` | `ridge fit\|infer\|run` | 16 日、`N=6, K=3`、`rolling_L=4`、`warmup=4`、`gap=2`、`label_horizon=1` | 非生产测试时钟（`refit_every=4`）；`run.mode=full`、`shard_days=3`；`bench` 测全部 `R0..R4`（5 次重复） | 若 `fixture` 缺 `run_manifest.json`，CLI 自动调用 `mock/generate.py` |
| `configs/ridge/dev.yaml` | `ridge` | `ridge fit\|infer\|run` | 760 日、`N=64, K=20`、`rolling_L=252`、`warmup=512`、`gap=6`、`label_horizon=5` | 业务时钟（`refit_rule=calendar_quarter_end`）；`run.mode=sharded`、`shard_days=20`；`bench` 测 `R0..R4`（5 次重复） | 同上 |
| `configs/ridge/realistic.yaml` | `ridge` | `ridge fit\|infer\|run` | 2520 日、`N=3000, K=100`、`rolling_L=512`、`warmup=512`、`gap=6`、`label_horizon=5` | 启用 `reference_sample=3`、`parallel=8`、`dask_workers=2`；`bench` 仅测 `R2/R3/R4`（`warmup=0, repetitions=1, workers=[8]`） | 同上 |
| `configs/alpha/check_tiny.yaml` | `alpha_check` | `alpha check` | 引用 `workload_tiny.yaml`（`N=500, W=20`），检查 `2023-02-13..2023-02-17`（5 日） | 本组唯一示例；加载 `MultiOutputVecAlpha`（10 输出，`allow_inf=true`），`raw_budget_mb=128` | 首次运行自动按 `fixture.workload` 构建/复用夹具 |
| `configs/mock/tiny.yaml` | `mock` | `mock` | 生成 6 套 `tiny` 种子夹具（3 个 `barra` + 2 个 `ridge` + 1 个 `near_threshold`） | 本组唯一配置；已完整存在的目录保持不动、不覆盖 | 依赖 `configs/lab.json` 形状与种子 |
| `configs/multivalue/tiny.yaml` | `multivalue` | `multivalue prepare\|run\|daily\|latency` | 24 标的、8 分析师、45 日（起始 `2020-11-23`），`lookback=6`、`staleness_days=7`、`history_days=10` | 最小回归规模，用于日常验证与 `daily --date 2021-01-04` | `run`/`daily`/`latency` 依赖 `prepare` 生成的夹具（`run` 也会自动复用/构建） |
| `configs/multivalue/dev.yaml` | `multivalue` | `multivalue prepare\|run\|daily\|latency` | 400 标的、40 分析师、160 日（起始 `2020-09-01`），`lookback=30`、`staleness_days=30`、`history_days=40` | 中等规模，窗口和陈旧期拉长至 30 | 同上 |
| `configs/multivalue/realistic.yaml` | `multivalue` | `multivalue prepare\|run\|daily\|latency` | 5000 标的、250 分析师、300 日（起始 `2020-03-02`），`lookback=66`、`staleness_days=90`、`history_days=70` | 大规模，默认 90 日陈旧期与 66 交易日窗口 | 同上 |
| `configs/access/grid_smoke.yaml` | 无 `case`（grid） | `access grid` | `tickers=60`、`days=3`、`alphas=[8,16]`、`families=[6]`、`coverage=[0.01,0.5]`、`windows=[3]` | 秒级烟测；`repeats=1`、`isolate=false`、`raw/map/block=512/256/256 MB`、`total_s=120`、`disk_gb=1`、`pinned=[]` | 自动生成到 `data/access_bench/smoke` |
| `configs/access/grid.yaml` | 无 `case`（grid） | `access grid` | `tickers=1000`、`days=10`、`alphas=[100,1000,5000]`、`families=[20,100,500]`、`windows=[5,20,60,120]` | 全量 A13 网格；`repeats=3`、`isolate=true`（单格独立子进程）、9 个 `pinned` 优先单元、`raw/map/block=2048/1024/1024 MB`、`total_s=2400`、`disk_gb=20` | 自动生成到 `data/access_bench` |
| `configs/access/workload_tiny.yaml` | `access_workload` | `access workload` | `N=500`、30 使用日、`W=20`、`b4.raw_budget_mb=2`、`b6.alphas=12, short_days=[1,3]`、`dask.workers=2` | 快速回归（~5 秒），`cold_shard_days=5`、`raw/map/block=128/64/64 MB`、`d2_zero_vol_days=2` | 自动生成到 `data/access_workload/tiny` |
| `configs/access/workload_realistic.yaml` | `access_workload` | `access workload` | `N=5000`、300 使用日、`W=120`、`b4.raw_budget_mb=64`、`b6.alphas=50, short_days=[1,5]`、`dask.workers=4` | 全规模 TC-B1..B6（421 物理日），`cold_shard_days=10`、`raw/map/block=1024/512/512 MB`、`d2_zero_vol_days=3` | 自动生成到 `data/access_workload/realistic` |
| `configs/benchmark/tiny.yaml` | `benchmark` | `benchmark` | `barra_profile=tiny`（`N=12, p=3`），layouts `8×3` 与 `24×1`（24 alphas） | `history_days=[1,4]`、`dask.workers=[1,4]`、`backfill.days=6, shard_days=[1,3], repetitions=2`；引用 `barra/tiny.yaml` | 依赖 `policy_from`；自动生成到 `data/benchmark/tiny` |
| `configs/benchmark/dev.yaml` | `benchmark` | `benchmark` | `barra_profile=dev`（`N=1000, p=30`），4 种布局（`200×5`、`1000×1`、`50×20`、`10×100`，1000 alphas） | `history_days=[1,20,60]`、`dask.workers=[1,4,8]`、`backfill.days=20, shard_days=[1,5,20], repetitions=3`；引用 `barra/dev.yaml` | 同上 |
| `configs/benchmark/realistic.yaml` | `benchmark` | `benchmark` | `barra_profile=realistic`（`N=3000, p=60`），3 种布局（`200×5`、`1000×1`、`50×20`，1000 alphas） | 去掉 `10×100`；`history_days=[1,60]`、`backfill.shard_days=[5,20], repetitions=2`；引用 `barra/realistic.yaml` | 同上 |
| `configs/sweep/tiny.yaml` | `sweep` | `sweep` | `days=16`、`k=[3,4]`、`workers=[1,4]`、`shard_days=[4]` | 快速烟测（22 次运行）；引用 `ridge/tiny.yaml` | 依赖 `ridge_config`；自动建/删 `data/sweep/tiny` |
| `configs/sweep/realistic.yaml` | `sweep` | `sweep` | `days=760`、`k=[50,100,200]`、`workers=[1,4,8]`、`shard_days=[20,60]` | 大规模 K 扫描（760 日含 4 个季末重训锚点）；引用 `ridge/realistic.yaml` | 同上 |
| `configs/acceptance/tiny.yaml` | `acceptance` | `acceptance` | 全部必选套件（`core=true`, `access=true`, `access_timings=true`, `chain`, `sweep`, `multivalue`） | 唯一启用 `core` 与 `access` 的验收配置；`access_grid=grid_smoke.yaml`，含 `access_base_rev` 做 A12 版本对照 | 依赖全部被引用的 `tiny` 子配置；输出写入 `results/` |
| `configs/acceptance/dev.yaml` | `acceptance` | `acceptance` | `core=true`、`access=false`，子项全部指向 `dev.yaml`（无 `sweep`） | 跑 `dev` 规模 Barra/Ridge/Chain/Benchmark/Multivalue | 依赖引用的 `dev` 子配置 |
| `configs/acceptance/realistic.yaml` | `acceptance` | `acceptance` | `core=false`、`access=false`、`chain=null`，含 `sweep/realistic.yaml` | 跑大规模 Barra/Ridge/Benchmark/Sweep/Multivalue（无组合链） | 依赖引用的 `realistic` 子配置 |

## 2. 按配置族逐层字段说明

### 2.1 `pipeline`（组合链：`quant_engine/config.py:parse_pipeline`）

服务命令：`pipeline`、`daily`、`backfill`。`barra` 与 `ridge` 至少配置一个。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` | 固定 `"pipeline"` | 必填 | CLI 校验标识，与命令不匹配时退出 `2` |
| `profile` | 字符串（如 `tiny`/`dev`） | 必填 | 参与夹具目录命名与回执 `snapshot` 标签 |
| `work_dir` | 路径（相对仓库根或绝对） | 必填 | 夹具 `fixtures/`、产出 `store/`、运行记录 `runs/` 根目录；`store/alpha/receipts.jsonl` 是权威提交日志，每个新提交的 alpha `FALLBACK` 另追加一行到 `store/alpha/fallback.jsonl` 并在 stderr 打一行 `WARNING` |
| `days` | 整数 `>= 2`（交易日） | 必填 | 生成和运行的使用日数量；配置了 `ridge` 时**必须**等于 `ridge` 文件里的 `profile.days` |
| `scenario` | `"base"` \| `"timing"` | 必填 | `timing` 会向合成源注入缺包/晚到/故障，用于验证 `FALLBACK` 与 `EXCLUDED` |
| `read_mode` | `"shared_day"` \| `"shared_rings"` \| `"independent"` | 必填 | 同日多组共享读取策略（仅影响速度，不改结果）：`shared_day` 融合扫描与共享轴（推荐） |
| `barra.barra_profile` | `configs/lab.json` 中 `barra.profiles` 键名（`tiny`/`dev`/`realistic`/`full_scale`） | 配置 `barra` 时必填 | 决定 `n`、`p`、`mask_groups`、`coverage` |
| `barra.datasets` | 整数 `>= 1` | 同上 | 原始 alpha 数据集数 = Barra L1 输出组数 |
| `barra.alphas_per_dataset` | 整数 `>= 1` | 同上 | 每组内 alpha 列数（总 alpha 数 = `datasets × alphas_per_dataset`） |
| `barra.path` | `"B1"` \| `"B2"` \| `"B3"` | 同上 | Barra 残差化内核路径（`B3` 为稠密互补 Gram + 稀疏紧凑路线） |
| `barra.policy_from` | 路径（跨文件引用） | 同上 | 读取目标 Barra YAML 的 `policy:` 数值策略块（如 `configs/barra/tiny.yaml`），文件必须存在 |
| `ridge` | 路径或 `null`（跨文件引用） | 可选 | 指向 `configs/ridge/*.yaml`，复用其中的 `profile` 与 `series`；设 `null` 或省略时仅跑 Barra 因子簿 |
| `run.mode` | `"full"` \| `"incremental"` \| `"sharded"` | 必填 | **仅控制 `pipeline` 命令**：`full` 预加载日期块，`incremental` 逐日单进程，`sharded` Dask 分片乱序/并行；`daily` 始终单进程，`backfill` 始终走并行回填 |
| `run.workers` | 整数 `>= 1` | 必填 | `pipeline`（`sharded`）和 `backfill` 的 Dask worker 进程数 |
| `run.shard_days` | 整数 `>= 1`（交易日） | 必填 | 每个 Dask 分片的交易日跨度（`pipeline` 的 `sharded` 模式与 `backfill` 的 `cold_shards`/`shuffled` 拓扑使用） |
| `run.scheduler` | `"sync"` \| `"threads"` \| `"processes"` | 必填 | Ridge 并行通道调度器（Barra-only 因子簿始终用进程池） |
| `run.seed` | 整数 | 必填 | 分片打乱顺序时的随机种子 |
| `run.block_days` | 整数 `>= 1` 或 `null` | 可选（默认 `null`） | 预加载块大小（`null` 时按自然月分块） |
| `run.topology` | `"contiguous"` \| `"cold_shards"` \| `"shuffled"` | 可选（默认 `"contiguous"`） | **仅控制 `backfill` 命令**：`contiguous` 切为 `P` 段连续区间（最小 halo）；`cold_shards`/`shuffled` 为打散/冷分片（用于对比测试） |

### 2.2 `barra`（残差化：`quant_engine/operators/barra/config.py`）

服务命令：`barra residualize`、`barra dump`、`barra evaluate`。除 `run`/`days`/`reference_every` 外全部必填。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `profile` / `seed` | `"barra"` / `lab.json` 键 / 整数 | 必填 | `profile` 决定 `n`、`p`、`m`、`mask_groups`、`coverage` 与默认 `days` |
| `days` | 整数 `>= 2` 或 `null` | 可选（默认用 `lab.json`） | 覆盖 `lab.json` 默认天数（如 `realistic` 改为 `300`） |
| `reference_every` | 整数 `>= 0` | 可选（默认 `0` = 全量核对） | 大规模 B 套件抽样：前 10 个使用日 + 每隔 `n` 天跑 oracle 核对 |
| `work_dir` / `out_dir` | 路径 | 必填 | `work_dir` 存夹具/store/dump/runs；`out_dir` 存 `evaluate` 报告 CSV/JSON |
| `evaluation.paths` | 子集 `["B1","B2","B3"]` | 必填 | `evaluate` 执行误差/路由验证的路径 |
| `evaluation.variants[]` | `{name, scenario, mask_case, coverage}` 列表 | 必填（唯一名） | `scenario`: `base`/`timing`/`invalid`；`mask_case`: `shared`/`independent`/`high_leverage_missing`/`empty`/`exact_zero`/`rank_deficient`/`near_threshold`；`coverage`: `[0,1]` 或 `null` |
| `timing.{paths, warmup_runs, repetitions}` | `B0..B3` 子集、整数 `>=0`、`>=1` | 必填 | 计时预热与重复次数（`B0` 为原始 WLS oracle 路径） |
| `dask.{workers, shard_days, threads_per_worker, block_days?}` | 列表、列表、正整数、可选正整数 | `block_days` 可选 | `evaluate` 中 B4 Dask 扩展矩阵 |
| `policy.{rcond, weighted_budget, raw_budget, certificate_safety, gram_ratio_floor, mp_max_size, mp_max_cols, dense_coverage}` | 见 `configs/barra/tiny.yaml` | 必填 | 秩判定阈值 `rcond=1e-12`、研究误差预算 `1e-8`、80 位高精度上限、稠密互补路线阈值 `dense_coverage=0.5` |
| `run.{variant, path, store, dump, block_days?}` | `variant` 须在 `evaluation.variants` 中；`path` 在 `B0..B3` | `residualize`/`dump` **必填** | 指定 CLI 单次执行哪个 variant、走哪条路径、写入哪个 store、导出哪个 Parquet |

### 2.3 `ridge`（滚动/扩展加权 Ridge：`quant_engine/models/ridge/config.py`）

服务命令：`ridge fit`、`ridge infer`、`ridge run`。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `fixture` / `out` | `"ridge"` / 路径 / 路径 | 必填 | `fixture` 不完整时 CLI 自动造数；`out` 下产 `alpha/`、`ridge/`、`runs/`；alpha `FALLBACK` 事件追加到 `out/alpha/fallback.jsonl`（与 `receipts.jsonl` 同目录） |
| `snapshot` | 字符串或 `null` | 可选（默认 `null`） | 显式快照标签（默认取 `fixture` 目录名） |
| `inputs.{registry, pv, alt, label, weight}` | 目录路径、4 个 Data Family 名 | 必填 | `registry` 在内置配置中均为 `configs/families`（相对仓库根解析，目录不存在即退出码 `2`）；`pv`/`alt` 为 L1 特征族，`label`/`weight` 仅训练通道读 |
| `inputs.sample_policy` | `"observed"` \| `"include_filled"` | 可选（默认 `"observed"`） | `include_filled` 时必须同时给数值 `feature_fill`；改变会生成新 `spec_id` |
| `inputs.feature_fill` | 数值或 `null` | 可选（默认 `null`） | 缺失/空 L1 特征填入 `J_t` 的数值 |
| `profile.{name, days, k, rolling_L, warmup, gap, label_horizon, lambda}` | 字符串、正整数、`k>=2`、`gap>=0`、`lambda>0` | 必填 | 定义特征数 `K`、滚动窗口 `L`、预热期、标签间隔与基础正则 |
| `profile.refit_every` / `profile.refit_rule` | 正整数 / `"calendar_quarter_end"` | **二选一必填** | 固定周期重训 vs 自然季度末重训（不可同时填或同时空） |
| `series[]` | `{mode: "expanding"\|"rolling", lambda: >0}` | 必填（去重） | 每个条目生成一条独立 `l2_<mode>_lam<val>` 预测；全部条目共享同一份 `J_t` 缓存 |
| `run.{mode, workers, shard_days, scheduler, seed, block_days?}` | `full\|incremental\|sharded`、`sync\|threads\|processes` | `mode` 必填；其余默认 `1/20/threads/0/null` | 控制 `ridge run` 的执行模式与 Dask 切分 |
| `bench.{warmup_runs, repetitions, workers, paths}` | `R0..R4` 子集 | 可选 | 仅供验收/基准模块计时使用 |
| `reference_sample` / `parallel` / `dask_workers` | 整数 `>=0` / `>=1` / `>=0` | 可选（默认 `0/1/0`） | 仅供 R 验收套件在大规模抽样 oracle 与并发 pytest 时使用 |

### 2.4 `alpha_check`（`quant_engine/eval/alpha_check.py`）

服务命令：`alpha check`。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `work_dir` | `"alpha_check"` / 路径 | 必填 | 产出 `alpha_check.json`、`stores/{full,incremental,independent}/`、`runs/`；发生 alpha `FALLBACK` 时各 store 目录另有 `fallback.jsonl` |
| `fixture` | 路径，或 `{workload: <yaml>}` | 必填 | 传目录路径直接读已有夹具（含 `calendar.json`/`families/`）；传 `workload` 自动复用/生成对应夹具 |
| `start` / `end` | ISO 日期字符串（`start <= end`） | 必填 | 闭区间检查目标日 |
| `raw_budget_mb` | 有限浮点数 `>= 0`（MB） | 可选（默认 `512.0`） | 内存预算，检查结果会对比估算需求并提示超限 |
| `snapshot` / `store` | 字符串 / 路径 | 可选 | 默认 `store` 为 `work_dir/stores` |
| `alpha` | JSON 路径字符串，或 `{module, class, meta}` | 必填 | 指向自定义 Alpha `.json` 或直接内联 Python 类与元数据 |
| `upstream[]` | 同 `alpha` 格式的列表 | 可选（默认 `[]`） | 检查 L2/L3 Alpha 时声明上游依赖 Alpha 定义 |

### 2.5 `mock`（`quant_engine/config.py:parse_mock`）

服务命令：`mock`。

| 字段路径 | 类型 / 取值 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` | `"mock"` | 必填 | 校验标识 |
| `fixtures[]` | `{case: "barra"\|"ridge", profile, scenario, out, mask_case?, coverage?}` | 必填 | 逐项调用 `mock/generate.py`；已完整目录自动保留（`kept (complete)`），不覆盖 |

### 2.6 `multivalue`（TC04 多值：`quant_engine/operators/multivalue/config.py`）

服务命令：`multivalue prepare`、`run`、`daily`、`latency`。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `profile` / `fixture` / `work_dir` / `out_dir` | `"multivalue"` / 字符串 / 路径 | 必填 | `fixture` 存 TC04 合成数据，`work_dir` 存 store 和 runs，`out_dir` 存验收/延迟表 |
| `mock.{profile, seed, faults[]}` | `tiny\|dev\|realistic`、整数、`kind@idx` | `faults` 默认 `[]` | `kind` 取 `missing`/`not_committed`/`late`/`corrupt`/`empty`；用于向第 `idx` 个交易日注入故障 |
| `alpha.{fields, lookback, staleness_days, shift?, aggregates?}` | 字符串列表、交易日、自然日、整数或 `null`、字典 | `shift` 默认 `null`；`aggregates` 默认全集 | 校验器强制要求 `lookback` 覆盖的日历天数 `>= staleness_days`，否则退出 `2`；`aggregates` 支持 `count`/`mean`/`median`/`dispersion`/`latest`/`custom:<mod>:<fn>` 与 `fiscal: fy1\|fy2`；除 `count` 外每项必须给 `field`；内置 YAML 的 `trimmed_fy1` 使用 `custom:quant_engine.operators.multivalue.alphas:trimmed_mean`（旧前缀 `quant_engine.multivalue.alphas` 仍兼容映射） |
| `run.{mode, workers, shard_days, scheduler}` | `full\|incremental\|sharded`、`sync\|threads\|processes` | `mode` 必填；其余默认 `4/7/processes` | 控制 `multivalue run` 执行模式 |
| `latency.{history_days, days, warmup_runs, repetitions, threads, fresh_process}` | 整数/布尔 | 整块可选（`multivalue latency` 必填） | 控制 M-07 单日延迟基准的前置历史天数、测试天数与新进程测试 |

### 2.7 `access grid`（A13 规模网格：`quant_engine/eval/access/bench.py`）

服务命令：`access grid`。**注意：该文件无 `case:` 顶层字段，全部 18 个顶层字段均为必填。**

| 字段路径 | 类型 / 取值 / 单位 | 作用范围与修改效果 |
|---|---|---|
| `seed` / `tickers` / `days` / `repeats` / `reads_per_alpha` / `start` / `nan_rate` | 数值 / ISO 日期 | 生成合成 Parquet 矩阵（`nan_rate ∈ [0, 1)`，`instrument_mapping`: `identity` \| `symbol_master`） |
| `data_dir` / `out_dir` / `scratch_dir` | 路径 | 夹具目录、CSV 汇总目录与子进程临时目录 |
| `grid.{alphas, families, coverage, masks, windows}` | 5 维列表 | 决定网格笛卡尔积；`families` 须 `>= reads_per_alpha`，`masks ∈ {correlated, independent}` |
| `pinned[]` | `{alphas, families, coverage, mask, window}` | 必须属于 `grid` 子集，优先执行 |
| `routes[]` | `independent\|shared_scan\|shared_map\|shared_block\|shared_ring\|dask_time_slices` | 参与对比的数据访问路由 |
| `access.{independent_cache, raw_budget_mb, map_budget_mb, block_budget_mb}` | 布尔 + 3 个 MB 数值 | 各级内存 Ring 预算；`independent_cache=true` 给每 `(alpha, DI)` 新建独立 `DataAccess` |
| `dask.shards` | 正整数 | `dask_time_slices` 路由的时间分片数 |
| `budget.{per_cell_s, total_s, disk_gb, child_timeout_s, safety}` | 正数（秒/GB/系数） | 超时或超磁盘预算的单元标 `NOT_RUN` 与 `STOP_REASON` |
| `isolate` | 布尔 | `true` 时每 `cell × route` 开独立子进程测干净峰值 RSS |

### 2.8 `access workload`（TC-B1..B6：`quant_engine/eval/access/workload.py`）

服务命令：`access workload`。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `profile` / `work_dir` / `threads` | `"access_workload"` / 字符串 / 路径 / 正整数 | `threads` 默认 `1` | 产出 `workload_metrics.csv`、`workload_summary.json`、`runs/` |
| `fixture.{tickers, days, backdays, seed, start, ...}` | `tickers>=20`, `days>=5`, `backdays>=2` | 可选 `instrument_mapping`、`events_per_day_min/max`（默认 `150/300`）、`late_row_rate`（默认 `0.035`，须 `< 1`）、`d2_zero_vol_days`（默认 `3`） | 生成 5 源异构夹具（含稀疏事件修订、晚到行与零成交除零日） |
| `cases[]` | 子集 `TC-B1..TC-B6` | 必填 | 选择执行哪些用例 |
| `b2_alpha_counts[]` | 正整数列表（如 `[10, 50]`） | 必填 | TC-B2 扩展测试的因子数 |
| `access.{raw_budget_mb, map_budget_mb, block_budget_mb}` | MB 数值 | 必填 | 常规用例 Ring 预算 |
| `b4.{raw_budget_mb, parity_days}` | MB 数值、整数 | 必填 | TC-B4 紧预算压力测试参数与一致性核对天数 |
| `b6.{alphas, short_days}` | 正整数、整数列表 | `cases` 含 `TC-B6` 时必填；未启用时取默认 `alphas=50`、`short_days=[1, min(5, fixture.days)]` | TC-B6 短窗重计算因子并行参数；每个 `short_days` 须 `<= fixture.days` |
| `block_days` | 正整数或 `null` | 可选（默认 `null`） | 预加载块大小 |
| `dask.{workers, cold_shard_days}` | 正整数 | 必填 | TC-B5/B6 的 Dask worker 数与冷分片天数 |

### 2.9 `benchmark`（`quant_engine/config.py:parse_benchmark`）

服务命令：`benchmark`。

| 字段路径 | 类型 / 取值 / 单位 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `profile` / `work_dir` / `out_dir` / `barra_profile` / `path` / `policy_from` | 见 `configs/benchmark/tiny.yaml` | 必填 | `policy_from` 跨文件引用 Barra YAML 的 `policy` |
| `layouts[]` | `{datasets, alphas_per_dataset}` 列表 | 必填 | 每项 `datasets × alphas_per_dataset` **必须相等**；首项为 headline 布局 |
| `history_days[]` / `warmup_runs` / `repetitions` / `read_modes[]` / `threads` / `fresh_process` | 列表/整数/布尔 | 必填 | `read_modes` **必须包含** `"shared_day"` |
| `dask.{workers, daily_tasks}` | 正整数列表、`per_group\|per_worker` | 必填 | 单日更新 Dask 对比矩阵 |
| `backfill.{days, topology?, shard_days?, repetitions}` | 整数、`contiguous\|cold_shards` | `topology` 默认 `contiguous` | 设 `cold_shards` 时 `shard_days` 必填 |
| `chain` | 路径或 `null`（跨文件引用） | 可选 | 可选指向 `configs/pipeline/*.yaml` 一并计时组合链 |

### 2.10 `sweep`（`quant_engine/config.py:parse_sweep`）

服务命令：`sweep`。

| 字段路径 | 类型 / 取值 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `profile` / `days` / `k[]` | `"sweep"` / `lab.json` 键 / `>=2` / 列表 | 必填 | `k` 列表决定扫描哪些特征维度（如 `[50, 100, 200]`） |
| `ridge_config` | 路径（跨文件引用） | 必填 | 引用 `configs/ridge/*.yaml` 的 `inputs` 与 `series` |
| `work_dir` / `out_dir` | 路径 | 必填 | `work_dir` 临时夹具与 store（每格测完删除）；`out_dir` 写汇总报告 |
| `schedulers[]` / `workers[]` / `shard_days[]` / `warmup_runs` / `repetitions` / `threads` | `threads\|processes`、列表、正整数 | 必填 | 与单进程基线对比的 Dask 扫描矩阵 |

### 2.11 `acceptance`（`quant_engine/config.py:parse_acceptance`）

服务命令：`acceptance`。

| 字段路径 | 类型 / 取值 | 必填 / 默认 | 作用范围与修改效果 |
|---|---|---|---|
| `case` / `profile` / `results` | `"acceptance"` / `tiny\|dev\|realistic` / 路径 | 必填 | `results` 为 deliverables 输出根（验证时可改为新目录，避免覆盖仓库 `results/`） |
| `core` / `access` / `access_timings` / `ridge_timings` | 布尔 | 必填 | 控制是否执行对应套件与计时 |
| `barra` / `ridge` / `benchmark` / `chain` / `sweep` / `access_grid` / `multivalue` | 子 YAML 路径或 `null`（跨文件引用） | `sweep`/`access_grid`/`multivalue` 可选 | 分别委托给各族子配置文件；设 `null` 跳过 |
| `access_base_rev` | Git 提交字符串或 `null` | 必填 | 供 A12 跨版本一致性对照使用；`null` 时保留既有证据 |

## 3. 常见修改前/后示例

将以下副本保存为新 YAML 文件后用 `-c <new.yaml>` 执行，保留原配置与旧 store 互不冲突。

### 示例 A：`pipeline` 切换执行模式与并行度（改 `work_dir` 防止 `CONTENT_CONFLICT`）

```yaml
# 改前（configs/pipeline/tiny.yaml）
work_dir: data/pipeline/tiny
run:
  mode: full
  workers: 4
  shard_days: 3
  scheduler: threads
  seed: 0

# 改后（改为 Dask 分片执行并换新目录）
work_dir: data/pipeline/tiny_sharded_demo
run:
  mode: sharded
  workers: 4
  shard_days: 3
  scheduler: threads
  seed: 0
```

### 示例 B：`ridge` 新增不同正则 `lambda` 并允许填充特征进入 `J_t`

```yaml
# 改前（configs/ridge/tiny.yaml 局部）
out: data/runs/ridge_tiny
inputs:
  sample_policy: observed
  feature_fill: null
series:
  - {mode: expanding, lambda: 1.0}
  - {mode: rolling, lambda: 1.0}

# 改后（共享同一份 J_t 比较 λ=0.1 与 1.0；开启填充须换新 out）
out: data/runs/ridge_tiny_filled
inputs:
  sample_policy: include_filled
  feature_fill: 0.0
series:
  - {mode: expanding, lambda: 0.1}
  - {mode: expanding, lambda: 1.0}
  - {mode: rolling, lambda: 1.0}
```

### 示例 C：`barra` 换评估路径并导出新 Parquet

```yaml
# 改前（configs/barra/tiny.yaml 的 run 块）
run:
  variant: base
  path: B3
  store: data/barra/tiny/stores/cli-base-B3
  dump: data/barra/tiny/dump/base-B3.parquet

# 改后（改为跑 rank_deficient 变体、B2 路径并换新输出路径）
run:
  variant: rank_deficient
  path: B2
  store: data/barra/tiny/stores/cli-rankdef-B2
  dump: data/barra/tiny/dump/rankdef-B2.parquet
```

### 示例 D：`multivalue` 向第 12 个交易日注入缺包故障

```yaml
# 改前（configs/multivalue/tiny.yaml 的 mock 块）
work_dir: data/multivalue/tiny
mock:
  profile: tiny
  seed: 261219
  faults: []

# 改后（注入 missing@12，验证全组 FALLBACK）
work_dir: data/multivalue/tiny_fault
mock:
  profile: tiny
  seed: 261219
  faults: ["missing@12"]
```

### 示例 E：`alpha check` 指向自定义 Alpha JSON

```yaml
# 改前（configs/alpha/check_tiny.yaml 的 alpha 块）
alpha:
  module: quant_engine.eval.access.workload_alphas
  class: MultiOutputVecAlpha
  meta:
    name: check_signals
    # ...（其余字段）

# 改后（整块替换为 JSON 文件路径，fixture 须匹配该 Alpha 读取的家族）
work_dir: data/alpha/check_custom
fixture: data/my_custom_fixture
alpha: alphas/example_multi_output.json
```

### 示例 F：`access workload` 只跑 TC-B4 并放大紧预算观察淘汰变化

```yaml
# 改前（configs/access/workload_tiny.yaml 局部）
cases: [TC-B1, TC-B2, TC-B3, TC-B4, TC-B5, TC-B6]
b4:
  raw_budget_mb: 2
  parity_days: 10

# 改后（隔离单测 TC-B4 并将预算从 2 MB 提至 32 MB）
work_dir: data/access_workload/tiny_b4_32mb
cases: [TC-B4]
b4:
  raw_budget_mb: 32
  parity_days: 10
```
