# Developer 1：架构、四层依赖与同日数据流

LongTable Quant Engine 基于纯 Python（NumPy、SciPy、Polars、Dask、pyarrow、PyYAML、Loguru）实现日频长表量化研究链：**每日 Parquet → PIT 与对齐 → Fast Kernel → Dask → Parquet**。

本页定义仓库目录分工、四层包依赖、同日 `L1 → L2 → L3` 执行流、PIT 三重门禁和内存 Ring Buffer。常用命令的函数级启动链路见 [核心功能启动链路](Developer-Call-Chains)。

## 目录分工

| 工作范围 | 目录 / 文件 | 职责 |
|---|---|---|
| PIT 与数据访问 | [`quant_engine/temporal.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/temporal.py)、[`catalog.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/catalog.py)、[`planner.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/planner.py)、[`quant_engine/access/`](https://github.com/phantex94/longtable/tree/main/quant_engine/access) | 交易日历、可用时间、已提交清单三重过滤，对齐、缓存与滚动日面板 |
| 执行、提交与投影 | [`quant_engine/runtime.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/runtime.py)、[`storage.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/storage.py)、[`projection.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/projection.py)、[`api.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/api.py) | 运行算子、校验与原子提交分片和回执、投影 `[T, N, C]` 矩阵 |
| Layer 0 共享工具 | [`quant_engine/utils/`](https://github.com/phantex94/longtable/tree/main/quant_engine/utils) | `execution`（`run_groups` / `run_groups_dask` / `local_client`）、`validation`、`config`、`tables`、`fixtures`、`environment`（`blas_env`）、`comparison`、`fallback_logging` |
| 训练生命周期 | [`quant_engine/lifecycle/`](https://github.com/phantex94/longtable/tree/main/quant_engine/lifecycle) | 样本筛选、重训调度、候选模型与生效 pin 发布、推理隔离 |
| 算子与模型 | [`quant_engine/operators/barra/`](https://github.com/phantex94/longtable/tree/main/quant_engine/operators/barra)、[`quant_engine/operators/multivalue/`](https://github.com/phantex94/longtable/tree/main/quant_engine/operators/multivalue)、[`quant_engine/models/ridge/`](https://github.com/phantex94/longtable/tree/main/quant_engine/models/ridge) | Barra 残差化、TC04 多值聚合、滚动/扩展加权 Ridge |
| CLI、组装与评测 | [`quant_engine/cli.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/cli.py)、[`registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py)、[`chain.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/chain.py)、[`book.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/book.py)、[`quant_engine/eval/`](https://github.com/phantex94/longtable/tree/main/quant_engine/eval) | 命令解析与注册、YAML 校验、组合链组装、基准与验收 |
| 因子示例 | [`alphas/`](https://github.com/phantex94/longtable/tree/main/alphas) | `Alpha` 子类 `.py` 与同名元数据 `.json` |
| 数据定义与配置 | [`configs/`](https://github.com/phantex94/longtable/tree/main/configs) | 10 个子目录共 25 份 CLI YAML；`configs/families/` 为 Data Family JSON 注册表；`configs/lab.json`、`configs/datasets.json` 为实验参数与旧版逐源元数据 |
| 合成数据与验证 | [`mock/`](https://github.com/phantex94/longtable/tree/main/mock)、[`reference/`](https://github.com/phantex94/longtable/tree/main/reference)、[`tests/`](https://github.com/phantex94/longtable/tree/main/tests)、[`acceptance/`](https://github.com/phantex94/longtable/tree/main/acceptance) | 造数器、独立数值参照 `reference/oracles.py`、全部 pytest（含造数器与 Parquet 检查 `tests/core/test_mock_generator.py`，按 `slow` 标记分快/全量）、验收矩阵 |
| 规范与归档 | [`docs/`](https://github.com/phantex94/longtable/tree/main/docs)、[`docs/archive/references/`](https://github.com/phantex94/longtable/tree/main/docs/archive/references) | LT-001/002/003、TC01/TC02 与分层规则；`docs/archive/references/` 仅存离线历史数学契约，与现行规范冲突时以现行规范为准 |

## 四层包依赖

导入方向从调用方指向被依赖方：高层导入低层，第 2 层同级包彼此隔离。规则源文件为 [`docs/ARCHITECTURE_LAYERS.md`](https://github.com/phantex94/longtable/blob/main/docs/ARCHITECTURE_LAYERS.md)。

| 层级 | 包含模块 | 允许导入 |
|---|---|---|
| 0 · Backbone | `__init__`、`access`、`alignment`、`api`、`catalog`、`owned`、`planner`、`profiling`、`projection`、`records`、`runtime`、`segmented`、`storage`、`temporal`、`utils` | 仅 Backbone |
| 1 · Lifecycle | `lifecycle` | Backbone、Lifecycle |
| 2 · Operators | `operators/barra`、`operators/multivalue` | Backbone + 自身包（禁 `lifecycle`，禁兄弟包） |
| 2 · Models | `models/ridge`（及后续模型） | Backbone、Lifecycle + 自身包（禁兄弟包） |
| 3 · Assembly | `__main__`、`acceptance`、`benchmark`、`book`、`chain`、`cli`、`config`、`eval`、`evidence`、`registry`、`report`、`scale` | 全部层 |

```mermaid
flowchart BT
  L0["0 · Backbone<br/>api / access / temporal / planner / runtime / storage"]
  L1["1 · Lifecycle<br/>lifecycle/"]
  OP["2 · Operators<br/>barra / multivalue"]
  MD["2 · Models<br/>ridge / 新模型"]
  L3["3 · Assembly<br/>cli / registry / chain / book / eval / acceptance"]

  L1 --> L0
  OP --> L0
  MD --> L0
  MD --> L1
  L3 --> L0
  L3 --> L1
  L3 --> OP
  L3 --> MD
```

两套概念相互独立：
- **包分层（Layer 0–3）**：代码模块导入约束，由 `tests/test_architecture_layers.py` 通过 AST 强制检查。
- **Alpha 级别（`L1 → L2 → L3`）**：同一使用日 `use_day = DI` 内的计算顺序（特征 → 预测 → 组合）。

输出机器可读分层规则：

```bash
python -m quant_engine guide layers
```

## 同日数据流（`L1 → L2 → L3`）

[`quant_engine/chain.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/chain.py) 将 Barra 因子组与 Ridge 链装配进同一个 `Dag` 和 `Engine`：

1. `chain.lab_of` 通过 `extra_l1` 注入 Barra L1 specs；每个 `Engine` 持有自己的 `BarraRunner`（共享 basis 状态）。
2. `Lifecycle` 将额外 L1 specs、配置的特征组、每个 series 一条 L2 预测和 `l3_combo` 均值合入同一个 `Dag`。
3. `read_mode: shared_day` 下，`Engine.prepare_day` 执行一次融合扫描与共享轴构建（`share_day_axis`）。L1 算子通过 `ctx` 读取原始 Data Family。
4. 额外 Barra 输出共享 planner 和读取，**不**进入 Ridge 训练特征；Ridge 只消费自身配置的 `l1_pv`、`l1_alt`。
5. 同日内 L2 读取同 `use_day` 的 L1（`alpha_offset = 0`），L3 读取同 `use_day` 的 L2，不做第二次时间偏移。
6. fit 通道按 `Schedule` 推进重训并发布候选 + pin；infer 通道只读生效 pin 与模型系数，不读标签、训练权重或 Gram。

```mermaid
flowchart LR
  RAW["Raw Parquet<br/>file_day = prev_td(prev_td(DI, 1), shift)"] --> ENG["Engine.prepare_day<br/>PIT 三重门禁 + 共享轴"]
  ENG --> B["Extra L1: Barra 组<br/>shared basis cache"]
  ENG --> L1["L1: l1_pv / l1_alt"]
  L1 --> L2["L2: l2_&lt;series&gt;<br/>仅读生效 pin"]
  FIT["fit 通道<br/>Schedule → Candidate → Pin"] -. pin .-> L2
  L2 --> L3["L3: l3_combo<br/>等权均值"]
  B --> STORE["OutputStore<br/>Parquet + receipts.jsonl"]
  L3 --> STORE
```

## PIT 三重门禁与状态词表

输出按使用日 `use_day = DI` 索引，L1 固定 `alpha_offset = 1`：
- `data_day = prev_td(DI, 1)`
- `file_day = prev_td(data_day, di_shift_back_days)`

分片必须同时通过三项独立检查：
1. **Calendar**：`file_day` 属于声明的交易日序列。
2. **Knowledge time**：分片 `available_time <= cutoff(DI)`（默认 `DI 08:30`）；行级 `available_time > cutoff(DI)` 的行被剔除。
3. **Committed manifest**：分片已提交且 Parquet footer 行数与清单一致。多版本并存时取最新 `(available_time, revision_id)`。

状态枚举（[`docs/LT-002_Temporal_Contract.md`](https://github.com/phantex94/longtable/blob/main/docs/LT-002_Temporal_Contract.md)）：

| 状态 | 触发条件 | 产出 |
|---|---|---|
| `FRESH` | 当前 `DI` 的必需输入均合法（允许已提交的 0 行空快照） | 正常计算结果 |
| `FALLBACK` | 必需输入缺失/晚到/未提交，或模型 `model_not_ready` | 整组沿用前一合法日，保留 `requested_di`、`resolved_di`、`fallback_depth`、`fallback_reason`、`model_ref`；新提交时另有 stderr `WARNING` 与 `fallback.jsonl` 事件 |
| `UNAVAILABLE` | 不存在合法前驱日 | 无输出行 |
| `QUARANTINED` | 重复键、原始分片含 `±inf`、负权重、算子数值拒绝 | 无输出行，诊断写入回执 |
| `EXCLUDED` | 训练样本日不可用（标签未成熟或 L1 特征日降级） | 不参加该次训练 |

稀疏事件源（`grain: sparse_event`）按 `as-of` 结转：缺失或未到时间的事件不触发回退，已可见但损坏的分片触发 `QUARANTINED`。

## 访问层缓存与滚动日面板

[`quant_engine/access/`](https://github.com/phantex94/longtable/tree/main/quant_engine/access) 在每个 `Engine` 内维护四级纯内存 Ring Buffer（不落盘）：

| Ring | 缓存键 | 消除的重复工作 |
|---|---|---|
| `raw` | `snapshot id + universe filter + column` | 重叠窗口的重复打开、读取与解码 |
| `layout` | `snapshot id + filter + known-at token` | 键解码、截止时间过滤、重复键检查 |
| `map` | `axis label + snapshot id + layout token` | 跨源键匹配 |
| `block` | `map key + field` | 同字段重复 gather |

`shared_day` 模式下，全快照源的多日读取使用 `RollingDailyPanel`：连续前进一步只 gather 新增 1 行；双窗口环形缓冲按 256 列分块增长；`raw_budget_mb` 不足时回退至普通日 gather 并累加 `panel_bypasses`。`DataAccess.snapshot_stats()` 返回 `panel_bytes`、`panel_rows` 与 `panel_bypasses`。

## 核心提交规则

- `OutputStore` 以 `receipts.jsonl` 作为唯一提交可见性来源，支持 `commit_batch` 单次 `fsync` 与按字节偏移 O(1) 追加的 `.receipts.idx`。
- 每个新提交的 alpha `FALLBACK` 回执在落盘后触发 stderr `WARNING` 与同目录 `fallback.jsonl` 追加（见下节）；该文件不参与可见性判断。
- 每日统计、候选模型、pin 与 Barra 路由表通过 `put_artifact` / `put_artifacts_batch` 按可读键提交。
- 复用旧 store 时，算子参数、策略、父版本或输入快照任一项不匹配均抛 `CONTENT_CONFLICT`。

## Fallback 可观测性（`utils/fallback_logging.py`）

[`quant_engine/utils/fallback_logging.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/utils/fallback_logging.py) 属 Layer 0，依赖 `loguru>=0.7,<0.9`。它使用独立 Loguru `Core` 的私有 logger，只写 stderr，不改动、不复制应用自己的 sink；CLI stdout 仍是纯 JSON。

| 钩子 | 调用位置 | 行为 |
|---|---|---|
| `trigger(plan: DayPlan) -> dict` | `runtime.Engine._carry_output`（计划为 `FALLBACK` 时），结果随 `StagedOutput.fallback_trigger` 进入提交 | 汇总请求日原因：`sources[]`（`dataset`、`file_days`、`failed_file_day`、`reason`）、非 `FRESH` 的 `parents[]`、`model_not_ready` 时的 `model` |
| `published(root, receipt, trigger)` | `OutputStore.commit_batch`：回执已 durable 写入 `receipts.jsonl`、仍持 store 锁之后 | 仅 `kind == "alpha"` 且 `status == FALLBACK`：一行 stderr `WARNING` + 向 `root/fallback.jsonl` 追加一行 UTF-8 JSON；追加失败只打 stderr `ERROR` |
| `reused(root, receipt)` | `Engine.stage_group`、`Engine.run` 与 `OutputStore.commit_batch` 命中已提交的 `FALLBACK` 回执时 | 只计数，不写事件文件 |
| `operation()` | `cli.execute`、`chain.run` / `chain.daily`、`runtime.run_use_day`、`OutputStore.commit_batch`、`utils/execution.run_groups`、`lifecycle/execution.py` 各入口（`run_l1`、`run_fits`、`run_infer`、`run_full`、`run_backfill` 等） | 最外层操作结束时打一行 `FALLBACK reuse count=N`（去重复用数减去本次新提交） |
| `worker(fn)` / `gather(results)` | `utils/execution.run_groups_dask`、`book` 的 worker/block 任务、`lifecycle.run_backfill` 的 Dask 任务 | worker 侧私有计数随结果返回，driver 合并后再汇总，进程/线程调度下计数一致 |

不变量：`receipts.jsonl` 是唯一可见性来源，`fallback.jsonl` 只是审计旁路，崩溃或写入错误可留下缺口且重放不补写；规划阶段与稀疏源正常 as-of 结转不打日志。事件字段、`commit_seq` 关联与 `jq` 配方见 [Fallback 可观测性](User-Operations-and-Troubleshooting#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl)。
