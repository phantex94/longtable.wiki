# Developer 3：模型扩展、改动入口与测试

扩展 LongTable 时不需要改动 `Engine` 或 `Planner`。本页列出新增模型、算子和 CLI 的改动入口、生命周期不变量、数值约束和 pytest 校验命令。架构边界见 [架构、四层依赖与数据流](Developer-Architecture)，启动链路见 [核心功能启动链路](Developer-Call-Chains)。

## 接入新模型（`Trainer.fit` + `Predictor.predict`）

[`tests/test_lifecycle.py`](https://github.com/phantex94/longtable/blob/main/tests/test_lifecycle.py) 含完整可执行的 `ConstantMean` 示例。新模型实现以下两个方法并交给 `Lifecycle`：

- `Trainer.fit(samples, request)`：接收有序的合格样本日（每条 `TrainingRows` 含 `day`、对齐特征矩阵、`y`、`w`），返回 `Candidate`（携带可往返 Parquet 的 Polars `DataFrame`）。
- `Predictor.predict(features, model)`：接收有序特征矩阵和 pinned 模型帧副本，返回每行一个预测值。无 `Engine`、训练上下文或 store 引用，必须并发安全。

```python
import numpy as np
import polars as pl
from quant_engine.lifecycle import (
    Candidate, FeatureGroup, Lifecycle, Series,
    TrainingConfig, TrainingInputs, run_full,
)

class ConstantMean:
    def fit(self, samples, request):
        mean = np.nanmean(np.concatenate([s.y for s in samples]))
        return Candidate(pl.DataFrame({"mean": [mean]}))

    def predict(self, features, model):
        return np.full(len(features), model.item())

inputs = TrainingInputs("configs/families", "ridge/label", "ridge/weight")
group = FeatureGroup("features", "ridge/raw/pv", ("alpha_000",))
cfg = TrainingConfig(inputs, (group,), days=8, warmup=4, gap=2, rolling_l=4, refit_every=4)
model = ConstantMean()
lab = Lifecycle(fixture_root, out_root, cfg, (Series("mean"),),
                family="dummy", trainer=model, predictor=model)
run_full(lab, days=(anchor_day,))
```

需要跨日缓存充分统计量（如 Ridge 的每日 `J_t = Z^T W Z`）时，参照 [`quant_engine/models/ridge/`](https://github.com/phantex94/longtable/tree/main/quant_engine/models/ridge) 继承或特化 `TrainingLifecycle`。

### 生命周期强制的 6 条不变量

1. **重训时钟**：对锚点 `a`，最后合格样本日为 `prev_td(prev_td(a, 1), gap)`。重试保留同一窗口，并在新的 cutoff 重新检查可用性。
2. **禁入训练专用族**：特征组或额外 L1 源引用标签/权重族或 `grain: sample_day_training_only` 族时，读分片前直接抛 `Refusal`。
3. **历史特征先提交**：每个合格样本日 `t` 必须存在 `next_td(t, 1)` 的 `FRESH` L1 回执；部分区间运行时 fit 通道先补交历史特征组。
4. **降级排除、缺失阻塞**：L1 降级日记为 `EXCLUDED`；标签/权重缺失或未到时间记为 `BLOCKED`，后续交易日重试且不回填发布时间。
5. **写入顺序**：`CandidateStore` 按 `model → pin → fit_attempt` 顺序提交；仅有候选模型不能服务推理。
6. **推理隔离**：`ModelBook` 只读 `fit_attempt`、`pin` 与模型文件；`InferIsolation` 在 `predict` 前校验特征列序；传给 `predict` 的是模型副本。

## 常见改动入口

| 改动类型 | 修改位置 | 配套动作 |
|---|---|---|
| 新增/修改 CLI 命令或动作 | [`quant_engine/registry.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/registry.py)（`COMMANDS`） | 同步更新 [`quant_engine/eval/guide.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/eval/guide.py) 与对应 YAML |
| 新增算子（无生命周期依赖） | `quant_engine/operators/<name>/` | 仅导入 Backbone 与自身包，自动受兄弟隔离保护 |
| 新增模型（含训练与 pin） | `quant_engine/models/<name>/` | 实现 `Trainer` / `Predictor` 或特化 `TrainingLifecycle` |
| 新增顶层模块 `quant_engine/<mod>.py` | [`tests/test_architecture_layers.py`](https://github.com/phantex94/longtable/blob/main/tests/test_architecture_layers.py) | 显式分配层号（0–3） |
| 新增验收用例 | [`quant_engine/acceptance.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/acceptance.py)（`CASES`） | 对应 `acceptance/test_matrix.csv` 行 |
| 修改 Barra 算子/数值策略 | [`quant_engine/operators/barra/`](https://github.com/phantex94/longtable/tree/main/quant_engine/operators/barra) | 路径 `B0..B3`；`B0` 直走 `reference/oracles.py:raw_wls_residual` |
| 修改 Ridge 求解与日统计 | [`quant_engine/models/ridge/`](https://github.com/phantex94/longtable/tree/main/quant_engine/models/ridge) | `kernel.py`、`series.py`、`config.py`、`lab.py` |
| 修改组合链调度 | [`quant_engine/chain.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/chain.py)、[`book.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/book.py) | 保持 `tasks == P`、`processes=True`、`threads=1`、`release_engine` |

## 核心数值与异常约束

- **Barra**：逐 alpha 列独立 mask，只用正权重有效截面；计算 `G0 = Q^T Q`；秩退化或残差超预算时依次退回 `SVD → HIGH_PRECISION (80-digit) → QUARANTINE`；任一列 `QUARANTINE` 则整组隔离。
- **Ridge**：公共有效行、sum-loss、无截距、`λ` 仅在求解时加一次。详细数学与算例见 [Ridge 增广 Gram 矩阵与算例](Researcher-Ridge-Gram)。
- **异常映射**：数值/输入非法抛 `Refusal(Reason.INVALID_INPUT, ...)` → `QUARANTINED`；缺少生效 pin 抛 `Refusal(Reason.MODEL_NOT_READY)` → 整组 `FALLBACK`。

## 验证命令

全部测试位于 `tests/`（含造数器与 Parquet 检查 `tests/core/test_mock_generator.py`）。`pyproject.toml` 注册 `slow` 标记（端到端、多进程与大工作负载用例），据此分两档：

| 档位 | 命令 | 用途 |
|---|---|---|
| 快速 | `python -m pytest -q -m "not slow"` | 日常开发、每次改动后自检 |
| 全量 | `python -m pytest -q` | 交付前一次性运行，含全部 `slow` 端到端与多进程用例 |

同步时实测：快速档 520 项通过（跳过 41 项 `slow`），全量 561 项通过。

```bash
# 快速档（跳过 slow）
python -m pytest -q -m "not slow"

# 分层 AST 守卫与模型扩展示例
python -m pytest -q tests/test_architecture_layers.py tests/test_lifecycle.py

# CLI、文档命令与技能路由一致性
python -m pytest -q tests/test_cli.py tests/test_docs_cli.py tests/test_agent_ops.py

# Fallback 告警、fallback.jsonl 与重放汇总
python -m pytest -q tests/test_cli.py -k timing_fallback
python -m pytest -q tests/core/test_fallback_log.py

# 研究接口（alpha check / open_context / project_panel）
python -m pytest -q tests/test_alpha_check.py tests/access/test_projection.py

# 滚动日面板与访问层
python -m pytest -q tests/access/test_rolling_panel.py

# 全量回归与验收（在独立副本运行，避免覆盖现有 results/REPORT.md）
python -m pytest -q
python -m quant_engine acceptance -c configs/acceptance/tiny.yaml
```

`tests/test_architecture_layers.py` 静态检查包初始化、嵌套导入、类型分支和字面量形式的 `importlib.import_module` / `__import__`；新增顶层模块必须分配层号，`utils/fallback_logging.py` 属 Layer 0。
`tests/test_docs_cli.py` 提取仓库 `.md` / `.yaml` 中所有 `python -m quant_engine ...` 命令逐条执行 `--dry-run`。
