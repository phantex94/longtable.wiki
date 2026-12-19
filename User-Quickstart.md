# User 1：端到端调用场景（安装、组合链、增量与回填）

本页只讲调用。每个场景给出完整可复制 YAML、CLI 命令、可验证输出、产出文件位置和取用代码。单案例调用（Barra / Ridge / 多值 / `alpha check`）、排查与验收见 [单案例调用、排查与验收](User-Operations-and-Troubleshooting)。

## 场景 0：环境安装与只读索引

依赖 Python 3.11+ 和主仓库 [`requirements-dev.txt`](https://github.com/phantex94/longtable/blob/main/requirements-dev.txt)：

```bash
uv venv .venv --python 3.12
uv pip install --python .venv/bin/python -r requirements-dev.txt
source .venv/bin/activate
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 POLARS_MAX_THREADS=1
```

标准 `venv` 等价命令：

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
```

只读查询命令索引、YAML 列表和四层规则（无需 `-c`）：

```bash
python -m quant_engine guide commands
python -m quant_engine guide configs
python -m quant_engine guide layers
```

统一退出码：`0` 成功；`1` 运行/一致性/验收失败；`2` YAML 非法或目录被拒。

## 场景 1：运行完整组合链（`pipeline`）

完整 YAML（对应仓库 [`configs/pipeline/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/pipeline/tiny.yaml)，可原样保存执行）：

```yaml
case: pipeline
profile: tiny
work_dir: data/pipeline/tiny
days: 16
scenario: base
read_mode: shared_day
barra:
  barra_profile: tiny
  datasets: 2
  alphas_per_dataset: 3
  path: B3
  policy_from: configs/barra/tiny.yaml
ridge: configs/ridge/tiny.yaml
run:
  mode: full
  workers: 4
  shard_days: 3
  scheduler: threads
  seed: 0
```

调用命令：

```bash
python -m quant_engine pipeline -c configs/pipeline/tiny.yaml --dry-run
python -m quant_engine pipeline -c configs/pipeline/tiny.yaml
```

可验证输出（`--dry-run` 返回 `{"command": "pipeline", "action": null, "valid": true, "config": "configs/pipeline/tiny.yaml"}`；正式执行返回如下摘要）：

```json
{
  "command": "pipeline",
  "mode": "full",
  "fixture": "tiny-base-16d-barra2x3-tiny-ridge",
  "store": "data/pipeline/tiny/store",
  "use_days": 16,
  "status_counts": {
    "book:FRESH": 32,
    "l1:FRESH": 31,
    "l1:UNAVAILABLE": 1,
    "l2:FRESH": 22,
    "l2:UNAVAILABLE": 10,
    "l3:FRESH": 9,
    "l3:UNAVAILABLE": 7
  },
  "run_record": "data/pipeline/tiny/runs/pipeline-<timestamp>-pid<pid>.json"
}
```

产出文件位置：
- 长表输出：`data/pipeline/tiny/store/alpha/alpha/<group>/use_day=<YYYY-MM-DD>/commit*.parquet`（含 `book_0000`、`book_0001`、`l1_pv`、`l1_alt`、`l2_expanding_lam1`、`l2_rolling_lam1`、`l3_combo`）。
- 提交回执：`data/pipeline/tiny/store/alpha/receipts.jsonl`（唯一提交可见性来源）。
- Ridge 模型与统计：`data/pipeline/tiny/store/ridge/`（`ridge_daily_stats`、`ridge_checkpoint`、`ridge_model`、`ridge_pin`、`ridge_fit_attempt`）。
- 运行记录：`data/pipeline/tiny/runs/pipeline-*.json`（含 `argv`、YAML 全文、摘要 JSON）。

取用结果（Python 读取 `l3_combo` 最终输出和 Barra 残差）：

```python
import polars as pl
from quant_engine.api import OutputStore

store = OutputStore("data/pipeline/tiny/store/alpha")
# l3_combo 的 9 个 FRESH 日为 2020-01-13..2020-01-24
rec = store.receipt("l3_combo", "2020-01-24", "tiny-base-16d-barra2x3-tiny-ridge")
print(rec.status.value, rec.row_count)   # FRESH 6
print(store.read(rec))                   # shape: (6, 3)

# 按回执筛查全部 FRESH 的 Barra 组记录（16 个交易日）
barra_fresh = [r for r in store.receipts("alpha") if r.output_group == "book_0000" and r.status.value == "FRESH"]
print(len(barra_fresh), store.read(barra_fresh[-1]).head(3))   # 16, shape: (3, 5)
```

## 场景 2：单日增量更新（`daily`）与区间回填（`backfill`）

直接复用场景 1 的完整 YAML `configs/pipeline/tiny.yaml`。

单日增量命令：

```bash
python -m quant_engine daily -c configs/pipeline/tiny.yaml --date 2020-01-10
```

可验证输出：

```json
{
  "command": "daily",
  "date": "2020-01-10",
  "fixture": "tiny-base-16d-barra2x3-tiny-ridge",
  "stages_ms": {
    "preflight": 0.413,
    "plan": 0.076,
    "read": 1.439,
    "prepare": 0.75,
    "receipt_index": 0.112
  },
  "status_counts": {
    "FRESH": 5,
    "UNAVAILABLE": 2
  }
}
```

区间回填命令（默认 `topology: contiguous` 连续日期分片）：

```bash
python -m quant_engine backfill -c configs/pipeline/tiny.yaml --start 2020-01-02 --end 2020-01-09
```

可验证输出：`use_days=6`、`topology="contiguous"`、`status_counts` 与场景 1 全量执行完全一致（`book:FRESH=32`、`l1:FRESH=31`、`l1:UNAVAILABLE=1`、`l2:FRESH=22`、`l2:UNAVAILABLE=10`、`l3:FRESH=9`、`l3:UNAVAILABLE=7`）。

改用自定义新区间或新工作目录时，复制 `configs/pipeline/tiny.yaml` 为新文件后修改 `work_dir`（如 `data/pipeline/custom_tiny`）与 `run.workers` 再执行；复用已有 store 仅限参数和快照完全一致的场景。

取用最新运行记录：

```python
import json
from pathlib import Path

latest = sorted(Path("data/pipeline/tiny/runs").glob("daily-*.json"))[-1]
payload = json.loads(latest.read_text())
print(payload["argv"], payload["summary"]["status_counts"])
```
