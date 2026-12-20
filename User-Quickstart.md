# User 1：端到端调用场景（安装、组合链、增量与回填）

本页把 **目标结果 → 完整 YAML → 关键字段 → CLI 命令 → 实际输出 → 判读与取用** 串成可执行 demo。
全部 25 份 YAML 字段说明见 [25 份 YAML 配置逐份说明](User-YAML-Configs)，全部 24 条命令路径见 [CLI 全量操作地图](User-CLI-Operations-Map)，其余单案例（`barra` / `ridge` / `alpha check` / `multivalue` / `mock` / `access` / `sweep` / `benchmark` / `acceptance`）见 [单案例调用、排查与验收](User-Operations-and-Troubleshooting)。

## 场景 0：安装环境与只读索引

依赖 Python 3.11+ 和主仓库 [`requirements-dev.txt`](https://github.com/phantex94/longtable/blob/main/requirements-dev.txt)（NumPy、SciPy、Polars、Dask、pyarrow、PyYAML、`loguru>=0.7,<0.9`）：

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

无须 YAML 的 4 条只读索引命令：

```bash
python -m quant_engine guide commands
python -m quant_engine guide configs
python -m quant_engine guide layers
python -m quant_engine guide sizing --tickers 5000 --days 300 --backdays 120 --alphas 1 --kernel-ms 80 --ram-gb 32
```

统一退出码：`0` 成功；`1` 运行/一致性/验收失败；`2` YAML 非法或目录被拒。

## 场景 1：同一个 `configs/pipeline/tiny.yaml` 搭配三个命令与 `run.mode`

目标：构建并更新同一份 Barra + Ridge 组合链 store，并理解 `pipeline`、`daily`、`backfill` 与 `run.mode` / `run.topology` 的精确关系。

完整 YAML（对应 [`configs/pipeline/tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/pipeline/tiny.yaml)）：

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

关键字段含义：
- `case: pipeline`：同时供 `pipeline`、`daily`、`backfill` 三个命令复用。
- `work_dir`：夹具、产出 `store/` 和运行记录 `runs/` 根目录。
- `days: 16`：必须与引用的 `ridge: configs/ridge/tiny.yaml` 中 `profile.days` 相等。
- `barra.policy_from`：跨文件读取 `configs/barra/tiny.yaml` 的 `policy:` 块。
- `read_mode: shared_day`：同日融合扫描与共享轴（仅影响速度，不改结果）。
- `run.mode`：**只控制 `pipeline`**（`full` 预加载日期块 / `incremental` 逐日单进程 / `sharded` Dask 分片）。
- `run.topology`（省略时默认 `contiguous`）：**只控制 `backfill`**（`contiguous` 连续日期切分 / `cold_shards` 或 `shuffled` 打散分片）。

### 命令与字段的实际联动矩阵

| 命令 | 读哪些 `run.*` 字段 | 执行方式 |
|---|---|---|
| `pipeline -c configs/pipeline/tiny.yaml` | `run.mode`、`workers`、`shard_days`、`scheduler`、`seed`、`block_days` | 按 `run.mode` 跑全部 16 日（`full` / `incremental` / `sharded`） |
| `daily -c configs/pipeline/tiny.yaml --date 2020-01-10` | 忽略 `run.mode` 与 `workers` | 固定单进程 `shared_day` 更新指定 `use_day` |
| `backfill -c configs/pipeline/tiny.yaml --start 2020-01-02 --end 2020-01-09` | `run.topology`（默认 `contiguous`）、`workers`、`shard_days`、`scheduler`、`seed`、`block_days` | 忽略 `run.mode`，固定走 Dask 并行回填 `[start, end]` |

### 1A. 全量运行（`pipeline`）

```bash
python -m quant_engine pipeline -c configs/pipeline/tiny.yaml --dry-run
python -m quant_engine pipeline -c configs/pipeline/tiny.yaml
```

`--dry-run` 返回 `{"command": "pipeline", "action": null, "valid": true, "config": "configs/pipeline/tiny.yaml"}`。正式执行输出：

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

判读：2 个 Barra 组 × 16 日 = `book:FRESH: 32`；Ridge 首日及 warmup 期无合法历史/模型，对应记录为 `UNAVAILABLE`。分别把 `run.mode` 改成 `incremental` 或 `sharded`（并换新 `work_dir`）实跑，三者 `status_counts` 完全一致：

| `run.mode` | 实测 `elapsed_ms`（tiny） | `status_counts` |
|---|---:|---|
| `full` | 135.4 | 完全一致 |
| `incremental` | 188.8 | 完全一致 |
| `sharded`（`pipeline` 忽略 `run.topology`） | 252.4 | 完全一致 |

### 1B. 单日增量更新（`daily`）

```bash
python -m quant_engine daily -c configs/pipeline/tiny.yaml --date 2020-01-10
```

实测输出：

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

判读：`2020-01-10` 位于 `l2_rolling_lam1` 与 `l3_combo` 的 warmup 期间，因此 7 个输出组里 5 组 `FRESH`、2 组 `UNAVAILABLE`。

### 1C. 区间回填（`backfill`）

```bash
python -m quant_engine backfill -c configs/pipeline/tiny.yaml --start 2020-01-02 --end 2020-01-09
```

实测输出：`topology="contiguous"`、`first="2020-01-02"`、`last="2020-01-09"`、`use_days=6`、`workers=4`、`shard_days=3`。注意 `backfill` 返回的 `status_counts` 汇总的是当前 store 内**全部已提交回执**（在先跑过 16 日 `pipeline` 的同一 store 上执行时仍显示全量 16 日计数）。

若要对比 `topology: shuffled`，复制 `configs/pipeline/tiny.yaml` 到新文件，修改 `work_dir`（如 `data/pipeline/tiny_sharded_demo`）、设置 `run.topology: shuffled`，再运行 `backfill`。

### 1D. 产出位置与取用代码

- 长表产出：`data/pipeline/tiny/store/alpha/alpha/<group>/use_day=<YYYY-MM-DD>/commit*.parquet`
- 提交回执：`data/pipeline/tiny/store/alpha/receipts.jsonl`
- Ridge 模型与统计：`data/pipeline/tiny/store/ridge/`
- 运行记录：`data/pipeline/tiny/runs/{pipeline,daily,backfill}-*.json`
- Fallback 审计事件：`data/pipeline/tiny/store/alpha/fallback.jsonl`（与 `receipts.jsonl` 同目录；仅在有新 `FALLBACK` 提交时创建，`scenario: base` 下不出现）

```python
import json
from pathlib import Path
from quant_engine.api import OutputStore

store = OutputStore("data/pipeline/tiny/store/alpha")
# l3_combo 的 9 个 FRESH 日为 2020-01-13..2020-01-24
rec = store.receipt("l3_combo", "2020-01-24", "tiny-base-16d-barra2x3-tiny-ridge")
print(rec.status.value, rec.row_count)   # FRESH 6
print(store.read(rec))                   # shape: (6, 3)

barra_fresh = [r for r in store.receipts("alpha") if r.output_group == "book_0000" and r.status.value == "FRESH"]
print(len(barra_fresh), store.read(barra_fresh[-1]).head(3))   # 16, shape: (3, 5)

latest = sorted(Path("data/pipeline/tiny/runs").glob("daily-*.json"))[-1]
payload = json.loads(latest.read_text())
print(payload["argv"], payload["summary"]["status_counts"])
```

### 1E. Fallback 告警与审计事件

`pipeline`、`daily`、`backfill` 每**新提交**一个整组 alpha `FALLBACK`，就在 stderr 打一行 Loguru `WARNING`，并向 `<work_dir>/store/alpha/fallback.jsonl` 追加一行 JSON；stdout 仍是上面的 JSON 摘要。对同一 store 重放（如重跑 `pipeline`）只在 stderr 打一行 `FALLBACK reuse count=N`（N > 0 时），不追加事件。`scenario: base` 没有回退，因此无告警；把 `scenario` 改为 `timing` 并换新 `work_dir` 即可复现 12 条回退：

```bash
python -m quant_engine pipeline -c <timing.yaml> 2> run.err
grep ' | WARNING | FALLBACK ' run.err | head -3
jq -c '[.output_group,.requested_di,.fallback_reason,.resolved_di]' data/pipeline/timing/store/alpha/fallback.jsonl | head -3
```

`receipts.jsonl` 仍是唯一权威：事件文件可能因崩溃或写入错误缺行，重放不补写。字段判读（`trigger` vs `resolved_di` / `source_file_days` / `model_ref`）、`commit_seq` 关联与完整 `jq` 配方见 [Fallback 可观测性](User-Operations-and-Troubleshooting#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl)。
