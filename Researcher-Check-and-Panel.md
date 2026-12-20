# Researcher 5：检查与矩阵投影

标准研究检查与取数链路：

```text
alpha check (CLI) → open_context (PIT 窗口) → project_panel ([T, N, C] 矩阵 + 掩码)
```

本页全部输出取自 [`configs/alpha/check_tiny.yaml`](https://github.com/phantex94/longtable/blob/main/configs/alpha/check_tiny.yaml) 的真实执行。

## 1. `alpha check` 体检报告

```bash
python -m quant_engine alpha check -c configs/alpha/check_tiny.yaml --dry-run
python -m quant_engine alpha check -c configs/alpha/check_tiny.yaml
```

该命令分别运行 `full`（预加载日期块）、`incremental`（每日新建引擎）和 `independent`（每组独立读取），写入 `data/alpha/check_tiny/alpha_check.json`，终端输出：

```text
Alpha check  check_signals v1  2023-02-13 .. 2023-02-17  FRESH=5
PIT  fixture  cutoff 2023-02-13T08:30:00+08:00 .. 2023-02-17T08:30:00+08:00  130 manifest versions  28 late rows dropped
  mkt/ohlcv  W=20  close, open, volume
  mkt/microstructure  W=20  spread, imbalance, signed_vol, trade_vol
  mkt/valuation  W=20  pe, pb, mkt_cap
  fund/events  W=20  eps, rev_growth
  alt/sentiment  W=20  sentiment, buzz
full vs incremental  max_abs_diff=0  min Spearman Rank IC=1.000000  semantic=True  parity=True  bitwise=True
shared day vs independent  max_abs_diff=0  min Spearman Rank IC=1.000000  semantic=True  parity=True  bitwise=True
Field            cover% observed% filled% absent%    NaN% inf_sanitized  |z|>5%    lag-1
sig_00           100.00     90.44    3.20    2.86    6.36             0    0.00     0.08
sig_01           100.00     90.44    3.20    2.86    6.36             0    1.28     0.17
sig_02           100.00     90.44    3.20    2.86    6.36             0    1.78     0.74
sig_03           100.00     90.44    3.20    2.86    6.36             0    0.00     0.79
sig_08           100.00     90.44    3.20    2.86    6.36             0    0.05     0.94
sig_09           100.00     87.03    1.84    2.86   11.14             3    0.00     0.02
Daily mean ms  read=15.56  layout/map=2.94  gather=1.68  align=0.19  kernel=0.34  write/commit=1.06
Shared views 50  read-only=True
```

关键指标语义（源码见 [`quant_engine/eval/alpha_check.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/eval/alpha_check.py)）：
- **PIT**：检查 130 个清单版本，剔除 28 条 `available_time > cutoff` 的晚到行。
- **一致性**：分开报告研究容差 `parity` 与严格逐位 `bitwise`。任一目标日非 `FRESH`、任一 `parity` 为假或共享视图非只读时退出码为 `1`。
- **质量**：`cover%` = 输出行数 / PIT 轴行数；`observed%` / `filled%` / `absent%` / `NaN%` 均以输出行数为分母。`sig_09` 的 3 个计算 `±inf` 已消毒为 `NaN`（`inf_sanitized=3`，`NaN%` 相应升至 `11.14`），其余 9 列保持正常。
- **`raw_budget_mb`**：按 2 个日面板窗口、掩码、原始字段与解码键估算，超预算只提示、不改写配置。

## 2. `open_context` 交互式 PIT 窗口

打开 `2023-02-13` 的实时 PIT 上下文，对齐 `close` 与 `pe` 并做截面去均值：

```python
from quant_engine.access import xs_demean
from quant_engine.api import open_context
from quant_engine.eval.alpha_check import load_config

cfg = load_config("configs/alpha/check_tiny.yaml")
with open_context(cfg, cfg.alpha, cfg.start) as ctx:
    close = ctx.read("mkt/ohlcv.close", lookback=20)
    pe = ctx.read("mkt/valuation.pe", lookback=20)
    prices, ratios = ctx.align(close, pe, coverage="intersection")
    print("close:", close.values.shape, "pe:", pe.values.shape)
    print("aligned demean:", xs_demean(prices).values.shape)
```

实测输出：

```text
close: (20, 465, 1) pe: (20, 465, 1)
aligned demean: (20, 465, 1)
```

接口契约（[`quant_engine/access/interactive.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/access/interactive.py)）：
- 支持直接传 fixture 目录与 Alpha JSON 路径：`open_context(fixture_dir, "alphas/my_alpha.json", "2023-02-13")`。
- 非 `with` 调用结束时必须执行 `ctx.close()` 释放缓存。
- L2/L3 上下文要求 `cfg.store` 指向同 `use_day` 已提交的 `FRESH` 上游 store。

## 3. `project_panel` 输出 `[T, N, C]` 矩阵与掩码

读取第 1 步生成的 `alpha_check.json`，投影 5 个交易日、3 个标的（含不存在的 `9999`）和 2 个字段：

```python
import json
from pathlib import Path
from quant_engine.api import project_panel
from quant_engine.eval.alpha_check import load_config

cfg = load_config("configs/alpha/check_tiny.yaml")
report = json.loads((cfg.work_dir / "alpha_check.json").read_text())
store = Path(report["store"]) / "full"
days = [row["day"] for row in report["pit"]]

panel = project_panel(
    store,
    cfg.alpha.meta.name,
    days,
    [5, 1, 9999],
    fields=["sig_03", "sig_00"],
    include_masks=True,
)
print("days:", days)
print("values.shape:", panel.values.shape)
print("present.sum():", int(panel.present.sum()))
print("present[:, 2] (id 9999):", panel.present[:, 2].tolist())
print("absent[:, 2, 0]:", panel.absent[:, 2, 0].tolist())
print("filled.sum():", int(panel.filled.sum()))
```

实测输出：

```text
days: ['2023-02-13', '2023-02-14', '2023-02-15', '2023-02-16', '2023-02-17']
values.shape: (5, 3, 2)
present.sum(): 10
present[:, 2] (id 9999): [False, False, False, False, False]
absent[:, 2, 0]: [True, True, True, True, True]
filled.sum(): 0
```

投影语义与选项（[`quant_engine/projection.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/projection.py)）：
- 标的 `5`、`1` 在 5 天内全部存在（`2 × 5 = 10`）；不存在的 `9999` 全为 `NaN`、`present=False`、`absent=True`。
- 严格保留调用者 `tickers` 顺序（含重复 ID）；未来上市标的不会通过投影进入历史截面。
- 只读取已提交 `FRESH` 标量输出；多值分组（含 `segment_pos`）须先聚合为标量再投影，否则抛 `ValueError`。
- `include_masks=True` 返回 `ProjectedPanel`（`values`、`days`、`tickers`、`fields`、`present[T, N]`、`filled[T, N, C]`、`absent[T, N, C]`）。
- `dtype=np.float32` 降内存；`mmap_path` 写入新建 memory-mapped 文件；单字段传 `squeeze=True` 去掉最后一维；多快照共存时须显式传 `snapshot=...`。
