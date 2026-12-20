# Researcher 4：编写单/多输出与多值 Alpha

每个 Alpha 由一对文件组成：`alphas/<name>.py`（含一个 `quant_engine.access.Alpha` 子类）和 `alphas/<name>.json`（声明层级、输入家族、字段、回看长度和输出名）。所有数据读取必须通过 `ctx` 完成，禁止手工拼路径或绕开访问层做 join。

配套诊断与投影步骤见 [检查与矩阵投影](Researcher-Check-and-Panel)。

## 多输出示例

仓库自带 [`alphas/example_multi_output.py`](https://github.com/phantex94/longtable/blob/main/alphas/example_multi_output.py) 与 [`alphas/example_multi_output.json`](https://github.com/phantex94/longtable/blob/main/alphas/example_multi_output.json)：

```python
import numpy as np
from quant_engine.access import Alpha, xs_demean, xs_zscore

class MultiOutputExample(Alpha):
    def compute(self, ctx) -> None:
        a = ctx.read("example/a.value")
        b = ctx.read("example/b.value")
        fill = ctx.params["fill"]
        a, b = ctx.align(a, b, coverage=ctx.params["coverage"], fill_values=[fill, fill],
                         sample=self.meta.sample_policy)
        total = a + b
        out = np.column_stack([
            total.last()[:, 0],
            xs_demean(total).last()[:, 0],
            xs_zscore(total).last()[:, 0],
        ])
        ctx.emit(total.with_values(out, fields=self.meta.outputs))
```

元数据 JSON：

```json
{
  "name": "example_multi_output",
  "version": "1",
  "level": "L1",
  "outputs": ["sum_raw", "sum_dm", "sum_z"],
  "reads": [
    {"family": "example/a", "fields": ["value"], "lookback": 1},
    {"family": "example/b", "fields": ["value"], "lookback": 1}
  ],
  "anchor": null,
  "sample_policy": "include_filled",
  "params": {"coverage": "union", "fill": 0}
}
```

硬规则：
- 实际 `ctx.read` 范围超过 `reads` 声明（family、field 或 lookback）时直接拒收。
- L2/L3 Alpha 在 `reads` 中声明 `{"alpha": "<upstream>", "fields": [...]}`，用 `ctx.read("<upstream>.<field>")` 读取同 `use_day` 上游输出。
- 生成示例夹具并转为 `AlphaSpec`：

```bash
python mock/tc03.py --example --out data/lt_example
```

```python
from quant_engine.access import FamilyRegistry, load_alpha
spec = load_alpha("alphas/example_multi_output.json").spec(FamilyRegistry.load("data/lt_example/families"))
```

## `ctx.align`：覆盖率、填充与样本政策

`ctx.align(*series, coverage=..., fill_value=... | fill_values=[...], base=k, sample=...)` 不重匹配键，只按声明计算掩码与有效域：

| 参数 | 取值与语义 |
|---|---|
| `coverage` | `intersection`（AND）、`union`（OR）、`left` / `right`（输入数 > 2 时配 `base`）、`anchor`（元数据 `anchor` 指定的族、`symbol_master` 或 ID 列表） |
| `fill_value` / `fill_values` | `None` 保留 `NaN`；标量统一填充；`{field: value}` 按字段填充；多源时按顺序传列表 |
| `sample` | 默认 `observed`（仅原始观测有效）；`include_filled` 将填充值纳入 `effective_valid` |

`AlignedSeries` 掩码字段：
- `key_coverage` `[W, N]`：源分片存在该键。
- `observed_valid`：真实观测且有限。
- `filled`：填充值标记。
- `structural_absent` `[W, N, C]`：无源键（与 `observed_invalid` 的观测空值区分）。
- `domain` 与 `effective_valid = domain & (observed_valid | (filled if include_filled))`。

`ctx.emit` 为每列同时写出 `<output>__filled` 与 `<output>__absent`，下游能区分“上游填过的值”、“上游真缺失”和“上游算出 `NaN`”。

## 视图、截面变换与 `±inf` 消毒

- `series.last()`：返回最新决策行 `values[-1]`（shape `[N, C]`）的只读视图。
- `series.observed()`：将 `effective_valid` 之外的元素遮罩为 `NaN`。
- `series.with_values(values, fields=...)`：用 shape `[N]`、`[N, C]` 或 `[W, N, C]` 的数组构造派生 `AlignedSeries`，保留轴、域与来源掩码（按 `np.isfinite` 更新有效位）。
- `xs_demean`、`xs_rank`、`xs_zscore`：既是 `AlignedSeries` 方法也从 `quant_engine.access` 导出，仅在 `effective_valid` 有限单元上计算。
- 计算侧 `±inf` 自动消毒为 `NaN`，回执记录 `diagnostics["inf_sanitized"]` 和 `diagnostics["inf_sanitized_total"]`，同组健康列保持 `FRESH`。上游原始分片中的 `±inf` 直接触发 `QUARANTINED`。

## Data Family JSON 核心字段

配置文件位于 `configs/families/<group>/<name>.json`（对应家族名 `<group>/<name>`），完整规范见 [`quant_engine/access/README.md`](https://github.com/phantex94/longtable/blob/main/quant_engine/access/README.md)：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `di_index`、`ii_index`、`di_shift_back_days` | 必填 | 时间列、标的列、相对 `data_day` 额外回移交易日数 |
| `grain` | `full_snapshot` | 支持 `sparse_event`（向后 as-of）和 `multi_value`（多记录） |
| `instrument_mapping` | `symbol_master` | 经 `symbol_master.json` 映射至 `instrument_id`；`identity` 表示列本身为整数 ID |
| `key`、`tie_breaker` | `[di_index, ii_index]`、无 | 按完整键查重并拒收；更宽键按 `tie_breaker` 选最新 |
| `known_at` | `available_time` | 行级可见时间，晚于 `cutoff(DI)` 的行被剔除 |
| `asof_tolerance_sessions` | 无 | 稀疏源最大结转交易日数 |

## 多值家族与 TC04 聚合（`ctx.read_multi`）

`grain: multi_value`（如 [`configs/families/analyst/eps.json`](https://github.com/phantex94/longtable/blob/main/configs/families/analyst/eps.json)）保存每标的每日 0..N 条记录：
- 必须用 `ctx.read_multi("analyst/eps", fields, view="asof"|"history", staleness_days=...)`（`ctx.read` 会拒绝多值族）。
- `asof` 按 `(instrument, record_key)` 保留截止时间前可见的最新 revision，剔除事件日超过 `staleness_days`（默认 90 天）的记录。
- `MultiSeries` 提供 `.where_key(col, v)`、`.count()`、`.mean()`、`.median()`、`.dispersion()`、`.latest()`、`.apply(fn)` 聚合为标量 `AlignedSeries`。`count()` 覆盖全轴（0 为有效观测）。
- `ctx.emit_segments(series)` 按 `(instrument_id, segment_pos)` 提交分段块，下游再用 `ctx.read_multi("<alpha>.<field>")` 读取。

内置 TC04 案例命令（说明见 [`quant_engine/operators/multivalue/README.md`](https://github.com/phantex94/longtable/blob/main/quant_engine/operators/multivalue/README.md)）：

```bash
python -m quant_engine multivalue prepare -c configs/multivalue/tiny.yaml
python -m quant_engine multivalue run -c configs/multivalue/tiny.yaml
python -m quant_engine multivalue daily -c configs/multivalue/tiny.yaml --date 2021-01-04
```
