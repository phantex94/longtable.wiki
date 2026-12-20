# LongTable Quant Engine 中文 Wiki

纯 Python 日频长表量化引擎：**每日 Parquet → PIT 与对齐 → Fast Kernel → Dask → Parquet**。
内置 Barra 残差化、滚动与扩展加权 Ridge、TC04 分析师 EPS 多值聚合、`alpha check`、`open_context` 与 `project_panel`；每个新提交的整组 `FALLBACK` 输出 stderr `WARNING` 并写入 `fallback.jsonl` 审计事件。统一入口 `python -m quant_engine` 提供 **13 个一级命令、24 条调用路径** 和 **25 份 YAML 配置**。

## 三条阅读路径

| 角色 | 阅读顺序 | 核心内容 |
|---|---|---|
| **1. Developer** | [架构、四层依赖与数据流](Developer-Architecture) → [核心功能启动链路](Developer-Call-Chains) → [模型扩展、改动入口与测试](Developer-Extending-and-Testing) | 四层包边界、`pipeline` / `daily` / `backfill` / `alpha check` / `ridge fit` / `ridge infer` / `barra` 从 CLI 到函数的调用链与签名、模型扩展与 AST 守卫 |
| **2. User** | [端到端调用场景](User-Quickstart) → [25 份 YAML 配置逐份说明](User-YAML-Configs) → [CLI 全量操作地图](User-CLI-Operations-Map) → [单案例调用、排查与验收](User-Operations-and-Troubleshooting) | 同一个 `configs/pipeline/tiny.yaml` 搭配 `pipeline`/`daily`/`backfill` 与 `run.mode`、逐份 YAML 与字段手册、24 条命令双向反查、全案例完整 demo、Fallback 告警与 `fallback.jsonl` 审计排查 |
| **3. Researcher** | [Ridge 增广 Gram 矩阵与算例](Researcher-Ridge-Gram) → [Dask 并行拓扑与内存调度](Researcher-Dask-Scheduling) → [TC-B1..B6 基准优化与实测](Researcher-TC-B1-B6-Benchmarks) → [编写单/多输出与多值 Alpha](Researcher-Alpha-Guide) → [检查与矩阵投影](Researcher-Check-and-Panel) | 数学公式与算例、并行 halo 放大与单进程拐点、TC-B1..B6 同口径前后实测、Alpha 编写与 `[T, N, C]` 矩阵投影 |

## 参考与检查

- [CLI / 配置 / Python API 对照](CLI-and-API-Reference)：13 个一级命令、24 条调用路径、25 份 YAML 索引与仅 Python 可用接口。
- [Wiki 检查工具与维护](Wiki-Checks-and-Maintenance)：`scripts/check_wiki.py` 参数、覆盖校验、故障注入自测与回退命令。
- 主仓库源码：[`phantex94/longtable`](https://github.com/phantex94/longtable/blob/main/quant_engine/README.md)。
