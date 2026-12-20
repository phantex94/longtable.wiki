# Wiki 检查工具与维护

独立 Wiki 不在主仓库 `tests/test_docs_cli.py` 扫描范围内，因此随 Wiki 仓库保留 `scripts/check_wiki.py`。需用装有 `requirements-dev.txt` 的解释器运行（用到 PyYAML 与 `quant_engine`）；`--exec-tiny` 另需 `bash` 与 `jq`。不使用内容哈希。

## 一条命令复跑全部检查

先准备一份主仓库源码路径（`--repo-dir`，只读），若要实跑 `tiny` 和 Python 示例，再准备一份单独的临时副本（`--sandbox-repo`）：

```bash
python scripts/check_wiki.py \
  --wiki-dir <path-to-wiki-clone> \
  --repo-dir <path-to-longtable-source> \
  --exec-tiny --sandbox-repo <path-to-isolated-repo-copy> \
  --check-urls \
  --self-test
```

退出码：`0` 全部通过；`1` 发现断链、锚点错误、命令偏差、隐私泄露或示例失败；`2` 参数或目录前置条件不满足。

## 检查项

| 检查项 | 覆盖内容 | 触发失败条件 |
|---|---|---|
| 站内链接与可达性 | 全部 `.md` 内部 `[text](Slug)`、`#anchor` 与 `_Sidebar.md` | 目标页不存在、标题 slug 锚点失效、存在从 `Home.md` 不可达的孤儿页 |
| 主仓库源码链接与路径 | `blob/main/<file>[#L...]`、`tree/main/<dir>`、反引号路径与代码块内的仓库文件路径（如 `pytest` 目标） | 文件不存在、行号越界、目录用了 `blob/` 或文件用了 `tree/` |
| 整理后布局残留 | 全文（含代码块）扫描已合并的旧配置目录（不带 `s`）、已并入 `tests/` 的旧检查目录、未加 `docs/archive/` 前缀的参考目录、已删除的 DevKit 文件名，以及 `configs/` 下带文件名前缀的通配路径 | 命中任一模式 |
| 内嵌 YAML 一致性 | 紧跟“对应 [`configs/….yaml`]”的 `yaml` 代码块 | 解析后与主仓库同名文件不相等 |
| CLI 注册表与 YAML 覆盖 | `guide commands` / `guide configs` 与 `CLI-and-API-Reference.md`、`User-CLI-Operations-Map.md`、`User-YAML-Configs.md` | 漏列任意命令/动作（13/24）或 25 份 YAML 中的任意一份 |
| 文档命令 `--dry-run` | 提取所有 `python -m quant_engine ...` 命令逐条校验 | 未知命令、非法参数、缺失模块或脚本 |
| 隐私与禁用模式扫描 | 正则扫描本机路径前缀（含系统临时目录）、内部工单/分支号、Token、长十六进制串及带提交号的 `blob/` 链接 | 命中任一模式 |
| 隔离副本实跑（`--exec-tiny`） | `guide` 四动作、`mock`、`pipeline`、`daily`、`backfill`、`barra residualize/dump`、`ridge fit/infer/run`、`multivalue prepare/run/daily`、`access workload`、`sweep`、`alpha check`、`open_context`、`project_panel` | 任一命令退出非 0 或断言失败 |
| Fallback 审计实跑（`--exec-tiny`） | 在隔离副本以 `scenario: timing` 连跑两次 `pipeline`，再执行 [Fallback 可观测性](User-Operations-and-Troubleshooting#场景-8fallback-可观测性stderr-warning-与-fallbackjsonl) 中的 `jq` 配方 | 无事件、stderr `WARNING` 行数与 `fallback.jsonl` 行数不等、重放未打印 `FALLBACK reuse count=N` 或改动了事件文件、任一 `jq` 配方失败或无输出 |
| 在线链接检查（`--check-urls`） | 匿名 HTTP `GET` 全部公开 Wiki 页面（`/wiki/<Slug>`）与全部 `blob/main/`、`tree/main/` 链接 | 状态码 >= 400 或请求异常 |
| 负向自测（`--self-test`） | 在临时目录注入 14 类故障：断链、错锚点、错源码路径/行号、不存在 CLI、本机路径泄露、内部编号泄露、疑问式标题、旧配置目录路径、旧检查目录路径、目录用 `blob/` 链接、代码块内不存在的测试文件、内嵌 YAML 漂移、系统临时目录路径 | 任意一类未按预期报错 |

## 可选参数

- `--python <bin>`：指定装有 `quant_engine` 依赖的 Python（例如隔离 venv 的 `bin/python`）。
- `--json-report <file>`：将完整结果 JSON 写入文件。
- 省略 `--exec-tiny` / `--check-urls` 可在数秒内完成离线静态检查。

## 维护与回退

1. **主仓库 CLI 或配置变更后**：在本地克隆更新对应 Wiki 页面，确保源码链接继续使用 `blob/main/<path>`，不写提交号或本机路径。
2. **提交前必跑**：执行 `check_wiki.py --exec-tiny --sandbox-repo <tmp-copy> --check-urls --self-test`，确认 `error_count` 为 `0`；推送后再跑一次 `--check-urls` 确认公开页面全部 HTTP 200。
3. **保留占位页**：远端基线包含 `Longtable.md`，维护时不要删除。
4. **回退方式**：禁止 `--force` 强推。单次发布问题用 `git revert --no-edit <commit>` 后普通 `git push origin master` 前向恢复。
