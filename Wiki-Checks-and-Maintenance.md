# Wiki 检查工具与维护

独立 Wiki 不在主仓库 `tests/test_docs_cli.py` 扫描范围内，因此随 Wiki 仓库保留 `scripts/check_wiki.py`。只依赖 Python 标准库与已装 `quant_engine` 依赖的解释器，不使用内容哈希。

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
| 主仓库源码链接与路径 | `blob/main/<path>[#L...]` 与反引号路径引用 | 文件不存在、行号越界 |
| CLI 注册表与 YAML 覆盖 | `guide commands` / `guide configs` 与 `CLI-and-API-Reference.md`、`User-CLI-Operations-Map.md`、`User-YAML-Configs.md` | 漏列任意命令/动作（13/24）或 25 份 YAML 中的任意一份 |
| 文档命令 `--dry-run` | 提取所有 `python -m quant_engine ...` 命令逐条校验 | 未知命令、非法参数、缺失模块或脚本 |
| 隐私与禁用模式扫描 | 正则扫描本机路径前缀、内部工单/分支号、Token、长十六进制串及带提交号的 `blob/` 链接 | 命中任一模式 |
| 隔离副本实跑（`--exec-tiny`） | `guide` 四动作、`mock`、`pipeline`、`daily`、`backfill`、`barra residualize/dump`、`ridge fit/infer/run`、`multivalue prepare/run/daily`、`access workload`、`sweep`、`alpha check`、`open_context`、`project_panel` | 任一命令退出非 0 或断言失败 |
| 在线链接检查（`--check-urls`） | 对 `blob/main/` 链接发 HTTP `HEAD` | 状态码 >= 400 或请求异常 |
| 负向自测（`--self-test`） | 在临时目录注入 7 类故障：断链、错锚点、错源码路径/行号、不存在 CLI、本机路径泄露、内部编号泄露、疑问式标题 | 任意一类未按预期报错 |

## 可选参数

- `--python <bin>`：指定装有 `quant_engine` 依赖的 Python（例如隔离 venv 的 `bin/python`）。
- `--json-report <file>`：将完整结果 JSON 写入文件。
- 省略 `--exec-tiny` / `--check-urls` 可在数秒内完成离线静态检查。

## 维护与回退

1. **主仓库 CLI 或配置变更后**：在本地克隆更新对应 Wiki 页面，确保源码链接继续使用 `blob/main/<path>`，不写提交号或本机路径。
2. **提交前必跑**：执行 `check_wiki.py --exec-tiny --sandbox-repo <tmp-copy> --self-test`，确认 `error_count` 为 `0`。
3. **保留占位页**：远端基线包含 `Longtable.md`，维护时不要删除。
4. **回退方式**：禁止 `--force` 强推。单次发布问题用 `git revert --no-edit <commit>` 后普通 `git push origin master` 前向恢复。
