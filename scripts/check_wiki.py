#!/usr/bin/env python3
"""Repeatable checker for the LongTable Chinese GitHub Wiki.

Validates CLI commands, internal links and anchors, blob/tree source links,
stale post-cleanup paths, embedded YAML drift, private-info leaks, optional
sandbox execution (tiny + fallback audit + jq recipes), and self-tests.
"""
from __future__ import annotations

import argparse
import json
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections import deque

import yaml
from pathlib import Path

REPO_URL = "https://github.com/phantex94/longtable"
BLOB_PREFIX = f"{REPO_URL}/blob/main/"
WIKI_URL = f"{REPO_URL}/wiki"
FALLBACK_PAGE = "User-Operations-and-Troubleshooting"
FALLBACK_SCENARIO_DIR = "data/pipeline/wiki_timing"
SKIP_ORPHAN = {"Home.md", "_Sidebar.md", "_Footer.md", "Longtable.md"}
CMD_RE = re.compile(r"python3? (?:-m quant_engine(?:\.[\w.]+)?|[\w./-]+\.py)(?:[^`|#\n(]*)")
LINK_RE = re.compile(r"(?<!!)\[[^\]]+\]\(([^)\s]+)\)")
HEADING_RE = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$")
FENCE_RE = re.compile(r"^(```|~~~)")
BLOB_RE = re.compile(r"https://github\.com/phantex94/longtable/(blob|tree)/main/([^#)\s`]+)(?:#L(\d+)(?:-L(\d+))?)?")
FENCED_PATH_RE = re.compile(
    r"(?<![\w./-])((?:configs|quant_engine|alphas|docs|tests|mock|reference|acceptance)/[\w./-]+\.(?:py|yaml|json|md|csv))\b"
)
STALE_PATTERNS = (
    ("config_dir", re.compile(r"(?<![\w./-])config/")),
    ("checks_dir", re.compile(r"(?<![\w./-])checks/")),
    ("references_dir", re.compile(r"(?<![\w./-])references/")),
    ("deleted_file", re.compile(r"START_ASTRA|QA_REPORT|IMPLEMENTATION_PLAN|MANIFEST\.sha256|docs/intent")),
    ("partial_glob", re.compile(r"configs/[\w/]*\w\*")),
)
YAML_SOURCE_RE = re.compile(r"对应 \[`(configs/[\w./-]+\.yaml)`\]")
PATH_REF_RE = re.compile(
    r"`((?:configs|config|quant_engine|alphas|docs|tests|mock|reference|acceptance)/[A-Za-z0-9_./-]+)`"
)
PLACEHOLDERS = {
    "<profile>": "tiny",
    "tiny|dev": "tiny",
    "core|barra|ridge|access": "ridge",
    "core\\|barra\\|ridge\\|access": "ridge",
    "core|barra|ridge": "ridge",
    "residualize|dump": "residualize",
    "fit|infer|run": "fit",
    "full|incremental|sharded": "full",
    "<date>": "2020-01-10",
    "YYYY-MM-DD": "2020-01-10",
}
QUESTION_HEADING_RE = re.compile(r"(?:[?？]|^(?:\d+[.、]\s*)?(?:如何|为什么|怎么|何时|什么|哪些))")
PRIVATE_PATTERNS = (
    ("local_path", re.compile(r"(?:/Users/|/home/|/var/folders/|/tmp/|/private/|C:\\\\|~?/\.herdr)")),
    ("internal_id", re.compile(r"\b(?:LTQE-\d+|work-\d+|work/\d+)\b")),
    ("commit_hash_in_blob", re.compile(r"github\.com/phantex94/longtable/blob/[0-9a-f]{7,40}/")),
    ("secret_token", re.compile(r"\b(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|AKIA[0-9A-Z]{16})\b")),
    ("hex_digest", re.compile(r"\b[0-9a-f]{40,64}\b")),
)


def _strip_fences(text: str) -> str:
    out, in_fence = [], False
    for line in text.splitlines():
        if FENCE_RE.match(line.strip()):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append(line)
    return "\n".join(out)


def _github_slug(heading: str) -> str:
    cleaned = re.sub(r"`([^`]*)`", r"\1", heading)
    cleaned = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", cleaned)
    cleaned = cleaned.strip().lower()
    cleaned = re.sub(r"[^\w\s-]", "", cleaned, flags=re.UNICODE)
    cleaned = re.sub(r"\s+", "-", cleaned)
    return cleaned.strip("-")


def _heading_anchors(md_text: str) -> set[str]:
    anchors: set[str] = set()
    counts: dict[str, int] = {}
    for line in _strip_fences(md_text).splitlines():
        m = HEADING_RE.match(line)
        if not m:
            continue
        base = _github_slug(m.group(1))
        if not base:
            continue
        idx = counts.get(base, 0)
        counts[base] = idx + 1
        anchors.add(base if idx == 0 else f"{base}-{idx}")
    return anchors


def _wiki_pages(wiki_dir: Path) -> dict[str, Path]:
    return {p.stem: p for p in sorted(wiki_dir.glob("*.md"))}


def _fenced_blocks(text: str) -> list[tuple[str, str, int]]:
    """Return (language, body, start line index) for each fenced block."""
    blocks, lines, lang, buf, start = [], text.splitlines(), None, [], 0
    for i, line in enumerate(lines):
        stripped = line.strip()
        if FENCE_RE.match(stripped):
            if lang is None:
                lang, buf, start = stripped[3:].strip(), [], i
            else:
                blocks.append((lang, "\n".join(buf), start))
                lang = None
            continue
        if lang is not None:
            buf.append(line)
    return blocks


def _run_py(python: str, args: list[str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run([python, *args], cwd=cwd, capture_output=True, text=True)


def check_links_and_reachability(wiki_dir: Path, pages: dict[str, Path]) -> list[str]:
    errors: list[str] = []
    anchors_by_page = {name: _heading_anchors(p.read_text(encoding="utf-8")) for name, p in pages.items()}
    graph: dict[str, set[str]] = {name: set() for name in pages}

    for name, path in pages.items():
        if path.name == "Longtable.md":
            continue
        body = re.sub(r"`[^`]*`", "", _strip_fences(path.read_text(encoding="utf-8")))
        for target in LINK_RE.findall(body):
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            if target.startswith("#"):
                anchor = target[1:]
                if anchor not in anchors_by_page[name]:
                    errors.append(f"broken_anchor: {path.name} -> #{anchor}")
                continue
            page_part, _, anchor = target.partition("#")
            page_slug = page_part.removesuffix(".md")
            if page_slug not in pages:
                errors.append(f"broken_link: {path.name} -> {target}")
                continue
            graph[name].add(page_slug)
            if anchor and anchor not in anchors_by_page[page_slug]:
                errors.append(f"broken_anchor: {path.name} -> {page_slug}#{anchor}")

    if "Home" in pages:
        seen = {"Home"}
        q = deque(["Home"])
        while q:
            cur = q.popleft()
            for nxt in graph.get(cur, ()):
                if nxt not in seen:
                    seen.add(nxt)
                    q.append(nxt)
        for name, path in pages.items():
            if path.name not in SKIP_ORPHAN and name not in seen:
                errors.append(f"orphan_page: {path.name} unreachable from Home.md")
    return errors


def check_source_links(wiki_dir: Path, pages: dict[str, Path], repo_dir: Path) -> list[str]:
    errors: list[str] = []
    for name, path in pages.items():
        if path.name == "Longtable.md":
            continue
        text = path.read_text(encoding="utf-8")
        for kind, rel, l1, l2 in BLOB_RE.findall(text):
            target = repo_dir / rel
            if not target.exists():
                errors.append(f"broken_source_link: {path.name} -> {REPO_URL}/{kind}/main/{rel}")
                continue
            if (kind == "blob") != target.is_file():
                want = "blob" if target.is_file() else "tree"
                errors.append(f"source_link_kind: {path.name} -> {kind}/main/{rel} (use {want}/main/)")
            if l1 and target.is_file():
                total = len(target.read_text(encoding="utf-8", errors="ignore").splitlines())
                end_line = int(l2 or l1)
                if int(l1) < 1 or end_line > total or int(l1) > end_line:
                    errors.append(f"bad_source_line: {path.name} -> {rel}#L{l1}" + (f"-L{l2}" if l2 else "") + f" (file has {total} lines)")
        for ref in PATH_REF_RE.findall(_strip_fences(text)):
            cleaned = ref.rstrip(".,;:)")
            if any(ch in cleaned for ch in "*<>|{}?"):
                continue
            if not (repo_dir / cleaned).exists():
                errors.append(f"missing_repo_path: {path.name} -> {cleaned}")
        for _, body, _ in _fenced_blocks(text):
            for ref in FENCED_PATH_RE.findall(body):
                if not (repo_dir / ref).exists():
                    errors.append(f"missing_repo_path_in_code: {path.name} -> {ref}")
    return errors


def check_stale_paths(pages: dict[str, Path]) -> list[str]:
    errors: list[str] = []
    for path in pages.values():
        if path.name == "Longtable.md":
            continue
        text = re.sub(r"https?://\S+", "", path.read_text(encoding="utf-8"))
        for kind, pat in STALE_PATTERNS:
            for m in pat.finditer(text):
                line = text[: m.start()].count("\n") + 1
                errors.append(f"stale_{kind}: {path.name}:{line} -> {m.group(0)}")
    return errors


def check_yaml_blocks(pages: dict[str, Path], repo_dir: Path) -> list[str]:
    """Embedded 'complete YAML' blocks must equal the referenced configs/ file."""
    errors: list[str] = []
    for path in pages.values():
        lines = path.read_text(encoding="utf-8").splitlines()
        for lang, body, start in _fenced_blocks("\n".join(lines)):
            if lang != "yaml":
                continue
            context = "\n".join(lines[max(0, start - 3):start])
            m = YAML_SOURCE_RE.search(context)
            if not m:
                continue
            source = repo_dir / m.group(1)
            if not source.is_file():
                errors.append(f"yaml_source_missing: {path.name} -> {m.group(1)}")
                continue
            if yaml.safe_load(body) != yaml.safe_load(source.read_text(encoding="utf-8")):
                errors.append(f"yaml_drift: {path.name}:{start + 1} differs from {m.group(1)}")
    return errors


def check_privacy(pages: dict[str, Path], extra_files: list[Path]) -> list[str]:
    errors: list[str] = []
    for path in [*pages.values(), *extra_files]:
        if not path.is_file() or path.name == "Longtable.md":
            continue
        text = path.read_text(encoding="utf-8")
        for kind, pat in PRIVATE_PATTERNS:
            for m in pat.finditer(text):
                errors.append(f"privacy_{kind}: {path.name} -> {m.group(0)[:60]}")
    return errors


def _extract_commands(pages: dict[str, Path]) -> list[tuple[str, str]]:
    found = set()
    for path in pages.values():
        if path.name == "Longtable.md":
            continue
        raw_lines = path.read_text(encoding="utf-8").splitlines()
        joined: list[str] = []
        buf = ""
        for line in raw_lines:
            stripped = line.rstrip()
            if stripped.endswith("\\") and not stripped.endswith("\\\\"):
                buf = (buf + " " + stripped[:-1].strip()).strip()
                continue
            if buf:
                joined.append((buf + " " + stripped.strip()).strip())
                buf = ""
            else:
                joined.append(line)
        if buf:
            joined.append(buf)
        for line in joined:
            sub = line
            for k, v in PLACEHOLDERS.items():
                sub = sub.replace(k, v)
            for m in CMD_RE.finditer(sub):
                cmd = re.sub(r"\s*\[[^\]]*\]", "", m.group(0)).strip().rstrip(".,;:)")
                if "<" in cmd:
                    continue
                parts = shlex.split(cmd)
                min_parts = 4 if parts[:2] == ["python", "-m"] and len(parts) > 2 and parts[2] == "quant_engine" else 2
                if parts[-1] == "...":
                    continue
                if len(parts) >= min_parts:
                    found.add((path.name, cmd))
    return sorted(found)


def check_cli_and_registry(pages: dict[str, Path], repo_dir: Path, python: str) -> list[str]:
    errors: list[str] = []
    g_cmd = _run_py(python, ["-m", "quant_engine", "guide", "commands"], repo_dir)
    if g_cmd.returncode != 0:
        return [f"guide_commands_failed: {g_cmd.stderr.strip()[:200]}"]
    cmd_data = json.loads(g_cmd.stdout)
    g_cfg = _run_py(python, ["-m", "quant_engine", "guide", "configs"], repo_dir)
    if g_cfg.returncode != 0:
        return [f"guide_configs_failed: {g_cfg.stderr.strip()[:200]}"]
    cfg_data = json.loads(g_cfg.stdout)

    for doc_name in ("CLI-and-API-Reference", "User-CLI-Operations-Map"):
        doc_path = pages.get(doc_name)
        if doc_path is None:
            continue
        doc_text = doc_path.read_text(encoding="utf-8")
        for row in cmd_data["commands"]:
            name = row["command"]
            actions = row["actions"]
            if actions:
                for act in actions:
                    if f"{name} {act}" not in doc_text and f"`{act}`" not in doc_text:
                        errors.append(f"registry_missing: {doc_path.name} missing `{name} {act}`")
            elif f"`{name}`" not in doc_text:
                errors.append(f"registry_missing: {doc_path.name} missing `{name}`")
    for doc_name in ("CLI-and-API-Reference", "User-YAML-Configs"):
        doc_path = pages.get(doc_name)
        if doc_path is None:
            continue
        doc_text = doc_path.read_text(encoding="utf-8")
        for cfgs in cfg_data["by_command"].values():
            for rel in cfgs:
                if rel not in doc_text:
                    errors.append(f"config_missing: {doc_path.name} missing `{rel}`")

    for where, cmd in _extract_commands(pages):
        argv = shlex.split(cmd)[1:]
        if argv[:2] == ["-m", "quant_engine"]:
            sub = argv[2:]
            dry = sub if "--dry-run" in sub else [*sub, "--dry-run"]
            if sub and sub[0] == "guide":
                dry = sub
            res = _run_py(python, ["-m", "quant_engine", *dry], repo_dir)
            if res.returncode != 0:
                errors.append(f"invalid_cli: {where} -> {cmd} ({res.stderr.strip()[:160]})")
        elif argv[:2] == ["-m", "quant_engine.acceptance"]:
            res = _run_py(python, [*argv, "--help"], repo_dir)
            if res.returncode != 0:
                errors.append(f"invalid_module_cli: {where} -> {cmd}")
        elif argv[0] == "-m":
            mod = argv[1]
            res = _run_py(python, ["-c", f"import importlib.util, sys; sys.exit(0 if importlib.util.find_spec({mod!r}) else 1)"], repo_dir)
            if res.returncode != 0:
                errors.append(f"missing_module: {where} -> {mod}")
        elif argv[0].endswith(".py"):
            if not (repo_dir / argv[0]).is_file():
                errors.append(f"missing_script: {where} -> {argv[0]}")
    return errors


def check_urls(pages: dict[str, Path]) -> list[str]:
    import urllib.request

    errors: list[str] = []
    urls = set()
    for path in pages.values():
        if not path.name.startswith("_"):
            urls.add(f"{WIKI_URL}/{path.stem}")
        if path.name == "Longtable.md":
            continue
        for kind, rel, _, _ in BLOB_RE.findall(path.read_text(encoding="utf-8")):
            urls.add(f"{REPO_URL}/{kind}/main/{rel}")
    for url in sorted(urls):
        req = urllib.request.Request(url, method="GET", headers={"User-Agent": "longtable-wiki-check"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                if resp.status >= 400:
                    errors.append(f"url_status_{resp.status}: {url}")
        except Exception as exc:
            errors.append(f"url_failed: {url} ({exc})")
    return errors


def check_exec_tiny(sandbox_repo: Path, python: str) -> list[str]:
    errors: list[str] = []
    cmds = [
        ["-m", "quant_engine", "guide", "commands"],
        ["-m", "quant_engine", "guide", "configs"],
        ["-m", "quant_engine", "guide", "layers"],
        ["-m", "quant_engine", "guide", "sizing", "--ram-gb", "32"],
        ["-m", "quant_engine", "mock", "-c", "configs/mock/tiny.yaml"],
        ["-m", "quant_engine", "pipeline", "-c", "configs/pipeline/tiny.yaml", "--dry-run"],
        ["-m", "quant_engine", "pipeline", "-c", "configs/pipeline/tiny.yaml"],
        ["-m", "quant_engine", "daily", "-c", "configs/pipeline/tiny.yaml", "--date", "2020-01-10"],
        ["-m", "quant_engine", "backfill", "-c", "configs/pipeline/tiny.yaml", "--start", "2020-01-02", "--end", "2020-01-09"],
        ["-m", "quant_engine", "barra", "residualize", "-c", "configs/barra/tiny.yaml"],
        ["-m", "quant_engine", "barra", "dump", "-c", "configs/barra/tiny.yaml"],
        ["-m", "quant_engine", "ridge", "fit", "-c", "configs/ridge/tiny.yaml"],
        ["-m", "quant_engine", "ridge", "infer", "-c", "configs/ridge/tiny.yaml"],
        ["-m", "quant_engine", "ridge", "run", "-c", "configs/ridge/tiny.yaml"],
        ["-m", "quant_engine", "multivalue", "prepare", "-c", "configs/multivalue/tiny.yaml"],
        ["-m", "quant_engine", "multivalue", "run", "-c", "configs/multivalue/tiny.yaml"],
        ["-m", "quant_engine", "multivalue", "daily", "-c", "configs/multivalue/tiny.yaml", "--date", "2021-01-04"],
        ["-m", "quant_engine", "access", "workload", "-c", "configs/access/workload_tiny.yaml"],
        ["-m", "quant_engine", "sweep", "-c", "configs/sweep/tiny.yaml"],
        ["-m", "quant_engine", "alpha", "check", "-c", "configs/alpha/check_tiny.yaml"],
    ]
    for argv in cmds:
        res = _run_py(python, argv, sandbox_repo)
        if res.returncode != 0:
            errors.append(f"exec_failed: python {' '.join(argv)} ({res.stderr.strip()[:160]})")

    py_check = (
        "import json; from pathlib import Path; "
        "from quant_engine.access import xs_demean; "
        "from quant_engine.api import open_context, project_panel; "
        "from quant_engine.eval.alpha_check import load_config; "
        "cfg = load_config('configs/alpha/check_tiny.yaml'); "
        "ctx = open_context(cfg, cfg.alpha, cfg.start); "
        "close = ctx.read('mkt/ohlcv.close', lookback=20); "
        "pe = ctx.read('mkt/valuation.pe', lookback=20); "
        "prices, _ = ctx.align(close, pe, coverage='intersection'); "
        "assert xs_demean(prices).values.ndim == 3; ctx.close(); "
        "report = json.loads((cfg.work_dir / 'alpha_check.json').read_text()); "
        "days = [r['day'] for r in report['pit']]; "
        "p = project_panel(Path(report['store']) / 'full', cfg.alpha.meta.name, days, [5, 1, 9999], "
        "fields=['sig_03', 'sig_00'], include_masks=True); "
        "assert p.values.shape == (5, 3, 2); "
        "assert not p.present[:, 2].any(); "
        "assert p.absent[:, 2, 0].all()"
    )
    res = _run_py(python, ["-c", py_check], sandbox_repo)
    if res.returncode != 0:
        errors.append(f"exec_python_failed: {res.stderr.strip()[:200]}")
    return errors


def check_exec_fallback(sandbox_repo: Path, python: str, pages: dict[str, Path]) -> list[str]:
    """Run the tiny timing scenario twice, then the documented jq recipes."""
    raw = yaml.safe_load((sandbox_repo / "configs/pipeline/tiny.yaml").read_text(encoding="utf-8"))
    raw.update(scenario="timing", work_dir=FALLBACK_SCENARIO_DIR)
    work_dir = sandbox_repo / FALLBACK_SCENARIO_DIR
    if work_dir.exists():
        shutil.rmtree(work_dir)
    config = sandbox_repo / "data" / "wiki_timing.yaml"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(yaml.safe_dump(raw, sort_keys=False), encoding="utf-8")
    argv = ["-m", "quant_engine", "pipeline", "-c", str(config.relative_to(sandbox_repo))]
    events_path = work_dir / "store" / "alpha" / "fallback.jsonl"

    first = _run_py(python, argv, sandbox_repo)
    if first.returncode != 0 or not events_path.is_file():
        return [f"exec_fallback_failed: {first.stderr.strip()[-200:]}"]
    before = events_path.read_bytes()
    events = len(before.splitlines())
    warnings = first.stderr.count(" | WARNING | FALLBACK ")
    errors: list[str] = []
    if events == 0 or warnings != events:
        errors.append(f"exec_fallback_events: {events} events vs {warnings} stderr warnings")
    second = _run_py(python, argv, sandbox_repo)
    if second.returncode != 0 or f"FALLBACK reuse count={events}" not in second.stderr:
        errors.append(f"exec_fallback_replay: expected 'FALLBACK reuse count={events}' ({second.stderr.strip()[-160:]})")
    if events_path.read_bytes() != before:
        errors.append("exec_fallback_replay: fallback.jsonl changed on replay")

    page = pages.get(FALLBACK_PAGE)
    recipes = [body for lang, body, _ in _fenced_blocks(page.read_text(encoding="utf-8"))
               if lang == "bash" and "jq " in body] if page else []
    if not recipes:
        return [*errors, f"exec_jq_missing: no jq recipe block in {FALLBACK_PAGE}.md"]
    if shutil.which("jq") is None:
        return [*errors, "exec_jq_unavailable: install jq to run the documented recipes"]
    for body in recipes:
        script = f"set -euo pipefail\nwork_dir={shlex.quote(FALLBACK_SCENARIO_DIR)}\n{body}\n"
        res = subprocess.run(["bash", "-c", script], cwd=sandbox_repo, capture_output=True, text=True)
        if res.returncode != 0 or not res.stdout.strip():
            errors.append(f"exec_jq_failed: {body.splitlines()[0][:80]} ({res.stderr.strip()[:160]})")
    return errors


def check_style(pages: dict[str, Path]) -> list[str]:
    errors: list[str] = []
    for path in pages.values():
        if path.name == "Longtable.md":
            continue
        for line in _strip_fences(path.read_text(encoding="utf-8")).splitlines():
            m = HEADING_RE.match(line)
            if m and QUESTION_HEADING_RE.search(m.group(1).strip()):
                errors.append(f"question_heading: {path.name} -> {m.group(1).strip()}")
    return errors


def run_all(wiki_dir: Path, repo_dir: Path, python: str, *, sandbox_repo: Path | None = None,
            do_urls: bool = False) -> list[str]:
    pages = _wiki_pages(wiki_dir)
    if "Home" not in pages:
        return ["missing_home: Home.md not found"]
    errors: list[str] = []
    errors.extend(check_links_and_reachability(wiki_dir, pages))
    errors.extend(check_source_links(wiki_dir, pages, repo_dir))
    errors.extend(check_stale_paths(pages))
    errors.extend(check_yaml_blocks(pages, repo_dir))
    errors.extend(check_style(pages))
    script_file = Path(__file__).resolve()
    extra = [script_file] if script_file.parent.parent == wiki_dir.resolve() else []
    errors.extend(check_privacy(pages, [p for p in extra if p.name != "check_wiki.py"]))
    errors.extend(check_cli_and_registry(pages, repo_dir, python))
    if do_urls:
        errors.extend(check_urls(pages))
    if sandbox_repo is not None:
        errors.extend(check_exec_tiny(sandbox_repo, python))
        errors.extend(check_exec_fallback(sandbox_repo, python, pages))
    return errors


def run_self_test(repo_dir: Path, python: str) -> list[str]:
    failures: list[str] = []
    cases = [
        ("broken_link", "[bad](No-Such-Page)", "broken_link"),
        ("broken_anchor", "[bad](Home#no-such-heading)", "broken_anchor"),
        ("broken_source_link", f"[bad]({BLOB_PREFIX}quant_engine/not_real.py#L99999)", "broken_source_link"),
        ("invalid_cli", "```bash\npython -m quant_engine ghost run -c configs/pipeline/tiny.yaml\n```", "invalid_cli"),
        ("privacy_local_path", "/Users/example/secret", "privacy_local_path"),
        ("privacy_internal_id", "LTQE-999", "privacy_internal_id"),
        ("question_heading", "## 如何排查错误？", "question_heading"),
        ("stale_config_dir", "```yaml\nregistry: config/families\n```", "stale_config_dir"),
        ("stale_checks_dir", "运行 `checks/` 下脚本", "stale_checks_dir"),
        ("source_link_kind", f"[dir]({BLOB_PREFIX}configs)", "source_link_kind"),
        ("missing_repo_path_in_code", "```bash\npython -m pytest -q tests/test_not_real.py\n```", "missing_repo_path_in_code"),
        ("yaml_drift", f"对应 [`configs/mock/tiny.yaml`]({BLOB_PREFIX}configs/mock/tiny.yaml)：\n\n```yaml\ncase: ghost\n```", "yaml_drift"),
        ("privacy_tmp_path", "--out /tmp/lt_acc", "privacy_local_path"),
    ]
    with tempfile.TemporaryDirectory() as tmp:
        for name, snippet, expected_tag in cases:
            wdir = Path(tmp) / name
            wdir.mkdir()
            (wdir / "Home.md").write_text(f"# Home\n\n{snippet}\n", encoding="utf-8")
            (wdir / "_Sidebar.md").write_text("- [Home](Home)\n", encoding="utf-8")
            errs = run_all(wdir, repo_dir, python)
            if not any(e.startswith(expected_tag) for e in errs):
                failures.append(f"self_test_missed_{name}: got {errs}")
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check LongTable Chinese GitHub Wiki.")
    parser.add_argument("--wiki-dir", type=Path, required=True, help="path to Wiki clone")
    parser.add_argument("--repo-dir", type=Path, required=True, help="path to main repo source")
    parser.add_argument("--python", default=sys.executable, help="Python interpreter with quant_engine deps")
    parser.add_argument("--exec-tiny", action="store_true", help="execute tiny CLI and Python examples")
    parser.add_argument("--sandbox-repo", type=Path, default=None, help="isolated copy of main repo for --exec-tiny")
    parser.add_argument("--check-urls", action="store_true", help="HEAD-check GitHub blob/main links")
    parser.add_argument("--self-test", action="store_true", help="verify checker catches injected faults")
    parser.add_argument("--json-report", type=Path, default=None, help="write JSON summary to path")
    args = parser.parse_args(argv)

    wiki_dir = args.wiki_dir.resolve()
    repo_dir = args.repo_dir.resolve()
    if not wiki_dir.is_dir() or not repo_dir.is_dir():
        print("wiki-dir and repo-dir must exist", file=sys.stderr)
        return 2
    if args.exec_tiny:
        if args.sandbox_repo is None or not args.sandbox_repo.is_dir():
            print("--exec-tiny requires an existing --sandbox-repo", file=sys.stderr)
            return 2
        if args.sandbox_repo.resolve() == repo_dir:
            print("--sandbox-repo must be separate from --repo-dir", file=sys.stderr)
            return 2

    errors = run_all(
        wiki_dir,
        repo_dir,
        args.python,
        sandbox_repo=args.sandbox_repo.resolve() if args.exec_tiny else None,
        do_urls=args.check_urls,
    )
    self_test_errors = run_self_test(repo_dir, args.python) if args.self_test else []
    all_errors = [*errors, *self_test_errors]
    summary = {
        "ok": not all_errors,
        "pages": len(_wiki_pages(wiki_dir)),
        "error_count": len(all_errors),
        "errors": all_errors,
    }
    if args.json_report is not None:
        args.json_report.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if not all_errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
