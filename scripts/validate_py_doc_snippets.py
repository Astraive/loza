#!/usr/bin/env python3
"""Validate Python code blocks in Python SDK Markdown documentation offline.

Extracts fenced ``python`` code blocks from ``sdks/py/README.md`` and
``sdks/py/docs/*.md``, syntax-checks every block with ``ast.parse``, and
executes every runnable block offline against ``sdks/py/src`` with no
third-party dependencies.

Harness convention (HTML comment immediately preceding a fenced code block):

- ``<!-- loza-doc: skip reason="..." -->``
    Explicitly skip execution for blocks that require optional third-party
    libraries (e.g., Flask, Django, FastAPI, Loguru, structlog), a live
    collector endpoint, or illustrative non-standalone placeholders.
    A non-empty ``reason`` is mandatory, and the block is still AST
    syntax-checked.
- ``<!-- loza-doc: skip reason="..." syntax="async-fragment" -->``
    Same as ``skip``, but wraps the block in ``async def _doc_snippet():``
    before AST syntax checking so illustrative top-level ``await`` snippets
    are still syntax-checked.
- ``<!-- loza-doc: harness="loza-exports" -->``
    Pre-populates the execution namespace with public symbols exported by
    ``loza`` for fragment blocks on pages that assume earlier
    ``from loza import ...`` statements.

Exit status is 0 when all blocks pass, 1 otherwise. No third-party deps.
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import io
import json
import os
import re
import sys
import tempfile
import textwrap
import time
import traceback
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent

_FENCE_RE = re.compile(
    r"(?:^<!--\s*loza-doc:\s*(?P<directive>[^>]+?)\s*-->[ \t]*\n)?"
    r"^```python(?P<info>[^\n]*)\n(?P<code>.*?)^```[ \t]*$",
    re.MULTILINE | re.DOTALL,
)
_KV_RE = re.compile(r'(\w+)="([^"]*)"')
_VALID_HARNESS_MODES = {"default", "loza-exports"}
_VALID_SYNTAX_MODES = {"module", "async-fragment"}


@dataclass(frozen=True)
class SnippetBlock:
    path: Path
    line: int
    index: int
    code: str
    skip: bool = False
    reason: str = ""
    harness: str = "default"
    syntax: str = "module"
    directive_error: str = ""


def parse_directive(raw: str | None) -> tuple[bool, str, str, str, str]:
    """Parse a ``loza-doc`` directive comment.

    Returns ``(skip, reason, harness, syntax, error_message)``.
    """
    if not raw:
        return False, "", "default", "module", ""

    text = raw.strip()
    skip = False
    if text == "skip" or text.startswith("skip "):
        skip = True
        text = text[4:].strip()

    attrs: dict[str, str] = {}
    pos = 0
    for match in _KV_RE.finditer(text):
        between = text[pos : match.start()].strip()
        if between:
            return (
                skip,
                "",
                "default",
                "module",
                f"unexpected token in loza-doc directive: {between!r}",
            )
        attrs[match.group(1)] = match.group(2)
        pos = match.end()
    trailing = text[pos:].strip()
    if trailing:
        return (
            skip,
            "",
            "default",
            "module",
            f"unexpected trailing token in loza-doc directive: {trailing!r}",
        )

    allowed_keys = {"reason", "harness", "syntax"}
    unknown = set(attrs) - allowed_keys
    if unknown:
        return (
            skip,
            "",
            "default",
            "module",
            f"unknown loza-doc directive key(s): {sorted(unknown)}",
        )

    reason = attrs.get("reason", "").strip()
    harness = attrs.get("harness", "default").strip() or "default"
    syntax = attrs.get("syntax", "module").strip() or "module"

    if skip and not reason:
        return (
            True,
            "",
            harness,
            syntax,
            'skip directive requires a non-empty reason="..."',
        )
    if not skip and reason:
        return (
            False,
            reason,
            harness,
            syntax,
            'reason="..." is only valid with skip directive',
        )
    if harness not in _VALID_HARNESS_MODES:
        return skip, reason, harness, syntax, f"unsupported harness={harness!r}"
    if syntax not in _VALID_SYNTAX_MODES:
        return skip, reason, harness, syntax, f"unsupported syntax={syntax!r}"

    return skip, reason, harness, syntax, ""


def discover_markdown_files(root: Path) -> list[Path]:
    """Return sorted list of Python SDK markdown files to validate."""
    files: list[Path] = []
    readme = root / "sdks" / "py" / "README.md"
    if readme.is_file():
        files.append(readme)
    docs_dir = root / "sdks" / "py" / "docs"
    if docs_dir.is_dir():
        files.extend(sorted(docs_dir.glob("*.md")))
    return files


def extract_snippets(path: Path) -> list[SnippetBlock]:
    """Extract all fenced ``python`` code blocks from a markdown file."""
    text = path.read_text(encoding="utf-8")
    blocks: list[SnippetBlock] = []
    for idx, match in enumerate(_FENCE_RE.finditer(text), start=1):
        fence_start = text.find("```python", match.start(), match.end())
        line = text[:fence_start].count("\n") + 1
        skip, reason, harness, syntax, directive_error = parse_directive(
            match.group("directive")
        )
        blocks.append(
            SnippetBlock(
                path=path,
                line=line,
                index=idx,
                code=match.group("code"),
                skip=skip,
                reason=reason,
                harness=harness,
                syntax=syntax,
                directive_error=directive_error,
            )
        )
    return blocks


def check_syntax(block: SnippetBlock, label: str) -> str | None:
    """Validate Python syntax for a block using ``ast.parse``."""
    source = block.code
    if block.syntax == "async-fragment":
        source = "async def _doc_snippet():\n" + textwrap.indent(source, "    ")
    try:
        ast.parse(source, filename=label)
    except SyntaxError as exc:
        return f"{label}: SyntaxError: {exc}"
    return None


class _StubVault:
    def fetch(self, key: str) -> str:
        return f"doc-test-secret-{key}"


def _build_namespace(loza_mod: Any, block: SnippetBlock) -> dict[str, Any]:
    """Construct an isolated execution namespace with minimal doc placeholders."""
    ctx = loza_mod.start_event(loza_mod.Params(event="doc.example"))
    params = loza_mod.Params(event="doc.example")

    def some_function(logger: Any) -> None:
        ev_ctx = logger.start_event(loza_mod.Params(event="checkout.request"))
        logger.enrich(
            ev_ctx,
            loza_mod.UserID("u_123"),
            loza_mod.String("password", "doc-test-secret"),
        )
        logger.checkpoint(ev_ctx, "payment_started")
        logger.finish(ev_ctx, "success")
        logger.emit(ev_ctx)

    def process() -> None:
        return None

    def process_payment(*_args: Any, **_kwargs: Any) -> dict[str, str]:
        return {"provider": "stripe", "status": "ok"}

    ns: dict[str, Any] = {
        "__name__": "__doc_snippet__",
        "__file__": str(block.path),
        "loza": loza_mod,
        "os": os,
        "json": json,
        "time": time,
        "traceback": traceback,
        "timedelta": timedelta,
        "ctx": ctx,
        "params": params,
        "email": "alice@example.com",
        "ssn": "123-45-6789",
        "card_no": "4111222233334444",
        "some_function": some_function,
        "process": process,
        "process_payment": process_payment,
        "vault": _StubVault(),
    }

    if block.harness == "loza-exports":
        for name in dir(loza_mod):
            if not name.startswith("_") and name not in ns:
                ns[name] = getattr(loza_mod, name)

    return ns


def execute_snippet(
    block: SnippetBlock, label: str, loza_mod: Any, reset_for_test: Any
) -> str | None:
    """Execute a single non-skipped snippet block in an isolated environment."""
    saved_cwd = os.getcwd()
    saved_env = os.environ.copy()
    saved_sys_path = list(sys.path)

    try:
        os.environ.setdefault("LOZA_API_KEY", "lz_local_dev_doc_test")
        os.environ.pop("LOZA_COLLECTOR_URL", None)

        reset_for_test()
        loza_mod.configure(loza_mod.test("doc-test").with_sink(loza_mod.MemorySink()))

        with tempfile.TemporaryDirectory(prefix="loza-doc-snippet-") as tmpdir:
            os.makedirs(os.path.join(tmpdir, "logs"), exist_ok=True)
            os.chdir(tmpdir)
            ns = _build_namespace(loza_mod, block)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                exec(compile(block.code, label, "exec"), ns)  # noqa: S102
    except Exception as exc:  # noqa: BLE001
        return f"{label}: {type(exc).__name__}: {exc}"
    finally:
        os.chdir(saved_cwd)
        os.environ.clear()
        os.environ.update(saved_env)
        sys.path[:] = saved_sys_path
        with contextlib.suppress(Exception):
            reset_for_test()

    return None


def validate_docs(
    root: Path, *, files: list[Path] | None = None, verbose: bool = False
) -> tuple[list[str], int, int]:
    """Validate all Python markdown snippets under ``root``.

    Returns ``(errors, executed_count, skipped_count)``.
    """
    sdk_src = str(root / "sdks" / "py" / "src")
    if sdk_src not in sys.path:
        sys.path.insert(0, sdk_src)

    import loza
    from loza.testkit.helpers import reset_for_test

    target_files = files if files is not None else discover_markdown_files(root)
    if not target_files:
        return ["no Python SDK markdown files found under sdks/py/"], 0, 0

    errors: list[str] = []
    executed = 0
    skipped = 0

    for md_file in target_files:
        try:
            rel = md_file.relative_to(root)
        except ValueError:
            rel = md_file

        for block in extract_snippets(md_file):
            label = f"{rel}:L{block.line} (#{block.index})"
            if block.directive_error:
                errors.append(f"{label}: invalid directive: {block.directive_error}")
                continue

            syntax_err = check_syntax(block, label)
            if syntax_err:
                errors.append(syntax_err)
                continue

            if block.skip:
                skipped += 1
                if verbose:
                    print(f"SKIP: {label} ({block.reason})")
                continue

            exec_err = execute_snippet(block, label, loza, reset_for_test)
            if exec_err:
                errors.append(exec_err)
            else:
                executed += 1
                if verbose:
                    print(f"OK: {label}")

    return errors, executed, skipped


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="repository root (default: parent of this script's directory)",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="print every executed and skipped snippet",
    )
    args = parser.parse_args(argv)

    errors, executed, skipped = validate_docs(args.root.resolve(), verbose=args.verbose)
    if errors:
        print(
            f"FAIL: Python doc snippet validation ({len(errors)} error(s), {executed} executed, {skipped} skipped)"
        )
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        f"OK: Python doc snippet validation passed ({executed} executed, {skipped} skipped with syntax check)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
