#!/usr/bin/env python3
"""Fail CI on unpinned GitHub Actions, broad permissions, or unverified archives.

This is a small, dependency-free enforcement check for the three rules that
matter most for supply-chain safety in GitHub Actions:

1. Every external ``uses:`` reference must have the form
   ``<owner>/<repo>@<40-character-sha>`` (local ``./`` reusable workflows are
   exempt). A bare SHA is not a valid action reference and is rejected.
2. Every workflow must declare a top-level ``permissions:`` block, and that
   block must not grant any ``write`` scope. Jobs that need write access must
   opt in explicitly with a job-level ``permissions:`` block.
3. Any ``run:`` block that downloads an archive with ``curl`` or ``wget`` and
   extracts it with ``unzip``, ``sudo unzip``, or ``tar`` must verify the
   archive with ``sha256sum -c`` or ``shasum -a 256 -c`` before extraction.

Run from anywhere:

    python scripts/check-workflow-security.py
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

WORKFLOWS_DIR = Path(__file__).resolve().parent.parent / ".github" / "workflows"

USES_RE = re.compile(r"^\s*(?:-\s*)?uses:\s*(\S+)")
PINNED_ACTION_RE = re.compile(
    r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*@[0-9a-f]{40}$"
)
SCOPE_RE = re.compile(r"^\s+([A-Za-z][A-Za-z0-9_-]*):\s*(\S+)")
WRITE_VALUES = {"write", "all"}

RUN_RE = re.compile(r"^(?P<indent>\s*)(?P<dash>-\s*)?(?P<key>run):\s*(?P<value>.*)$")
BLOCK_SCALAR_RE = re.compile(r"^[|>][+-]?\d*(?:\s+#.*)?$")
YAML_KEY_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*:\s*")
DOWNLOAD_RE = re.compile(r"(?:^|[\s;|&(`])(?:curl|wget)(?=\s|$|[;|&)`])")
EXTRACT_RE = re.compile(
    r"(?:^|[\s;|&(`])(?:(?:sudo\s+)?unzip|(?:sudo\s+)?tar)(?=\s|$|[;|&)`])"
)
CHECKSUM_RE = re.compile(
    r"(?:^|[\s;|&(`])(?:sha256sum\s+(?:--?[A-Za-z0-9_-]+\s+)*(?:-c|--check)"
    r"|shasum\s+(?:--?[A-Za-z0-9_-]+\s+)*-a\s*256\s+(?:--?[A-Za-z0-9_-]+\s+)*(?:-c|--check))(?=\s|$|[;|&)`])"
)


def _iter_run_blocks(lines: list[str]) -> list[tuple[int, str]]:
    """Return ``(lineno, script_text)`` pairs for every ``run:`` block."""
    blocks: list[tuple[int, str]] = []
    index = 0
    total = len(lines)
    while index < total:
        match = RUN_RE.match(lines[index])
        if match is None:
            index += 1
            continue

        lineno = index + 1
        parent_indent = len(match.group("indent"))
        has_dash = bool(match.group("dash"))
        key_indent = match.start("key")
        value = match.group("value").strip()

        if BLOCK_SCALAR_RE.match(value):
            body_lines: list[str] = []
            index += 1
            while index < total:
                body_line = lines[index]
                if not body_line.strip():
                    body_lines.append("")
                    index += 1
                    continue
                body_indent = len(body_line) - len(body_line.lstrip())
                if body_indent <= parent_indent:
                    break
                if (
                    has_dash
                    and body_indent == key_indent
                    and YAML_KEY_RE.match(body_line.lstrip())
                ):
                    break
                body_lines.append(body_line)
                index += 1
            blocks.append((lineno, "\n".join(body_lines)))
        else:
            blocks.append((lineno, value))
            index += 1

    return blocks


def check_file(text: str, name: str = "<workflow>") -> list[str]:
    """Return a list of human-readable findings for one workflow file."""
    findings: list[str] = []
    lines = text.splitlines()

    # Rule 1: all external actions must be pinned to a full commit SHA.
    for lineno, line in enumerate(lines, start=1):
        match = USES_RE.match(line)
        if match is None:
            continue
        ref = match.group(1)
        if ref.startswith("./"):
            continue  # local reusable workflow, nothing to pin
        if PINNED_ACTION_RE.fullmatch(ref) is None:
            findings.append(
                f"{name}:{lineno}: action must be "
                f"<owner>/<repo>@<40-character-sha>, got {ref!r}"
            )

    # Rule 2: top-level permissions must exist and be read-only.
    top_level_index = None
    for index, line in enumerate(lines):
        if line.startswith("permissions:"):
            top_level_index = index
            break

    if top_level_index is None:
        findings.append(f"{name}: missing top-level 'permissions:' block")
    else:
        header = lines[top_level_index].split(":", 1)[1].strip().lower()
        if header in WRITE_VALUES | {"write-all"}:
            findings.append(
                f"{name}:{top_level_index + 1}: top-level permissions grant "
                f"'{header}'; use read-only defaults and per-job escalation"
            )

        for offset, line in enumerate(
            lines[top_level_index + 1 :], start=top_level_index + 2
        ):
            if not line.strip():
                continue
            indent = len(line) - len(line.lstrip())
            if indent == 0:
                break  # end of the top-level permissions block
            scope_match = SCOPE_RE.match(line)
            if scope_match is None:
                continue
            scope, value = scope_match.group(1), scope_match.group(2).strip().lower()
            if value in WRITE_VALUES:
                findings.append(
                    f"{name}:{offset}: top-level permission '{scope}: {value}' is "
                    "too broad; move it to the job that needs it"
                )

    # Rule 3: archive downloads in run: blocks must verify SHA-256 before extraction.
    for lineno, script in _iter_run_blocks(lines):
        active_lines = [
            line for line in script.splitlines() if not line.lstrip().startswith("#")
        ]
        active_script = "\n".join(active_lines)
        if DOWNLOAD_RE.search(active_script) is None:
            continue
        extract_match = EXTRACT_RE.search(active_script)
        if extract_match is None:
            continue
        checksum_match = CHECKSUM_RE.search(active_script)
        if checksum_match is None or checksum_match.start() > extract_match.start():
            findings.append(
                f"{name}:{lineno}: run block downloads and extracts an archive "
                "without SHA-256 verification (sha256sum -c or shasum -a 256 -c) "
                "before extraction"
            )

    return findings


def check_directory(directory: Path = WORKFLOWS_DIR) -> list[str]:
    """Check every workflow file in *directory*; return all findings."""
    if not directory.is_dir():
        return [f"{directory}: workflow directory not found"]
    findings: list[str] = []
    for path in sorted(directory.glob("*.y*ml")):
        findings.extend(check_file(path.read_text(encoding="utf-8"), path.name))
    return findings


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    directory = Path(argv[0]) if argv else WORKFLOWS_DIR
    findings = check_directory(directory)
    if findings:
        print("Workflow security check FAILED:", file=sys.stderr)
        for finding in findings:
            print(f"  - {finding}", file=sys.stderr)
        return 1
    print(
        "Workflow security check passed: actions pinned, permissions scoped, "
        "archive downloads verified."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
