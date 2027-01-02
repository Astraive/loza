#!/usr/bin/env python3
"""Fail CI on unpinned GitHub Actions, broad permissions, unverified archives, or unisolated release jobs.

This is a small, dependency-free enforcement check for supply-chain safety in
GitHub Actions:

1. Every external ``uses:`` reference must have the form
   ``<owner>/<repo>@<40-character-sha>`` (local ``./`` reusable workflows are
   exempt). A bare SHA is not a valid action reference and is rejected.
2. Every workflow must declare a top-level ``permissions:`` block, and that
   block must not grant any ``write`` scope. Jobs that need write access must
   opt in explicitly with a job-level ``permissions:`` block.
3. No job may bind ``secrets.*`` in a job-level ``env:`` block; secrets must
   be scoped to the individual step that uses them.
4. Write-privileged jobs must be isolated from read-only verification:
   - When a workflow defines a ``dry_run`` input, every write-privileged job
     and every caller job forwarding ``secrets:`` must guard against dry runs
     with ``inputs.dry_run != true``.
   - Verification jobs (e.g. ``verify``, ``validate``, ``test``, ``dry-run-*``)
     must not request write permissions.
   - Write-privileged jobs must not mix dependency install, test commands
     (such as ``pip install``, ``bun install``, ``npm install``, ``go test``,
     ``pytest``, ``cargo test``, or ``make proto``), or container image builds
     (``docker/build-push-action``) with write permissions.
5. Any ``docker/login-action`` step must be guarded by ``inputs.dry_run != true``
   at the job or step level.
6. Any ``run:`` block that downloads an archive with ``curl`` or ``wget`` and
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
KEY_VALUE_RE = re.compile(r"^\s*([A-Za-z0-9_-]+):\s*(.*)$")
DRY_RUN_INPUT_RE = re.compile(r"^\s+dry_run:\s*(?:#.*)?$")
DRY_RUN_GUARD_RE = re.compile(
    r"\binputs\.dry_run\s*!=\s*true\b|\binputs\.dry_run\s*==\s*false\b|!\s*inputs\.dry_run\b"
)
SECRETS_EXPR_RE = re.compile(r"\$\{\{[^}]*\bsecrets\.[A-Za-z0-9_]+")
VERIFY_JOB_NAME_RE = re.compile(
    r"^(?:verify|validate|test|lint|dry-run)(?:[-_].*)?$", re.IGNORECASE
)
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

UNSAFE_WRITE_STEP_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bpip(?:3)?\s+install\b"), "pip install"),
    (re.compile(r"\bbun\s+install\b"), "bun install"),
    (re.compile(r"\bnpm\s+(?:install|ci)\b"), "npm install/ci"),
    (re.compile(r"\byarn\s+install\b"), "yarn install"),
    (re.compile(r"\bpnpm\s+install\b"), "pnpm install"),
    (re.compile(r"\bcargo\s+install\b"), "cargo install"),
    (re.compile(r"\bmake\s+proto\b"), "make proto"),
    (re.compile(r"\bgo\s+test\b"), "go test"),
    (re.compile(r"\bpytest\b"), "pytest"),
    (re.compile(r"\bbun\s+(?:run\s+)?test\b"), "bun test"),
    (re.compile(r"\bnpm\s+(?:run\s+)?test\b"), "npm test"),
    (re.compile(r"\bcargo\s+test\b"), "cargo test"),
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


class StepInfo:
    def __init__(self, lineno: int) -> None:
        self.lineno = lineno
        self.name: str | None = None
        self.if_expr: str | None = None
        self.uses: str | None = None
        self.run_lines: list[tuple[int, str]] = []


class JobInfo:
    def __init__(self, job_id: str, lineno: int) -> None:
        self.job_id = job_id
        self.lineno = lineno
        self.if_expr: str | None = None
        self.uses: str | None = None
        self.write_permissions: list[tuple[int, str, str]] = []
        self.env_secrets: list[tuple[int, str]] = []
        self.has_secrets_block = False
        self.secrets_lineno: int | None = None
        self.steps: list[StepInfo] = []


def _strip_inline_comment(value: str) -> str:
    """Remove trailing YAML comments outside quotes."""
    in_single = False
    in_double = False
    for idx, ch in enumerate(value):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or value[idx - 1].isspace():
                return value[:idx].strip()
    return value.strip()


def _is_dry_run_guarded(expr: str | None) -> bool:
    return bool(expr and DRY_RUN_GUARD_RE.search(expr))


def _has_dry_run_input(lines: list[str]) -> bool:
    """Return True if the top-level ``on:`` block declares a ``dry_run:`` input."""
    in_on = False
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        if indent == 0:
            in_on = stripped.startswith("on:")
            continue
        if in_on and DRY_RUN_INPUT_RE.match(line):
            return True
    return False


def _parse_jobs(lines: list[str]) -> list[JobInfo]:
    """Parse job-level blocks under the top-level ``jobs:`` mapping."""
    jobs_start = None
    for idx, line in enumerate(lines):
        if line.startswith("jobs:"):
            jobs_start = idx + 1
            break
    if jobs_start is None:
        return []

    jobs: list[JobInfo] = []
    job_indent: int | None = None
    current_job: JobInfo | None = None
    prop_indent: int | None = None
    section: str | None = None

    step_indent: int | None = None
    current_step: StepInfo | None = None
    in_run_block = False
    run_block_indent: int | None = None

    for idx in range(jobs_start, len(lines)):
        line = lines[idx]
        lineno = idx + 1
        stripped = line.strip()
        if not stripped:
            continue

        indent = len(line) - len(line.lstrip())

        if in_run_block and current_step is not None and run_block_indent is not None:
            if indent > run_block_indent:
                current_step.run_lines.append((lineno, line[run_block_indent:]))
                continue
            in_run_block = False
            run_block_indent = None

        if stripped.startswith("#"):
            continue

        if indent == 0:
            break  # end of top-level jobs: block

        if job_indent is None:
            job_indent = indent

        if indent == job_indent:
            kv = KEY_VALUE_RE.match(line)
            if kv is None:
                continue
            current_job = JobInfo(job_id=kv.group(1), lineno=lineno)
            jobs.append(current_job)
            prop_indent = None
            section = None
            step_indent = None
            current_step = None
            continue

        if current_job is None:
            continue

        if prop_indent is None:
            prop_indent = indent

        if indent == prop_indent:
            kv = KEY_VALUE_RE.match(line)
            if kv is None:
                continue
            key = kv.group(1)
            raw_val = _strip_inline_comment(kv.group(2))
            section = None
            step_indent = None
            current_step = None

            if key == "if":
                current_job.if_expr = raw_val
            elif key == "uses":
                current_job.uses = raw_val
            elif key == "permissions":
                section = "permissions"
                if raw_val.lower() in WRITE_VALUES | {"write-all"}:
                    current_job.write_permissions.append((lineno, "permissions", raw_val.lower()))
            elif key == "env":
                section = "env"
            elif key == "secrets":
                section = "secrets"
                current_job.has_secrets_block = True
                current_job.secrets_lineno = lineno
            elif key == "steps":
                section = "steps"
            continue

        if indent > prop_indent:
            if section == "permissions":
                scope_match = SCOPE_RE.match(line)
                if scope_match is not None:
                    scope, val = scope_match.group(1), _strip_inline_comment(scope_match.group(2)).lower()
                    if val in WRITE_VALUES:
                        current_job.write_permissions.append((lineno, scope, val))
            elif section == "env":
                kv = KEY_VALUE_RE.match(line)
                if kv is not None and SECRETS_EXPR_RE.search(kv.group(2)):
                    current_job.env_secrets.append((lineno, kv.group(1)))
            elif section == "steps":
                if stripped.startswith("- ") or stripped == "-":
                    if step_indent is None:
                        step_indent = indent
                    if indent == step_indent:
                        current_step = StepInfo(lineno=lineno)
                        current_job.steps.append(current_step)
                        remainder = stripped[2:].strip() if stripped.startswith("- ") else ""
                        if remainder:
                            kv = KEY_VALUE_RE.match(remainder)
                            if kv is not None:
                                _apply_step_field(
                                    current_step,
                                    kv.group(1),
                                    kv.group(2),
                                    lineno,
                                    indent + 2,
                                )
                                if kv.group(1) == "run" and _is_block_scalar(kv.group(2)):
                                    in_run_block = True
                                    run_block_indent = indent + 2
                        continue

                if current_step is not None and step_indent is not None and indent > step_indent:
                    # Only inspect direct properties of the step (skip nested with:/env:)
                    if indent == step_indent + 2:
                        kv = KEY_VALUE_RE.match(line)
                        if kv is not None:
                            _apply_step_field(
                                current_step,
                                kv.group(1),
                                kv.group(2),
                                lineno,
                                indent,
                            )
                            if kv.group(1) == "run" and _is_block_scalar(kv.group(2)):
                                in_run_block = True
                                run_block_indent = indent

    return jobs


def _is_block_scalar(raw_val: str) -> bool:
    val = _strip_inline_comment(raw_val)
    return val in {"|", "|-", "|+", ">", ">-", ">+"}


def _apply_step_field(
    step: StepInfo, key: str, raw_val: str, lineno: int, _key_indent: int
) -> None:
    val = _strip_inline_comment(raw_val)
    if key == "name":
        step.name = val
    elif key == "if":
        step.if_expr = val
    elif key == "uses":
        step.uses = val
    elif key == "run" and val and not _is_block_scalar(raw_val):
        step.run_lines.append((lineno, val))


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

    # Rule 6: archive downloads in run: blocks must verify SHA-256 before extraction.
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

    # Rules 3-5: job-level secret scoping, write-job isolation, and registry login guards.
    has_dry_run = _has_dry_run_input(lines)
    for job in _parse_jobs(lines):
        job_guarded = _is_dry_run_guarded(job.if_expr)

        # Rule 3: no secrets bound in job-level env:.
        for env_lineno, env_key in job.env_secrets:
            findings.append(
                f"{name}:{env_lineno}: job '{job.job_id}' binds secret in job-level "
                f"env '{env_key}'; pass secrets only to the step that needs them"
            )

        # Rule 4: write-privileged job isolation and dry_run guard.
        if job.write_permissions:
            if has_dry_run and not job_guarded:
                findings.append(
                    f"{name}:{job.lineno}: write-privileged job '{job.job_id}' must be "
                    "guarded by 'inputs.dry_run != true'"
                )
            if job.uses is None and VERIFY_JOB_NAME_RE.match(job.job_id):
                findings.append(
                    f"{name}:{job.lineno}: verification job '{job.job_id}' must not "
                    "request write permissions"
                )
            for step in job.steps:
                if step.uses and step.uses.split("@", 1)[0] == "docker/build-push-action":
                    findings.append(
                        f"{name}:{step.lineno}: write-privileged job '{job.job_id}' "
                        "runs 'docker/build-push-action'; build container images in a "
                        "read-only verify job and push the verified archive in publish"
                    )
                for run_lineno, run_line in step.run_lines:
                    if run_line.lstrip().startswith("#"):
                        continue
                    for pattern, label in UNSAFE_WRITE_STEP_PATTERNS:
                        if pattern.search(run_line):
                            findings.append(
                                f"{name}:{run_lineno}: write-privileged job '{job.job_id}' "
                                f"runs '{label}'; move dependency install and test steps to "
                                "a read-only verify job"
                            )

        # Rule 4b: caller jobs forwarding secrets must guard against dry_run.
        if has_dry_run and job.has_secrets_block and not job_guarded:
            findings.append(
                f"{name}:{job.secrets_lineno or job.lineno}: job '{job.job_id}' forwards "
                "secrets without an 'inputs.dry_run != true' guard"
            )

        # Rule 5: docker/login-action must be guarded by inputs.dry_run != true.
        for step in job.steps:
            if step.uses and step.uses.startswith("docker/login-action@"):
                if not (job_guarded or _is_dry_run_guarded(step.if_expr)):
                    findings.append(
                        f"{name}:{step.lineno}: docker/login-action in job '{job.job_id}' "
                        "must be guarded by 'inputs.dry_run != true'"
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
