#!/usr/bin/env python3
"""Check documentation for version drift and required historical banners.

The check has two parts:

1. Every report listed in ``HISTORICAL_DOCS`` must carry a
   ``Status: HISTORICAL`` banner so readers cannot mistake stale CRITICAL/BLOCK
   findings for current risk.
2. Docs that make a claim about the current release (``CURRENT_FACING_DOCS``)
   must not advertise a version older than the top entry in ``CHANGELOG.md``.

Historical reports, migration guides and release notes intentionally mention
old versions, so they are deliberately excluded from the claim scan.

Exit status is 0 when all checks pass, 1 otherwise. No third-party deps.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

HISTORICAL_MARKER = "Status: HISTORICAL"

HISTORICAL_DOCS = (
    "docs/api-security-v0.2.4.md",
    "docs/code-review-final-v0.2.4.md",
    "docs/regression-report.md",
    "docs/benchmark-report.md",
    "docs/audit-v0.2.4-variable-manager-report.md",
)

CURRENT_FACING_DOCS = (
    "README.md",
    "docs/security.md",
)

SKILLS_GLOB = "skills/**/*.md"

CHANGELOG_VERSION_RE = re.compile(r"^##\s*\[(?P<version>\d+\.\d+\.\d+)\]", re.MULTILINE)

# A shields.io version badge (version-vX.Y.Z) or an explicit, machine-readable
# declaration (<!-- current-release: X.Y.Z -->) is treated as a current-version claim.
VERSION_CLAIM_PATTERNS = (
    re.compile(r"version-v(?P<version>\d+\.\d+\.\d+)"),
    re.compile(
        r"<!--\s*current-release:\s*v?(?P<version>\d+\.\d+\.\d+)\s*-->",
        re.IGNORECASE,
    ),
)

FENCE_OPEN_RE = re.compile(r"^(?P<fence>`{3,}|~{3,})\s*(?P<lang>[^\s`~]*)\s*$")
LOZA_QUERY_CMD_RE = re.compile(r"(?:^|[;&|]\s*|\s)loza\s+query(?:\s|$)")
ENGINE_FLAG_RE = re.compile(r"(?:^|\s)--?engine(?:=|\s|$)")
RAW_SQL_FLAG_RE = re.compile(r"(?:^|\s)--?raw-sql(?:=|\s|$)")
INLINE_CODE_RE = re.compile(r"`([^`]+)`")


def discover_skill_docs(root: Path) -> tuple[str, ...]:
    """Return sorted repo-relative POSIX paths for all markdown files under ``skills/``."""
    return tuple(
        sorted(
            path.relative_to(root).as_posix()
            for path in root.glob(SKILLS_GLOB)
            if path.is_file()
        )
    )


def current_facing_docs(root: Path) -> tuple[str, ...]:
    """Return all current-facing docs, including ``skills/**/*.md``."""
    return CURRENT_FACING_DOCS + discover_skill_docs(root)


def parse_version(version: str) -> tuple[int, int, int]:
    """Return a comparable tuple for a dotted numeric version string."""
    return tuple(int(part) for part in version.split("."))  # type: ignore[return-value]


def current_version(changelog_text: str) -> str:
    """Extract the newest release version from CHANGELOG.md."""
    match = CHANGELOG_VERSION_RE.search(changelog_text)
    if match is None:
        raise ValueError("could not find a '## [X.Y.Z]' release heading in CHANGELOG.md")
    return match.group("version")


def check_historical_banners(root: Path, docs: tuple[str, ...] = HISTORICAL_DOCS) -> list[str]:
    """Return one error per historical report missing its banner."""
    errors: list[str] = []
    for rel in docs:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: historical report is missing")
            continue
        if HISTORICAL_MARKER not in path.read_text(encoding="utf-8"):
            errors.append(f"{rel}: missing required '{HISTORICAL_MARKER}' banner")
    return errors


def check_version_claims(
    root: Path,
    version: str,
    docs: tuple[str, ...] = CURRENT_FACING_DOCS,
) -> list[str]:
    """Return one error per stale current-version claim in ``docs``."""
    errors: list[str] = []
    current = parse_version(version)
    for rel in docs:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: current-facing doc is missing")
            continue
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for pattern in VERSION_CLAIM_PATTERNS:
                for match in pattern.finditer(line):
                    found = match.group("version")
                    if parse_version(found) < current:
                        errors.append(
                            f"{rel}:{lineno}: version claim v{found} is older than "
                            f"current release v{version}"
                        )
    return errors


def _iter_fenced_commands(lines: list[str]) -> list[tuple[int, str]]:
    """Extract logical shell commands (joining ``\\`` continuations) from fenced blocks."""
    commands: list[tuple[int, str]] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    buf: list[str] = []
    cmd_start = 0

    for lineno, line in enumerate(lines, 1):
        stripped = line.strip()
        if not in_fence:
            match = FENCE_OPEN_RE.match(stripped)
            if match is not None:
                fence = match.group("fence")
                in_fence = True
                fence_char = fence[0]
                fence_len = len(fence)
                buf = []
                cmd_start = 0
            continue

        if len(stripped) >= fence_len and set(stripped) == {fence_char}:
            if buf:
                commands.append((cmd_start, " ".join(buf)))
                buf = []
            in_fence = False
            continue

        if not stripped or stripped.startswith("#"):
            if buf:
                commands.append((cmd_start, " ".join(buf)))
                buf = []
            continue

        if not buf:
            cmd_start = lineno

        if stripped.endswith("\\"):
            buf.append(stripped[:-1].rstrip())
        else:
            buf.append(stripped)
            commands.append((cmd_start, " ".join(buf)))
            buf = []

    if buf:
        commands.append((cmd_start, " ".join(buf)))
    return commands


def check_loza_query_engine_usage(
    root: Path,
    docs: tuple[str, ...] | None = None,
) -> list[str]:
    """Flag ``loza query`` examples that pass ``--engine`` without ``--raw-sql``."""
    target_docs = docs if docs is not None else current_facing_docs(root)
    errors: list[str] = []

    for rel in target_docs:
        path = root / rel
        if not path.is_file():
            continue
        lines = path.read_text(encoding="utf-8").splitlines()

        for lineno, command in _iter_fenced_commands(lines):
            if (
                LOZA_QUERY_CMD_RE.search(command)
                and ENGINE_FLAG_RE.search(command)
                and not RAW_SQL_FLAG_RE.search(command)
            ):
                errors.append(
                    f"{rel}:{lineno}: 'loza query' example passes '--engine' without "
                    "'--raw-sql' (--engine is ignored for LQL queries)"
                )

        in_fence = False
        fence_char = ""
        fence_len = 0
        for lineno, line in enumerate(lines, 1):
            stripped = line.strip()
            if not in_fence:
                match = FENCE_OPEN_RE.match(stripped)
                if match is not None:
                    fence = match.group("fence")
                    in_fence = True
                    fence_char = fence[0]
                    fence_len = len(fence)
                    continue
            else:
                if len(stripped) >= fence_len and set(stripped) == {fence_char}:
                    in_fence = False
                continue

            for snippet in INLINE_CODE_RE.findall(line):
                if "[--engine" in snippet:
                    continue
                if (
                    LOZA_QUERY_CMD_RE.search(snippet)
                    and ENGINE_FLAG_RE.search(snippet)
                    and not RAW_SQL_FLAG_RE.search(snippet)
                ):
                    errors.append(
                        f"{rel}:{lineno}: inline 'loza query' snippet passes '--engine' "
                        "without '--raw-sql' (--engine is ignored for LQL queries)"
                    )

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="repository root (default: parent of this script's directory)",
    )
    args = parser.parse_args(argv)

    changelog = args.root / "CHANGELOG.md"
    if not changelog.is_file():
        print(f"FAIL: {changelog} not found")
        return 1
    try:
        version = current_version(changelog.read_text(encoding="utf-8"))
    except ValueError as exc:
        print(f"FAIL: {exc}")
        return 1

    docs = current_facing_docs(args.root)
    errors = check_historical_banners(args.root)
    errors += check_version_claims(args.root, version, docs=docs)
    errors += check_loza_query_engine_usage(args.root, docs=docs)
    if errors:
        print("FAIL: docs version-drift check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        f"OK: historical banners present, current-version claims match v{version}, "
        "and loza query --engine examples are valid"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
