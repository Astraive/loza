#!/usr/bin/env python3
"""Check documentation for version drift, required historical banners, broken links, and CLI examples.

The check has five parts:

1. Every report listed in ``HISTORICAL_DOCS`` must carry a
   ``Status: HISTORICAL`` banner so readers cannot mistake stale CRITICAL/BLOCK
   findings for current risk.
2. Docs that make a claim about the current release (``CURRENT_FACING_DOCS``
   plus ``skills/**/*.md``) must not advertise a version older than the top
   entry in ``CHANGELOG.md``.
3. ``loza query`` examples in current-facing docs and ``skills/**/*.md`` must
   not pass ``--engine`` without ``--raw-sql``.
4. SDK README status version headers (``SDK_VERSION_SOURCES``) must match the
   declared package version (for example ``sdks/py/pyproject.toml``).
5. Relative markdown links in ``LINK_CHECKED_DOCS`` must resolve to existing
   files or directories with exact case sensitivity.

Historical reports, migration guides and release notes intentionally mention
old versions, so they are deliberately excluded from the claim scan.

Exit status is 0 when all checks pass, 1 otherwise. No third-party deps.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

try:
    import tomllib  # type: ignore[import-not-found]
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 fallback
    tomllib = None  # type: ignore[assignment]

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

SDK_VERSION_SOURCES = (
    ("sdks/py/README.md", "sdks/py/pyproject.toml"),
)

LINK_CHECKED_DOCS = (
    "sdks/py/README.md",
    "docs/sdk-comparison.md",
    "sdks/go/README.md",
    "examples/README.md",
    "sdks/py/examples/README.md",
)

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
INLINE_CODE_SPAN_RE = re.compile(r"`([^`]+)`")

SDK_STATUS_VERSION_RE = re.compile(
    r"\*\*Status\*\*:[^\n]*\(v(?P<version>\d+\.\d+\.\d+)\)"
)
PYPROJECT_VERSION_RE = re.compile(r'^version\s*=\s*"(?P<version>\d+\.\d+\.\d+)"', re.MULTILINE)
INLINE_CODE_RE = re.compile(r"`[^`]*`")
MARKDOWN_LINK_RE = re.compile(r"\[[^\]]*\]\((?P<target>[^)]+)\)")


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


def pyproject_version(pyproject_text: str) -> str:
    """Extract ``[project].version`` from a pyproject.toml string."""
    if tomllib is not None:
        data = tomllib.loads(pyproject_text)
        project = data.get("project", {})
        version = project.get("version")
        if isinstance(version, str) and version:
            return version
        raise ValueError("could not find [project].version in pyproject.toml")

    match = PYPROJECT_VERSION_RE.search(pyproject_text)
    if match is None:
        raise ValueError("could not find version = \"X.Y.Z\" in pyproject.toml")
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

            for snippet in INLINE_CODE_SPAN_RE.findall(line):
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


def check_sdk_readme_versions(
    root: Path,
    sources: tuple[tuple[str, str], ...] = SDK_VERSION_SOURCES,
) -> list[str]:
    """Return one error per SDK README whose status version drifts from pyproject.toml."""
    errors: list[str] = []
    for readme_rel, pyproject_rel in sources:
        readme_path = root / readme_rel
        pyproject_path = root / pyproject_rel
        if not pyproject_path.is_file():
            errors.append(f"{pyproject_rel}: version source file is missing")
            continue
        if not readme_path.is_file():
            errors.append(f"{readme_rel}: SDK README is missing")
            continue
        try:
            expected = pyproject_version(pyproject_path.read_text(encoding="utf-8"))
        except ValueError as exc:
            errors.append(f"{pyproject_rel}: {exc}")
            continue
        match = SDK_STATUS_VERSION_RE.search(readme_path.read_text(encoding="utf-8"))
        if match is None:
            errors.append(
                f"{readme_rel}: missing '**Status**: ... (vX.Y.Z)' version header"
            )
            continue
        found = match.group("version")
        if found != expected:
            errors.append(
                f"{readme_rel}: status version v{found} does not match "
                f"{pyproject_rel} version v{expected}"
            )
    return errors


def _exists_exact_case(target: Path, stop_at: Path) -> bool:
    """Verify ``target`` exists on disk with exact case for every path component."""
    if not target.exists():
        return False
    norm_target = Path(os.path.normpath(str(target)))
    norm_stop = Path(os.path.normpath(str(stop_at)))
    try:
        rel_parts = norm_target.relative_to(norm_stop).parts
        cur = norm_stop
    except ValueError:
        rel_parts = norm_target.parts[1:]
        cur = Path(norm_target.anchor or "/")
    for part in rel_parts:
        try:
            entries = os.listdir(cur)
        except OSError:
            return False
        if part not in entries:
            return False
        cur = cur / part
    return True


def _normalize_link_target(raw_target: str) -> str:
    """Strip surrounding angle brackets, optional title, query, and fragment."""
    target = raw_target.strip()
    if target.startswith("<") and ">" in target:
        target = target[1 : target.index(">")].strip()
    else:
        target = target.split()[0] if target else ""
    target = target.split("#", 1)[0].split("?", 1)[0]
    return target


def check_relative_links(
    root: Path,
    docs: tuple[str, ...] = LINK_CHECKED_DOCS,
) -> list[str]:
    """Return one error per broken or case-mismatched relative markdown link."""
    errors: list[str] = []
    resolved_root = root.resolve()
    for rel in docs:
        path = resolved_root / rel
        if not path.is_file():
            errors.append(f"{rel}: link-checked doc is missing")
            continue
        in_fence = False
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            stripped = line.lstrip()
            if stripped.startswith("```") or stripped.startswith("~~~"):
                in_fence = not in_fence
                continue
            if in_fence:
                continue
            cleaned = INLINE_CODE_RE.sub("", line)
            for match in MARKDOWN_LINK_RE.finditer(cleaned):
                raw_target = match.group("target").strip()
                if (
                    not raw_target
                    or raw_target.startswith("#")
                    or raw_target.startswith("http://")
                    or raw_target.startswith("https://")
                    or raw_target.startswith("mailto:")
                    or raw_target.startswith("tel:")
                ):
                    continue
                target = _normalize_link_target(raw_target)
                if not target:
                    continue
                resolved_target = Path(os.path.normpath(str(path.parent / target)))
                if not _exists_exact_case(resolved_target, resolved_root):
                    errors.append(
                        f"{rel}:{lineno}: broken relative link '{raw_target}'"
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
    errors += check_sdk_readme_versions(args.root)
    errors += check_relative_links(args.root)
    if errors:
        print("FAIL: docs version-drift and link check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        f"OK: historical banners, version claims (v{version}), loza query --engine "
        "examples, SDK README versions, and relative links verified"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
