#!/usr/bin/env python3
"""Check documentation for version drift, historical banners, links, CLI examples, and Cortex API contracts.

The check verifies twelve invariants:

1. Every report or legacy release doc listed in ``HISTORICAL_DOCS`` must carry a
   ``Status: HISTORICAL`` banner so readers cannot mistake stale findings or
   release snapshots for current state.
2. Docs that make a claim about the current release (``CURRENT_FACING_DOCS``
   plus ``skills/**/*.md``) must not advertise a version older than the top
   entry in ``CHANGELOG.md``.
3. ``loza query`` examples in current-facing docs and ``skills/**/*.md`` must
   not use the removed ``--engine`` or ``--raw-sql`` flags.
4. Every component manifest listed in ``release.yaml`` must match the top
   release version in root ``CHANGELOG.md``, and every component's
   ``CHANGELOG.md`` must include a release heading matching its manifest
   version.
5. Helm charts in ``HELM_CHARTS`` must declare ``version`` and ``appVersion``
   matching the current release version.
6. Compatibility docs in ``COMPATIBILITY_DOCS`` must not contain corrupted
   ``v0.0.1``/``v0.0.2`` or unshipped ``1.0.x`` version claims.
7. ``skills/loza-lql.md`` (``LQL_SKILL_DOC``) must not use deprecated
   ``--engine`` flags, must document ``--database-connection``, must reference
   an LQL crate version >= ``MIN_LQL_CRATE_VERSION``, and must list all
   supported targets.
8. ``cortex/README.md`` must match the version declared in
   ``cortex/loza-cortex.yaml``.
9. Monitored Cortex and port docs (``CORTEX_CONTRACT_DOCS``) must not contain
   removed/deprecated contract tokens (``"type": "subscribe"``,
   ``suggested_remediations``, ``CORTEX_WS_PORT``, ``CORTEX_GRPC_PORT``, or
   port ``9314``).
10. Documented JSON examples in ``cortex/docs/api-reference.md`` must only use
    JSON keys defined on the corresponding Go contract structs, and every
    WebSocket action dispatched in ``cortex/internal/api/websocket.go`` must be
    documented in ``### GET /ws``.
11. SDK README status version headers (``SDK_VERSION_SOURCES``) must match the
    declared package version (for example ``sdks/py/pyproject.toml``).
12. Relative markdown links in ``LINK_CHECKED_DOCS`` must resolve to existing
    files or directories with exact case sensitivity.

Historical reports, migration guides and release notes intentionally mention
old versions, so they are deliberately excluded from the claim scan.

Exit status is 0 when all checks pass, 1 otherwise. No third-party deps.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import sys
from pathlib import Path
from typing import Any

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
    "docs/specification-and-release-index.md",
    "docs/release-notes.md",
)

CURRENT_FACING_DOCS = (
    "README.md",
    "docs/security.md",
)

SKILLS_GLOB = "skills/**/*.md"

HELM_CHARTS = (
    "spec/charts/loza/Chart.yaml",
    "collector/deploy/helm/loza/Chart.yaml",
    "cortex/deploy/helm/cortex/Chart.yaml",
)

COMPATIBILITY_DOCS = (
    "spec/compatibility.md",
    "spec/v1/compatibility.md",
    "spec/docs/RELEASE_COMPATIBILITY.md",
    "spec/docs/compatibility.md",
)

LQL_SKILL_DOC = "skills/loza-lql.md"
MIN_LQL_CRATE_VERSION = "0.5.1"
DEPRECATED_ENGINE_FLAG_RE = re.compile(r"(?<![\w-])--engine\b")
LQL_CRATE_VERSION_RE = re.compile(
    r"(?:LQL\s+crate[^`\n]*|version\s+)`?v?(?P<version>\d+\.\d+\.\d+)`?",
    re.IGNORECASE,
)
REQUIRED_LQL_TARGETS = ("DuckDB", "ClickHouse", "PostgreSQL")

CORTEX_CONTRACT_DOCS = (
    "cortex/README.md",
    "cortex/docs/api-reference.md",
    "cortex/docs/pce-overview.md",
    "cortex/docs/architecture.md",
    "skills/loza-cortex.md",
    "docs/ports.md",
)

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
MANIFEST_VERSION_RE = re.compile(r"^version:\s*v?(?P<version>\d+\.\d+\.\d+)\s*$", re.MULTILINE)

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
REMOVED_LOZA_QUERY_FLAGS = {"engine", "raw-sql"}
LOZA_QUERY_VALUE_FLAGS = {
    "q", "dsn", "endpoint", "collector", "env", "service", "database-connection",
    "format", "limit", "param", "param-string",
}
SHELL_ASSIGNMENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
INLINE_CODE_SPAN_RE = re.compile(r"`([^`]+)`")

FORBIDDEN_COMPATIBILITY_PATTERNS = (
    re.compile(r"\bv0\.0\.[12]\b"),
    re.compile(r"\b1\.0\.x\b"),
)

CORTEX_VERSION_CLAIM_PATTERNS = VERSION_CLAIM_PATTERNS + (
    re.compile(r"Status:\s*v(?P<version>\d+\.\d+\.\d+)", re.IGNORECASE),
)

FORBIDDEN_TOKENS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ('"type": "subscribe"', re.compile(r'["\']type["\']\s*:\s*["\']subscribe["\']')),
    ("suggested_remediations", re.compile(r"\bsuggested_remediations\b")),
    ("CORTEX_WS_PORT", re.compile(r"\bCORTEX_WS_PORT\b")),
    ("CORTEX_GRPC_PORT", re.compile(r"\bCORTEX_GRPC_PORT\b")),
    ("port 9314", re.compile(r"\b9314\b")),
)

GO_STRUCT_START_RE = re.compile(r"^type\s+(?P<name>\w+)\s+struct\s*\{", re.MULTILINE)
GO_JSON_TAG_RE = re.compile(r'json:"(?P<tag>[^"]+)"')
WS_ACTION_CASE_RE = re.compile(r'case\s+"(?P<action>[a-z0-9_]+)"\s*:')
JSON_FENCE_RE = re.compile(r"```json\s*\n(.*?)\n```", re.DOTALL)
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


def parse_release_manifests(release_yaml_text: str) -> dict[str, str]:
    """Parse component -> manifest path entries under ``components:`` in release.yaml."""
    manifests: dict[str, str] = {}
    in_components = False
    for raw_line in release_yaml_text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not raw_line[0].isspace():
            in_components = stripped == "components:"
            continue
        if not in_components:
            continue
        if ":" not in stripped:
            continue
        name, rel_path = stripped.split(":", 1)
        name = name.strip()
        rel_path = rel_path.split("#", 1)[0].strip().strip("\"'")
        if name and rel_path:
            manifests[name] = rel_path
    return manifests


def parse_yaml_version_field(text: str, field: str) -> str | None:
    """Extract a top-level semver value for ``field`` from simple YAML text."""
    pattern = re.compile(
        rf"^{re.escape(field)}:\s*[\"']?(?P<version>\d+\.\d+\.\d+)[\"']?\s*(?:#.*)?$",
        re.MULTILINE,
    )
    match = pattern.search(text)
    return match.group("version") if match else None


def cortex_manifest_version(manifest_text: str) -> str:
    """Extract the version string from cortex/loza-cortex.yaml."""
    match = MANIFEST_VERSION_RE.search(manifest_text)
    if match is None:
        raise ValueError("could not find a 'version: X.Y.Z' field in cortex/loza-cortex.yaml")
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


def _shell_example_commands(line: str):
    """Split simple command lists and pipelines, preserving quoted/optional text."""
    start = 0
    quote = ""
    escaped = False
    in_optional_group = False
    for index, char in enumerate(line):
        if escaped:
            escaped = False
        elif char == "\\" and quote != "'":
            escaped = True
        elif quote:
            if char == quote:
                quote = ""
        elif char in ("'", '"'):
            quote = char
        elif char == "[" and line[index + 1 :].startswith("-"):
            in_optional_group = True
        elif char == "]":
            in_optional_group = False
        elif char == "#" and (index == start or line[index - 1].isspace()):
            yield line[start:index]
            return
        elif char in ";&|" and not in_optional_group:
            if start < index:
                yield line[start:index]
            start = index + 1
    yield line[start:]


def _removed_loza_query_flags(command: str) -> set[str]:
    """Read installed CLI options at command position, not in other commands."""
    removed: set[str] = set()
    for example in _shell_example_commands(command):
        try:
            argv = shlex.split(example)
        except ValueError:
            continue
        if argv[:1] == ["$"]:
            argv = argv[1:]
        if argv[:1] == ["env"]:
            argv = argv[1:]
            if argv[:1] == ["--"]:
                argv = argv[1:]
        while argv and SHELL_ASSIGNMENT_RE.match(argv[0]):
            argv = argv[1:]
        if argv[:2] != ["loza", "query"]:
            continue
        next_is_value = False
        for token in argv[2:]:
            if next_is_value:
                next_is_value = False
                continue
            arg = token.strip("[]")
            if arg == "--":
                break
            if not arg.startswith("-"):
                continue
            name, equals, _ = arg.lstrip("-").partition("=")
            if name in REMOVED_LOZA_QUERY_FLAGS:
                removed.add("--" + name)
            elif name in LOZA_QUERY_VALUE_FLAGS and not equals:
                next_is_value = True
    return removed


def check_loza_query_flag_usage(
    root: Path,
    docs: tuple[str, ...] | None = None,
) -> list[str]:
    """Flag removed options in ``loza query`` examples and synopses."""
    target_docs = docs if docs is not None else current_facing_docs(root)
    errors: list[str] = []

    for rel in target_docs:
        path = root / rel
        if not path.is_file():
            continue
        lines = path.read_text(encoding="utf-8").splitlines()

        for lineno, command in _iter_fenced_commands(lines):
            removed = _removed_loza_query_flags(command)
            if removed:
                errors.append(
                    f"{rel}:{lineno}: 'loza query' example uses removed "
                    f"option(s): {', '.join(sorted(removed))}"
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
                removed = _removed_loza_query_flags(snippet)
                if removed:
                    errors.append(
                        f"{rel}:{lineno}: inline 'loza query' snippet uses removed "
                        f"option(s): {', '.join(sorted(removed))}"
                    )

    return errors


def check_release_manifests_and_changelogs(
    root: Path,
    expected_version: str,
    release_file: str = "release.yaml",
) -> list[str]:
    """Verify all manifests in ``release.yaml`` and their component changelogs match."""
    errors: list[str] = []
    release_path = root / release_file
    if not release_path.is_file():
        return [f"{release_file}: release manifest registry is missing"]

    manifests = parse_release_manifests(release_path.read_text(encoding="utf-8"))
    if not manifests:
        return [f"{release_file}: no component manifests found under 'components:'"]

    for component, manifest_rel in manifests.items():
        manifest_path = root / manifest_rel
        if not manifest_path.is_file():
            errors.append(f"{manifest_rel}: manifest for '{component}' is missing")
            continue

        manifest_ver = parse_yaml_version_field(
            manifest_path.read_text(encoding="utf-8"), "version"
        )
        if manifest_ver is None:
            errors.append(f"{manifest_rel}: missing semver 'version' field")
            continue

        if manifest_ver != expected_version:
            errors.append(
                f"{manifest_rel}: manifest version {manifest_ver} does not match "
                f"current release {expected_version}"
            )

        manifest_parent = Path(manifest_rel).parent
        changelog_rel = (
            "CHANGELOG.md"
            if manifest_parent == Path(".")
            else (manifest_parent / "CHANGELOG.md").as_posix()
        )
        changelog_path = root / changelog_rel
        if not changelog_path.is_file():
            errors.append(f"{changelog_rel}: changelog for '{component}' is missing")
            continue

        try:
            changelog_ver = current_version(changelog_path.read_text(encoding="utf-8"))
        except ValueError as exc:
            errors.append(f"{changelog_rel}: {exc}")
            continue

        if changelog_ver != manifest_ver:
            errors.append(
                f"{changelog_rel}: latest release {changelog_ver} does not match "
                f"manifest {manifest_rel} version {manifest_ver}"
            )

    return errors


def check_helm_charts(
    root: Path,
    expected_version: str,
    charts: tuple[str, ...] = HELM_CHARTS,
) -> list[str]:
    """Verify Helm chart ``version`` and ``appVersion`` match ``expected_version``."""
    errors: list[str] = []
    for rel in charts:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: Helm chart is missing")
            continue
        text = path.read_text(encoding="utf-8")
        for field in ("version", "appVersion"):
            found = parse_yaml_version_field(text, field)
            if found is None:
                errors.append(f"{rel}: missing semver '{field}' field")
            elif found != expected_version:
                errors.append(
                    f"{rel}: chart {field} {found} does not match "
                    f"current release {expected_version}"
                )
    return errors


def check_compatibility_docs(
    root: Path,
    docs: tuple[str, ...] = COMPATIBILITY_DOCS,
) -> list[str]:
    """Reject corrupted ``v0.0.1``/``v0.0.2`` or unshipped ``1.0.x`` claims."""
    errors: list[str] = []
    for rel in docs:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: compatibility doc is missing")
            continue
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for pattern in FORBIDDEN_COMPATIBILITY_PATTERNS:
                for match in pattern.finditer(line):
                    errors.append(
                        f"{rel}:{lineno}: forbidden compatibility version claim "
                        f"'{match.group(0)}'"
                    )
    return errors


def check_lql_skill_doc(
    root: Path,
    rel: str = LQL_SKILL_DOC,
    min_lql_version: str = MIN_LQL_CRATE_VERSION,
) -> list[str]:
    """Verify skills/loza-lql.md has no deprecated --engine flag or stale LQL version."""
    errors: list[str] = []
    path = root / rel
    if not path.is_file():
        return [f"{rel}: LQL reference doc is missing"]

    text = path.read_text(encoding="utf-8")
    for lineno, line in enumerate(text.splitlines(), 1):
        if DEPRECATED_ENGINE_FLAG_RE.search(line):
            errors.append(
                f"{rel}:{lineno}: deprecated '--engine' flag found; use '--database-connection'"
            )

    if "--database-connection" not in text:
        errors.append(f"{rel}: missing required '--database-connection' CLI flag")

    for target in REQUIRED_LQL_TARGETS:
        if target not in text:
            errors.append(f"{rel}: missing supported target '{target}'")

    version_matches = list(LQL_CRATE_VERSION_RE.finditer(text))
    if not version_matches:
        errors.append(
            f"{rel}: missing LQL crate version claim (expected >= {min_lql_version})"
        )
    else:
        minimum = parse_version(min_lql_version)
        for match in version_matches:
            found = match.group("version")
            if parse_version(found) < minimum:
                errors.append(
                    f"{rel}: stale LQL crate version {found} (expected >= {min_lql_version})"
                )

    return errors


def check_cortex_version(
    root: Path,
    manifest_rel: str = "cortex/loza-cortex.yaml",
    readme_rel: str = "cortex/README.md",
) -> list[str]:
    """Verify cortex/README.md version claims match cortex/loza-cortex.yaml."""
    manifest_path = root / manifest_rel
    if not manifest_path.is_file():
        return [f"{manifest_rel}: Cortex manifest is missing"]
    try:
        expected = cortex_manifest_version(manifest_path.read_text(encoding="utf-8"))
    except ValueError as exc:
        return [f"{manifest_rel}: {exc}"]

    readme_path = root / readme_rel
    if not readme_path.is_file():
        return [f"{readme_rel}: Cortex README is missing"]

    errors: list[str] = []
    found_any = False
    for lineno, line in enumerate(readme_path.read_text(encoding="utf-8").splitlines(), 1):
        for pattern in CORTEX_VERSION_CLAIM_PATTERNS:
            for match in pattern.finditer(line):
                found_any = True
                found = match.group("version")
                if found != expected:
                    errors.append(
                        f"{readme_rel}:{lineno}: Cortex version v{found} does not match "
                        f"{manifest_rel} version v{expected}"
                    )
    if not found_any:
        errors.append(
            f"{readme_rel}: missing Cortex version claim matching {manifest_rel} v{expected}"
        )
    return errors


def check_forbidden_tokens(
    root: Path,
    docs: tuple[str, ...] = CORTEX_CONTRACT_DOCS,
) -> list[str]:
    """Reject deprecated/removed Cortex tokens in monitored docs."""
    errors: list[str] = []
    for rel in docs:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: monitored doc is missing")
            continue
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for label, pattern in FORBIDDEN_TOKENS:
                if pattern.search(line):
                    errors.append(
                        f"{rel}:{lineno}: contains removed/deprecated token {label}"
                    )
    return errors


def parse_go_struct_json_keys(go_source: str) -> dict[str, set[str]]:
    """Extract JSON tag keys for every Go ``type X struct { ... }`` in ``go_source``."""
    structs: dict[str, set[str]] = {}
    lines = go_source.splitlines()
    idx = 0
    while idx < len(lines):
        match = GO_STRUCT_START_RE.match(lines[idx].strip())
        if not match:
            idx += 1
            continue
        name = match.group("name")
        keys: set[str] = set()
        depth = lines[idx].count("{") - lines[idx].count("}")
        idx += 1
        while idx < len(lines) and depth > 0:
            line = lines[idx]
            depth += line.count("{") - line.count("}")
            tag_match = GO_JSON_TAG_RE.search(line)
            if tag_match:
                key = tag_match.group("tag").split(",", 1)[0]
                if key and key != "-":
                    keys.add(key)
            idx += 1
        structs[name] = keys
    return structs


def parse_ws_actions(go_source: str) -> set[str]:
    """Extract WebSocket action names handled in executeWebSocketAction."""
    start = go_source.find("func (s *Server) executeWebSocketAction")
    if start < 0:
        return set()
    return {m.group("action") for m in WS_ACTION_CASE_RE.finditer(go_source[start:])}


def extract_markdown_section(doc_text: str, heading: str) -> str:
    """Return the markdown section starting at ``heading`` up to the next ``### ``."""
    start = doc_text.find(heading)
    if start < 0:
        return ""
    section = doc_text[start:]
    end = section.find("\n### ", len(heading))
    return section if end < 0 else section[:end]


def _validate_object_keys(
    obj: Any,
    allowed_keys: set[str],
    context: str,
    errors: list[str],
) -> None:
    if not isinstance(obj, dict):
        errors.append(f"{context}: expected JSON object, got {type(obj).__name__}")
        return
    unknown = sorted(set(obj.keys()) - allowed_keys)
    if unknown:
        errors.append(
            f"{context}: unknown JSON key(s) {', '.join(unknown)} "
            f"(allowed: {', '.join(sorted(allowed_keys))})"
        )


def check_go_contract_keys(root: Path) -> list[str]:
    """Verify documented JSON keys in cortex/docs/api-reference.md against Go structs."""
    errors: list[str] = []

    go_files = (
        "cortex/internal/models/reconstruction.go",
        "cortex/internal/models/incident.go",
        "cortex/internal/models/signature.go",
        "cortex/internal/models/remediation.go",
        "spec/transport/contracts/contracts.go",
    )
    structs: dict[str, set[str]] = {}
    for rel in go_files:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: Go contract file is missing")
            continue
        structs.update(parse_go_struct_json_keys(path.read_text(encoding="utf-8")))

    api_ref_rel = "cortex/docs/api-reference.md"
    api_ref_path = root / api_ref_rel
    if not api_ref_path.is_file():
        return errors + [f"{api_ref_rel}: API reference is missing"]
    api_ref = api_ref_path.read_text(encoding="utf-8")

    # 1. POST /reconstruct response schema
    reconstruct_sec = extract_markdown_section(api_ref, "### POST /reconstruct")
    if not reconstruct_sec:
        errors.append(f"{api_ref_rel}: missing '### POST /reconstruct' section")
    else:
        resp_pos = reconstruct_sec.find("**Response**")
        if resp_pos < 0:
            errors.append(f"{api_ref_rel}: '### POST /reconstruct' missing **Response** block")
        else:
            blocks = JSON_FENCE_RE.findall(reconstruct_sec[resp_pos:])
            if not blocks:
                errors.append(f"{api_ref_rel}: '### POST /reconstruct' missing JSON response example")
            else:
                try:
                    payload = json.loads(blocks[0])
                except json.JSONDecodeError as exc:
                    errors.append(f"{api_ref_rel}: invalid JSON in POST /reconstruct response: {exc}")
                else:
                    if "IncidentContext" in structs:
                        _validate_object_keys(
                            payload, structs["IncidentContext"], f"{api_ref_rel} POST /reconstruct", errors
                        )
                    nested_list_checks = (
                        ("causal_chain", "CausalEvent"),
                        ("similar_incidents", "SimilarIncident"),
                        ("symptoms", "Symptom"),
                        ("suggested_actions", "RemediationAction"),
                    )
                    for field, struct_name in nested_list_checks:
                        if field in payload and struct_name in structs:
                            if not isinstance(payload[field], list):
                                errors.append(f"{api_ref_rel} POST /reconstruct.{field}: expected list")
                            else:
                                for idx, item in enumerate(payload[field]):
                                    _validate_object_keys(
                                        item,
                                        structs[struct_name],
                                        f"{api_ref_rel} POST /reconstruct.{field}[{idx}]",
                                        errors,
                                    )
                    if "explain_report" in payload and "ExplainReport" in structs:
                        _validate_object_keys(
                            payload["explain_report"],
                            structs["ExplainReport"],
                            f"{api_ref_rel} POST /reconstruct.explain_report",
                            errors,
                        )
                        if (
                            isinstance(payload["explain_report"], dict)
                            and "confidence_breakdown" in payload["explain_report"]
                            and "ConfidenceBreakdown" in structs
                        ):
                            _validate_object_keys(
                                payload["explain_report"]["confidence_breakdown"],
                                structs["ConfidenceBreakdown"],
                                f"{api_ref_rel} POST /reconstruct.explain_report.confidence_breakdown",
                                errors,
                            )

    # 2. POST /feedback/remediation and POST /feedback/incident request schemas
    feedback_checks = (
        ("### POST /feedback/remediation", "Remediation"),
        ("### POST /feedback/incident", "RemediationFeedback"),
    )
    for heading, struct_name in feedback_checks:
        sec = extract_markdown_section(api_ref, heading)
        if not sec:
            errors.append(f"{api_ref_rel}: missing '{heading}' section")
            continue
        req_pos = sec.find("**Request Body")
        blocks = JSON_FENCE_RE.findall(sec[req_pos:]) if req_pos >= 0 else []
        if not blocks:
            errors.append(f"{api_ref_rel}: '{heading}' missing JSON request body example")
            continue
        try:
            payload = json.loads(blocks[0])
        except json.JSONDecodeError as exc:
            errors.append(f"{api_ref_rel}: invalid JSON in {heading}: {exc}")
            continue
        if struct_name in structs:
            _validate_object_keys(payload, structs[struct_name], f"{api_ref_rel} {heading}", errors)

    # 3. GET /ws request & response frames + action coverage
    ws_sec = extract_markdown_section(api_ref, "### GET /ws")
    if not ws_sec:
        errors.append(f"{api_ref_rel}: missing '### GET /ws' section")
    else:
        ws_blocks = JSON_FENCE_RE.findall(ws_sec)
        if not ws_blocks:
            errors.append(f"{api_ref_rel}: '### GET /ws' missing JSON examples")
        for idx, raw_block in enumerate(ws_blocks):
            try:
                payload = json.loads(raw_block)
            except json.JSONDecodeError as exc:
                errors.append(f"{api_ref_rel} GET /ws block[{idx}]: invalid JSON: {exc}")
                continue
            if not isinstance(payload, dict):
                errors.append(f"{api_ref_rel} GET /ws block[{idx}]: expected JSON object")
                continue
            if "action" in payload and "WebSocketRequest" in structs:
                _validate_object_keys(
                    payload, structs["WebSocketRequest"], f"{api_ref_rel} GET /ws request[{idx}]", errors
                )
            elif "type" in payload and "WebSocketResponse" in structs:
                _validate_object_keys(
                    payload, structs["WebSocketResponse"], f"{api_ref_rel} GET /ws response[{idx}]", errors
                )
            else:
                errors.append(
                    f"{api_ref_rel} GET /ws block[{idx}]: JSON frame must contain 'action' "
                    f"(WebSocketRequest) or 'type' (WebSocketResponse)"
                )

        ws_go_path = root / "cortex/internal/api/websocket.go"
        if ws_go_path.is_file():
            actions = parse_ws_actions(ws_go_path.read_text(encoding="utf-8"))
            for action in sorted(actions):
                if f"`{action}`" not in ws_sec and f'"{action}"' not in ws_sec:
                    errors.append(
                        f"{api_ref_rel}: '### GET /ws' does not document WebSocket action '{action}'"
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
    errors += check_loza_query_flag_usage(args.root, docs=docs)
    errors += check_release_manifests_and_changelogs(args.root, version)
    errors += check_helm_charts(args.root, version)
    errors += check_compatibility_docs(args.root)
    errors += check_lql_skill_doc(args.root)
    errors += check_cortex_version(args.root)
    errors += check_forbidden_tokens(args.root)
    errors += check_go_contract_keys(args.root)
    errors += check_sdk_readme_versions(args.root)
    errors += check_relative_links(args.root)
    if errors:
        print("FAIL: docs version-drift, link, and contract check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        f"OK: historical banners, release manifests, changelogs, Helm charts, "
        f"compatibility docs, version claims (v{version}), loza query options "
        "examples, LQL skill doc, SDK README versions, relative links, and Cortex API contracts verified"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
