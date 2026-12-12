#!/usr/bin/env python3
"""Check documentation for version drift, required historical banners, and broken links.

The check verifies seven invariants:

1. Every report or legacy release doc listed in ``HISTORICAL_DOCS`` must carry a
   ``Status: HISTORICAL`` banner so readers cannot mistake stale findings or
   release snapshots for current state.
2. Docs that make a claim about the current release (``CURRENT_FACING_DOCS``)
   must not advertise a version older than the top entry in ``CHANGELOG.md``.
3. Every component manifest listed in ``release.yaml`` must match the top
   release version in root ``CHANGELOG.md``, and every component's
   ``CHANGELOG.md`` must include a release heading matching its manifest
   version.
4. Helm charts in ``HELM_CHARTS`` must declare ``version`` and ``appVersion``
   matching the current release version.
5. Compatibility docs in ``COMPATIBILITY_DOCS`` must not contain corrupted
   ``v0.0.1``/``v0.0.2`` or unshipped ``1.0.x`` version claims.
6. SDK README status version headers (``SDK_VERSION_SOURCES``) must match the
   declared package version (for example ``sdks/py/pyproject.toml``).
7. Relative markdown links in ``LINK_CHECKED_DOCS`` must resolve to existing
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
    "docs/specification-and-release-index.md",
    "docs/release-notes.md",
)

CURRENT_FACING_DOCS = (
    "README.md",
    "docs/security.md",
)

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

FORBIDDEN_COMPATIBILITY_PATTERNS = (
    re.compile(r"\bv0\.0\.[12]\b"),
    re.compile(r"\b1\.0\.x\b"),
)

SDK_STATUS_VERSION_RE = re.compile(
    r"\*\*Status\*\*:[^\n]*\(v(?P<version>\d+\.\d+\.\d+)\)"
)
PYPROJECT_VERSION_RE = re.compile(r'^version\s*=\s*"(?P<version>\d+\.\d+\.\d+)"', re.MULTILINE)
INLINE_CODE_RE = re.compile(r"`[^`]*`")
MARKDOWN_LINK_RE = re.compile(r"\[[^\]]*\]\((?P<target>[^)]+)\)")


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

    errors = check_historical_banners(args.root)
    errors += check_version_claims(args.root, version)
    errors += check_release_manifests_and_changelogs(args.root, version)
    errors += check_helm_charts(args.root, version)
    errors += check_compatibility_docs(args.root)
    errors += check_sdk_readme_versions(args.root)
    errors += check_relative_links(args.root)
    if errors:
        print("FAIL: docs version-drift and link check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        f"OK: historical banners, release manifests, changelogs, Helm charts, "
        f"compatibility docs, version claims (v{version}), SDK README versions, "
        "and relative links verified"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
