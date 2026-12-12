#!/usr/bin/env python3
"""Check documentation for version drift and required historical banners.

The check verifies five invariants:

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
    if errors:
        print("FAIL: docs version-drift check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        f"OK: historical banners, release manifests, changelogs, Helm charts, "
        f"compatibility docs, and current-version claims match v{version}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
