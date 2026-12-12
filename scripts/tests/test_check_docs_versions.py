"""Tests for the docs version-drift / historical-banner check."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
SPEC = importlib.util.spec_from_file_location(
    "check_docs_versions", SCRIPTS_DIR / "check_docs_versions.py"
)
assert SPEC is not None and SPEC.loader is not None
check_docs_versions = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = check_docs_versions
SPEC.loader.exec_module(check_docs_versions)


def test_current_version_reads_latest_release_heading():
    changelog = "# Changelog\n\n## [0.4.1] - 2026-08-27\n\n## [0.4.0] - 2026-08-27\n"
    assert check_docs_versions.current_version(changelog) == "0.4.1"


def test_current_version_rejects_missing_heading():
    with pytest.raises(ValueError):
        check_docs_versions.current_version("# Changelog\n\nNothing here.\n")


def test_historical_banner_required(tmp_path: Path):
    report = tmp_path / "docs" / "old-report.md"
    report.parent.mkdir()
    report.write_text("# Old report\n\nSome stale CRITICAL finding.\n", encoding="utf-8")

    errors = check_docs_versions.check_historical_banners(
        tmp_path, ("docs/old-report.md",)
    )
    assert errors and "Status: HISTORICAL" in errors[0]

    report.write_text(
        "# Old report\n\n**Status: HISTORICAL — applies to v0.2.4 only.**\n",
        encoding="utf-8",
    )
    assert check_docs_versions.check_historical_banners(
        tmp_path, ("docs/old-report.md",)
    ) == []


def test_historical_docs_include_legacy_release_docs():
    assert "docs/specification-and-release-index.md" in check_docs_versions.HISTORICAL_DOCS
    assert "docs/release-notes.md" in check_docs_versions.HISTORICAL_DOCS
    assert len(check_docs_versions.HISTORICAL_DOCS) == 7


def test_version_claims_flag_stale_badge_and_declaration(tmp_path: Path):
    readme = tmp_path / "README.md"
    readme.write_text(
        '<img src="https://img.shields.io/badge/version-v0.2.4-green.svg" alt="Version">\n'
        "<!-- current-release: 0.2.4 -->\n",
        encoding="utf-8",
    )
    errors = check_docs_versions.check_version_claims(tmp_path, "0.4.1", ("README.md",))
    assert len(errors) == 2
    assert all("older than current release v0.4.1" in error for error in errors)


def test_version_claims_accept_current_and_newer(tmp_path: Path):
    readme = tmp_path / "README.md"
    readme.write_text(
        "version-v0.4.1\n<!-- current-release: v0.5.0 -->\n", encoding="utf-8"
    )
    assert (
        check_docs_versions.check_version_claims(tmp_path, "0.4.1", ("README.md",))
        == []
    )


def test_release_manifests_and_changelogs_flag_lag_and_drift(tmp_path: Path):
    (tmp_path / "release.yaml").write_text(
        "components:\n"
        "  loza: loza.yaml\n"
        "  spec: spec/loza-spec.yaml\n"
        "  cli: cli/loza-cli.yaml\n",
        encoding="utf-8",
    )
    (tmp_path / "loza.yaml").write_text("name: loza\nversion: 0.4.1\n", encoding="utf-8")
    (tmp_path / "CHANGELOG.md").write_text("## [0.4.1] - 2026-08-27\n", encoding="utf-8")

    (tmp_path / "spec").mkdir()
    (tmp_path / "spec" / "loza-spec.yaml").write_text(
        "name: loza-spec\nversion: 0.4.1\n", encoding="utf-8"
    )
    (tmp_path / "spec" / "CHANGELOG.md").write_text(
        "## [0.3.4] - 2026-08-26\n", encoding="utf-8"
    )

    (tmp_path / "cli").mkdir()
    (tmp_path / "cli" / "loza-cli.yaml").write_text(
        "name: loza-cli\nversion: 0.3.4\n", encoding="utf-8"
    )
    (tmp_path / "cli" / "CHANGELOG.md").write_text(
        "## [0.3.4] - 2026-08-26\n", encoding="utf-8"
    )

    errors = check_docs_versions.check_release_manifests_and_changelogs(tmp_path, "0.4.1")
    assert any("spec/CHANGELOG.md" in e and "0.3.4" in e for e in errors)
    assert any("cli/loza-cli.yaml" in e and "0.3.4" in e for e in errors)

    # Fix both and verify clean pass
    (tmp_path / "spec" / "CHANGELOG.md").write_text(
        "## [0.4.1] - 2026-08-27\n", encoding="utf-8"
    )
    (tmp_path / "cli" / "loza-cli.yaml").write_text(
        "name: loza-cli\nversion: 0.4.1\n", encoding="utf-8"
    )
    (tmp_path / "cli" / "CHANGELOG.md").write_text(
        "## [0.4.1] - 2026-08-27\n", encoding="utf-8"
    )
    assert check_docs_versions.check_release_manifests_and_changelogs(tmp_path, "0.4.1") == []


def test_helm_charts_flag_version_and_app_version_drift(tmp_path: Path):
    chart = tmp_path / "spec" / "charts" / "loza" / "Chart.yaml"
    chart.parent.mkdir(parents=True)
    chart.write_text(
        'apiVersion: v2\nname: loza\nversion: 0.2.6\nappVersion: "0.2.6"\n',
        encoding="utf-8",
    )

    errors = check_docs_versions.check_helm_charts(
        tmp_path, "0.4.1", ("spec/charts/loza/Chart.yaml",)
    )
    assert len(errors) == 2
    assert any("chart version 0.2.6" in e for e in errors)
    assert any("chart appVersion 0.2.6" in e for e in errors)

    chart.write_text(
        'apiVersion: v2\nname: loza\nversion: 0.4.1\nappVersion: "0.4.1"\n',
        encoding="utf-8",
    )
    assert (
        check_docs_versions.check_helm_charts(
            tmp_path, "0.4.1", ("spec/charts/loza/Chart.yaml",)
        )
        == []
    )


def test_compatibility_docs_reject_corrupted_and_unshipped_versions(tmp_path: Path):
    compat = tmp_path / "spec" / "compatibility.md"
    compat.parent.mkdir(parents=True)
    compat.write_text(
        "- Active Schema Version: v0.0.2\n"
        "- PATCH: v0.0.1 -> v0.0.1\n"
        "| Go SDK 1.0.x | supports ingest API v1 |\n",
        encoding="utf-8",
    )

    errors = check_docs_versions.check_compatibility_docs(
        tmp_path, ("spec/compatibility.md",)
    )
    assert any("v0.0.2" in e for e in errors)
    assert any("v0.0.1" in e for e in errors)
    assert any("1.0.x" in e for e in errors)

    compat.write_text(
        "- Active Schema Version: v1\n"
        "- PATCH: v1.0.0 -> v1.0.1\n"
        "| Go SDK 0.4.1 | supports ingest API v1 |\n",
        encoding="utf-8",
    )
    assert (
        check_docs_versions.check_compatibility_docs(
            tmp_path, ("spec/compatibility.md",)
        )
        == []
    )


def test_main_passes_on_real_repository():
    repo_root = SCRIPTS_DIR.parent
    assert check_docs_versions.main(["--root", str(repo_root)]) == 0
