"""Tests for the docs version-drift, historical-banner, and link check."""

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


def test_discover_skill_docs_includes_markdown_files(tmp_path: Path):
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir()
    (skills_dir / "loza-lql.md").write_text("# LQL\n", encoding="utf-8")
    (skills_dir / "notes.txt").write_text("ignored\n", encoding="utf-8")
    assert check_docs_versions.discover_skill_docs(tmp_path) == ("skills/loza-lql.md",)


def test_loza_query_engine_without_raw_sql_is_flagged(tmp_path: Path):
    skill = tmp_path / "skills" / "loza-lql.md"
    skill.parent.mkdir()
    skill.write_text(
        "# LQL\n\n"
        "```bash\n"
        "loza query --engine duckdb --format table \\\n"
        "  -q 'from events | limit 10'\n"
        "```\n\n"
        "Or inline: `loza query --engine=clickhouse -q 'from events | limit 5'`\n",
        encoding="utf-8",
    )
    errors = check_docs_versions.check_loza_query_engine_usage(tmp_path)
    assert len(errors) == 2
    assert all("--engine" in error and "--raw-sql" in error for error in errors)


def test_loza_query_engine_with_raw_sql_or_without_engine_passes(tmp_path: Path):
    skill = tmp_path / "skills" / "loza-lql.md"
    skill.parent.mkdir()
    skill.write_text(
        "# LQL\n\n"
        "```bash\n"
        "loza query --format table --limit 100 \\\n"
        "  -q 'from events | limit 100'\n"
        "loza query --engine duckdb --raw-sql \\\n"
        "  -q 'SELECT * FROM events LIMIT 10'\n"
        "```\n\n"
        "Synopsis: `loza query [-q LQL] [--engine duckdb|clickhouse] [--raw-sql]`\n",
        encoding="utf-8",
    )
    assert check_docs_versions.check_loza_query_engine_usage(tmp_path) == []


def test_sdk_readme_version_matches_pyproject(tmp_path: Path):
    py_dir = tmp_path / "sdks" / "py"
    py_dir.mkdir(parents=True)
    (py_dir / "pyproject.toml").write_text(
        '[project]\nname = "loza"\nversion = "0.4.1"\n', encoding="utf-8"
    )
    (py_dir / "README.md").write_text(
        "# LOZA Python SDK\n\n**Status**: STABLE (v0.4.0) - Production-ready\n",
        encoding="utf-8",
    )

    errors = check_docs_versions.check_sdk_readme_versions(tmp_path)
    assert len(errors) == 1
    assert "v0.4.0" in errors[0] and "v0.4.1" in errors[0]

    (py_dir / "README.md").write_text(
        "# LOZA Python SDK\n\n**Status**: STABLE (v0.4.1) - Production-ready\n",
        encoding="utf-8",
    )
    assert check_docs_versions.check_sdk_readme_versions(tmp_path) == []


def test_relative_links_catch_missing_and_case_mismatch(tmp_path: Path):
    docs_dir = tmp_path / "sdks" / "py" / "docs"
    docs_dir.mkdir(parents=True)
    (docs_dir / "SECURITY.md").write_text("# Security\n", encoding="utf-8")
    readme = tmp_path / "sdks" / "py" / "README.md"
    readme.write_text(
        "- [ok](docs/SECURITY.md#section)\n"
        "- [ext](https://example.com/foo)\n"
        "- [wrong-case](docs/security.md)\n"
        "- [missing](docs/MISSING.md)\n"
        "```markdown\n"
        "- [ignored-in-fence](docs/NOT_CHECKED.md)\n"
        "```\n",
        encoding="utf-8",
    )

    errors = check_docs_versions.check_relative_links(tmp_path, ("sdks/py/README.md",))
    assert len(errors) == 2
    assert any("docs/security.md" in e for e in errors)
    assert any("docs/MISSING.md" in e for e in errors)


def test_main_passes_on_real_repository():
    repo_root = SCRIPTS_DIR.parent
    assert check_docs_versions.main(["--root", str(repo_root)]) == 0
