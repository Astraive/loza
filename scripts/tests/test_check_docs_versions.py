"""Tests for the docs version-drift, historical-banner, link, and Cortex contract check."""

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


def test_discover_skill_docs_includes_markdown_files(tmp_path: Path):
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir()
    (skills_dir / "loza-lql.md").write_text("# LQL\n", encoding="utf-8")
    (skills_dir / "notes.txt").write_text("ignored\n", encoding="utf-8")
    assert check_docs_versions.discover_skill_docs(tmp_path) == ("skills/loza-lql.md",)


def test_loza_query_removed_flags_are_rejected_even_when_combined(tmp_path: Path):
    skill = tmp_path / "skills" / "examples.md"
    skill.parent.mkdir()
    skill.write_text(
        "# LQL\n\n"
        "~~~bash\n"
        "loza query --engine duckdb \\\n"
        "  --raw-sql -q 'SELECT * FROM events'\n"
        "loza query --raw-sql -q 'SELECT * FROM events'\n"
        "~~~\n\n"
        "Inline: `loza query -engine=clickhouse -q 'from events'`\n"
        "Synopsis: `loza query [-q LQL] [--engine duckdb|clickhouse] [--raw-sql]`\n",
        encoding="utf-8",
    )
    errors = check_docs_versions.check_loza_query_flag_usage(tmp_path)
    assert len(errors) == 4
    assert errors[0].endswith("--engine, --raw-sql")
    assert errors[1].endswith("--raw-sql")
    assert errors[2].endswith("--engine")
    assert errors[3].endswith("--engine, --raw-sql")


def test_loza_query_checker_preserves_valid_examples_and_standalone_lql(tmp_path: Path):
    skill = tmp_path / "skills" / "examples.md"
    skill.parent.mkdir()
    skill.write_text(
        "# LQL\n\n"
        "~~~bash\n"
        "loza query --database-connection analytics -q 'from events | limit 10'\n"
        "loza query -q 'from events where event == \"--engine\"'\n"
        "lql query --engine duckdb --raw-sql -q 'SELECT * FROM events'\n"
        "loza query -q 'from events'; lql query --engine duckdb\n"
        "~~~\n\n"
        "Synopsis: `loza query -q LQL [--format table|json|csv]`\n",
        encoding="utf-8",
    )
    assert check_docs_versions.check_loza_query_flag_usage(tmp_path) == []


def test_loza_query_command_position_and_quoted_shell_operators(tmp_path: Path):
    skill = tmp_path / "skills" / "examples.md"
    skill.parent.mkdir()
    skill.write_text(
        "~~~bash\n"
        "loza query -q 'from events' |& lql query --engine duckdb\n"
        "loza query -q 'from events' || lql query --raw-sql\n"
        "echo loza query --engine\n"
        "printf '%s' '|&' loza query --raw-sql\n"
        "loza query -q '|&' --engine duckdb\n"
        "lql query --engine duckdb && LOZA_ENV='prod|west' loza query --raw-sql\n"
        "$ env -- LOZA_ENV=production loza query --engine duckdb\n"
        "loza query -q 'from events' # loza query --raw-sql\n"
        "~~~\n",
        encoding="utf-8",
    )
    errors = check_docs_versions.check_loza_query_flag_usage(tmp_path)
    assert errors == [
        "skills/examples.md:6: 'loza query' example uses removed option(s): --engine",
        "skills/examples.md:7: 'loza query' example uses removed option(s): --raw-sql",
        "skills/examples.md:8: 'loza query' example uses removed option(s): --engine",
    ]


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


def test_lql_skill_doc_rejects_deprecated_engine_and_stale_version(tmp_path: Path):
    skill = tmp_path / "skills" / "loza-lql.md"
    skill.parent.mkdir()
    skill.write_text(
        "# LQL user reference\n\n"
        "The compiler targets DuckDB and ClickHouse. "
        "The checked-in LQL crate is version `0.4.2`.\n\n"
        "```bash\n"
        "loza query --engine duckdb -q 'from events | limit 10'\n"
        "```\n",
        encoding="utf-8",
    )
    errors = check_docs_versions.check_lql_skill_doc(tmp_path)
    assert any("--engine" in error for error in errors), errors
    assert any("--database-connection" in error for error in errors), errors
    assert any("PostgreSQL" in error for error in errors), errors
    assert any("0.4.2" in error for error in errors), errors


def test_lql_skill_doc_accepts_current_reference(tmp_path: Path):
    skill = tmp_path / "skills" / "loza-lql.md"
    skill.parent.mkdir()
    skill.write_text(
        "# LQL user reference\n\n"
        "Targets DuckDB, ClickHouse, and PostgreSQL. "
        "The checked-in LQL crate is version `0.5.1`.\n\n"
        "```bash\n"
        "loza query --database-connection analytics -q 'from events | limit 10'\n"
        "```\n",
        encoding="utf-8",
    )
    assert check_docs_versions.check_lql_skill_doc(tmp_path) == []


def test_cortex_version_flags_stale_readme(tmp_path: Path):
    cortex_dir = tmp_path / "cortex"
    cortex_dir.mkdir()
    (cortex_dir / "loza-cortex.yaml").write_text("name: loza-cortex\nversion: 0.4.1\n", encoding="utf-8")
    (cortex_dir / "README.md").write_text("# Cortex\n\n**Status: v0.2.3 STABLE**\n", encoding="utf-8")

    errors = check_docs_versions.check_cortex_version(tmp_path)
    assert len(errors) == 1
    assert "v0.2.3" in errors[0] and "v0.4.1" in errors[0]

    (cortex_dir / "README.md").write_text("# Cortex\n\n**Status: v0.4.1 STABLE**\n", encoding="utf-8")
    assert check_docs_versions.check_cortex_version(tmp_path) == []


@pytest.mark.parametrize(
    ("content", "expected_token"),
    [
        ('{"type": "subscribe", "filter": {}}', "subscribe"),
        ('{"suggested_remediations": []}', "suggested_remediations"),
        ("Set CORTEX_WS_PORT=9314", "CORTEX_WS_PORT"),
        ("Set CORTEX_GRPC_PORT=9313", "CORTEX_GRPC_PORT"),
        ("| 9314 | Cortex WebSocket |", "9314"),
    ],
)
def test_forbidden_tokens_rejected(tmp_path: Path, content: str, expected_token: str):
    doc = tmp_path / "doc.md"
    doc.write_text(content + "\n", encoding="utf-8")
    errors = check_docs_versions.check_forbidden_tokens(tmp_path, ("doc.md",))
    assert errors
    assert any(expected_token in err for err in errors)


def test_go_contract_keys_reject_unknown_reconstruct_and_ws_fields(tmp_path: Path):
    # Minimal Go contract structs
    (tmp_path / "cortex/internal/models").mkdir(parents=True)
    (tmp_path / "cortex/internal/api").mkdir(parents=True)
    (tmp_path / "spec/transport/contracts").mkdir(parents=True)
    (tmp_path / "cortex/docs").mkdir(parents=True)

    (tmp_path / "cortex/internal/models/reconstruction.go").write_text(
        'package models\ntype IncidentContext struct {\n\tIncidentID string `json:"incident_id"`\n\tSuggestedActions []string `json:"suggested_actions"`\n}\n',
        encoding="utf-8",
    )
    (tmp_path / "cortex/internal/models/incident.go").write_text(
        'package models\ntype Symptom struct {\n\tType string `json:"type"`\n}\n',
        encoding="utf-8",
    )
    (tmp_path / "cortex/internal/models/signature.go").write_text(
        'package models\ntype SimilarIncident struct {\n\tIncidentID string `json:"incident_id"`\n}\n',
        encoding="utf-8",
    )
    (tmp_path / "cortex/internal/models/remediation.go").write_text(
        'package models\ntype Remediation struct {\n\tAction string `json:"action"`\n}\ntype RemediationFeedback struct {\n\tOutcomeCode int `json:"outcome_code"`\n}\n',
        encoding="utf-8",
    )
    (tmp_path / "spec/transport/contracts/contracts.go").write_text(
        'package contracts\ntype WebSocketRequest struct {\n\tAction string `json:"action"`\n}\ntype WebSocketResponse struct {\n\tType string `json:"type,omitempty"`\n\tData any `json:"data,omitempty"`\n}\n',
        encoding="utf-8",
    )
    (tmp_path / "cortex/internal/api/websocket.go").write_text(
        'package api\nfunc (s *Server) executeWebSocketAction() {\n\tswitch req.Action {\n\tcase "healthz":\n\t}\n}\n',
        encoding="utf-8",
    )

    (tmp_path / "cortex/docs/api-reference.md").write_text(
        "### POST /reconstruct\n\n**Response**\n\n```json\n{\"incident_id\": \"inc-1\", \"elapsed_ms\": 10}\n```\n\n"
        "### POST /feedback/remediation\n\n**Request Body**\n\n```json\n{\"action\": \"rollback\"}\n```\n\n"
        "### POST /feedback/incident\n\n**Request Body**\n\n```json\n{\"outcome_code\": 200}\n```\n\n"
        "### GET /ws\n\n```json\n{\"type\": \"subscribe\", \"filter\": {}}\n```\n",
        encoding="utf-8",
    )

    errors = check_docs_versions.check_go_contract_keys(tmp_path)
    assert any("elapsed_ms" in err for err in errors)
    assert any("filter" in err for err in errors)
    assert any("healthz" in err for err in errors)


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
