"""Tests for the CLI documentation drift check against Go source and LQL."""

from __future__ import annotations

import importlib.util
import shutil
import sys
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = SCRIPTS_DIR.parent
SPEC = importlib.util.spec_from_file_location(
    "check_cli_docs", SCRIPTS_DIR / "check_cli_docs.py"
)
assert SPEC is not None and SPEC.loader is not None
check_cli_docs = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = check_cli_docs
SPEC.loader.exec_module(check_cli_docs)


def _clone_fixture_repo(tmp_path: Path) -> Path:
    """Copy Go CLI source and target docs into a temp repo for mutation tests."""
    shutil.copytree(REPO_ROOT / "cli" / "internal", tmp_path / "cli" / "internal")
    for rel in check_cli_docs.DEFAULT_DOC_FILES:
        src = REPO_ROOT / rel
        dst = tmp_path / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    return tmp_path


def test_extract_cli_spec_reads_real_go_source():
    spec = check_cli_docs.extract_cli_spec(REPO_ROOT)

    assert len(spec.maturity) == 26
    assert set(spec.maturity) <= set(spec.commands)
    assert spec.global_flags == {"--verbose", "--output", "--dsn", "--collector", "--env"}
    assert spec.output_formats == {"csv", "json", "table", "text", "yaml"}
    assert {"keys", "dlq", "cortex", "schema"} <= set(spec.commands)
    assert "quarantine" not in spec.commands
    assert "watch" in spec.commands
    assert "watch" not in spec.maturity
    assert set(spec.commands["dlq"].subcommands) == {"list", "show", "delete", "replay", "replay-all"}
    assert set(spec.commands["keys"].subcommands) == {"create", "revoke", "rotate"}
    assert "-q" in spec.commands["query"].flags
    assert "--raw-sql" not in spec.commands["query"].flags
    assert "--dsn" in spec.commands["query"].flags
    assert {"--metrics", "--cortex", "--probe-ingest"} <= spec.commands["doctor"].flags
    assert "collector_url" in spec.config_top_keys
    assert "collector" in spec.config_top_keys
    assert "collector_endpoint" not in spec.config_top_keys
    assert "LOZA_CLI_CONFIG" in spec.env_vars
    assert "LOZA_COLLECTOR_URL" not in spec.env_vars
    assert spec.commands["collector"].subcommands["run"].passthrough is True
    assert spec.commands["collector"].subcommands["version"].passthrough is False
    assert spec.commands["collector"].subcommands["config"].subcommands["print"].passthrough is True
    assert spec.commands["collector"].subcommands["config"].subcommands["validate"].passthrough is True
    assert spec.commands["cortex"].subcommands["run"].passthrough is True


def test_main_passes_on_real_repository():
    assert check_cli_docs.main(["--root", str(REPO_ROOT)]) == 0


def test_rejects_unknown_flag_in_docs(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    getting_started = repo / "docs" / "getting-started.md"
    getting_started.write_text(
        getting_started.read_text(encoding="utf-8")
        + "\n```bash\nloza query --event order.created --last 10\n```\n",
        encoding="utf-8",
    )

    assert check_cli_docs.main(["--root", str(repo)]) == 1
    errors = check_cli_docs.check_docs(repo)
    assert any("--event" in err for err in errors)
    assert any("--last" in err for err in errors)


def test_rejects_missing_command_and_wrong_maturity_in_readme(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    readme = repo / "README.md"
    text = readme.read_text(encoding="utf-8")
    # Remove dlq row and change status maturity to beta.
    lines = [line for line in text.splitlines() if not line.startswith("| `dlq`")]
    mutated = "\n".join(lines).replace(
        "| `status`     | stable", "| `status`     | beta"
    )
    readme.write_text(mutated + "\n", encoding="utf-8")

    assert check_cli_docs.main(["--root", str(repo)]) == 1
    errors = check_cli_docs.check_docs(repo)
    assert any("missing command(s): dlq" in err for err in errors)
    assert any("maturity for 'status'" in err for err in errors)


def test_rejects_missing_command_in_cli_docs(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    commands_md = repo / "cli" / "docs" / "commands.md"
    lines = [
        line
        for line in commands_md.read_text(encoding="utf-8").splitlines()
        if "`loza keys" not in line
    ]
    commands_md.write_text("\n".join(lines) + "\n", encoding="utf-8")

    assert check_cli_docs.main(["--root", str(repo)]) == 1
    errors = check_cli_docs.check_docs(repo)
    assert any("cli/docs/commands.md" in err and "keys" in err for err in errors)


def test_rejects_fabricated_config_key_and_env_var(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    cli_gs = repo / "cli" / "docs" / "getting-started.md"
    cli_gs.write_text(
        cli_gs.read_text(encoding="utf-8")
        + "\n```yaml\ncollector_endpoint:\n  url: https://collector.loza.dev\n```\n"
        + "\n```bash\nexport LOZA_COLLECTOR_URL=https://collector.loza.dev\n```\n",
        encoding="utf-8",
    )

    assert check_cli_docs.main(["--root", str(repo)]) == 1
    errors = check_cli_docs.check_docs(repo)
    assert any("LOZA_COLLECTOR_URL" in err for err in errors)
    assert any("unknown CLI config YAML key 'collector_endpoint'" in err for err in errors)


def test_rejects_fabricated_global_flag(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    ref_md = repo / "cli" / "docs" / "command-reference.md"
    text = ref_md.read_text(encoding="utf-8").replace(
        "| `--verbose` | Enable verbose output |",
        "| `--verbose` | Enable verbose output |\n| `--no-color` | Disable color |",
    )
    ref_md.write_text(text, encoding="utf-8")

    assert check_cli_docs.main(["--root", str(repo)]) == 1
    errors = check_cli_docs.check_docs(repo)
    assert any("fabricated global flag '--no-color'" in err for err in errors)


def test_rejects_invalid_unpiped_lql_query(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    skill = repo / "skills" / "loza-cli.md"
    text = skill.read_text(encoding="utf-8").replace(
        'from events | where service = $service and level = "error" | limit 100',
        'from events where service = $service and level = "error" limit 100',
    )
    skill.write_text(text, encoding="utf-8")

    assert check_cli_docs.main(["--root", str(repo)]) == 1
    errors = check_cli_docs.check_docs(repo)
    assert any("stages must be separated with '|'" in err for err in errors)


@pytest.mark.parametrize(
    "query",
    [
        "FROM events",
        'FROM events | WHERE event = "order.created" | LIMIT 10',
        'FROM events | WHERE service = $service AND level = "error" | LIMIT 100',
        'FROM events | WHERE event = "order.created" AND attrs.total_cents > 5000 | LIMIT 5',
    ],
)
def test_accepts_valid_lql_queries(query: str):
    assert check_cli_docs.check_lql_syntax_builtin(query) is None
