"""Tests for the Cortex documentation drift check."""

from __future__ import annotations

import importlib.util
import shutil
import sys
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = SCRIPTS_DIR.parent
SPEC = importlib.util.spec_from_file_location(
    "check_cortex_docs", SCRIPTS_DIR / "check_cortex_docs.py"
)
assert SPEC is not None and SPEC.loader is not None
check_cortex_docs = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = check_cortex_docs
SPEC.loader.exec_module(check_cortex_docs)


def _clone_fixture_repo(tmp_path: Path) -> Path:
    """Copy Cortex source, configs, and target docs into a temp repo for mutation tests."""
    files = [
        check_cortex_docs.SERVER_GO_REL,
        check_cortex_docs.DEFAULTS_YAML_REL,
        check_cortex_docs.COMPOSE_YAML_REL,
        check_cortex_docs.ROOT_README_REL,
        check_cortex_docs.CORTEX_README_REL,
        check_cortex_docs.EXAMPLES_README_REL,
        check_cortex_docs.SKILL_DOC_REL,
        "cortex/docs/api-reference.md",
    ]
    for rel in files:
        src = REPO_ROOT / rel
        dst = tmp_path / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
    shutil.copytree(REPO_ROOT / "cortex" / "configs" / "sql", tmp_path / "cortex" / "configs" / "sql")
    return tmp_path


def test_extract_routes_reads_real_server_go():
    routes = check_cortex_docs.extract_routes(REPO_ROOT)

    assert ("GET", "/version") in routes
    assert ("GET", "/incidents") in routes
    assert ("GET", "/alerts/monitors") in routes
    assert ("POST", "/alerts/monitors") in routes
    assert ("GET", "/alerts/monitors/{monitor_id}") in routes
    assert ("PUT", "/alerts/monitors/{monitor_id}") in routes
    assert ("DELETE", "/alerts/monitors/{monitor_id}") in routes
    assert ("POST", "/alerts/monitors/{monitor_id}/test") in routes
    assert ("POST", "/alerts/monitors/{monitor_id}/silence") in routes
    assert ("DELETE", "/alerts/monitors/{monitor_id}/silence") in routes
    assert ("GET", "/alerts/monitors/{monitor_id}/history") in routes
    assert ("GET", "/alerts/history") in routes
    assert ("GET", "/alerts/channels") in routes
    assert ("POST", "/alerts/channels") in routes
    assert ("PUT", "/alerts/channels/{channel_id}") in routes
    assert ("DELETE", "/alerts/channels/{channel_id}") in routes
    assert ("POST", "/alerts/channels/{channel_id}/test") in routes
    alert_routes = [r for r in routes if r[1].startswith("/alerts/")]
    assert len(alert_routes) == 15


def test_extract_config_sections_reads_real_defaults_yaml():
    sections = check_cortex_docs.extract_config_sections(REPO_ROOT)

    assert "server" in sections
    assert "storage" in sections
    assert "collector" in sections
    assert "alerts" in sections
    assert len(sections) >= 16


def test_main_passes_on_real_repository():
    assert check_cortex_docs.main(["--root", str(REPO_ROOT)]) == 0


def test_rejects_missing_route_in_api_reference(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    api_ref = repo / "cortex" / "docs" / "api-reference.md"
    lines = [
        line
        for line in api_ref.read_text(encoding="utf-8").splitlines()
        if "/alerts/channels/{channel_id}/test" not in line
    ]
    api_ref.write_text("\n".join(lines) + "\n", encoding="utf-8")

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any(
        "cortex/docs/api-reference.md" in err and "/alerts/channels/{channel_id}/test" in err
        for err in errors
    )


def test_rejects_missing_route_in_cortex_readme_and_skill(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    for rel in ("cortex/README.md", "skills/loza-cortex.md"):
        doc = repo / rel
        lines = [
            line
            for line in doc.read_text(encoding="utf-8").splitlines()
            if "/alerts/history" not in line
        ]
        doc.write_text("\n".join(lines) + "\n", encoding="utf-8")

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any("cortex/README.md" in err and "/alerts/history" in err for err in errors)
    assert any("skills/loza-cortex.md" in err and "/alerts/history" in err for err in errors)


def test_rejects_missing_config_section_in_skill(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    skill = repo / "skills" / "loza-cortex.md"
    lines = [
        line
        for line in skill.read_text(encoding="utf-8").splitlines()
        if not line.startswith("| `alerts`")
    ]
    skill.write_text("\n".join(lines) + "\n", encoding="utf-8")

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any("skills/loza-cortex.md" in err and "`alerts`" in err for err in errors)


def test_rejects_broken_compose_mount(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    compose = repo / "cortex" / "configs" / "docker-compose.yml"
    compose.write_text(
        compose.read_text(encoding="utf-8").replace(
            "./sql:/docker-entrypoint-initdb.d",
            "./configs/sql:/docker-entrypoint-initdb.d",
        ),
        encoding="utf-8",
    )

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any("./configs/sql" in err for err in errors)


def test_rejects_missing_required_compose_env_var_in_cortex_readme(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    readme = repo / "cortex" / "README.md"
    readme.write_text(
        readme.read_text(encoding="utf-8").replace("POSTGRES_PASSWORD", "UNUSED_VAR"),
        encoding="utf-8",
    )

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any("POSTGRES_PASSWORD" in err for err in errors)


def test_rejects_invalid_docker_run_in_root_readme(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    readme = repo / "README.md"
    readme.write_text(
        readme.read_text(encoding="utf-8")
        + "\n```bash\ndocker run --rm -p 9312:9312 astraive/loza-cortex:latest\n```\n",
        encoding="utf-8",
    )

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any("astraive/loza-cortex" in err for err in errors)


def test_rejects_missing_source_of_truth_in_examples_readme(tmp_path: Path):
    repo = _clone_fixture_repo(tmp_path)
    examples = repo / "cortex" / "docs" / "examples" / "README.md"
    examples.write_text(
        examples.read_text(encoding="utf-8").replace(
            "CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false", "CORTEX_DEV=1"
        ),
        encoding="utf-8",
    )

    assert check_cortex_docs.main(["--root", str(repo)]) == 1
    errors = check_cortex_docs.check_docs(repo)
    assert any("CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false" in err for err in errors)
