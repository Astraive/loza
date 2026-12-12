from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from loza.core import config as core_config

SPEC_ROOT = Path(__file__).resolve().parents[3] / "spec"
MANIFEST_PATH = SPEC_ROOT / "conformance" / "manifest.json"
DEFAULTS_PATH = Path(__file__).resolve().parents[1] / "loza-py.defaults.yaml"


def _clear_loza_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(os.environ):
        if key.startswith("LOZA_"):
            monkeypatch.delenv(key, raising=False)


def _write_yaml(path: Path, mapping: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"{k}: {v}" for k, v in mapping.items()]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _load_config_fixtures() -> dict[str, dict]:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    rel_paths = manifest.get("config_precedence", [])
    assert rel_paths, "manifest.json must declare config_precedence fixtures"
    fixtures: dict[str, dict] = {}
    for rel in rel_paths:
        payload = json.loads((MANIFEST_PATH.parent / rel).resolve().read_text(encoding="utf-8"))
        fixtures[payload["name"]] = payload
    return fixtures


FIXTURES = _load_config_fixtures()


@pytest.mark.parametrize(
    "case",
    FIXTURES["config_precedence_four_layers"]["cases"],
    ids=lambda c: c["id"],
)
def test_config_precedence_four_layers(case: dict, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_loza_env(monkeypatch)
    monkeypatch.setenv("LOZA_PY_DEFAULTS", str(DEFAULTS_PATH))
    home = tmp_path / "home"
    cwd = tmp_path / "cwd"
    home.mkdir()
    cwd.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.chdir(cwd)

    if case["file_config"]:
        _write_yaml(home / ".loza" / "config.yaml", case["file_config"])
    for key, value in case["env"].items():
        monkeypatch.setenv(key, value)

    code_kwargs: dict = {}
    if "service" in case["code_config"]:
        code_kwargs["service"] = case["code_config"]["service"]
    if "collector_url" in case["code_config"]:
        code_kwargs["collector_endpoint"] = case["code_config"]["collector_url"]
    if "environment" in case["code_config"]:
        code_kwargs["environment"] = case["code_config"]["environment"]
    if "level" in case["code_config"]:
        code_kwargs["level"] = case["code_config"]["level"]

    logger = core_config.new_client(core_config.Config(**code_kwargs))
    effective = logger._config

    expected = case["expected"]
    if "service" in expected:
        assert effective.service == expected["service"]
    if "collector_url" in expected:
        assert effective.collector_endpoint == expected["collector_url"]
    if "environment" in expected:
        assert effective.environment == expected["environment"]
    if "level" in expected:
        assert effective.level == expected["level"]


def test_home_config_discovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fx = FIXTURES["home_config_discovery"]
    _clear_loza_env(monkeypatch)
    monkeypatch.setenv("LOZA_PY_DEFAULTS", str(DEFAULTS_PATH))
    home = tmp_path / "home"
    cwd = tmp_path / "cwd"
    home.mkdir()
    cwd.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.chdir(cwd)

    _write_yaml(home / fx["home_relative_path"], fx["home_config"])

    logger_home = core_config.new_client(core_config.Config())
    assert logger_home._config.service == fx["expected_home_only"]["service"]
    assert logger_home._config.collector_endpoint == fx["expected_home_only"]["collector_url"]
    assert logger_home._config.environment == fx["expected_home_only"]["environment"]

    _write_yaml(cwd / "loza.yaml", fx["cwd_config"])
    logger_cwd = core_config.new_client(core_config.Config())
    assert logger_cwd._config.service == fx["expected_with_cwd"]["service"]
    assert logger_cwd._config.collector_endpoint == fx["expected_with_cwd"]["collector_url"]


def test_canonical_env_vars(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fx = FIXTURES["canonical_env_vars"]
    _clear_loza_env(monkeypatch)
    monkeypatch.setenv("LOZA_PY_DEFAULTS", str(DEFAULTS_PATH))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)

    for key, value in fx["canonical_env"].items():
        monkeypatch.setenv(key, value)

    logger = core_config.new_client(core_config.Config())
    assert logger._config.service == fx["expected_canonical"]["service"]
    assert logger._config.level == fx["expected_canonical"]["level"]
    assert logger._config.api_key == fx["expected_canonical"]["api_key"]
    assert logger._config.collector_endpoint == fx["expected_canonical"]["collector_url"]


def test_unprefixed_env_vars_ignored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fx = FIXTURES["canonical_env_vars"]
    _clear_loza_env(monkeypatch)
    monkeypatch.setenv("LOZA_PY_DEFAULTS", str(DEFAULTS_PATH))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)

    for key, value in fx["unprefixed_env"].items():
        monkeypatch.setenv(key, value)

    logger = core_config.new_client(core_config.Config(service="code-svc"))
    assert logger._config.service == "code-svc"
    assert logger._config.api_key == ""
    assert logger._config.level == "info"


def test_default_timeout_5000ms(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fx = FIXTURES["default_timeout"]
    _clear_loza_env(monkeypatch)
    monkeypatch.setenv("LOZA_PY_DEFAULTS", str(DEFAULTS_PATH))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)

    logger = core_config.new_client(core_config.Config(service="timeout-svc"))
    assert int(round(logger._config.timeout * 1000)) == fx["expected_timeout_ms"]


@pytest.mark.parametrize("bad_dsn", FIXTURES["malformed_dsn"]["invalid_dsns"])
def test_malformed_dsn_rejected(bad_dsn: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_loza_env(monkeypatch)
    monkeypatch.setenv("LOZA_PY_DEFAULTS", str(DEFAULTS_PATH))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LOZA_DSN", bad_dsn)

    with pytest.raises(ValueError):
        core_config.new_client(core_config.Config(service="dsn-svc"))
