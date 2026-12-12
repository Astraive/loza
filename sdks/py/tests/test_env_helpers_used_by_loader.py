"""Regression tests: config loader must use the exported env helpers.

``get_env``/``get_env_bool``/``get_env_int`` live in ``loza.core.env`` and are
re-exported from ``loza.config`` via ``from .env import *``. These tests pin
the contract that the unified loader consults the helpers and maps
``LOZA_BATCH_SIZE`` consistently to ``async_config.batch_size``.
"""

from __future__ import annotations

import pytest

import loza.config.config as config_shim
import loza.config.env as config_env_shim
import loza.core.config as config_module
import loza.core.env as core_env
from loza.config.env import (
    ENV_ASYNC_ENABLED,
    ENV_BATCH_SIZE,
    ENV_MAX_BUFFER_SIZE,
    ENV_MAX_EVENT_BYTES,
    ENV_SERVICE_NAME,
    ENV_STRICT,
)


def test_apply_env_vars_uses_get_env(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_get_env(key: str, default: str = "") -> str:
        return "from-helper" if key == ENV_SERVICE_NAME else default

    monkeypatch.setattr(config_module, "get_env", fake_get_env)

    applied = config_module._apply_env_vars(config_module.Config())

    assert applied.service == "from-helper"


def test_apply_env_vars_uses_get_env_bool(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "get_env_bool", lambda key, default=False: True)

    applied = config_module._apply_env_vars(config_module.Config())

    assert applied.strict is True
    assert applied.async_config.enabled is True


def test_apply_env_vars_uses_get_env_int(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "get_env_int", lambda key, default=0: 4321)

    applied = config_module._apply_env_vars(config_module.Config())

    assert applied.async_config.queue_size == 4321
    assert applied.async_config.batch_size == 4321
    assert applied.security.max_event_bytes == 4321


def test_loader_parses_real_env_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ENV_SERVICE_NAME, "svc")
    monkeypatch.setenv(ENV_STRICT, "yes")
    monkeypatch.setenv(ENV_ASYNC_ENABLED, "true")
    monkeypatch.setenv(ENV_MAX_BUFFER_SIZE, "12")
    monkeypatch.setenv(ENV_BATCH_SIZE, "4")
    monkeypatch.setenv(ENV_MAX_EVENT_BYTES, "1024")

    applied = config_module._apply_env_vars(config_module.Config())

    assert applied.service == "svc"
    assert applied.strict is True
    assert applied.async_config.enabled is True
    assert applied.async_config.queue_size == 12
    assert applied.async_config.batch_size == 4
    assert applied.security.max_event_bytes == 1024


def test_config_env_shim_reexports_core_env_helpers() -> None:
    assert config_env_shim.get_env is core_env.get_env
    assert config_env_shim.get_env_bool is core_env.get_env_bool
    assert config_env_shim.get_env_int is core_env.get_env_int
    assert config_shim._apply_env_vars is config_module._apply_env_vars
