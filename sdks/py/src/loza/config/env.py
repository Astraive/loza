"""Compatibility re-exports for environment variable helpers."""

from __future__ import annotations

from ..core.env import (
    ENV_ASYNC_ENABLED,
    ENV_BATCH_SIZE,
    ENV_COLLECTOR_API_KEY,
    ENV_COLLECTOR_API_KEY_HEADER,
    ENV_COLLECTOR_ENDPOINT,
    ENV_COLLECTOR_URL,
    ENV_DUPLICATE_POLICY,
    ENV_ENVIRONMENT,
    ENV_LOG_LEVEL,
    ENV_MAX_BUFFER_SIZE,
    ENV_MAX_EVENT_BYTES,
    ENV_REGION,
    ENV_SERVICE_NAME,
    ENV_SERVICE_VERSION,
    ENV_STRICT,
    ENV_STRICT_MODE,
    get_env,
    get_env_bool,
    get_env_int,
)

__all__ = [
    "ENV_SERVICE_NAME",
    "ENV_SERVICE_VERSION",
    "ENV_ENVIRONMENT",
    "ENV_REGION",
    "ENV_LOG_LEVEL",
    "ENV_COLLECTOR_URL",
    "ENV_COLLECTOR_ENDPOINT",
    "ENV_DUPLICATE_POLICY",
    "ENV_STRICT_MODE",
    "ENV_STRICT",
    "ENV_ASYNC_ENABLED",
    "ENV_MAX_BUFFER_SIZE",
    "ENV_BATCH_SIZE",
    "ENV_MAX_EVENT_BYTES",
    "ENV_COLLECTOR_API_KEY",
    "ENV_COLLECTOR_API_KEY_HEADER",
    "get_env",
    "get_env_bool",
    "get_env_int",
]
