from __future__ import annotations

import os
import sys
from pathlib import Path
from dataclasses import dataclass, field, fields as dataclass_fields, replace
from typing import Any, Callable, Protocol, cast, runtime_checkable
from urllib.parse import quote

from .duplicate_policy import (
    StrictModeEnforce,
    StrictModeOff,
    StrictModeWarn,
    map_legacy_duplicate_policy,
    parse_strict_mode,
)
from ..sinks.stdout import StdoutSink
from ..generated.spec_contract import (
    LOZA_EVENT_VERSION,
    LOZA_INGEST_API_VERSION,
    LOZA_SPEC_VERSION,
    MAX_ATTRS_DEPTH,
    MAX_ATTR_VALUE_LENGTH,
    MAX_EVENT_BYTES,
)
from .env import get_env, get_env_bool, get_env_int

__all__ = [
    "StrictModeWarn",
    "StrictModeEnforce",
    "StrictModeOff",
    "CanonicalWins",
    "UserWins",
    "FirstWins",
    "LastWins",
    "KeepBoth",
    "ErrorOnDuplicate",
    "ExpandDotKeys",
    "PreserveDotKeys",
    "SnakeCaseKeys",
    "CamelCaseKeys",
    "StatsHandler",
    "DeliveryFailureHandler",
    "AsyncConfig",
    "SecurityConfig",
    "FieldNamingConfig",
    "Config",
    "LOZA_EVENT_VERSION",
    "LOZA_INGEST_API_VERSION",
    "LOZA_SPEC_VERSION",
    "load_layered_config",
    "new_client",
]

CanonicalWins = "canonical_wins"
UserWins = "user_wins"
FirstWins = "first_wins"
LastWins = "last_wins"
KeepBoth = "keep_both"
ErrorOnDuplicate = "error_on_duplicate"

ExpandDotKeys = "expand_dot_keys"
PreserveDotKeys = "preserve_dot_keys"
SnakeCaseKeys = "snake_case_keys"
CamelCaseKeys = "camel_case_keys"


class _Unset:
    """Sentinel for a config field the caller did not specify.

    It behaves like the field's default for ordinary reads (truthiness,
    equality, repr), so the public API is unchanged, but the config merge
    layer can tell "not specified" apart from an explicit ``False``/default
    value by identity. This lets higher-precedence layers explicitly disable
    flags enabled by lower layers.
    """

    __slots__ = ("_default",)

    def __init__(self, default: Any) -> None:
        self._default = default

    def __bool__(self) -> bool:
        return bool(self._default)

    def __eq__(self, other: object) -> bool:
        if other is self:
            return True
        if isinstance(other, _Unset):
            return self._default == other._default
        return self._default == other

    def __hash__(self) -> int:
        return hash(self._default)

    def __repr__(self) -> str:
        return repr(self._default)

    def __copy__(self) -> "_Unset":
        return self

    def __deepcopy__(self, memo: dict) -> "_Unset":
        return self


_UNSET_FALSE = _Unset(False)
_PRESET_TRUE = _Unset(True)
_UNSET_CANONICAL = _Unset(CanonicalWins)
_UNSET_WARN = _Unset(StrictModeWarn)


@runtime_checkable
class StatsHandler(Protocol):
    """Receives logger pipeline telemetry callbacks."""

    def on_emit(self, event: Any) -> None: ...
    def on_drop(self, reason: str) -> None: ...
    def on_error(self, error: Exception) -> None: ...
    def on_collector_ack(self, acks: list, errors: list, request_id: str, deduped: int) -> None: ...


@runtime_checkable
class DeliveryFailureHandler(StatsHandler, Protocol):
    """Optional extension for explicit delivery-failure callbacks."""

    def on_delivery_failed(self, event: Any, error: Exception) -> None: ...


@dataclass(slots=True)
class AsyncConfig:
    enabled: bool = _UNSET_FALSE  # type: ignore[assignment]
    queue_size: int = 8192
    workers: int = 1
    max_batch_bytes: int = 256 * 1024
    flush_interval_ms: int = 5000
    batch_size: int = 100


@dataclass(slots=True)
class SecurityConfig:
    redact_by_default: bool = True
    allow_pii: bool = False
    max_field_bytes: int = MAX_ATTR_VALUE_LENGTH
    max_event_bytes: int = MAX_EVENT_BYTES
    max_attr_count: int = 512
    max_attrs_depth: int = MAX_ATTRS_DEPTH
    drop_oversized_events: bool = True
    # Secret salt for keyed pseudonymization of sensitive values. Kept out of
    # repr() so it is never leaked by logging the config.
    hash_salt: str = field(default="", repr=False)


@dataclass(slots=True)
class FieldNamingConfig:
    policy: str = ExpandDotKeys
    custom_mapper: Callable[[str], str] | None = None


@dataclass(slots=True)
class Config:
    service: str = ""
    alias: str = ""
    version: str = ""
    environment: str = "development"
    region: str = ""
    level: str = "info"
    strict: bool = _UNSET_FALSE  # type: ignore[assignment]
    strict_mode: str = _UNSET_WARN  # type: ignore[assignment]
    sinks: list[Any] = field(default_factory=list)
    collector_endpoint: str = ""
    collector_name: str = ""
    api_key: str = field(default="", repr=False)
    username: str = field(default="", repr=False)
    password: str = field(default="", repr=False)
    duplicate_policy: str = _UNSET_CANONICAL  # type: ignore[assignment]
    schema: Any = None
    sampler: Any = None
    redactor: Any = None
    metrics: Any = None
    stats_handler: Any = None
    async_config: AsyncConfig = field(default_factory=AsyncConfig)
    security: SecurityConfig = field(default_factory=SecurityConfig)
    field_naming: FieldNamingConfig = field(default_factory=FieldNamingConfig)
    checkpoint_emit_immediately: bool = _UNSET_FALSE  # type: ignore[assignment]
    deployment_id: str = ""
    include_host: bool = False
    max_checkpoints: int = 32
    panic_recovery: bool = False
    exit_on_fatal: bool = False
    release: str = ""
    namespace: str = ""
    otel_bridge: bool = False
    retry: bool = False
    timeout: float = 5.0
    logger: Any = None
    _deprecation_warning: str = field(default="", init=False, repr=False, compare=False)
    _preset_strict: bool = field(default=False, repr=False, compare=False)

    @classmethod
    def dev(cls, service: str = "") -> "Config":
        return cls(service=service, environment="development", level="debug", sinks=[StdoutSink()])

    @classmethod
    def production(cls, service: str = "") -> "Config":
        return cls(
            service=service,
            environment="production",
            level="info",
            strict=True,
            _preset_strict=True,
            sinks=[StdoutSink()],
        )

    @classmethod
    def test(cls, service: str = "") -> "Config":
        return cls(service=service, environment="test", level="debug", strict=True, _preset_strict=True, sinks=[])

    def with_service(self, service: str) -> "Config":
        return replace(self, service=service)

    def with_alias(self, alias: str) -> "Config":
        return replace(self, alias=alias)

    def with_version(self, version: str) -> "Config":
        return replace(self, version=version)

    def with_environment(self, environment: str) -> "Config":
        return replace(self, environment=environment)

    def with_region(self, region: str) -> "Config":
        return replace(self, region=region)

    def with_sink(self, sink: Any) -> "Config":
        return replace(self, sinks=[*self.sinks, sink])

    def with_sampler(self, sampler: Any) -> "Config":
        return replace(self, sampler=sampler)

    def with_redactor(self, redactor: Any) -> "Config":
        return replace(self, redactor=redactor)

    def with_metrics(self, metrics: Any) -> "Config":
        return replace(self, metrics=metrics)

    def with_schema(self, schema: Any) -> "Config":
        return replace(self, schema=schema)

    def with_event_schema(self, schema: Any) -> "Config":
        return self.with_schema(schema)

    def with_async(self, enabled: bool) -> "Config":
        return replace(self, async_config=replace(self.async_config, enabled=enabled))

    def with_collector_endpoint(self, endpoint: str) -> "Config":
        return replace(self, collector_endpoint=endpoint)

    def with_collector_name(self, collector_name: str) -> "Config":
        return replace(self, collector_name=collector_name)

    def with_basic_auth(self, username: str, password: str) -> "Config":
        return replace(self, username=username, password=password)

    def with_api_key(self, api_key: str) -> "Config":
        return replace(self, api_key=api_key.strip())

    def with_duplicate_policy(self, policy: str) -> "Config":
        return replace(self, duplicate_policy=policy)

    def with_strict_mode(self, mode: str) -> "Config":
        return replace(self, strict_mode=mode)

    def effective_strict_mode(self, *, warn: bool = False) -> str:
        if self.strict_mode is not _UNSET_WARN:
            if warn and self._deprecation_warning:
                print(self._deprecation_warning, file=sys.stderr)
            return parse_strict_mode(self.strict_mode)
        if self.duplicate_policy is not _UNSET_CANONICAL and self.duplicate_policy is not None:
            mapped = map_legacy_duplicate_policy(self.duplicate_policy)
            if warn:
                print(
                    f"[loza] DEPRECATED: duplicate_policy={self.duplicate_policy!r} is deprecated; "
                    f"mapping to strict_mode={mapped!r}. Use with_strict_mode({mapped!r}) or LOZA_STRICT_MODE instead.",
                    file=sys.stderr,
                )
            return mapped
        if (
            self.strict is not _UNSET_FALSE
            and self.strict is not _PRESET_TRUE
            and not self._preset_strict
            and bool(self.strict)
        ):
            if warn:
                print(
                    "[loza] DEPRECATED: strict=True is deprecated; "
                    "mapping to strict_mode='enforce'. Use with_strict_mode('enforce') or LOZA_STRICT_MODE=enforce instead.",
                    file=sys.stderr,
                )
            return StrictModeEnforce
        return StrictModeWarn

    def with_exit_on_fatal(self, enabled: bool = True) -> "Config":
        return replace(self, exit_on_fatal=enabled)

    def with_release(self, value: str) -> "Config":
        return replace(self, release=value)

    def with_namespace(self, value: str) -> "Config":
        return replace(self, namespace=value)

    def with_otel_bridge(self, value: bool) -> "Config":
        async_config = self.async_config
        if value:
            async_config = replace(async_config, enabled=True)
        return replace(self, otel_bridge=value, async_config=async_config)

    def with_retry(self, value: bool) -> "Config":
        return replace(self, retry=value)

    def with_timeout(self, value: float) -> "Config":
        return replace(self, timeout=value)

    def with_logger(self, value: Any) -> "Config":
        return replace(self, logger=value)

    @classmethod
    def disabled(cls) -> "Config":
        cfg = cls(environment="test", level="fatal", strict=False)
        return cfg

    @classmethod
    def from_env(cls) -> "Config":
        from .config import _apply_env_vars

        return _apply_env_vars(cls())

    def validate(self) -> None:
        if self.collector_endpoint.strip().startswith("loza://"):
            _apply_dsn(self, self.collector_endpoint.strip(), include_credentials=not bool(self.api_key))
        if self.level not in {"debug", "info", "notice", "warn", "error", "fatal"}:
            raise ValueError(f"unsupported level: {self.level}")
        if self.async_config.queue_size <= 0:
            raise ValueError("async queue_size must be positive")
        if self.async_config.workers <= 0:
            raise ValueError("async workers must be positive")
        if self.security.max_event_bytes <= 0:
            raise ValueError("max_event_bytes must be positive")
        if self.strict and not self.service:
            raise ValueError("strict mode requires service")
        if self.strict_mode is not _UNSET_WARN:
            parse_strict_mode(self.strict_mode)
        if self.duplicate_policy is not _UNSET_CANONICAL and self.duplicate_policy is not None:
            map_legacy_duplicate_policy(self.duplicate_policy)
        from .dsn import is_public_dsn_username

        if not self.username and self.password:
            raise ValueError("collector basic auth password requires a username")
        if self.username and not self.password and not is_public_dsn_username(self.username):
            raise ValueError("collector basic auth requires a password unless username is an lz_pub_ capability")
        # Bearer API keys are as sensitive as Basic credentials. A loza:// DSN
        # with tls=false resolves to an http endpoint and is rejected here too.
        if (self.username or self.api_key) and self.collector_endpoint.lower().startswith("http://"):
            from urllib.parse import urlparse

            host = (urlparse(self.collector_endpoint).hostname or "").lower()
            if host not in {"localhost", "127.0.0.1", "::1"}:
                raise ValueError("collector credentials require HTTPS except for local endpoints")
        from .http_client import _validate_auth_requires_https

        _validate_auth_requires_https(
            self.collector_endpoint.strip(), api_key=self.api_key, username=self.username, password=self.password
        )


def _resolve_unset(cfg: Config) -> Config:
    """Replace any still-unset sentinels with their concrete default values."""
    if cfg.strict_mode is _UNSET_WARN:
        if cfg.duplicate_policy is not _UNSET_CANONICAL and cfg.duplicate_policy is not None:
            mapped = map_legacy_duplicate_policy(cfg.duplicate_policy)
            cfg.strict_mode = mapped
            cfg._deprecation_warning = (
                f"[loza] DEPRECATED: duplicate_policy={cfg.duplicate_policy!r} is deprecated; "
                f"mapping to strict_mode={mapped!r}. Use with_strict_mode({mapped!r}) or LOZA_STRICT_MODE instead."
            )
        elif (
            cfg.strict is not _UNSET_FALSE
            and cfg.strict is not _PRESET_TRUE
            and not cfg._preset_strict
            and bool(cfg.strict)
        ):
            cfg.strict_mode = StrictModeEnforce
            cfg._deprecation_warning = (
                "[loza] DEPRECATED: strict=True is deprecated; "
                "mapping to strict_mode='enforce'. Use with_strict_mode('enforce') or LOZA_STRICT_MODE=enforce instead."
            )
        else:
            cfg.strict_mode = StrictModeWarn
    else:
        cfg.strict_mode = parse_strict_mode(cfg.strict_mode)
    if cfg.strict is _UNSET_FALSE:
        cfg.strict = False
    elif cfg.strict is _PRESET_TRUE:
        cfg.strict = True
    if cfg.duplicate_policy is _UNSET_CANONICAL:
        cfg.duplicate_policy = CanonicalWins
    if cfg.checkpoint_emit_immediately is _UNSET_FALSE:
        cfg.checkpoint_emit_immediately = False
    if cfg.async_config.enabled is _UNSET_FALSE:
        cfg.async_config.enabled = False
    return cfg


def _build_validated_config(code_config: Config) -> Config:
    """Run the full 4-layer precedence pipeline (env > code > file > defaults) and return a validated Config."""
    # Step 1: Start with hardcoded defaults
    base = Config()

    # Step 2: Load defaults YAML + user YAML
    defaults_raw: dict[str, Any] = {}
    defaults_path = _find_defaults_path()
    if defaults_path.exists():
        defaults_raw = _parse_simple_yaml(defaults_path.read_text(encoding="utf-8"))
        if defaults_raw.get("duplicate_policy") == CanonicalWins:
            defaults_raw.pop("duplicate_policy", None)
        if defaults_raw.get("strict") is False:
            defaults_raw.pop("strict", None)
    user_path = _find_user_config_path()
    if user_path is not None and user_path.exists():
        defaults_raw = _merge_dicts(defaults_raw, _parse_simple_yaml(user_path.read_text(encoding="utf-8")))

    # Step 3: Apply file config to base (only non-empty values)
    file_cfg = _config_from_mapping(defaults_raw)
    merged = _merge_file_config(base, file_cfg)

    # Step 4: Apply code config (overrides defaults and file config)
    merged = _merge_code_config(merged, code_config)

    # Step 5: Apply env vars (highest precedence per contract)
    merged = _apply_env_vars(merged)

    # Step 6: Collapse unset sentinels to concrete defaults, then validate
    merged = _resolve_unset(merged)
    merged.validate()
    return merged


def load_layered_config() -> Config:
    """Load the full layered config: defaults -> file -> env, validated.

    Uses the same pipeline as :func:`new_client` so exported callers cannot
    receive a silently different, unvalidated configuration.
    """
    return _build_validated_config(Config())


def new_client(code_config: Config):  # -> Logger
    """Create a Logger with 4-layer config precedence: env > code > file > defaults."""
    merged = _build_validated_config(code_config)

    # Install the configured pseudonymization secret, when provided.
    # Without one, pseudonymize.py keeps its random-per-process default.
    if merged.security.hash_salt:
        from .pseudonymize import configure_hash_secret

        configure_hash_secret(merged.security.hash_salt)

    from .logger import Logger

    return Logger(merged)


def _collector_ingest_endpoint(endpoint: str, collector_name: str = "") -> str:
    endpoint = endpoint.strip().rstrip("/")
    if collector_name:
        return f"{endpoint}/collectors/{quote(collector_name, safe='')}/events"
    if endpoint.endswith("/events"):
        return endpoint
    return f"{endpoint}/events"


def _apply_dsn(cfg: Config, raw: str, *, include_credentials: bool = True) -> None:
    from .dsn import parse

    dsn = parse(raw)
    cfg.collector_endpoint = dsn.base_url
    cfg.collector_name = dsn.collector_name
    if dsn.env != "default":
        cfg.environment = dsn.env
    if dsn.service:
        cfg.service = dsn.service
    if include_credentials and dsn.username and not cfg.api_key and not cfg.username:
        cfg.username = dsn.username
        cfg.password = dsn.password


def _resolve_endpoint_source(cfg: Config, raw: str, *, include_credentials: bool) -> None:
    raw = raw.strip()
    if raw.startswith("loza://"):
        _apply_dsn(cfg, raw, include_credentials=include_credentials)
    else:
        cfg.collector_endpoint = raw


def _apply_env_vars(cfg: Config) -> Config:
    """Apply environment variables to config (highest precedence)."""
    dsn_raw = os.getenv("LOZA_DSN", "").strip()
    if dsn_raw:
        _apply_dsn(cfg, dsn_raw, include_credentials=True)

    collector_url = os.getenv("LOZA_COLLECTOR_URL", "").strip()
    collector_endpoint = os.getenv("LOZA_COLLECTOR_ENDPOINT", "").strip()
    if collector_url:
        _resolve_endpoint_source(cfg, collector_url, include_credentials=False)
    elif collector_endpoint:
        _resolve_endpoint_source(cfg, collector_endpoint, include_credentials=False)

    env_map = {
        "LOZA_SERVICE": "service",
        "LOZA_SERVICE_NAME": "service",
        "LOZA_SERVICE_VERSION": "version",
        "LOZA_ENVIRONMENT": "environment",
        "LOZA_REGION": "region",
        "LOZA_LOG_LEVEL": "level",
        "LOZA_API_KEY": "api_key",
        "LOZA_DUPLICATE_POLICY": "duplicate_policy",
        "LOZA_STRICT_MODE": "strict_mode",
    }
    for env_key, cfg_field in env_map.items():
        val = get_env(env_key)
        if val:
            setattr(cfg, cfg_field, val)

    # Strict mode from env
    env_strict = get_env_bool("LOZA_STRICT", default=cfg.strict)
    if env_strict is not cfg.strict or get_env("LOZA_STRICT") != "":
        cfg.strict = env_strict
        cfg._preset_strict = False

    # Async from env
    cfg.async_config.enabled = get_env_bool("LOZA_ASYNC_ENABLED", default=cfg.async_config.enabled)

    # Async queue size
    cfg.async_config.queue_size = get_env_int("LOZA_MAX_BUFFER_SIZE", default=cfg.async_config.queue_size)

    # Batch size (event count)
    cfg.async_config.batch_size = get_env_int("LOZA_BATCH_SIZE", default=cfg.async_config.batch_size)

    # Max event bytes
    cfg.security.max_event_bytes = get_env_int("LOZA_MAX_EVENT_BYTES", default=cfg.security.max_event_bytes)

    # Pseudonymization secret salt
    hash_salt_env = os.getenv("LOZA_HASH_SALT", "").strip()
    if hash_salt_env:
        cfg.security.hash_salt = hash_salt_env

    return cfg


_NESTED_CONFIG_TYPES = {
    "async_config": AsyncConfig,
    "security": SecurityConfig,
    "field_naming": FieldNamingConfig,
}


def _overlay_missing_config_fields(base: Config, overlay: Config, names: tuple[str, ...]) -> None:
    """Copy non-default values for *names* from *overlay* onto *base*.

    The merge helpers used to rely on a hand-written whitelist that omitted the
    nested security/naming objects and several scalar settings, so values set in
    YAML or code were silently discarded. Nested objects are merged field by
    field so values from a lower-precedence layer are preserved unless the
    overlay explicitly changes them. Fields with dedicated handling (endpoints,
    credentials, sinks, plugins, ...) are intentionally not passed in *names*.
    """
    defaults = Config()
    for name in names:
        value = getattr(overlay, name)
        default_value = getattr(defaults, name)
        nested_type = _NESTED_CONFIG_TYPES.get(name)
        if nested_type is not None:
            base_nested = getattr(base, name)
            for nested_field in dataclass_fields(nested_type):
                field_value = getattr(value, nested_field.name)
                if field_value != getattr(default_value, nested_field.name):
                    setattr(base_nested, nested_field.name, field_value)
        elif value != default_value:
            setattr(base, name, value)


_MERGED_EXTRA_FIELDS = (
    "async_config",
    "security",
    "field_naming",
    "deployment_id",
    "include_host",
    "max_checkpoints",
    "panic_recovery",
    "alias",
    "exit_on_fatal",
    "release",
    "namespace",
    "otel_bridge",
    "retry",
    "timeout",
    "logger",
)


def _merge_file_config(base: Config, file_cfg: Config) -> Config:
    """Apply file config values only when base has defaults (empty strings, default values)."""
    if file_cfg.service and not base.service:
        base.service = file_cfg.service
    if file_cfg.version and not base.version:
        base.version = file_cfg.version
    if file_cfg.environment and file_cfg.environment != "development":
        base.environment = file_cfg.environment
    if file_cfg.region and not base.region:
        base.region = file_cfg.region
    if file_cfg.level and file_cfg.level != "info":
        base.level = file_cfg.level
    if file_cfg.strict is not _UNSET_FALSE:
        base.strict = file_cfg.strict
        base._preset_strict = False
    if file_cfg.strict_mode is not _UNSET_WARN:
        base.strict_mode = file_cfg.strict_mode
    if file_cfg.collector_endpoint and not base.collector_endpoint:
        _resolve_endpoint_source(base, file_cfg.collector_endpoint, include_credentials=True)
    if file_cfg.collector_name and not base.collector_name:
        base.collector_name = file_cfg.collector_name
    if file_cfg.api_key and not base.api_key:
        base.api_key = file_cfg.api_key
    if file_cfg.username and not base.username and not base.api_key:
        base.username = file_cfg.username
        base.password = file_cfg.password
    if file_cfg.duplicate_policy is not _UNSET_CANONICAL:
        base.duplicate_policy = file_cfg.duplicate_policy
    if file_cfg.checkpoint_emit_immediately is not _UNSET_FALSE:
        base.checkpoint_emit_immediately = bool(file_cfg.checkpoint_emit_immediately)
    if file_cfg.security.hash_salt and not base.security.hash_salt:
        base.security.hash_salt = file_cfg.security.hash_salt
    _overlay_missing_config_fields(base, file_cfg, _MERGED_EXTRA_FIELDS)
    return base


def _merge_code_config(base: Config, code: Config) -> Config:
    """Apply code config values (highest precedence). Non-default values override.

    Nested config objects are merged a field at a time so that values supplied by
    lower-precedence layers (file/env) are preserved for sub-fields the caller did
    not explicitly override.
    """
    if code.service:
        base.service = code.service
    if code.alias:
        base.alias = code.alias
    if code.version:
        base.version = code.version
    if code.environment and code.environment != "development":
        base.environment = code.environment
    if code.region:
        base.region = code.region
    if code.level and code.level != "info":
        base.level = code.level
    if code.strict is not _UNSET_FALSE:
        base.strict = code.strict
        base._preset_strict = code._preset_strict
    if code.strict_mode is not _UNSET_WARN:
        base.strict_mode = code.strict_mode
    if code.collector_endpoint:
        _resolve_endpoint_source(base, code.collector_endpoint, include_credentials=not bool(code.api_key))
    if code.api_key:
        base.api_key = code.api_key.strip()
    if code.collector_name:
        base.collector_name = code.collector_name
    if code.username and not code.api_key:
        base.username = code.username
        base.password = code.password
    if code.duplicate_policy is not _UNSET_CANONICAL:
        base.duplicate_policy = code.duplicate_policy
    if code.sinks:
        base.sinks = code.sinks
    if code.sampler is not None:
        base.sampler = code.sampler
    if code.redactor is not None:
        base.redactor = code.redactor
    if code.metrics is not None:
        base.metrics = code.metrics
    if code.stats_handler is not None:
        base.stats_handler = code.stats_handler
    if code.schema is not None:
        base.schema = code.schema
    if code.checkpoint_emit_immediately is not _UNSET_FALSE:
        base.checkpoint_emit_immediately = bool(code.checkpoint_emit_immediately)
    if code.deployment_id:
        base.deployment_id = code.deployment_id
    if code.include_host:
        base.include_host = code.include_host
    if code.max_checkpoints != 32:
        base.max_checkpoints = code.max_checkpoints
    if code.panic_recovery:
        base.panic_recovery = code.panic_recovery
    if code.exit_on_fatal:
        base.exit_on_fatal = code.exit_on_fatal
    if code.release:
        base.release = code.release
    if code.namespace:
        base.namespace = code.namespace
    if code.otel_bridge:
        base.otel_bridge = code.otel_bridge
    if code.retry:
        base.retry = code.retry
    if code.timeout != 5.0:
        base.timeout = code.timeout
    if code.logger is not None:
        base.logger = code.logger

    if code.async_config.enabled is not _UNSET_FALSE:
        base.async_config.enabled = bool(code.async_config.enabled)
    if code.async_config.queue_size != 8192:
        base.async_config.queue_size = code.async_config.queue_size
    if code.async_config.workers != 1:
        base.async_config.workers = code.async_config.workers
    if code.async_config.max_batch_bytes != 256 * 1024:
        base.async_config.max_batch_bytes = code.async_config.max_batch_bytes
    if code.async_config.flush_interval_ms != 5000:
        base.async_config.flush_interval_ms = code.async_config.flush_interval_ms
    if code.async_config.batch_size != 100:
        base.async_config.batch_size = code.async_config.batch_size

    if not code.security.redact_by_default:
        base.security.redact_by_default = code.security.redact_by_default
    if code.security.allow_pii:
        base.security.allow_pii = code.security.allow_pii
    if code.security.max_field_bytes != MAX_ATTR_VALUE_LENGTH:
        base.security.max_field_bytes = code.security.max_field_bytes
    if code.security.max_event_bytes != MAX_EVENT_BYTES:
        base.security.max_event_bytes = code.security.max_event_bytes
    if code.security.max_attr_count != 512:
        base.security.max_attr_count = code.security.max_attr_count
    if code.security.max_attrs_depth != MAX_ATTRS_DEPTH:
        base.security.max_attrs_depth = code.security.max_attrs_depth
    if not code.security.drop_oversized_events:
        base.security.drop_oversized_events = code.security.drop_oversized_events
    if code.security.hash_salt:
        base.security.hash_salt = code.security.hash_salt
    _overlay_missing_config_fields(base, code, _MERGED_EXTRA_FIELDS)

    if code.field_naming.policy != ExpandDotKeys:
        base.field_naming.policy = code.field_naming.policy
    if code.field_naming.custom_mapper is not None:
        base.field_naming.custom_mapper = code.field_naming.custom_mapper
    return base


def _find_defaults_path() -> Path:
    override = os.getenv("LOZA_PY_DEFAULTS", "").strip()
    if override:
        return Path(override)
    here = Path(__file__).resolve()
    candidates = [
        here.parents[1] / "loza-py.defaults.yaml",
        here.parents[2] / "loza-py.defaults.yaml",
        here.parents[3] / "loza-py.defaults.yaml",
        Path.cwd() / "loza-py.defaults.yaml",
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[0]


def _find_user_config_path() -> Path | None:
    override = os.getenv("LOZA_PY_CONFIG", "").strip()
    if override:
        return Path(override)
    candidates: list[Path] = [Path.cwd() / ".loza-py.yaml", Path.cwd() / "loza.yaml"]
    try:
        candidates.append(Path.home() / ".loza" / "config.yaml")
    except RuntimeError:
        pass
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return None


def _config_from_mapping(data: dict[str, Any]) -> Config:
    raw_async = data.get("async_config")
    async_map: dict[str, Any] = raw_async if isinstance(raw_async, dict) else {}
    raw_security = data.get("security")
    security_map: dict[str, Any] = raw_security if isinstance(raw_security, dict) else {}
    raw_field = data.get("field_naming")
    field_map: dict[str, Any] = raw_field if isinstance(raw_field, dict) else {}
    raw_strict_mode_val = data.get("strict_mode", data.get("strictMode", _UNSET_WARN))
    if raw_strict_mode_val is False:
        raw_strict_mode: str = StrictModeOff
    elif raw_strict_mode_val is _UNSET_WARN:
        raw_strict_mode = cast(str, _UNSET_WARN)
    else:
        raw_strict_mode = str(raw_strict_mode_val)
    service_val = data.get("service") or data.get("service_name") or ""
    version_val = data.get("version") or data.get("service_version") or ""
    level_val = data.get("level") or data.get("log_level") or "info"
    endpoint_val = data.get("collector_endpoint") or data.get("collector_url") or ""
    return Config(
        service=str(service_val),
        version=str(version_val),
        environment=str(data.get("environment", "development")),
        region=str(data.get("region", "")),
        level=str(level_val),
        strict=cast(bool, _UNSET_FALSE) if "strict" not in data else bool(data["strict"]),
        strict_mode=raw_strict_mode,
        collector_endpoint=str(endpoint_val),
        collector_name=str(data.get("collector_name", "")),
        api_key=str(data.get("api_key", "")),
        username=str(data.get("username", "")),
        password=str(data.get("password", "")),
        duplicate_policy=cast(str, _UNSET_CANONICAL)
        if "duplicate_policy" not in data
        else str(data["duplicate_policy"]),
        checkpoint_emit_immediately=(
            cast(bool, _UNSET_FALSE)
            if "checkpoint_emit_immediately" not in data
            else bool(data["checkpoint_emit_immediately"])
        ),
        deployment_id=str(data.get("deployment_id", "")),
        include_host=bool(data.get("include_host", False)),
        max_checkpoints=int(data.get("max_checkpoints", 32)),
        panic_recovery=bool(data.get("panic_recovery", False)),
        alias=str(data.get("alias", "")),
        exit_on_fatal=bool(data.get("exit_on_fatal", False)),
        release=str(data.get("release", "")),
        namespace=str(data.get("namespace", "")),
        otel_bridge=bool(data.get("otel_bridge", False)),
        retry=bool(data.get("retry", False)),
        timeout=float(data.get("timeout", 5.0)),
        async_config=AsyncConfig(
            enabled=cast(bool, _UNSET_FALSE) if "enabled" not in async_map else bool(async_map["enabled"]),
            queue_size=int(async_map.get("queue_size", 8192)),
            workers=int(async_map.get("workers", 1)),
            max_batch_bytes=int(async_map.get("max_batch_bytes", 256 * 1024)),
            flush_interval_ms=int(async_map.get("flush_interval_ms", 5000)),
            batch_size=int(async_map.get("batch_size", 100)),
        ),
        security=SecurityConfig(
            redact_by_default=bool(security_map.get("redact_by_default", True)),
            allow_pii=bool(security_map.get("allow_pii", False)),
            max_field_bytes=int(security_map.get("max_field_bytes", MAX_ATTR_VALUE_LENGTH)),
            max_event_bytes=int(security_map.get("max_event_bytes", MAX_EVENT_BYTES)),
            max_attr_count=int(security_map.get("max_attr_count", 512)),
            max_attrs_depth=int(security_map.get("max_attrs_depth", MAX_ATTRS_DEPTH)),
            drop_oversized_events=bool(security_map.get("drop_oversized_events", True)),
            hash_salt=str(security_map.get("hash_salt", "")),
        ),
        field_naming=FieldNamingConfig(
            policy=str(field_map.get("policy", ExpandDotKeys)),
            custom_mapper=None,
        ),
    )


def _merge_dicts(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(merged.get(k), dict):
            merged[k] = _merge_dicts(merged[k], v)
        else:
            merged[k] = v
    return merged


def _strip_inline_comment(line: str) -> str:
    """Strip a trailing inline comment without corrupting quoted or token values.

    A ``#`` opens a comment only when it is outside quotes and starts a token
    (at the start of the line or preceded by whitespace). This preserves ``#``
    inside quoted values such as URL fragments and inside unquoted tokens such
    as ``ab#cd``.
    """
    quote: str | None = None
    index = 0
    length = len(line)
    while index < length:
        char = line[index]
        if quote is not None:
            if quote == '"' and char == "\\" and index + 1 < length:
                index += 2  # skip a backslash-escaped character
                continue
            if char == quote:
                # YAML escapes a single quote inside single quotes by doubling it.
                if char == "'" and index + 1 < length and line[index + 1] == "'":
                    index += 2
                    continue
                quote = None
        elif char in ("'", '"'):
            quote = char
        elif char == "#" and (index == 0 or line[index - 1].isspace()):
            return line[:index]
        index += 1
    return line


def _parse_simple_yaml(content: str) -> dict[str, Any]:
    root: dict[str, Any] = {}
    stack: list[tuple[int, dict[str, Any]]] = [(-1, root)]
    for raw_line in content.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        line = _strip_inline_comment(raw_line).rstrip()
        if ":" not in line:
            continue
        key, raw_value = line.lstrip().split(":", 1)
        key = key.strip()
        value = raw_value.strip()
        while len(stack) > 1 and indent <= stack[-1][0]:
            stack.pop()
        current = stack[-1][1]
        if value == "":
            child: dict[str, Any] = {}
            current[key] = child
            stack.append((indent, child))
            continue
        current[key] = _parse_scalar(value)
    return root


_TRUE_SCALARS = frozenset({"true", "yes", "on"})
_FALSE_SCALARS = frozenset({"false", "no", "off"})


def _parse_scalar(value: str) -> Any:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
        value = value[1:-1]
    lower = value.lower()
    if lower in _TRUE_SCALARS:
        return True
    if lower in _FALSE_SCALARS:
        return False
    if value.isdigit():
        return int(value)
    return value
