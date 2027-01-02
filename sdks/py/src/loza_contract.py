from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Iterable

CONTRACT: dict[str, Any] = {
  "product_version": "0.4.1",
  "spec_version": "v1",
  "api_version": "v1",
  "event_version": "v1",
  "schemas": {
  "event": "spec/schemas/json/event.schema.json",
  "event_strict": "spec/schemas/json/event.strict.schema.json",
  "event_loose": "spec/schemas/json/event.loose.schema.json",
  "ingest_envelope": "spec/schemas/json/ingest.schema.json",
  "collector_response": "spec/schemas/json/collector-response.schema.json"
},
  "required_fields": [
  "schema_version",
  "event_version",
  "event_id",
  "timestamp",
  "service",
  "event",
  "kind"
],
  "allowed_top_level_fields": [
  "attrs",
  "checkpoints",
  "collector",
  "delivery_attempts",
  "deployment",
  "duration_ms",
  "environment",
  "error",
  "errors",
  "event",
  "event_id",
  "event_state",
  "event_version",
  "finished_at",
  "groups",
  "http",
  "incident_id",
  "kind",
  "level",
  "links",
  "message",
  "method",
  "organization",
  "outcome",
  "parent_span_id",
  "partial",
  "partial_reason",
  "path",
  "pii",
  "processes",
  "redaction",
  "release",
  "request_id",
  "resource",
  "route",
  "sampling",
  "schema_version",
  "sdk",
  "service",
  "source",
  "span_id",
  "started_at",
  "status_code",
  "tenant",
  "timers",
  "timestamp",
  "trace_flags",
  "trace_id",
  "user",
  "version",
  "workspace"
],
  "canonical_fields": [
  "attrs",
  "checkpoints",
  "collector",
  "delivery_attempts",
  "deployment",
  "duration_ms",
  "environment",
  "error",
  "errors",
  "event",
  "event_id",
  "event_state",
  "event_version",
  "finished_at",
  "groups",
  "http",
  "incident_id",
  "kind",
  "level",
  "links",
  "message",
  "method",
  "organization",
  "outcome",
  "parent_span_id",
  "partial",
  "partial_reason",
  "path",
  "pii",
  "processes",
  "redaction",
  "release",
  "request_id",
  "resource",
  "route",
  "sampling",
  "schema_version",
  "sdk",
  "service",
  "source",
  "span_id",
  "started_at",
  "status_code",
  "tenant",
  "timers",
  "timestamp",
  "trace_flags",
  "trace_id",
  "user",
  "version",
  "workspace"
],
  "enums": {
  "schema_versions": [
  "v1"
],
  "event_versions": [
  "v1"
],
  "kinds": [
  "event",
  "http",
  "job",
  "queue",
  "cli",
  "cron",
  "log",
  "checkpoint",
  "agent",
  "ai"
],
  "levels": [
  "debug",
  "info",
  "notice",
  "warn",
  "error",
  "fatal"
],
  "outcomes": [
  "success",
  "error",
  "partial",
  "abandoned",
  "retried",
  "cancelled",
  "timeout",
  "skipped",
  "rejected",
  "quarantined",
  "unknown"
],
  "partial_reasons": [
  "not_finished",
  "process_exit",
  "timeout",
  "panic",
  "collector_unavailable"
],
  "event_states": [
  "created",
  "active",
  "finished",
  "emitting",
  "emitted",
  "invalid",
  "dropped",
  "emit_failed",
  "spooled",
  "dlq_written",
  "failed_validation",
  "delivery_failed"
],
  "source_sdks": [
  "loza-cli",
  "loza-go",
  "loza-js",
  "loza-py",
  "loza-rs"
]
},
  "collector_statuses": [
  "accepted",
  "partial",
  "rejected",
  "invalid",
  "quarantined"
],
  "collector_ack_statuses": [
  "accepted",
  "rejected",
  "invalid",
  "quarantined"
],
  "aliases": {
  "event_type": "event"
},
  "alias_policy": {
  "strict_mode": "reject_before_normalization",
  "loose_mode": "normalize_then_use"
},
  "strict_mode": {
  "allow_unknown_top_level_fields": False,
  "allow_aliases": False,
  "enforce_required_fields": True,
  "enforce_enums": True,
  "enforce_status_codes": True,
  "enforce_timestamps": True,
  "normalize_aliases": False
},
  "loose_mode": {
  "allow_unknown_top_level_fields": True,
  "allow_aliases": True,
  "enforce_required_fields": True,
  "enforce_enums": True,
  "normalize_aliases": True
},
  "validation_modes": {
  "off": {
  "name": "off",
  "description": "Accept everything, still normalize payload",
  "accept_all": True,
  "normalize": True,
  "validate": False,
  "reject_on_failure": False
},
  "warn": {
  "name": "warn",
  "description": "Accept and report schema issues as warnings",
  "accept_all": True,
  "normalize": True,
  "validate": True,
  "reject_on_failure": False
},
  "enforce": {
  "name": "enforce",
  "description": "Reject invalid events, accept valid ones only",
  "accept_all": False,
  "normalize": True,
  "validate": True,
  "reject_on_failure": True
},
  "quarantine": {
  "name": "quarantine",
  "description": "Store invalid events separately in quarantine, accept valid ones",
  "accept_all": False,
  "normalize": True,
  "validate": True,
  "reject_on_failure": False,
  "quarantine_on_failure": True
},
  "strict": {
  "name": "strict",
  "description": "Reject unknown fields, aliases, and enforce all constraints",
  "allow_aliases": False,
  "allow_unknown_top_level_fields": False,
  "reject_on_failure": True
},
  "loose": {
  "name": "loose",
  "description": "Accept aliases and some unknown fields, normalize before validation",
  "allow_aliases": True,
  "allow_unknown_top_level_fields": True
}
},
  "wire_formats": [
  "json",
  "jsonl",
  "protobuf"
],
  "transport": {
  "default_content_type": "application/json",
  "default_encoding": "gzip",
  "default_compression": True,
  "default_ndjson": False,
  "default_batch_size": 100,
  "default_flush_interval_ms": 5000,
  "default_max_retries": 3,
  "default_total_attempts": 4,
  "default_base_delay_ms": 100,
  "default_max_delay_ms": 30000,
  "default_timeout_ms": 5000,
  "retryable_http_statuses": [
  429,
  503
],
  "retryable_network_errors": [
  "timeout",
  "connection_refused",
  "connection_reset",
  "eof",
  "dns",
  "temporary"
],
  "retry_after_clamp_min_ms": 0,
  "quarantined_partial_policy": "success_when_only_quarantined"
},
  "limits": {
  "max_event_size_bytes": 65536,
  "max_batch_events": 1000,
  "max_batch_size_bytes": 1048576,
  "max_collector_response_bytes": 10485760,
  "max_attrs_depth": 8,
  "max_attr_key_length": 128,
  "max_attr_value_length": 4096,
  "max_error_stack_length": 16384
},
  "collector_routes": {
  "scope_prefix": "/collectors/{collector}",
  "max_response_bytes": 10485760,
  "routes": {
  "ingest": {
  "method": "POST",
  "path": "/events",
  "scope": "dataRoute"
},
  "ingest_legacy": {
  "method": "POST",
  "path": "/ingest",
  "scope": "dataRoute"
},
  "ingest_batch": {
  "method": "POST",
  "path": "/events/batch",
  "scope": "dataRoute"
},
  "ingest_ndjson": {
  "method": "POST",
  "path": "/events/ndjson",
  "scope": "dataRoute"
},
  "validate": {
  "method": "POST",
  "path": "/validate",
  "scope": "dataRoute"
},
  "otlp_logs": {
  "method": "POST",
  "path": "/otlp/logs",
  "scope": "dataRoute"
},
  "v1_logs": {
  "method": "POST",
  "path": "/v1/logs",
  "scope": "dataRoute"
},
  "v1_traces": {
  "method": "POST",
  "path": "/v1/traces",
  "scope": "dataRoute"
},
  "v1_metrics": {
  "method": "POST",
  "path": "/v1/metrics",
  "scope": "dataRoute"
},
  "health": {
  "method": "GET",
  "path": "/health",
  "scope": "public"
},
  "healthz": {
  "method": "GET",
  "path": "/healthz",
  "scope": "public"
},
  "ready": {
  "method": "GET",
  "path": "/ready",
  "scope": "public"
},
  "readyz": {
  "method": "GET",
  "path": "/readyz",
  "scope": "public"
},
  "version": {
  "method": "GET",
  "path": "/version",
  "scope": "public"
},
  "status": {
  "method": "GET",
  "path": "/status",
  "scope": "dataRoute"
},
  "sinks_list": {
  "method": "GET",
  "path": "/sinks",
  "scope": "dataRoute"
},
  "sink_get": {
  "method": "GET",
  "path": "/sinks/{name}",
  "scope": "dataRoute"
},
  "sinks_test": {
  "method": "POST",
  "path": "/sinks/{name}/test",
  "scope": "globalRoute"
},
  "schema_list": {
  "method": "GET",
  "path": "/schema",
  "scope": "dataRoute"
},
  "schema_fields": {
  "method": "GET",
  "path": "/schema/fields",
  "scope": "dataRoute"
},
  "schema_check": {
  "method": "POST",
  "path": "/schema/check",
  "scope": "dataRoute"
},
  "schema_diff": {
  "method": "POST",
  "path": "/schema/diff",
  "scope": "dataRoute"
},
  "schema_publish": {
  "method": "POST",
  "path": "/schema/publish",
  "scope": "globalRoute"
},
  "schema_blueprint_list": {
  "method": "GET",
  "path": "/schema/blueprint",
  "scope": "dataRoute"
},
  "schema_blueprint_publish": {
  "method": "POST",
  "path": "/schema/blueprint",
  "scope": "globalRoute"
},
  "query": {
  "method": "POST",
  "path": "/query",
  "scope": "dataRoute"
},
  "query_lql": {
  "method": "POST",
  "path": "/lql/query",
  "scope": "dataRoute"
},
  "database_connections": {
  "method": "GET",
  "path": "/database/connections",
  "scope": "dataRoute"
},
  "database_connection_test": {
  "method": "POST",
  "path": "/database/connections/{name}/test",
  "scope": "dataRoute"
},
  "database_query": {
  "method": "POST",
  "path": "/database/query",
  "scope": "dataRoute"
},
  "error_groups_triage_list": {
  "method": "GET",
  "path": "/error-groups/triage",
  "scope": "dataRoute"
},
  "error_group_triage_upsert": {
  "method": "PUT",
  "path": "/error-groups/{fingerprint}/triage",
  "scope": "dataRoute"
},
  "tail": {
  "method": "GET",
  "path": "/tail",
  "scope": "dataRoute"
},
  "replay": {
  "method": "POST",
  "path": "/replay",
  "scope": "globalRoute"
},
  "audit_pii": {
  "method": "POST",
  "path": "/audit/pii",
  "scope": "globalRoute"
},
  "policy_validate": {
  "method": "POST",
  "path": "/policy/validate",
  "scope": "dataRoute"
},
  "retention_apply": {
  "method": "POST",
  "path": "/retention/apply",
  "scope": "globalRoute"
},
  "keys_create": {
  "method": "POST",
  "path": "/keys",
  "scope": "dataRoute"
},
  "keys_revoke": {
  "method": "DELETE",
  "path": "/keys/{id}",
  "scope": "dataRoute"
},
  "keys_revoke_post": {
  "method": "POST",
  "path": "/keys/{id}/revoke",
  "scope": "dataRoute"
},
  "keys_rotate": {
  "method": "POST",
  "path": "/keys/{id}/rotate",
  "scope": "dataRoute"
},
  "delete_event": {
  "method": "DELETE",
  "path": "/events/{event_id}",
  "scope": "dataRoute"
},
  "delete_by_tenant": {
  "method": "DELETE",
  "path": "/events/by-tenant/{tenant_id}",
  "scope": "dataRoute"
},
  "delete_by_user": {
  "method": "DELETE",
  "path": "/events/by-user/{user_id}",
  "scope": "dataRoute"
},
  "dlq_list": {
  "method": "GET",
  "path": "/dlq",
  "scope": "globalRoute"
},
  "dlq_replay_all": {
  "method": "POST",
  "path": "/dlq/replay",
  "scope": "globalRoute"
},
  "dlq_read": {
  "method": "GET",
  "path": "/dlq/{id}",
  "scope": "globalRoute"
},
  "dlq_replay": {
  "method": "POST",
  "path": "/dlq/{id}/replay",
  "scope": "globalRoute"
},
  "dlq_delete": {
  "method": "DELETE",
  "path": "/dlq/{id}",
  "scope": "globalRoute"
},
  "ws_ticket": {
  "method": "POST",
  "path": "/ws/ticket",
  "scope": "dataRoute"
},
  "ws_tail": {
  "method": "GET",
  "path": "/ws/tail",
  "scope": "dataRoute"
}
}
},
  "fixtures": {
  "version": "v1",
  "product_version": "0.4.1",
  "strict_schema": "../schemas/json/event.strict.schema.json",
  "loose_schema": "../schemas/json/event.loose.schema.json",
  "valid": [
  "valid/http_success.json",
  "valid/http_error.json",
  "valid/job_success.json",
  "valid/queue_retry.json",
  "valid/cron_run.json",
  "valid/partial_abandoned.json",
  "valid/cli_run.json",
  "valid/duplicate_fields.json",
  "valid/minimal_event.json",
  "valid/error_event.json",
  "valid/trace_context_event.json",
  "valid/agent_run.json",
  "valid/rag_query.json",
  "valid/release_field.json",
  "valid/notice_level.json"
],
  "loose_only_valid": [
  "valid/loose_event_type_alias.json"
],
  "invalid": [
  "invalid/missing_event_id.json",
  "invalid/missing_versions.json",
  "invalid/bad_timestamp.json",
  "invalid/bad_duration.json",
  "invalid/invalid_enum_values.json"
],
  "strict_only_invalid": [
  "invalid/strict_event_type_alias.json"
],
  "invalid_ingest": [
  "invalid/bad_ingest_events_array.json"
],
  "invalid_collector_response": [
  "invalid/bad_collector_status.json"
],
  "invalid_limits": [
  "invalid/oversized.json"
],
  "emitted_shape": [
  "emitted-shape/structured_http_success.json"
],
  "collector_ack_behavior": [
  "valid/collector_ack.json",
  "collector-acks/accepted_clean.json",
  "collector-acks/accepted_duplicate.json",
  "collector-acks/partial_invalid.json",
  "collector-acks/retryable_rate_limited.json",
  "collector-acks/partial_quarantined.json"
],
  "ingest_envelopes": [
  "ingest-envelopes/single_event_json.json",
  "ingest-envelopes/wrapped_batch_json.json",
  "ingest-envelopes/ndjson_ingest.json"
],
  "config_precedence": [
  "../fixtures/config/precedence.json",
  "../fixtures/config/home_config_discovery.json",
  "../fixtures/config/canonical_env_vars.json",
  "../fixtures/config/default_timeout.json",
  "../fixtures/config/malformed_dsn.json"
],
  "sdk_equivalence": [
  "../fixtures/sdk-equivalence/canonical_event.json"
],
  "behavioral_batching": [
  "../fixtures/behavioral/batching_flush_envelope.json"
],
  "behavioral_retries": [
  "../fixtures/behavioral/retries_transient_recovery.json"
],
  "behavioral_redaction": [
  "../fixtures/behavioral/redaction_sensitive_keys.json"
],
  "behavioral_context_propagation": [
  "../fixtures/behavioral/context_propagation_trace.json"
],
  "behavioral_idempotency": [
  "../fixtures/behavioral/idempotency_duplicate_finish_emit.json"
],
  "behavioral_error_handling": [
  "../fixtures/behavioral/error_handling_finish_error.json",
  "../fixtures/behavioral/error_handling_canonical_fields.json"
],
  "behavioral_config_precedence": [
  "../fixtures/behavioral/config_precedence_override.json"
],
  "behavioral_flush_shutdown": [
  "../fixtures/behavioral/flush_shutdown_drain.json"
],
  "fixtures_by_coverage": {
  "http_success.json": "Standard HTTP event with all canonical fields",
  "http_error.json": "HTTP error response event",
  "error_event.json": "Error/exception event with stack trace",
  "job_success.json": "Background job success event",
  "queue_retry.json": "Queue/retry event",
  "cron_run.json": "Cron/scheduled task event",
  "partial_abandoned.json": "Partial/abandoned outcome event",
  "cli_run.json": "CLI/process event",
  "collector_ack.json": "Collector acknowledgment response payload",
  "duplicate_fields.json": "Canonical duplicate field handling test",
  "minimal_event.json": "Minimal valid event (required fields only)",
  "loose_event_type_alias.json": "Legacy event_type alias accepted only in loose mode",
  "strict_event_type_alias.json": "Legacy event_type alias rejected in strict mode",
  "missing_versions.json": "Missing schema/event versions should fail event validation",
  "bad_ingest_events_array.json": "Ingest envelope with non-array events should fail ingest schema",
  "bad_collector_status.json": "Collector response with unsupported status should fail collector schema",
  "trace_context_event.json": "Distributed trace context propagation",
  "agent_run.json": "AI agent run event with agent kind and processes",
  "rag_query.json": "RAG pipeline query event with ai kind",
  "release_field.json": "Event with release and trace_flags fields",
  "notice_level.json": "Event with notice level",
  "structured_http_success.json": "Cross-SDK emitted payload layout with structured groups and finished event_state",
  "accepted_clean.json": "Collector sink should treat clean accepted acknowledgements as success",
  "accepted_duplicate.json": "Collector sink should treat duplicate accepted acknowledgements as success",
  "partial_invalid.json": "Collector sink should fail on partial invalid acknowledgements",
  "retryable_rate_limited.json": "Collector sink should fail on retryable/rate-limited responses",
  "single_event_json.json": "Collector accepts a single-event JSON ingest payload",
  "wrapped_batch_json.json": "Canonical wrapped batch envelope generated by SDK sinks",
  "ndjson_ingest.json": "Collector accepts NDJSON ingest payloads",
  "precedence.json": "Four-layer configuration precedence: LOZA_* env vars > SDK code config > user config file > built-in defaults",
  "home_config_discovery.json": "User config discovery for ~/.loza/config.yaml and working-directory loza.yaml",
  "canonical_env_vars.json": "Canonical LOZA_* environment variable names and rejection of unprefixed vars",
  "default_timeout.json": "Default HTTP timeout of 5000ms across all SDKs",
  "malformed_dsn.json": "Malformed LOZA_DSN values return configuration errors across all SDKs",
  "canonical_event.json": "Cross-SDK canonical event equivalence payload",
  "batching_flush_envelope.json": "Behavioral contract for multi-event batching and wrapped envelope delivery",
  "retries_transient_recovery.json": "Behavioral contract for retrying transient 503 collector failures",
  "redaction_sensitive_keys.json": "Behavioral contract for default redaction of sensitive attribute keys",
  "context_propagation_trace.json": "Behavioral contract for distributed trace and request correlation propagation",
  "idempotency_duplicate_finish_emit.json": "Behavioral contract for rejecting duplicate finish and emit calls",
  "error_handling_finish_error.json": "Behavioral contract for error outcome and error message capture",
  "error_handling_canonical_fields.json": "Behavioral contract for canonical error fields, retriable key, 16384 stack limit, and level=error",
  "config_precedence_override.json": "Behavioral contract for explicit config overriding environment variables",
  "flush_shutdown_drain.json": "Behavioral contract for draining queued events on flush and shutdown"
}
},
  "paths": {
  "event_schema": "schemas/json/event.schema.json",
  "strict_schema": "schemas/json/event.strict.schema.json",
  "loose_schema": "schemas/json/event.loose.schema.json",
  "ingest_schema": "schemas/json/ingest.schema.json",
  "collector_response_schema": "schemas/json/collector-response.schema.json",
  "collector_routes": "collector-routes.json",
  "manifest": "conformance/manifest.json"
}
}
LOZA_SPEC_VERSION: str = CONTRACT['spec_version']
LOZA_INGEST_API_VERSION: str = CONTRACT['api_version']
LOZA_EVENT_VERSION: str = CONTRACT['event_version']
MAX_EVENT_BYTES: int = CONTRACT['limits']['max_event_size_bytes']
MAX_BATCH_EVENTS: int = CONTRACT['limits']['max_batch_events']
MAX_BATCH_BYTES: int = CONTRACT['limits']['max_batch_size_bytes']
MAX_COLLECTOR_RESPONSE_BYTES: int = CONTRACT['limits']['max_collector_response_bytes']
MAX_ATTRS_DEPTH: int = CONTRACT['limits']['max_attrs_depth']
MAX_ATTR_KEY_LENGTH: int = CONTRACT['limits']['max_attr_key_length']
MAX_ATTR_VALUE_LENGTH: int = CONTRACT['limits']['max_attr_value_length']
MAX_ERROR_STACK_LENGTH: int = CONTRACT['limits']['max_error_stack_length']
COLLECTOR_SCOPE_PREFIX: str = CONTRACT['collector_routes']['scope_prefix']
COLLECTOR_ROUTES: dict[str, dict[str, str]] = CONTRACT['collector_routes']['routes']
TRANSPORT_DEFAULTS: dict[str, Any] = CONTRACT['transport']
DEFAULT_CONTENT_TYPE: str = TRANSPORT_DEFAULTS['default_content_type']
DEFAULT_ENCODING: str = TRANSPORT_DEFAULTS['default_encoding']
DEFAULT_COMPRESSION: bool = TRANSPORT_DEFAULTS['default_compression']
DEFAULT_NDJSON: bool = TRANSPORT_DEFAULTS['default_ndjson']
DEFAULT_BATCH_SIZE: int = TRANSPORT_DEFAULTS['default_batch_size']
DEFAULT_FLUSH_INTERVAL_MS: int = TRANSPORT_DEFAULTS['default_flush_interval_ms']
DEFAULT_MAX_RETRIES: int = TRANSPORT_DEFAULTS['default_max_retries']
DEFAULT_TOTAL_ATTEMPTS: int = TRANSPORT_DEFAULTS['default_total_attempts']
DEFAULT_BASE_DELAY_MS: int = TRANSPORT_DEFAULTS['default_base_delay_ms']
DEFAULT_MAX_DELAY_MS: int = TRANSPORT_DEFAULTS['default_max_delay_ms']
DEFAULT_TIMEOUT_MS: int = TRANSPORT_DEFAULTS['default_timeout_ms']
RETRYABLE_HTTP_STATUSES: set[int] = set(TRANSPORT_DEFAULTS['retryable_http_statuses'])
ALLOWED_TOP_LEVEL_FIELDS = set(CONTRACT['allowed_top_level_fields'])
CANONICAL_FIELDS = set(CONTRACT['canonical_fields'])
ALLOWED_KINDS = set(CONTRACT['enums']['kinds'])
ALLOWED_LEVELS = set(CONTRACT['enums']['levels'])
ALLOWED_OUTCOMES = set(CONTRACT['enums']['outcomes'])
ALLOWED_PARTIAL_REASONS = set(CONTRACT['enums']['partial_reasons'])
ALLOWED_EVENT_STATES = set(CONTRACT['enums']['event_states'])
ALLOWED_COLLECTOR_STATUSES = set(CONTRACT['collector_statuses'])
NON_ACCEPTED_COLLECTOR_STATUSES = ALLOWED_COLLECTOR_STATUSES - {'accepted'}
RFC3339_RE = re.compile(r'^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))$')

@dataclass(slots=True)
class ValidationError:
    field: str
    code: str
    message: str
    event_id: str = ''
    retryable: bool = False

class ValidationErrors(ValueError):
    def __init__(self, errors: list[ValidationError]) -> None:
        self.errors = errors
        super().__init__(errors[0].message if errors else 'validation failed')

@dataclass(slots=True)
class CollectorAck:
    event_id: str = ''
    status: str = ''
    retryable: bool = False
    reason: str = ''
    message: str = ''
    index: int | None = None
    code: str = ''
    duplicate: bool = False

@dataclass(slots=True)
class CollectorError:
    code: str = ''
    message: str = ''
    retryable: bool = False
    field: str = ''
    event_id: str = ''
    index: int | None = None

@dataclass(slots=True)
class CollectorResponse:
    request_id: str = ''
    status: str = ''
    accepted: int = 0
    rejected: int = 0
    invalid: int = 0
    quarantined: int = 0
    duplicates: int = 0
    deduped: int = 0
    retry_after_ms: int | None = None
    reason: str = ''
    error: str = ''
    acks: list[CollectorAck] = field(default_factory=list)
    errors: list[CollectorError] = field(default_factory=list)

    def retryable_error(self) -> tuple[bool, str]:
        for item in self.errors:
            if item.retryable:
                return True, item.message or item.code or 'retryable_error'
        for ack in self.acks:
            if ack.retryable:
                return True, ack.message or ack.reason or ack.status or 'retryable_ack'
        return False, ''

    def _matched_quarantined_errors(self) -> list[bool]:
        matched = [False] * len(self.errors)
        if self.quarantined <= 0 or self.rejected > 0 or self.invalid > 0 or self.status in {'rejected', 'invalid'}:
            return matched
        event_indexes: dict[str, set[int]] = {}
        for ack in self.acks:
            if ack.event_id and ack.index is not None:
                event_indexes.setdefault(ack.event_id, set()).add(ack.index)
        for item in self.errors:
            if item.event_id and item.index is not None:
                event_indexes.setdefault(item.event_id, set()).add(item.index)
        quarantine_keys: list[str] = [''] * len(self.acks)
        quarantine_key_ids: dict[str, str] = {}
        conflicting_keys: set[str] = set()
        ambiguous = False
        for i, ack in enumerate(self.acks):
            if ack.status != 'quarantined' or ack.retryable:
                continue
            if ack.index is not None:
                key = f'index:{ack.index}'
            elif ack.event_id:
                idxs = event_indexes.get(ack.event_id, set())
                if len(idxs) == 0:
                    key = f'event:{ack.event_id}'
                elif len(idxs) == 1:
                    key = f'index:{next(iter(idxs))}'
                else:
                    ambiguous = True
                    key = f'ambiguous-event:{i}'
            else:
                key = f'position:{i}'
            quarantine_keys[i] = key
            prev_id = quarantine_key_ids.get(key, '')
            if prev_id and ack.event_id and prev_id != ack.event_id:
                conflicting_keys.add(key)
            elif ack.event_id:
                quarantine_key_ids[key] = ack.event_id
        distinct = {k for k in quarantine_keys if k}
        if not ambiguous and len(distinct) == self.quarantined:
            for i, ack in enumerate(self.acks):
                key = quarantine_keys[i]
                if not key or key in conflicting_keys:
                    continue
                for j, item in enumerate(self.errors):
                    if item.retryable:
                        continue
                    ids_agree = (not item.event_id) or (not ack.event_id) or (item.event_id == ack.event_id)
                    same_index = item.index is not None and ack.index is not None and item.index == ack.index
                    same_event_id = (
                        bool(item.event_id)
                        and item.event_id == ack.event_id
                        and len(event_indexes.get(item.event_id, set())) <= 1
                        and (item.index is None or ack.index is None or item.index == ack.index)
                    )
                    if ids_agree and (same_index or same_event_id):
                        matched[j] = True
        return matched

    def permanent_failure(self) -> tuple[bool, str]:
        matched = self._matched_quarantined_errors()
        for i, item in enumerate(self.errors):
            if item.retryable or matched[i]:
                continue
            return True, item.message or item.code or 'permanent collector error'
        for ack in self.acks:
            if not ack.retryable and ack.status in {'rejected', 'invalid'}:
                return True, ack.reason or ack.message or ack.status
        if self.status in {'rejected', 'invalid'} or self.rejected > 0 or self.invalid > 0:
            return True, self.error or self.reason or f'accepted={self.accepted} rejected={self.rejected} invalid={self.invalid}'
        if self.status in {'partial', 'quarantined'}:
            if self.quarantined > 0 and self.rejected == 0 and self.invalid == 0:
                return False, ''
            return True, self.error or self.reason or f'accepted={self.accepted} rejected={self.rejected} invalid={self.invalid}'
        return False, ''

def clamp_retry_delay_ms(delay_ms: int | float, max_delay_ms: int | float) -> float:
    if max_delay_ms <= 0:
        return 0.0
    if delay_ms <= 0:
        return 0.0
    return float(min(delay_ms, max_delay_ms))

def classify_collector_response(status_code: int, response: CollectorResponse) -> tuple[str, str]:
    summary = response.error or response.reason or f'accepted={response.accepted} rejected={response.rejected} invalid={response.invalid}'
    retryable, reason = response.retryable_error()
    if retryable:
        return 'retryable', reason or summary
    if status_code in RETRYABLE_HTTP_STATUSES:
        return 'retryable', summary
    failed, perm_reason = response.permanent_failure()
    if status_code >= 300:
        return 'permanent', perm_reason or summary
    if failed:
        return 'permanent', perm_reason or summary
    return 'success', ''

def _opt_int_field(payload: dict[str, Any], key: str) -> int | None:
    value = payload.get(key)
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None

def parse_collector_response(payload: dict[str, Any]) -> CollectorResponse:
    return CollectorResponse(
        request_id=str(payload.get('request_id', '')),
        status=str(payload.get('status', '')),
        accepted=int(payload.get('accepted', 0) or 0),
        rejected=int(payload.get('rejected', 0) or 0),
        invalid=int(payload.get('invalid', 0) or 0),
        quarantined=int(payload.get('quarantined', 0) or 0),
        duplicates=int(payload.get('duplicates', 0) or 0),
        deduped=int(payload.get('deduped', 0) or 0),
        retry_after_ms=_opt_int_field(payload, 'retry_after_ms'),
        reason=str(payload.get('reason', '')),
        error=str(payload.get('error', '')),
        acks=[CollectorAck(event_id=str(item.get('event_id', '')), status=str(item.get('status', '')), retryable=bool(item.get('retryable', False)), reason=str(item.get('reason', '')), message=str(item.get('message', '')), index=_opt_int_field(item, 'index'), code=str(item.get('code', '')), duplicate=bool(item.get('duplicate', False))) for item in payload.get('acks', []) if isinstance(item, dict)],
        errors=[CollectorError(code=str(item.get('code', '')), message=str(item.get('message', '')), retryable=bool(item.get('retryable', False)), field=str(item.get('field', '')), event_id=str(item.get('event_id', '')), index=_opt_int_field(item, 'index')) for item in payload.get('errors', []) if isinstance(item, dict)],
    )

def looks_like_loza_event(payload: dict[str, Any]) -> bool:
    return any(key in payload for key in ('schema_version', 'event_version', 'event', 'event_type'))

def normalize_event_aliases(payload: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    normalized = dict(payload)
    if isinstance(normalized.get('event'), str) and normalized['event'].strip():
        if 'event_type' in normalized:
            normalized.pop('event_type', None)
            return normalized, True
        return normalized, False
    alias = normalized.get('event_type')
    if isinstance(alias, str) and alias.strip():
        normalized['event'] = alias.strip()
        normalized.pop('event_type', None)
        return normalized, True
    return normalized, False

def normalize_event_aliases_in_place(payload: dict[str, Any]) -> bool:
    normalized, changed = normalize_event_aliases(payload)
    payload.clear()
    payload.update(normalized)
    return changed

def build_ingest_envelope(events: Iterable[dict[str, Any]], sdk_name: str, sdk_version: str, service: str) -> dict[str, Any]:
    events_list = [normalize_event_aliases(e)[0] for e in events]
    return {'api_version': LOZA_INGEST_API_VERSION, 'source': {'sdk': sdk_name, 'version': sdk_version, 'service': service.strip() or _infer_service(events_list)}, 'events': events_list}

def validate_event_payload(payload: dict[str, Any], strict: bool) -> None:
    errors = validate_event_payload_detailed(payload, strict)
    if errors:
        raise ValidationErrors(errors)

def validate_event_payload_detailed(payload: dict[str, Any], strict: bool) -> list[ValidationError]:
    errors: list[ValidationError] = []
    encoded_size = len(json.dumps(payload, separators=(',', ':')).encode())
    if encoded_size > MAX_EVENT_BYTES:
        errors.append(ValidationError(field='payload', code='too_large', message=f'event exceeds max_event_size_bytes ({encoded_size} > {MAX_EVENT_BYTES})'))
    # Strict mode forbids aliases (CONTRACT alias_policy.strict_mode =
    # "reject_before_normalization"): reject `event_type` before it is
    # normalized away, matching the other SDKs' `alias_not_allowed` error.
    if strict and 'event_type' in payload:
        errors.append(ValidationError(field='event_type', code='alias_not_allowed', message='field "event_type" is not allowed in strict mode; use "event" instead'))
    normalized, _ = normalize_event_aliases(payload)
    if strict:
        for key in normalized:
            if key not in ALLOWED_TOP_LEVEL_FIELDS:
                errors.append(ValidationError(field=key, code='unknown_strict_field', message=f'field "{key}" is not allowed by strict schema'))
    _req_str(normalized, 'schema_version', 'unsupported_schema_version', errors)
    _req_str(normalized, 'event_version', 'unsupported_event_version', errors)
    _req_str(normalized, 'event_id', 'missing_event_id', errors)
    _req_str(normalized, 'event', 'missing_event', errors)
    _req_ts(normalized, 'timestamp', errors)
    if normalized.get('schema_version') not in {LOZA_SPEC_VERSION}:
        errors.append(ValidationError(field='schema_version', code='unsupported_schema_version', message=f'field "schema_version" has unsupported value "{normalized.get("schema_version")}"'))
    if normalized.get('event_version') not in {LOZA_EVENT_VERSION}:
        errors.append(ValidationError(field='event_version', code='unsupported_event_version', message=f'field "event_version" has unsupported value "{normalized.get("event_version")}"'))
    _req_service(normalized, errors)
    _req_str(normalized, 'kind', 'missing_kind', errors)
    _req_enum(normalized, 'kind', ALLOWED_KINDS, errors)
    _opt_enum(normalized, 'level', ALLOWED_LEVELS, errors)
    _opt_enum(normalized, 'outcome', ALLOWED_OUTCOMES, errors)
    _opt_enum(normalized, 'partial_reason', ALLOWED_PARTIAL_REASONS, errors)
    _opt_enum(normalized, 'event_state', ALLOWED_EVENT_STATES, errors)
    _opt_nonneg_int(normalized, 'duration_ms', errors)
    _opt_status_code(normalized, 'status_code', errors)
    return errors

def _event_bytes_too_large(size: int) -> ValidationErrors:
    return ValidationErrors([ValidationError(field='payload', code='too_large', message=f'payload exceeds max_event_size_bytes ({size} > {MAX_EVENT_BYTES})')])

def _validate_event_size(payload: Any, strict: bool) -> None:
    size = len(json.dumps(payload, separators=(',', ':'), ensure_ascii=False).encode('utf-8'))
    if size > MAX_EVENT_BYTES:
        raise _event_bytes_too_large(size)
    validate_event_payload(payload, strict)

def _validate_ndjson_line(line: bytes, strict: bool) -> None:
    try:
        parsed = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ValidationErrors([ValidationError(field='payload', code='invalid_json', message=f'NDJSON line is not valid JSON: {exc}')]) from exc
    if not isinstance(parsed, dict):
        raise ValidationErrors([ValidationError(field='payload', code='invalid_payload', message='each NDJSON line must be a JSON object')])
    validate_event_payload(parsed, strict)

def validate_flexible_json_bytes(raw: bytes, strict: bool) -> None:
    trimmed = raw.strip()
    if not trimmed:
        raise ValidationErrors([ValidationError(field='payload', code='empty_payload', message='payload is empty')])
    # Enforce a hard raw-byte ceiling on every payload regardless of shape. The
    # format is determined by parsing below, never by sniffing arbitrary bytes
    # such as b'"events"' or b'\n' (which allowed oversized single events to
    # skip the max_event_size_bytes check entirely).
    if len(trimmed) > MAX_BATCH_BYTES:
        raise ValidationErrors([ValidationError(field='payload', code='too_large', message=f'payload exceeds max_batch_size_bytes ({len(trimmed)} > {MAX_BATCH_BYTES})')])
    try:
        payload = json.loads(trimmed)
    except json.JSONDecodeError:
        for line in trimmed.splitlines():
            line = line.strip()
            if not line:
                continue
            if len(line) > MAX_EVENT_BYTES:
                raise _event_bytes_too_large(len(line))
            _validate_ndjson_line(line, strict)
        return
    if isinstance(payload, dict) and 'events' in payload:
        for event in payload['events']:
            _validate_event_size(event, strict)
        return
    if isinstance(payload, list):
        for event in payload:
            _validate_event_size(event, strict)
        return
    if isinstance(payload, dict):
        if len(trimmed) > MAX_EVENT_BYTES:
            raise _event_bytes_too_large(len(trimmed))
        validate_event_payload(payload, strict)
        return
    raise ValidationErrors([ValidationError(field='payload', code='invalid_payload', message='payload must be a JSON object, array, wrapper, or NDJSON')])

def _infer_service(events: list[dict[str, Any]]) -> str:
    for event in events:
        service = event.get('service')
        if isinstance(service, str) and service.strip():
            return service
    return 'unknown'

def _req_str(payload: dict[str, Any], key: str, code: str, errors: list[ValidationError]) -> None:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        errors.append(ValidationError(field=key, code=code, message=f'field "{key}" must be a non-empty string'))

def _req_enum(payload: dict[str, Any], key: str, allowed: set[str], errors: list[ValidationError]) -> None:
    value = payload.get(key)
    if isinstance(value, str) and value.strip() and value.strip() not in allowed:
        errors.append(ValidationError(field=key, code='invalid_enum', message=f'field "{key}" has unsupported value "{value}"'))

def _opt_enum(payload: dict[str, Any], key: str, allowed: set[str], errors: list[ValidationError]) -> None:
    if key not in payload:
        return
    value = payload[key]
    if not isinstance(value, str) or not value.strip() or value.strip() not in allowed:
        errors.append(ValidationError(field=key, code='invalid_enum', message=f'field "{key}" has unsupported value "{value}"'))

def _is_int(value: Any) -> bool:
    # bool subclasses int in Python, so exclude it explicitly for integer fields.
    return isinstance(value, int) and not isinstance(value, bool)

def _opt_nonneg_int(payload: dict[str, Any], key: str, errors: list[ValidationError]) -> None:
    if key in payload and (not _is_int(payload[key]) or payload[key] < 0):
        errors.append(ValidationError(field=key, code='invalid_integer', message=f'field "{key}" must be a non-negative integer'))

def _opt_status_code(payload: dict[str, Any], key: str, errors: list[ValidationError]) -> None:
    if key in payload and (not _is_int(payload[key]) or payload[key] < 100 or payload[key] > 599):
        errors.append(ValidationError(field=key, code='invalid_status_code', message=f'field "{key}" must be between 100 and 599'))

def _req_service(payload: dict[str, Any], errors: list[ValidationError]) -> None:
    value = payload.get('service')
    if isinstance(value, str) and value.strip():
        return
    if isinstance(value, dict) and isinstance(value.get('name'), str) and value['name'].strip():
        return
    errors.append(ValidationError(field='service', code='invalid_service', message='field "service" must be a non-empty string or object with name'))

def _req_ts(payload: dict[str, Any], key: str, errors: list[ValidationError]) -> None:
    value = payload.get(key)
    if not isinstance(value, str) or not RFC3339_RE.match(value.strip()):
        errors.append(ValidationError(field=key, code='invalid_rfc3339', message=f'field "{key}" must be RFC3339'))
