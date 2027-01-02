use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
pub const CONTRACT_JSON: &str = r#"{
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
    "allow_unknown_top_level_fields": false,
    "allow_aliases": false,
    "enforce_required_fields": true,
    "enforce_enums": true,
    "enforce_status_codes": true,
    "enforce_timestamps": true,
    "normalize_aliases": false
  },
  "loose_mode": {
    "allow_unknown_top_level_fields": true,
    "allow_aliases": true,
    "enforce_required_fields": true,
    "enforce_enums": true,
    "normalize_aliases": true
  },
  "validation_modes": {
    "off": {
      "name": "off",
      "description": "Accept everything, still normalize payload",
      "accept_all": true,
      "normalize": true,
      "validate": false,
      "reject_on_failure": false
    },
    "warn": {
      "name": "warn",
      "description": "Accept and report schema issues as warnings",
      "accept_all": true,
      "normalize": true,
      "validate": true,
      "reject_on_failure": false
    },
    "enforce": {
      "name": "enforce",
      "description": "Reject invalid events, accept valid ones only",
      "accept_all": false,
      "normalize": true,
      "validate": true,
      "reject_on_failure": true
    },
    "quarantine": {
      "name": "quarantine",
      "description": "Store invalid events separately in quarantine, accept valid ones",
      "accept_all": false,
      "normalize": true,
      "validate": true,
      "reject_on_failure": false,
      "quarantine_on_failure": true
    },
    "strict": {
      "name": "strict",
      "description": "Reject unknown fields, aliases, and enforce all constraints",
      "allow_aliases": false,
      "allow_unknown_top_level_fields": false,
      "reject_on_failure": true
    },
    "loose": {
      "name": "loose",
      "description": "Accept aliases and some unknown fields, normalize before validation",
      "allow_aliases": true,
      "allow_unknown_top_level_fields": true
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
    "default_compression": true,
    "default_ndjson": false,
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
}"#;
pub const LOZA_SPEC_VERSION: &str = "v1";
pub const LOZA_INGEST_API_VERSION: &str = "v1";
pub const LOZA_EVENT_VERSION: &str = "v1";
pub const MAX_EVENT_BYTES: usize = 65536;
pub const MAX_BATCH_EVENTS: usize = 1000;
pub const MAX_BATCH_BYTES: usize = 1048576;
pub const MAX_COLLECTOR_RESPONSE_BYTES: usize = 10485760;
pub const MAX_ATTRS_DEPTH: usize = 8;
pub const MAX_ATTR_KEY_LENGTH: usize = 128;
pub const MAX_ATTR_VALUE_LENGTH: usize = 4096;
pub const MAX_ERROR_STACK_LENGTH: usize = 16384;
pub const COLLECTOR_SCOPE_PREFIX: &str = "/collectors/{collector}";
pub const DEFAULT_CONTENT_TYPE: &str = "application/json";
pub const DEFAULT_ENCODING: &str = "gzip";
pub const DEFAULT_COMPRESSION: bool = true;
pub const DEFAULT_NDJSON: bool = false;
pub const DEFAULT_BATCH_SIZE: usize = 100;
pub const DEFAULT_FLUSH_INTERVAL_MS: u64 = 5000;
pub const DEFAULT_MAX_RETRIES: u32 = 3;
pub const DEFAULT_TOTAL_ATTEMPTS: u32 = 4;
pub const DEFAULT_BASE_DELAY_MS: u64 = 100;
pub const DEFAULT_MAX_DELAY_MS: u64 = 30000;
pub const DEFAULT_TIMEOUT_MS: u64 = 5000;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectorRouteScope {
    DataRoute,
    GlobalRoute,
    Public,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CollectorRoute {
    pub method: &'static str,
    pub path: &'static str,
    pub scope: CollectorRouteScope,
}

pub const ROUTE_INGEST: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/events",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_INGEST_LEGACY: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/ingest",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_INGEST_BATCH: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/events/batch",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_INGEST_NDJSON: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/events/ndjson",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_VALIDATE: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/validate",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_OTLP_LOGS: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/otlp/logs",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_V1_LOGS: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/v1/logs",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_V1_TRACES: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/v1/traces",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_V1_METRICS: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/v1/metrics",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_HEALTH: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/health",
    scope: CollectorRouteScope::Public,
};
pub const ROUTE_HEALTHZ: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/healthz",
    scope: CollectorRouteScope::Public,
};
pub const ROUTE_READY: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/ready",
    scope: CollectorRouteScope::Public,
};
pub const ROUTE_READYZ: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/readyz",
    scope: CollectorRouteScope::Public,
};
pub const ROUTE_VERSION: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/version",
    scope: CollectorRouteScope::Public,
};
pub const ROUTE_STATUS: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/status",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SINKS_LIST: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/sinks",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SINK_GET: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/sinks/{name}",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SINKS_TEST: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/sinks/{name}/test",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_SCHEMA_LIST: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/schema",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SCHEMA_FIELDS: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/schema/fields",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SCHEMA_CHECK: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/schema/check",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SCHEMA_DIFF: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/schema/diff",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SCHEMA_PUBLISH: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/schema/publish",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_SCHEMA_BLUEPRINT_LIST: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/schema/blueprint",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_SCHEMA_BLUEPRINT_PUBLISH: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/schema/blueprint",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_QUERY: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/query",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_QUERY_LQL: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/lql/query",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DATABASE_CONNECTIONS: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/database/connections",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DATABASE_CONNECTION_TEST: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/database/connections/{name}/test",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DATABASE_QUERY: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/database/query",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_ERROR_GROUPS_TRIAGE_LIST: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/error-groups/triage",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_ERROR_GROUP_TRIAGE_UPSERT: CollectorRoute = CollectorRoute {
    method: "PUT",
    path: "/error-groups/{fingerprint}/triage",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_TAIL: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/tail",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_REPLAY: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/replay",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_AUDIT_PII: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/audit/pii",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_POLICY_VALIDATE: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/policy/validate",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_RETENTION_APPLY: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/retention/apply",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_KEYS_CREATE: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/keys",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_KEYS_REVOKE: CollectorRoute = CollectorRoute {
    method: "DELETE",
    path: "/keys/{id}",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_KEYS_REVOKE_POST: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/keys/{id}/revoke",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_KEYS_ROTATE: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/keys/{id}/rotate",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DELETE_EVENT: CollectorRoute = CollectorRoute {
    method: "DELETE",
    path: "/events/{event_id}",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DELETE_BY_TENANT: CollectorRoute = CollectorRoute {
    method: "DELETE",
    path: "/events/by-tenant/{tenant_id}",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DELETE_BY_USER: CollectorRoute = CollectorRoute {
    method: "DELETE",
    path: "/events/by-user/{user_id}",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_DLQ_LIST: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/dlq",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_DLQ_REPLAY_ALL: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/dlq/replay",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_DLQ_READ: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/dlq/{id}",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_DLQ_REPLAY: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/dlq/{id}/replay",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_DLQ_DELETE: CollectorRoute = CollectorRoute {
    method: "DELETE",
    path: "/dlq/{id}",
    scope: CollectorRouteScope::GlobalRoute,
};
pub const ROUTE_WS_TICKET: CollectorRoute = CollectorRoute {
    method: "POST",
    path: "/ws/ticket",
    scope: CollectorRouteScope::DataRoute,
};
pub const ROUTE_WS_TAIL: CollectorRoute = CollectorRoute {
    method: "GET",
    path: "/ws/tail",
    scope: CollectorRouteScope::DataRoute,
};
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ValidationError { pub field: String, pub code: String, pub message: String, #[serde(default)] pub event_id: String, #[serde(default)] pub retryable: bool }
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectorAck { #[serde(default)] pub index: Option<u64>, #[serde(default)] pub event_id: String, #[serde(default)] pub status: String, #[serde(default)] pub retryable: bool, #[serde(default)] pub reason: String, #[serde(default)] pub code: String, #[serde(default)] pub message: String, #[serde(default)] pub duplicate: bool }
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectorError { #[serde(default)] pub index: Option<u64>, #[serde(default)] pub code: String, #[serde(default)] pub message: String, #[serde(default)] pub retryable: bool, #[serde(default)] pub field: String, #[serde(default)] pub event_id: String }
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectorResponse { #[serde(default)] pub request_id: String, #[serde(default)] pub status: String, #[serde(default)] pub accepted: u64, #[serde(default)] pub rejected: u64, #[serde(default)] pub invalid: u64, #[serde(default)] pub quarantined: u64, #[serde(default)] pub duplicates: u64, #[serde(default)] pub deduped: u64, #[serde(default)] pub retry_after_ms: Option<u64>, #[serde(default)] pub reason: String, #[serde(default)] pub error: String, #[serde(default)] pub acks: Vec<CollectorAck>, #[serde(default)] pub errors: Vec<CollectorError> }

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CollectorClassification {
    Success,
    Retryable(String),
    Permanent(String),
}

pub fn clamp_retry_delay_ms(delay_ms: u64, max_delay_ms: u64) -> u64 {
    delay_ms.min(max_delay_ms)
}

impl CollectorResponse {
    pub fn retryable_error(&self) -> Option<String> {
        if let Some(item) = self.errors.iter().find(|item| item.retryable) {
            return Some(if !item.message.is_empty() {
                item.message.clone()
            } else if !item.code.is_empty() {
                item.code.clone()
            } else {
                "retryable_error".to_string()
            });
        }
        if let Some(ack) = self.acks.iter().find(|ack| ack.retryable) {
            return Some(if !ack.message.is_empty() {
                ack.message.clone()
            } else if !ack.reason.is_empty() {
                ack.reason.clone()
            } else if !ack.status.is_empty() {
                ack.status.clone()
            } else {
                "retryable_ack".to_string()
            });
        }
        None
    }

    fn matched_quarantined_errors(&self) -> Vec<bool> {
        let mut matched = vec![false; self.errors.len()];
        if self.quarantined == 0
            || self.rejected > 0
            || self.invalid > 0
            || matches!(self.status.as_str(), "rejected" | "invalid")
        {
            return matched;
        }
        let mut event_indexes: HashMap<&str, HashSet<u64>> = HashMap::new();
        for ack in &self.acks {
            if !ack.event_id.is_empty() {
                if let Some(idx) = ack.index {
                    event_indexes.entry(ack.event_id.as_str()).or_default().insert(idx);
                }
            }
        }
        for item in &self.errors {
            if !item.event_id.is_empty() {
                if let Some(idx) = item.index {
                    event_indexes.entry(item.event_id.as_str()).or_default().insert(idx);
                }
            }
        }
        let mut quarantine_keys: Vec<String> = vec![String::new(); self.acks.len()];
        let mut quarantine_key_ids: HashMap<String, String> = HashMap::new();
        let mut conflicting_keys: HashSet<String> = HashSet::new();
        let mut ambiguous = false;
        for (i, ack) in self.acks.iter().enumerate() {
            if ack.status != "quarantined" || ack.retryable {
                continue;
            }
            let key = if let Some(idx) = ack.index {
                format!("index:{idx}")
            } else if !ack.event_id.is_empty() {
                match event_indexes.get(ack.event_id.as_str()).map(|s| s.len()).unwrap_or(0) {
                    0 => format!("event:{}", ack.event_id),
                    1 => {
                        let idx = *event_indexes[ack.event_id.as_str()].iter().next().unwrap();
                        format!("index:{idx}")
                    }
                    _ => {
                        ambiguous = true;
                        format!("ambiguous-event:{i}")
                    }
                }
            } else {
                format!("position:{i}")
            };
            quarantine_keys[i] = key.clone();
            if let Some(prev) = quarantine_key_ids.get(&key) {
                if !prev.is_empty() && !ack.event_id.is_empty() && prev != &ack.event_id {
                    conflicting_keys.insert(key);
                }
            } else if !ack.event_id.is_empty() {
                quarantine_key_ids.insert(key, ack.event_id.clone());
            }
        }
        let distinct: HashSet<&str> = quarantine_keys.iter().filter(|k| !k.is_empty()).map(|s| s.as_str()).collect();
        if !ambiguous && distinct.len() as u64 == self.quarantined {
            for (i, ack) in self.acks.iter().enumerate() {
                let key = &quarantine_keys[i];
                if key.is_empty() || conflicting_keys.contains(key) {
                    continue;
                }
                for (j, item) in self.errors.iter().enumerate() {
                    if item.retryable {
                        continue;
                    }
                    let ids_agree = item.event_id.is_empty() || ack.event_id.is_empty() || item.event_id == ack.event_id;
                    let same_index = item.index.is_some() && ack.index.is_some() && item.index == ack.index;
                    let same_event_id = !item.event_id.is_empty()
                        && item.event_id == ack.event_id
                        && event_indexes.get(item.event_id.as_str()).map(|s| s.len()).unwrap_or(0) <= 1
                        && (item.index.is_none() || ack.index.is_none() || item.index == ack.index);
                    if ids_agree && (same_index || same_event_id) {
                        matched[j] = true;
                    }
                }
            }
        }
        matched
    }

    pub fn permanent_failure(&self) -> Option<String> {
        let matched = self.matched_quarantined_errors();
        for (i, item) in self.errors.iter().enumerate() {
            if item.retryable || matched[i] {
                continue;
            }
            return Some(if !item.message.is_empty() {
                item.message.clone()
            } else if !item.code.is_empty() {
                item.code.clone()
            } else {
                "permanent collector error".to_string()
            });
        }
        if let Some(ack) = self
            .acks
            .iter()
            .find(|ack| !ack.retryable && matches!(ack.status.as_str(), "rejected" | "invalid"))
        {
            return Some(if !ack.reason.is_empty() {
                ack.reason.clone()
            } else if !ack.message.is_empty() {
                ack.message.clone()
            } else {
                ack.status.clone()
            });
        }
        if matches!(self.status.as_str(), "rejected" | "invalid") || self.rejected > 0 || self.invalid > 0 {
            return Some(self.summary_message());
        }
        if matches!(self.status.as_str(), "partial" | "quarantined") {
            if self.quarantined > 0 && self.rejected == 0 && self.invalid == 0 {
                return None;
            }
            return Some(self.summary_message());
        }
        None
    }

    pub fn summary_message(&self) -> String {
        if !self.error.is_empty() {
            self.error.clone()
        } else if !self.reason.is_empty() {
            self.reason.clone()
        } else {
            format!(
                "accepted={} rejected={} invalid={}",
                self.accepted, self.rejected, self.invalid
            )
        }
    }
}

pub fn classify_collector_response(status_code: u16, response: &CollectorResponse) -> CollectorClassification {
    if let Some(detail) = response.retryable_error() {
        return CollectorClassification::Retryable(detail);
    }
    if status_code == 429 || status_code == 503 {
        return CollectorClassification::Retryable(response.summary_message());
    }
    let perm = response.permanent_failure();
    if status_code >= 300 {
        return CollectorClassification::Permanent(perm.unwrap_or_else(|| response.summary_message()));
    }
    if let Some(detail) = perm {
        return CollectorClassification::Permanent(detail);
    }
    CollectorClassification::Success
}
