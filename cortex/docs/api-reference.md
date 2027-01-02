# API Reference

Cortex exposes HTTP REST, gRPC, WebSocket, and GraphQL APIs. REST endpoints are documented below; gRPC authentication is described in [gRPC Authentication](#grpc-authentication).

## Authentication

All API endpoints require authentication when `authentication.enabled` is true in the config. Authenticate by passing an API key in the `Authorization` header:

```
Authorization: Bearer <api-key>
```

The `/healthz`, `/readyz`, `/version`, and `/metrics` endpoints do not require authentication.

## Rate Limiting

When `rate_limit.enabled` is true, requests are throttled per API key and per IP address. Limits are configured via `rate_limit.per_api_key_rpm` and `rate_limit.per_ip_rpm`.

## CORS

Browser cross-origin requests are validated against `server.allowed_origins` (fail-closed by default). For local development in non-production environments, setting `server.dev_allow_localhost_origins: true` (or `CORTEX_DEV_ALLOW_LOCALHOST_ORIGINS=true`) additionally permits plain `http://` loopback origins (`http://localhost`, `http://127.0.0.1`, `http://[::1]` with optional numeric port); Cortex refuses to start if `server.dev_allow_localhost_origins` is enabled when `environment` is `production`. Specific loopback origins may also be listed explicitly in `server.allowed_origins`. Preflight `OPTIONS` requests are handled before authentication and rate limiting, returning HTTP 200 for allowed origins with `Access-Control-Allow-Origin` echoed to the matched origin (never `*`), `Access-Control-Allow-Methods: GET, POST, OPTIONS`, and `Access-Control-Allow-Headers: Authorization, Content-Type, X-Request-Id`. Untrusted cross-origin requests receive HTTP 403.

## gRPC Authentication

The optional gRPC API (port 9313, disabled by default with `grpc.enabled: false`) is protected by unary and stream interceptors installed when the server is constructed. Both interceptors use the same `Auth` component, API keys, and rate limiter as the HTTP API, so a single configuration covers both transports.

When `authentication.enabled` is true, **every** gRPC RPC — including `StreamEvents` and `Healthz` — rejects calls with missing or invalid credentials. Unlike the HTTP `/healthz` probe, gRPC health checks are authenticated by design (deny by default). Kubernetes probes use the HTTP endpoint, so this does not affect liveness/readiness checks.

Pass credentials in incoming gRPC metadata using either form:

```
x-api-key: <api-key>
authorization: Bearer <api-key>
```

Roles mirror the HTTP route policy:

| Required role | gRPC methods |
|---|---|
| `writer` | `IngestEvent`, `IngestBatch`, `RecordFeedback` |
| `reader` | `Reconstruct`, `GetGraph`, `StreamEvents`, `QueryLifecycle`, `Healthz` |

A caller's role is checked with the same `reader < writer < admin` hierarchy as HTTP: `reader` keys can only call reader methods, `writer` keys can call both, and `admin` keys can call all methods. Insufficient roles return `PermissionDenied`; missing/invalid credentials return `Unauthenticated`. Rate limiting (`rate_limit.enabled`) applies to gRPC calls per API key and per peer IP, returning `ResourceExhausted` when exceeded. TLS encrypts the transport but does not replace credential validation; mTLS identities are not yet mapped to roles, so an API key or bearer token is still required when authentication is enabled.

## Endpoints

| Endpoint | Method | Role | Description |
|---|---|---|---|
| `/healthz` | GET | Public | Liveness probe |
| `/readyz` | GET | Public | Readiness probe |
| `/version` | GET | Public | Server version |
| `/metrics` | GET | Public | Prometheus metrics |
| `/events` | POST | `writer` | Ingest a single event (requires `collector.source_of_truth: false`) |
| `/events/batch` | POST | `writer` | Ingest a batch of events (requires `collector.source_of_truth: false`) |
| `/events/jsonl` | POST | `writer` | Ingest NDJSON stream (requires `collector.source_of_truth: false`) |
| `/incidents` | GET | `reader` | List recent incidents |
| `/reconstruct` | POST | `reader` | Reconstruct incident context |
| `/incidents/{incident_id}/reconstruct` | POST | `reader` | Reconstruct by incident ID |
| `/graph/service/{service}` | GET | `reader` | Get service graph neighborhood |
| `/graph/incident/{incident_id}` | GET | `reader` | Get incident graph |
| `/feedback/remediation` | POST | `writer` | Record a remediation action |
| `/feedback/incident` | POST | `writer` | Record incident remediation feedback |
| `/alerts/monitors` | GET | `reader` | List alert monitors |
| `/alerts/monitors` | POST | `writer` | Create an alert monitor |
| `/alerts/monitors/{monitor_id}` | GET | `reader` | Get an alert monitor |
| `/alerts/monitors/{monitor_id}` | PUT | `writer` | Update an alert monitor |
| `/alerts/monitors/{monitor_id}` | DELETE | `writer` | Delete an alert monitor |
| `/alerts/monitors/{monitor_id}/test` | POST | `writer` | Evaluate an alert monitor on demand |
| `/alerts/monitors/{monitor_id}/silence` | POST | `writer` | Silence an alert monitor |
| `/alerts/monitors/{monitor_id}/silence` | DELETE | `writer` | Unsilence an alert monitor |
| `/alerts/monitors/{monitor_id}/history` | GET | `reader` | Get evaluation, delivery, and silence history for a monitor |
| `/alerts/history` | GET | `reader` | List global alert evaluation history |
| `/alerts/channels` | GET | `reader` | List notification channels (secrets redacted) |
| `/alerts/channels` | POST | `writer` | Create a notification channel |
| `/alerts/channels/{channel_id}` | PUT | `writer` | Update a notification channel |
| `/alerts/channels/{channel_id}` | DELETE | `writer` | Delete a notification channel |
| `/alerts/channels/{channel_id}/test` | POST | `writer` | Send a test notification to a channel |
| `/graphql` | POST | `reader` | GraphQL query endpoint |
| `/ws` | GET | `reader` | WebSocket action-based RPC endpoint (shared HTTP port 9312) |

Runnable HTTP and WebSocket examples are available under [examples/](examples/README.md).

---

### GET /healthz

Liveness probe. Returns 200 OK if the process is running.

**Response**

```
200 OK
OK
```

---

### GET /readyz

Readiness probe. Returns 200 OK if the server is ready to accept traffic, 503 if not.

**Responses**

When ready, the endpoint returns HTTP 200:

```json
{
  "status": "ready",
  "checks": {
    "correlation_analyzer": "not configured"
  }
}
```

When not ready, it returns HTTP 503. The `checks` object reports the checks that failed:

```json
{
  "status": "not_ready",
  "checks": {
    "ready": "not_ready",
    "graph": "not initialized",
    "processor": "not initialized",
    "correlation_analyzer": "not configured",
    "storage": "not initialized"
  }
}
```

---

### GET /version

Returns the Cortex server version. Does not require authentication.

**Response**

```json
{
  "version": "0.4.1"
}
```

---

### GET /metrics

Prometheus metrics endpoint. Returns metrics in Prometheus exposition format.

**Response**

```
200 OK
Content-Type: text/plain; version=0.0.4; charset=utf-8
```

---

### POST /events

Ingest a single event. Requires the `writer` role when authentication is enabled.

> **Collector source-of-truth mode:** By default, `collector.source_of_truth` is `true` in `configs/loza-cortex.defaults.yaml`. In this mode, the Collector owns the canonical event stream and Cortex's event store is read-only — direct writes to `POST /events`, `POST /events/batch`, `POST /events/jsonl`, and WebSocket `ingest_event` fail with HTTP `500` (`collector-backed event store is read-only`). For standalone ingestion without a Collector (including local examples), set `collector.source_of_truth: false` or `CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false`.

**Request Body**

```json
{
  "id": "evt-001",
  "kind": "http",
  "service": "payment-service",
  "timestamp": "2026-05-20T10:00:00Z",
  "trace_id": "abc123",
  "attrs": {
    "status_code": 500,
    "path": "/api/charge",
    "latency_ms": 4500
  }
}
```

**Response**

```json
{
  "status": "accepted"
}
```

| Status | Description |
|---|---|
| 202 Accepted | Event accepted for processing |
| 400 Bad Request | Invalid event payload |
| 401 Unauthorized | Missing or invalid API key |
| 429 Too Many Requests | Rate limit exceeded |

---

### POST /events/batch

Ingest a batch of events. Requires the `writer` role when authentication is enabled and `collector.source_of_truth: false` (`CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false`).

**Request Body**

```json
{
  "events": [
    {
      "id": "evt-001",
      "kind": "http",
      "service": "payment-service",
      "timestamp": "2026-05-20T10:00:00Z"
    },
    {
      "id": "evt-002",
      "kind": "http",
      "service": "auth-service",
      "timestamp": "2026-05-20T10:00:01Z"
    }
  ]
}
```

**Response**

```json
{
  "status": "accepted"
}
```

| Status | Description |
|---|---|
| 202 Accepted | Batch accepted for processing |
| 400 Bad Request | Invalid batch payload |
| 401 Unauthorized | Missing or invalid API key |
| 429 Too Many Requests | Rate limit exceeded |

---

### POST /events/jsonl

Ingest events in NDJSON format (one JSON object per line). Requires the `writer` role when authentication is enabled and `collector.source_of_truth: false` (`CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false`).

**Request Body**

```
{"id":"evt-001","kind":"http","service":"payment-service","timestamp":"2026-05-20T10:00:00Z"}
{"id":"evt-002","kind":"http","service":"auth-service","timestamp":"2026-05-20T10:00:01Z"}
```

**Response**

```json
{
  "status": "accepted"
}
```

---

### GET /incidents

List recent stored incidents ordered by timestamp descending. Requires the `reader` role when authentication is enabled.

**Query Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| limit | int | 20 | Maximum number of incidents to return (clamped to 1..100) |
| offset | int | 0 | Pagination offset (clamped to >= 0) |

**Response**

```json
{
  "incidents": [
    {
      "id": "inc-001",
      "timestamp": "2026-05-20T10:00:00Z",
      "status": "active",
      "severity": "high",
      "primary_service": "payment-service",
      "affected_services": ["payment-service", "auth-service"],
      "created_at": "2026-05-20T10:00:00Z"
    }
  ]
}
```

When no incidents exist, `incidents` is returned as an empty array `[]`.

---

### POST /reconstruct

Reconstruct an incident context from stored events.

**Request Body**

```json
{
  "incident_id": "inc-001",
  "mode": "fast"
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| incident_id | string | Yes | The incident identifier |
| mode | string | No | Reconstruction mode: `fast` or `deep`. Default: `fast` |

**Response**

Returns an `IncidentContext` JSON object:

```json
{
  "incident_id": "inc-001",
  "timestamp": "2026-05-20T10:00:00Z",
  "causal_chain": [
    {
      "event_id": "evt-001",
      "timestamp": "2026-05-20T09:55:00Z",
      "kind": "deploy",
      "service": "payment-service",
      "description": "Deployment v2.1.0 rolled out",
      "attributes": {
        "deployment_id": "deploy-042"
      },
      "causal_edge": "deployed_before",
      "signal_density": 0.6
    }
  ],
  "related_services": ["payment-service", "auth-service"],
  "similar_incidents": [
    {
      "incident_id": "inc-087",
      "timestamp": "2026-05-12T14:20:00Z",
      "similarity": 0.85,
      "shape": "cascading_failure",
      "resolution": "rollback_deploy",
      "resolution_time_seconds": 300,
      "success_rate": 0.85
    }
  ],
  "symptoms": [
    {
      "type": "error_rate",
      "service": "payment-service",
      "metric": "http_5xx_rate",
      "threshold": 0.05,
      "observed": 0.24,
      "description": "HTTP 5xx rate spiked above 5%"
    },
    {
      "type": "timeout",
      "service": "payment-service",
      "description": "Upstream database connection timeouts"
    }
  ],
  "suggested_actions": [
    {
      "action": "rollback_deploy",
      "description": "Roll back payment-service to previous healthy release",
      "success_rate": 0.85,
      "avg_time_to_resolve_seconds": 300,
      "priority": 1
    }
  ],
  "partial": false,
  "warnings": [],
  "confidence": 0.82,
  "explain": "Deployment deploy-042 on payment-service preceded error_rate and timeout symptoms; matches historical incident inc-087 (similarity 0.85).",
  "explain_report": {
    "narrative": "Deployment deploy-042 on payment-service preceded elevated 5xx errors and timeouts.",
    "confidence_breakdown": {
      "causal_chain_strength": 0.85,
      "symptom_coverage": 0.8,
      "historical_match": 0.85,
      "remediation_confidence": 0.85
    },
    "key_findings": [
      "deploy-042 occurred 5 minutes before error_rate spike"
    ],
    "data_gaps": [],
    "alternative_hypotheses": [
      "Upstream auth-service latency regression"
    ]
  }
}
```

| Field | Type | Description |
|---|---|---|
| `incident_id` | string | The incident identifier |
| `timestamp` | string (date-time) | Incident timestamp |
| `causal_chain` | array of `CausalEvent` | Ordered causal events with `event_id`, `timestamp`, `kind`, `service`, `description`, `attributes`, `causal_edge`, and `signal_density` |
| `related_services` | array of string | Services involved in the incident graph |
| `similar_incidents` | array of `SimilarIncident` | Matched historical incidents with `incident_id`, `timestamp`, `similarity`, `shape`, `resolution`, `resolution_time_seconds`, and `success_rate` |
| `symptoms` | array of `Symptom` | Structured symptoms with `type` (`latency_spike`, `error_rate`, `timeout`, `memory_leak`, `cpu_spike`, `deployment_fail`), `service`, optional `metric`/`threshold`/`observed`, and `description` |
| `suggested_actions` | array of `RemediationAction` | Ranked remediations with `action`, `description`, `success_rate`, `avg_time_to_resolve_seconds`, and `priority` |
| `partial` | boolean | Omitted when `false`; `true` when one or more enrichment subsystems failed |
| `warnings` | array of string | Omitted when empty; human-readable diagnostics for any failed enrichment subsystem |
| `confidence` | number | Overall reconstruction confidence clamped to `[0.0, 1.0]` |
| `explain` | string | Concise human-readable explanation of the reconstruction |
| `explain_report` | object | Optional structured explanation containing `narrative`, `confidence_breakdown`, `key_findings`, `data_gaps`, and `alternative_hypotheses` |

---

### POST /incidents/{incident_id}/reconstruct

Reconstruct an incident by path parameter.

**Path Parameters**

| Parameter | Type | Description |
|---|---|---|
| incident_id | string | The incident identifier |

**Query Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| mode | string | fast | Reconstruction mode: `fast` or `deep` |

**Response** -- same as `POST /reconstruct`.

---

### GET /graph/service/{service}

Get the service graph neighborhood for a given service.

**Path Parameters**

| Parameter | Type | Description |
|---|---|---|
| service | string | The service name |

**Query Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| depth | int | 3 | Graph traversal depth |

**Response**

```json
{
  "service": "payment-service",
  "nodes": [
    {"id": "payment-service", "type": "service", "label": "payment-service"},
    {"id": "auth-service", "type": "service", "label": "auth-service"}
  ],
  "edges": [
    {"from": "payment-service", "to": "auth-service", "type": "calls", "weight": 0.95}
  ]
}
```

---

### GET /graph/incident/{incident_id}

Get the incident graph showing events and their relationships.

**Path Parameters**

| Parameter | Type | Description |
|---|---|---|
| incident_id | string | The incident identifier |

**Response**

```json
{
  "incident_id": "inc-001",
  "nodes": [
    {"id": "evt-001", "type": "event", "event_type": "deploy"},
    {"id": "evt-002", "type": "event", "event_type": "http_request"}
  ],
  "edges": [
    {"from": "evt-001", "to": "evt-002", "type": "triggered", "confidence": 0.9}
  ]
}
```

---

### POST /feedback/remediation

Record a remediation action or operator helpfulness vote on a remediation suggestion.

**Request Body (Canonical Remediation)**

```json
{
  "remediation_id": "rem-001",
  "incident_id": "inc-001",
  "action": "rollback_deploy",
  "timestamp": "2026-05-20T10:05:00Z",
  "operator": "on-call@example.com",
  "attributes": {
    "deployment_id": "deploy-042"
  }
}
```

**Request Body (Operator Vote)**

```json
{
  "remediation_id": "inc-001-action-0",
  "incident_id": "inc-001",
  "vote": "helpful",
  "comment": "Rollback restored service latency"
}
```

When `vote` is provided, `"helpful"` maps to outcome code `200` (`success`) and `"unhelpful"` maps to `500` (`failed`). Invalid payloads return HTTP 400.

**Response**

```json
{
  "status": "recorded",
  "success": true
}
```

---

### POST /feedback/incident

Record feedback on an incident reconstruction or remediation outcome.

**Request Body (Canonical Outcome)**

```json
{
  "feedback_id": "fb-001",
  "remediation_id": "rem-001",
  "incident_id": "inc-001",
  "outcome_code": 200,
  "outcome_category": "success",
  "time_to_resolve_seconds": 300,
  "timestamp": "2026-05-20T10:10:00Z",
  "notes": "Rollback resolved the incident"
}
```

**Request Body (Incident Accuracy)**

```json
{
  "incident_id": "inc-001",
  "accurate": true,
  "actual_root_cause": "connection pool exhaustion",
  "notes": "Root cause analysis matched the postmortem"
}
```

When `accurate` is provided, `remediation_id` is not required; `true` maps to outcome code `200` (`success`) and `false` maps to `500` (`failed`). Invalid payloads return HTTP 400.

**Response**

```json
{
  "status": "recorded",
  "success": true
}
```

---

## Alerting

Cortex supports scheduled LQL alert monitors, silences, evaluation history, and outbound notification channels (`slack`, `pagerduty`, `email`, `webhook`). Alert evaluation is controlled by the `alerts` section in `configs/loza-cortex.defaults.yaml`:

| Config Key | Default | Description |
|---|---|---|
| `alerts.enabled` | `true` | Enable the background alert scheduler |
| `alerts.tick_interval` | `5s` | Scheduler polling interval for due monitors |
| `alerts.query_timeout` | `10s` | Per-monitor evaluation query timeout |
| `alerts.max_concurrency` | `4` | Maximum concurrent monitor evaluations |
| `alerts.allow_private_webhooks` | `false` | Permit webhook delivery to loopback/private IP ranges |
| `alerts.max_retries` | `3` | Maximum notification delivery retry attempts |

Read endpoints require the `reader` role; create, update, delete, test, and silence endpoints require the `writer` role. When alert storage is not configured, alerting routes return `503 Service Unavailable`.

### GET /alerts/monitors

List all configured alert monitors. Expired `silenced_until` timestamps are cleared in the response. Requires the `reader` role.

**Response** (`200 OK`)

```json
{
  "monitors": [
    {
      "id": "mon-a1b2c3d4e5f6",
      "name": "High 5xx rate",
      "description": "Alert when payment-service 5xx count exceeds threshold",
      "query": "FROM events | WHERE service == 'payment-service' | COUNT",
      "operator": ">",
      "threshold": 10,
      "window": "5m",
      "interval_seconds": 60,
      "severity": "critical",
      "enabled": true,
      "icon": "bell",
      "channel_ids": ["ch-112233445566"],
      "state": "ok"
    }
  ],
  "total": 1
}
```

---

### POST /alerts/monitors

Create a new alert monitor. Requires the `writer` role. If `id` is omitted, Cortex generates a `mon-<hex>` identifier and initializes `state` to `"pending"`.

Valid `operator` values: `>`, `>=`, `<`, `<=`, `=`, `!=` (default `>`). Valid `window` values: `1m`, `5m`, `10m`, `15m`, `1h`, `24h`, `none` (default `5m`). `interval_seconds` must be between `10` and `86400` (default `60`). Valid `severity` values: `critical`, `warning`, `info` (default `warning`).

**Response**: `201 Created` with the saved `AlertMonitor` object, or `400 Bad Request` on validation failure.

---

### GET /alerts/monitors/{monitor_id}

Retrieve a single alert monitor by ID. Requires the `reader` role.

**Response**: `200 OK` with the `AlertMonitor` object, or `404 Not Found`.

---

### PUT /alerts/monitors/{monitor_id}

Update an existing alert monitor's configuration while preserving runtime evaluation state (`state`, `last_value`, `last_evaluated_at`, `last_transition_at`, `last_error`, `incident_id`, `silenced_until`). Requires the `writer` role.

**Response**: `200 OK` with the updated `AlertMonitor` object, `400 Bad Request`, or `404 Not Found`.

---

### DELETE /alerts/monitors/{monitor_id}

Delete an alert monitor and any associated silences. Requires the `writer` role.

**Response** (`200 OK`, or `404 Not Found`)

```json
{
  "deleted": true,
  "id": "mon-a1b2c3d4e5f6"
}
```

---

### POST /alerts/monitors/{monitor_id}/test

Evaluate an alert monitor immediately on demand. Requires the `writer` role. Runs as a dry run by default; pass `?record=true` to persist the evaluation and trigger notifications.

**Response** (`200 OK`, `404 Not Found`, or `503 Service Unavailable`)

```json
{
  "monitor": {},
  "evaluation": {},
  "deliveries": []
}
```

---

### POST /alerts/monitors/{monitor_id}/silence

Silence outbound notifications for a monitor until a future timestamp. Requires the `writer` role. Supply either `ends_at` (RFC3339 timestamp in the future) or `duration_minutes` (defaults to `30` when omitted or `<= 0`).

**Request Body**

```json
{
  "duration_minutes": 60,
  "reason": "Planned maintenance window"
}
```

**Response**: `201 Created` with `{"silence": ..., "monitor": ...}`, `400 Bad Request`, or `404 Not Found`.

---

### DELETE /alerts/monitors/{monitor_id}/silence

Remove all active silences for a monitor and clear `silenced_until`. Requires the `writer` role.

**Response**: `200 OK` with `{"monitor": ...}`, or `404 Not Found`.

---

### GET /alerts/monitors/{monitor_id}/history

List evaluations, notification deliveries, and silences for a specific monitor. Requires the `reader` role.

**Query Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `limit` | int | `50` | Maximum records to return (max `200`) |
| `offset` | int | `0` | Pagination offset (max `10000`) |
| `transitions` | bool | `false` | When `true`, return only state-transition evaluations |

**Response** (`200 OK`)

```json
{
  "evaluations": [],
  "deliveries": [],
  "silences": []
}
```

---

### GET /alerts/history

List alert evaluations across all monitors. Requires the `reader` role.

**Query Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `limit` | int | `100` | Maximum records to return (max `500`) |
| `offset` | int | `0` | Pagination offset (max `10000`) |
| `transitions` | bool | `true` | Returns only state transitions unless `transitions=false` |

**Response** (`200 OK`)

```json
{
  "evaluations": [],
  "total": 0
}
```

---

### GET /alerts/channels

List all configured notification channels. Secret config fields (`webhook_url`, `routing_key`, `token`, `secret`, `auth_token`, `password`, `smtp_password`, `api_key`, `signing_key`) are redacted in API responses and replaced with `has_secret` and `secret_keys`. Requires the `reader` role.

**Response** (`200 OK`)

```json
{
  "channels": [],
  "total": 0
}
```

---

### POST /alerts/channels

Create a notification channel (`type` must be `slack`, `pagerduty`, `email`, or `webhook`). Destination URLs are validated against private/loopback SSRF rules unless `alerts.allow_private_webhooks` is `true`. Requires the `writer` role.

**Request Body**

```json
{
  "name": "Ops Webhook",
  "type": "webhook",
  "enabled": true,
  "config": {
    "webhook_url": "https://hooks.example.com/alerts"
  }
}
```

**Response**: `201 Created` with the sanitized `NotificationChannel`, or `400 Bad Request`.

---

### PUT /alerts/channels/{channel_id}

Update a notification channel. Omitting a secret key or sending the masked placeholder preserves the previously stored secret. Requires the `writer` role.

**Response**: `200 OK` with the sanitized `NotificationChannel`, `400 Bad Request`, or `404 Not Found`.

---

### DELETE /alerts/channels/{channel_id}

Delete a notification channel. Requires the `writer` role.

**Response** (`200 OK`, or `404 Not Found`)

```json
{
  "deleted": true,
  "id": "ch-112233445566"
}
```

---

### POST /alerts/channels/{channel_id}/test

Send a test notification to a configured channel. Requires the `writer` role.

**Response**: `200 OK` with `{"delivery": ...}` when `delivery.status == "delivered"`, `502 Bad Gateway` with `{"delivery": ...}` when delivery fails, `404 Not Found`, or `503 Service Unavailable`.

---

### POST /graphql

GraphQL endpoint for flexible queries. Supports querying incidents, events, signatures, graph, and remediations.

**Example Query**

```graphql
query {
  incident(id: "inc-001") {
    id
    status
    severity
    primary_service
    affected_services
  }
}
```

---

### GET /ws

WebSocket endpoint for action-based RPC. `/ws` is served on the same HTTP listener port (`9312` by default, configured via `server.port` / `CORTEX_SERVER_PORT`).

**Connection**

```
ws://localhost:9312/ws
```

When `authentication.enabled` is true, pass `Authorization: Bearer <api-key>` on the HTTP upgrade request. The upgrade requires at least the `reader` role; calling the `ingest_event` action additionally requires the `writer` role (defense-in-depth check inside the WebSocket dispatcher). Maximum incoming frame size is 1 MiB. Browser origins must match `server.allowed_origins`, or a plain `http://` loopback origin (`localhost`, `127.0.0.1`, `[::1]`) when `server.dev_allow_localhost_origins` is enabled in non-production environments.

**Request Frame (`WebSocketRequest`)**

Every client message is a JSON object with an `action` field and action-specific parameters:

| Field | Type | Used by actions | Description |
|---|---|---|---|
| `action` | string | All (required) | One of `healthz`, `ingest_event`, `reconstruct`, `service_graph`, `incident_graph`, `graphql` |
| `event` | object | `ingest_event` | Event map converted via `eventconv.FromRawMap` |
| `incident_id` | string | `reconstruct`, `incident_graph` | Target incident identifier |
| `mode` | string | `reconstruct` | Reconstruction mode: `fast` (default) or `deep` |
| `service` | string | `service_graph` | Target service name |
| `depth` | integer | `service_graph`, `incident_graph` | Graph traversal depth (clamped to server limits) |
| `query` | string | `graphql` | GraphQL query document (can also be supplied in `variables.query`) |
| `variables` | object | `graphql` | Optional GraphQL variables map |
| `operationName` | string | `graphql` | Optional GraphQL operation name |

**Supported Actions**

| Action | Required Role | Description |
|---|---|---|
| `healthz` | `reader` | Returns server health and readiness (`{"status": "OK", "ready": true}`) |
| `ingest_event` | `writer` | Ingests a single event; returns `{"status": "accepted", "id": "<event_id>"}`. Batch ingestion is HTTP-only (`POST /events/batch`). |
| `reconstruct` | `reader` | Reconstructs an incident in `fast` (default) or `deep` mode; returns `IncidentContext` |
| `service_graph` | `reader` | Returns the service neighborhood graph for `service` up to `depth` |
| `incident_graph` | `reader` | Returns the incident graph for `incident_id` up to `depth` |
| `graphql` | `reader` | Executes a GraphQL `query` with optional `variables` and `operationName` |

**Example Requests**

Health check:

```json
{
  "action": "healthz"
}
```

Ingest an event (requires `writer` role when authentication is enabled):

```json
{
  "action": "ingest_event",
  "event": {
    "id": "evt-ws-001",
    "kind": "http",
    "service": "payment-service",
    "timestamp": "2026-05-20T10:00:00Z",
    "incident_id": "inc-001",
    "attrs": {
      "status_code": 500
    }
  }
}
```

Reconstruct an incident:

```json
{
  "action": "reconstruct",
  "incident_id": "inc-001",
  "mode": "fast"
}
```

Query service graph, incident graph, or GraphQL:

```json
{
  "action": "service_graph",
  "service": "payment-service",
  "depth": 3
}
```

```json
{
  "action": "incident_graph",
  "incident_id": "inc-001",
  "depth": 3
}
```

```json
{
  "action": "graphql",
  "query": "query GetIncident($id: ID!) { incident(id: $id) { id status severity } }",
  "variables": {
    "id": "inc-001"
  },
  "operationName": "GetIncident"
}
```

**Response Frames (`WebSocketResponse`)**

Successful actions return a `result` frame:

```json
{
  "type": "result",
  "data": {
    "status": "OK",
    "ready": true
  }
}
```

Failed or unauthorized actions return an `error` frame (the connection stays open for subsequent requests):

```json
{
  "type": "error",
  "error": "writer role required for ingest operations"
}
```

Sending an unrecognized `action` returns `{"type": "error", "error": "unknown websocket action \"<action>\""}`.
