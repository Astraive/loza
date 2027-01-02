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

Browser cross-origin requests are validated against `server.allowed_origins` (fail-closed by default). For local development in non-production environments, setting `server.dev_allow_localhost_origins: true` (or `CORTEX_DEV_ALLOW_LOCALHOST_ORIGINS=true`) additionally permits plain `http://` loopback origins (`http://localhost`, `http://127.0.0.1`, `http://[::1]` with optional numeric port); Cortex refuses to start if `server.dev_allow_localhost_origins` is enabled when `environment` is `production`. Specific loopback origins may also be listed explicitly in `server.allowed_origins`. Preflight `OPTIONS` requests are handled before authentication and rate limiting, returning HTTP 200 for allowed origins with `Access-Control-Allow-Origin` echoed to the matched origin (never `*`), `Access-Control-Allow-Methods: GET, POST, PUT, PATCH, DELETE, OPTIONS`, and `Access-Control-Allow-Headers: Authorization, Content-Type, X-Request-Id, X-API-Key`. Untrusted cross-origin requests receive HTTP 403.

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

| Endpoint | Method | Description |
|---|---|---|
| `/healthz` | GET | Liveness probe |
| `/readyz` | GET | Readiness probe |
| `/metrics` | GET | Prometheus metrics |
| `/events` | POST | Ingest a single event |
| `/events/batch` | POST | Ingest a batch of events |
| `/events/jsonl` | POST | Ingest NDJSON stream |
| `/incidents` | GET | List recent incidents |
| `/reconstruct` | POST | Reconstruct incident context |
| `/incidents/{incident_id}/reconstruct` | POST | Reconstruct by incident ID |
| `/graph/service/{service}` | GET | Get service graph neighborhood |
| `/graph/incident/{incident_id}` | GET | Get incident graph |
| `/feedback/remediation` | POST | Record a remediation action |
| `/feedback/incident` | POST | Record incident remediation feedback |
| `/graphql` | POST | GraphQL query endpoint |
| `/ws` | GET | WebSocket action-based RPC endpoint (shared HTTP port 9312) |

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

### GET /metrics

Prometheus metrics endpoint. Returns metrics in Prometheus exposition format.

**Response**

```
200 OK
Content-Type: text/plain; version=0.0.4; charset=utf-8
```

---

### POST /events

Ingest a single event.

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

Ingest a batch of events.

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

Ingest events in NDJSON format (one JSON object per line).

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
