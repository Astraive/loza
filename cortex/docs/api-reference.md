# API Reference

Cortex exposes HTTP REST, gRPC, WebSocket, and GraphQL APIs. REST endpoints are documented below; gRPC authentication is described in [gRPC Authentication](#grpc-authentication).

## Authentication

All API endpoints require authentication when `authentication.enabled` is true in the config. Authenticate by passing an API key in the `Authorization` header:

```
Authorization: Bearer <api-key>
```

The `/healthz`, `/readyz`, and `/metrics` endpoints do not require authentication.

## Rate Limiting

When `rate_limit.enabled` is true, requests are throttled per API key and per IP address. Limits are configured via `rate_limit.per_api_key_rpm` and `rate_limit.per_ip_rpm`.

## CORS

Browser cross-origin requests are validated against `server.allowed_origins` plus validated local loopback development origins (`http://localhost[:port]`, `http://127.0.0.1[:port]`, `http://[::1][:port]`).

- Allowed origins receive an exact `Access-Control-Allow-Origin: <origin>` header (wildcard `*` is never emitted).
- Preflight `OPTIONS` requests are handled before authentication and rate limiting, allowing methods `GET, POST, OPTIONS` and headers `Authorization, Content-Type, X-Request-Id`.
- Untrusted origins outside the allowlist are rejected with `403 Forbidden` and no `Access-Control-Allow-Origin` header.

## gRPC Authentication

The gRPC API (port 9313 by default) is protected by unary and stream interceptors installed when the server is constructed. Both interceptors use the same `Auth` component, API keys, and rate limiter as the HTTP API, so a single configuration covers both transports.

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
| `/feedback/remediation` | POST | Record remediation feedback |
| `/feedback/incident` | POST | Record incident feedback |
| `/graphql` | POST | GraphQL query endpoint |
| `/ws` | GET | WebSocket live event stream |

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

List recent incidents directly from the incident store (requires `reader` role).

**Query Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| limit | int | 20 | Maximum number of incidents to return (clamped to `1..100`) |
| offset | int | 0 | Pagination offset (clamped to `>= 0`) |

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

When no incidents exist, `incidents` is always an empty JSON array (`[]`).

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

```json
{
  "incident_id": "inc-001",
  "mode": "fast",
  "causal_chain": [
    {
      "event_id": "evt-001",
      "event_type": "deploy",
      "service": "payment-service",
      "timestamp": "2026-05-20T09:55:00Z",
      "edges": [
        {"to": "evt-002", "type": "triggered", "confidence": 0.9}
      ]
    }
  ],
  "symptoms": ["5xx_spike", "timeout", "connection_pool_exhausted"],
  "similar_incidents": [
    {
      "incident_id": "inc-087",
      "similarity": 0.85,
      "matched_symptoms": ["5xx_spike", "timeout"],
      "matched_services": ["payment-service"]
    }
  ],
  "suggested_remediations": [
    {
      "action": "rollback_deploy",
      "confidence": 0.9,
      "success_rate": 0.85,
      "historical_count": 12
    }
  ],
  "confidence": 0.82,
  "elapsed_ms": 45
}
```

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

Record either a remediation execution (`models.Remediation`) or an operator remediation vote (`vote: "helpful" | "unhelpful"`).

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
  "comment": "Rollback mitigated the error spike"
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| remediation_id | string | Yes | The remediation identifier |
| incident_id | string | Yes | The incident identifier |
| signature_id | string | No | The associated incident signature (canonical payload) |
| action | string | Conditional | Required for canonical remediation payloads when `vote` is omitted |
| vote | string | Conditional | Operator vote (`helpful` maps to outcome `200`, `unhelpful` maps to `500`) |
| comment | string | No | Optional operator comment when submitting a `vote` |
| timestamp | string (date-time) | No | Defaults to the current time if omitted |
| operator | string | No | The operator who performed the remediation |
| attributes | object | No | Additional remediation attributes |

**Response**

```json
{
  "status": "recorded",
  "success": true
}
```

Invalid payloads return `400 Bad Request`.

---

### POST /feedback/incident

Record feedback on an incident reconstruction. Supports both canonical `RemediationFeedback` payloads and incident accuracy payloads (without requiring a stored `remediation_id`).

**Request Body (Canonical Remediation Feedback)**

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

**Request Body (Incident Accuracy Feedback)**

```json
{
  "incident_id": "inc-001",
  "accurate": true,
  "actual_root_cause": "payment-service deployment v2.4.1",
  "notes": "Confirmed root cause"
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| feedback_id | string | No | The feedback identifier (auto-generated if omitted) |
| remediation_id | string | No | Optional remediation identifier; omitted for incident-level accuracy feedback |
| incident_id | string | Yes | The incident identifier |
| outcome_code | integer | Conditional | HTTP-style outcome code from 100 to 599 (required when `accurate` is omitted) |
| outcome_category | string | No | Derived from `outcome_code` and overwritten by the server; callers need not provide it |
| accurate | boolean | Conditional | Incident accuracy flag (`true` maps to outcome `200`, `false` maps to `500`) |
| actual_root_cause | string | No | Optional actual root cause recorded with accuracy feedback |
| time_to_resolve_seconds | integer | No | Time to resolve, in seconds |
| timestamp | string (date-time) | No | Defaults to the current time if omitted |
| notes | string | No | Additional operator notes |

**Response**

```json
{
  "status": "recorded",
  "success": true
}
```

Invalid payloads return `400 Bad Request`.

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

WebSocket endpoint for live event streaming. Connect and send a subscription message to receive events in real time.

**Connection**

```
ws://localhost:9312/ws
```

**Subscribe Message**

```json
{
  "type": "subscribe",
  "filter": {
    "services": ["payment-service"],
    "event_types": ["http_request"]
  }
}
```

**Event Message**

```json
{
  "type": "event",
  "data": {
    "id": "evt-001",
    "kind": "http",
    "service": "payment-service",
    "timestamp": "2026-05-20T10:00:00Z"
  }
}
```
