# Authorization

## Overview

LOZA uses Role-Based Access Control (RBAC) with Attribute-Based Access Control (ABAC) restrictions. Every API key carries a role that determines which permissions it has, plus optional attribute restrictions that further limit what it can do.

## RBAC Roles

### Roles Matrix

| Role | events:write | events:read | events:delete | logs:write | logs:read | logs:edit | logs:delete | traces:write | traces:read | metrics:write | metrics:read | heartbeat:write | schema:write | schema:read | pii_audit:read | status:read | project:admin |
|------|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| `collector_ingest_public` | x | | | | | | | | | | | x | | | | | |
| `collector_ingest_server` | x | | | x | | | | x | | x | | x | | | | | |
| `collector_ingest_enterprise` | x | | | x | | | | x | | x | | x | | | | | |
| `project_readonly` | | x | | | x | | | | x | | x | | | x | x | x | |
| `project_operator` | | x | | | x | | | | x | | x | | x | x | x | x | |
| `project_admin` | | x | x | | x | | | | x | | x | | x | x | x | x | x |
| `user` | | | | | x | | | | | | | | | | | | |
| `client` | | | | x | x | | | | | | | | | | | | |
| `admin` | | | | x | x | x | x | | | | | | | | | | |
| `superadmin` | | | | x | x | x | x | | | | | | | | | | x |

### Role Definitions

#### `collector_ingest_public`

For frontend/browser/mobile SDKs. Minimal permissions — events and heartbeats only.

- **Permissions**: `events:write`, `heartbeat:write`
- **Key kind**: `pub`
- **Forced restrictions**: PII never allowed, attachments never allowed, origin allowlist required

#### `collector_ingest_server`

For backend/server SDKs. Full ingest across all signal types.

- **Permissions**: `events:write`, `logs:write`, `traces:write`, `metrics:write`, `heartbeat:write`
- **Key kind**: `sec`

#### `collector_ingest_enterprise`

For enterprise ingest deployments. In the Collector RBAC definition (`collector/internal/auth/roles.go`), this role currently grants the same permission bundle as `collector_ingest_server`.

- **Permissions**: `events:write`, `logs:write`, `traces:write`, `metrics:write`, `heartbeat:write`
- **Key kind**: `sec`
- **Requires**: mTLS or HMAC authentication

#### `project_readonly`

For dashboards, support tools, and read-only access to stored data.

- **Permissions**: `events:read`, `logs:read`, `traces:read`, `metrics:read`, `schema:read`, `pii_audit:read`, `status:read`
- **Key kind**: N/A (control plane keys)

#### `project_operator`

For DevOps and infrastructure automation. Read access plus schema management, with no ingest write permissions.

- **Permissions**: `events:read`, `logs:read`, `traces:read`, `metrics:read`, `schema:write`, `schema:read`, `pii_audit:read`, `status:read`
- **Key kind**: N/A (control plane keys)

#### `project_admin`

Full administrative access. **Does NOT include ingest permissions** — ingest and admin are separate concerns.

- **Permissions**: `events:read`, `events:delete`, `logs:read`, `traces:read`, `metrics:read`, `schema:read`, `schema:write`, `pii_audit:read`, `status:read`, `project:admin`
- **Key kind**: N/A (control plane keys)

#### Log-Focused Roles (`user`, `client`, `admin`, `superadmin`)

LOZA also defines four log-oriented RBAC roles used with `mode: private` and `mode: public` credentials (see [Authentication — RBAC roles and credential modes](authentication.md#rbac-roles-and-credential-modes)):

- **`user`**: Read-only log access (`logs:read`). Allowed in `mode: private`.
- **`client`**: Read and write log access (`logs:read`, `logs:write`). The only role permitted for `mode: public` credentials (which also require an origin allowlist); also allowed in `mode: private`.
- **`admin`**: Full log lifecycle access (`logs:read`, `logs:write`, `logs:edit`, `logs:delete`). Allowed in `mode: private` only; never assign to browser-exposed credentials.
- **`superadmin`**: All `admin` log permissions plus project administration (`logs:read`, `logs:write`, `logs:edit`, `logs:delete`, `project:admin`). Allowed in `mode: private` only; never assign to browser-exposed credentials.

## Permissions Reference

| Permission | Description | Used By |
|------------|-------------|---------|
| `events:write` | Ingest events | Ingest SDKs |
| `events:read` | Query/read events | CLI, dashboards |
| `events:delete` | Delete events | Admin |
| `logs:write` | Ingest logs | Ingest SDKs, `client`/`admin`/`superadmin` |
| `logs:read` | Query/read logs | CLI, dashboards, `user`/`client`/`admin`/`superadmin` |
| `logs:edit` | Edit logs | `admin`, `superadmin` |
| `logs:delete` | Delete logs | `admin`, `superadmin` |
| `traces:write` | Ingest traces | Ingest SDKs |
| `traces:read` | Query/read traces | CLI, dashboards |
| `metrics:write` | Ingest metrics | Ingest SDKs |
| `metrics:read` | Query/read metrics | CLI, dashboards |
| `heartbeat:write` | Send heartbeats | All SDKs |
| `schema:write` | Publish/update schemas | DevOps, CI/CD |
| `schema:read` | Read schemas | Dashboards |
| `pii_audit:read` | Audit PII fields | Compliance tools |
| `status:read` | Read collector `/status` | Project roles |
| `project:admin` | Project-level admin | Admin panel, `project_admin`, `superadmin` |

## ABAC Restrictions

Each API key can have attribute-based restrictions that further limit access beyond RBAC roles.

### Restriction Reference

| Restriction | Type | Description | Default |
|-------------|------|-------------|---------|
| `allowed_envs` | `string[]` | Permitted environments (`X-Loza-Env` header) | All |
| `allowed_services` | `string[]` | Permitted service names (`X-Loza-Service` header) | All |
| `allowed_origins` | `string[]` | Permitted HTTP Origins | Required for `pub` keys |
| `allowed_ips` | `string[]` | Permitted IP addresses/CIDRs (e.g., `10.0.0.0/8`) | All |
| `max_payload_bytes` | `int` | Maximum request body size | 262144 (256KB) |
| `max_requests_per_minute` | `int` | Request rate limit per key | 1000 |
| `max_events_per_minute` | `int` | Event rate limit per key | 10000 |
| `sampling_rate` | `float` | Event sampling rate (0.0–1.0) | 1.0 |
| `allow_pii` | `bool` | Allow PII in event payloads | `false` for `pub` |
| `allow_attachments` | `bool` | Allow file attachments | `false` for `pub` |

### Configuration Example

```yaml
auth:
  keys:
    - name: "prod-backend"
      key_id: "k2M9aQp"
      secret_env: "PROD_KEY_SECRET"
      kind: "sec"
      roles: ["collector_ingest_server"]
      allowed_envs: ["prod", "staging"]
      allowed_services: ["checkout-api", "payment-api"]
      allowed_ips: ["10.0.0.0/8", "172.16.0.0/12"]
      max_requests_per_minute: 5000
      max_events_per_minute: 50000
      max_payload_bytes: 524288
```

### Public Key Restrictions

Public keys (`lz_pub_*`) have forced restrictions that cannot be overridden:

- `allow_pii: false` — always
- `allow_attachments: false` — always
- `allowed_origins: [...]` — required, must be explicitly configured
- Lower default rate limits
- Smaller default payload limits

## Collector-Scoped Routes and Global Operations

Every Collector data route is registered under the canonical collector-scoped path `/collectors/{collector}/...`. Legacy root paths (such as `/events` or `/query`) are registered only when `auth.default_collector` is configured for migration compatibility.

### `CollectorGrants`, `routePerm`, and `collectorPerm`

Collector-scoped credentials attach `CollectorGrants` to `AuthContext`. Each `CollectorGrant` binds a principal to one collector slug, its permitted environments (`X-Loza-Env`), and explicit collector-scoped permissions.

`BuildMux` (`collector/server/http/server.go`) evaluates two distinct permission parameters:

- **Canonical routes (`/collectors/{collector}/...`)**: Evaluated by `collectorProtect` using **`collectorPerm`** against the principal's `CollectorGrants` (and, for role-bound credentials, the expanded role permissions). The legacy `routePerm` middleware is not applied on canonical routes.
- **Legacy root routes (`/<route>`, when `default_collector` is set)**: Evaluated by both `protect` using **`routePerm`** (the historical RBAC permission vocabulary) and `collectorProtect` using **`collectorPerm`** in legacy compatibility mode.

Because canonical collector grants use a narrower permission vocabulary (`events:read`, `events:write`, `events:delete`, `logs:write`, `traces:write`, `metrics:write`, `project:admin`), **`routePerm` and `collectorPerm` differ on 12 routes**:

- Read-only status, validation, and schema inspection endpoints (`GET /status`, `POST /validate`, `GET /schema`, `GET /schema/fields`, `POST /schema/check`, `POST /schema/diff`, `GET /schema/blueprint`) require `status:read` or `schema:read` on legacy routes (`routePerm`) but `events:read` on canonical routes (`collectorPerm`).
- Policy, triage write, schema publish, and PII audit endpoints (`PUT /error-groups/{fingerprint}/triage`, `POST /policy/validate`, `POST /schema/publish`, `POST /schema/blueprint`, `POST /audit/pii`) require `schema:write`, `schema:read`, or `pii_audit:read` on legacy routes (`routePerm`) but `project:admin` on canonical routes (`collectorPerm`).

### Global-Only Operations (`scoped_operation_unsupported`)

Eleven Collector operations affect process-wide state (sink testing, schema/blueprint publishing, replay, PII audit, retention, and DLQ management) and are registered via `globalRoute` in `collector/server/http/server.go` with matching handler guards in `collector/cmd/loza-collector/`:

- Calling any global-only route on a canonical `/collectors/{collector}/...` path always returns **HTTP `400 Bad Request`** with `{"error":"scoped_operation_unsupported"}` (after `collectorProtect` runs).
- Calling any global-only route on a legacy root path with a principal whose `AuthContext.CollectorGrants` is non-empty also returns **HTTP `400 Bad Request`** with `{"error":"scoped_operation_unsupported"}`.
- To call a global-only operation, configure `auth.default_collector` (so legacy root routes are registered) and authenticate with an **unscoped** key (empty `CollectorGrants`) that holds the required legacy `routePerm`.

```http
HTTP/1.1 400 Bad Request
Content-Type: application/json

{"error":"scoped_operation_unsupported"}
```

## Route-Level Permissions

Each built-in Collector endpoint registered by `BuildMux` (`collector/server/http/server.go`) is listed below with its scope behavior, legacy `routePerm`, and canonical `collectorPerm`:

- **`data`**: Available on `/collectors/{collector}<route>` (checked with `collectorPerm`) and on `<route>` when `default_collector` is configured (checked with `routePerm` + legacy `collectorPerm`).
- **`global`**: Global-only operation. Returns HTTP `400` `{"error":"scoped_operation_unsupported"}` on `/collectors/{collector}<route>` and on `<route>` for principals with `CollectorGrants`. Requires an unscoped key on `<route>` with `routePerm`.
- **`public`**: Unauthenticated root endpoint (never wrapped by auth middleware).
- **`metrics`**: Root-only Prometheus metrics endpoint (protected with `routePerm` when enabled; not registered under `/collectors/{collector}/...`).

| Route | Method | Scope | Legacy Permission (`routePerm`) | Canonical Permission (`collectorPerm`) | Description |
|-------|--------|-------|---------------------------------|----------------------------------------|-------------|
| `/events` | `POST` | `data` | `events:write` | `events:write` | Ingest events |
| `/ingest` | `POST` | `data` | `events:write` | `events:write` | Ingest events (alias) |
| `/events/batch` | `POST` | `data` | `events:write` | `events:write` | Ingest event batch |
| `/events/ndjson` | `POST` | `data` | `events:write` | `events:write` | Ingest NDJSON events |
| `/validate` | `POST` | `data` | `schema:read` | `events:read` | Validate event payloads against schema |
| `/otlp/logs` | `POST` | `data` | `logs:write` | `logs:write` | Ingest OTLP logs (legacy path) |
| `/v1/logs` | `POST` | `data` | `logs:write` | `logs:write` | Ingest OTLP logs |
| `/v1/traces` | `POST` | `data` | `traces:write` | `traces:write` | Ingest OTLP traces |
| `/v1/metrics` | `POST` | `data` | `metrics:write` | `metrics:write` | Ingest OTLP metrics |
| `/health` | `GET` | `public` | *(public)* | *(public)* | Health check |
| `/healthz` | `GET` | `public` | *(public)* | *(public)* | Health check alias |
| `/ready` | `GET` | `public` | *(public)* | *(public)* | Readiness check |
| `/readyz` | `GET` | `public` | *(public)* | *(public)* | Readiness check alias |
| `/version` | `GET` | `public` | *(public)* | *(public)* | Collector version info |
| `/status` | `GET` | `data` | `status:read` | `events:read` | Collector status |
| `/sinks` | `GET` | `data` | `events:read` | `events:read` | List configured sinks |
| `/sinks/{name}` | `GET` | `data` | `events:read` | `events:read` | Get sink status |
| `/sinks/{name}/test` | `POST` | `global` | `events:write` | `events:write` | Test sink writeability (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/schema` | `GET` | `data` | `schema:read` | `events:read` | List registered schemas |
| `/schema/fields` | `GET` | `data` | `schema:read` | `events:read` | List schema fields |
| `/schema/check` | `POST` | `data` | `schema:read` | `events:read` | Check schema compatibility |
| `/schema/diff` | `POST` | `data` | `schema:read` | `events:read` | Diff schema versions |
| `/query` | `POST` | `data` | `events:read` | `events:read` | Query events |
| `/lql/query` | `POST` | `data` | `events:read` | `events:read` | Execute LQL query |
| `/database/connections` | `GET` | `data` | `events:read` | `events:read` | List database connections |
| `/database/connections/{name}/test` | `POST` | `data` | `events:read` | `events:read` | Test database connection |
| `/database/query` | `POST` | `data` | `events:read` | `events:read` | Execute database query |
| `/schema/blueprint` | `GET` | `data` | `schema:read` | `events:read` | List schema blueprints |
| `/error-groups/triage` | `GET` | `data` | `events:read` | `events:read` | List error-group triage entries |
| `/error-groups/{fingerprint}/triage` | `PUT` | `data` | `schema:write` | `project:admin` | Upsert error-group triage entry |
| `/tail` | `GET` | `data` | `events:read` | `events:read` | Tail live events |
| `/schema/publish` | `POST` | `global` | `schema:write` | `project:admin` | Publish schema (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/schema/blueprint` | `POST` | `global` | `schema:write` | `project:admin` | Publish schema blueprint (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/replay` | `POST` | `global` | `events:write` | `events:write` | Replay events (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/audit/pii` | `POST` | `global` | `pii_audit:read` | `project:admin` | Audit PII fields (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/policy/validate` | `POST` | `data` | `schema:read` | `project:admin` | Validate governance policy |
| `/retention/apply` | `POST` | `global` | `project:admin` | `project:admin` | Apply retention policy (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/keys` | `POST` | `data` | `project:admin` | `project:admin` | Create API key |
| `/keys/{id}/revoke` | `POST` | `data` | `project:admin` | `project:admin` | Revoke API key |
| `/keys/{id}` | `DELETE` | `data` | `project:admin` | `project:admin` | Revoke API key (DELETE alias) |
| `/keys/{id}/rotate` | `POST` | `data` | `project:admin` | `project:admin` | Rotate API key |
| `/events` | `DELETE` | `data` | `events:delete` | `events:delete` | Delete events |
| `/events/by-tenant/{tenant_id}` | `DELETE` | `data` | `events:delete` | `events:delete` | Delete events by tenant |
| `/events/by-user/{user_id}` | `DELETE` | `data` | `events:delete` | `events:delete` | Delete events by user |
| `/events/{event_id}` | `DELETE` | `data` | `events:delete` | `events:delete` | Delete single event |
| `/dlq` | `GET` | `global` | `events:read` | `events:read` | List dead-letter queue (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/dlq/replay` | `POST` | `global` | `events:write` | `events:write` | Replay all DLQ entries (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/dlq/{id}` | `GET` | `global` | `events:read` | `events:read` | Inspect DLQ entry (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/dlq/{id}/replay` | `POST` | `global` | `events:write` | `events:write` | Replay single DLQ entry (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/dlq/{id}` | `DELETE` | `global` | `events:delete` | `events:delete` | Delete DLQ entry (HTTP 400 `scoped_operation_unsupported` if scoped) |
| `/ws/ticket` | `POST` | `data` | `events:read` | `events:read` | Issue WebSocket tail ticket |
| `/ws/tail` | `GET` | `data` | `events:read` | `events:read` | WebSocket live tail stream (when WebSocket handler is enabled) |
| `/metrics` | `GET` | `metrics` | `events:read` | *(root-only)* | Prometheus metrics (when metrics are enabled) |

## Default-Deny Rules

All authorization decisions follow default-deny. If any condition is not explicitly allowed, access is denied.

| Condition | Decision |
|-----------|----------|
| Unknown role | Deny |
| Unknown permission | Deny |
| Missing env when `allowed_envs` configured | Deny |
| Missing service when `allowed_services` configured | Deny |
| Missing origin for public key | Deny |
| Missing auth on protected route | Deny |
| Missing IP when `allowed_ips` configured | Deny |
| Key not found | Deny |
| Key revoked | Deny |
| Key expired | Deny |
| Payload exceeds `max_payload_bytes` | Deny (413) |
| Rate limit exceeded | Deny (429) |

## Validation Flow

The collector validates every request through a 17-step pipeline:

```
 1. Parse Authorization header → extract key
 2. ParseKey(raw) → kind, env, key_id, secret
 3. Local dev keys → auto-authorize as collector_ingest_server
 4. Cache lookup by key_id (60s positive, 10s negative)
 5. Cache miss → KeyStore.FindByKeyID()
 6. Check revoked / expired
 7. Verify kind prefix matches DB record
 8. HMAC-SHA256(incoming secret) == stored hash (constant-time)
 9. Build AuthContext (org, project, roles, permissions)
10. Public keys → force allow_pii=false, allow_attachments=false
11. Check X-Loza-Env against allowed_envs
12. Check X-Loza-Service against allowed_services
13. Check Origin against allowed_origins
14. Check remote IP against allowed_ips
15. Check Content-Length against max_payload_bytes
16. Apply per-key rate limit (requests/min + events/min)
17. Attach AuthContext to request context → call next handler
```

## Audit Events

All authorization-sensitive actions emit audit events for compliance and debugging:

| Event | Description |
|-------|-------------|
| `key.authenticated` | Successful authentication |
| `key.failed` | Invalid, revoked, or expired key |
| `key.rate_limited` | Rate limit exceeded |
| `key.permission_denied` | Missing required permission for route |
| `key.env_denied` | Environment not in `allowed_envs` |
| `key.origin_denied` | Origin not in `allowed_origins` |
| `key.ip_denied` | IP not in `allowed_ips` |
| `key.payload_too_large` | Payload exceeds `max_payload_bytes` |

## gRPC Authorization

The same RBAC+ABAC model applies to gRPC endpoints. Keys are passed via gRPC metadata:

```go
metadata := metadata.Pairs(
    "authorization", "Bearer lz_sec_live_k2M9aQp_7QmVxN8pT4zRbK1sYw",
    "x-loza-service", "checkout-api",
    "x-loza-env", "prod",
)
ctx := metadata.NewOutgoingContext(context.Background(), metadata)
```

Both unary and stream interceptors enforce the same permission checks as HTTP routes.

## Examples

### Frontend SDK (Public Key)

```yaml
# Collector config
- name: "web-app"
  key_id: "kabc123"
  secret_env: "WEB_KEY_SECRET"
  kind: "pub"
  roles: ["collector_ingest_public"]
  allowed_origins: ["https://app.example.com"]
  max_requests_per_minute: 600
  max_events_per_minute: 1000
```

This key can only:
- Write events and heartbeats
- From `https://app.example.com`
- At 600 requests/min and 1000 events/min
- Without PII or attachments

### Backend SDK (Server Key)

```yaml
# Collector config
- name: "checkout-service"
  key_id: "kdef456"
  secret_env: "CHECKOUT_KEY_SECRET"
  kind: "sec"
  roles: ["collector_ingest_server"]
  allowed_envs: ["prod", "staging"]
  allowed_services: ["checkout-api"]
  allow_pii: true
  max_requests_per_minute: 5000
  max_events_per_minute: 50000
```

This key can:
- Write events, logs, traces, metrics, and heartbeats
- Only in `prod` or `staging` environments
- Only for the `checkout-api` service
- Include PII in payloads

### Read-Only Dashboard Key

```yaml
# Collector config (control plane)
- name: "grafana-dashboard"
  key_id: "kghi789"
  secret_env: "GRAFANA_KEY_SECRET"
  kind: "sec"
  roles: ["project_readonly"]
  allowed_ips: ["10.0.0.0/8"]
```

This key can:
- Read events, logs, traces, metrics, schemas, and PII audits
- Only from the internal network (`10.0.0.0/8`)
- Cannot write or delete anything

## Full Specification

See [spec/auth/spec.md](../spec/auth/spec.md) for the complete authorization specification.

## Next Steps

- [Authentication](authentication.md) — Key types, format, and SDK configuration
- [Security](security.md) — Architecture overview and redaction controls
