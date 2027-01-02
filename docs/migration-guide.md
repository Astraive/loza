# LOZA Migration Guide

## SDK Configuration Loader Alignment (Unreleased)

All four LOZA SDKs (Go, Python, Rust, and JavaScript) now follow the unified configuration contract in `spec/docs/SDK_CONFORMANCE_CONTRACT.md`.

### Breaking Changes

1. **Precedence flip: `LOZA_*` environment variables now override SDK code config**
   - **New precedence (highest to lowest):**
     1. `LOZA_*` environment variables (including `LOZA_DSN`)
     2. SDK code-level configuration (`NewClient`, `new_client`, `newClient` / `fromEnv(codeConfig)`)
     3. User config file (explicit per-SDK override -> working-directory `loza.yaml` -> `~/.loza/config.yaml`)
     4. Built-in SDK defaults
   - **Action required:** If your application previously set `LOZA_*` environment variables as fallbacks while expecting code-level config passed to `NewClient` / `new_client` / `fromEnv` to win, unset those `LOZA_*` environment variables or move baseline defaults into a user config file (`loza.yaml` or `~/.loza/config.yaml`).

2. **JavaScript SDK: unprefixed environment variables removed**
   - Unprefixed variables (`SERVICE`, `API_KEY`, `LOG_LEVEL`, `VERSION`, `ENVIRONMENT`, `RELEASE`, `NAMESPACE`, `COLLECTOR_URL`) are no longer read by `@astraive/loza`.
   - **Action required:** Migrate to canonical `LOZA_*` environment variables:
     - `SERVICE` -> `LOZA_SERVICE_NAME`
     - `API_KEY` -> `LOZA_API_KEY`
     - `LOG_LEVEL` -> `LOZA_LOG_LEVEL`
     - `VERSION` -> `LOZA_SERVICE_VERSION`
     - `ENVIRONMENT` -> `LOZA_ENVIRONMENT`
     - `RELEASE` -> `LOZA_RELEASE`
     - `NAMESPACE` -> `LOZA_NAMESPACE`
     - `COLLECTOR_URL` -> `LOZA_COLLECTOR_URL`

3. **Malformed `LOZA_DSN` fails fast**
   - Go `NewClient`/`LoadFromEnvE`, Python `new_client`/`from_env`, Rust fallible loaders (`new_client`/`Config::try_from_env`), and JavaScript `fromEnv`/`newClient` now return or throw an error on malformed `LOZA_DSN` values instead of silently falling back to defaults. (Rust infallible constructors such as `Config::from_env`, `Config::dev`, `Config::production`, and `Config::test` remain panic-free.)

### Additional Alignment Notes

- **Home config discovery:** All four SDKs now discover `~/.loza/config.yaml` when no explicit per-SDK override (`LOZA_PY_CONFIG`, `LOZA_RS_CONFIG`, `LOZA_JS_CONFIG`) or working-directory `loza.yaml` is present.
- **Default HTTP timeout:** Aligned to `5000ms` (`5s` / `5.0`) across Go, Python, Rust, and JavaScript.

---

## Upgrading LOZA Collector Configuration

LOZA Collector uses strict YAML decoding (`KnownFields(true)`): unknown or mistyped YAML keys fail fast at startup so security settings are never silently ignored.

### Baseline Production Collector Configuration

Use `collector.addr`, `collector.server.http`, `collector.server.grpc`, `storage.primary`, `duckdb.path`, `retention`, `privacy`, and `auth` with environment-backed secrets:

```yaml
collector:
  addr: ":9308"
  server:
    http:
      enabled: true
      addr: ":9308"
    grpc:
      enabled: true
      port: ":9309"

storage:
  primary: duckdb
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY

duckdb:
  path: /data/loza.db
  table: events
  store_raw: true

retention:
  enabled: true
  days: 30
  max_size: 0

privacy:
  mode: warn
  collector_redaction: true

auth:
  enabled: true
  server_secret: "${COLLECTOR_AUTH_SERVER_SECRET}"
  cache_ttl: 5m
  negative_cache_ttl: 30s
  keys:
    - name: collector-ingest
      key_id: kingest
      secret_env: COLLECTOR_INGEST_KEY_SECRET
      kind: sec
      mode: private
      roles:
        - collector_ingest_server
    - name: collector-admin
      key_id: kadmin
      secret_env: COLLECTOR_ADMIN_KEY_SECRET
      kind: sec
      mode: private
      roles:
        - project_admin
```

### Validate Configuration and Event Flow

Before restarting production services, validate your YAML configuration and verify end-to-end ingestion:

```bash
# Validate collector YAML strictly before starting
loza-collector config validate -c /etc/loza/loza.yaml

# Check collector health and status
curl http://127.0.0.1:9308/health
loza status

# Emit a test event and query stored events using real schema columns
loza emit --event upgrade.test --service checkout
loza query --sql "SELECT event_name, service, timestamp FROM events WHERE event_name = 'upgrade.test' LIMIT 10"
```

### Backing Up Storage

```bash
# DuckDB backup (stop the collector first for a clean snapshot)
cp /data/loza.db /data/loza.db.backup

# PostgreSQL backup (when using Postgres storage/fanout)
pg_dump -h localhost -U loza loza_events | gzip > loza_backup.sql.gz
```

---

## Migrating from OpenTelemetry Pipelines

LOZA Collector natively ingests OpenTelemetry logs, traces, and metrics over both OTLP/HTTP (`:9308`) and OTLP/gRPC (`:9309`, enabled by default). You can point existing OpenTelemetry SDKs or an OpenTelemetry Collector directly at LOZA without rewriting instrumentation. See [OTLP Ingestion](otlp-ingestion.md) for full protocol details.

### Coexisting with an OpenTelemetry Collector

Keep LOZA on its canonical ports (`:9308` HTTP, `:9309` gRPC) alongside a local OpenTelemetry Collector (`:4317` / `:4318`), or override LOZA's gRPC port with `COLLECTOR_GRPC_PORT=:4317` when replacing the OTel Collector directly.

To store events in DuckDB and simultaneously forward them to an upstream OTLP endpoint using `fanout.outputs`:

```yaml
collector:
  addr: ":9308"
  server:
    http:
      enabled: true
      addr: ":9308"
    grpc:
      enabled: true
      port: ":9309"

storage:
  primary: duckdb
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY

duckdb:
  path: /data/loza.db
  table: events
  store_raw: true

fanout:
  outputs:
    - name: primary-duckdb
      role: primary
      type: duckdb
      enabled: true
      duckdb:
        path: /data/loza.db
    - name: upstream-otlp
      role: secondary
      type: otlp
      enabled: true
      otlp:
        endpoint: otel-collector:4317
        protocol: grpc
        insecure: true
        timeout: 5s
  delivery:
    policy: require_primary
```

### Pointing OpenTelemetry SDKs at LOZA

```bash
# OTLP/gRPC (default port :9309, or :4317 with COLLECTOR_GRPC_PORT=:4317)
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9309
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer ${LOZA_API_KEY},x-loza-env=prod"

# OTLP/HTTP (uses standard /v1/logs, /v1/traces, /v1/metrics routes)
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9308
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer ${LOZA_API_KEY},X-Loza-Env=prod"
```

---

## Migrating from Honeycomb

Teams running OpenTelemetry SDKs against Honeycomb can switch to LOZA by updating only the OTLP endpoint and headers—no application URL prefix changes are required.

### Header Mapping

| Honeycomb Header | LOZA Equivalent | Notes |
|------------------|-----------------|-------|
| `x-honeycomb-team` | `Authorization: Bearer <LOZA_API_KEY>` | Collector API key or opaque Bearer token |
| `x-honeycomb-dataset` | `X-Loza-Collector: <slug>` (optional for single-grant keys) | Omitted automatically when the key has a single collector grant |
| — | `X-Loza-Env: <env>` | Required for collector-scoped keys with `allowed_envs` |

### Multi-Collector Configuration for Honeycomb Datasets

Map each Honeycomb dataset to a LOZA collector slug and issue collector-scoped API keys:

```yaml
collector:
  addr: ":9308"
  server:
    http:
      enabled: true
      addr: ":9308"
    grpc:
      enabled: true
      port: ":9309"

storage:
  primary: duckdb
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY

duckdb:
  path: /data/loza.db
  table: events
  store_raw: true

auth:
  enabled: true
  server_secret: "${COLLECTOR_AUTH_SERVER_SECRET}"
  cache_ttl: 5m
  negative_cache_ttl: 30s
  collectors:
    - slug: payments
    - slug: checkout
  keys:
    - name: payments-otlp
      key_id: kpayotlp
      secret_env: PAYMENTS_OTLP_KEY_SECRET
      kind: sec
      mode: private
      collector: payments
      permissions:
        - logs:write
        - traces:write
        - metrics:write
      allowed_envs:
        - prod
```

With this configuration, requests sent to `/v1/logs`, `/v1/traces`, `/v1/metrics`, or OTLP gRPC (`:9309`) using the `payments-otlp` key automatically resolve to the `payments` collector without setting `X-Loza-Collector`. Keys with grants to multiple collectors must include `X-Loza-Collector` (or `x-loza-collector` gRPC metadata).

### Query Translation (Honeycomb to LOZA SQL)

Default DuckDB schema columns are defined in `collector/loza-collector.defaults.yaml` (`event_id`, `timestamp`, `event_name`, `level`, `status_code`, `outcome`, `service`, `user_id`, `trace_id`, `span_id`, `request_id`, `duration_ms`, `http_method`, `http_path`, `http_status`, `error_type`, `error_stack`).

**Honeycomb Query:**

```text
QUERY user.action
  WHERE outcome = 'error'
  | COUNT by error_type
  | TOPK(10)
```

**LOZA SQL Equivalent:**

```sql
SELECT
  error_type,
  COUNT(*) AS count
FROM events
WHERE event_name = 'user.action'
  AND outcome = 'error'
GROUP BY error_type
ORDER BY count DESC
LIMIT 10;
```

**Service Breakdown Query:**

```sql
SELECT
  event_name,
  COUNT(*) AS count
FROM events
WHERE service = 'checkout'
  AND outcome = 'error'
GROUP BY event_name
ORDER BY count DESC;
```

---

## Migrating from Elastic / Loki

LOZA stores structured events in DuckDB (or Postgres/ClickHouse) and can fan out logs to Loki for parallel full-text log search:

```yaml
storage:
  primary: duckdb
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY

duckdb:
  path: /data/loza.db
  table: events
  store_raw: true

fanout:
  outputs:
    - name: primary-duckdb
      role: primary
      type: duckdb
      enabled: true
      duckdb:
        path: /data/loza.db
    - name: loki-secondary
      role: secondary
      type: loki
      enabled: true
      loki:
        url: http://localhost:3100/loki/api/v1/push
        timeout: 5s
  delivery:
    policy: require_primary
```

---

## Migration Checklist

- [ ] Back up existing event databases before upgrading
- [ ] Validate collector YAML with `loza-collector config validate -c <path>`
- [ ] Verify OTLP HTTP (`:9308`) and OTLP gRPC (`:9309`) endpoints with a staging service
- [ ] Confirm collector-scoped API keys and `X-Loza-Env` headers match `auth.collectors`
- [ ] Verify SQL/LQL queries use canonical columns (`event_name`, `service`, `outcome`, `error_type`, `timestamp`)
- [ ] Roll out gradually (canary -> 100% traffic) while monitoring `/metrics`

## Troubleshooting

### `401 Unauthorized` on Ingest or Query

Verify that `Authorization: Bearer <token>` is set and that the key's `allowed_envs` matches `X-Loza-Env`:

```bash
curl http://127.0.0.1:9308/health
export LOZA_API_KEY="lz_sec_live_kingest_${COLLECTOR_INGEST_KEY_SECRET}"
loza query --sql "SELECT COUNT(*) FROM events"
```

### `403 Forbidden` on Root `/v1/logs`, `/v1/traces`, or `/v1/metrics`

In multi-collector mode (`auth.collectors` configured with `auth.default_collector` empty), root OTLP endpoints require an unambiguous, authorized collector:

1. If the API key has grants for more than one collector, pass `X-Loza-Collector: <slug>` (or `x-loza-collector` gRPC metadata).
2. Ensure the key's `permissions` include the matching signal permission (`logs:write`, `traces:write`, or `metrics:write`).
3. Ensure `X-Loza-Env` matches one of the key's `allowed_envs`.

### Retention Deletes Data Too Early

Adjust `retention.days` and `retention.max_size` (bytes, `0` disables size-based deletion):

```yaml
retention:
  enabled: true
  days: 60
  max_size: 0
```

### Slow Queries on Large DuckDB Tables

Filter by `timestamp` and indexed/projected columns (`event_name`, `service`, `trace_id`) and inspect the query plan:

```bash
loza query --sql "EXPLAIN SELECT event_name, service, duration_ms FROM events WHERE service = 'checkout' LIMIT 100"
```

---

## Related Documentation

- [OTLP Ingestion](otlp-ingestion.md)
- [Configuration Reference](configuration.md)
- [Authentication](authentication.md)
- [Authorization](authorization.md)
- [Port Map](ports.md)
