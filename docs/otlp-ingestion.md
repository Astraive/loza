# OTLP Ingestion

LOZA Collector natively ingests OpenTelemetry logs, traces, and metrics over both **OTLP/HTTP** and **OTLP/gRPC** without requiring custom SDKs or URL prefixes.

## Endpoints and Ports

| Protocol | Default Port | Env Override | Endpoints / Services |
|----------|--------------|--------------|----------------------|
| OTLP/HTTP | `:9308` | `COLLECTOR_ADDR` | `POST /v1/logs`, `POST /v1/traces`, `POST /v1/metrics`, `POST /otlp/logs` |
| OTLP/HTTP (scoped) | `:9308` | `COLLECTOR_ADDR` | `POST /collectors/{collector}/v1/logs`, `/v1/traces`, `/v1/metrics`, `/otlp/logs` |
| OTLP/gRPC | `:9309` | `COLLECTOR_GRPC_PORT` | `LogsService/Export`, `TraceService/Export`, `MetricsService/Export` |

OTLP/gRPC is enabled by default in `collector/loza-collector.defaults.yaml`, `--dev` mode, and `collector/configs/loza.local.yaml`.

- Canonical ports (`:9308` HTTP, `:9309` gRPC) avoid collisions with local OpenTelemetry Collector sidecars on `:4317` / `:4318`.
- To bind OTLP/gRPC to `:4317` without editing YAML, set `COLLECTOR_GRPC_PORT=:4317`.

### Supported OTLP gRPC Services

- `opentelemetry.proto.collector.logs.v1.LogsService/Export` (requires `logs:write` or `events:write`)
- `opentelemetry.proto.collector.trace.v1.TraceService/Export` (requires `traces:write`)
- `opentelemetry.proto.collector.metrics.v1.MetricsService/Export` (requires `metrics:write`)

### Supported OTLP HTTP Encodings

- Protobuf (`Content-Type: application/x-protobuf` or `application/protobuf`)
- OTLP JSON (`Content-Type: application/json`, including hex-encoded `traceId` and `spanId`)
- Optional gzip compression (`Content-Encoding: gzip`)

## Collector Routing Precedence

Root OTLP endpoints (`/v1/logs`, `/v1/traces`, `/v1/metrics`, `/otlp/logs`) are always registered—even in multi-collector deployments where `auth.default_collector` is empty.

For both OTLP/HTTP root routes and OTLP/gRPC `Export` RPCs, LOZA resolves the target collector in this order:

1. **Explicit header / metadata:** `X-Loza-Collector` (HTTP) or `x-loza-collector` (gRPC metadata).
2. **Single-grant API key inference:** When the authenticated key's `CollectorGrants` reference exactly one collector, LOZA routes to that collector automatically.
3. **Configured default fallback:** `auth.default_collector` (when set, or `"default"` in single-collector mode where `auth.collectors` is empty).
4. **Fail closed:** If no authorized collector can be resolved—or if `X-Loza-Collector` names a collector not authorized by the key's grants—LOZA returns `403 Forbidden` (HTTP) or `PermissionDenied` (gRPC).

A collector-scoped key can never write to another collector by setting `X-Loza-Collector`.

## Configuration Example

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
    - slug: orders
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

## Quick Test with OpenTelemetry SDKs or `curl`

### Local Development (`--dev`)

```bash
loza-collector run --dev
```

Both `127.0.0.1:9308` (HTTP) and `127.0.0.1:9309` (gRPC) start immediately with auth disabled:

```bash
curl -X POST http://127.0.0.1:9308/v1/logs \
  -H 'Content-Type: application/json' \
  -d '{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"order.placed"}}]}]}]}'
```

### OpenTelemetry Environment Variables

```bash
# OTLP/HTTP
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9308
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer ${LOZA_API_KEY},X-Loza-Env=prod"

# OTLP/gRPC
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9309
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer ${LOZA_API_KEY},x-loza-env=prod"
```

## Honeycomb-to-LOZA Header Mapping

| Honeycomb | LOZA (HTTP) | LOZA (gRPC Metadata) |
|-----------|-------------|----------------------|
| `x-honeycomb-team: <key>` | `Authorization: Bearer <key>` | `authorization: Bearer <key>` |
| `x-honeycomb-dataset: <name>` | `X-Loza-Collector: <slug>` (optional for single-grant keys) | `x-loza-collector: <slug>` (optional for single-grant keys) |
| — | `X-Loza-Env: <env>` | `x-loza-env: <env>` |

For full migration instructions, see [Migration Guide](migration-guide.md).
