# Cortex

**Status: v0.4.1 STABLE**

Cortex is the control plane for the LOZA observability platform. It provides the Persistent Context Engine (PCE), incident intelligence, causal chain reconstruction, similar incident matching, and remediation learning. Cortex consumes events from the collector, builds service topology graphs, and surfaces actionable incident context to operators.

## What is Cortex

Cortex sits between the collector (data plane) and the SDKs (client plane). By default it pulls events from the collector (`collector.mode: "pull"`), stores incident memory in PostgreSQL (`storage.backend: "postgres"`, with optional DuckDB support), and exposes HTTP, WebSocket RPC, GraphQL, and optional gRPC (`grpc.enabled: false` by default) APIs for incident reconstruction, service graph traversal, signature matching, and remediation feedback. The core engine is the Persistent Context Engine, which maintains a living model of your system's incident history and uses that model to accelerate future incident response.

Key capabilities:

- **Persistent Context Engine (PCE)** -- reconstructs incident timelines from stored events using causal chain analysis
- **Incident Intelligence** -- matches incoming incidents against historical signatures and suggests proven remediations
- **Service Graph** -- builds and maintains a topology graph from collector sync data and event relationships
- **Signature Morphing** -- tracks how incident patterns evolve over time and adjusts similarity scoring
- **Remediation Learning** -- records operator feedback on suggested actions and improves future suggestions

## Architecture

```mermaid
flowchart LR
    subgraph Data Plane
        SDKs[SDKs] -->|emit| Collector[Collector]
    end

    subgraph Control Plane
        Collector -->|pull (default) / optional gRPC| Cortex[Cortex]
        Cortex -->|default storage| Postgres[(PostgreSQL / optional DuckDB)]
        Cortex -->|pattern matching| RustFFI[cortex-match FFI]
    end

    subgraph Query Plane
        Operators[Operators / CLI] -->|HTTP / WS RPC / GraphQL / optional gRPC| Cortex
    end

    style Cortex fill:#1a1a2e,stroke:#e94560,color:#fff
    style Postgres fill:#16213e,stroke:#0f3460,color:#fff
    style RustFFI fill:#533483,stroke:#e94560,color:#fff
```

## PCE Pipeline

```mermaid
flowchart LR
    Ingest[Ingest] --> Store[Store]
    Store --> Reconstruct[Reconstruct]
    Reconstruct --> Correlate[Correlate]
    Correlate --> Suggest[Suggest]

    style Ingest fill:#1a1a2e,stroke:#e94560,color:#fff
    style Store fill:#16213e,stroke:#0f3460,color:#fff
    style Reconstruct fill:#533483,stroke:#e94560,color:#fff
    style Correlate fill:#0f3460,stroke:#e94560,color:#fff
    style Suggest fill:#e94560,stroke:#fff,color:#fff
```

1. **Ingest** -- pulls events from the collector by default (`collector.mode: "pull"`) or receives events via HTTP (`/events`, `/events/batch`, `/events/jsonl`), WebSocket RPC (`ingest_event`), or optional gRPC (`grpc.enabled: false` by default)
2. **Store** -- persists events, topology aliases, and graph edges in PostgreSQL by default (`storage.backend: "postgres"`, with optional DuckDB support)
3. **Reconstruct** -- builds causal chains from events linked by trace ID, service, and time window
4. **Correlate** -- matches incident signatures against historical patterns using symptom vectors and behavioral hashes
5. **Suggest** -- ranks remediations by historical effectiveness and presents them with confidence scores

## Quick Start

### Build

```bash
cd cortex
go build -o cortex.exe ./cmd/server
```

### Run (Local Development)

For local development without PostgreSQL or API keys, use `--dev` or the local DuckDB config (`configs/local/config.yaml`). Both bind to `127.0.0.1:9312`, store data in `./cortex.local.db`, disable authentication, and log a non-production warning:

```bash
./cortex.exe --dev
```

Or with the explicit local config file:

```bash
./cortex.exe -config configs/local/config.yaml
```

From the monorepo root, you can also use the LOZA CLI:

```bash
loza dev          # Starts Collector (:9308) + Cortex (127.0.0.1:9312) with local DuckDB configs
loza cortex run   # Starts Cortex standalone with configs/local/config.yaml
```

> **Note:** `--dev` is rejected when `CORTEX_ENV=production` (or `prod`).

### Run (Production)

The default configuration (`configs/loza-cortex.defaults.yaml`) enforces PostgreSQL with TLS (`ssl_mode: require`) and API key authentication (`authentication.enabled: true`):

```bash
export CORTEX_API_KEYS="ops:your-secret-key:admin"
export CORTEX_HMAC_SECRET="your-random-hmac-secret"
./cortex.exe -config configs/loza-cortex.defaults.yaml
```

Omitting `-config` also loads `configs/loza-cortex.defaults.yaml` (plus any runtime override file and environment variables):

```bash
./cortex.exe
```

Or with Docker:

```bash
cd cortex/configs
docker compose up
```

### Query

Reconstruct an incident and retrieve its context and similar-incident matches:

```bash
curl -X POST http://localhost:9312/reconstruct \
  -H "Content-Type: application/json" \
  -d '{"incident_id": "inc-001", "mode": "fast"}'
```

Get the service graph:

```bash
curl http://localhost:9312/graph/service/payment-service
```

Record a remediation action:

```bash
curl -X POST http://localhost:9312/feedback/remediation \
  -H "Content-Type: application/json" \
  -d '{"remediation_id": "rem-001", "incident_id": "inc-001", "action": "restart_pod", "operator": "on-call", "attributes": {"source": "manual"}}'
```

## API Endpoints

| Endpoint | Method | Description |
|---|---|---|
| `/healthz` | GET | Liveness probe |
| `/readyz` | GET | Readiness probe |
| `/metrics` | GET | Prometheus metrics |
| `/events` | POST | Ingest a single event |
| `/events/batch` | POST | Ingest a batch of events |
| `/events/jsonl` | POST | Ingest NDJSON stream |
| `/reconstruct` | POST | Reconstruct an incident context |
| `/incidents/{id}/reconstruct` | POST | Reconstruct by incident ID |
| `/graph/service/{service}` | GET | Get service graph neighborhood |
| `/graph/incident/{id}` | GET | Get incident graph |
| `/feedback/remediation` | POST | Record a remediation action |
| `/feedback/incident` | POST | Record incident feedback |
| `/graphql` | POST | GraphQL query endpoint |
| `/ws` | GET | WebSocket action-based RPC endpoint (shared HTTP port 9312) |

## Documentation

- [Architecture](docs/architecture.md) -- component overview and data flow
- [PCE Overview](docs/pce-overview.md) -- Persistent Context Engine concepts
- [API Reference](docs/api-reference.md) -- full endpoint specification
- [Runnable Examples](docs/examples/README.md) -- runnable HTTP and WebSocket RPC examples
- [Conformance](conformance/README.md) -- conformance test suite

## License

Part of the LOZA monorepo. See [LICENSE](../LICENSE) for details.
