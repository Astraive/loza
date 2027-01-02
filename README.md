# LOZA

<!-- current-release: 0.4.1 -->
<!-- Kept in sync with the top entry in CHANGELOG.md and checked by scripts/check_docs_versions.py. -->

<p align="center">
  <img src="http://github.com/Astraive/loza/blob/main/assets/branding/loza-horizontal.png?raw=true" alt="Loza" width="320">
</p>

<h3 align="center">
  Collector-first wide-event observability stack
</h3>

<p align="center">
  <a href="https://github.com/astraive/loza/blob/main/LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT">
  </a>
  <a href="https://github.com/astraive/loza/releases">
    <img src="https://img.shields.io/badge/version-v0.4.1-green.svg" alt="Version">
  </a>
  <br>
  <a href="https://github.com/astraive/loza/actions/workflows/collector-ci.yml">
    <img src="https://github.com/astraive/loza/actions/workflows/collector-ci.yml/badge.svg" alt="Collector CI">
  </a>
  <a href="https://github.com/astraive/loza/actions/workflows/sdks-go.yml">
    <img src="https://github.com/astraive/loza/actions/workflows/sdks-go.yml/badge.svg" alt="Go SDK CI">
  </a>
  <a href="https://github.com/astraive/loza/actions/workflows/sdks-py.yml">
    <img src="https://github.com/astraive/loza/actions/workflows/sdks-py.yml/badge.svg" alt="Python SDK CI">
  </a>
  <a href="https://github.com/astraive/loza/actions/workflows/sdks-rs.yml">
    <img src="https://github.com/astraive/loza/actions/workflows/sdks-rs.yml/badge.svg" alt="Rust SDK CI">
  </a>
  <a href="https://github.com/Astraive/lozana/actions/workflows/lozana-ci.yml">
    <img src="https://github.com/Astraive/lozana/actions/workflows/lozana-ci.yml/badge.svg" alt="Lozana CI">
  </a>
  <a href="https://hub.docker.com/r/astraive/loza">
  <br>
    <img src="https://img.shields.io/docker/pulls/astraive/loza?label=collector%20pulls" alt="Collector Docker Pulls">
  </a>
  <a href="https://hub.docker.com/r/astraive/loza-cortex">
    <img src="https://img.shields.io/docker/pulls/astraive/loza-cortex?label=cortex%20pulls" alt="Cortex Docker Pulls">
  </a>
</p>

---

LOZA is a collector-first wide-event observability stack.

Applications emit canonical structured events through lightweight SDKs to the LOZA Collector. The collector owns the heavy production pipeline: validation, deduplication, durable storage, querying, replay, deletion, and fanout to downstream sinks.

Cortex adds incident intelligence and graph analysis on top of the event stream. Lozana provides a dashboard for querying, visualization, alerting, and operator workflows.

The design principle is simple:

> **SDKs stay thin. The collector owns the pipeline.**

## Install Loza CLI

### macOS / Linux

```bash
curl -fsSL https://raw.githubusercontent.com/astraive/loza/main/cli/install/install.sh | bash
```

### Windows PowerShell

```powershell
irm https://raw.githubusercontent.com/astraive/loza/main/cli/install/install.ps1 | iex
```

### Release verification

Both installers pin downloads to the official `astraive/loza` GitHub release over HTTPS and verify the archive's SHA-256 against the `<asset>.sha256` sidecar published with every release before installing anything. A missing, malformed, mismatched, or wrong-asset checksum aborts the install; so does a non-HTTPS or non-GitHub download URL. The `LOZA_REPO` override is accepted only when it names that same official repository — it cannot redirect the installer to an arbitrary repository. Set `LOZA_INSTALL_DIR` to change the install location.

For a manual install, download the archive and its `.sha256` sidecar from the release page and verify them yourself:

```bash
sha256sum -c loza_<version>_<os>_<arch>.tar.gz.sha256
```

## Install SDKs

```bash
npm install @astraive/loza
pip install loza
cargo add loza
go get github.com/astraive/loza/sdks/go
```

## Repository Layout

```txt
.
├── collector/          # Ingest runtime, query surface, durability layer, and sink fanout
│   └── deploy/         # Collector Docker, Compose, Kubernetes, and Helm deployment assets
├── cortex/             # Incident intelligence, graph reconstruction, and analysis
├── sdks/
│   ├── go/             # Reference SDK for emitting canonical events
│   ├── py/             # Lightweight Python SDK using HTTPBatchSink
│   ├── rs/             # Lightweight Rust SDK using HttpBatch
│   └── js/             # Lightweight JavaScript/TypeScript SDK using HTTPBatchSink
├── cli/                # Local operator CLI
│   └── install/        # CLI-only install scripts
├── spec/               # Shared wire and schema contract
│   └── charts/loza/    # Canonical Helm chart for schema-service and stager
└── docs/               # Architecture, configuration, deployment, and security docs
```

For the current release contract, treat [`spec/docs/MVP_CUT.md`](spec/docs/MVP_CUT.md) plus the package READMEs as authoritative.

The `.kiro` specs and roadmap files are backlog material unless a feature is also claimed in a package README or runnable example.

## Architecture

```mermaid
flowchart TD
    subgraph Apps["Applications"]
        Go["Go SDK"]
        Py["Python SDK"]
        Rs["Rust SDK"]
        Js["JavaScript / TypeScript SDK"]
    end

    Go -->|Canonical Events| Collector
    Py -->|HTTP Batch| Collector
    Rs -->|HTTP Batch| Collector
    Js -->|HTTP Batch| Collector

    subgraph Loza["LOZA Runtime"]
        Collector["LOZA Collector<br/>Port 9308"]
        Validate["Validate"]
        Dedupe["Deduplicate"]
        Store["Durable Store"]
        Query["Query / Tail / DLQ / Replay / Delete"]
        Fanout["Sink Fanout"]
    end

    Collector --> Validate
    Validate --> Dedupe
    Dedupe --> Store
    Store --> Query
    Dedupe --> Fanout

    subgraph Sinks["Collector-Owned Sinks"]
        DuckDB["DuckDB"]
        Kafka["Kafka"]
        ClickHouse["ClickHouse"]
        Postgres["Postgres"]
        Loki["Loki"]
        OTLP["OTLP"]
        S3["S3"]
        GCS["GCS"]
    end

    Fanout --> DuckDB
    Fanout --> Kafka
    Fanout --> ClickHouse
    Fanout --> Postgres
    Fanout --> Loki
    Fanout --> OTLP
    Fanout --> S3
    Fanout --> GCS

    Store --> Cortex["LOZA Cortex<br/>Incident Intelligence<br/>Port 9312"]
    Cortex --> Lozana["Lozana Dashboard<br/>Vite + React"]
```

## Collector-First Contract

Applications emit canonical events to the collector. Heavy production sinks stay collector-owned.

```mermaid
flowchart LR
    App["Application"] --> SDK["Thin SDK"]
    SDK --> Transport["stdout / file / test / HTTP batch"]
    Transport --> Collector["Collector"]

    Collector --> Durability["Durability"]
    Collector --> Querying["Query Surface"]
    Collector --> Deletion["Deletion APIs"]
    Collector --> Fanout["Production Fanout"]

    Fanout --> DuckDB["DuckDB"]
    Fanout --> Kafka["Kafka"]
    Fanout --> ClickHouse["ClickHouse"]
    Fanout --> Postgres["Postgres"]
    Fanout --> Loki["Loki"]
    Fanout --> OTLP["OTLP"]
    Fanout --> ObjectStorage["S3 / GCS"]
```

### SDK-Owned Delivery

SDKs own only lightweight local delivery:

* stdout sink
* file sink
* test sink
* collector HTTP batch transport

### Collector-Owned Delivery

The collector owns production sinks and durable routing:

* DuckDB
* Kafka
* ClickHouse
* Postgres
* Loki
* OTLP
* S3
* GCS

### Stable Operator Path

The stable operator surface is:

* `query`
* `tail`
* `dlq`
* `replay`
* collector-side deletion endpoints

## Components

| Component                  | Description                                                               |           Language | Docs                                           |
| -------------------------- | ------------------------------------------------------------------------- | -----------------: | ---------------------------------------------- |
| [`collector/`](collector/) | Event ingestion, validation, storage, query, replay, deletion, and fanout |                 Go | [`collector/README.md`](collector/README.md)   |
| [`cortex/`](cortex/)       | Incident intelligence, graph reconstruction, and event analysis           |                 Go | [`cortex/README.md`](cortex/README.md)         |
| [`sdks/go/`](sdks/go/)     | Reference SDK and strongest implementation                                |                 Go | [`sdks/go/README.md`](sdks/go/README.md)       |
| [`sdks/py/`](sdks/py/)     | Lightweight Python SDK                                                    |             Python | [`sdks/py/README.md`](sdks/py/README.md)       |
| [`sdks/rs/`](sdks/rs/)     | Lightweight Rust SDK                                                      |               Rust | [`sdks/rs/README.md`](sdks/rs/README.md)       |
| [`sdks/js/`](sdks/js/)     | JavaScript / TypeScript SDK                                               |         TypeScript | [`sdks/js/README.md`](sdks/js/README.md)       |
| [`cli/`](cli/)             | Local operator CLI                                                        |                 Go | [`cli/README.md`](cli/README.md)               |
| [`spec/`](spec/)           | Shared wire, schema, and conformance contract                             | Markdown / schemas | [`spec/docs/MVP_CUT.md`](spec/docs/MVP_CUT.md) |

## Quick Start

### 1. Start the Collector

The tracked Collector configuration is secure by default. Generate distinct runtime secrets; do not put them in YAML or source control.

```bash
cd collector
export COLLECTOR_AUTH_SERVER_SECRET="$(openssl rand -hex 32)"
export COLLECTOR_INGEST_KEY_SECRET="$(openssl rand -hex 24)"
export COLLECTOR_ADMIN_KEY_SECRET="$(openssl rand -hex 24)"
export LOZA_STORAGE_ENCRYPTION_KEY="$(openssl rand -hex 32)"
export LOZA_API_KEY="lz_sec_live_kingest_${COLLECTOR_INGEST_KEY_SECRET}"
go run ./cmd/loza-collector run -c configs/loza.yaml
```

Verify the public health endpoint, then send an authenticated event to the actual ingest route:

```bash
curl http://127.0.0.1:9308/health
curl -X POST http://127.0.0.1:9308/events \
  -H "Authorization: Bearer ${LOZA_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '[{"event":"checkout.request","service":"checkout"}]'
```

The admin token uses `lz_sec_live_kadmin_${COLLECTOR_ADMIN_KEY_SECRET}` and is intended for query and administrative routes.

### 2. Emit an Event from an SDK

#### Go

```go
package main

import (
	"context"

	"github.com/astraive/loza/sdks/go"
)

func main() {
	loza.Configure(loza.Production("checkout").
		WithCollectorEndpoint("http://127.0.0.1:9308"))
	defer loza.Shutdown(context.Background())

	ctx := loza.StartEvent(context.Background(), loza.Params{
		Event:  "checkout.request",
		Method: "POST",
		Path:   "/checkout",
	})

	loza.Enrich(ctx, loza.UserID("u-1"))
	loza.Finish(ctx, "success", loza.Int("status_code", 200))
	_ = loza.Emit(ctx)
}
```

#### Python

```python
import loza

loza.configure(
    loza.production("checkout")
    .with_collector_endpoint("http://127.0.0.1:9308")
)

ctx = loza.start_event(event="checkout.request", kind="http")
loza.enrich(ctx, loza.UserID("u-1"))
loza.finish(ctx, "success", loza.Int("status_code", 200))
loza.emit(ctx)
loza.shutdown()
```

#### Rust

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    loza::configure(
        loza::Config::production("checkout")
            .with_collector_endpoint("http://127.0.0.1:9308"),
    )?;

    let mut ctx = loza::start_event(None, loza::Params::new("checkout.request").with_kind("http"));

    loza::enrich(&mut ctx, [loza::UserID("u-1")]);
    loza::finish(&mut ctx);
    loza::emit(&mut ctx)?;
    loza::shutdown();

    Ok(())
}
```

#### JavaScript / TypeScript

```ts
import { loza, configure, production, string } from '@astraive/loza';

configure(
  production('checkout')
    .withCollectorEndpoint('http://127.0.0.1:9308')
);

const ctx = loza.startEvent({
  event: 'checkout.request',
  kind: 'http',
});

loza.enrich(ctx, string('user.id', 'u-1'));
loza.finish(ctx, 'success');

await loza.emit(ctx);
await loza.shutdown();
```

### 3. Query Stored Events

```bash
cd cli
go run ./cmd/loza query -q 'FROM events | LIMIT 10'
```

## OTLP Ingestion

LOZA Collector accepts OpenTelemetry logs, traces, and metrics out of the box over both **OTLP/HTTP** (`:9308`) and **OTLP/gRPC** (`:9309`, enabled by default; set `COLLECTOR_GRPC_PORT=:4317` to override):

- **OTLP/HTTP endpoints:** `POST /v1/logs`, `POST /v1/traces`, `POST /v1/metrics` (and `/collectors/{collector}/v1/{logs,traces,metrics}`)
- **OTLP/gRPC services:** `LogsService/Export`, `TraceService/Export`, `MetricsService/Export`
- **Collector routing:** Resolves `X-Loza-Collector` (`x-loza-collector` gRPC metadata), then infers the collector when the API key has a single collector grant, then falls back to `auth.default_collector` (returning `403 Forbidden` / `PermissionDenied` when unauthorized or ambiguous).

```bash
# Point any OpenTelemetry SDK at a local LOZA Collector (`loza-collector run --dev`)
export OTEL_EXPORTER_OTLP_PROTOCOL=grpc
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9309

# Or OTLP/HTTP with a collector-scoped API key (Honeycomb header mapping:
# x-honeycomb-team -> Authorization: Bearer, x-honeycomb-dataset -> X-Loza-Collector)
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:9308
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer ${LOZA_API_KEY},X-Loza-Env=prod"
```

See [`docs/otlp-ingestion.md`](docs/otlp-ingestion.md) and [`docs/migration-guide.md`](docs/migration-guide.md) for multi-collector routing and Honeycomb migration details.

## Docker

### Collector

The collector image is:

```txt
astraive/loza
```

Run it locally:

```bash
docker run --rm \
  -p 9308:9308 \
  -e LOZA_STORAGE_ENCRYPTION_KEY=dev-only-not-for-production \
  -v "$PWD/collector/configs:/configs:ro" \
  astraive/loza:latest \
  run -c /configs/loza.local.yaml
```

### Cortex

The Cortex image is:

```txt
astraive/loza-cortex
```

Run it locally:

```bash
docker run --rm \
  -p 9312:9312 \
  astraive/loza-cortex:latest
```

### Docker Compose

```bash
cd collector/deploy
GF_ADMIN_PASSWORD=change-me docker compose up -d
```

Services started by `collector/deploy/docker-compose.yml`:

| Service    |   Port | Purpose                                    |
| ---------- | -----: | ------------------------------------------ |
| Collector  | `9308` | Ingest, query, tail, DLQ, replay, deletion |
| Prometheus | `9091` | Metrics                                    |
| Loki       | `3100` | Logs                                       |
| Grafana    | `3000` | Dashboards                                 |

Cortex (`9312`) is not part of the collector Compose stack; run it separately using the `docker run` command in [Cortex](#cortex) above.

## Deployment Flow

```mermaid
flowchart TD
    Dev["Local Development"] --> Compose["Docker Compose"]
    Compose --> Staging["Staging"]
    Staging --> K8s["Kubernetes / Helm"]
    K8s --> Prod["Production"]

    Prod --> Collector["astraive/loza"]
    Prod --> Cortex["astraive/loza-cortex"]
    Prod --> Dashboard["Lozana Dashboard"]
```

## SDK Installation

| Language                | Command                                          |
| ----------------------- | ------------------------------------------------ |
| Go                      | `go get github.com/astraive/loza/sdks/go@v0.4.1` |
| Python                  | `pip install loza`                               |
| Rust                    | `cargo add loza`                                 |
| JavaScript / TypeScript | `npm install @astraive/loza`               |

## Current Status

| Component      | Status         | Notes                                                                     |
| -------------- | -------------- | ------------------------------------------------------------------------- |
| Go SDK         | 🟢 Stable      | Strongest implementation, full conformance, production-ready              |
| Python SDK     | 🟢 Stable      | Collector-capable, full conformance, production-ready                     |
| Rust SDK       | 🟢 Stable      | Collector-capable, full conformance, production-ready                     |
| JavaScript SDK | 🟢 Stable      | TypeScript-capable, full conformance, production-ready                    |
| Collector      | 🟢 Stable      | Direct/spool/queue modes, gzip ingestion, query/tail/DLQ/delete endpoints |
| CLI            | Mixed maturity | Use `loza maturity` to see per-command status                             |
| Cortex         | Beta           | Incident intelligence and graph analysis are active surfaces              |
| Lozana         | Experimental   | Dashboard UI under active development                                     |

For conformance guarantees and required SDK behaviors, see [`spec/docs/SDK_CONFORMANCE_CONTRACT.md`](spec/docs/SDK_CONFORMANCE_CONTRACT.md).

## Not Current Release Guarantees

The following are not guaranteed by the current release contract unless claimed in a package README or runnable example:

* SIGHUP hot reload
* zstd or response compression
* hybrid reliability mode
* Redis-backed distributed dedupe
* enforced JWT or mTLS auth for HTTP ingest

## CLI Command Maturity

Use `loza maturity` to view current command stability levels.

| Command      | Maturity     | Notes                                            |
| ------------ | ------------ | ------------------------------------------------ |
| `init`       | stable       | Core initialization working reliably             |
| `dev`        | stable       | Development server fully tested                  |
| `config`     | stable       | Configuration management solid                   |
| `schema`     | stable       | Schema validation complete                       |
| `collector`  | stable       | Collector CLI fully functional                   |
| `emit`       | stable       | Event emission tested                            |
| `query`      | stable       | LQL and raw SQL query support production-ready   |
| `tail`       | stable       | Live event tail functionality complete           |
| `status`     | stable       | Collector status reporting complete              |
| `bench`      | stable       | Load generation validated                        |
| `cortex`     | beta         | Cortex operational memory subcommands            |
| `worker`     | beta         | Worker mode working, distribution may be refined |
| `sinks`      | beta         | Sink listing, inspection, and test checks        |
| `dlq`        | beta         | DLQ inspection, deletion, and replay             |
| `keys`       | beta         | API key creation, revocation, and rotation       |
| `replay`     | beta         | DLQ/spool replay working                         |
| `delete`     | beta         | GDPR deletion available, SLOs TBD                |
| `audit`      | beta         | Audit/PII discovery available                    |
| `deploy`     | beta         | Docker/Compose/K8s/Helm asset management         |
| `incident`   | beta         | Cortex incident reconstruction                   |
| `export`     | experimental | Format support may change                        |
| `doctor`     | experimental | Environment checks in progress                   |
| `dashboard`  | experimental | Grafana dashboard asset installation             |
| `graph`      | experimental | Service and incident dependency graphs           |
| `signatures` | experimental | Incident signature catalog                       |
| `debug`      | experimental | Event, pipeline, and Cortex diagnostics          |

### Stability Definitions

| Level        | Meaning                                                                    |
| ------------ | -------------------------------------------------------------------------- |
| stable       | Production-ready, covered by release tests, API stable until major version |
| beta         | Working implementation, being refined, minor API changes possible in v1.x  |
| experimental | Under active development, subject to significant change, may be removed    |

## Verification

Current verification baseline after this closure pass:

```bash
cd sdks/go && go test ./...
cd sdks/py && python -m pytest -q
cd sdks/rs && cargo test -q
cd sdks/js && bun run test && bun run build
cd collector && go test ./...
```

## Documentation

| Topic                       | Link                                                                             |
| --------------------------- | -------------------------------------------------------------------------------- |
| Architecture                | [`docs/architecture.md`](docs/architecture.md)                                   |
| Configuration               | [`docs/configuration.md`](docs/configuration.md)                                 |
| OTLP Ingestion              | [`docs/otlp-ingestion.md`](docs/otlp-ingestion.md)                               |
| Migration Guide             | [`docs/migration-guide.md`](docs/migration-guide.md)                             |
| Deployment                  | [`docs/deployment.md`](docs/deployment.md)                                       |
| Collector                   | [`collector/README.md`](collector/README.md)                                     |
| Go SDK                      | [`sdks/go/README.md`](sdks/go/README.md)                                         |
| Python SDK                  | [`sdks/py/README.md`](sdks/py/README.md)                                         |
| Rust SDK                    | [`sdks/rs/README.md`](sdks/rs/README.md)                                         |
| JavaScript / TypeScript SDK | [`sdks/js/README.md`](sdks/js/README.md)                                         |
| CLI                         | [`cli/README.md`](cli/README.md)                                                 |
| MVP Cut / Release Contract  | [`spec/docs/MVP_CUT.md`](spec/docs/MVP_CUT.md)                                   |
| SDK Conformance             | [`spec/docs/SDK_CONFORMANCE_CONTRACT.md`](spec/docs/SDK_CONFORMANCE_CONTRACT.md) |
| Duplicate Fields Policy     | [`spec/docs/DUPLICATE_FIELDS.md`](spec/docs/DUPLICATE_FIELDS.md)                 |

## Supported Sinks

| Sink       | Ownership       | Status    |
| ---------- | --------------- | --------- |
| DuckDB     | Collector-owned | Supported |
| Kafka      | Collector-owned | Supported |
| ClickHouse | Collector-owned | Supported |
| Postgres   | Collector-owned | Supported |
| Loki       | Collector-owned | Supported |
| OTLP       | Collector-owned | Supported |
| S3         | Collector-owned | Supported |
| GCS        | Collector-owned | Supported |

## Development

Generated Go protobuf code in `gen/go/loza/core/` is committed, so a fresh
clone can build the Go services without running code generation. After changing
a `.proto` file under `proto/loza/core/`, regenerate and verify the committed
outputs from the repository root:

```bash
make bootstrap
make check-proto
```

`make bootstrap` installs the pinned tools, regenerates the protobuf code, and
builds the generated Go module.

```bash
# Collector tests
cd collector
go test ./...

# Go SDK tests
cd ../sdks/go
go test ./...

# Python SDK tests
cd ../py
python -m pytest -q

# Rust SDK tests
cd ../rs
cargo test -q

# JavaScript SDK tests
cd ../js
bun run test
bun run build
```

## Contributing

Contributions are welcome.

1. Fork the repository.
2. Create a feature branch.

```bash
git checkout -b feat/my-feature
```

3. Commit your changes.

```bash
git commit -m "feat: add my feature"
```

4. Push the branch.

```bash
git push origin feat/my-feature
```

5. Open a pull request.

See [`CONTRIBUTING.md`](docs/contributing.md) for development setup, coding standards, and PR guidelines.

## Security

For security vulnerabilities, see [`SECURITY.md`](docs/security.md).

Do not open a public issue for security reports.

**Credential transport:** API keys (Bearer tokens) and Basic credentials are
high-value, long-lived secrets. All Loza clients, SDKs, and the CLI require
HTTPS/WSS whenever credentials are configured and the target host is not a
loopback address (`localhost`, `127.0.0.1`, `::1`). Plaintext HTTP is accepted
only for loopback development, including DSNs that specify `tls=false`.
Configuration that would send a credential over plaintext HTTP to a remote host
is rejected before any request is made.

## License

LOZA is licensed under the [`MIT License`](LICENSE).

```txt
MIT License - Copyright (c) 2026 Astraive
```

---

<p align="center">
  Built by <a href="https://astraive.com"><strong>Astraive</strong></a>
  &nbsp;&middot;&nbsp;
  <br>
  <a href="https://github.com/astraive/loza">GitHub</a>
  &nbsp;&middot;&nbsp;
  <a href="https://github.com/astraive/loza/releases">Releases</a>
  &nbsp;&middot;&nbsp;
  <a href="https://github.com/astraive/loza/issues">Issues</a>
</p>
