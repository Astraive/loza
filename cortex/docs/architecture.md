# Architecture

## Component Overview

Cortex is the control plane of the LOZA platform. It sits between the collector (data plane) and the SDKs (client plane), consuming events and serving incident intelligence queries.

```mermaid
flowchart TB
    subgraph SDKs
        GoSDK[loza-go]
        PySDK[loza-py]
        JsSDK[loza-js]
        RsSDK[loza-rs]
    end

    subgraph Collector
        Ingest[Ingest Server]
        Processing[Processing Pipeline]
        Fanout[Sink Fanout]
    end

    subgraph Cortex
        APIServer[API Server]
        PCE[Persistent Context Engine]
        MatcherEngine[Matcher Engine]
        LearnerEngine[Learner Engine]
        CorrelationEngine[Correlation Analyzer]
        GraphBuilder[Graph Builder]
        Storage[(PostgreSQL / optional DuckDB)]
        RustFFI[cortex-match FFI]
    end

    subgraph Clients
        CLI[loza CLI]
        Dashboard[Dashboard]
    end

    GoSDK -->|emit| Ingest
    PySDK -->|emit| Ingest
    JsSDK -->|emit| Ingest
    RsSDK -->|emit| Ingest

    Ingest --> Processing
    Processing --> Fanout
    APIServer -->|pull (default)| Collector
    Fanout -.->|optional gRPC push| APIServer

    APIServer --> PCE
    PCE --> Storage
    PCE --> GraphBuilder
    PCE --> MatcherEngine
    MatcherEngine --> RustFFI
    PCE --> LearnerEngine
    PCE --> CorrelationEngine
    CorrelationEngine --> Storage
    GraphBuilder --> Storage
    LearnerEngine --> Storage

    CLI -->|HTTP| APIServer
    Dashboard -->|GraphQL / WS| APIServer

    style Cortex fill:#1a1a2e,stroke:#e94560,color:#fff
    style Storage fill:#16213e,stroke:#0f3460,color:#fff
    style RustFFI fill:#533483,stroke:#e94560,color:#fff
```

## PCE Pipeline

The Persistent Context Engine processes events through a five-stage pipeline:

```mermaid
flowchart LR
    A[Cold Start] --> B[Ingestion]
    B --> C[Reconstruction]
    C --> D[Correlation]
    D --> E[Suggestion]

    A -.- |"Load topology, signatures, history"| A
    B -.- |"Parse, store, update graph"| B
    C -.- |"Build causal chains"| C
    D -.- |"Match against signatures"| D
    E -.- |"Rank remediations"| E

    style A fill:#1a1a2e,stroke:#e94560,color:#fff
    style B fill:#16213e,stroke:#0f3460,color:#fff
    style C fill:#533483,stroke:#e94560,color:#fff
    style D fill:#0f3460,stroke:#e94560,color:#fff
    style E fill:#e94560,stroke:#fff,color:#fff
```

### Stage 1: Cold Start

On startup, Cortex loads existing topology aliases, incident signatures, and remediation history from the configured storage backend (PostgreSQL by default via `storage.backend: "postgres"`, or optional DuckDB). The correlation analyzer begins its background loop. The graph builder initializes from stored edges and nodes.

### Stage 2: Ingestion

Events arrive via collector pull (`collector.mode: "pull"` by default) or via the API server (HTTP, WebSocket RPC `ingest_event`, or optional gRPC when `grpc.enabled: true`). The event processor validates each event, applies PII redaction, extracts topology aliases, and persists the event to the configured storage backend. It also updates the service graph with new edges derived from event relationships (caller/callee, trace linkage).

### Stage 3: Reconstruction

When a reconstruction request arrives, the IncidentReconstructor builds a causal chain from events. It supports two modes:

- **Fast mode** -- 3 levels of depth, 20 events max, 30-minute time window
- **Deep mode** -- 10 levels of depth, 200 events max, 2-hour time window

The reconstructor walks the event graph following trace IDs, service dependencies, and temporal proximity to build a timeline of what happened.

### Stage 4: Correlation

The correlation analyzer runs periodically (default: every 60 seconds) and synthesizes dynamic relationship edges by analyzing:

- **Co-occurrence** -- events that fire together within a 5-minute window
- **Deployment adjacency** -- events that follow deployments within a 30-minute window

The matcher engine compares incident signatures against stored signatures using symptom vectors, service overlap, and behavioral hashes. It supports both a Go-native matcher and a Rust FFI matcher (cortex-match) for high-throughput pattern matching.

### Stage 5: Suggestion

The learner engine ranks remediations by historical effectiveness. It tracks feedback on each remediation action and adjusts feature weights using a configurable learning rate (default: 0.1). Remediations are presented with confidence scores that combine:

- Causal chain bonus (0.1)
- Symptom match bonus (0.1)
- Signature similarity weight (0.1)
- Remediation effectiveness weight (0.1)

Confidence is clamped to [0.0, 1.0].

## Storage Layer

Cortex defaults to PostgreSQL (`storage.backend: "postgres"` with `ssl_mode: "require"` in `loza-cortex.defaults.yaml`) and also supports embedded DuckDB (`storage.backend: "duckdb"`) for local or single-node deployments. The storage layer exposes seven sub-stores:

| Store | Purpose |
|---|---|
| EventStore | Raw event persistence and lookup by trace ID, incident ID, or service |
| TopologyStore | Service alias tracking with temporal resolution |
| GraphStore | Node and edge persistence with graph traversal |
| IncidentStore | Incident records linked to signatures |
| SignatureStore | Incident signatures with similarity search, decay, and archival |
| RemediationStore | Remediation records with effectiveness stats |
| FeedbackStore | Operator feedback on remediation suggestions |

Cortex manages its own storage backend independently of the collector's storage; in default deployments it connects to PostgreSQL on port `5432` and persists a collector pull cursor (`collector.cursor_path`).

## Collector Bridge

Cortex receives events from the collector through two mechanisms:

1. **Collector Pull (default)** -- with `collector.mode: "pull"`, Cortex polls and tails events from the collector's HTTP API (`http://localhost:9308` by default) while tracking progress in `collector.cursor_path`
2. **Direct API Push (optional)** -- clients or collector sinks can push events over HTTP (`/events`, `/events/batch`, `/events/jsonl`), WebSocket RPC (`ingest_event` on `/ws`), or optional gRPC (`grpc.enabled: false` by default, port `9313` when enabled)

Collector pull is the default ingestion path in `loza-cortex.defaults.yaml`, keeping Cortex decoupled from the collector's hot ingestion path.

## Matcher Engine

The matcher engine compares incident signatures using multiple signals:

- **Symptom vectors** -- weighted set of symptom strings (e.g., "timeout", "5xx_spike")
- **Service overlap** -- Jaccard similarity of affected service sets
- **Behavioral hash** -- hash of normalized event patterns for fast lookup
- **Temporal proximity** -- incidents occurring within similar time patterns

The engine supports two implementations:

1. **Go matcher** -- pure Go implementation, always available
2. **Rust FFI (cortex-match)** -- Rust crate via CGo for high-throughput matching, optional

The matcher is configured via `config.yaml` with the `matcher.mode` field (`go` or `rust`).

## API Server

The API server exposes four transport protocols:

| Protocol | Endpoint | Use Case |
|---|---|---|
| HTTP REST | `/*` (`:9312`) | Ingestion, reconstruction, feedback, graph queries |
| gRPC | `:9313` (optional, `grpc.enabled: false` by default) | High-throughput ingestion and RPC queries when enabled |
| WebSocket | `/ws` (shared HTTP port `:9312`) | Action-based RPC (`healthz`, `ingest_event`, `reconstruct`, `service_graph`, `incident_graph`, `graphql`) |
| GraphQL | `/graphql` (`:9312`) | Flexible queries, dashboard integration |

All protocols share the same backend services (processor, reconstructor, matcher, learner). Authentication and rate limiting are applied by the HTTP middleware and by equivalent gRPC unary/stream interceptors, both backed by the same `Auth` component and rate limiter.
