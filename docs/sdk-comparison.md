# SDK Comparison

v0.2.0 standardizes the same product shape in every SDK: default `loza` client, cross-language factory, immutable same-config aliases, and first-class lifecycle primitives (`checkpoint`, `process`, `group`, `timer`, `stopwatch`). See [instrumentation-and-sdk-idea.md](./instrumentation-and-sdk-idea.md) for the canonical catalog.

## Feature Matrix

| Feature | Go | Python | Rust | JavaScript |
|---------|-----|--------|------|------------|
| Lifecycle API (StartEvent, Enrich, Finish, Emit) | Yes | Yes | Yes | Yes |
| HTTP Middleware | gin, echo, chi, fiber, net/http | Flask, Django, FastAPI | actix, axum, hyper, tower | express, fastify, hono, http, koa, next |
| gRPC Middleware | Yes | -- | -- | -- |
| Integrations | stdlib, popular frameworks | stdlib, popular frameworks | tokio ecosystem | Node.js ecosystem |
| Sinks | HTTPBatchSink | HTTPBatchSink | HTTPBatchSink | HTTPBatchSink |
| Sampling | Full suite | Full suite | Full suite | Full suite |
| Redaction | 14-key safety net + custom rules | 14-key safety net + custom rules | 14-key safety net + custom rules | 14-key safety net + custom rules |
| Schema Encoders | 8 (Default, Flat, Nested, EC, OTel, OTelLog, Datadog, Custom) | 8 | 8 | 8 |
| Metrics | Internal counters | Internal counters | Internal counters | Internal counters |
| Async Emit | Goroutine-based | Thread-based | Tokio async | Promise-based |
| CortexClient | Yes (11 methods) | Yes (13 methods) | Yes | Yes |
| Default API (`loza.*` facade) | Yes | Yes | Yes | Yes |
| `CreateLoza()` factory | `CreateLoza` and `New` | `create_loza` | `create_loza` | `createLoza` |
| `Alias("name")` sugar | Yes | Yes | Yes | Yes |

## SDK Documentation

- **Go SDK**: `sdks/go/docs/` -- package reference, middleware guide, examples
- **Python SDK**: `sdks/py/docs/` -- API reference, framework integration, examples
- **Rust SDK**: `sdks/rs/docs/` -- crate docs, async patterns, examples
- **JavaScript SDK**: `sdks/js/docs/` -- TypeScript types, middleware guide, examples

## Parity Manifests

Each SDK maintains a parity manifest tracking feature implementation status:

- Go: [sdks/go/docs/sdk-parity-manifest.json](../sdks/go/docs/sdk-parity-manifest.json)
- Python: [sdks/py/docs/sdk-parity-manifest.json](../sdks/py/docs/sdk-parity-manifest.json)
- Rust: [sdks/rs/docs/sdk-parity-manifest.json](../sdks/rs/docs/sdk-parity-manifest.json)
- JavaScript: [sdks/js/docs/sdk-parity-manifest.json](../sdks/js/docs/sdk-parity-manifest.json)

v0.2.0 updates the parity target from stable-v1 parity to the full product-parity method family.

## Common Patterns

All SDKs share the same event lifecycle:

```mermaid
sequenceDiagram
    participant App as Application
    participant SDK as Any SDK
    participant Redactor as Safety-Net Redactor
    participant Sink as HTTP Batch Sink
    participant Collector as Collector

    App->>SDK: StartEvent("event.name")
    SDK->>SDK: Set canonical fields (service, timestamp)
    App->>SDK: SetAttr(key, value)
    App->>SDK: Finish()
    SDK->>SDK: Apply canonical_wins policy
    SDK->>Redactor: Redact 14-key patterns
    SDK->>Sink: Buffer event
    Sink->>Sink: Batch + gzip (configurable interval)
    Sink->>Collector: POST /ingest
    Collector-->>Sink: 202 Accepted
```

## Configuration

All SDKs accept configuration via a `Config` struct (or equivalent):

| Field | Type | Description |
|-------|------|-------------|
| `service` | string | Service name attached to every event |
| `sink` | Sink | Output sink (typically HTTPBatchSink) |
| `sampling` | Sampler | Sampling strategy |
| `redaction` | Redactor | Custom redaction rules |
| `schema` | SchemaEncoder | Event serialization format |
