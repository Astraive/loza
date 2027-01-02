# Changelog

All notable changes to the LOZA project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/0.2.0/).

## [Unreleased]

### Breaking Changes
- **Go SDK (`httpbatch.New`) Canonical Transport Defaults**: `httpbatch.New` now aligns with canonical Loza HTTP batch transport defaults: `5s` flush interval (was `1s`), gzip compression enabled by default (was disabled), canonical JSON ingest envelope by default (was NDJSON), `8192` default buffer capacity (was `10000`), and automatic retry transport enabled by default. Callers requiring the previous wire format or retry behavior can opt in explicitly via `NDJSON: true`, `DisableCompression: true`, or `DisableRetries: true`.
- **Unified SDK Lifecycle Contract (Go, JavaScript/TypeScript, Python, Rust)**:
  - **Monotonic RFC 9562 UUIDv7 `event_id`s**: Python and Rust SDKs now generate standard 36-character monotonic RFC 9562 UUIDv7 strings for `event_id` instead of `evt_*`-prefixed IDs, matching Go and JavaScript/TypeScript. The `event.schema.json` and `event.strict.schema.json` schemas now enforce the UUIDv7 pattern on `event_id`. Custom test ID generator hooks remain supported.
  - **Post-`Finish` immutability**: Go, JavaScript/TypeScript, and Rust SDKs now reject mutations (attribute writes, checkpoints, timing handle starts/completions) after `Finish` with a typed closed-event error, matching Python. Double-`Finish` continues to return a typed already-finished error.
  - **Canonical `outcome` validation**: `Finish` across all four SDKs now validates `outcome` against the 11 canonical values in `event.strict.schema.json` (`success`, `error`, `partial`, `abandoned`, `retried`, `cancelled`, `timeout`, `skipped`, `rejected`, `quarantined`, `unknown`). Internal `Drop`/`drop` helpers now record canonical outcome `abandoned` instead of `dropped`.
  - **Terminal delivery-failure re-emit in JavaScript/TypeScript**: Failed sink delivery leaves the event in `delivery_failed`, and subsequent `emit()` calls throw `EventClosedError` instead of returning `null`.
- All SDKs (Go, Python, Rust, JavaScript): aligned configuration precedence to `SDK_CONFORMANCE_CONTRACT.md` so `LOZA_*` environment variables now override SDK code-level configuration (`LOZA_*` env vars > SDK code config > user config file > built-in defaults). Previously, code-level config could override environment variables.
- JavaScript SDK: removed unprefixed environment variable fallbacks (`SERVICE`, `API_KEY`, `LOG_LEVEL`, `VERSION`, `ENVIRONMENT`, `RELEASE`, `NAMESPACE`, `COLLECTOR_URL`). Use canonical `LOZA_*` variables (`LOZA_SERVICE_NAME`, `LOZA_API_KEY`, `LOZA_LOG_LEVEL`, `LOZA_SERVICE_VERSION`, `LOZA_ENVIRONMENT`, `LOZA_RELEASE`, `LOZA_NAMESPACE`, `LOZA_COLLECTOR_URL`, `LOZA_DSN`) instead.
- All SDKs (Go, Python, Rust fallible loaders, JavaScript): malformed `LOZA_DSN` values now surface a configuration error instead of silently falling back to defaults.

### Changed
- All SDKs (Go, Python, Rust, JavaScript): standardized home config discovery to `~/.loza/config.yaml` (preserving explicit per-SDK overrides `LOZA_PY_CONFIG`, `LOZA_RS_CONFIG`, `LOZA_JS_CONFIG`, defaults overrides `LOZA_*_DEFAULTS`, and working-directory `loza.yaml`), aligned default HTTP timeout to `5000ms`, and added Rust `FileConfig` support for all keys in `sdks/rs/loza-rs.defaults.yaml` (`collector_url`, `batch_size`, `flush_interval`, `max_buffer_size`, `max_retries`, `timeout`).
- Spec conformance: added cross-SDK configuration conformance fixtures under `spec/fixtures/config/` and wired `config_precedence` checks into `spec/conformance/manifest.json` and `spec/conformance/runner.py`.

### Fixed
- **Unified SDK Lifecycle Contract**:
  - Go and JavaScript/TypeScript SDKs now serialize `duration_ms` whenever an event is finished, including `duration_ms: 0` for sub-millisecond or frozen-clock events.
  - Rust SDK no longer double-counts `events_emitted_total` on idempotent re-`emit()`.
  - Rust and JavaScript/TypeScript SDKs now support bounded-timeout and idempotent `shutdown`, and Go, Rust, and JavaScript/TypeScript SDKs reject post-shutdown synchronous and asynchronous emissions.
  - Added a shared `lifecycle_parity` behavioral conformance group to `spec/conformance/runner.py` covering Go, JavaScript/TypeScript, Python, and Rust.
- Go SDK: GoldenTest rejects snapshots or golden files containing trailing junk or a second JSON value.
- Kafka adapter: honor Kafka's retriable flag for delivery callbacks, with a
  code-based fallback; permanent and unclassified errors still fail fast.
- JavaScript SDK: timing handles reject completion after event emission (issue #1888).

- JavaScript SDK: `withoutEvent` now reliably runs callbacks outside the active event context.
- JavaScript SDK: logger-created HTTP sinks now forward configured collector stats handlers.
- Spec conformance runner now gates each LQL check on its own client directory,
  preserving available Go, Python, and JavaScript checks when the standalone
  Rust LQL checkout is unavailable.

- Documentation: correct the pipe separators in Collector and main-guide LQL examples.
- Go SDK HTTP batch sinks now surface collector rejection acknowledgements consistently across direct and transport-backed clients.
- Go SDK: storage path prefixes now drop segments containing query (`?`) or fragment (`#`) delimiters.
- Go CLI: incident flags following the positional ID are parsed and validated.

- Go SDK: pipeline shutdown cancels blocked enqueues while honoring its deadline.

- CLI: leading output formats are validated before command dispatch without consuming subcommand output-file paths.
- Go SDK buffer metrics now release event slots on delivery failure, not on error observation.
- Go SDK batch E2E tests now emit through their client and require collector acceptance for each batch.

- Go SDK HTTP batch sinks now enforce `MaxBufferSize` for batch admission and
  failed-batch restoration, with matching drop counts and callbacks.

- Go request examples now call `Emit` after successful and failed completion and
  preserve application errors when instrumentation completion or delivery fails.
- Collector: serialize each DLQ/quarantine JSONL record through all partial-write retries.
- Collector: rejected queue events no longer consume a half-open circuit-breaker trial.
- OTLP JSON decoding now ignores unknown protobuf message fields as required for
  forward-compatible receivers, while continuing to validate known fields.
- Go SDK: `RunEvent` preserves both application and finish errors for unwrapping when both fail.

- Go Fiber middleware now offers an error-handler wrapper to record the final served status without consuming errors from outer middleware.
- Each state-machine example now runs once, and the runner reports propagated
  errors, including from the state-observability example.

- Rust benchmark aggregation now marks the SDK suite skipped until a real
  Cargo benchmark harness is executed, instead of emitting fabricated passing
  results.


- CLI load generation now uses Collector acknowledgement counts, including
  partial, invalid, and quarantined outcomes, when reporting accepted events
  and throughput.

- CLI: benchmark overflow validation now uses the same rounded, fractional-
  duration event count that the runner sends.
- Python SDK: `emit(ctx)` returns encoded event JSON after synchronous sink
  writes succeed or an async pipeline enqueue succeeds (not after later async
  writes). It returns `""` for sampled events, configuration-dropped oversized
  events, or offline buffering; synchronous sink write failures also return
  `""`. Validation errors, async queue-full drops, and other uncaught errors
  raise instead. A synchronous sink write may fail after another sink accepted
  the payload. Retrieve the event ID from `ctx.event_id`.


- CI benchmark and conformance wrappers now record outputs and preserve child exit statuses on failure.
- Mirror updater now treats `spec/schemas/json` as canonical and updates the
  deprecated `spec/schema` copies instead of overwriting canonical files.
- Python SDK documentation now reads `MemorySink`'s encoded JSON strings from its `events` list and decodes them before inspecting event fields.

- Go SDK: `FinishGroupError` now records the supplied error status code on the
  group, so failed `Phase` calls emit a non-zero `status_code` like failed
  `Step` calls instead of `0`.
- Go SDK: `NewClient` now returns errors when an existing user config file is malformed.
- gRPC interceptors report telemetry finish/emit failures on panics without changing panic behavior.

- Cross-SDK equivalence checks now verify stored release, attrs, notice level,
  and agent/ai kind fields instead of treating successful submission as proof
  that the fields were preserved.

- Go benchmark JSON parsers now read `ns/op`, `B/op`, and `allocs/op` from
  their correct tokens and report malformed or empty benchmark output as a
  failure instead of passing with no results.

- `sinkHealth()` now consults the sink's optional `health()` method instead of always
  reporting `healthy`; sinks whose health check resolves to `false` report `unhealthy`.

- Docker Compose examples now build the collector from the repository root and
  use the binary installed on `PATH`.
- Echo middleware reports emit failures before re-panicking when recovery is disabled.

### Changed

- Go SDK migration note (breaking): `core.FinishGroupError`,
  `loza.FinishGroupError`, and `(*Logger).FinishGroupError` now accept an
  explicit `statusCode int` between `err` and the trailing attrs, mirroring
  `FinishProcessError`. Update `FinishGroupError(h, err, attrs...)` to
  `FinishGroupError(h, err, statusCode, attrs...)`.
- Migration note: `sinkHealth()` (the `health()` helper in the JavaScript SDK) is now
  `async` and resolves to `{ name, status }` with `status` being `'healthy' | 'unhealthy'`.
  Callers must `await` the result (`await sinkHealth(sink)`) instead of reading the object
  synchronously. This was required to correctly honor sinks whose `health()` returns a `Promise<boolean>`.

## [0.4.1] - 2026-08-27

### Fixed

- Add real PostgreSQL and ClickHouse named-connection integration coverage.

## [0.4.0] - 2026-08-27

### Added

- Add Collector-managed named DuckDB, PostgreSQL, and ClickHouse connections.
- Add authenticated database metadata, connection-test, and LQL query APIs.
- Add PostgreSQL LQL target and named target selection in the clients.


## [0.3.4] - 2026-08-26

### Security

- Changed all LOZA credential prefixes to `lz_`; credentials using the
  previous prefix are rejected by the key parser.

### Changed

- Synchronized the next release version across Collector, Cortex, CLI, spec,
  and Go, JavaScript, Python, Rust SDK manifests and runtime fallbacks.
- Updated Go SDK module references and regenerated shared contract artifacts.

## [0.3.2] - 2026-08-25

### Changed

- Published the synchronized collector, Cortex, CLI, spec, and Go, JavaScript,
  Python, and Rust SDK release artifacts.

## [0.3.1] - 2026-08-24

### Security

- Closed collector and Cortex authorization gaps, hardened encrypted spool
  recovery, and redacted internal errors from public API responses.

### Fixed

- Corrected collector shutdown ordering, spool accounting, scoped live sync,
  LQL parameter binding, and cross-backend query behavior.
- Restored deterministic SDK delivery, batching, generated contracts, and
  release-version consistency across Go, Python, Rust, and JavaScript.
- Restored the Lozana lint gate and corrected streaming, query-cache, trace,
  dashboard, and API-client behavior.

## [0.3.0] - 2026-08-14

### Security

- **Collector-scoped API keys**: Bearer API keys can now bind directly to one
  configured collector with explicit `events:read`, `events:write`,
  `events:delete`, or `project:admin` permissions and required environments.
  Canonical collector routes reject mismatched collector, environment, and
  permission scopes by default.

### Changed

- **Authorization configuration**: Documented scoped API-key configuration and
  canonical `/collectors/{collector}/...` usage. Legacy unscoped API keys
  remain restricted to explicit root-route migration paths.

## [0.2.6] - 2026-05-30

### Security

#### Critical Fixes
- **Auth bypass on empty API key**: Collector now rejects requests when `apiKey` is empty, even if `auth_enabled=true`
- **JWT algorithm confusion**: JWT verification now restricts accepted algorithms to match the configured key type (HMAC vs RSA vs ECDSA)
- **SQL injection in worker ensureSchema**: DuckDB table/column names are now quoted via `quoteSQLIdent()` with identifier validation
- **SQL injection in blueprint handlers**: Blueprint type validation now blocks semicolons, SQL comments, and uses configured `duckDBTable` instead of hardcoded "events"
- **Query injection bypass**: `/lql/query` now uses a dedicated DuckDB connection for `SET enable_external_access=false`; `isSafeQuery` blocks function aliases, extensions, and file/network primitives
- **WebSocket CORS bypass**: Tail WebSocket now validates `Origin` header against allowed origins instead of accepting all
- **SQL injection in deletion handler**: `deleteEventsByUser` LIKE pattern now uses proper escaping
- **SQL injection in frontend LQL**: Numeric values regex-validated before interpolation; `limit` validated as integer; `escapeIdent` escapes double quotes; `escapeSQLString` escapes LIKE wildcards
- **API key in localStorage**: API key moved from persistent `localStorage` to `sessionStorage` with automatic legacy cleanup
- **Weak encryption KDF**: At-rest encryption key derivation moved from raw SHA-256 to HKDF with proper salt
- **Cortex secrets in plaintext**: Production K8s manifests now require secret-backed credentials; SSL mode defaults to "require"
- **Redis without auth**: Redis endpoints now require authentication
- **PostgreSQL empty password**: All config files now require passwords from secrets
- **Path traversal (Python SDK)**: `DiskOfflineBuffer`, `FileSink`, `RotatingFileSink` now reject path traversal attempts
- **SSRF (Python SDK)**: Collector endpoint validation blocks private/internal metadata targets

#### Runtime Safety
- **Goroutine leak in rate limiter**: `KeyRateLimiter` now has `Close()` method called during collector shutdown
- **Memory leak in JWT cache**: Unbounded `jwtKeyCache` replaced with bounded cache
- **FFI null pointer (Rust)**: `CStr::from_ptr` now performs null checks before dereference
- **Parser silent corruption (LQL)**: Out-of-bounds token access returns proper error instead of `NullLit` sentinel
- **Negative limit overflow (LQL)**: `limit -5` now rejected with error instead of wrapping to huge usize
- **Integer overflow (LQL)**: Duration math uses `saturating_mul` to prevent silent wraparound
- **WASM validate error handling**: Validation errors now return `Err()` instead of `Ok(json)`, so JS `catch` blocks see failures

#### Hardened Patterns
- **LIKE pattern escaping**: LQL compilers now escape single quotes in LIKE patterns, preventing SQL injection
- **strip_quotes panic**: Single-char strings like `"` handled safely without panic
- **unreachable!() in match arms**: Replaced with proper error handling to prevent runtime panics
- **Dedup Redis key length**: Event IDs hashed before use as Redis keys to prevent memory exhaustion
- **Spool scanner buffer**: Bounded to prevent 2GB memory allocation from malformed input
- **Config secrets redaction**: `config print` now redacts API keys, encryption keys, and passwords

### Changed

- **K8s manifests**: Auth enabled by default in collector and cortex ConfigMaps
- **Rate limiting**: Enabled by default in cortex deployment
- **NetworkPolicy**: Tightened defaults to restrict ingress/egress
- **Docker healthcheck**: Now uses `wget` (installed in image) for reliable health checks
- **Rust SDK locks**: `RwLock` and `Mutex` now recover from poisoning instead of panicking
- **Python SDK config**: `with_*` methods return copies instead of mutating originals
- **Lozana sidebar**: Shows actual collector health status instead of hardcoded "System Online"
- **Lozana QueryClient**: Created per component mount instead of module-scope singleton
- **Lozana API requests**: All fetch calls now have 30s timeout with AbortController
- **Lozana code dedup**: Consolidated duplicate `cn()`, `getApiKey()`, and `Panel` type definitions

### Fixed

- **Pipeline pending race (Go SDK)**: `DropOldest` mode no longer decrements pending for un-enqueued items
- **HTTP response body leak (Go SDK)**: `HttpBatchSink` now drains response body on success
- **FileSink leak (Python SDK)**: Files properly closed on shutdown
- **DiskOfflineBuffer leak (Python SDK)**: File handles explicitly closed
- **flush() timeout (Python SDK)**: Timeout parameter now actually respected
- **Starlette middleware (Python SDK)**: Uses async HTTP to avoid blocking ASGI worker
- **Thread-unsafe stats (Python SDK)**: `DeliveryStats` now uses threading lock
- **Settings URL validation (Lozana)**: Collector URL validated as http/https before saving
- **ErrorBoundary logging (Lozana)**: `componentDidCatch` now logs errors with component stack

## [0.2.5] - 2026-05-28

### Fixed
- Security fixes for WebSocket origin validation, DuckDB connection pool safety, key cache invalidation
- Version loaded from YAML metadata files instead of hardcoded constants
- Bump all versions to 0.2.5

## [0.2.4] - 2026-05-28

### Fixed
- Fix Cortex Dockerfile base image (trixie-slim -> bookworm-slim)
- Update Cortex SECURITY.md image tag references to 0.2.5
- Update SDK READMEs to v0.2.5 (Go, Python, JavaScript, Rust)
- Add missing v0.2.4 CHANGELOG entries across all components
- Bump all versions to 0.2.4

## [0.2.0] - 2026-05-20

### Collector
- HTTP ingest server with gzip, schema validation, deduplication
- Sink fanout: DuckDB, Kafka, ClickHouse, Postgres, Loki, OTLP, S3, GCS
- Delivery modes: direct, spool, queue
- PII redaction pipeline with 14-key safety net
- Queue worker for distributed delivery
- Load generator tool

### Cortex
- Persistent Context Engine (PCE) with 4 phases complete
- Incident reconstruction with causal chains
- Service graph topology and correlation
- Remediation learning and feedback loop
- HTTP/gRPC/WebSocket/GraphQL APIs

### SDKs (Go, Python, Rust, JavaScript)
- Event lifecycle: StartEvent, Enrich, Finish, Emit
- 14-key safety-net redactor
- Full sampler suite (random, errors, status codes, routes, users, tenants, feature flags)
- 8 schema encoders (Default, Flat, Nested, EC, OTel, OTelLog, Datadog, Custom)
- HTTP batch sink with gzip and retry
- Middleware for major frameworks
- CortexClient for direct cortex access

### CLI
- 20+ commands: init, dev, collector, query, tail, schema, emit, bench, deploy, cortex, incident, graph
- Configuration management with YAML/env/code precedence
- Load generator via `loza bench`

### Spec
- v1 event schema with JSON Schema, OpenAPI, Protobuf definitions
- Conformance runner: 12 groups x 4 SDKs = 48 checks
- Comprehensive verifier: 105 subchecks across 12 categories
- Ingest envelope and collector response contracts
- Schema versioning and compatibility policy
