# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

### Fixed
- Fix the alias getting-started example to enrich the audit event context.

- `Event.clone()` now recursively copies nested plain-object and array
  attributes; non-plain values remain shared by reference.
- Koa middleware now preserves downstream errors after finishing telemetry.
- Correct the instrumentation guide's process-timing assertions to use the
  canonical `processes` field.
- Correct the JavaScript README examples to import configuration factories and
  attribute constructors separately from the `loza` logger instance.
- Unify the facade and `Default()` on one stable global logger.

### Changed

- `reset()` is asynchronous and drains/closes the previous sink before resolving.
- Koa and Hono middleware emit through the configured global logger.

## [0.4.1] - 2026-08-27

### Changed

- Synchronized the JavaScript SDK release version to `0.4.1` alongside the
  umbrella release.

## [0.4.0] - 2026-08-27

### Added

- Add PostgreSQL LQL target and named target selection support in the JavaScript
  client alongside the `0.4.0` umbrella release.

## [0.3.4] - 2026-08-26

### Changed

- Updated the JavaScript SDK release version and credential examples to the
  `lz_` prefix.

## [0.2.6] - 2026-05-30

### Fixed
- Add response body caps in Cortex client
- Preserve query strings in HTTP client
- Bump version to 0.2.6

## [0.2.5] - 2026-05-28

### Fixed
- Version bumped to 0.2.5
- SDK parity manifest updated to 0.2.5

## [0.2.4] - 2026-05-28

### Fixed
- Fix Dockerfile base image (trixie-slim -> bookworm-slim)
- Version bumped to 0.2.4

## [0.2.3] - 2026-05-27

### Fixed
- Create shared APP_VERSION constant in Lozana to eliminate duplicate version strings
- Remove dead config files (routes.ts, nav.ts, features.ts) from Lozana
- Remove stale template assets (next.svg, vercel.svg) from Lozana public/
- Remove unnecessary "use client" directives from all Lozana .tsx files (Vite, not Next.js)
- Add root README.md with architecture overview and quickstart
- Add TESTING.md with unit, race, frontend, and security check commands
- Fix stale version strings in SDK READMEs (Go, Python, Cortex)
- Bump all versions to 0.2.3

### Security
- All Phase 1-7 security fixes from v0.2.1 and v0.2.2 remain in effect

## [0.2.2] - 2026-05-27

### Security
- Fix randomToken() CSPRNG failure fallback (now fails request instead of returning "local")
- Fix SQL query leak in LQL error/success responses
- Fix key rotation to actually store the new key in the key store
- Fix LIKE wildcard injection in Lozana LQL compiler (escapeSQLString now escapes % and _)
- Add query(), printf(), format() to isSafeQuery blocklist
- Fix isSafeQuery/isReadOnlyQuery pragma contradiction
- Fix ReadTimeout copy-paste bug in HTTP server
- Fix autoMigrateBlueprintColumns to quote table names
- Fix deletion handler to read request body before executing DELETE
- Add WebSocket origin validation
- Add memoryKeyStore mutex for concurrent access safety
- Fix DLQ/quarantine mutex hold during sleep
- Add dedupe map size cap (100K entries)
- Exclude health/ready/version/metrics endpoints from Cortex auth
- Fix Lozana escapeSQLString to escape LIKE wildcards

### Fixed
- Bump all versions to 0.2.2
- Fix 11 files still at 0.2.0 (Helm charts, CLI, quickstarts, SDK manifests)
- Fix Python SDK README testkit section (wrong casing, wrong arg style)
- Add React error boundary to Lozana
- Add 404 catch-all route to Lozana
- Remove dead files from Vite migration
- Fix Lozana Settings page stale version
- Fix nav config references to non-existent routes
- Add collector .env.example
- Expand cortex .env.example

## [0.2.1] - 2026-05-27

### Security

- Added gRPC graceful shutdown (call `GracefulStop()` on SIGINT/SIGTERM)
- Added startup warning when authentication is disabled
- Sanitized HTTP error responses (no longer leak `err.Error()` to clients)

### Fixed

- Version bumped to 0.2.1

## [0.0.2] - 2026-05-20

### Added

- Persistent Context Engine (PCE) with 4 phases: ingestion, reconstruction, correlation, suggestion
- Incident reconstruction with causal chain analysis (fast and deep modes)
- Service graph topology via collector sync with edge weight tracking
- Similar incident matching with signature morphing and behavioral hashing
- Remediation learning and feedback loop with configurable learning rate
- HTTP, gRPC, WebSocket, and GraphQL API servers
- Shared DuckDB storage with collector for events, topology, graph, incidents, signatures, remediations, and feedback
- Rust FFI crate for pattern matching (cortex-match) with Go fallback
- Correlation analyzer for co-occurrence and deployment adjacency detection
- PII redaction on ingest with configurable mode (off, warn, enforce)
- Authentication middleware with API key support
- Rate limiting middleware (per-API-key and per-IP)
- Prometheus metrics endpoint
- Docker and Kubernetes deployment manifests
- Async event processing with micro-batch support
