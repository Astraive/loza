# Changelog

All notable changes to the LOZA Go SDK are documented in this file.

## [Unreleased]
### Fixed

- Preserve zero-byte response counts when `io.ReaderFrom` returns zero after a write failure.
- Preserve matched Fiber route templates when handlers return 404 or 405 errors.

### Fixed

- Preserve explicitly empty Go SDK attribute maps as JSON objects, encode nil
  maps as null, and omit empty structured groups.
- `Event.Set` now replaces all duplicate ordinary attrs for a key, keeping
  direct reads and serialized event values consistent.

- Reserve level zero for omitted severity so Debug and DebugContext retain debug level.
- Go SDK: `Logger.Debug` and `DebugContext` preserve debug severity while omitted
  event severity defaults to info and existing `Level` numeric values remain stable.

### Changed

- Saturate `uint` slow-request thresholds above `MaxInt64`, matching `uint64` behavior.
- **Migration note:** `Params` gained a `LevelSet` field to distinguish omitted severity
  from `LevelDebug` (numeric zero). External unkeyed `Params` composite literals no
  longer compile; convert them to keyed literals. To explicitly set debug, use
  `Params{Level: LevelDebug, LevelSet: true}` or `Params{}.WithLevel(LevelDebug)`. An unmarked
  zero-valued `Params.Level` means severity was omitted and is normalized to `LevelInfo`.

- Clarified emit idempotence after successful sync delivery, when no primary sinks are
  configured (even if a fallback is set), after accepted async enqueue, or after sampling
  out. Fallback sinks are tried only after primary sink failures; in-flight and failed
  emits return state errors.
- **Migration note:** `core.ExpandDotKeys` now returns an additional trailing `error`
  and validates that `keys`, `kinds` and `values` have equal length. Callers must
  update from five return values to six and handle the new error (mismatched inputs
  return `core.ErrDotKeyLengthMismatch` instead of panicking with an index-out-of-range).

### Fixed

- `Event.Delete` now removes direct dotted-key attributes and matching group
  children.

## [0.4.1] - 2026-08-27

### Changed

- Synchronized the Go SDK release version to `0.4.1` alongside the umbrella
  release.

## [0.4.0] - 2026-08-27

### Added

- Add PostgreSQL LQL target and named target selection support in the Go client
  alongside the `0.4.0` umbrella release.

## [0.3.4] - 2026-08-26

### Changed

- Updated the Go SDK release version and key examples to the `lz_` prefix.
- Updated the shared spec module reference for the next release.

## [0.2.6] - 2026-05-30

### Fixed
- Fix pipeline DropOldest pending counter race
- Fix HttpBatchSink response body leak
- Add response body caps in collector/cortex clients
- Bump version to 0.2.6

## [0.2.5] - 2026-05-28

### Fixed
- Version bumped to 0.2.5
- SDK parity manifest updated to 0.2.5

## [0.2.4] - 2026-05-28

### Fixed
- Version bumped to 0.2.4

## [0.0.2] - 2026-05-20

### Horizon 1 -- Foundation Gate

- Updated README "Known Limitations" to reflect that spool, retry, DLQ, and dedupe are available in the current release.
- Moved remaining hardcoded collector values to config fields:
  - `duckdb.column_types` for schema column type mapping.
  - `reliability.spool_file` for WAL file name.
  - `reliability.delivery_queue_size` for spool delivery queue.
- Reference config `build/loza-collector.yaml` updated with new fields.
- Strict gate: `go test ./... -race` green across all 9 modules; `go vet` clean.

### Added

- Lightweight SDK boundary:
  - core (`github.com/astraive/loza/sdks/go`)
  - middleware (`github.com/astraive/loza/sdks/go/src/middleware`)
  - integrations (`github.com/astraive/loza/sdks/go/src/integrations`)
  - collector transport (`github.com/astraive/loza/sdks/go/src/sinks/httpbatch`)
  - heavy production sinks are collector-owned
- New `testkit` package for test capture/assert helpers.
- Dependency boundary conformance test for root module.
- Example set for net/http, slog bridge, custom schema, and HTTP batch to collector.

### Changed

- Root module dependency graph slimmed to core-only requirements.
- Removed SDK-owned heavy sink modules; Kafka, ClickHouse, Postgres, DuckDB, OTLP, S3, GCS, and Loki live in `collector`.
- Integration DuckDB stress test uses temp DB path to avoid cross-run file lock collisions.
- README/docs repositioned LOZA as canonical wide-event layer.

### Breaking

- Removed `loza.Capture` and `loza.AssertEvent`; use `github.com/astraive/loza/sdks/go/src/testkit`.
- Removed root middleware wrapper; use `github.com/astraive/loza/sdks/go/src/middleware/nethttp`.
