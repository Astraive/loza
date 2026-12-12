# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

### Fixed

- Align CLI command examples with the current parsers and verify their output
  through finite command tests.
- Keep standalone payload-size validation compatible with the published spec
  module and verify `GOWORK=off` builds in the release gate.
- Use the linker-injected CLI version consistently in usage, help and `--version`
  output.
- Count load-generator outcomes from Collector acknowledgements, including
  partial batches.


## [0.4.1] - 2026-08-27

### Changed

- Synchronized the CLI release version to `0.4.1` alongside the umbrella
  release.

## [0.4.0] - 2026-08-27

### Added

- Add PostgreSQL LQL target and named target selection support alongside the
  `0.4.0` umbrella release.

## [0.3.4] - 2026-08-26

### Changed

- Updated the CLI release version and credential examples to the `lz_`
  prefix.


## [0.2.6] - 2026-05-30

### Security
- Escape Cortex graph path parameters
- Clamp graph/signature limits
- Safer debug SQL string handling

### Fixed
- Bump version to 0.2.6

## [0.2.5] - 2026-05-28

### Fixed
- Security fixes for CLI version reporting
- Version loaded from YAML metadata instead of hardcoded constants
- Bump version to 0.2.5

## [0.2.4] - 2026-05-28

### Fixed
- Version bumped to 0.2.4

## [0.0.2] - 2026-05-20

### Horizon 1 — Foundation Gate
- Updated README "Known Limitations" to reflect that spool, retry, DLQ, and dedupe are available in the current release.
- Moved remaining hardcoded collector values to config fields:
  - `duckdb.column_types` for schema column type mapping.
  - `reliability.spool_file` for WAL file name.
  - `reliability.delivery_queue_size` for spool delivery queue.
- Reference config `build/loza-collector.yaml` updated with new fields.
- Strict gate: `go test ./... -race` green across all 9 modules; `go vet` clean.

### Added

- CLI aligns with the collector-centric split:
  - SDKs stay lightweight.
  - heavy sinks and operational delivery live in `loza-collector`.
- New `testkit` package for test capture/assert helpers.
- Dependency boundary conformance test for root module.
- Operator commands target collector-owned delivery and spec-aware validation.

### Changed

- Root module dependency graph slimmed to core-only requirements.
- Integration DuckDB stress test uses temp DB path to avoid cross-run file lock collisions.
- README/docs repositioned LOZA as canonical wide-event layer.

### Breaking

- Removed `loza.Capture` and `loza.AssertEvent`; use `github.com/astraive/loza/sdks/go/src/testkit`.
- Removed root middleware wrapper; use `github.com/astraive/loza/sdks/go/src/middleware/nethttp`.
