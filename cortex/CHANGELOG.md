# Changelog

## [Unreleased]

### Fixed
- Rust matcher configuration now reports the backend unavailable so server
  startup uses its existing Go fallback instead of selecting an unusable stub.
- DuckDB remediation statistics round fractional average resolution times to the nearest second.
- Correlation synthesis now applies the minimum qualifying anomalous event-pair
  count per service pair before persisting co-occurrence edges.
- Go signature matching now honors the configured minimum similarity threshold, including storage fallback results.
- DuckDB signature similarity fallback now ranks matches before applying the requested limit.
- GraphQL ingestion now parses required RFC3339 timestamps into typed events for
  single and batch mutations.
- Correlation anomaly detection now reads the typed event level and retains the
  legacy raw-level fallback.
- Topology alias lookup failures now stop event processing unless the alias is genuinely missing.
- Signature lookup failures are returned before feedback is recorded, allowing safe retries; genuinely missing signatures still skip the update.
- Environment override parse errors are no longer silently swallowed. `CORTEX_*`
  numeric, duration, and boolean overrides must be well-formed or configuration
  loading fails at startup with an error naming the offending variable.
- Graph adjacency caches now refresh after successful graph writes made through
  the shared graph store, including correlation analysis and event processing.
- Rust matcher `with_k` now preserves the configured similarity threshold and
  metric instead of resetting them to defaults.

### Changed
- Migration note: `config.Default()` now returns `(*Config, error)` so invalid
  environment overrides are reported instead of discarded. Callers must handle
  the returned error; use `LoadDefault` or `Load` for production startup. The
  package is internal to the Cortex module, so no externally importable API is
  broken.

## [0.4.1] - 2026-08-27

### Changed

- Synchronized the Cortex release version to `0.4.1` alongside the umbrella
  release.

## [0.4.0] - 2026-08-27

### Changed

- Synchronized the Cortex release version to `0.4.0` alongside Collector-managed
  named database connections and LQL query APIs.

## [0.3.4] - 2026-08-26

### Changed

- Updated the Cortex release version and credential examples to the `lz_`
  prefix.

## [0.2.6] - 2026-05-30

### Security
- Enable auth and rate limiting by default in K8s manifests
- Require secret-backed credentials for database connections
- SSL mode defaults to "require" for PostgreSQL
- FFI null pointer checks in cortex-match crate
- Tighten Helm NetworkPolicy defaults

### Fixed
- Bump version to 0.2.6

## [0.2.5] - 2026-05-28

### Fixed
- Security fixes for DuckDB connection pool safety, key cache invalidation
- Version loaded from YAML metadata instead of hardcoded constants
- Bump version to 0.2.5

## [0.2.4] - 2026-05-28

### Fixed
- Version bumped to 0.2.4

## [0.0.2] - 2026-05-20

### Added
- Initial release
- Core event lifecycle: StartEvent -> Enrich -> Finish -> Emit
- Logger with async/sync delivery
- HTTPBatchSink with gzip compression and retry
- StdoutSink, StderrSink, MemorySink, NoopSink
- 14-key safety-net redactor
- Full sampler suite (random, errors, status codes, routes, etc.)
- DefaultSchema and FlatSchema
- Spec contract from spec
- Express middleware
- Node.js http middleware
- AsyncLocalStorage context propagation
- UUIDv7 event IDs
