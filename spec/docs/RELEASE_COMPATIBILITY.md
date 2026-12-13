# Release And Compatibility Ownership

Release tasks:

- Go module tags.
- Python PyPI publishing.
- Rust crates.io publishing.
- CLI binary releases.
- Docker images.
- GitHub release notes.
- Changelog generation.
- Version compatibility matrix.

Compatibility matrix:

<!-- BEGIN:COMPATIBILITY_MATRIX -->
| Component | Repository | Version | Compatibility |
|---|---|---|---|
| Loza Umbrella (`loza.yaml`, Collector, CLI, Cortex, SDKs) | `Astraive/loza` | `0.4.1` | Event schema `v1`, ingest API `v1`, LQL protocol `1` |
| LQL Compiler & Client (`lql.yaml`) | `Astraive/lql` | `0.5.1` | LQL protocol `1`, language `0.1`, event schema `v1` |
| Lozana Dashboard (`lozana.yaml`) | `Astraive/lozana` | `0.3.1` | Collector HTTP/LQL API `v1`, LQL `0.5.1` |

Supported cross-repository release combinations (source of truth: `spec/compatibility-matrix.json`):

| Loza | LQL | Lozana | Event Schema | LQL Protocol | LQL Language | Status |
|---|---|---|---|---|---|---|
| `0.4.1` | `0.5.1` | `0.3.1` | `v1` | `1` | `0.1` | Active |
<!-- END:COMPATIBILITY_MATRIX -->

Current required SDKs are Go (`sdks/go`), Python (`sdks/py`), Rust (`sdks/rs`), and JavaScript (`sdks/js`), all released with the `loza` `0.4.1` umbrella line and validated against ingest API `v1`.

Future SDKs such as Java/Kotlin and .NET are outside the `v1` stable parity
gate until repositories and conformance tests exist for them.
