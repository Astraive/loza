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

| Package | Compatibility |
|---|---|
| Go SDK 0.4.1 (`sdks/go`) | supports ingest API v1 and stable-v1 SDK parity |
| Python SDK 0.4.1 (`sdks/py`) | supports ingest API v1 and stable-v1 SDK parity |
| Rust SDK 0.4.1 (`sdks/rs`) | supports ingest API v1 and stable-v1 SDK parity |
| JavaScript SDK 0.4.1 (`sdks/js`) | supports ingest API v1 and stable-v1 SDK parity |
| Collector 0.4.1 (`collector/`) | accepts ingest API v1 |
| CLI 0.4.1 (`cli/`) | operates collector/cortex API v1 surfaces |
| Cortex 0.4.1 (`cortex/`) | accepts cortex API v1 surfaces |

Current required SDKs are Go, Python, Rust, and JavaScript.

Future SDKs such as Java/Kotlin and .NET are outside the v1 stable parity
gate until repositories and conformance tests exist for them.
