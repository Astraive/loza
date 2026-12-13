# AGENTS.md

This file documents the local lint, formatting, schema, documentation, workflow security guardrails, and automated test suites for the LOZA monorepo so contributors and coding agents can run the exact checks enforced by CI before pushing.

## Pre-commit Hook Setup

Install `pre-commit` once per clone so staged changes are validated automatically on `git commit`:

```bash
make hooks-install
```

Run all configured pre-commit guardrails across the entire repository:

```bash
pre-commit run --all-files
```

Hook definitions live in `.pre-commit-config.yaml` at the repository root.

## Local Check Commands and CI Mapping

| Local Command | What It Checks | Matching CI Workflow |
| --- | --- | --- |
| `make lint-all` | Runs all stack linters and format checks below | All lint/check workflows below |
| `make lint-go` | `bash scripts/fmt-check.sh` and `cd sdks/go && golangci-lint run` (`.golangci.yml`) | `.github/workflows/sdks-go.yml`, `.github/workflows/collector-ci.yml`, `.github/workflows/spec-ci.yml` |
| `make lint-py` | `cd sdks/py && ruff check src/loza/ tests/` and `ruff format --check src/loza/ tests/` (`sdks/py/pyproject.toml`) | `.github/workflows/sdks-py.yml` |
| `make lint-rs` | `cd sdks/rs && cargo fmt --check` and `cargo clippy --all-targets --all-features -- -D warnings` | `.github/workflows/sdks-rs.yml` |
| `make lint-js` | Biome `lint`, Biome `format:check`, and `tsc --noEmit` (`typecheck`) in both `sdks/js` and `clients/javascript` | `.github/workflows/sdks-js.yml` |
| `make lint-proto` (or `make lint`) | `cd proto && buf lint` (`proto/buf.yaml`) and `cd spec && buf lint` (`spec/buf.yaml`) | `.github/workflows/collector-ci.yml`, `.github/workflows/spec-ci.yml` |
| `make lint-docs` | `python3 scripts/check_docs_versions.py` and `bash scripts/lint-docs.sh` (doc links + kebab-case check) | `.github/workflows/docs-ci.yml` |
| `make lint-workflows` | `python3 scripts/check-workflow-security.py` (40-char SHA action pinning + read-only top-level permissions) | `.github/workflows/workflow-security.yml` |
| `make fmt-all` | Auto-formats Go (`gofmt`), Python (`ruff format`), Rust (`cargo fmt`), and TypeScript/JavaScript (`biome format --write`) | — |
| `make fmt` / `make fmt-check` | Formats Go files or checks `gofmt` cleanliness (`scripts/fmt-check.sh`) | `.github/workflows/sdks-go.yml`, `.github/workflows/collector-ci.yml`, `.github/workflows/spec-ci.yml` |
| `make check-proto` | Verifies committed Go protobuf files in `gen/go/loza/core` match regenerated output | `.github/workflows/collector-ci.yml` |

## Required Tool Versions

Install tool versions aligned with CI for deterministic results:

- **pre-commit**: `>=4.0` (`pip install pre-commit`)
- **Go**: `1.26.12` (with `gofmt`)
- **golangci-lint**: `v2.15.0` (`go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0`)
- **Python**: `3.11+`
- **ruff**: `0.17.6` (`pip install ruff==0.17.6`)
- **Rust**: `stable` / `1.100.1` with `rustfmt` and `clippy` components
- **Bun**: `1.4.4` (`sdks/js`), `1.3.14` (`clients/javascript`)
- **Biome**: `2.6.10` (installed via `bun install --frozen-lockfile` in `sdks/js` and `clients/javascript`)
- **Buf CLI**: `1.76.0` (`go install github.com/bufbuild/buf/cmd/buf@v1.76.0`)

## Automated Test Suites

Use the commands below to run the same automated test suites and verification checks locally that GitHub Actions enforces on pull requests and `main` pushes.

## Go Module Unit Tests

Run unit tests from the respective module directory:

- **Collector** (`.github/workflows/collector-ci.yml`):
  ```bash
  cd collector && go test ./...
  ```
- **Cortex** (`.github/workflows/collector-ci.yml`):
  ```bash
  cd cortex && go test ./...
  ```
- **CLI** (`.github/workflows/cli-ci.yml`):
  ```bash
  cd cli && go test ./...
  ```
- **Spec** (`.github/workflows/spec-ci.yml`):
  ```bash
  cd spec && go test ./...
  ```

### Additional Go Module Checks

- **CLI standalone build** (ensures `cli` builds without `go.work`, matching `.github/workflows/cli-ci.yml` and `.github/workflows/publish-cli.yml`):
  ```bash
  cd cli && GOWORK=off go build ./cmd/loza
  ```
- **Cortex integration test compilation check** (integration tests are guarded by `//go:build integration` and excluded from default unit runs):
  ```bash
  cd cortex && go test -tags=integration -run '^$' ./internal/collectorsync
  ```
- **Go formatting check**:
  ```bash
  bash scripts/fmt-check.sh
  ```

### Go SDK (`sdks/go`)

Runs `go build`, `go vet`, and race-enabled `go test` across all six Go SDK modules (matches `.github/workflows/sdks-go.yml`):

```bash
cd sdks/go
for mod in . src/middleware src/integrations bench tests/integration examples/httpbatch-to-collector; do
  (cd "$mod" && go build ./...) || exit 1
done
for mod in . src/middleware src/integrations bench tests/integration examples/httpbatch-to-collector; do
  (cd "$mod" && go vet ./...) || exit 1
done
for mod in . src/middleware src/integrations bench tests/integration examples/httpbatch-to-collector; do
  (cd "$mod" && go test ./... -count=1 -race) || exit 1
done
```

### Rust SDK (`sdks/rs`)

Runs all library, integration, and example test targets automatically (matches `.github/workflows/sdks-rs.yml`):

```bash
cd sdks/rs
cargo test --all-features --all-targets
```

- All 50 test files in `sdks/rs/tests/` are discovered automatically.
- The 10 live collector tests in `sdks/rs/tests/collector_e2e.rs` are marked with `#[ignore]` and skipped by default unless explicitly invoked with `-- --ignored` and the required collector environment variables (`LOZA_TEST_COLLECTOR_URL`, `LOZA_API_KEY`).

### Spec Python Unit Tests (`spec/tests`)

Runs all Python unit tests under `spec/tests/` automatically (matches the `spec-unit-tests` job in `.github/workflows/spec-ci.yml`):

```bash
python -m pip install pytest jsonschema
cd spec
python -m pytest -q tests
```

### Repository Scripts (`scripts`)

Runs all Python tests under `scripts/` automatically, including `scripts/test_ci_wrappers.py` and `scripts/tests/test_bump_version_lockfile.py` (matches `.github/workflows/scripts-ci.yml`):

```bash
python -m pip install pytest pyyaml
python -m pytest -q scripts/
```

## Workflow Security Guardrails

When modifying any file under `.github/workflows/`:

1. Pin every external `uses:` action to a full 40-character commit SHA (`<owner>/<repo>@<40-char-sha> # vX.Y.Z`).
2. Keep top-level `permissions:` read-only (`contents: read`) and scope write permissions only to individual jobs that require them.
3. Verify with `make lint-workflows` or by running the security script and its unit tests (matches `.github/workflows/workflow-security.yml`):

```bash
python scripts/test_check_workflow_security.py -v
python scripts/check-workflow-security.py
```
