# Repository Agent & Developer Testing Guide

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

## Protobuf Tooling and Code Generation

Use the pinned `Makefile` targets instead of downloading `protoc` manually:

```bash
# Install pinned protoc (verified via SHA-256 into GOPATH without sudo) and Go protoc plugins
make proto-tools

# Regenerate Go protobuf code under gen/go/loza/core
make proto

# Verify committed protobuf outputs match proto sources
make check-proto

# Full bootstrap (regenerate protobufs and verify gen/go builds)
make bootstrap
```

## Rust SDK (`sdks/rs`)

Runs all library, integration, and example test targets automatically (matches `.github/workflows/sdks-rs.yml`):

```bash
cd sdks/rs
cargo test --all-features --all-targets
```

- All 50 test files in `sdks/rs/tests/` are discovered automatically.
- The 10 live collector tests in `sdks/rs/tests/collector_e2e.rs` are marked with `#[ignore]` and skipped by default unless explicitly invoked with `-- --ignored` and the required collector environment variables (`LOZA_TEST_COLLECTOR_URL`, `LOZA_API_KEY`).

## Spec Python Unit Tests (`spec/tests`)

Runs all Python unit tests under `spec/tests/` automatically (matches the `spec-unit-tests` job in `.github/workflows/spec-ci.yml`):

```bash
python -m pip install pytest jsonschema
cd spec
python -m pytest -q tests
```

## Repository Scripts (`scripts`)

Runs all Python tests under `scripts/` automatically, including `scripts/test_ci_wrappers.py` and `scripts/tests/test_bump_version_lockfile.py` (matches `.github/workflows/scripts-ci.yml`):

```bash
python -m pip install pytest pyyaml
python -m pytest -q scripts/
```

## Workflow Security Guardrail

Verify that all GitHub Actions workflows pin external actions to 40-character commit SHAs, declare read-only top-level permissions, and verify downloaded archives with `sha256sum -c` or `shasum -a 256 -c` before extracting them (matches `.github/workflows/workflow-security.yml`):

```bash
python3 scripts/test_check_workflow_security.py -v
python3 scripts/check-workflow-security.py
```
