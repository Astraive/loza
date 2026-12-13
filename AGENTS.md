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

## Go SDK (`sdks/go`)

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

## Python Static Analysis & Quality Gates

Both `sdks/py` and `clients/python` enforce strict `ruff` and `mypy` checks in `.github/workflows/sdks-py.yml`. Run the exact CI commands locally before opening or updating a pull request.

### Python SDK (`sdks/py`)

Install the package and pinned dev tools:

```bash
cd sdks/py
pip install -e .
pip install -r requirements-dev.txt
```

Run lint, format check, type check, and tests:

```bash
cd sdks/py
ruff check src/loza/ tests/
ruff format --check src/loza/ tests/
mypy src/loza
python -m pytest --ignore=tests/test_e2e_live.py -v
python run_coverage.py
```

Run the Python conformance suite from `spec/`:

```bash
cd spec
python conformance/runner.py --sdk python --group all
```

### Python LQL Client (`clients/python`)

Install the package and pinned dev tools:

```bash
cd clients/python
pip install -e .
pip install pytest coverage ruff==0.17.6 mypy==2.4.1
```

Run lint, format check, type check, and tests:

```bash
cd clients/python
ruff check lql_client/ tests/
ruff format --check lql_client/ tests/
mypy lql_client/
python -m pytest -q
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

Verify that all GitHub Actions workflows pin external actions to 40-character commit SHAs and declare read-only top-level permissions (matches `.github/workflows/workflow-security.yml`):

```bash
python scripts/test_check_workflow_security.py -v
python scripts/check-workflow-security.py
```
