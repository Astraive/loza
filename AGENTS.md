# Repository Agent & Developer Testing Guide

Use the commands below to run the same automated test suites locally that GitHub Actions enforces on pull requests and `main` pushes.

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

## Local Documentation Checks

When adding or editing Markdown documentation or docs tooling, run these checks locally before opening a pull request (matches `.github/workflows/docs-ci.yml`):

```bash
# Run markdown link validation and kebab-case filename checks
bash scripts/lint-docs.sh

# Run unit tests for the docs lint scripts
python3 -m unittest tools/test_check_doc_links.py

# Check documentation version claims and historical banners
python3 scripts/check_docs_versions.py
```

### Markdown Filename Convention

- All new `.md` files must use `kebab-case` (lowercase letters, digits, and hyphens, e.g. `my-new-doc.md`).
- Standard top-level files (`AGENTS.md`, `CHANGELOG.md`, `README.md`, `RELEASE.md`, `LICENSE`, `LICENSE.md`) are exempt.
- Existing pre-existing non-kebab-case paths are tracked in the frozen allowlist at `tools/kebab-case-legacy-allowlist.txt`.
  - Do **not** add new paths to `tools/kebab-case-legacy-allowlist.txt`.
  - If you rename or remove an allowlisted file, remove its entry from `tools/kebab-case-legacy-allowlist.txt` (stale entries fail CI).
