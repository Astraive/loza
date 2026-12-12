# Repository Agent & Contributor Guidelines

This document lists the canonical local verification commands for Go modules and GitHub Actions workflows in this repository so local development, coding agents, and CI run the same checks.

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

## Additional Module & Workflow Checks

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
- **Workflow security check** (enforces 40-character SHA-pinned GitHub Actions and read-only top-level `permissions:`):
  ```bash
  python scripts/check-workflow-security.py
  ```
