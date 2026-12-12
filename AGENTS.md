# AGENTS.md

Guidelines for developers and coding agents working in this repository.

## Go Formatting and Static Analysis

Before committing or opening a pull request that touches Go code, run the exact
formatting and static analysis checks enforced by CI from the repository root:

```bash
# Verify all Go files are gofmt-clean (matches Go CI workflows)
make fmt-check

# Run `go vet ./...` and `golangci-lint` v2 across every module in go.work
# using the root `.golangci.yml` configuration (matches `.github/workflows/go-lint.yml`)
make lint-go
```

To format Go files in place before re-running `make fmt-check`:

```bash
make fmt
```

### Prerequisites

`make lint-go` executes `bash scripts/lint-go.sh`, which discovers every module
listed in `go.work` and runs both `go vet ./...` and `golangci-lint` v2 with
`.golangci.yml`. If `golangci-lint` is not yet installed locally, install the
version pinned in CI:

```bash
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
```

Do not disable linters, weaken rules in `.golangci.yml`, or mask failures with
`|| true`.

## Workflow Security

Whenever modifying files under `.github/workflows/`, verify pinned action SHAs
and read-only top-level permissions:

```bash
python scripts/check-workflow-security.py
```
