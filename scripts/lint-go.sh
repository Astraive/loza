#!/usr/bin/env bash
# lint-go.sh -- Run `go vet ./...` and `golangci-lint` across every Go module in go.work.
# Used by `make lint-go` and by `.github/workflows/go-lint.yml`.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CONFIG_FILE="$REPO_ROOT/.golangci.yml"
GO_WORK_FILE="$REPO_ROOT/go.work"

cd "$REPO_ROOT"

echo "=== Go Static Analysis Check (go vet + golangci-lint) ==="

if ! command -v go >/dev/null 2>&1; then
    echo "FAIL: go is not available on PATH." >&2
    exit 1
fi

GOLANGCI_LINT=""
if command -v golangci-lint >/dev/null 2>&1; then
    GOLANGCI_LINT="$(command -v golangci-lint)"
else
    GOPATH_BIN="$(go env GOPATH)/bin/golangci-lint"
    if [ -x "$GOPATH_BIN" ]; then
        GOLANGCI_LINT="$GOPATH_BIN"
    fi
fi

if [ -z "$GOLANGCI_LINT" ]; then
    echo "FAIL: golangci-lint is not available on PATH or in \$(go env GOPATH)/bin." >&2
    echo "Install it with: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0" >&2
    exit 1
fi

if [ ! -f "$GO_WORK_FILE" ]; then
    echo "FAIL: go.work not found at $GO_WORK_FILE." >&2
    exit 1
fi

if [ ! -f "$CONFIG_FILE" ]; then
    echo "FAIL: .golangci.yml not found at $CONFIG_FILE." >&2
    exit 1
fi

# Parse module paths from `use (...)` blocks and single-line `use <path>` directives in go.work.
mapfile -t MODULES < <(awk '
    /^[[:space:]]*\/\// { next }
    {
        sub(/\/\/.*/, "")
    }
    /^[[:space:]]*use[[:space:]]*\(/ {
        in_use = 1
        next
    }
    in_use && /^[[:space:]]*\)/ {
        in_use = 0
        next
    }
    in_use {
        gsub(/^[[:space:]]+|[[:space:]]+$/, "")
        gsub(/^"|"$/, "")
        if ($0 != "") print $0
        next
    }
    /^[[:space:]]*use[[:space:]]+/ {
        sub(/^[[:space:]]*use[[:space:]]+/, "")
        gsub(/^[[:space:]]+|[[:space:]]+$/, "")
        gsub(/^"|"$/, "")
        if ($0 != "") print $0
    }
' "$GO_WORK_FILE")

if [ "${#MODULES[@]}" -eq 0 ]; then
    echo "FAIL: no Go modules found in $GO_WORK_FILE." >&2
    exit 1
fi

FAILED_MODULES=()

for mod in "${MODULES[@]}"; do
    mod_dir="$REPO_ROOT/$mod"
    if [ ! -d "$mod_dir" ]; then
        echo "FAIL: module directory does not exist: $mod" >&2
        FAILED_MODULES+=("$mod (missing directory)")
        continue
    fi

    echo "--- Checking module: $mod ---"
    mod_failed=0

    if ! (cd "$mod_dir" && go vet ./...); then
        echo "FAIL: go vet failed in $mod" >&2
        FAILED_MODULES+=("$mod (go vet)")
        mod_failed=1
    fi

    if ! (cd "$mod_dir" && "$GOLANGCI_LINT" run --config "$CONFIG_FILE" ./...); then
        echo "FAIL: golangci-lint failed in $mod" >&2
        FAILED_MODULES+=("$mod (golangci-lint)")
        mod_failed=1
    fi

    if [ "$mod_failed" -eq 0 ]; then
        echo "OK: $mod"
    fi
done

if [ "${#FAILED_MODULES[@]}" -gt 0 ]; then
    echo "" >&2
    echo "=== Go Static Analysis FAILED ===" >&2
    echo "Failing modules:" >&2
    for entry in "${FAILED_MODULES[@]}"; do
        echo "  - $entry" >&2
    done
    exit 1
fi

echo "OK: all ${#MODULES[@]} Go modules passed go vet and golangci-lint."
