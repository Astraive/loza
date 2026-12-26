#!/usr/bin/env bash
# run-collector.sh -- Run all collector benchmark suites and enforce budgets.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
RESULTS_DIR="$SCRIPT_DIR/results"
BUDGET_FILE="$SCRIPT_DIR/budgets.json"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$RESULTS_DIR"

source "$SCRIPT_DIR/lib/json-reporter.sh"
BENCH_FAILED=0

if ! command -v go &>/dev/null; then
    echo "ERROR: go is required for collector benchmarks"
    exit 1
fi

run_suite() {
    local suite="$1"
    local pkg="$2"
    shift 2
    local out="$RESULTS_DIR/${suite}-${TIMESTAMP}.json"

    echo "--- ${suite} ---"
    if go test "$pkg" -run='^$' "$@" -benchmem -count=1 -json 2>/dev/null | \
        python3 "$SCRIPT_DIR/lib/parse-go-json.py" "$suite" collector "$TIMESTAMP" --budget "$BUDGET_FILE" \
        > "$out"; then
        echo "  PASS: ${suite}"
    else
        echo "  FAIL: ${suite}"
        BENCH_FAILED=1
    fi
}

cd "$REPO_ROOT/collector"

echo "=== Collector Benchmarks ==="

run_suite "collector-bench"      "./bench/"                            -bench=. -benchtime=100ms
run_suite "collector-ingest"     "./internal/ingest"                   -bench=. -benchtime=100ms
run_suite "collector-processing" "./internal/processing"               -bench=. -benchtime=100ms
run_suite "collector-eventbus"   "./internal/eventbus"                 -bench=. -benchtime=100ms
run_suite "collector-duckdb"     "./internal/sinks/duckdb"             -bench=. -benchtime=50ms
run_suite "collector-projection" "./internal/sinks/internal/projection" -bench=. -benchtime=100ms
run_suite "collector-otlpconv"   "./internal/otlpconv"                 -bench=. -benchtime=100ms
run_suite "collector-load"       "./cmd/loza-collector"                -bench=. -benchtime=200ms

cd "$REPO_ROOT"
echo ""
echo "Results saved to: $RESULTS_DIR/"
exit "$BENCH_FAILED"
