#!/usr/bin/env bash
# json-reporter.sh -- Shell functions for JSON benchmark output.
# Source this file from benchmark runner scripts.

# Global state for benchmark suite
_BENCH_SUITE=""
_BENCH_COMPONENT=""
_BENCH_RESULTS="[]"
_BENCH_START_TIME=""

# bench_begin <suite> <component>
# Start a new benchmark suite.
bench_begin() {
    _BENCH_SUITE="$1"
    _BENCH_COMPONENT="$2"
    _BENCH_RESULTS="[]"
    _BENCH_START_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}

# bench_result <name> <iterations> <ns_per_op> <pass> [bytes_per_op] [allocs_per_op]
# Add a single benchmark result to the current suite.
bench_result() {
    local name="$1"
    local iterations="$2"
    local ns_per_op="$3"
    local pass="$4"
    local bytes_per_op="${5:-0}"
    local allocs_per_op="${6:-0}"

    local entry updated
    if ! entry=$(python3 -c '
import json
import sys

def reject_non_json_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")

print(json.dumps({
    "name": sys.argv[1],
    "iterations": json.loads(sys.argv[2], parse_constant=reject_non_json_constant),
    "ns_per_op": json.loads(sys.argv[3], parse_constant=reject_non_json_constant),
    "bytes_per_op": json.loads(sys.argv[5], parse_constant=reject_non_json_constant),
    "allocs_per_op": json.loads(sys.argv[6], parse_constant=reject_non_json_constant),
    "pass": sys.argv[4] in ("true", "1"),
}, allow_nan=False))
' "$name" "$iterations" "$ns_per_op" "$pass" "$bytes_per_op" "$allocs_per_op"); then
        return 1
    fi

    if ! updated=$(python3 -c '
import json
import sys

def reject_non_json_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")

results = json.loads(sys.argv[1], parse_constant=reject_non_json_constant)
results.append(json.loads(sys.argv[2], parse_constant=reject_non_json_constant))
print(json.dumps(results, allow_nan=False))
' "$_BENCH_RESULTS" "$entry"); then
        return 1
    fi

    _BENCH_RESULTS="$updated"
}

# bench_end
# Finalize the suite. Prints the JSON to stdout.
bench_end() {
    python3 -c '
import json
import sys

def reject_non_json_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")

suite, component, timestamp, raw_results = sys.argv[1:5]
results = json.loads(raw_results, parse_constant=reject_non_json_constant)
total = len(results)
passed = sum(1 for result in results if result.get("pass"))
failed = total - passed
print(json.dumps({
    "suite": suite,
    "component": component,
    "timestamp": timestamp,
    "results": results,
    "summary": {"total": total, "passed": passed, "failed": failed},
}, indent=2, allow_nan=False))
' "$_BENCH_SUITE" "$_BENCH_COMPONENT" "$_BENCH_START_TIME" "$_BENCH_RESULTS"
}

# bench_write_json <file>
# Finalize the suite and write JSON to the given file.
bench_write_json() {
    local file="$1"
    bench_end > "$file"
}
