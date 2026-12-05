#!/usr/bin/env bash
# run-sdk.sh -- Run SDK conformance tests for one or all SDKs.
# Usage: ./conformance/run-sdk.sh --sdk all|go|python|rust|javascript|lql
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
RESULTS_DIR="$SCRIPT_DIR/results"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$RESULTS_DIR"
exec 1>&2

SDK="all"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --sdk)
            if [[ $# -lt 2 ]]; then
                echo "ERROR: --sdk requires a value" >&2
                exit 1
            fi
            SDK="$2"
            shift 2
            ;;
        *)
            echo "Unknown arg: $1" >&2
            exit 1
            ;;
    esac
done
case "$SDK" in
    all|go|python|rust|javascript|lql) ;;
    *)
        echo "Unknown SDK: $SDK (valid: all, go, python, rust, javascript, lql)" >&2
        exit 1
        ;;
esac

RUNNER="$REPO_ROOT/spec/conformance/runner.py"
if ! command -v python3 &>/dev/null; then
    echo "ERROR: python3 is required for conformance testing"
    exit 1
fi
if [ ! -f "$RUNNER" ]; then
    echo "ERROR: $RUNNER not found"
    exit 1
fi

echo "=== SDK Conformance ==="
echo "SDK: $SDK"
echo "Timestamp: $TIMESTAMP"
echo ""

if [[ "$SDK" == "all" ]]; then
    OUT="$RESULTS_DIR/sdk-conformance-${TIMESTAMP}.json"
else
    OUT="$RESULTS_DIR/sdk-${SDK}-conformance-${TIMESTAMP}.json"
fi

set +e
python3 "$RUNNER" --sdk "$SDK" --verbose --json > "$OUT"
STATUS=$?
set -e

echo "Results: $OUT"
exit "$STATUS"
