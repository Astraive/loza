#!/usr/bin/env bash
# Regression checks for committed protobuf outputs and reproducible bootstrap.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

GEN_DIR="$REPO_ROOT/gen/go/loza/core"
EXPECTED_GEN=(
    event.pb.go ingest.pb.go collector.pb.go cortex.pb.go
    ingest_grpc.pb.go collector_grpc.pb.go cortex_grpc.pb.go
)
BACKUP_DIR="$(mktemp -d)"
MISSING_FILE=""
RESTORE_MODE=""
restore_outputs() {
    local restore_failed=0
    if [ "$RESTORE_MODE" = "preserve" ]; then
        return 1
    elif [ "$RESTORE_MODE" = "single" ] && [ -n "$MISSING_FILE" ] && [ -f "$BACKUP_DIR/$MISSING_FILE" ]; then
        cp -p "$BACKUP_DIR/$MISSING_FILE" "$GEN_DIR/$MISSING_FILE" || restore_failed=1
    elif [ "$RESTORE_MODE" = "all" ]; then
        for gen in "${EXPECTED_GEN[@]}"; do
            cp -p "$BACKUP_DIR/$gen" "$GEN_DIR/$gen" || restore_failed=1
        done
    fi
    if [ "$restore_failed" -ne 0 ]; then
        echo "FAIL: could not restore generated protobuf outputs; backup retained at $BACKUP_DIR" >&2
        return 1
    fi
    rm -rf "$BACKUP_DIR" || return 1
    RESTORE_MODE=""
    return 0
}
on_exit() {
    local status=$?
    trap - EXIT
    if [ "$RESTORE_MODE" = "preserve" ]; then
        echo "FAIL: partial generated protobuf snapshot retained at $BACKUP_DIR" >&2
        status=1
    else
        restore_outputs || status=1
    fi
    exit "$status"
}
trap on_exit EXIT

# Check every involved shell script before executing any generation.
for script in scripts/bootstrap.sh scripts/check-proto-sync.sh scripts/test-bootstrap.sh; do
    bash -n "$script" || fail "$script has invalid shell syntax"
done

# Duplicate Make targets silently replace recipes; reject that regression.
for target in bootstrap proto-tools proto check-proto; do
    count=$(awk -F: -v target="$target" '$1 == target { count++ } END { print count + 0 }' Makefile)
    [ "$count" -eq 1 ] || fail "Makefile must define '$target' exactly once (found $count)"
done
grep -Eq '^proto:[[:space:]]*proto-tools([[:space:]]|$)' Makefile ||
    fail "'make proto' does not install its pinned tools"

# All seven expected generated outputs are present and committed.
for gen in "${EXPECTED_GEN[@]}"; do
    [ -f "$GEN_DIR/$gen" ] || fail "missing generated file: $gen"
    git ls-files --error-unmatch "gen/go/loza/core/$gen" >/dev/null ||
        fail "generated protobuf file is not tracked: $gen"
done

# Keep contributor instructions aligned with the committed-output policy.
grep -q 'make bootstrap' README.md || fail "README.md does not document 'make bootstrap'"
grep -q 'make bootstrap' docs/contributing.md || fail "docs/contributing.md does not document 'make bootstrap'"
grep -q 'make bootstrap' docs/getting-started.md || fail "docs/getting-started.md does not document 'make bootstrap'"

# A missing committed output must fail before generation can silently repair it.
MISSING_FILE="${EXPECTED_GEN[0]}"
RESTORE_MODE="single"
mv "$GEN_DIR/$MISSING_FILE" "$BACKUP_DIR/$MISSING_FILE" ||
    fail "could not temporarily remove $MISSING_FILE"
if bash scripts/check-proto-sync.sh >/dev/null 2>&1; then
    fail "check-proto-sync.sh succeeds when a committed output is missing"
fi
mv "$BACKUP_DIR/$MISSING_FILE" "$GEN_DIR/$MISSING_FILE" ||
    fail "could not restore $MISSING_FILE"
MISSING_FILE=""
RESTORE_MODE=""

# A completely clean generated-output directory must bootstrap from source.
RESTORE_MODE="preserve"
for gen in "${EXPECTED_GEN[@]}"; do
    cp -p "$GEN_DIR/$gen" "$BACKUP_DIR/$gen" ||
        fail "could not back up $gen"
done
RESTORE_MODE="all"
rm -f "${EXPECTED_GEN[@]/#/$GEN_DIR/}" ||
    fail "could not remove committed protobuf outputs"
make bootstrap >/dev/null || fail "make bootstrap failed with no generated outputs"
bash scripts/check-proto-sync.sh >/dev/null ||
    fail "check-proto-sync.sh failed with no generated outputs"
for gen in "${EXPECTED_GEN[@]}"; do
    [ -f "$GEN_DIR/$gen" ] || fail "bootstrap did not recreate $gen"
done
(cd gen/go && go build ./...) ||
    fail "gen/go does not build after empty-output bootstrap"
for component in collector cortex; do
    build_output=$(cd "$REPO_ROOT/$component" && go build ./... 2>&1) || true
    if echo "$build_output" | grep -q 'no required module provides package github.com/astraive/loza/gen/go/loza/core'; then
        fail "$component cannot resolve the generated protobuf package"
    fi
done

# Restore committed files before continuing the standard bootstrap checks.
restore_outputs
BACKUP_DIR="$(mktemp -d)"
RESTORE_MODE="preserve"
for gen in "${EXPECTED_GEN[@]}"; do
    cp -p "$GEN_DIR/$gen" "$BACKUP_DIR/$gen" ||
        fail "could not back up $gen before bootstrap"
done
RESTORE_MODE="all"
trap on_exit EXIT

# Bootstrap and sync both exercise deterministic regeneration while retaining
# the committed files, and bootstrap also verifies the generated Go module.
make bootstrap >/dev/null || fail "make bootstrap failed"
bash scripts/check-proto-sync.sh >/dev/null || fail "check-proto-sync.sh failed after bootstrap"
(cd gen/go && go build ./...) || fail "gen/go does not build after bootstrap"

for component in collector cortex; do
    build_output=$(cd "$REPO_ROOT/$component" && go build ./... 2>&1) || true
    if echo "$build_output" | grep -q 'no required module provides package github.com/astraive/loza/gen/go/loza/core'; then
        fail "$component cannot resolve the generated protobuf package"
    fi
done

echo "PASS: committed protobuf outputs bootstrap and regenerate deterministically"
