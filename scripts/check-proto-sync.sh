#!/usr/bin/env bash
# Verify committed protobuf Go files match the proto sources.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PROTO_SRC="$REPO_ROOT/proto/loza/core"
GEN_DIR="$REPO_ROOT/gen/go/loza/core"
EXPECTED_PROTOS=(event.proto ingest.proto collector.proto cortex.proto)
EXPECTED_GEN=(
    event.pb.go ingest.pb.go collector.pb.go cortex.pb.go
    ingest_grpc.pb.go collector_grpc.pb.go cortex_grpc.pb.go
)

for proto in "${EXPECTED_PROTOS[@]}"; do
    if [ ! -f "$PROTO_SRC/$proto" ]; then
        echo "ERROR: missing proto source: $PROTO_SRC/$proto" >&2
        exit 1
    fi
done

for gen in "${EXPECTED_GEN[@]}"; do
    if ! git -C "$REPO_ROOT" ls-files --error-unmatch "gen/go/loza/core/$gen" >/dev/null 2>&1; then
        echo "ERROR: generated output is not committed: gen/go/loza/core/$gen" >&2
        exit 1
    fi
    if [ ! -f "$GEN_DIR/$gen" ]; then
        echo "ERROR: missing committed generated file: $GEN_DIR/$gen" >&2
        exit 1
    fi
done

BACKUP_DIR="$(mktemp -d)"
BACKUP_SUCCEEDED=()
restore_generated() {
    local original_status=$? i gen restore_status=0
    trap - EXIT
    for i in "${!EXPECTED_GEN[@]}"; do
        gen="${EXPECTED_GEN[$i]}"
        if [ "${BACKUP_SUCCEEDED[$i]-}" = yes ]; then
            cp -p "$BACKUP_DIR/$gen" "$GEN_DIR/$gen" || restore_status=1
        fi
    done
    if [ "$restore_status" -eq 0 ]; then
        rm -rf "$BACKUP_DIR" || restore_status=1
    fi
    if [ "$restore_status" -ne 0 ]; then
        echo "ERROR: failed to restore generated files; backups retained at $BACKUP_DIR" >&2
        exit 1
    fi
    exit "$original_status"
}
trap restore_generated EXIT

for i in "${!EXPECTED_GEN[@]}"; do
    gen="${EXPECTED_GEN[$i]}"
    cp -p "$GEN_DIR/$gen" "$BACKUP_DIR/$gen"
    BACKUP_SUCCEEDED[$i]=yes
done

echo "Regenerating protobuf code and checking committed outputs..."
make -C "$REPO_ROOT" proto

failed=0
for gen in "${EXPECTED_GEN[@]}"; do
    if [ ! -f "$GEN_DIR/$gen" ]; then
        echo "ERROR: generation did not produce $gen" >&2
        failed=1
        continue
    fi
    # The compiler-version comment is metadata; compare the generated code itself.
    sed '/^\/\/.*[[:space:]]protoc[[:space:]].*v[0-9]/d' "$BACKUP_DIR/$gen" > "$BACKUP_DIR/old.norm"
    sed '/^\/\/.*[[:space:]]protoc[[:space:]].*v[0-9]/d' "$GEN_DIR/$gen" > "$BACKUP_DIR/new.norm"
    if ! cmp -s "$BACKUP_DIR/old.norm" "$BACKUP_DIR/new.norm"; then
        echo "ERROR: $gen is out of date; run 'make proto' and commit the result." >&2
        failed=1
    fi
done

if [ "$failed" -ne 0 ]; then
    exit 1
fi

echo "All committed protobuf files match their sources."
