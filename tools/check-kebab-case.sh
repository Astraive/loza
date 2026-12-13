#!/usr/bin/env bash
# check-kebab-case.sh -- Check that doc filenames use kebab-case.
# Exempts: CHANGELOG.md, README.md, RELEASE.md, LICENSE
# Reports violations and exits non-zero if any are found.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

VIOLATIONS=0

# Exempt filenames (case-insensitive check)
is_exempt() {
    local basename="$1"
    case "${basename}" in
        AGENTS.md|CHANGELOG.md|README.md|RELEASE.md|LICENSE|LICENSE.md) return 0 ;;
        *) return 1 ;;
    esac
}

# Pre-existing legacy markdown files that predate CI kebab-case enforcement.
# Do not add new entries here; all new markdown files must use kebab-case.
is_legacy_grandfathered() {
    local relpath="$1"
    case "${relpath}" in
        cortex/SECURITY.md|\
        docs/DSN.md|\
        docs/RELEASE_GUIDE.md|\
        docs/RELEASE_SETUP.md|\
        docs/api-security-v0.2.4.md|\
        docs/audit-v0.2.4-variable-manager-report.md|\
        docs/code-review-final-v0.2.4.md|\
        sdks/py/docs/INTEGRATIONS.md|\
        sdks/py/docs/MIDDLEWARE.md|\
        sdks/py/docs/SDK.md|\
        sdks/py/docs/SECURITY.md|\
        sdks/py/docs/TESTING.md|\
        sdks/rs/docs/SDK.md|\
        spec/DEPLOYMENT.md|\
        spec/MIGRATION_GUIDE.md|\
        spec/RELEASE_PROCESS.md|\
        spec/docs/BACKPRESSURE.md|\
        spec/docs/CANONICAL_DUPLICATE_POLICY.md|\
        spec/docs/COLLECTOR_CLUSTERING.md|\
        spec/docs/CONFIG_REGISTRY.md|\
        spec/docs/DELIVERY_SEMANTICS.md|\
        spec/docs/DUPLICATE_FIELDS.md|\
        spec/docs/EVENT_MODEL.md|\
        spec/docs/EVENT_STATE_MACHINE.md|\
        spec/docs/FIELD_NAMING.md|\
        spec/docs/IDENTITY_MODEL.md|\
        spec/docs/INGEST_API.md|\
        spec/docs/LIMITS_AND_CARDINALITY.md|\
        spec/docs/MIGRATION_RETENTION.md|\
        spec/docs/MVP_CUT.md|\
        spec/docs/PRIVACY_COMPLIANCE.md|\
        spec/docs/RAW_PRESERVATION.md|\
        spec/docs/REDACTION_CONTRACT.md|\
        spec/docs/RELEASE_COMPATIBILITY.md|\
        spec/docs/SCHEMA_EVOLUTION_POLICY.md|\
        spec/docs/SCHEMA_VERSIONING.md|\
        spec/docs/SDK_COMPLETION_MATRIX.md|\
        spec/docs/SDK_CONFORMANCE_CONTRACT.md|\
        spec/docs/SDK_CONFORMANCE_TEST_SUITE.md|\
        spec/docs/SDK_RELEASE_CHECKLIST.md|\
        spec/docs/SINK_CONFORMANCE.md)
            return 0
            ;;
        *) return 1 ;;
    esac
}

# Check if filename is valid kebab-case: lowercase letters, digits, hyphens only
is_kebab_case() {
    local basename="$1"
    # Must match: lowercase letter or digit, followed by lowercase letters, digits, or hyphens, ending with .md
    if [[ "$basename" =~ ^[a-z][a-z0-9-]*\.md$ ]]; then
        return 0
    fi
    return 1
}

while IFS= read -r md_file; do
    filename="$(basename "$md_file")"
    relpath="${md_file#${REPO_ROOT}/}"

    # Skip exempt files
    if is_exempt "$filename"; then
        continue
    fi

    # Skip files in node_modules, .git, vendor
    if [[ "$md_file" =~ /node_modules/ ]] || [[ "$md_file" =~ /\.git/ ]] || [[ "$md_file" =~ /vendor/ ]]; then
        continue
    fi

    if is_legacy_grandfathered "$relpath"; then
        continue
    fi

    if ! is_kebab_case "$filename"; then
        echo "VIOLATION: ${relpath} (expected kebab-case: lowercase with hyphens)"
        VIOLATIONS=$((VIOLATIONS + 1))
    fi
done < <(find "$REPO_ROOT" -name '*.md' -not -path '*/node_modules/*' -not -path '*/.git/*' -not -path '*/vendor/*' 2>/dev/null)

echo ""
if [ "$VIOLATIONS" -gt 0 ]; then
    echo "VIOLATIONS: $VIOLATIONS file(s) not using kebab-case"
    exit 1
else
    echo "OK: All markdown filenames are kebab-case"
    exit 0
fi
