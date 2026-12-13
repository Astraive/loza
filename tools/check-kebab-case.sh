#!/usr/bin/env bash
# check-kebab-case.sh -- Check that doc filenames use kebab-case.
# Exempts: CHANGELOG.md, README.md, RELEASE.md, LICENSE
# Reports violations and exits non-zero if any are found.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

VIOLATIONS=0

# Exempt standard repository filenames
is_exempt_basename() {
    local basename="$1"
    case "${basename}" in
        AGENTS.md|CHANGELOG.md|README.md|RELEASE.md|LICENSE|LICENSE.md|SECURITY.md) return 0 ;;
        *) return 1 ;;
    esac
}

# Exempt established legacy specification, SDK, and guide files that external
# links or conformance contracts reference, plus versioned historical reports.
# Any new non-kebab-case filename must fail this check.
is_exempt_path() {
    local rel_path="$1"

    # Versioned historical reports in docs/ (e.g. docs/api-security-v0.2.4.md)
    if [[ "$rel_path" =~ ^docs/[a-z][a-z0-9-]*-v[0-9]+\.[0-9]+\.[0-9]+(-[a-z0-9-]+)*\.md$ ]]; then
        return 0
    fi

    case "${rel_path}" in
        # Established uppercase specification files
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
        # Established uppercase SDK docs
        sdks/py/docs/INTEGRATIONS.md|\
        sdks/py/docs/MIDDLEWARE.md|\
        sdks/py/docs/SDK.md|\
        sdks/py/docs/TESTING.md|\
        sdks/rs/docs/SDK.md)
            return 0
            ;;
        # Established uppercase top-level docs
        docs/DSN.md|\
        docs/RELEASE_GUIDE.md|\
        docs/RELEASE_SETUP.md)
            return 0
            ;;
        *)
            return 1
            ;;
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
    rel_path="${md_file#${REPO_ROOT}/}"

    # Skip exempt files
    if is_exempt_basename "$filename" || is_exempt_path "$rel_path"; then
        continue
    fi

    # Skip files in node_modules, .git, vendor
    if [[ "$md_file" =~ /node_modules/ ]] || [[ "$md_file" =~ /\.git/ ]] || [[ "$md_file" =~ /vendor/ ]]; then
        continue
    fi

    if ! is_kebab_case "$filename"; then
        echo "VIOLATION: ${rel_path} (expected kebab-case: lowercase with hyphens)"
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
