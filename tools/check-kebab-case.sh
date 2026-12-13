#!/usr/bin/env bash
# check-kebab-case.sh -- Check that doc filenames use kebab-case.
# Exempts: AGENTS.md, CHANGELOG.md, README.md, RELEASE.md, LICENSE
# Legacy paths listed in tools/kebab-case-legacy-allowlist.txt are skipped
# until migrated; stale entries in the allowlist fail the check.
# Reports violations and exits non-zero if any are found.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ALLOWLIST_FILE="$SCRIPT_DIR/kebab-case-legacy-allowlist.txt"

VIOLATIONS=0
STALE=0
ALLOWLIST_PATHS=()

if [ -f "$ALLOWLIST_FILE" ]; then
    while IFS= read -r entry || [ -n "$entry" ]; do
        entry="${entry%$'\r'}"
        # Skip blank lines and comments
        if [ -z "$entry" ] || [[ "$entry" == \#* ]]; then
            continue
        fi
        ALLOWLIST_PATHS+=("$entry")
        if [ ! -e "$REPO_ROOT/$entry" ]; then
            echo "STALE ALLOWLIST: $entry (file no longer exists; remove from tools/kebab-case-legacy-allowlist.txt)"
            STALE=$((STALE + 1))
        fi
    done < "$ALLOWLIST_FILE"
fi

# Exempt standard repository filenames
is_exempt_basename() {
    local basename="$1"
    case "${basename}" in
        AGENTS.md|CHANGELOG.md|README.md|RELEASE.md|LICENSE|LICENSE.md|SECURITY.md) return 0 ;;
        *) return 1 ;;
    esac
}

# Exempt versioned historical reports in docs/ (e.g. docs/api-security-v0.2.4.md)
is_exempt_path() {
    local rel_path="$1"
    if [[ "$rel_path" =~ ^docs/[a-z][a-z0-9-]*-v[0-9]+\.[0-9]+\.[0-9]+(-[a-z0-9-]+)*\.md$ ]]; then
        return 0
    fi
    return 1
}

is_allowlisted() {
    local rel_path="$1"
    local entry
    for entry in "${ALLOWLIST_PATHS[@]+"${ALLOWLIST_PATHS[@]}"}"; do
        if [ "$entry" = "$rel_path" ]; then
            return 0
        fi
    done
    return 1
}

# Check if filename is valid kebab-case: lowercase letters, digits, hyphens only
is_kebab_case() {
    local basename="$1"
    # Must match: lowercase letter, followed by lowercase letters, digits, or hyphens, ending with .md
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

    # Skip frozen legacy allowlisted paths
    if is_allowlisted "$rel_path"; then
        continue
    fi

    if ! is_kebab_case "$filename"; then
        echo "VIOLATION: $rel_path (expected kebab-case: lowercase with hyphens)"
        VIOLATIONS=$((VIOLATIONS + 1))
    fi
done < <(find "$REPO_ROOT" -name '*.md' -not -path '*/node_modules/*' -not -path '*/.git/*' -not -path '*/vendor/*' 2>/dev/null)

echo ""
if [ "$VIOLATIONS" -gt 0 ] || [ "$STALE" -gt 0 ]; then
    if [ "$VIOLATIONS" -gt 0 ]; then
        echo "VIOLATIONS: $VIOLATIONS file(s) not using kebab-case"
    fi
    if [ "$STALE" -gt 0 ]; then
        echo "STALE ALLOWLIST: $STALE allowlisted file(s) no longer exist"
    fi
    exit 1
else
    echo "OK: All markdown filenames are kebab-case"
    exit 0
fi
