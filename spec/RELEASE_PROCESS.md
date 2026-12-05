# Release Process

This document describes releases of the LOZA specification component. Its
product version is separate from the schema, event, and API contract versions.

## Versioning

`spec/loza-spec.yaml` is the source of truth for the specification product
version (currently `0.4.1`). Releases use Semantic Versioning and the matching
component tag format `spec/vX.Y.Z`. The schema, event, and API contracts
currently remain at `v1`; those wire-contract versions do not change for every
product release.

`spec/releases/v1/` is the frozen snapshot of the `v1` wire contract. It is not
a per-product-version archive: do not create a new snapshot for a patch or
minor product release, and do not modify `releases/v1/`. A new incompatible
wire-contract major version requires a separately reviewed snapshot such as
`releases/v2/`, with a README or manifest describing its contents.

## Release Lifecycle

1. Update the product version and changelog.
2. Generate and validate the contracts and conformance fixtures.
3. Review and merge the release changes to `main`.
4. Create and push the `spec/vX.Y.Z` component tag.
5. Verify the tag and published Go module version.

## Pre-Release Checklist

Before proposing a release:

- [ ] Finalize the intended changes under `spec/`.
- [ ] Keep schema, event, and API contract versions unchanged for compatible
  product releases; document any contract change and its migration path.
- [ ] Update `spec/loza-spec.yaml` and `spec/CHANGELOG.md`.
- [ ] Regenerate and validate contracts, mirrors, and conformance fixtures.
- [ ] Leave existing frozen snapshots under `spec/releases/` unchanged.

## Creating a Product Release

### Step 1: Update the Product Version

Update the `version` in `spec/loza-spec.yaml` to the next `X.Y.Z` product
version. Do not edit `spec/codegen/model.py` to bump the product version; the
generator reads it from the manifest. The schema, event, and API contract
versions are defined separately by their schemas.

### Step 2: Update the Changelog

Add a dated version section at the top of `spec/CHANGELOG.md`, following its
Keep a Changelog format. Describe user-visible additions, changes, fixes, and
any compatibility or migration implications. Do not copy old release notes
that do not apply to this release.

### Step 3: Generate and Validate

Run these commands from the repository root:

```bash
python spec/codegen/generate.py
python spec/codegen/generate.py --check
python spec/scripts/check_mirrors.py
python spec/scripts/check_spec_contract.py
python spec/scripts/check_conformance.py
python spec/scripts/check_releases.py
python spec/conformance/runner.py --sdk all --group all
```

Review the generated contract changes along with the source changes. If
conformance dependencies are not installed, install the dependencies used by
the CI workflow before running the conformance checks.

### Step 4: Review Snapshot Changes

Ordinary product releases do not create snapshots. The `releases/v1/` snapshot
is immutable and retained as the frozen `v1` wire-contract archive.

Only a new wire-contract major version needs a new snapshot directory, named
for that contract version (for example, `releases/v2/`). Include the reviewed
versioned contract assets and a README or manifest that explains the snapshot.
Keep the existing `releases/v1/` contents unchanged. The
`scripts/check_releases.py` check validates snapshot directory names and the
presence of a README or manifest; it does not build or compare snapshot
contents.

### Step 5: Merge and Tag

Submit the release changes through the normal pull-request review and merge
process. After they are merged to `main`, install PyYAML if needed and run
these commands from the repository root:

```bash
python -m pip install pyyaml

# Print and check the component tag derived from spec/loza-spec.yaml.
python scripts/release/tag-component.py spec --dry-run

# After confirming the version and that the release commit is on main,
# create and push the annotated spec/vX.Y.Z tag.
python scripts/release/tag-component.py spec --push
```

The tag helper refuses to create a tag that already exists. It creates and
pushes the component tag; it does not create a GitHub Release or modify frozen
snapshots. The tag is the version identifier for the Go module declared in
`spec/loza-spec.yaml` (`github.com/astraive/loza/spec`).

## Release Validation

After pushing the tag, verify it and the Go module version from the repository
root. These commands derive the expected version from the manifest:

```bash
version="$(awk '$1 == "version:" { print $2; exit }' spec/loza-spec.yaml)"
tag="spec/v${version}"

git show --no-patch --decorate "$tag"
git ls-remote --exit-code --tags origin "refs/tags/${tag}"
go list -m "github.com/astraive/loza/spec@v${version}"

python -m json.tool spec/generated/contract/loza-contract.json >/dev/null
python -m json.tool spec/generated/contract/cortex-contract.json >/dev/null
python spec/scripts/check_releases.py
```

## After Release

When a release changes a contract, update affected SDK or collector dependency
versions and documentation as needed. Keep consumer-facing notes aligned with
`spec/CHANGELOG.md`, and monitor compatibility reports and issues. Publish
errata as a later product release rather than changing a released tag or
frozen snapshot.

## Compatible and Breaking Changes

For compatible product releases:

1. Make backward-compatible specification changes.
2. Bump the product version in `spec/loza-spec.yaml` according to SemVer.
3. Update `spec/CHANGELOG.md`, regenerate artifacts, and run the checks above.
4. Leave the frozen wire-contract snapshot unchanged.

For a breaking wire-contract change:

1. Define the next wire-contract major version and document its migration path
   in `MIGRATION_GUIDE.md`.
2. Update the relevant schemas, contract definitions, and conformance fixtures.
3. Create a reviewed snapshot for the new contract major version; do not
   overwrite the prior snapshot.
4. Bump the product version, update `spec/CHANGELOG.md`, and run all checks
   above before tagging the release.

## Rollback

Do not move or recreate a published tag, or edit a frozen snapshot, to roll
back a release. If a release has a critical issue, document it in
`spec/CHANGELOG.md`, make a forward-compatible fix, and publish a new patch
product version with a new `spec/vX.Y.Z` tag.

## Release Protection in CI

The `release-protection` job in
[`../.github/workflows/spec-ci.yml`](../.github/workflows/spec-ci.yml) checks
the release directory structure, permits additions only under a new major
snapshot directory, and rejects additions to or changes of snapshots already
present on `main`. Ordinary product releases do not change snapshot files.

## Questions?

- **Version bumping?** See [Semantic Versioning](https://semver.org/).
- **Compatibility?** See [compatibility.md](compatibility.md).
- **Contract format?** See `generated/contract/loza-contract.json`.
- **Issues?** File an issue with the `[release]` tag.
