# Release Process

## Version Strategy

All components share the umbrella release version declared by the manifests
in `release.yaml`. The current prepared release is `0.4.1`. Individual
component releases use the tags configured in each manifest, for example:

- `v0.4.1` — full monorepo release
- `collector-v0.4.1` — collector-only release
- `py-v0.4.1` — Python SDK release
- `rs-v0.4.1` — Rust SDK release

## Release Checklist

1. All tests pass: `cd <component> && go test ./...` (or equivalent)
2. Conformance passes: `./conformance/run-all.sh`
3. Benchmarks pass: `./bench/run-all.sh`
4. Root `CHANGELOG.md` and all component changelogs (`spec/CHANGELOG.md`, `collector/CHANGELOG.md`, `cortex/CHANGELOG.md`, `cli/CHANGELOG.md`, `sdks/*/CHANGELOG.md`) updated with release date
5. Version bumped across all manifests, Helm charts (including `spec/charts/loza/`), and config files via `./scripts/bump-version.sh <version>`
6. Version consistency and docs drift checks pass: `./scripts/bump-version.sh --check` and `python scripts/check_docs_versions.py`
7. Git tag created and pushed
8. CI builds and publishes artifacts

## CI Gates

- Push to `main`: tests + conformance + doc lint
- Tag push: build + publish
- Pull request: tests + conformance + benchmarks + doc lint
