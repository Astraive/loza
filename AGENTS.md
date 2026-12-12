# AGENTS.md

Guidelines and local verification commands for contributors and coding agents working in the LOZA repository.

## Protobuf Tooling and Code Generation

Use the pinned `Makefile` targets instead of downloading `protoc` manually:

```bash
# Install pinned protoc (verified via SHA-256 into GOPATH without sudo) and Go protoc plugins
make proto-tools

# Regenerate Go protobuf code under gen/go/loza/core
make proto

# Verify committed protobuf outputs match proto sources
make check-proto

# Full bootstrap (regenerate protobufs and verify gen/go builds)
make bootstrap
```

## Workflow Security Checks

GitHub Actions workflows under `.github/workflows/` must pin external actions to 40-character commit SHAs, declare read-only top-level `permissions:`, and verify downloaded archives with `sha256sum -c` or `shasum -a 256 -c` before extracting them.

Run the workflow security checker and its unit tests locally:

```bash
python3 scripts/check-workflow-security.py
python3 scripts/test_check_workflow_security.py -v
```
