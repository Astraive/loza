# Canonical Duplicate Field Policy (`strictMode`)

**Version**: 0.1.0  
**Date**: May 15, 2026  
**Status**: Production - All SDKs (Go, JavaScript/TypeScript, Python, Rust) MUST implement this policy

---

## Overview

Duplicate fields occur when a custom attribute uses the same name as a reserved canonical top-level field (defined in `CANONICAL_FIELDS` in `spec/contract/`). This document aligns with `SDK_CONFORMANCE_CONTRACT.md` (§2.2, §4.1, §7.2) and defines:

1. Which top-level fields are canonical (reserved)
2. The unified three-valued `strictMode` contract (`warn`, `enforce`, `off`; default: `warn`)
3. The unconditional canonical-precedence invariant across Go, JavaScript/TypeScript, Python, and Rust
4. Backward-compatible deprecated adapters for legacy `strict` and `duplicatePolicy` options
5. Required conformance test coverage

---

## Canonical (Reserved) Top-Level Fields

Top-level keys listed in `CANONICAL_FIELDS` are reserved and **MUST NEVER** be overwritten by custom attributes, regardless of `strictMode`:

### Metadata Fields
- `schema_version`
- `event_version`
- `timestamp`
- `event_id`

### Event Description & Outcome Fields
- `service`
- `event`
- `kind`
- `level`
- `message`
- `outcome`
- `environment`
- `region`
- `version`

### Timing & Correlation Fields
- `duration_ms`
- `request_id`
- `trace_id`
- `span_id`

### HTTP & Context Objects
- `method`, `path`, `route`, `status_code`
- `http`, `user`, `tenant`, `resource`
- `error`, `attrs`, `checkpoints`, `groups`, `timers`, `links`, `sdk`, `collector`, `sampling`, `redaction`

---

## Unified `strictMode` Contract

All SDKs MUST support the three-valued `strictMode` setting (via configuration API and the `LOZA_STRICT_MODE` environment variable):

### 1. `warn` (Default)
When a custom attribute collides with a reserved canonical top-level field:
1. Preserve the canonical top-level value.
2. Drop the colliding custom attribute (do NOT nest it under `attrs.attrs.<key>` or overwrite the top-level field).
3. Log a warning to stderr/console.
4. Emit the event normally.

### 2. `enforce`
When a custom attribute collides with a reserved canonical top-level field:
1. Reject the event with a duplicate-field validation error (`duplicate field: <key>`).
2. Invoke `StatsHandler` error callback (`OnError` / `on_error` / `onError`).
3. Do NOT emit the event to any sink.

### 3. `off`
When a custom attribute collides with a reserved canonical top-level field:
1. Preserve the canonical top-level value (**canonical precedence is unconditional**).
2. Drop the colliding custom attribute silently (no warning, no rejection).
3. Emit the event normally.

---

## Unconditional Canonical-Precedence Invariant

- Custom attributes **MUST NEVER** overwrite reserved top-level canonical fields, even when `strictMode` is `off` or when a deprecated legacy policy (such as `user_wins` or `attr_wins`) is configured.
- SDKs **MUST NOT** rename colliding custom attributes to `attrs.attrs.<key>`.

---

## Legacy Deprecated Adapters

To preserve backward compatibility while migrating to `strictMode`, SDKs retain legacy `strict` (boolean) and `duplicatePolicy` / `duplicate_policy` options as deprecated adapters:

- Explicit `strictMode` (or `LOZA_STRICT_MODE`) always takes precedence over legacy options.
- When `strictMode` is not explicitly set:
  - Legacy `duplicatePolicy`:
    - `error_on_duplicate` / `error` -> `strictMode="enforce"`
    - `canonical_wins`, `first_wins`, `drop_duplicate_attr`, `user_wins`, `attr_wins`, `attrs_win`, `last_wins`, `keep_both`, `keep_both_under_attrs` -> `strictMode="warn"`
  - Legacy `strict=true` (explicitly set by caller or `LOZA_STRICT=true`, not preset defaults) -> `strictMode="enforce"`
  - Default -> `strictMode="warn"`
- Using a legacy adapter emits a deprecation warning pointing to `strictMode` / `LOZA_STRICT_MODE`.
- Unknown `strictMode` or legacy `duplicatePolicy` strings **MUST** be rejected at configuration validation time with a clear validation error and **MUST NOT** panic.

---

## Nested Field Rules

Nested canonical objects (`http.method`, `http.status_code`, `user.id`, `tenant.id`, `resource.region`) are **NOT** top-level collisions and remain valid under all `strictMode` values, including `enforce`.

Allowed:
```json
{
  "method": "POST",
  "http": {
    "method": "POST",
    "path": "/api/users"
  },
  "user": {
    "id": "usr_123"
  }
}
```

Colliding (triggers `strictMode` handling):
```json
{
  "service": "orders-api",
  "attrs": {
    "service": "spoofed-service"
  }
}
```

---

## Configuration

### Environment Variable (All SDKs)
```bash
export LOZA_STRICT_MODE=enforce  # warn | enforce | off
```

### Go SDK
```go
cfg := loza.Production("api").WithStrictMode(loza.StrictModeEnforce)
logger, err := loza.New(cfg)
```

### JavaScript / TypeScript SDK
```ts
const logger = createLoza(
  new ConfigBuilder({ service: "api" }).withStrictMode("enforce").build()
);
```

### Python SDK
```python
from loza import Config, StrictModeEnforce

logger = loza.new(Config.production("api").with_strict_mode(StrictModeEnforce))
```

### Rust SDK
```rust
let logger = loza::TryNew(
    loza::Config::production("api").with_strict_mode(loza::StrictModeEnforce)
)?;
```

---

## Default Behavior (All SDKs)

| SDK | Default `strictMode` | Env Var |
|-----|----------------------|---------|
| Go | `warn` | `LOZA_STRICT_MODE` |
| JavaScript / TypeScript | `warn` | `LOZA_STRICT_MODE` |
| Python | `warn` | `LOZA_STRICT_MODE` |
| Rust | `warn` | `LOZA_STRICT_MODE` |

---

## Required Conformance Test Coverage

Every SDK MUST pass the `duplicate_policy` conformance group in `spec/conformance/runner.py`, verifying:

1. **`strictMode="warn"` (default)**: colliding canonical attribute is dropped, canonical value is preserved, warning is logged, event is emitted.
2. **`strictMode="off"`**: colliding canonical attribute is dropped silently, canonical value is preserved, event is emitted.
3. **`strictMode="enforce"`**: event is rejected with a duplicate-field validation error, `StatsHandler` error callback is invoked, event is NOT emitted.
4. **Nested canonical objects**: `http.method`, `http.status_code`, `user.id`, `tenant.id`, `resource.*` succeed under `enforce`.
5. **Legacy adapters**: `duplicatePolicy` and boolean `strict` map deterministically to `strictMode`, emit deprecation warnings, and never overwrite canonical fields or double-nest under `attrs.attrs.<key>`.
6. **Validation safety**: unknown `strictMode` and unknown `duplicatePolicy` values fail configuration validation without panicking.
7. **`LOZA_STRICT_MODE` precedence**: environment variable overrides defaults, and explicit code `strictMode` overrides environment and legacy options.
