# Redaction Contract

This document defines the canonical client-side redaction contract shared by all Loza SDKs (Go, Python, Rust, and JavaScript).

> **Compliance Boundary**: Per [`PRIVACY_COMPLIANCE.md`](PRIVACY_COMPLIANCE.md), SDK redaction is a safety net. Collector-side redaction remains the authoritative compliance layer in production.

## 1. Default Redaction Activation

All SDKs MUST enable `DefaultRedactor` automatically whenever:
- no explicit redactor is configured (`redactor == null` / unset), AND
- `security.redactByDefault` (`redact_by_default`) is `true`, AND
- `security.allowPII` (`allow_pii`) is `false`.

Production presets (e.g. `production(service)`) MUST satisfy this by default so credentials are never emitted in cleartext out of the box.

Callers MUST be able to opt out explicitly by any of:
- setting `security.allowPII = true` (`allow_pii = True`),
- setting `security.redactByDefault = false` (`redact_by_default = False`), or
- supplying an explicit no-op redactor (`NoopRedactor` / `noop_redactor` / `RedactorConfig::None`).

## 2. Default Sensitive Keys

`DefaultRedactor` MUST redact the following 14 safety-net keys to `"[REDACTED]"`:

`password`, `passwd`, `pwd`, `secret`, `token`, `access_token`, `refresh_token`, `api_key`, `apikey`, `auth`, `authorization`, `credential`, `private_key`, `client_secret`

## 3. Sensitive Key Matching Algorithm

All key-based redactors (`DefaultRedactor`, `RedactKeys`, `HashKeys`, `DropKeys`, `MaskKeys`) MUST match field names identically across SDKs:

1. Lowercase both the candidate field key and each configured wanted term.
2. Split both on any of `_`, `.`, or `-`, discarding empty segments.
3. A key matches a wanted term if and only if the wanted term's non-empty segment list appears as a contiguous run (window) within the key's segment list.

Examples:
- Matches `api_key`: `api_key`, `user_api_key`, `x-api-key`, `service.api.key`, `API_KEY`
- Matches `password`: `password`, `user.password`, `db.password.reset`, `password_confirmation`
- Matches `token` / `auth`: `auth-token`, `req.auth_token.value`
- Does NOT match: `tokenizer_mode`, `oauth_provider`, `username`, `user_id`, `timing_ms`, `request.id`

## 4. Split Pattern Redaction APIs

Because legacy `RedactPatterns` diverged across SDKs (matching keys in Go/JS and values in Python/Rust), all SDKs MUST expose explicit split pattern APIs:

- **`RedactKeyPatterns` (`redact_key_patterns` / `redactKeyPatterns`)**:
  - Matches **field keys** using **case-insensitive** regular expressions.
  - Replaces matching field values with `"[REDACTED]"`.
- **`RedactValuePatterns` (`redact_value_patterns` / `redactValuePatterns`)**:
  - Matches **string values** using **case-sensitive** regular expressions.
  - Non-string values (numbers, booleans, arrays, objects) are not matched directly; containers are traversed recursively.
  - Replaces matching string values with `"[REDACTED]"`.
- **Error-returning constructors (`TryRedactKeyPatterns`, `TryRedactValuePatterns`)**:
  - Provided where idiomatic (Go, Rust); Python and JavaScript raise/throw immediately on invalid regex syntax at construction time.
- **Precompilation & emit safety**:
  - Regular expressions MUST be compiled once during redactor construction or config validation, never inside the hot `emit` path.
  - Invalid regex syntax MUST fail at construction or configuration validation time and MUST NEVER panic during `emit`.
- **Deprecation of `RedactPatterns`**:
  - `RedactPatterns` is deprecated in favor of `RedactKeyPatterns` and `RedactValuePatterns`.
  - Existing SDK-specific target behavior of `RedactPatterns` is preserved during the deprecation window to avoid silent breaking changes.

## 5. Keyed Hashing (`HashKeys` & `HashString`)

All value hashing (`HashKeys`, `HashKeysWithSecret`, and `HashString` event sanitization) MUST use **keyed HMAC-SHA256** and output a **64-character raw lowercase hex** digest (without any `sha256:` prefix):

- When `LOZA_HASH_SECRET` is set and non-empty, its UTF-8 bytes MUST be used as the HMAC key (unless an explicit non-empty secret was passed to `HashKeysWithSecret`).
- When `LOZA_HASH_SECRET` is unset or empty, the SDK MUST use a 32-byte cryptographically random per-process key.
- SDKs MUST NEVER fall back to unkeyed SHA-256.

## 6. Conformance Fixtures

Canonical test vectors are defined in [`../fixtures/redaction/redaction-contract.json`](../fixtures/redaction/redaction-contract.json) and verified across all SDKs by `spec/conformance/verify.py` and `conformance/run-sdk.sh`.
