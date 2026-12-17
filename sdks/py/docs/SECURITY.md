# Security

SDK-side security controls for the LOZA Python SDK. Redaction runs before final schema encoding, ensuring sensitive data never reaches sinks.

## Redactors

### DefaultRedactor

The built-in 14-key safety-net redactor. It automatically redacts values for common sensitive field names:

```
password, secret, token, api_key, apikey, access_token,
refresh_token, authorization, credit_card, credit_card_number,
ssn, social_security, private_key, connection_string
```

Usage:

```python
cfg = loza.production("my-service").with_redactor(loza.DefaultRedactor())
```

### RedactKeys

Replace the values of specified keys with `[REDACTED]`:

```python
redactor = loza.RedactKeys("email", "phone", "address")
cfg = loza.production("my-service").with_redactor(redactor)
```

### HashKeys

Replace the values of specified keys with a keyed HMAC-SHA256 hash. Useful when you need to correlate events without exposing the original value:

```python
redactor = loza.HashKeys("user.email", "user.phone")
cfg = loza.production("my-service").with_redactor(redactor)
```

Plain SHA-256 hashes of low-entropy values (emails, phone numbers, account IDs) are trivially recoverable with dictionary or rainbow-table attacks. SDK value hashing therefore uses **keyed** HMAC-SHA256. Set the `LOZA_HASH_SECRET` environment variable to a stable secret shared by every producer:

```sh
export LOZA_HASH_SECRET='a-long-random-secret'
```

When `LOZA_HASH_SECRET` is unset, a random key is generated per process. Hashes are then still non-reversible, but they are only comparable within that process — set the variable if you need stable hashes across processes or restarts. Treat it like any other credential: keep it out of source control and logs.

This keyed hashing applies to `HashKeys`, `HashString`/`hash_value`, and the `hash_value=True` attribute handling (keyed via `LOZA_HASH_SECRET`). The typed helpers `email_hash()` and `ip_hash()` also use keyed HMAC-SHA256, configured via `LOZA_PII_HASH_SECRET` or a per-call `secret=` argument (see [PII pseudonymization helpers](#pii-pseudonymization-helpers)).

### DropKeys

Remove keys entirely from the event before encoding:

```python
redactor = loza.DropKeys("internal.debug_info", "raw_request_body")
cfg = loza.production("my-service").with_redactor(redactor)
```

### MaskKeys

Mask values, showing only a prefix and suffix of characters. Default shows first 2 and last 2 characters:

```python
redactor = loza.MaskKeys("credit_card", prefix=4, suffix=4)
# "4111222233334444" -> "4111********4444"
```

### RedactPatterns

Redact values that match regular expression patterns:

```python
redactor = loza.RedactPatterns(r"\b\d{3}-\d{2}-\d{4}\b")
# Redacts SSN-pattern values
```

### ComposeRedactors

Chain multiple redactors together. They run in order:

```python
redactor = loza.ComposeRedactors(
    loza.DefaultRedactor(),
    loza.RedactKeys("email"),
    loza.HashKeys("user.phone"),
)
cfg = loza.production("my-service").with_redactor(redactor)
```

## SensitiveString and HashString

Mark individual attributes as sensitive at construction time:

```python
loza.enrich(ctx,
    loza.SensitiveString("credit_card", "4111222233334444"),
    loza.HashString("user.email", "alice@example.com"),
)
```

`SensitiveString` triggers redaction by the configured redactor. `HashString` hashes the value at construction time, before the event reaches the redactor.

## PII pseudonymization helpers

`loza.email_hash(...)` and `loza.ip_hash(...)` turn low-entropy values (emails,
IP addresses) into pseudonyms using keyed HMAC-SHA256. A bare SHA-256 digest of
these values can be reversed offline with a dictionary or rainbow table, so a
secret key is required.

Set a high-entropy key once for the process:

```sh
export LOZA_PII_HASH_SECRET="$(openssl rand -hex 32)"
```

```python
loza.email_hash("alice@example.com")  # keyed with LOZA_PII_HASH_SECRET
loza.ip_hash("192.168.1.1")
```

A key can also be supplied per call from a secret manager:

```python
loza.email_hash("alice@example.com", secret=vault.fetch("pii-hash-key"))
```

If no key is configured, a random key is generated per process. Pseudonyms are
then safe from offline guessing but cannot be correlated across restarts; set
`LOZA_PII_HASH_SECRET` or pass `secret=` when stable pseudonyms are needed.
Previously emitted (unkeyed) hashes are not compatible and must be re-baselined.

## MarkSensitive

Mark any existing attribute as sensitive:

```python
attr = loza.String("field", "value")
sensitive_attr = loza.MarkSensitive(attr)
```

## 14-Key Safety Net

The `DefaultRedactor` covers these 14 key patterns by default. This provides a baseline even if no explicit redactor is configured. The patterns match case-insensitively and catch common variations (e.g., `API_KEY`, `api-key`, `ApiKey`).

## Field Size Limits

The SDK enforces limits to prevent oversized events:

- **Max event bytes** (`max_event_bytes`): Configurable, default 64 KB (65536 bytes).
- **Max attr count** (`max_attr_count`): Configurable, default 512 attributes per event.
- **Max field bytes** (`max_field_bytes`): Configurable, default 4096 bytes (4 KB) per string value.

These limits are enforced at emit time. Events exceeding limits are dropped and a delivery failure is reported to the stats handler.

## Duplicate Field Policy

When a canonical field (e.g., `user.id`) is set both by the SDK automatically and by user enrichment, the duplicate policy determines the winner:

| Policy | Behavior |
|--------|----------|
| `canonical_wins` (default) | SDK canonical value takes precedence. |
| `user_wins` | User-provided value takes precedence. |
| `first_wins` | First value set wins. |
| `last_wins` | Last value set wins. |
| `keep_both` | Both values kept (renames one). |
| `error_on_duplicate` | Raises an error. |

## Redaction Execution Order

1. User enrichment (attrs set via `enrich`, `set`, `merge`)
2. Canonical field enforcement (duplicate policy)
3. Redaction (configured redactor runs on all fields)
4. Schema encoding (final JSON/flat/nested output)
5. Sink delivery
