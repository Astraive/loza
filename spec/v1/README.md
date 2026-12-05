# LOZA Event Schema v1

> **DEPRECATED:** This archived v1 event model (`event_type`/`deployment`-based)
> is kept only for backward reference. The canonical event model is
> `spec/schemas/json/event.schema.json`, which requires `schema_version`,
> `event_version`, `event_id`, `timestamp`, `service`, `event`, and `kind`.
> New events MUST validate against the canonical schema.

This directory contains the v1 schema definitions for LOZA events.

## Schema Files

- `event.schema.json` - Core event schema with required and optional fields

## Required Fields

All LOZA events MUST include the following fields:

- `event_id` (string, UUID): Unique event identifier
- `event_type` (string): Event type in dot notation (e.g., `user.login`, `api.request`)
- `timestamp` (string, ISO 8601): Event timestamp
- `service` (object): Service identity with `name` and `version`
- `deployment` (object): Deployment context with `environment`

## Optional Fields

- `tenant` (object): Multi-tenant identifier
- `trace` (object): W3C distributed tracing context
- `user` (object): User context information
- `host` (object): Host or container information
- `data` (object): Event-specific payload

## Enriched Fields

The collector adds the following fields during processing:

- `received_at` (string, ISO 8601): Collector receipt timestamp
- `collector_version` (string): Collector version
- `collector_hostname` (string): Collector hostname
- `ingestion_latency_ms` (integer): Latency in milliseconds

## Examples

See the `examples/` directory for complete event examples:

- `user_login.json` - User authentication event
- `api_request.json` - API request event

## PII Classification

Fields marked with `x-pii` annotations indicate personally identifiable information:

- `internal`: Internal use only
- `confidential`: Requires redaction in certain contexts
- `restricted`: Highly sensitive, requires strict access controls

Events can be validated using the LOZA CLI by passing the event file as a
positional argument:

```bash
loza schema validate event.json
loza schema validate --strict event.json
```

The CLI does not accept `--file` or `--schema-version` for validation. Without
an event-file argument, it validates local spec assets; it does not read event
data from stdin. The archived schema is deprecated, so new event files should
be validated against the canonical event model.
## Version

- Schema Version: v0.0.2
- Status: Active
- Last Updated: 2024-01-15
