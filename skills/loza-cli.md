# LOZA CLI user reference

Use the released `loza` binary that matches the Collector/Cortex release. Start with `loza --help` and `loza <command> --help`; flags and experimental commands can change between releases.

## Stable command groups

```text
loza version
loza maturity
loza init
loza config print|validate
loza emit sample
loza query
loza tail
loza watch
loza status
loza sinks list|show|test
loza dlq list|show|delete|replay|replay-all
loza replay
loza delete tenant|user|event
loza audit pii
loza schema validate|fetch|list|diff|publish
loza export
loza keys create|revoke|rotate
loza incident
loza graph service|incident
loza signatures
loza doctor
```

Cortex-specific groups may include `loza cortex run|ingest|reconstruct|similar|remediation|feedback|graph`. Treat `deploy`, `dashboard`, `debug`, `bench`, and other marked experimental surfaces as release-dependent.

## Canonical collector scope

All Collector data commands target canonical `/collectors/{collector}/...` routes and send `X-Loza-Env` (and optional `X-Loza-Service`). Configure scope via global flags (`--dsn`, `--collector`, `--env`), the `LOZA_DSN` environment variable, or `.loza-cli.yaml` (`dsn`, `collector`, `env`, `service`). Explicit flags override `LOZA_DSN`, which overrides config defaults. Supply credentials via `LOZA_API_KEY` (never plain `--api-key` or `--password` flags).

## Safe query workflow

```bash
loza status --collector default --env production
loza query --collector default --env production \
  --service checkout \
  --database-connection analytics \
  --format table \
  --limit 100 \
  --param-string service=checkout \
  -q 'from events | where service = $service and level = "error" | limit 100'
```

Or target a Collector with a `loza://` DSN via `--dsn` or `LOZA_DSN`:

```bash
loza query --dsn 'loza://localhost:9308/default?env=default' \
  --limit 100 --format json \
  -q 'from events | where level = "error" | limit 100'
```

Use a time window, service/event filter, and explicit limit. Prefer typed `--param key=value` or literal `--param-string key=value` parameters; never concatenate untrusted user input into queries. Raw SQL (`--raw-sql` / `--engine`) is unsupported on canonical Collector deployments.

## Tail and watch

```bash
loza tail --service checkout --level error
loza watch --service checkout --kind http
```

Scope live streams with service, kind, level, trace, incident, cursor, or a bounded limit where supported. Stop an intentionally unbounded stream when diagnosis is complete.

## Destructive and administrative commands

`loza delete`, key rotation/revocation, schema publication, export, and DLQ deletion are privileged operations. Preview scope, use a separate admin credential, supply an audit reason where supported, and verify the Collector/environment before execution. Do not print credentials or raw sensitive event bodies into terminal captures.

## Output modes

Use `--output=json` or `--format json` for automation only after checking the installed command's syntax. Keep machine-readable output free of tokens and redact raw payloads before forwarding results to tickets or chat.
