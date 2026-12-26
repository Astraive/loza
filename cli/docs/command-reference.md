# Command Reference

Full reference for all LOZA CLI commands.

## Global Flags

| Flag | Description |
|---|---|
| `--verbose` | Enable verbose output |
| `--output` | Output format: `text`, `json`, `table`, `csv`, `yaml` (default: `text`) |

Configuration is loaded from `loza-cli.defaults.yaml` (or `LOZA_CLI_DEFAULTS`) and overlaid with `.loza-cli.yaml` (or `LOZA_CLI_CONFIG`). Set `NO_COLOR=1` to disable ANSI colors.

---

## Setup Commands

### loza init

Initialize a new LOZA CLI configuration file (default: `.loza-cli.yaml`).

```bash
loza init [path]
```

**Flags**

| Flag | Description |
|---|---|
| `--validation-mode` | Validation mode: `off`, `warn`, `enforce`, `quarantine` |
| `--force` | Overwrite the target file if it already exists |
| `--collector-config` | Path to write a minimal local collector config (default: `loza.local.yaml` in standalone mode; `none` to skip) |
| `--sdk` | Print a copy-pasteable SDK snippet (`go`, `python`, `py`, `rust`, `js`) |

**Example**

```bash
loza init --sdk go
loza init --validation-mode warn --force ./my-project/.loza-cli.yaml
```

---

### loza dev

Start a local development environment with the collector (and Cortex when `cortex_repo_path` is configured) using paths and `collector_url` from CLI config.

```bash
loza dev
```

`loza dev` does not accept command-specific flags; configure `collector_repo_path`, `cortex_repo_path`, and `collector_url` in `.loza-cli.yaml` (or `LOZA_CLI_CONFIG`).

---

## Collector Commands

### loza collector run

Run the collector binary.

```bash
loza collector run
```

**Flags**

| Flag | Description |
|---|---|
| `-c`, `--config` | Collector config file path |

**Example**

```bash
loza collector run -c configs/loza.local.yaml
```

---

### loza collector version

Print the collector version.

```bash
loza collector version
```

---

### loza collector config print

Print the resolved collector configuration. Secrets (API keys, server secrets,
encryption keys, passwords, DSNs and credential environment references) are
replaced with `<redacted>`, so the output is safe to paste into terminals, CI
logs and support tickets.

```bash
loza collector config print
```

**Example**

```bash
loza collector config print --output json
```

---

### loza collector config validate

Validate the collector configuration.

```bash
loza collector config validate
```

---

## Worker Commands

### loza worker run

Run the queue worker for distributed delivery.

```bash
loza worker run
```

**Flags**

| Flag | Description |
|---|---|
| `-c`, `--config` | Worker config file path |

**Example**

```bash
loza worker run -c configs/loza.queue.kafka.yaml
```

---

### loza worker version

Print the worker version.

```bash
loza worker version
```

---

## Config Commands

### loza config print

Print the resolved collector configuration.

```bash
loza config [--validation-mode MODE] print
```

**Flags**

| Flag | Description |
|---|---|
| `--validation-mode` | Validation mode override: `off`, `warn`, `enforce`, `quarantine` |

**Example**

```bash
loza config print --output yaml
```

---

### loza config validate

Validate the collector configuration.

```bash
loza config [--validation-mode MODE] validate
```

**Flags**

| Flag | Description |
|---|---|
| `--validation-mode` | Validation mode override: `off`, `warn`, `enforce`, `quarantine` |

---

## Schema Commands

### loza schema validate

Validate spec assets in `spec_repo_path` (when no file argument is given) or validate an event file against the schema.

```bash
loza schema validate [--strict] [event-file]
```

**Flags**

| Flag | Description |
|---|---|
| `--strict` | Enable strict validation for an event file (default: `false`) |

**Example**

```bash
loza schema validate
loza schema validate --strict event.json
```

---

### loza schema fetch

Ensure local spec assets exist under `spec_repo_path`.

```bash
loza schema fetch
```

---

### loza schema list

Fetch the current schema registered on the collector.

```bash
loza schema list
```

---

### loza schema diff

Diff a proposed schema payload against the collector's active schema.

```bash
loza schema diff [--schema-version VERSION] [--event-version VERSION] [--required FIELDS] [--file PATH]
```

**Flags**

| Flag | Description |
|---|---|
| `--schema-version` | Schema version |
| `--event-version` | Event version |
| `--required` | Comma-separated required fields |
| `--file` | JSON file containing schema payload |

**Example**

```bash
loza schema diff --file schema.json
```

---

### loza schema publish

Publish a schema payload to the collector.

```bash
loza schema publish [--schema-version VERSION] [--event-version VERSION] [--required FIELDS] [--file PATH]
```

**Flags**

| Flag | Description |
|---|---|
| `--schema-version` | Schema version |
| `--event-version` | Event version |
| `--required` | Comma-separated required fields |
| `--file` | JSON file containing schema payload |

**Example**

```bash
loza schema publish --schema-version 0.4.1 --event-version 1 --required service,event
```

---

### loza schema blueprint

Manage schema extraction blueprints on the collector.

```bash
loza schema blueprint list
loza schema blueprint add --name <name> --columns <name:type:path,...>
loza schema blueprint add --file <path>
```

**Flags (`add`)**

| Flag | Description |
|---|---|
| `--name` | Blueprint name |
| `--columns` | Columns as comma-separated `name:type:path` entries |
| `--file` | JSON file containing blueprint payload |

**Example**

```bash
loza schema blueprint list
loza schema blueprint add --name orders --columns order_id:VARCHAR:$.order_id,total_cents:BIGINT:$.total_cents
```

---

## Emit Commands

### loza emit sample

Create and send a sample event. Use `--print` to inspect it without sending.

**Flags**

| Flag | Description |
|---|---|
| `--service` | Source service name (default: `loza-cli`) |
| `--event` | Event name (default: `sample.event`) |
| `--kind` | Event kind (default: `cli`) |
| `--outcome` | Event outcome (default: `success`) |
| `--level` | Event level (default: `info`) |
| `--attrs` | Custom attributes as a JSON object |
| `--print` | Print the envelope without sending it |
| `--output` | Write the envelope to a file |

**Example**

```bash
loza emit sample --service payment-service --event payment.failed --kind http_request \
  --outcome error --level error --print \
  --attrs '{"status_code":500,"path":"/api/charge","latency_ms":4500}'
```

---

## Query Commands

### loza query

Execute an LQL (LOZA Query Language) query against the collector. The collector
compiles and executes the query within your authorized collector and environment
scope.

**Flags**

| Flag | Description |
|---|---|
| `-q` | LQL query (required) |
| `--format` | Output format: `table`, `json`, or `csv` |
| `--limit` | Maximum rows for LQL queries (0 uses the collector default of 1000) |
| `--param` | Typed LQL parameter in `key=value` form (repeatable) |

**Examples**

```bash
loza query -q "FROM events" --limit 10 --format json
loza query -q 'FROM events | summarize count() by service | sort count desc' --limit 10 --format json
```

---

### loza tail

Stream matching events in real time from the collector.

**Flags**

| Flag | Description |
|---|---|
| `--kind` | Filter by event kind |
| `--service` | Filter by service name |
| `--level` | Filter by level |

**Example**

```bash
loza tail --service payment-service --kind http_request --level error
```

---

### loza watch

Deprecated alias for `loza tail`. Emits a deprecation warning to stderr and forwards all flags to `loza tail`.

**Flags**

| Flag | Description |
|---|---|
| `--kind` | Filter by event kind |
| `--service` | Filter by service name |
| `--level` | Filter by level |

**Example**

```bash
loza watch --service payment-service --kind http_request --level error
```

---

## Status Commands

### loza status

Show collector status: uptime, version, sinks, event counts.

```bash
loza status
```

**Example**

```bash
loza status --output json
```

---

### loza sinks

List configured sinks and their status. Supports explicit subcommands:
- `loza sinks list`
- `loza sinks show <name>`
- `loza sinks test <name>`

```bash
loza sinks
```

**Example**

```bash
loza sinks --output json
```

```bash
loza sinks test duckdb
```

---

### loza doctor

Run read-only health checks against the collector (and Cortex when configured or `--cortex` is passed).

```bash
loza doctor
```

**Flags**

| Flag | Description |
|---|---|
| `--metrics` | Check metrics endpoints (default: `true`) |
| `--cortex` | Run Cortex checks even if Cortex is not configured (default: `false`) |
| `--probe-ingest` | Send a synthetic probe event to `POST /events` (default: `false`) |
| `--monorepo` | Run monorepo repository path checks even in standalone mode (default: `false`) |

**Example**

```bash
loza doctor --verbose
loza doctor --metrics=false
loza doctor --cortex --probe-ingest
loza doctor --monorepo
```

---

## DLQ Commands

### loza dlq

Manage Dead Letter Queue entries on the collector.

```bash
loza dlq list
loza dlq show <id>
loza dlq delete <id>
loza dlq replay <id>
loza dlq replay-all
```

**Examples**

```bash
loza dlq list --output json
loza dlq show dlq-001
loza dlq replay dlq-001
loza dlq replay-all
loza dlq delete dlq-001
```

---

### loza replay

Replay NDJSON events to the collector from a file or from the configured `dlq_path`.

```bash
loza replay [--source PATH]
```

**Flags**

| Flag | Description |
|---|---|
| `--source` | NDJSON source file path (optional; replays from configured `dlq_path` if omitted) |

**Examples**

```bash
loza replay
loza replay --source ./loza-dlq.ndjson
```

---

## API Key Commands

### loza keys

Create, revoke, and rotate collector API keys.

```bash
loza keys create [json_payload]
loza keys revoke <id>
loza keys rotate <id>
```

**Examples**

```bash
loza keys create --output json
loza keys create '{"name":"ci-ingest","role":"ingest"}'
loza keys rotate key-001
loza keys revoke key-001
```

---

## GDPR Commands

### loza delete tenant

Delete all data for a tenant.

```bash
loza delete tenant [--reason TEXT] <tenant_id>
```

**Flags**

| Flag | Description |
|---|---|
| `--reason` | Optional audit reason for the deletion |

**Example**

```bash
loza delete tenant --reason "GDPR request" acme-corp
```

---

### loza delete user

Delete all data for a user.

```bash
loza delete user [--reason TEXT] <user_id>
```

**Flags**

| Flag | Description |
|---|---|
| `--reason` | Optional audit reason for the deletion |

**Example**

```bash
loza delete user user-12345
```

---

### loza delete event

Delete a specific event.

```bash
loza delete event [--reason TEXT] <event_id>
```

**Flags**

| Flag | Description |
|---|---|
| `--reason` | Optional audit reason for the deletion |

**Example**

```bash
loza delete event evt-abc123
```

---

## Audit Commands

### loza audit pii

Run a PII audit scan on stored events.

```bash
loza audit pii [--limit N]
```

**Flags**

| Flag | Description |
|---|---|
| `--limit` | Maximum events to scan (`1`–`5000`, default: `500`) |

**Example**

```bash
loza audit pii --limit 1000
```

---

### loza export

Export events from a collector table to a local file.

```bash
loza export [--output PATH] [--format ndjson] [--engine ENGINE] [--table TABLE]
```

**Flags**

| Flag | Description |
|---|---|
| `-o`, `--output` | Output file path (default: `export.ndjson`) |
| `--format` | Export format: `ndjson` (default: `ndjson`) |
| `--engine` | Query engine (default: `duckdb`) |
| `--table` | Table name to query (default: `events`) |

**Example**

```bash
loza export --output events.ndjson --format ndjson --engine duckdb --table events
```

---

## Cortex Commands

### loza cortex

Interact with the Cortex control plane. Configure the Cortex endpoint via `cortex.url` in `.loza-cli.yaml` or `LOZA_CORTEX_URL`.

```bash
loza cortex run [--config PATH]
loza cortex ingest --file <path> | --url <url>
loza cortex reconstruct --incident <id> [--mode fast|deep]
loza cortex similar --incident <id> [--limit N]
loza cortex remediation --incident <id> --action <action> [--operator NAME]
loza cortex feedback --remediation <id> --outcome <outcome> [--time-to-resolve SECONDS]
loza cortex graph (--service <name> | --incident <id>) [--depth N]
loza cortex replay [--collector-url URL] [--since DURATION]
```

**Subcommands and Flags**

| Subcommand | Flags |
|---|---|
| `run` | `--config` (optional Cortex config file path) |
| `ingest` | `--file` (NDJSON file path) or `--url` (HTTP(S) JSON events URL) |
| `reconstruct` | `--incident` (required), `--mode` (`fast` or `deep`, default: `fast`) |
| `similar` | `--incident` (required), `--limit` (default: `5`) |
| `remediation` | `--incident` (required), `--action` (required), `--operator` |
| `feedback` | `--remediation` (required), `--outcome` (required), `--time-to-resolve` |
| `graph` | `--service` or `--incident` (one required), `--depth` (default: `3`) |
| `replay` | `--collector-url` (default: `http://localhost:9308`), `--since` (default: `1h`) |

**Examples**

```bash
loza cortex ingest --file events.ndjson
loza cortex reconstruct --incident inc-001 --mode deep
loza cortex similar --incident inc-001 --limit 5
loza cortex remediation --incident inc-001 --action rollback --operator oncall
loza cortex feedback --remediation rem-001 --outcome resolved --time-to-resolve 120
loza cortex graph --service payment-service --depth 3
```

---

### loza incident

Reconstruct an incident and display its dependency graph.

```bash
loza incident <incident_id> [--mode fast|deep] [--depth N] [--format json|text]
```

**Flags**

| Flag | Description |
|---|---|
| `--mode` | Reconstruction mode: `fast`, `deep` (default: `fast`) |
| `--depth` | Dependency graph depth (default: `3`) |
| `--format` | Output format: `json` or `text` |

**Example**

```bash
loza incident inc-001 --mode deep --depth 3 --output json
```

---

### loza graph

Query a service or incident dependency graph from Cortex. Pass flags before the graph type and ID.

```bash
loza graph [--depth N] [--format ascii|json] <service|incident> <name|id>
```

**Flags**

| Flag | Description |
|---|---|
| `--depth` | Graph traversal depth (default: `3`) |
| `--format` | Output format: `ascii` or `json` (default: `ascii`) |

**Examples**

```bash
loza graph --depth 5 --format json service payment-service
loza graph --depth 3 incident inc-001
```

---

### loza signatures

List incident signatures from Cortex.

```bash
loza signatures [--limit N]
```

**Flags**

| Flag | Description |
|---|---|
| `--limit` | Max signatures to list (default: `20`) |

**Example**

```bash
loza signatures --limit 10 --output json
```

---

## Debug Commands

### loza debug

Debug utilities for troubleshooting events, collector pipeline health, and Cortex diagnostics.

```bash
loza debug event <event_id>
loza debug pipeline
loza debug cortex
```

**Examples**

```bash
loza debug event evt-abc123 --output json
loza debug pipeline
loza debug cortex
```

---

### loza bench

Run load benchmarks against the collector.

```bash
loza bench [--url URL] [--rate N] [--duration DURATION] [--size BYTES] [--batch-size N]
```

**Flags**

| Flag | Description |
|---|---|
| `--url` | Collector URL (default: `collector_url` from config) |
| `--rate` | Events per second (default: `100`) |
| `--duration` | Benchmark duration (default: `10s`) |
| `--size` | Payload size in bytes (default: `1024`) |
| `--batch-size` | Events per batch (default: `10`) |

**Example**

```bash
loza bench --rate 1000 --duration 30s --size 1024 --batch-size 25
```

---

## Deploy Commands

### loza deploy

Start the local collector, check collector health, or copy deployment assets (`docker`, `compose`, `k8s`, `helm`).

```bash
loza deploy
loza deploy up
loza deploy status
loza deploy <docker|compose|k8s|helm> [--out DIR]
```

**Flags (`docker`, `compose`, `k8s`, `helm`)**

| Flag | Description |
|---|---|
| `--out` | Output directory for copied assets (default: `./.loza-deploy/<kind>`) |

**Examples**

```bash
loza deploy status
loza deploy k8s --out ./deploy-k8s
loza deploy helm --out ./deploy-helm
```

---

### loza dashboard

Install Grafana dashboard templates into `./.loza-dashboard`.

```bash
loza dashboard install
```

**Example**

```bash
loza dashboard install
```

---

## Maturity Command

### loza maturity

Display the maturity status of each LOZA component.

```bash
loza maturity
```

Shows the version, status, and feature completeness of the collector, cortex, CLI, and SDKs.
