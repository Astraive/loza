# Getting Started

This guide walks you through installing the LOZA CLI, configuring it, and running your first commands.

## Install

### From Source

```bash
cd cli
go build -o loza.exe ./cmd/loza
```

### Go Install

```bash
go install github.com/astraive/loza/cli/cmd/loza@latest
```

The `loza` binary embeds default configuration (`loza-cli.defaults.yaml`) at build time, so standalone installs work from any directory without a local repository checkout.

## Configure

By default, the CLI uses its embedded `loza-cli.defaults.yaml` (or a `loza-cli.defaults.yaml` file in the current/parent directory when running inside a checkout) and overlays `.loza-cli.yaml` (or `LOZA_CLI_CONFIG`) when present. Set `LOZA_CLI_DEFAULTS` to point to an explicit defaults file override.

### Local Development

To start both the local Collector (`:9308`) and Cortex (`127.0.0.1:9312`) from the repository root with local DuckDB storage and no external database or API keys:

```bash
loza dev
```

`loza dev` launches Collector in `--dev` mode and Cortex with `cortex/configs/local/config.yaml` (authentication disabled, bound to loopback).

To start Cortex standalone in local development mode:

```bash
# Uses cortex/configs/local/config.yaml by default
loza cortex run

# Or run the Cortex binary directly with built-in local dev settings
cd cortex && go run ./cmd/server --dev
```

Pass `--config <path>` to `loza cortex run` to use an explicit configuration file (for example, `configs/loza-cortex.defaults.yaml` for production-like PostgreSQL + API key authentication).

### Production & Remote Collectors

For production Cortex deployments, use `cortex/configs/loza-cortex.defaults.yaml` (which requires PostgreSQL with TLS and API key authentication) and configure `CORTEX_API_KEYS` (and `CORTEX_HMAC_SECRET` when `CORTEX_ENV=production`).

For remote collectors, configure top-level flat YAML keys such as `collector_url` in `.loza-cli.yaml` (or a custom file pointed to by `LOZA_CLI_CONFIG`):

```yaml
collector_url: https://collector.loza.dev
cortex:
  url: http://127.0.0.1:9312
```

Point the CLI at a custom config file and set your API key via environment variables:

```bash
export LOZA_CLI_CONFIG=/path/to/.loza-cli.yaml
export LOZA_API_KEY=lz_sec_live_k_xxx_yyyy
```

| Env Var | Description |
|---|---|
| `LOZA_CLI_CONFIG` | Path to CLI config override file (default: `.loza-cli.yaml`) |
| `LOZA_CLI_DEFAULTS` | Path to CLI defaults file (default: `loza-cli.defaults.yaml`) |
| `LOZA_CORTEX_URL` | Override Cortex URL when `cortex.url` is not set in config |
| `NO_COLOR` | Disable ANSI colored output when set to any non-empty value |

### Authentication

The CLI authenticates with the collector using `Authorization: Bearer <key>`. Set the `LOZA_API_KEY` environment variable.

| Env Var | Description |
|---|---|
| `LOZA_API_KEY` | Primary ingest API key (works for all services) |
| `LOZA_COLLECTOR_API_KEY` | Collector-specific key (fallback) |
| `LOZA_CORTEX_API_KEY` | Cortex-specific key (fallback) |

```bash
# Production
export LOZA_CLI_CONFIG=./loza-prod.yaml
export LOZA_API_KEY=lz_sec_live_k_xxx_yyyy
loza query -q "SELECT * FROM events LIMIT 10" --raw-sql --engine duckdb

# Local dev (defaults to collector_url: http://127.0.0.1:9308)
loza status
```

See [Security](../../docs/security.md) for key types and RBAC roles.

## First Commands

### Check Health

```bash
loza doctor
```

This runs a series of checks against the configured collector: connectivity, readiness, schema compatibility, and sink status.

### View Collector Status

```bash
loza status
```

Shows the collector's uptime, version, configured sinks, and current event counts.

### Query Events

```bash
loza query -q "FROM events" --limit 10 --format json
```

Queries use LQL by default. Add `--raw-sql` to run SQL explicitly.

### Tail Events

```bash
loza tail --service payment-service --kind http_request --level error
```

Streams matching events in real time. Use `--kind`, `--service`, and `--level` to narrow results.

### Emit a Test Event

```bash
loza emit sample --service payment-service --event payment.failed \
  --kind http_request --outcome error --level error --print \
  --attrs '{"status_code":500,"path":"/api/charge","latency_ms":4500}'
```

Prints a sample envelope without sending it. Omit `--print` to send it to the collector.

## Command Categories

| Category | Commands | Description |
|---|---|---|
| Setup | `init`, `dev` | Initialize workspace, start local dev environment |
| Collector | `collector run`, `collector config`, `collector version` | Run and manage the collector |
| Worker | `worker run`, `worker version` | Run the queue worker |
| Schema | `schema validate`, `schema fetch`, `schema list`, `schema diff`, `schema publish`, `schema blueprint` | Validate, fetch, and manage event schemas |
| Query | `query`, `tail`, `watch` | Query and stream events |
| Status | `status`, `sinks`, `doctor` | Check system health |
| DLQ & Quarantine | `dlq`, `quarantine`, `replay` | Inspect and replay dead letter queue and quarantined events |
| Security | `keys create`, `keys revoke`, `keys rotate` | Manage API keys |
| GDPR | `delete tenant`, `delete user`, `delete event` | Data deletion |
| Audit | `audit pii`, `export` | PII audit and data export |
| Cortex | `cortex`, `incident`, `graph`, `signatures` | Incident intelligence queries |
| Deploy | `deploy`, `dashboard` | Deployment and dashboard management |
| Debug | `debug`, `bench` | Debugging and benchmarking |

## Next Steps

- [Command Reference](command-reference.md) -- full command reference with flags and examples
- [Collector Getting Started](../../collector/docs/getting-started.md) -- set up the collector
- [Architecture](../../collector/docs/architecture.md) -- understand the system architecture
