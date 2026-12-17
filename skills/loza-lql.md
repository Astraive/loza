# LQL user reference

LQL is a typed, Kusto-inspired query language for LOZA wide events. The Rust library and Collector-managed connections target DuckDB, ClickHouse, and PostgreSQL, while the offline `lql` CLI supports DuckDB (`compile`) and ClickHouse (`compile-ch`) only. The checked-in LQL crate is version `0.5.1` (language version `0.1`, JSON-RPC protocol version `1`); use the installed release's grammar and `loza query --help` rather than assuming this version is deployed.

## Pipeline shape

Queries begin with `from` and compose stages left-to-right with `|`:

```lql
from events | where level = "error" | summarize count() by service | sort count desc | limit 10
```

### Implemented stages (`0.5.1`)

- `from <source>` — select logical source (`events`, `traces`, `incidents`, or declared table)
- `where <expr>` — filter rows with a boolean predicate
- `project` (`select`) — select and optionally alias (`name = expr`) output columns
- `extend <name> = <expr>` — compute and append (or replace) a column
- `summarize <aggs> [by <groups>]` — aggregate (`count`, `sum`, `avg`/`average`, `min`, `max`, `p50`/`median`, `p95`, `p99`, `percentile`/`quantile`, `dcount`/`dcountif`, `first`, `last`)
- `distinct <expr_list>` — deduplicate projected columns
- `sort` (`order`) — sort by one or more keys (`asc`/`desc`, default `desc`)
- `top <N> [asc|desc] by <expr_list>` — sort and return the top `N` rows
- `limit` (`take`) — limit result row count
- `offset` (`skip`) — skip leading rows
- `timeseries` (`time_series`) `<duration>` — bucket events into time intervals (e.g., `timeseries 5m`)

### Implemented operators (`0.5.1`)

- Comparison: `=`, `!=`, `<`, `<=`, `>`, `>=`
- Logical: `and` (`&&`), `or` (`||`), `not`
- Membership and range: `in (...)`, `not in (...)`, `between <low> and <high>`, `not between <low> and <high>`
- String and regex matching: `contains` (`contain`), `has`, `startswith` (`starts_with`), `endswith` (`ends_with`), `=~` (like), `!~` (not like), `matches` (`match`), `not matches`
- Arithmetic: `+`, `-`, `*`, `/`, `%` (and unary `-`)

## CLI usage

Development of the LQL repository can use the offline CLI (`compile` for DuckDB, `compile-ch` for ClickHouse; PostgreSQL compilation is available via the Rust library and Collector-managed connections):

```bash
cargo run --bin lql -- compile 'from events | where duration_ms > 1000 | limit 20'
cargo run --bin lql -- compile-ch 'from events | where service contains "api" | limit 20'
cargo run --bin lql -- check 'from events | where level = "error"'
cargo run --bin lql -- fields --json
cargo run --bin lql -- serve --stdio
```

Release users should query through the installed Collector-facing CLI against canonical `/collectors/{collector}/lql/query` routes (which attach `X-Loza-Env` and optional `X-Loza-Service`), using `--dsn` / `LOZA_DSN` or `--collector` / `--env` and optional `--database-connection` to select a Collector-configured DuckDB, ClickHouse, or PostgreSQL connection:

```bash
loza query --collector default --env production --service checkout --database-connection analytics \
  --format table --limit 100 \
  --param-string service=checkout \
  -q 'from events | where service = $service and level in ("warn", "error") | top 100 by timestamp'
```

Or using a `loza://` DSN (via `--dsn` or `LOZA_DSN`) with either `loza query` or the standalone `lql` CLI:

```bash
loza query --dsn 'loza://localhost:9308/default?env=default' --database-connection analytics \
  -q 'from events | where duration_ms between 500 and 5000 | timeseries 5m'

lql query --dsn loza://localhost:9308/default --database-connection analytics \
  --query 'from events | where duration_ms between 500 and 5000 | timeseries 5m'
```

Raw SQL is unsupported on canonical collector query routes (`POST /collectors/{collector}/query` only accepts structured scoped event listing). LQL compilation does not grant authorization; the Collector still enforces collector scope, `X-Loza-Env`, and permissions.

## Query safety

- Bound every query by time, service, event kind, incident, or another selective predicate where possible.
- Always set an explicit limit for interactive and automation queries.
- Prefer typed `--param key=value` (and `--param-string key=value` for literal text) parameters supported by the installed CLI.
- Never interpolate untrusted input into LQL or raw SQL strings.
- Do not query or export raw secrets, authorization headers, or unnecessary PII.
- Treat errors containing SQL or raw payloads as sensitive before sharing them.

## Targets and differences

DuckDB, ClickHouse, and PostgreSQL differ in supported functions and numeric type behavior (for example, integer/decimal division and `avg()` return `decimal`/`int` on PostgreSQL vs. `float` on DuckDB and ClickHouse, and default tables are `events` on DuckDB/PostgreSQL vs. `loza_events` on ClickHouse). The offline `lql` CLI checks DuckDB and ClickHouse (`compile` / `compile-ch`), while PostgreSQL is supported through the Rust library and Collector-managed connections. Compile/check against the target backend before shipping a query. A query accepted by the local Rust CLI is not proof that the Collector's deployed backend, schema, or release accepts it.
