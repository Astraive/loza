# LOZA Collector

LOZA Collector is the runtime repository for LOZA ingestion, validation, durability, fanout, worker processing, and deployment assets.

Key binaries:

- `loza-collector`: HTTP ingest server
- `loza-worker`: queue consumer for distributed delivery
- `loza-loadgen`: local load generator

Contract and SDK:

- event contract: `../spec`
- application SDKs emit canonical wide events to the collector over documented ingest protocols
- operations CLI: `../cli`

Local run example:

```bash
go run ./cmd/loza-collector run -c configs/loza.local.yaml
```

`configs/loza.local.yaml` works out of the box with no extra environment variables: it disables API-key auth and LQL (`lql.enabled: false`), and generates an ephemeral local-development encryption key (logged as a warning) when `LOZA_STORAGE_ENCRYPTION_KEY` is unset.

- To persist encrypted local storage across restarts, set `LOZA_STORAGE_ENCRYPTION_KEY`:

  ```bash
  export LOZA_STORAGE_ENCRYPTION_KEY="dev-only-not-for-production"
  go run ./cmd/loza-collector run -c configs/loza.local.yaml
  ```

- To enable LQL queries locally, install the `lql` binary (in `PATH` or at a custom `lql.binary` path) and set `lql.enabled: true` in your config. While LQL is disabled, `/health`, `/events`, and raw SQL queries continue to work and LQL endpoints return `503 lql_compiler_unavailable`.

Named database connections are configured under `database.connections`. Use
`storage.connection` to select a named DuckDB, PostgreSQL, or ClickHouse
primary. DuckDB uses a server-side file path; PostgreSQL uses server-side
host/port credentials; ClickHouse uses server-side `hosts`. Keep usernames and
passwords in environment variables referenced by `username_env` and
`password_env`. The browser must use Collector HTTP and never opens a database
socket.

Focused verification:

```bash
go test ./internal/config ./internal/database ./server/http ./cmd/loza-collector ./internal/sinks/...
```

Integration environments provide `LOZA_PG_USER`, `LOZA_PG_PASSWORD`, and
ClickHouse credentials without committing them to YAML.
