# Cortex Runnable Examples

These runnable examples demonstrate valid HTTP and WebSocket RPC requests against a running Cortex server (`http://localhost:9312` by default).

## Prerequisites

- A running Cortex server (default HTTP and WebSocket listener: `http://localhost:9312`). By default, `collector.source_of_truth` is `true`, making Cortex's event store read-only so direct writes (`POST /events` and WebSocket `ingest_event`) return an error. To run these examples standalone without a Collector, start Cortex with `CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false`:

  ```bash
  CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false ./cortex --dev
  ```
- `curl` for `http_examples.sh`.
- Python 3 (standard library only, no third-party packages required) for `ws_examples.py`.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `CORTEX_URL` | `http://localhost:9312` | Base URL of the Cortex HTTP/WebSocket server |
| `CORTEX_API_KEY` | *(empty)* | Optional Bearer API key (requires `writer` role for ingest and feedback actions) |
| `INCIDENT_ID` | `inc-001` | Incident ID used for reconstruction, graph, and feedback calls |
| `SERVICE_NAME` | `payment-service` | Service name used for event ingestion and `service_graph` |

## HTTP Examples (`http_examples.sh`)

Demonstrates:
- `GET /healthz`
- `POST /events` (event ingestion)
- `POST /reconstruct` (incident reconstruction returning `IncidentContext`)
- `POST /feedback/remediation` (recording a `Remediation` object)
- `POST /feedback/incident` (recording a `RemediationFeedback` object with integer `outcome_code` `100`–`599`)

```bash
chmod +x cortex/docs/examples/http_examples.sh
CORTEX_URL=http://localhost:9312 ./cortex/docs/examples/http_examples.sh
```

With authentication enabled:

```bash
CORTEX_URL=http://localhost:9312 CORTEX_API_KEY="sk_writer_key" ./cortex/docs/examples/http_examples.sh
```

> **Note:** Incident-scoped endpoints (`POST /feedback/remediation`, `POST /feedback/incident`, and `POST /reconstruct`) return `200 OK` when `INCIDENT_ID` exists in Cortex's incident store; on a fresh `--dev` database without a seeded incident record, `http_examples.sh` logs the status and continues unless `REQUIRE_INCIDENT=1` is set.

## WebSocket RPC Examples (`ws_examples.py`)

Connects to `ws://localhost:9312/ws` using Python's standard library (no external dependencies) and exercises all six supported WebSocket actions:
- `healthz`
- `ingest_event` (requires `writer` role when auth is enabled)
- `reconstruct`
- `service_graph`
- `incident_graph`
- `graphql`

```bash
python3 cortex/docs/examples/ws_examples.py
```

With authentication or a custom URL:

```bash
CORTEX_URL=http://localhost:9312 CORTEX_API_KEY="sk_writer_key" \
  python3 cortex/docs/examples/ws_examples.py --require-incident
```
