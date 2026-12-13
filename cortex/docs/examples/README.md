# Cortex Runnable Examples

These runnable examples demonstrate valid HTTP and WebSocket RPC requests against a running Cortex server (`http://localhost:9312` by default).

## Prerequisites

- A running Cortex server (default HTTP and WebSocket listener: `http://localhost:9312`). To test direct event ingestion (`POST /events` and WebSocket `ingest_event`) locally without a Collector, set `collector.source_of_truth: false` in your Cortex config.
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

> **Note:** `POST /reconstruct` returns `200 OK` with an `IncidentContext` JSON payload when `INCIDENT_ID` exists in Cortex's incident store, or `404 Not Found` if no incident with that ID has been recorded yet. Pass `REQUIRE_INCIDENT=1` to fail if `POST /reconstruct` does not return `200`.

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
