# Collector Docker Example

Runs the LOZA collector with DuckDB storage and optional Grafana dashboards.

## Usage

```bash
docker compose up -d
```

## Verify

```bash
# Health check
curl http://localhost:9308/health

# Emit a test event
curl -X POST http://localhost:9308/events \
  -H "Content-Type: application/json" \
  -d '{"events":[{"event_id":"test-001","event_type":"test.hello","timestamp":"2026-01-01T00:00:00Z","service":{"name":"test","version":"0.0.2"},"deployment":{"environment":"dev"}}]}'

# Query events
curl -X POST http://localhost:9308/query \
  -H "Content-Type: application/json" \
  -d '{"sql":"SELECT * FROM events LIMIT 10"}'
```

## Grafana

Open http://localhost:3000 (anonymous access enabled).
