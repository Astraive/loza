# Ingest API

Collector-specific ingest behavior:

- `POST /ingest`
- `GET /healthz`
- `GET /readyz`
- `GET /metrics`

The collector accepts single-object JSON, arrays, wrapped events, NDJSON, and gzip- or zstd-compressed request bodies (`Content-Encoding: gzip` or `Content-Encoding: zstd`). HTTP responses also support `zstd` and `gzip` compression via `Accept-Encoding`.
