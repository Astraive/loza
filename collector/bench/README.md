# Collector Benchmarks

This directory contains benchmarks for the collector's core paths: ingest parsing, authentication, processing pipeline, event bus, sink operations, and sustained HTTP load.

## Running

```bash
cd collector
go test -run='^$' -bench=. -benchmem -count=5 ./bench ./internal/ingest ./internal/processing ./internal/eventbus ./internal/sinks/internal/projection
```

To run all collector benchmark suites with budget enforcement (including DuckDB and sustained HTTP load):

```bash
./bench/run-collector.sh
```

## Benchmark Index

| Benchmark | File | What it Measures |
|---|---|---|
| Ingest parsing (bench suite) | `bench/ingest_bench_test.go` | `ingest.ParseEvents` across single JSON, JSON array, ingest envelope, NDJSON, gzip, zstd, small, and large payloads |
| Auth middleware & crypto | `bench/auth_bench_test.go` | API key parsing, HMAC-SHA256, cache hit/miss middleware, local dev key auth |
| Ingest parser package | `internal/ingest/parser_bench_test.go` | Direct `ParseEvents` and `ParseNDJSON` throughput and allocations |
| Processing pipeline | `internal/processing/processor_bench_test.go` | JSON/schema validation, privacy redaction (blocklist/allowlist), deduplication, sink routing, full pipeline |
| Event bus | `internal/eventbus/bench_test.go` | Publish, batch publish, subscribe/dispatch, fanout, backpressure, DLQ, serialization |
| DuckDB sink | `internal/sinks/duckdb/duckdb_bench_test.go`, `internal/sinks/duckdb/benchmark_test.go` | Single/batch INSERT, point lookup, writer loop, and appender throughput |
| Projection | `internal/sinks/internal/projection/projection_bench_test.go` | JSON decode + canonical column path extraction |
| Sustained HTTP load | `cmd/loza-collector/load_test.go` (`BenchmarkLoad`) | End-to-end batched POST `/ingest` through `handleIngest` into DuckDB (`>500 events/sec`) |

## Interpreting Results

- `ns/op` -- nanoseconds per operation (lower is better)
- `B/op` -- bytes allocated per operation (lower is better)
- `allocs/op` -- number of allocations per operation (lower is better)
- `events/sec` -- sustained ingestion throughput reported by `BenchmarkLoad` (higher is better)

Use `-benchmem` to see allocation stats. Use `-count=5` with `benchstat` for statistically significant comparisons. Use `-cpuprofile` and `-memprofile` for detailed analysis.

## Load Testing

For sustained load testing against a running collector, use the `loza-loadgen` tool:

```bash
cd collector
go run ./cmd/loza-loadgen -url http://localhost:9308/ingest -rate 10000 -duration 60s
```

### Supported `loza-loadgen` Flags

| Flag | Default | Description |
|---|---|---|
| `-url` | `http://localhost:9308/ingest` | Collector ingest endpoint URL |
| `-events` | `10000` | Total events to send (ignored when `-duration > 0`) |
| `-workers` | `4` | Concurrent worker goroutines |
| `-batch` | `100` | Events per HTTP batch request |
| `-api-key` | `""` | Optional API key sent in `X-API-Key` header |
| `-body-size` | `512` | Average random payload size in bytes |
| `-rate` | `0` | Target events per second (`0` = unlimited) |
| `-duration` | `0s` | Sustained run duration (e.g. `60s`); overrides `-events` when `> 0` |

`loza-loadgen` marshals batches as valid JSON objects, verifies HTTP 2xx status codes and response decoding, and prints throughput, error counts, and p50/p95/p99 request latencies.
