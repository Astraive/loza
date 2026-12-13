# Benchmarks

Central benchmark orchestration for the LOZA monorepo. All benchmark results are saved as JSON in `results/`.

## Quick Start

```bash
./bench/run-all.sh                    # Run all benchmarks
./bench/run-sdk.sh --sdk go           # Run Go SDK benchmarks only
./bench/run-collector.sh              # Run all collector benchmarks with budget checks
./bench/run-cortex.sh                 # Run cortex PCE benchmarks only
```

## Exit Status

`run-sdk.sh` and `run-collector.sh` return nonzero if any requested benchmark child fails, produces zero benchmark rows, or violates a configured budget in `bench/budgets.json`. Missing SDK runtimes remain skipped.

## Benchmark Suites

| Suite | Component | Language | What is Measured | Target |
|-------|-----------|----------|------------------|--------|
| SDK Emit | sdks/go, sdks/py, sdks/rs, sdks/js | Go/Py/Rs/JS | Full event lifecycle (StartEvent/Finish/Emit) | <10us/op |
| SDK Encoder | sdks/go, sdks/py, sdks/rs, sdks/js | Go/Py/Rs/JS | JSON encoding with enrichment | <5us/op |
| SDK Sampler | sdks/go, sdks/py, sdks/rs, sdks/js | Go/Py/Rs/JS | Sampling decision overhead | <1us/op |
| SDK Middleware | sdks/go, sdks/py, sdks/rs, sdks/js | Go/Py/Rs/JS | HTTP middleware end-to-end | <50us/op |
| Collector Bench | collector (`./bench/`) | Go | `ingest.ParseEvents` (JSON/array/envelope/NDJSON/gzip/zstd) + auth middleware | Budgeted (`bench/budgets.json`) |
| Collector Ingest | collector (`./internal/ingest`) | Go | Direct `ParseEvents` and `ParseNDJSON` parsing | Budgeted (`bench/budgets.json`) |
| Collector Processing | collector (`./internal/processing`) | Go | Validation, privacy redaction, deduplication, sink routing | Budgeted (`bench/budgets.json`) |
| Collector Event Bus | collector (`./internal/eventbus`) | Go | Publish, dispatch, fanout, backpressure, DLQ | Budgeted (`bench/budgets.json`) |
| DuckDB Sink | collector (`./internal/sinks/duckdb`) | Go | Single/batch INSERT, point SELECT, writer loop | Budgeted (`bench/budgets.json`) |
| Projection | collector (`./internal/sinks/internal/projection`) | Go | JSON decode + path extraction | Budgeted (`bench/budgets.json`) |
| Load Test | collector (`./cmd/loza-collector` `BenchmarkLoad`) | Go | Sustained batched HTTP ingestion into DuckDB | >500 events/sec |
| Cortex PCE | cortex (via sdks/py) | Python | Cold start, throughput, reconstruction latency | p95 <2s |

The aggregate runner reports the Rust SDK benchmark suite as skipped until a
real Cargo benchmark harness is available; it does not emit placeholder
results.

## JSON Output Format

Results are saved to `results/<suite>-<timestamp>.json`:

```json
{
  "suite": "collector-projection",
  "component": "collector",
  "timestamp": "20260522T103000Z",
  "results": [
    {
      "name": "BenchmarkExtractPath-8",
      "iterations": 1000000,
      "ns_per_op": 221.7,
      "bytes_per_op": 128,
      "allocs_per_op": 1,
      "pass": true
    }
  ],
  "summary": { "total": 1, "passed": 1, "failed": 0 }
}
```

## Component Benchmarks

Each component has its own benchmark directory:
- `sdks/go/bench/` -- Go SDK benchmarks (4 suites)
- `sdks/py/bench/` -- Python SDK benchmarks (5 suites)
- `sdks/rs/bench/` -- Rust SDK benchmarks (4 suites)
- `sdks/js/bench/` -- JavaScript SDK benchmarks (4 suites)
- `collector/bench/` -- Collector ingest and auth benchmarks
- `collector/internal/ingest/` -- Collector ingest parser benchmarks
- `collector/internal/processing/` -- Collector processing pipeline benchmarks
- `collector/internal/eventbus/` -- Collector event bus benchmarks
- `collector/internal/sinks/duckdb/` -- DuckDB sink benchmarks
- `collector/internal/sinks/internal/projection/` -- Projection benchmarks
- `collector/cmd/loza-collector/load_test.go` -- Sustained HTTP load benchmark (`BenchmarkLoad`)
- `sdks/py/bench/cortex_bench.py` -- Cortex PCE benchmarks
