# Testing

How to run tests, understand test structure, and verify conformance for the LOZA Python SDK.

## Running Tests

### All Tests

```bash
cd sdks/py
python -m pytest
```

### With Verbose Output

```bash
python -m pytest -v
```

### Specific Test File

```bash
python -m pytest tests/test_logger.py -v
```

### Specific Test

```bash
python -m pytest tests/test_logger.py::test_emit_cycle -v
```

## Test Structure

```
sdks/py/tests/
  test_logger.py        -- Core logger lifecycle tests
  test_config.py        -- Configuration and presets
  test_event.py         -- Event context, attrs, state machine
  test_sinks.py         -- Sink implementations (Memory, Stdout, HTTP)
  test_sampler.py       -- Sampler decision tests
  test_redactor.py      -- Redaction and field security
  test_schema.py        -- Schema encoding (default, flat, nested, ECS, OTel)
  test_middleware.py     -- ASGI/WSGI middleware tests
  test_integrations.py  -- Logging framework bridges
  test_timing.py        -- Process, Timer, Group, Stopwatch
  test_metrics.py       -- MetricsCollector and Prometheus rendering
  test_cortex.py        -- CortexClient tests
  test_conformance.py   -- Cross-SDK conformance checks
```

## Test Helpers

### MemorySink

Capture emitted events in memory for assertions:

```python
import json
import loza

sink = loza.MemorySink()
logger = loza.new(loza.test("my-test").with_sink(sink))

ctx = logger.start_event(loza.Params(event="test.event"))
logger.finish(ctx, "success")
logger.emit(ctx)

events = [json.loads(encoded) for encoded in sink.events]
assert len(events) == 1
assert events[0]["event"] == "test.event"
```

### Test Config Preset

The `loza.test()` preset configures:
- Service name from argument (`environment="test"`, `level="debug"`, `strict=True`)
- `sinks=[]` (no sinks attached by default; attach `MemorySink()` via `.with_sink(sink)` or use `TestLogger`)
- `sampler=None` (no sampling drops unless a sampler is configured)
- `redactor=None` (no custom redactor configured)

```python
import loza

cfg = loza.test("my-test")
```

## Conformance

The conformance test suite verifies that the Python SDK matches the cross-language parity manifest:

```bash
python -m pytest tests/test_conformance.py -v
```

Conformance checks include:
- All lifecycle functions are exported.
- All attribute constructors are exported.
- All sinks, samplers, and redactors are exported.
- Event state machine transitions are correct.
- Spec version constants match.

## Writing Tests

Use `MemorySink` and `loza.test()` for isolated unit tests:

```python
import json
import loza


def test_enrich_sets_attributes():
    sink = loza.MemorySink()
    logger = loza.new(loza.test("t").with_sink(sink))

    ctx = logger.start_event(loza.Params(event="test.enrich"))
    logger.enrich(ctx, loza.String("key", "value"))
    logger.finish(ctx, "success")
    logger.emit(ctx)

    event = json.loads(sink.events[0])
    assert event["attrs"]["key"] == "value"
```

## Prometheus text interoperability

The Python metrics exposition round-trip is checked with the Prometheus text parser from the Go SDK's existing `prometheus/common` dependency. This command is Linux/Unix-only (requires `python3` on PATH; CI runs it on Ubuntu). Run the isolated integration test from the repository root (requires Go and Python 3.11 or newer):

```bash
cd sdks/go
go test -tags=prometheus_interop ./src/core -run '^TestPythonPrometheusTextRoundTrip$' -count=1
```

The Go SDK CI runs this check on Ubuntu after setting up Python and installing the local Python SDK.

## CI Integration

The test suite runs in CI with:

```bash
cd sdks/py
python -m pytest --tb=short -q
```

Exit code 0 means all tests pass. Non-zero indicates failures.
