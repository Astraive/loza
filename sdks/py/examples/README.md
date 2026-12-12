# LOZA Python Examples

## Setup

Install the local Python SDK from `sdks/py` before running examples:

```bash
cd sdks/py
pip install -e .
```

Or run any example directly from `sdks/py` without installing into your environment by setting `PYTHONPATH=src`:

```bash
cd sdks/py
PYTHONPATH=src python examples/basic/main.py
```

To run the monorepo quickstart example from a clean checkout:

```bash
pip install -e sdks/py
cd examples/quickstart/py && python main.py
```

## Runnable Examples

- `basic.py` — Minimal standalone script (`python examples/basic.py`)
- `basic` — Default module facade (`python examples/basic/main.py`)
- `custom_schema` — Flat schema output (`python examples/custom_schema/main.py`)
- `fastapi` — FastAPI / ASGI middleware (`python examples/fastapi/main.py`; uses a stdlib ASGI fallback when `fastapi` is not installed)
- `flask` — Flask / WSGI middleware (`python examples/flask/main.py`; uses a stdlib WSGI fallback when `flask` is not installed)
- `httpbatch_to_collector` — Collector HTTP batch sink (`python examples/httpbatch_to_collector/main.py`; runs in offline dry-run mode unless `LOZA_COLLECTOR_URL` is set)
- `logging_bridge` — Standard library `logging` handler bridge (`python examples/logging_bridge/main.py`)
- `nethttp` — HTTP event lifecycle (`python examples/nethttp/main.py`)

Examples for Kafka, OTLP, and Go `slog` parity were removed from this SDK repo because those flows are collector-owned or not Python-native modules.
