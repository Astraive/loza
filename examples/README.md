# Examples

Cross-component examples for the LOZA monorepo.

| Example | Languages | Description |
|---------|-----------|-------------|
| [quickstart/](quickstart/) | Go, Python, Rust, JS | Minimal SDK usage: configure, emit, shutdown |
| [collector-docker/](collector-docker/) | Docker Compose | Collector with DuckDB storage |
| [full-stack/](full-stack/) | Docker Compose | Collector + Grafana + Prometheus observability stack |

## Running Quickstart Examples

Each quickstart example requires a running collector:

```bash
cd collector && LOZA_STORAGE_ENCRYPTION_KEY=dev-only-not-for-production \
  go run ./cmd/loza-collector run -c configs/loza.local.yaml
```

Then run the example for your SDK:

```bash
cd examples/quickstart/go && go run main.go
pip install -e sdks/py && (cd examples/quickstart/py && python main.py)
cd examples/quickstart/rs && cargo run
(cd sdks/js && bun install && bun run build) && cd examples/quickstart/js && bun install && bun src/main.ts
```

Or run the Python quickstart without installing into the environment:

```bash
cd examples/quickstart/py && PYTHONPATH=../../../sdks/py/src python main.py
```
