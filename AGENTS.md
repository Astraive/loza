# AGENTS.md

## Python Static Analysis & Quality Gates

Both `sdks/py` and `clients/python` enforce strict `ruff` and `mypy` checks in `.github/workflows/sdks-py.yml`. Run the exact CI commands locally before opening or updating a pull request.

### Python SDK (`sdks/py`)

Install the package and pinned dev tools:

```bash
cd sdks/py
pip install -e .
pip install -r requirements-dev.txt
```

Run lint, format check, type check, and tests:

```bash
cd sdks/py
ruff check src/loza/ tests/
ruff format --check src/loza/ tests/
mypy src/loza
python -m pytest --ignore=tests/test_e2e_live.py -v
python run_coverage.py
```

Run the Python conformance suite from `spec/`:

```bash
cd spec
python conformance/runner.py --sdk python --group all
```

### Python LQL Client (`clients/python`)

Install the package and pinned dev tools:

```bash
cd clients/python
pip install -e .
pip install pytest coverage ruff==0.17.6 mypy==2.4.1
```

Run lint, format check, type check, and tests:

```bash
cd clients/python
ruff check lql_client/ tests/
ruff format --check lql_client/ tests/
mypy lql_client/
python -m pytest -q
```
