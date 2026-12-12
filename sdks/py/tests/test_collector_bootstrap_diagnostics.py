from __future__ import annotations

import io
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread

import loza
from loza.core.config import Config
from loza.core.diagnostics import StderrDiagnostics
from loza.core.logger import Logger
from loza.core.pipeline import Pipeline, RetryPolicy
from loza.sinks.httpbatch import HTTPBatchSink


class _CaptureServer:
    def __init__(self, status_code: int = 202, body: bytes = b'{"status":"accepted","accepted":1}') -> None:
        self.requests: list[tuple[str, str | None]] = []
        self.status_code = status_code
        self.body = body

        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                outer.requests.append((self.path, self.headers.get("Authorization")))
                self.send_response(outer.status_code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(outer.body)

            def log_message(self, format: str, *args: object) -> None:
                return

        self._server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_port}"
        self._thread = Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def test_production_auto_discovers_loza_api_key(monkeypatch) -> None:
    secret_key = "lz_sec_live_py_auto_key"
    monkeypatch.setenv("LOZA_API_KEY", secret_key)
    server = _CaptureServer()
    try:
        logger = Logger(Config.production("checkout").with_collector_endpoint(server.url).with_silent_errors(True))
        assert len(logger._config.sinks) == 1
        assert isinstance(logger._config.sinks[0], HTTPBatchSink)

        ctx = logger.start_event(loza.Params(event="checkout.request"))
        logger.finish(ctx, "success")
        logger.emit(ctx)
        logger.shutdown()

        assert server.requests
        path, auth = server.requests[0]
        assert path == "/events"
        assert auth == f"Bearer {secret_key}"
    finally:
        server.close()


def test_basic_auth_not_overridden_by_env_api_key(monkeypatch) -> None:
    monkeypatch.setenv("LOZA_API_KEY", "lz_sec_live_ignored")
    logger = Logger(
        Config.production("checkout").with_collector_endpoint("http://127.0.0.1:9308").with_basic_auth("user", "pass")
    )
    sink = logger._config.sinks[0]
    assert isinstance(sink, HTTPBatchSink)
    assert sink.api_key == ""
    assert sink.username == "user"
    logger.shutdown()


def test_test_preset_does_not_install_http_sink(monkeypatch) -> None:
    monkeypatch.setenv("LOZA_API_KEY", "lz_sec_live_unused")
    logger = Logger(Config.test("checkout").with_collector_endpoint("http://127.0.0.1:9308"))
    assert logger._config.sinks == []


def test_stderr_diagnostics_rate_limit_formatting_and_redaction(monkeypatch) -> None:
    secret_key = "lz_sec_live_py_secret_token"
    monkeypatch.setenv("LOZA_API_KEY", secret_key)
    monkeypatch.delenv("LOZA_SILENT_ERRORS", raising=False)

    now = [100.0]
    buf = io.StringIO()
    diag = StderrDiagnostics(
        environment="production",
        silent=False,
        interval_seconds=30.0,
        stream=buf,
        clock=lambda: now[0],
    )

    diag.report(RuntimeError(f"HTTP 401 unauthorized for Bearer {secret_key}"))
    first = buf.getvalue()
    assert "[loza-py]" in first
    assert "401" in first
    assert "LOZA_API_KEY" in first
    assert secret_key not in first

    buf.seek(0)
    buf.truncate(0)
    now[0] += 5.0
    diag.report(RuntimeError("HTTP 401 unauthorized"))
    now[0] += 10.0
    diag.report(RuntimeError("HTTP 401 unauthorized"))
    assert buf.getvalue() == ""

    now[0] += 20.0
    diag.report(ConnectionRefusedError("Connection refused"))
    second = buf.getvalue()
    assert "2 failures suppressed" in second
    assert "collector is running and reachable" in second


def test_stderr_diagnostics_suppression(monkeypatch) -> None:
    buf = io.StringIO()

    # Test environment
    StderrDiagnostics(environment="test", silent=False, stream=buf).report(RuntimeError("HTTP 401"))
    assert buf.getvalue() == ""

    # Config silent_errors=True
    StderrDiagnostics(environment="production", silent=True, stream=buf).report(RuntimeError("HTTP 401"))
    assert buf.getvalue() == ""

    # Env LOZA_SILENT_ERRORS=true
    monkeypatch.setenv("LOZA_SILENT_ERRORS", "true")
    StderrDiagnostics(environment="production", silent=False, stream=buf).report(RuntimeError("HTTP 401"))
    assert buf.getvalue() == ""


def test_pipeline_falls_back_to_stderr_and_respects_custom_handler(monkeypatch, capsys) -> None:
    monkeypatch.delenv("LOZA_SILENT_ERRORS", raising=False)

    class FailingSink:
        def write(self, encoded: str) -> None:
            raise RuntimeError("HTTP 401 unauthorized")

    p = Pipeline(
        [FailingSink()],
        retry_policy=RetryPolicy(max_attempts=1, base_delay=0.0, max_delay=0.0),
        environment="production",
    )
    p.write_sync('{"event":"test"}')
    captured = capsys.readouterr()
    assert "[loza-py]" in captured.err
    assert "401" in captured.err

    seen: list[Exception] = []
    p2 = Pipeline(
        [FailingSink()],
        retry_policy=RetryPolicy(max_attempts=1, base_delay=0.0, max_delay=0.0),
        error_handler=seen.append,
        environment="production",
    )
    p2.write_sync('{"event":"test"}')
    captured2 = capsys.readouterr()
    assert len(seen) == 1
    assert captured2.err == ""
