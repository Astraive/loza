from __future__ import annotations

import gzip
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from loza.core.pipeline import Pipeline, RetryPolicy
from loza.sinks.httpbatch import HTTPBatchSink


def _start_server(handler_cls: type[BaseHTTPRequestHandler]):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_address[1]}/v1/events"
    return server, url


def _event(name: str) -> str:
    return json.dumps(
        {
            "schema_version": "v1",
            "event_version": "v1",
            "event_id": f"evt-{name}",
            "timestamp": "2026-01-01T00:00:00Z",
            "service": "checkout",
            "event": name,
            "kind": "event",
        }
    )


def test_httpbatch_sink_default_retries_executes_four_attempts_and_clamps_retry_after() -> None:
    attempts = {"count": 0}

    class RetryHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            attempts["count"] += 1
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            if attempts["count"] == 1:
                body = json.dumps({"request_id": "r1", "status": "rejected", "error": "rate_limited"}).encode()
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Retry-After", "60")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if attempts["count"] == 2:
                body = json.dumps(
                    {"request_id": "r2", "status": "rejected", "error": "rate_limited", "retry_after_ms": 60000}
                ).encode()
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            body = json.dumps(
                {"request_id": f"r{attempts['count']}", "status": "rejected", "error": "rate_limited"}
            ).encode()
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server, url = _start_server(RetryHandler)
    try:
        sink = HTTPBatchSink(
            url,
            service="checkout",
            base_delay=0.005,
            max_delay=0.025,
            batch_size=1,
            flush_interval_ms=0,
        )
        assert sink.retries == 3
        started = time.monotonic()
        with pytest.raises(RuntimeError, match="retryable"):
            sink.write(_event("retry.test"))
        elapsed = time.monotonic() - started
        assert attempts["count"] == 4
        assert elapsed < 0.5
    finally:
        server.shutdown()
        server.server_close()


def test_httpbatch_sink_buffers_and_flushes_by_size_and_timer() -> None:
    batches: list[list[str]] = []
    event_received = threading.Event()

    class CaptureHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            if self.headers.get("Content-Encoding") == "gzip":
                raw = gzip.decompress(raw)
            payload = json.loads(raw.decode("utf-8"))
            batches.append([e["event"] for e in payload["events"]])
            event_received.set()
            body = json.dumps({"request_id": "ok", "status": "accepted", "accepted": len(payload["events"])}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server, url = _start_server(CaptureHandler)
    try:
        sink = HTTPBatchSink(url, service="checkout", batch_size=3, flush_interval_ms=80)
        sink.write(_event("e1"))
        sink.write(_event("e2"))
        assert batches == []
        sink.write(_event("e3"))
        assert batches == [["e1", "e2", "e3"]]

        event_received.clear()
        sink.write(_event("e4"))
        assert len(batches) == 1
        assert event_received.wait(timeout=1.0)
        assert batches == [["e1", "e2", "e3"], ["e4"]]
        sink.close()
    finally:
        server.shutdown()
        server.server_close()


def test_pipeline_does_not_stack_retries_with_httpbatch_sink() -> None:
    attempts = {"count": 0}

    class Always429Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            attempts["count"] += 1
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            body = json.dumps({"request_id": "r", "status": "rejected", "error": "rate_limited"}).encode()
            self.send_response(429)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server, url = _start_server(Always429Handler)
    try:
        sink = HTTPBatchSink(url, service="checkout", retries=3, base_delay=0.001, max_delay=0.005)
        pipe = Pipeline([sink], retry_policy=RetryPolicy(max_attempts=3, base_delay=0.001, max_delay=0.005))
        pipe.write_sync(_event("no.stack"))
        assert attempts["count"] == 4
    finally:
        server.shutdown()
        server.server_close()
