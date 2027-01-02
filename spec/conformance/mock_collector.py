from __future__ import annotations

import gzip
import json
import socket
import threading
import time
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "collector-responses"


@dataclass
class RecordedRequest:
    path: str
    headers: dict[str, str]
    raw_body: bytes
    decoded_body: bytes
    timestamp: float


class MockCollectorServer:
    """In-process deterministic HTTP mock collector for cross-SDK transport conformance."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.requests: dict[str, list[RecordedRequest]] = {}
        self.partial_quarantined = json.loads(
            (FIXTURE_DIR / "partial_quarantined.json").read_text(encoding="utf-8")
        )
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length)
                headers_lower = {k.lower(): v for k, v in self.headers.items()}
                if headers_lower.get("content-encoding", "").lower() == "gzip":
                    try:
                        decoded_body = gzip.decompress(raw_body)
                    except Exception:
                        decoded_body = b""
                else:
                    decoded_body = raw_body

                rec = RecordedRequest(
                    path=self.path,
                    headers=headers_lower,
                    raw_body=raw_body,
                    decoded_body=decoded_body,
                    timestamp=time.monotonic(),
                )
                with parent._lock:
                    bucket = parent.requests.setdefault(self.path, [])
                    bucket.append(rec)
                    attempt = len(bucket)

                status, resp_headers, body = parent._route(self.path, attempt, decoded_body)
                try:
                    self.send_response(status)
                    for k, v in resp_headers.items():
                        self.send_header(k, v)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    return

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        host, port = self._server.server_address
        self.base_url = f"http://{host}:{port}"

    def _route(
        self, path: str, attempt: int, decoded_body: bytes
    ) -> tuple[int, dict[str, str], bytes]:
        if path in (
            "/v1/events/default",
            "/v1/events/ndjson",
            "/v1/events/batch",
            "/v1/events/drop-oldest",
            "/v1/events/drop-newest",
            "/v1/events/overflow-error",
            "/v1/events/overflow-block",
            "/v1/events/post-close-1",
            "/v1/events/post-close-batched",
            "/v1/events/empty-service",
        ):
            accepted = 1
            try:
                if path == "/v1/events/ndjson":
                    lines = [ln for ln in decoded_body.decode("utf-8").splitlines() if ln.strip()]
                    accepted = max(1, len(lines))
                else:
                    parsed = json.loads(decoded_body.decode("utf-8"))
                    if isinstance(parsed, dict) and isinstance(parsed.get("events"), list):
                        accepted = len(parsed["events"])
            except Exception:
                pass
            body = json.dumps(
                {
                    "request_id": f"req-{attempt}",
                    "status": "accepted",
                    "accepted": accepted,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/slow":
            time.sleep(0.5)
            body = json.dumps(
                {
                    "request_id": f"req-slow-{attempt}",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/retry-backoff":
            if attempt == 1:
                body = json.dumps(
                    {"request_id": "req-backoff-1", "status": "rejected", "error": "temporarily_unavailable"}
                ).encode("utf-8")
                return 503, {"Content-Type": "application/json"}, body
            body = json.dumps(
                {
                    "request_id": f"req-backoff-{attempt}",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/fail-then-ok":
            if attempt == 1:
                body = json.dumps(
                    {"request_id": "req-requeue-1", "status": "rejected", "error": "collector_error"}
                ).encode("utf-8")
                return 500, {"Content-Type": "application/json"}, body
            accepted = 1
            try:
                parsed = json.loads(decoded_body.decode("utf-8"))
                if isinstance(parsed, dict) and isinstance(parsed.get("events"), list):
                    accepted = len(parsed["events"])
            except Exception:
                pass
            body = json.dumps(
                {
                    "request_id": f"req-requeue-{attempt}",
                    "status": "accepted",
                    "accepted": accepted,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/retry-429":
            if attempt == 1:
                body = json.dumps(
                    {"request_id": "req-429-1", "status": "rejected", "error": "rate_limited"}
                ).encode("utf-8")
                return 429, {"Content-Type": "application/json", "Retry-After": "60"}, body
            if attempt == 2:
                body = json.dumps(
                    {
                        "request_id": "req-429-2",
                        "status": "rejected",
                        "error": "rate_limited",
                        "retry_after_ms": 60000,
                    }
                ).encode("utf-8")
                return 429, {"Content-Type": "application/json"}, body
            body = json.dumps(
                {
                    "request_id": f"req-429-{attempt}",
                    "status": "rejected",
                    "error": "rate_limited",
                    "retry_after_ms": 10,
                }
            ).encode("utf-8")
            return 429, {"Content-Type": "application/json"}, body

        if path == "/v1/events/retry-207":
            if attempt == 1:
                body = json.dumps(
                    {
                        "request_id": "req-207-1",
                        "status": "partial",
                        "accepted": 0,
                        "rejected": 1,
                        "invalid": 0,
                        "acks": [
                            {
                                "index": 0,
                                "event_id": "evt-retry-207",
                                "status": "retryable",
                                "retryable": True,
                                "reason": "queue_busy",
                            }
                        ],
                    }
                ).encode("utf-8")
                return 207, {"Content-Type": "application/json"}, body
            body = json.dumps(
                {
                    "request_id": "req-207-2",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/partial-invalid":
            body = json.dumps(
                {
                    "request_id": "req-partial-invalid",
                    "status": "partial",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 1,
                    "acks": [
                        {
                            "index": 1,
                            "event_id": "evt-bad",
                            "status": "invalid",
                            "retryable": False,
                            "reason": "missing_event",
                        }
                    ],
                }
            ).encode("utf-8")
            return 207, {"Content-Type": "application/json"}, body

        if path == "/v1/events/partial-quarantined":
            status = int(self.partial_quarantined.get("http_status", 207))
            body = json.dumps(self.partial_quarantined["response"]).encode("utf-8")
            return status, {"Content-Type": "application/json"}, body

        if path == "/v1/events/malformed-202":
            return 202, {"Content-Type": "application/json"}, b"not-json"

        if path == "/v1/events/default-retry":
            if attempt == 1:
                body = json.dumps(
                    {"request_id": "req-default-retry-1", "status": "rejected", "error": "temporarily_unavailable"}
                ).encode("utf-8")
                return 503, {"Content-Type": "application/json"}, body
            body = json.dumps(
                {
                    "request_id": f"req-default-retry-{attempt}",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/zero-retries":
            body = json.dumps(
                {"request_id": f"req-zero-retries-{attempt}", "status": "rejected", "error": "temporarily_unavailable"}
            ).encode("utf-8")
            return 503, {"Content-Type": "application/json"}, body

        if path == "/v1/events/non-json-429":
            if attempt == 1:
                return (
                    429,
                    {"Content-Type": "text/html"},
                    b"<html><body><h1>429 Too Many Requests</h1></body></html>",
                )
            body = json.dumps(
                {
                    "request_id": f"req-non-json-429-{attempt}",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/non-json-503":
            if attempt == 1:
                return (
                    503,
                    {"Content-Type": "text/html"},
                    b"<html><body><h1>503 Service Temporarily Unavailable</h1></body></html>",
                )
            body = json.dumps(
                {
                    "request_id": f"req-non-json-503-{attempt}",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        if path == "/v1/events/jitter":
            if attempt <= 3:
                body = json.dumps(
                    {"request_id": f"req-jitter-{attempt}", "status": "rejected", "error": "temporarily_unavailable"}
                ).encode("utf-8")
                return 503, {"Content-Type": "application/json"}, body
            body = json.dumps(
                {
                    "request_id": f"req-jitter-{attempt}",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            return 200, {"Content-Type": "application/json"}, body

        return 404, {"Content-Type": "application/json"}, b'{"error":"not_found"}'

    def recorded(self, path: str) -> list[RecordedRequest]:
        with self._lock:
            return list(self.requests.get(path, []))

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def allocate_dead_endpoint() -> str:
    """Reserve and immediately close a localhost TCP port for connection-refused tests."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"http://127.0.0.1:{port}/v1/events"
