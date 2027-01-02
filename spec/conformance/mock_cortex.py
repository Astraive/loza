#!/usr/bin/env python3
"""Lightweight mock Cortex HTTP server for cross-SDK conformance testing.

Implements the canonical Cortex HTTP contract:
- Auth via ``X-API-Key: <key>`` or ``Authorization: Bearer <key>`` (rejects legacy
  ``x-loza-api-key``).
- ``GET /healthz`` -> HTTP 200 ``text/plain`` ``OK``
- ``GET /readyz`` -> HTTP 200 ``application/json`` ``{"status":"ready","checks":{...}}``
- ``GET /metrics`` -> HTTP 200 Prometheus text (works with or without auth)
- ``POST /reconstruct`` and ``POST /incidents/{id}/reconstruct?mode=...``
- ``GET /graph/service/{service}?depth=...`` and ``GET /graph/incident/{id}?depth=...``
  returning canonical ``from_node_id``/``to_node_id`` edges
- ``POST /feedback/remediation`` (204 empty), ``POST /feedback/incident`` (200 empty),
  and ``POST /events/batch`` (202 empty)
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse


@dataclass
class RecordedCortexRequest:
    method: str
    path: str
    query: dict[str, list[str]]
    headers: dict[str, str]
    body: bytes = b""


@dataclass
class MockCortexState:
    expected_api_key: str = "test-cortex-key"
    mode: str = "healthy"  # "healthy" | "unhealthy" | "malformed"
    requests: list[RecordedCortexRequest] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self, req: RecordedCortexRequest) -> None:
        with self.lock:
            self.requests.append(req)

    def snapshot(self) -> list[RecordedCortexRequest]:
        with self.lock:
            return list(self.requests)


class MockCortexServer:
    """Context-managed loopback mock Cortex server."""

    def __init__(
        self,
        *,
        expected_api_key: str = "test-cortex-key",
        mode: str = "healthy",
    ) -> None:
        self.state = MockCortexState(expected_api_key=expected_api_key, mode=mode)
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self.url: str = ""

    def start(self) -> str:
        state = self.state

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _read_body(self) -> bytes:
                length = int(self.headers.get("Content-Length", "0") or "0")
                return self.rfile.read(length) if length > 0 else b""

            def _record(self, body: bytes) -> tuple[str, dict[str, list[str]], dict[str, str]]:
                parsed = urlparse(self.path)
                query = parse_qs(parsed.query)
                headers = {k.lower(): v for k, v in self.headers.items()}
                state.record(
                    RecordedCortexRequest(
                        method=self.command,
                        path=parsed.path,
                        query=query,
                        headers=headers,
                        body=body,
                    )
                )
                return parsed.path, query, headers

            def _check_auth(self, headers: dict[str, str], *, required: bool) -> bool:
                # Explicitly reject legacy x-loza-api-key header.
                if "x-loza-api-key" in headers:
                    self._send_json(401, {"error": "legacy x-loza-api-key header is not accepted"})
                    return False
                if not required:
                    return True
                api_key = headers.get("x-api-key", "")
                auth = headers.get("authorization", "")
                expected = state.expected_api_key
                if api_key == expected or auth == f"Bearer {expected}":
                    return True
                self._send_json(401, {"error": "unauthorized"})
                return False

            def _send_text(self, status: int, body: str, content_type: str = "text/plain; charset=utf-8") -> None:
                raw = body.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _send_json(self, status: int, payload: Any) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _send_empty(self, status: int) -> None:
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self) -> None:
                path, _query, headers = self._record(b"")
                if path == "/healthz":
                    if not self._check_auth(headers, required=False):
                        return
                    if state.mode == "unhealthy":
                        self._send_text(503, "unhealthy")
                    elif state.mode == "malformed":
                        self._send_json(200, {"status": "ok"})
                    else:
                        self._send_text(200, "OK")
                    return

                if path == "/readyz":
                    if not self._check_auth(headers, required=False):
                        return
                    if state.mode == "unhealthy":
                        self._send_json(503, {"status": "not_ready", "checks": {"store": "down"}})
                    elif state.mode == "malformed":
                        self._send_json(200, {"status": "ok", "ready": True})
                    else:
                        self._send_json(200, {"status": "ready", "checks": {"store": "ok"}})
                    return

                if path == "/metrics":
                    if not self._check_auth(headers, required=False):
                        return
                    self._send_text(
                        200,
                        "# HELP cortex_requests_total Total requests\n"
                        "# TYPE cortex_requests_total counter\n"
                        "cortex_requests_total 7\n",
                        content_type="text/plain; version=0.0.4",
                    )
                    return

                if path.startswith("/graph/service/") or path.startswith("/graph/incident/"):
                    if not self._check_auth(headers, required=True):
                        return
                    self._send_json(
                        200,
                        {
                            "nodes": [
                                {"id": " svc-a ", "type": "service"},
                                {"id": "svc-b", "type": "service"},
                            ],
                            "edges": [
                                {
                                    "from_node_id": "svc-a",
                                    "to_node_id": "svc-b",
                                    "type": "depends_on",
                                }
                            ],
                        },
                    )
                    return

                self._send_json(404, {"error": f"unknown route: {path}"})

            def do_POST(self) -> None:
                body = self._read_body()
                path, _query, headers = self._record(body)
                if not self._check_auth(headers, required=True):
                    return

                if path == "/reconstruct" or (
                    path.startswith("/incidents/") and path.endswith("/reconstruct")
                ):
                    self._send_json(
                        200,
                        {
                            "incident_id": " inc-100 ",
                            "timestamp": "2026-05-20T00:00:00Z",
                            "causal_chain": [{"cause": "deploy", "effect": "latency"}],
                            "related_services": [" checkout ", "payments"],
                            "similar_incidents": [
                                {"incident_id": "inc-1"},
                                {"incident_id": "inc-2"},
                                {"incident_id": "inc-3"},
                            ],
                            "confidence": 1.5,
                        },
                    )
                    return

                if path == "/feedback/remediation":
                    self._send_empty(204)
                    return

                if path == "/feedback/incident":
                    self._send_empty(200)
                    return

                if path == "/events/batch":
                    self._send_empty(202)
                    return

                self._send_json(404, {"error": f"unknown route: {path}"})

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        host, port = self._server.server_address[:2]
        self.url = f"http://{host}:{port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self.url

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> MockCortexServer:
        self.start()
        return self

    def __exit__(self, *_args: object) -> None:
        self.stop()
