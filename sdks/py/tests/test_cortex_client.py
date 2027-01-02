from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

from loza.cortex.client import CortexClient
from loza.cortex.models import (
    GraphView,
    IncidentContext,
    Remediation,
    RemediationFeedback,
)
from loza.cortex.normalize import (
    normalize_graph_view,
    normalize_incident_context,
    normalize_remediation,
    normalize_remediation_feedback,
)
from loza.cortex.validate import (
    validate_graph_view,
    validate_incident_context,
    validate_remediation,
    validate_remediation_feedback,
)


def _start_server(handler_cls: type[BaseHTTPRequestHandler]) -> tuple[HTTPServer, str]:
    server = HTTPServer(("127.0.0.1", 0), handler_cls)
    host, port = server.server_address[:2]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://{host}:{port}"


def test_endpoint_security_validation() -> None:
    with pytest.raises(ValueError, match="http"):
        CortexClient("ftp://cortex.example")

    with pytest.raises(ValueError, match="credentials"):
        CortexClient("https://user:pass@cortex.example")

    with pytest.raises(ValueError, match="HTTPS"):
        CortexClient("http://cortex.example:9308", api_key="secret")

    # Loopback HTTP with API key and HTTPS with API key are allowed.
    CortexClient("http://127.0.0.1:9308", api_key="secret")
    CortexClient("http://localhost:9308", api_key="secret")
    CortexClient("http://[::1]:9308", api_key="secret")
    CortexClient("https://cortex.example", api_key="secret")


def test_auth_headers_and_routes() -> None:
    recorded: list[tuple[str, str, dict[str, list[str]], dict[str, str]]] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _capture(self) -> tuple[str, dict[str, list[str]]]:
            parsed = urlparse(self.path)
            headers = {k.lower(): v for k, v in self.headers.items()}
            recorded.append((self.command, parsed.path, parse_qs(parsed.query), headers))
            return parsed.path, parse_qs(parsed.query)

        def do_GET(self) -> None:
            path, _ = self._capture()
            if path == "/healthz":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.end_headers()
                self.wfile.write(b"OK")
            elif path == "/readyz":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"status":"ready","checks":{}}')
            elif path == "/metrics":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.end_headers()
                self.wfile.write(b"cortex_up 1\n")
            elif path == "/incidents/inc-42/reconstruct":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(
                    json.dumps(
                        {
                            "incident_id": " inc-42 ",
                            "timestamp": "",
                            "confidence": 1.5,
                            "related_services": [" api "],
                        }
                    ).encode("utf-8")
                )
            elif path.startswith("/graph/service/"):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(
                    json.dumps(
                        {
                            "nodes": [{"id": " svc-a "}],
                            "edges": [{"from_node_id": "svc-a", "to_node_id": "svc-b"}],
                        }
                    ).encode("utf-8")
                )
            else:
                self.send_response(404)
                self.end_headers()

        def do_POST(self) -> None:
            path, _ = self._capture()
            length = int(self.headers.get("Content-Length", "0"))
            if length:
                self.rfile.read(length)
            if path == "/incidents/inc-42/reconstruct":
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(
                    json.dumps(
                        {
                            "incident_id": " inc-42 ",
                            "timestamp": "",
                            "confidence": 1.5,
                            "related_services": [" api "],
                        }
                    ).encode("utf-8")
                )
            elif path == "/feedback/remediation":
                self.send_response(204)
                self.end_headers()
            elif path == "/feedback/incident":
                self.send_response(200)
                self.end_headers()
            else:
                self.send_response(404)
                self.end_headers()

    server, base_url = _start_server(Handler)
    try:
        client = CortexClient(base_url, api_key="key-123")
        assert client.health() is True
        assert client.ready() is True
        assert "cortex_up 1" in client.metrics()

        ctx = client.reconstruct_incident("inc-42", mode="deep")
        assert ctx.incident_id == "inc-42"
        assert ctx.confidence == 1.0
        assert ctx.related_services == ["api"]
        assert ctx.timestamp != ""

        graph = client.service_graph("svc-a", depth=2)
        assert graph.nodes[0]["id"] == "svc-a"

        client.record_remediation(Remediation(incident_id=" inc-42 ", action=" rollback "))
        client.record_feedback(RemediationFeedback(remediation_id="rem-1", incident_id="inc-42", outcome="success"))

        # Verify default X-API-Key header and mode query param.
        assert recorded[0][3].get("x-api-key") == "key-123"
        assert recorded[2][1] == "/metrics"
        assert recorded[2][3].get("x-api-key") == "key-123"
        assert recorded[3][1] == "/incidents/inc-42/reconstruct"
        assert recorded[3][2] == {"mode": ["deep"]}

        # Verify Authorization: Bearer formatting.
        bearer_client = CortexClient(base_url, api_key="tok-abc", auth_header="Authorization")
        assert bearer_client.health() is True
        assert recorded[-1][3].get("authorization") == "Bearer tok-abc"

        prefixed_client = CortexClient(base_url, api_key="Bearer tok-xyz", auth_header="Authorization")
        assert prefixed_client.health() is True
        assert recorded[-1][3].get("authorization") == "Bearer tok-xyz"

        # Unauthenticated metrics still works.
        unauth_client = CortexClient(base_url)
        assert "cortex_up 1" in unauth_client.metrics()
        assert "x-api-key" not in recorded[-1][3]
    finally:
        server.shutdown()
        server.server_close()


def test_normalize_and_validate_models() -> None:
    ctx = IncidentContext(incident_id=" inc-1 ", timestamp="", confidence=2.0)
    normalize_incident_context(ctx)
    assert ctx.incident_id == "inc-1"
    assert ctx.confidence == 1.0
    assert ctx.timestamp != ""
    validate_incident_context(ctx)

    with pytest.raises(ValueError):
        validate_incident_context(IncidentContext(incident_id="", timestamp="now"))

    graph_canonical = GraphView(
        nodes=[{"id": " svc-a "}],
        edges=[{"from_node_id": "svc-a", "to_node_id": "svc-b"}],
    )
    normalize_graph_view(graph_canonical)
    assert graph_canonical.nodes[0]["id"] == "svc-a"
    validate_graph_view(graph_canonical)

    graph_legacy = GraphView(
        nodes=[{"id": "svc-a"}],
        edges=[{"source": "svc-a", "target": "svc-b"}],
    )
    validate_graph_view(graph_legacy)

    with pytest.raises(ValueError):
        validate_graph_view(GraphView(nodes=[{}], edges=[]))

    rem = Remediation(incident_id=" inc-1 ", action=" restart ")
    normalize_remediation(rem)
    assert rem.incident_id == "inc-1"
    assert rem.action == "restart"
    validate_remediation(rem)

    with pytest.raises(ValueError):
        validate_remediation(Remediation(incident_id="", action="restart"))

    fb = RemediationFeedback(remediation_id=" r1 ", incident_id=" inc-1 ", outcome=" success ")
    normalize_remediation_feedback(fb)
    assert fb.remediation_id == "r1"
    validate_remediation_feedback(fb)

    with pytest.raises(ValueError):
        validate_remediation_feedback(RemediationFeedback(remediation_id="", incident_id="inc-1", outcome="success"))
