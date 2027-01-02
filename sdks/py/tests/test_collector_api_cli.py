from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import loza


class _CollectorHandler(BaseHTTPRequestHandler):
    def _write(self, status: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        if self.path.startswith("/health"):
            self._write(200, {"status": "ok"})
            return
        if self.path.startswith("/ready"):
            self._write(200, {"status": "ready"})
            return
        if self.path.startswith("/version"):
            self._write(200, {"version": "0.2.0"})
            return
        if self.path.startswith("/status"):
            self._write(200, {"status": "ok"})
            return
        if self.path.startswith("/tail"):
            self._write(200, {"events": []})
            return
        if self.path.startswith("/dlq"):
            self._write(200, {"events": []})
            return
        if self.path.startswith("/sinks"):
            self._write(200, {"sinks": []})
            return
        self._write(404, {"error": "not_found"})

    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length > 0:
            _ = self.rfile.read(length)
        if self.path.startswith("/events"):
            self._write(200, {"accepted": 1, "rejected": 0, "invalid": 0})
            return
        if self.path.startswith("/validate"):
            self._write(200, {"valid": True})
            return
        if self.path.startswith("/query"):
            self._write(200, {"rows": []})
            return
        if self.path.startswith("/replay"):
            self._write(202, {"replayed": 1})
            return
        if self.path.startswith("/keys"):
            self._write(200, {"ok": True})
            return
        if self.path.startswith("/policy/validate"):
            self._write(200, {"valid": True, "errors": []})
            return
        if self.path.startswith("/schema/check"):
            self._write(200, {"valid": True})
            return
        if self.path.startswith("/schema/publish"):
            self._write(200, {"published": True})
            return
        if self.path.startswith("/retention/apply"):
            self._write(200, {"applied": True})
            return
        if self.path.startswith("/sinks/") and self.path.endswith("/test"):
            self._write(200, {"status": "healthy"})
            return
        if self.path.startswith("/dlq/") and self.path.endswith("/replay"):
            self._write(200, {"replayed": 1})
            return
        self._write(404, {"error": "not_found"})

    def do_DELETE(self):  # noqa: N802
        if self.path.startswith("/events/") or self.path.startswith("/keys/") or self.path.startswith("/dlq/"):
            self._write(200, {"deleted": 1, "revoked": True})
            return
        self._write(404, {"error": "not_found"})

    def log_message(self, format, *args):  # noqa: A003
        return


def _serve(handler):
    server = HTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def test_collector_client_family():
    server = _serve(_CollectorHandler)
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"
        cc = loza.CollectorClient(base + "/events")
        valid_event = {
            "schema_version": "v1",
            "event_version": "v1",
            "event_id": "evt_test_1",
            "timestamp": "2026-05-24T00:00:00Z",
            "service": "verification",
            "event": "verification.event",
            "kind": "event",
            "level": "info",
            "outcome": "success",
            "event_state": "finished",
        }
        assert cc.health() is True
        assert cc.ready() is True
        assert cc.version()["version"] == "0.2.0"
        assert cc.status()["status"] == "ok"
        assert cc.validate({"event": "verification"})["valid"] is True
        assert cc.ingest([json.dumps(valid_event)]).accepted >= 1
        assert isinstance(cc.query(query="select 1"), dict)
        assert isinstance(cc.tail(limit="1"), dict)
        assert isinstance(cc.delete(event_id="evt_1"), dict)
        assert isinstance(cc.replay(event_ids=["evt_1"]), dict)
        assert isinstance(cc.dlq_list(limit="1"), dict)
        assert isinstance(cc.dlq_read("dlq_1"), dict)
        assert isinstance(cc.dlq_replay("dlq_1"), dict)
        assert isinstance(cc.keys_create(name="key"), dict)
        assert isinstance(cc.keys_revoke("key_1"), dict)
        assert isinstance(cc.keys_rotate("key_1"), dict)
        assert isinstance(cc.sinks_list(), dict)
        assert isinstance(cc.sinks_test("stdout"), dict)
        assert cc.policy_validate({"sample_rate": 1.0})["valid"] is True
        assert cc.schema_check({"event": "verification"})["valid"] is True
        assert cc.schema_publish({"schema": "v1"})["published"] is True
        assert cc.retention_apply({"days": 1})["applied"] is True
    finally:
        server.shutdown()
        server.server_close()


def test_cortex_client_family():
    cortex = loza.CortexClient("http://localhost:9312")
    assert hasattr(cortex, "health")
    assert hasattr(cortex, "ready")
    assert hasattr(cortex, "reconstruct")
    assert hasattr(cortex, "service_graph")
    assert hasattr(cortex, "incident_graph")


def test_tail_lines_uses_base_url_for_ingest_endpoints():
    captured: list[tuple[str, str | None]] = []

    class _TailHandler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            captured.append((self.path, self.headers.get("Authorization")))
            if self.path.startswith("/tail"):
                body = b'{"event":"tail.ok"}\n'
                self.send_response(200)
                self.send_header("Content-Type", "application/x-ndjson")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, format, *args):  # noqa: A003
            return

    server = _serve(_TailHandler)
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"

        events_client = loza.CollectorClient(f"{base}/events", api_key="py-secret")
        assert list(events_client.tail_lines(service="payments", kind="event")) == [{"event": "tail.ok"}]

        ingest_client = loza.CollectorClient(f"{base}/ingest", api_key="py-secret")
        assert list(ingest_client.tail_lines()) == [{"event": "tail.ok"}]

        assert captured == [
            ("/tail?service=payments&kind=event", "Bearer py-secret"),
            ("/tail", "Bearer py-secret"),
        ]
    finally:
        server.shutdown()
        server.server_close()


def test_collector_client_scoping_lql_gzip_dlq_replay_all_and_response_cap():
    import gzip
    import pytest
    from loza.generated.spec_contract import MAX_COLLECTOR_RESPONSE_BYTES

    recorded: list[tuple[str, str, str | None, str | None, bytes]] = []

    class _ScopedHandler(BaseHTTPRequestHandler):
        def _write(self, status: int, body: bytes, content_type: str = "application/json"):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _record(self) -> bytes:
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw = self.rfile.read(length) if length > 0 else b""
            recorded.append(
                (
                    self.command,
                    self.path,
                    self.headers.get("Content-Type"),
                    self.headers.get("Content-Encoding"),
                    raw,
                )
            )
            return raw

        def do_GET(self):  # noqa: N802
            self._record()
            if self.path == "/collectors/prod-east/tail?limit=oversized":
                self._write(200, b"x" * (MAX_COLLECTOR_RESPONSE_BYTES + 128))
                return
            if self.path in {"/health", "/ready", "/version"}:
                self._write(200, json.dumps({"status": "ok", "version": "1.0.0"}).encode())
                return
            if self.path in {
                "/dlq",
                "/collectors/prod-east/sinks",
                "/collectors/prod-east/status",
                "/collectors/prod-east/tail",
            }:
                self._write(200, json.dumps({"status": "ok", "ok": True}).encode())
                return
            self._write(404, json.dumps({"error": "not_found"}).encode())

        def do_POST(self):  # noqa: N802
            raw = self._record()
            if self.path == "/collectors/prod-east/events":
                if self.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                payload = json.loads(raw.decode("utf-8"))
                assert payload["api_version"] == "v1"
                assert isinstance(payload["events"], list)
                self._write(200, json.dumps({"accepted": len(payload["events"]), "rejected": 0, "invalid": 0}).encode())
                return
            if self.path == "/collectors/prod-east/lql/query":
                self._write(200, json.dumps({"events": [], "total": 0}).encode())
                return
            if self.path in {
                "/dlq/replay",
                "/dlq/dlq_1/replay",
                "/retention/apply",
                "/replay",
                "/schema/publish",
                "/collectors/prod-east/keys",
            }:
                self._write(200, json.dumps({"ok": True}).encode())
                return
            self._write(404, json.dumps({"error": "not_found"}).encode())

        def do_DELETE(self):  # noqa: N802
            self._record()
            if self.path in {
                "/collectors/prod-east/events/evt_1",
                "/collectors/prod-east/keys/key_1",
                "/dlq/dlq_1",
            }:
                self._write(200, json.dumps({"ok": True}).encode())
                return
            self._write(404, json.dumps({"error": "not_found"}).encode())

        def log_message(self, format, *args):  # noqa: A003
            return

    server = _serve(_ScopedHandler)
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"
        cc = loza.CollectorClient(
            base,
            collector_name="prod-east",
            enable_compression=True,
        )

        # Public & global routes must remain unscoped.
        assert cc.health() is True
        assert cc.ready() is True
        assert cc.version()["version"] == "1.0.0"
        assert cc.dlq_list()["ok"] is True
        assert cc.dlq_replay("dlq_1")["ok"] is True
        assert cc.dlq_replay_all()["ok"] is True
        assert cc.retention_apply({"days": 7})["ok"] is True
        assert cc.replay(event_ids=["evt_1"])["ok"] is True

        # Data routes must be scoped under /collectors/prod-east/...
        assert cc.status()["status"] == "ok"
        assert cc.sinks_list()["ok"] is True
        assert cc.keys_create(name="k")["ok"] is True
        assert cc.keys_revoke("key_1")["ok"] is True
        assert cc.schema_publish({"schema": "v1"})["ok"] is True
        valid_event = {
            "schema_version": "v1",
            "event_version": "v1",
            "event_id": "evt_test_scoped_1",
            "timestamp": "2026-05-24T00:00:00Z",
            "service": "svc",
            "event": "verification.event",
            "kind": "event",
            "level": "info",
            "outcome": "success",
            "event_state": "finished",
        }
        res = cc.send_batch([json.dumps(valid_event)])
        assert res.accepted == 1
        assert cc.query_lql("service = 'svc'", limit=10)["total"] == 0
        assert cc.delete(event_id="evt_1")["ok"] is True

        # Verify gzip was sent on send_batch
        events_reqs = [r for r in recorded if r[1] == "/collectors/prod-east/events"]
        assert len(events_reqs) == 1
        assert events_reqs[0][3] == "gzip"

        # Verify 10 MiB response cap rejects oversized bodies.
        with pytest.raises(ValueError, match="exceeds"):
            cc.tail(limit="oversized")
    finally:
        server.shutdown()
        server.server_close()
