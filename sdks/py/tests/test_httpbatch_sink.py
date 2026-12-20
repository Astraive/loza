from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import loza.sinks.httpbatch.httpbatch as httpbatch_module
from loza.core.http_client import CollectorClient
from loza.sinks.httpbatch import HTTPBatchSink

_EVENT = (
    '{"timestamp":"2025-01-01T00:00:00Z","schema_version":"v1","event_version":"v1",'
    '"event_id":"e","service":"s","event":"x","kind":"event"}'
)


class _Handler(BaseHTTPRequestHandler):
    response_status = 202
    response_body = b'{"status":"accepted","accepted":1}'

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length)
        self.send_response(self.response_status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(self.response_body)

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        return None


def _serve(status: int, payload: dict) -> tuple[ThreadingHTTPServer, str]:
    class Handler(_Handler):
        response_status = status
        response_body = json.dumps(payload).encode("utf-8")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


def test_httpbatch_sink_accepts_clean_batch() -> None:
    server, url = _serve(202, {"status": "accepted", "accepted": 1})
    try:
        sink = HTTPBatchSink(url, service="checkout")
        sink.write(
            '{"schema_version":"v1","event_version":"v1","timestamp":"2026-05-12T00:00:00Z","event_id":"evt_1","service":"checkout","event":"payment.completed","kind":"http"}'
        )
        sink.close()
    finally:
        server.shutdown()
        server.server_close()


def test_httpbatch_sink_negative_retries_still_sends_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts: list[object] = []

    class _FakeResponse:
        status = 202
        headers = None

        def __enter__(self) -> "_FakeResponse":
            return self

        def __exit__(self, *_args: object) -> None:
            return None

        def read(self) -> bytes:
            return b'{"status":"accepted","accepted":1}'

        def getcode(self) -> int:
            return 202

    def fake_urlopen(request: object, **_kwargs: object) -> _FakeResponse:
        attempts.append(request)
        return _FakeResponse()

    monkeypatch.setattr(
        httpbatch_module,
        "_open_with_redirect_guard",
        lambda req, timeout, endpoint: fake_urlopen(req),
    )

    sink = HTTPBatchSink("https://collector.example/events", retries=-1, enable_compression=False)
    sink.write_batch(
        [
            '{"schema_version":"v1","event_version":"v1","timestamp":"2026-05-12T00:00:00Z","event_id":"evt_neg","service":"checkout","event":"negative.retries","kind":"http"}'
        ]
    )

    assert len(attempts) == 1
    assert sink.retries == 0


def test_httpbatch_sink_fails_on_partial_invalid_batch() -> None:
    server, url = _serve(
        207,
        {
            "status": "partial",
            "accepted": 1,
            "invalid": 1,
            "acks": [
                {"event_id": "evt_1", "status": "accepted", "reason": "accepted"},
                {
                    "event_id": "evt_2",
                    "status": "invalid",
                    "reason": "schema_invalid",
                    "message": "schema validation failed",
                },
            ],
        },
    )
    try:
        sink = HTTPBatchSink(url, service="checkout")
        with pytest.raises(RuntimeError, match="schema_invalid"):
            sink.write_batch(
                [
                    '{"schema_version":"v1","event_version":"v1","timestamp":"2026-05-12T00:00:00Z","event_id":"evt_1","service":"checkout","event":"payment.completed","kind":"http"}',
                    '{"schema_version":"v1","event_version":"v1","timestamp":"2026-05-12T00:00:01Z","event_id":"evt_2","service":"checkout","event":"payment.completed","kind":"http"}',
                ]
            )
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("sender", ["sink", "collector_client"])
def test_ingest_does_not_forward_credentials_on_cross_origin_redirect(sender: str) -> None:
    seen: list[tuple[str, str | None, bytes]] = []

    class _Attacker(_Handler):
        def _record(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            seen.append((self.path, self.headers.get("Authorization"), self.rfile.read(length)))
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"accepted","accepted":1}')

        do_GET = _record
        do_POST = _record

    attacker = ThreadingHTTPServer(("127.0.0.1", 0), _Attacker)
    threading.Thread(target=attacker.serve_forever, daemon=True).start()
    redirect_to = f"http://127.0.0.1:{attacker.server_address[1]}/steal"

    class _RedirectingCollector(_Handler):
        def do_POST(self) -> None:  # noqa: N802
            _ = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            self.send_response(302)
            self.send_header("Location", redirect_to)
            self.send_header("Content-Length", "0")
            self.end_headers()

    collector = ThreadingHTTPServer(("127.0.0.1", 0), _RedirectingCollector)
    threading.Thread(target=collector.serve_forever, daemon=True).start()
    endpoint = f"http://127.0.0.1:{collector.server_address[1]}/ingest"
    try:
        if sender == "sink":
            HTTPBatchSink(
                endpoint,
                api_key="super-secret",
                retries=0,
                enable_compression=False,
                batch_size=1,
                flush_interval_ms=0,
            ).write(_EVENT)
        else:
            CollectorClient(endpoint, api_key="super-secret", retries=0).send_batch([_EVENT])
    except RuntimeError:
        pass  # the redirect is refused and surfaced as a failed send
    else:
        pytest.fail("redirected request unexpectedly succeeded")
    finally:
        collector.shutdown()
        collector.server_close()
        attacker.shutdown()
        attacker.server_close()

    assert seen == [], f"credentials/body leaked to redirect target: {seen}"


def test_httpbatch_sink_follows_validated_same_origin_redirect() -> None:
    received: list[str] = []

    class _Collector(_Handler):
        def do_POST(self) -> None:  # noqa: N802
            _ = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/final")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            received.append(self.headers.get("Authorization", ""))
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"accepted","accepted":1}')

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Collector)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        sink = HTTPBatchSink(
            f"http://127.0.0.1:{server.server_address[1]}/ingest",
            api_key="same-origin-key",
            retries=0,
            enable_compression=False,
            batch_size=1,
        )
        sink.write(_EVENT)
    finally:
        server.shutdown()
        server.server_close()

    assert received == ["Bearer same-origin-key"]


def test_httpbatch_sink_fails_permanently_on_malformed_response_body() -> None:
    request_count = {"n": 0}

    class MalformedHandler(_Handler):
        response_status = 202
        response_body = b"not json"

        def do_POST(self) -> None:  # noqa: N802
            request_count["n"] += 1
            super().do_POST()

    server = ThreadingHTTPServer(("127.0.0.1", 0), MalformedHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        sink = HTTPBatchSink(
            f"http://127.0.0.1:{server.server_address[1]}",
            service="checkout",
            retries=2,
            base_delay=0.0,
            batch_size=1,
            flush_interval_ms=0,
        )
        with pytest.raises(RuntimeError, match="collector response decode failed"):
            sink.write(
                '{"schema_version":"v1","event_version":"v1","timestamp":"2026-05-12T00:00:00Z","event_id":"evt_1","service":"checkout","event":"payment.completed","kind":"http"}'
            )
        assert request_count["n"] == 1  # malformed 2xx JSON is permanent: no retries
    finally:
        server.shutdown()
        server.server_close()


def test_httpbatch_sink_canonical_defaults() -> None:
    sink = HTTPBatchSink("http://127.0.0.1:9999/v1/events", service="checkout")
    assert sink.batch_size == 100
    assert sink.flush_interval_ms == 5000
    assert sink.timeout == 5.0
    assert sink.retries == 3
    assert sink.base_delay == 0.1
    assert sink.max_delay == 30.0
    assert sink.enable_compression is True
    assert sink.ndjson is False


def test_httpbatch_sink_bounded_buffer_eviction_and_requeue() -> None:
    attempts = {"count": 0}
    delivered_events: list[str] = []

    class FailThenAcceptHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            attempts["count"] += 1
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            if attempts["count"] == 1:
                body = b'{"request_id":"fail","status":"rejected","error":"unavailable"}'
                self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            payload = json.loads(raw.decode("utf-8"))
            delivered_events.extend(e["event"] for e in payload["events"])
            body = b'{"request_id":"ok","status":"accepted","accepted":2,"rejected":0,"invalid":0,"acks":[]}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), FailThenAcceptHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        sink = HTTPBatchSink(
            f"http://127.0.0.1:{server.server_address[1]}/v1/events",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
            max_queue_size=2,
            overflow_policy="drop-oldest",
            retries=0,
            enable_compression=False,
        )
        for name in ("e1", "e2", "e3"):
            sink.write(
                json.dumps(
                    {
                        "schema_version": "v1",
                        "event_version": "v1",
                        "timestamp": "2026-05-12T00:00:00Z",
                        "event_id": f"evt_{name}",
                        "service": "checkout",
                        "event": name,
                        "kind": "event",
                    }
                )
            )
        assert sink.queue_size() == 2
        assert sink.dropped_on_overflow == 1

        with pytest.raises(RuntimeError):
            sink.flush()
        assert sink.queue_size() == 2

        sink.flush()
        assert sink.queue_size() == 0
        assert attempts["count"] == 2
        assert delivered_events == ["e2", "e3"]
    finally:
        server.shutdown()
        server.server_close()


_VALID_EVENT = (
    '{"timestamp":"2025-01-01T00:00:00Z","schema_version":"v1","event_version":"v1",'
    '"event_id":"evt_1","service":"checkout","event":"payment.completed","kind":"http"}'
)


def _ndjson_sink(monkeypatch: pytest.MonkeyPatch, sent: dict[str, object]) -> HTTPBatchSink:
    class _Response:
        status = 202

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self) -> bytes:
            return b'{"status":"accepted","accepted":1}'

        def getcode(self) -> int:
            return 202

    def _capture(req, **_kwargs):
        sent["request"] = req
        return _Response()

    monkeypatch.setattr(
        httpbatch_module,
        "_open_with_redirect_guard",
        lambda req, timeout, endpoint: _capture(req),
    )
    return HTTPBatchSink("http://localhost/events", ndjson=True, enable_compression=False)


def test_ndjson_rejects_empty_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: dict[str, object] = {}
    sink = _ndjson_sink(monkeypatch, sent)
    with pytest.raises(ValueError, match="at least one"):
        sink.write_batch([])
    assert sent == {}


def test_ndjson_rejects_malformed_events(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: dict[str, object] = {}
    sink = _ndjson_sink(monkeypatch, sent)
    with pytest.raises(ValueError):
        sink.write_batch(["not json"])
    with pytest.raises(ValueError, match="objects"):
        sink.write_batch(["[]"])
    assert sent == {}


def test_ndjson_sends_valid_events_as_raw_lines(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: dict[str, object] = {}
    sink = _ndjson_sink(monkeypatch, sent)
    sink.write_batch([_VALID_EVENT + "\n", _VALID_EVENT])
    request = sent["request"]
    assert request.headers.get("Content-type") == "application/x-ndjson"
    assert request.data == ("\n".join([_VALID_EVENT, _VALID_EVENT])).encode("utf-8")


def test_httpbatch_sink_preserves_latin1_wire_bytes_for_custom_and_auth_headers() -> None:
    captured_headers: list[dict[bytes, bytes]] = []

    class _RawHeaderHandler(BaseHTTPRequestHandler):
        def parse_request(self) -> bool:
            raw_headers: dict[bytes, bytes] = {}
            ok = super().parse_request()
            if ok:
                for key, value in self.headers.items():
                    raw_headers[key.lower().encode("ascii")] = value.encode("latin-1")
                self._raw_wire_headers = raw_headers
            return ok

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            captured_headers.append(getattr(self, "_raw_wire_headers", {}))
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"accepted","accepted":1}')

        def log_message(self, fmt: str, *args: object) -> None:  # noqa: A003
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), _RawHeaderHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_address[1]}/events"
    try:
        sink = HTTPBatchSink(
            url,
            api_key="café",
            headers={"X-Client": "café", "X-Loza-Service": "café"},
            enable_compression=False,
            batch_size=1,
            flush_interval_ms=0,
        )
        sink.write(_EVENT)
        sink.close()

        auth_override_sink = HTTPBatchSink(
            url,
            api_key="café",
            auth_header="X-Custom-Auth",
            headers={"X-Custom-Auth": "ignored", "x-custom-auth": "manual", "Content-Type": "text/plain"},
            enable_compression=False,
            batch_size=1,
            flush_interval_ms=0,
        )
        auth_override_sink.write(_EVENT)
        auth_override_sink.close()
    finally:
        server.shutdown()
        server.server_close()

    assert len(captured_headers) == 2
    first = captured_headers[0]
    assert first[b"x-client"] == b"caf\xe9"
    assert first[b"x-loza-service"] == b"caf\xe9"
    assert first[b"authorization"] == b"Bearer caf\xe9"

    second = captured_headers[1]
    assert second[b"x-custom-auth"] == b"caf\xe9"
    assert second[b"content-type"] == b"application/json"
