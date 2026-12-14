from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

import loza
from loza.core.http_context import (
    extract_headers,
    extract_middleware_headers,
    format_traceparent,
    inject_headers,
    is_valid_span_id,
    is_valid_trace_id,
    parse_traceparent,
)
from loza.core.w3c_trace import W3CTraceContext
from loza.middleware.asgi import Middleware as ASGIMiddleware
from loza.middleware.django import LozaMiddleware as DjangoMiddleware
from loza.middleware.fastapi import Middleware as FastAPIMiddleware
from loza.middleware.flask import Middleware as FlaskMiddleware
from loza.middleware.starlette import Middleware as StarletteMiddleware

VALID_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
VALID_PARENT_ID = "00f067aa0ba902b7"
VALID_TRACEPARENT = f"00-{VALID_TRACE_ID}-{VALID_PARENT_ID}-01"
VALID_TRACESTATE = "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE"


async def _receive() -> dict:
    return {"type": "http.request", "body": b"", "more_body": False}


def test_parse_traceparent_valid_and_invalid() -> None:
    assert parse_traceparent(f"  {VALID_TRACEPARENT}  ") == W3CTraceContext(
        version="00",
        trace_id=VALID_TRACE_ID,
        span_id=VALID_PARENT_ID,
        trace_flags="01",
    )
    # Uppercase hex is normalized to lowercase per W3C conformance suite.
    assert parse_traceparent(f"00-{VALID_TRACE_ID.upper()}-{VALID_PARENT_ID.upper()}-01") == W3CTraceContext(
        version="00",
        trace_id=VALID_TRACE_ID,
        span_id=VALID_PARENT_ID,
        trace_flags="01",
    )
    # Future non-ff version is valid.
    assert parse_traceparent(f"01-{VALID_TRACE_ID}-{VALID_PARENT_ID}-00") == W3CTraceContext(
        version="01",
        trace_id=VALID_TRACE_ID,
        span_id=VALID_PARENT_ID,
        trace_flags="00",
    )

    invalid_values = [
        "",
        "   ",
        "trace",
        f"ff-{VALID_TRACE_ID}-{VALID_PARENT_ID}-01",
        f"00-{'0' * 32}-{VALID_PARENT_ID}-01",
        f"00-{VALID_TRACE_ID}-{'0' * 16}-01",
        f"00-{VALID_TRACE_ID}-{VALID_PARENT_ID}-01-extra",
        f"00-short-{VALID_PARENT_ID}-01",
        f"00-{VALID_TRACE_ID}-short-01",
        f"00-{VALID_TRACE_ID}-{VALID_PARENT_ID}-1",
    ]
    for bad in invalid_values:
        assert parse_traceparent(bad) is None, f"expected invalid traceparent: {bad}"


def test_extract_and_inject_headers_roundtrip_and_fallbacks() -> None:
    raw = extract_headers(
        {
            "TraceParent": VALID_TRACEPARENT,
            "TraceState": VALID_TRACESTATE,
            "X-Request-ID": "req-py-1",
        }
    )
    assert raw["trace_id"] == VALID_TRACE_ID
    assert raw["span_id"] == VALID_PARENT_ID
    assert raw["tracestate"] == VALID_TRACESTATE
    assert raw["trace_flags"] == "01"
    assert raw["request_id"] == "req-py-1"

    extracted = extract_middleware_headers(
        {
            "TraceParent": VALID_TRACEPARENT,
            "TraceState": VALID_TRACESTATE,
            "X-Request-ID": "req-py-1",
        }
    )
    assert extracted["trace_id"] == VALID_TRACE_ID
    assert extracted["parent_id"] == VALID_PARENT_ID
    assert extracted["tracestate"] == VALID_TRACESTATE
    assert extracted["trace_flags"] == "01"
    assert extracted["request_id"] == "req-py-1"
    assert is_valid_span_id(extracted["span_id"])
    assert extracted["span_id"] != VALID_PARENT_ID

    outbound: dict[str, str] = {}
    inject_headers(
        outbound,
        request_id=extracted["request_id"],
        trace_id=extracted["trace_id"],
        span_id=extracted["span_id"],
        trace_flags=extracted["trace_flags"],
        tracestate=extracted["tracestate"],
    )
    assert outbound["traceparent"] == format_traceparent(VALID_TRACE_ID, extracted["span_id"], "01")
    assert outbound["tracestate"] == VALID_TRACESTATE
    assert outbound["x-request-id"] == "req-py-1"

    fallback = extract_middleware_headers(
        {
            "traceparent": f"ff-{VALID_TRACE_ID}-{VALID_PARENT_ID}-01",
            "tracestate": VALID_TRACESTATE,
            "x-trace-id": "legacy-py-trace",
            "x-request-id": "req-legacy",
        }
    )
    assert fallback["trace_id"] == "legacy-py-trace"
    assert fallback["parent_id"] == ""
    assert fallback["tracestate"] == ""
    assert fallback["request_id"] == "req-legacy"
    assert is_valid_span_id(fallback["span_id"])

    fresh = extract_middleware_headers({"traceparent": "00-00000000000000000000000000000000-0000000000000000-01"})
    assert is_valid_trace_id(fresh["trace_id"])
    assert is_valid_span_id(fresh["span_id"])
    assert fresh["parent_id"] == ""
    assert fresh["tracestate"] == ""


@pytest.mark.parametrize(
    "middleware_cls",
    [FastAPIMiddleware, ASGIMiddleware, StarletteMiddleware],
    ids=["fastapi", "asgi", "starlette"],
)
def test_asgi_middlewares_w3c_trace_context_and_fallback(middleware_cls) -> None:
    async def run() -> None:
        sink = loza.MemorySink()
        loza.Configure(loza.Test("py-asgi-w3c").with_sink(sink))
        outbound_headers: dict[str, str] = {}

        async def app(scope, receive, send):
            outbound_headers.clear()
            inject_headers(outbound_headers)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        mw = middleware_cls(app, service="py-asgi-w3c")

        async def send(message: dict) -> None:
            return None

        # Valid traceparent + tracestate
        await mw(
            {
                "type": "http",
                "method": "GET",
                "path": "/orders",
                "headers": [
                    (b"traceparent", VALID_TRACEPARENT.encode("latin1")),
                    (b"tracestate", VALID_TRACESTATE.encode("latin1")),
                    (b"x-request-id", b"req-asgi"),
                ],
                "client": ("127.0.0.1", 1234),
            },
            _receive,
            send,
        )

        assert loza.current_event() is None
        assert len(sink.events) == 1
        payload = json.loads(sink.events[0])
        assert payload["trace_id"] == VALID_TRACE_ID
        assert payload["attrs"]["parent_id"] == VALID_PARENT_ID
        assert is_valid_span_id(payload["span_id"])
        assert payload["span_id"] != VALID_PARENT_ID
        assert payload["request_id"] == "req-asgi"
        assert outbound_headers["traceparent"] == f"00-{VALID_TRACE_ID}-{payload['span_id']}-01"
        assert outbound_headers["tracestate"] == VALID_TRACESTATE

        # Invalid traceparent -> X-Trace-ID fallback
        await mw(
            {
                "type": "http",
                "method": "GET",
                "path": "/fallback",
                "headers": [
                    (b"traceparent", f"ff-{VALID_TRACE_ID}-{VALID_PARENT_ID}-01".encode("latin1")),
                    (b"x-trace-id", b"legacy-asgi"),
                ],
                "client": ("127.0.0.1", 1234),
            },
            _receive,
            send,
        )

        assert len(sink.events) == 2
        fallback_payload = json.loads(sink.events[1])
        assert fallback_payload["trace_id"] == "legacy-asgi"
        assert "parent_id" not in fallback_payload.get("attrs", {})

        # Invalid traceparent without X-Trace-ID -> fresh generated IDs
        await mw(
            {
                "type": "http",
                "method": "GET",
                "path": "/fresh",
                "headers": [(b"traceparent", b"00-00000000000000000000000000000000-0000000000000000-01")],
                "client": ("127.0.0.1", 1234),
            },
            _receive,
            send,
        )

        assert len(sink.events) == 3
        fresh_payload = json.loads(sink.events[2])
        assert is_valid_trace_id(fresh_payload["trace_id"])
        assert is_valid_span_id(fresh_payload["span_id"])
        assert "parent_id" not in fresh_payload.get("attrs", {})

    asyncio.run(run())


def test_flask_middleware_w3c_trace_context_and_fallback() -> None:
    sink = loza.MemorySink()
    loza.Configure(loza.Test("py-flask-w3c").with_sink(sink))
    outbound_headers: dict[str, str] = {}

    def wsgi_app(environ, start_response):
        outbound_headers.clear()
        inject_headers(outbound_headers)
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"ok"]

    mw = FlaskMiddleware(wsgi_app, service="py-flask-w3c")

    # Valid traceparent + tracestate
    list(
        mw(
            {
                "REQUEST_METHOD": "GET",
                "PATH_INFO": "/orders",
                "HTTP_TRACEPARENT": VALID_TRACEPARENT,
                "HTTP_TRACESTATE": VALID_TRACESTATE,
                "HTTP_X_REQUEST_ID": "req-flask",
                "REMOTE_ADDR": "127.0.0.1",
            },
            lambda status, headers, exc_info=None: None,
        )
    )
    assert loza.current_event() is None
    assert len(sink.events) == 1
    payload = json.loads(sink.events[0])
    assert payload["trace_id"] == VALID_TRACE_ID
    assert payload["attrs"]["parent_id"] == VALID_PARENT_ID
    assert is_valid_span_id(payload["span_id"])
    assert payload["request_id"] == "req-flask"
    assert outbound_headers["traceparent"] == f"00-{VALID_TRACE_ID}-{payload['span_id']}-01"
    assert outbound_headers["tracestate"] == VALID_TRACESTATE

    # Invalid traceparent -> X-Trace-ID fallback
    list(
        mw(
            {
                "REQUEST_METHOD": "GET",
                "PATH_INFO": "/fallback",
                "HTTP_TRACEPARENT": "ff-invalid",
                "HTTP_X_TRACE_ID": "legacy-flask",
            },
            lambda status, headers, exc_info=None: None,
        )
    )
    assert len(sink.events) == 2
    fallback_payload = json.loads(sink.events[1])
    assert fallback_payload["trace_id"] == "legacy-flask"
    assert "parent_id" not in fallback_payload.get("attrs", {})


def test_django_middleware_w3c_trace_context_and_fallback() -> None:
    sink = loza.MemorySink()
    loza.Configure(loza.Test("py-django-w3c").with_sink(sink))
    outbound_headers: dict[str, str] = {}

    def get_response(request):
        outbound_headers.clear()
        inject_headers(outbound_headers)
        return SimpleNamespace(status_code=200)

    mw = DjangoMiddleware(get_response, service="py-django-w3c")

    # Valid traceparent + tracestate via request.META
    req = SimpleNamespace(
        method="GET",
        path="/orders",
        META={
            "HTTP_TRACEPARENT": VALID_TRACEPARENT,
            "HTTP_TRACESTATE": VALID_TRACESTATE,
            "HTTP_X_REQUEST_ID": "req-django",
            "REMOTE_ADDR": "127.0.0.1",
        },
    )
    resp = mw(req)
    assert resp.status_code == 200
    assert loza.current_event() is None
    assert len(sink.events) == 1
    payload = json.loads(sink.events[0])
    assert payload["trace_id"] == VALID_TRACE_ID
    assert payload["attrs"]["parent_id"] == VALID_PARENT_ID
    assert is_valid_span_id(payload["span_id"])
    assert payload["request_id"] == "req-django"
    assert outbound_headers["traceparent"] == f"00-{VALID_TRACE_ID}-{payload['span_id']}-01"
    assert outbound_headers["tracestate"] == VALID_TRACESTATE

    # Invalid traceparent via request.headers -> X-Trace-ID fallback
    req_bad = SimpleNamespace(
        method="GET",
        path="/fallback",
        headers={
            "traceparent": f"ff-{VALID_TRACE_ID}-{VALID_PARENT_ID}-01",
            "x-trace-id": "legacy-django",
        },
        META={},
    )
    mw(req_bad)
    assert len(sink.events) == 2
    fallback_payload = json.loads(sink.events[1])
    assert fallback_payload["trace_id"] == "legacy-django"
    assert "parent_id" not in fallback_payload.get("attrs", {})
