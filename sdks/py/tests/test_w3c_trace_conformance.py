from __future__ import annotations

import asyncio
import json
from pathlib import Path

import loza
from loza.core.http_context import extract_headers, inject_event_headers, inject_headers
from loza.core.logger import _current_event
from loza.core.w3c_trace import (
    format_traceparent,
    generate_span_id,
    is_sampled_trace_flags,
    parse_traceparent,
)
from loza.middleware.asgi.middleware import Middleware as ASGIMiddleware

FIXTURE_PATH = Path(__file__).resolve().parents[3] / "spec" / "conformance" / "w3c_trace_context.json"


def _load_vectors() -> dict:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


class _DropRecorder:
    def __init__(self) -> None:
        self.drops: list[str] = []

    def on_emit(self, event) -> None:
        pass

    def on_drop(self, reason: str) -> None:
        self.drops.append(reason)

    def on_error(self, err: Exception) -> None:
        pass


def test_w3c_valid_traceparent_vectors() -> None:
    vectors = _load_vectors()
    for case in vectors["valid_traceparent"]:
        parsed = parse_traceparent(case["header"])
        assert parsed is not None, f"expected valid traceparent for {case['name']}"
        expected = case["expected"]
        assert parsed.version == expected["version"], case["name"]
        assert parsed.trace_id == expected["trace_id"], case["name"]
        assert parsed.span_id == expected["span_id"], case["name"]
        assert parsed.trace_flags == expected["trace_flags"], case["name"]
        assert parsed.is_sampled is expected["sampled"], case["name"]
        assert is_sampled_trace_flags(parsed.trace_flags) is expected["sampled"], case["name"]
        assert parsed.traceparent() == expected["formatted"], case["name"]
        assert (
            format_traceparent(
                parsed.trace_id,
                parsed.span_id,
                trace_flags=parsed.trace_flags,
                version=parsed.version,
            )
            == expected["formatted"]
        ), case["name"]


def test_w3c_invalid_traceparent_vectors() -> None:
    vectors = _load_vectors()
    for case in vectors["invalid_traceparent"]:
        assert parse_traceparent(case["header"]) is None, f"expected invalid for {case['name']}"


def test_w3c_tracestate_preservation_and_injection() -> None:
    vectors = _load_vectors()
    for case in vectors["tracestate_preservation"]:
        extracted = extract_headers(case["headers"])
        expected = case["expected"]
        assert extracted["trace_id"] == expected["trace_id"], case["name"]
        assert extracted["span_id"] == expected["span_id"], case["name"]
        assert extracted["trace_flags"] == expected["trace_flags"], case["name"]
        assert extracted["tracestate"] == expected["tracestate"], case["name"]

        outbound: dict[str, str] = {}
        inject_headers(
            outbound,
            trace_id=extracted["trace_id"],
            span_id=extracted["span_id"],
            trace_flags=extracted["trace_flags"],
            tracestate=extracted["tracestate"],
        )
        assert (
            outbound["traceparent"]
            == f"00-{expected['trace_id']}-{expected['span_id']}-{expected['trace_flags']}"
        ), case["name"]
        assert outbound["tracestate"] == expected["tracestate"], case["name"]


def test_w3c_middleware_extraction_vectors() -> None:
    vectors = _load_vectors()
    sink = loza.MemorySink()
    loza.configure(loza.Test("py-asgi-svc").with_sink(sink))

    for case in vectors["middleware_extraction"]:
        sink.events.clear()
        seen_ctx = {}

        async def app(scope, receive, send):
            current = _current_event.get()
            seen_ctx["event"] = current
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        mw = ASGIMiddleware(app, service="py-asgi-svc")
        raw_headers = [(k.encode("latin1"), v.encode("latin1")) for k, v in case["headers"].items()]
        scope = {"type": "http", "method": "GET", "path": "/test", "headers": raw_headers}

        async def receive():
            return {"type": "http.request", "body": b""}

        async def send(msg):
            pass

        asyncio.run(mw(scope, receive, send))
        assert _current_event.get() is None, "ASGI middleware must reset _current_event"

        ev = seen_ctx["event"]
        assert ev is not None
        expected = case["expected"]
        if expected.get("rejects_raw_traceparent"):
            raw_tp = case["headers"].get("traceparent", "")
            assert ev.trace_id != raw_tp
            assert ev.attrs.get("trace", {}).get("id") != raw_tp
        if "trace_id" in expected:
            assert ev.trace_id == expected["trace_id"], case["name"]
        if "parent_span_id" in expected:
            assert ev.parent_id == expected["parent_span_id"], case["name"]
        if expected.get("child_span_differs_from_parent"):
            assert len(ev.span_id) == 16
            assert ev.span_id != expected["parent_span_id"], case["name"]
        if "trace_flags" in expected:
            assert ev.trace_flags == expected["trace_flags"], case["name"]
        if "tracestate" in expected:
            assert ev.tracestate == expected["tracestate"], case["name"]
        if "request_id" in expected:
            assert ev.request_id == expected["request_id"], case["name"]


def test_asgi_current_event_isolated_across_concurrent_requests() -> None:
    sink = loza.MemorySink()
    loza.configure(loza.Test("py-concurrent").with_sink(sink))
    observed: dict[str, str] = {}

    async def app(scope, receive, send):
        req_id = _current_event.get().request_id
        await asyncio.sleep(0.01)
        assert _current_event.get().request_id == req_id
        observed[scope["path"]] = req_id
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    mw = ASGIMiddleware(app, service="py-concurrent")

    async def run_one(path: str, req_id: str) -> None:
        scope = {
            "type": "http",
            "method": "GET",
            "path": path,
            "headers": [(b"x-request-id", req_id.encode("latin1"))],
        }

        async def receive():
            return {"type": "http.request", "body": b""}

        async def send(msg):
            pass

        await mw(scope, receive, send)

    async def run_both() -> None:
        await asyncio.gather(run_one("/a", "req-a"), run_one("/b", "req-b"))

    asyncio.run(run_both())
    assert observed == {"/a": "req-a", "/b": "req-b"}
    assert _current_event.get() is None


def test_w3c_sampled_bit_decisions_vectors() -> None:
    vectors = _load_vectors()
    for case in vectors["sampled_bit_decisions"]:
        sink = loza.MemorySink()
        stats = _DropRecorder()
        sampler = loza.SampleAll() if case["local_sampler"] == "sample_all" else loza.SampleRandom(0.0)
        cfg = loza.Test("py-sampler").with_sink(sink).with_sampler(sampler)
        cfg.stats_handler = stats
        logger = loza.New(cfg)

        params = loza.Params(event="http.request", kind="http")
        if case["inbound_traceparent"]:
            parsed = parse_traceparent(case["inbound_traceparent"])
            assert parsed is not None
            params.trace_id = parsed.trace_id
            params.parent_id = parsed.span_id
            params.span_id = generate_span_id()
            params.trace_flags = parsed.trace_flags
            params.trace_version = parsed.version
        else:
            params.trace_id = "0af7651916cd43dd8448eb211c80319c"
            params.span_id = generate_span_id()

        ctx = logger.start_event(params)
        logger.finish(ctx, "success")
        raw = logger.emit(ctx)

        if case["expected_emitted"]:
            assert raw != "", case["name"]
            assert len(sink.events) == 1, case["name"]
            payload = json.loads(raw)
            assert payload["trace_flags"] == case["expected_trace_flags"], case["name"]
            assert stats.drops == [], case["name"]
        else:
            assert raw == "", case["name"]
            assert len(sink.events) == 0, case["name"]
            assert "sampled" in stats.drops, case["name"]

        assert ctx.trace_flags == case["expected_trace_flags"], case["name"]
        outbound: dict[str, str] = {}
        inject_event_headers(outbound, ctx)
        assert outbound["traceparent"].endswith(f"-{case['expected_trace_flags']}"), case["name"]


def test_from_request_does_not_store_raw_traceparent() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("py-req").with_sink(sink))
    tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    ctx = loza.from_request(
        {
            "method": "GET",
            "path": "/items",
            "headers": {"TraceParent": tp, "TraceState": "vendor=1", "X-Request-ID": "req-1"},
        },
        logger,
    )
    assert ctx.trace_id == "0af7651916cd43dd8448eb211c80319c"
    assert ctx.trace_id != tp
    assert ctx.parent_id == "b7ad6b7169203331"
    assert len(ctx.span_id) == 16 and ctx.span_id != "b7ad6b7169203331"
    assert ctx.trace_flags == "01"
    assert ctx.tracestate == "vendor=1"
    assert ctx.request_id == "req-1"
