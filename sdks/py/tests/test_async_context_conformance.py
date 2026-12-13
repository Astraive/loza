from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

import loza
from loza.core.logger import event_scope, reset_current_event, set_current_event
from loza.middleware.asgi import Middleware as ASGIMiddleware
from loza.middleware.django import LozaMiddleware as DjangoMiddleware
from loza.middleware.fastapi import Middleware as FastAPIMiddleware
from loza.middleware.flask import Middleware as FlaskMiddleware
from loza.middleware.starlette import Middleware as StarletteMiddleware


async def _empty_receive() -> dict:
    return {"type": "http.request", "body": b"", "more_body": False}


async def _noop_send(_message: dict) -> None:
    return None


def _http_scope(path: str = "/orders/1", method: str = "GET") -> dict:
    return {
        "type": "http",
        "method": method,
        "path": path,
        "headers": [(b"user-agent", b"pytest")],
        "client": ("127.0.0.1", 1234),
    }


def test_core_token_based_event_scope_restores_prior_event() -> None:
    sink = loza.MemorySink()
    logger = loza.Configure(loza.Test("py-scope").with_sink(sink))
    outer = logger.start_event(loza.Params(event="outer"))
    inner = logger.start_event(loza.Params(event="inner"))

    assert loza.current_event() is None
    outer_token = set_current_event(outer)
    try:
        assert loza.current_event() is outer
        with logger.event_scope(inner) as bound:
            assert bound is inner
            assert loza.current_event() is inner
        assert loza.current_event() is outer

        with pytest.raises(RuntimeError, match="boom"):
            with event_scope(inner):
                assert loza.current_event() is inner
                raise RuntimeError("boom")
        assert loza.current_event() is outer
    finally:
        reset_current_event(outer_token)

    assert loza.current_event() is None


@pytest.mark.parametrize("middleware_cls", [FastAPIMiddleware, StarletteMiddleware, ASGIMiddleware])
def test_asgi_family_middlewares_bind_enrich_and_restore(middleware_cls) -> None:
    async def run() -> None:
        sink = loza.MemorySink()
        logger = loza.Configure(loza.Test("py-asgi-family").with_sink(sink))
        outer = logger.start_event(loza.Params(event="outer.scope"))

        async def helper(user_id: str, total: int) -> None:
            await asyncio.sleep(0)
            ev = loza.current_event()
            assert ev is not None
            loza.enrich(ev, loza.String("user.id", user_id), loza.Int("order.total", total))

        async def ok_app(scope, receive, send):
            await helper("user-42", 199)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        async def err_app(scope, receive, send):
            ev = loza.current_event()
            assert ev is not None
            loza.enrich(ev, loza.String("user.id", "user-err"))
            raise RuntimeError("handler boom")

        # 1. Normal completion restores None
        assert loza.current_event() is None
        await middleware_cls(ok_app, service="checkout")(_http_scope("/orders/42"), _empty_receive, _noop_send)
        assert loza.current_event() is None

        # 2. Outer event is restored on both success and exception
        with event_scope(outer):
            await middleware_cls(ok_app, service="checkout")(_http_scope("/orders/43"), _empty_receive, _noop_send)
            assert loza.current_event() is outer

            with pytest.raises(RuntimeError, match="handler boom"):
                await middleware_cls(err_app, service="checkout")(
                    _http_scope("/orders/err"), _empty_receive, _noop_send
                )
            assert loza.current_event() is outer

        assert loza.current_event() is None
        assert len(sink.events) == 3

        ok_payload = json.loads(sink.events[0])
        assert ok_payload["user"]["id"] == "user-42"
        assert ok_payload["attrs"]["order"]["total"] == 199

        err_payload = json.loads(sink.events[2])
        assert err_payload["user"]["id"] == "user-err"
        assert err_payload["outcome"] == "error"

    asyncio.run(run())


def test_django_middleware_binds_enriches_and_restores() -> None:
    sink = loza.MemorySink()
    logger = loza.Configure(loza.Test("py-django").with_sink(sink))
    outer = logger.start_event(loza.Params(event="outer.django"))

    def enrich_helper(user_id: str) -> None:
        ev = loza.current_event()
        assert ev is not None
        loza.enrich(ev, loza.String("user.id", user_id), loza.Int("order.total", 75))

    def ok_view(_request):
        enrich_helper("django-user")
        return SimpleNamespace(status_code=200)

    def err_view(_request):
        ev = loza.current_event()
        assert ev is not None
        loza.enrich(ev, loza.String("user.id", "django-err"))
        raise ValueError("django boom")

    req = SimpleNamespace(method="GET", path="/django", META={"HTTP_USER_AGENT": "pytest", "REMOTE_ADDR": "127.0.0.1"})

    assert loza.current_event() is None
    resp = DjangoMiddleware(ok_view, service="checkout")(req)
    assert resp.status_code == 200
    assert loza.current_event() is None

    with event_scope(outer):
        with pytest.raises(ValueError, match="django boom"):
            DjangoMiddleware(err_view, service="checkout")(req)
        assert loza.current_event() is outer
    assert loza.current_event() is None

    assert len(sink.events) == 2
    ok_payload = json.loads(sink.events[0])
    assert ok_payload["user"]["id"] == "django-user"
    assert ok_payload["attrs"]["order"]["total"] == 75
    err_payload = json.loads(sink.events[1])
    assert err_payload["user"]["id"] == "django-err"
    assert err_payload["outcome"] == "error"


def test_flask_middleware_binds_during_request_streaming_chunks_and_close() -> None:
    sink = loza.MemorySink()
    logger = loza.Configure(loza.Test("py-flask").with_sink(sink))
    outer = logger.start_event(loza.Params(event="outer.flask"))
    seen_during_close: list[bool] = []

    class StreamingBody:
        def __init__(self) -> None:
            self._chunks = [b"chunk-1", b"chunk-2"]
            self._index = 0

        def __iter__(self):
            ev = loza.current_event()
            assert ev is not None
            loza.enrich(ev, loza.Bool("stream.iter_started", True))
            return self

        def __next__(self) -> bytes:
            ev = loza.current_event()
            assert ev is not None
            if self._index >= len(self._chunks):
                raise StopIteration
            chunk = self._chunks[self._index]
            self._index += 1
            loza.enrich(ev, loza.Int(f"stream.chunk_{self._index}", len(chunk)))
            return chunk

        def close(self) -> None:
            ev = loza.current_event()
            seen_during_close.append(ev is not None)
            if ev is not None:
                loza.enrich(ev, loza.Bool("stream.closed", True))

    def app(_environ, start_response):
        ev = loza.current_event()
        assert ev is not None
        loza.enrich(ev, loza.String("user.id", "flask-user"))
        start_response("200 OK", [])
        return StreamingBody()

    with event_scope(outer):
        mw = FlaskMiddleware(app, service="checkout")
        stream = mw({"REQUEST_METHOD": "GET", "PATH_INFO": "/stream"}, lambda *_args: None)
        # Context must be restored immediately after __call__ returns, before iteration begins
        assert loza.current_event() is outer

        it = iter(stream)
        assert next(it) == b"chunk-1"
        # Context must be restored between yielded chunks
        assert loza.current_event() is outer

        assert next(it) == b"chunk-2"
        assert loza.current_event() is outer

        with pytest.raises(StopIteration):
            next(it)
        assert loza.current_event() is outer

    assert loza.current_event() is None
    assert seen_during_close == [True]
    assert len(sink.events) == 1
    payload = json.loads(sink.events[0])
    assert payload["user"]["id"] == "flask-user"
    assert payload["attrs"]["stream"]["iter_started"] is True
    assert payload["attrs"]["stream"]["chunk_1"] == 7
    assert payload["attrs"]["stream"]["chunk_2"] == 7
    assert payload["attrs"]["stream"]["closed"] is True


def test_flask_middleware_restores_context_on_handler_exception() -> None:
    sink = loza.MemorySink()
    loza.Configure(loza.Test("py-flask-err").with_sink(sink))

    def broken_app(_environ, _start_response):
        ev = loza.current_event()
        assert ev is not None
        loza.enrich(ev, loza.String("user.id", "flask-err"))
        raise RuntimeError("flask boom")

    mw = FlaskMiddleware(broken_app, service="checkout")
    with pytest.raises(RuntimeError, match="flask boom"):
        mw({"REQUEST_METHOD": "GET", "PATH_INFO": "/fail"}, lambda *_args: None)

    assert loza.current_event() is None
    assert len(sink.events) == 1
    payload = json.loads(sink.events[0])
    assert payload["user"]["id"] == "flask-err"
    assert payload["outcome"] == "error"


@pytest.mark.parametrize("middleware_cls", [FastAPIMiddleware, StarletteMiddleware, ASGIMiddleware])
def test_concurrent_async_requests_have_zero_cross_request_bleed(middleware_cls) -> None:
    async def run() -> None:
        sink = loza.MemorySink()
        loza.Configure(loza.Test("py-concurrent").with_sink(sink))

        async def app(scope, receive, send):
            req_idx = scope["path"].rsplit("/", 1)[-1]
            ev1 = loza.current_event()
            assert ev1 is not None
            loza.enrich(ev1, loza.String("user.id", f"user-{req_idx}"))
            await asyncio.sleep(0.002 if int(req_idx) % 2 == 0 else 0.001)
            ev2 = loza.current_event()
            assert ev2 is ev1
            loza.enrich(ev2, loza.String("order.id", f"order-{req_idx}"))
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        mw = middleware_cls(app, service="checkout")
        await asyncio.gather(*(mw(_http_scope(f"/orders/{i}"), _empty_receive, _noop_send) for i in range(50)))

        assert loza.current_event() is None
        assert len(sink.events) == 50
        seen_users: set[str] = set()
        for raw in sink.events:
            payload = json.loads(raw)
            path = payload["http"]["path"]
            idx = path.rsplit("/", 1)[-1]
            assert payload["user"]["id"] == f"user-{idx}"
            assert payload["attrs"]["order"]["id"] == f"order-{idx}"
            seen_users.add(payload["user"]["id"])
        assert len(seen_users) == 50

    asyncio.run(run())
