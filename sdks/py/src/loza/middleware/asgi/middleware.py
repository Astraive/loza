from __future__ import annotations

import time
from typing import Any
from collections.abc import Awaitable, Callable

from ... import Bool, Emit, Enrich, EventContext, Finish, FinishError, Int, Params, StartHTTPEvent, String
from ...core.http_context import extract_headers
from ...core.logger import reset_current_event, set_current_event
from ...core.w3c_trace import generate_span_id
from .response import ResponseCapture


class Middleware:
    """ASGI middleware that captures request lifecycle as one LOZA wide event."""

    def __init__(
        self, app=None, service: str = "", route_resolver: Callable[[dict[str, Any]], str] | None = None
    ) -> None:
        self.app = app
        self.service = service
        self.route_resolver = route_resolver

    def _event_context(self, scope: dict[str, Any], route: str) -> EventContext:
        extracted = extract_headers(_headers_dict(scope))
        trace_id = extracted.get("trace_id", "")
        parent_span_id = extracted.get("span_id", "")
        trace_flags = extracted.get("trace_flags", "")
        tracestate = extracted.get("tracestate", "")
        trace_version = extracted.get("trace_version", "")
        request_id = extracted.get("request_id", "")

        span_id = generate_span_id() if trace_flags or trace_id else ""
        parent_id = parent_span_id if trace_flags else ""
        return StartHTTPEvent(
            None,
            Params(
                event="http.request",
                kind="http",
                method=scope.get("method", ""),
                path=scope.get("path", ""),
                route=route,
                service=self.service,
                request_id=request_id,
                trace_id=trace_id,
                span_id=span_id,
                parent_id=parent_id,
                trace_flags=trace_flags,
                tracestate=tracestate,
                trace_version=trace_version,
            ),
        )

    def wrap_scope(self, scope: dict[str, Any]) -> EventContext:
        route = self.route_resolver(scope) if self.route_resolver else scope.get("path", "")
        return self._event_context(scope, route)

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        if self.app is None:
            return
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        capture = ResponseCapture()
        started = time.perf_counter()
        ctx: EventContext | None = None
        token = None

        async def capture_send(message: dict[str, Any]) -> None:
            if message.get("type") == "http.response.start":
                capture.record(status_code=int(message.get("status", 200)))
            elif message.get("type") == "http.response.body":
                capture.record(body_bytes=len(message.get("body", b"")))
            await send(message)

        try:
            ctx = self.wrap_scope(scope)
            token = set_current_event(ctx)
            Enrich(
                ctx,
                String("http.user_agent", _header(scope, b"user-agent")),
                String("http.remote_ip", _remote_ip(scope)),
            )
            await self.app(scope, receive, capture_send)
            ctx.params.status_code = capture.status_code
            Finish(
                ctx,
                "error" if capture.status_code >= 500 else "success",
                Int("status_code", capture.status_code),
                Int("response_bytes", capture.bytes),
                Int("duration_ms", int((time.perf_counter() - started) * 1000)),
            )
        except BaseException as exc:
            # asyncio.CancelledError (a BaseException since 3.8) must finish the
            # event with an error too, otherwise `finally` emits it incomplete.
            try:
                if ctx is None:
                    # route_resolver raised before the event existed. Fall back to
                    # the raw path so the failure is still recorded and emitted.
                    ctx = self._event_context(scope, scope.get("path", ""))
                    FinishError(ctx, exc, Bool("panic", True))
                else:
                    FinishError(ctx, exc)
            except BaseException:
                # Error-event construction is best-effort; preserve the request error.
                pass
            raise
        finally:
            if token is not None:
                try:
                    reset_current_event(token)
                except BaseException:
                    pass
            if ctx is not None:
                try:
                    Emit(ctx)
                except BaseException:
                    # Telemetry failure must not replace an in-flight request error.
                    pass


def _headers_dict(scope: dict[str, Any]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for key, value in scope.get("headers", []):
        if isinstance(key, bytes):
            key_str = key.decode("latin1")
        else:
            key_str = str(key)
        if isinstance(value, bytes):
            val_str = value.decode("latin1")
        else:
            val_str = str(value)
        headers[key_str] = val_str
    return headers


def _header(scope: dict[str, Any], wanted: bytes) -> str:
    for key, value in scope.get("headers", []):
        if key.lower() == wanted:
            return value.decode("latin1")
    return ""


def _remote_ip(scope: dict[str, Any]) -> str:
    client = scope.get("client")
    if isinstance(client, (tuple, list)) and client:
        return str(client[0])
    return ""


def middleware(app=None, **config):
    return Middleware(app, **config)
