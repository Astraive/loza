from __future__ import annotations

import sys
import time
from typing import Callable

from ... import Bool, Emit, Enrich, EventContext, Finish, FinishError, Int, Params, StartHTTPEvent, String
from ...core.http_context import extract_asgi_headers
from ...core.logger import reset_current_event, set_current_event


class Middleware:
    """FastAPI/ASGI middleware that captures request lifecycle as one LOZA wide event."""

    def __init__(self, app=None, service: str = "", route_resolver=None) -> None:
        self.app = app
        self.service = service
        self.route_resolver = route_resolver

    def wrap_scope(self, scope: dict) -> EventContext:
        route = self.route_resolver(scope) if self.route_resolver else scope.get("path", "")
        trace_ctx = extract_asgi_headers(scope)
        return StartHTTPEvent(
            None,
            Params(
                event="http.request",
                kind="http",
                method=scope.get("method", ""),
                path=scope.get("path", ""),
                route=route,
                service=self.service,
                request_id=trace_ctx["request_id"],
                trace_id=trace_ctx["trace_id"],
                span_id=trace_ctx["span_id"],
                parent_id=trace_ctx["parent_id"],
                tracestate=trace_ctx["tracestate"],
                trace_flags=trace_ctx["trace_flags"],
            ),
        )

    async def __call__(self, scope: dict, receive: Callable, send: Callable) -> None:
        if self.app is None:
            return
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        status_code = 500
        response_bytes = 0
        started = time.perf_counter()
        ctx = self.wrap_scope(scope)
        token = None

        async def capture_send(message):
            nonlocal status_code, response_bytes
            if message.get("type") == "http.response.start":
                status_code = int(message.get("status", 200))
            elif message.get("type") == "http.response.body":
                response_bytes += len(message.get("body", b""))
            await send(message)

        try:
            token = set_current_event(ctx)
            Enrich(
                ctx,
                String("http.user_agent", _header(scope, b"user-agent")),
                String("http.remote_ip", _remote_ip(scope)),
            )
            await self.app(scope, receive, capture_send)
            ctx.params.status_code = status_code
            Finish(
                ctx,
                "error" if status_code >= 500 else "success",
                Int("response_bytes", response_bytes),
                Int("duration_ms", int((time.perf_counter() - started) * 1000)),
            )
        except BaseException as exc:
            # asyncio.CancelledError (a BaseException since 3.8) must finish the
            # event with an error too, otherwise `finally` emits it incomplete.
            FinishError(ctx, exc, Bool("panic", True))
            raise
        finally:
            if token is not None:
                try:
                    reset_current_event(token)
                except BaseException:
                    pass
            # Telemetry delivery must never change application behaviour. If
            # Emit fails while an application exception is propagating, an
            # exception raised here would supersede and hide the real error.
            try:
                Emit(ctx)
            except Exception as exc:
                try:
                    print(f"[loza] emit error: {exc}", file=sys.stderr)
                except Exception:
                    pass


def _header(scope, wanted):
    for key, value in scope.get("headers", []):
        if key.lower() == wanted:
            return value.decode("latin1")
    return ""


def _remote_ip(scope):
    client = scope.get("client")
    if isinstance(client, (tuple, list)) and client:
        return str(client[0])
    return ""


def middleware(app=None, **config):
    return Middleware(app, **config)
