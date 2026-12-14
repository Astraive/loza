from __future__ import annotations

import time
from typing import Callable, Iterable

from ... import Attr, Bool, Emit, Enrich, EventContext, Finish, FinishError, Int, Params, StartHTTPEvent, String
from ...core.http_context import extract_wsgi_headers
from ...core.logger import reset_current_event, set_current_event


class Middleware:
    """Flask/WSGI middleware that captures request lifecycle as one LOZA wide event."""

    def __init__(self, app=None, service: str = "", **config) -> None:
        self.app = app
        self.service = service
        self.config = config

    def wrap_scope(self, environ: dict) -> EventContext:
        trace_ctx = extract_wsgi_headers(environ)
        return StartHTTPEvent(
            None,
            Params(
                event="http.request",
                kind="http",
                method=environ.get("REQUEST_METHOD", ""),
                path=environ.get("PATH_INFO", ""),
                route=environ.get("PATH_INFO", ""),
                service=self.service,
                request_id=trace_ctx["request_id"],
                trace_id=trace_ctx["trace_id"],
                span_id=trace_ctx["span_id"],
                parent_id=trace_ctx["parent_id"],
                tracestate=trace_ctx["tracestate"],
                trace_flags=trace_ctx["trace_flags"],
            ),
        )

    def _respond_without_app(self, environ: dict, start_response: Callable) -> Iterable[bytes]:
        """Return a WSGI-valid 500 and emit a LOZA error event when no app is configured.

        ``app=None`` is the default, so a common miswire (``wsgi_app = middleware()``)
        would otherwise return an empty iterable without ever calling
        ``start_response``, which WSGI servers reject and which emits no event.
        """
        start_response("500 Internal Server Error", [("Content-Type", "text/plain")])
        ctx = self.wrap_scope(environ)
        _finish_error_best_effort(
            ctx,
            RuntimeError("loza.flask.middleware: no WSGI app configured (app=None)"),
            Bool("panic", True),
            Int("status_code", 500),
        )
        _emit_best_effort(ctx)
        return [b"Internal Server Error"]

    def __call__(self, environ: dict, start_response: Callable) -> Iterable[bytes]:
        if self.app is None:
            return self._respond_without_app(environ, start_response)
        status_code = 500
        response_bytes = 0
        started = time.perf_counter()
        ctx = self.wrap_scope(environ)
        token = None

        def capture_start_response(status, response_headers, exc_info=None):
            nonlocal status_code
            try:
                accepted_status_code = int(status.split()[0]) if status else 500
            except (IndexError, ValueError):
                accepted_status_code = 500
            response_writer = start_response(status, response_headers, exc_info)
            status_code = accepted_status_code
            ctx.params.status_code = accepted_status_code
            return response_writer

        try:
            token = set_current_event(ctx)
            Enrich(
                ctx,
                String("http.user_agent", environ.get("HTTP_USER_AGENT", "")),
                String("http.remote_ip", environ.get("REMOTE_ADDR", "")),
            )
            response = self.app(environ, capture_start_response)
            ctx.params.status_code = status_code
        except Exception as exc:
            _finish_error_best_effort(ctx, exc, Bool("panic", True))
            _emit_best_effort(ctx)
            raise
        finally:
            if token is not None:
                _reset_best_effort(token)

        def stream_response() -> Iterable[bytes]:
            nonlocal response_bytes
            finalized = False
            aborted = False
            closed = False
            stream_error: BaseException | None = None

            def close_response() -> None:
                nonlocal closed
                if closed:
                    return
                closed = True
                close = getattr(response, "close", None)
                if callable(close):
                    close_token = set_current_event(ctx)
                    try:
                        close()
                    finally:
                        _reset_best_effort(close_token)

            try:
                iter_token = set_current_event(ctx)
                try:
                    iterator = iter(response)
                finally:
                    _reset_best_effort(iter_token)

                while True:
                    chunk_token = set_current_event(ctx)
                    try:
                        chunk = next(iterator)
                    except StopIteration:
                        break
                    finally:
                        _reset_best_effort(chunk_token)

                    if isinstance(chunk, bytes):
                        response_bytes += len(chunk)
                        yield chunk
                    else:
                        encoded_chunk = chunk.encode("utf-8")
                        response_bytes += len(encoded_chunk)
                        yield encoded_chunk
                close_response()
                Finish(
                    ctx,
                    "error" if status_code >= 500 else "success",
                    Int("response_bytes", response_bytes),
                    Int("duration_ms", int((time.perf_counter() - started) * 1000)),
                )
                finalized = True
            except Exception as exc:
                stream_error = exc
                _finish_error_best_effort(ctx, exc, Bool("panic", True))
                finalized = True
                raise
            except GeneratorExit:
                # The consumer closed the iterator early (e.g. a client
                # disconnect). A truncated response is not a success.
                aborted = True
                raise
            except BaseException as exc:
                # KeyboardInterrupt/SystemExit/etc. bypass `except Exception`;
                # record them instead of letting the fallback call Finish as
                # if the stream had completed normally.
                stream_error = exc
                _finish_error_best_effort(ctx, exc, Bool("panic", True))
                finalized = True
                raise
            finally:
                try:
                    close_response()
                    if not finalized:
                        # "cancelled" is the canonical outcome for a response
                        # whose consumer went away before it finished.
                        outcome = "cancelled" if aborted else ("error" if status_code >= 500 else "success")
                        Finish(
                            ctx,
                            outcome,
                            Int("status_code", status_code),
                            Int("response_bytes", response_bytes),
                            Int("duration_ms", int((time.perf_counter() - started) * 1000)),
                        )
                except BaseException:
                    if stream_error is None:
                        raise
                    # A close/finalization failure must not replace the
                    # application exception already propagating from iteration.
                finally:
                    _emit_best_effort(ctx)

        return stream_response()


def _reset_best_effort(token: object) -> None:
    try:
        reset_current_event(token)  # type: ignore[arg-type]
    except BaseException:
        pass


def _finish_error_best_effort(ctx: EventContext, exc: BaseException, *attrs: Attr) -> None:
    try:
        FinishError(ctx, exc, *attrs)
    except BaseException:
        pass


def _emit_best_effort(ctx: EventContext) -> None:
    try:
        Emit(ctx)
    except BaseException:
        # Telemetry failures must not alter request or stream outcomes.
        pass


def middleware(app=None, **config):
    return Middleware(app, **config)
