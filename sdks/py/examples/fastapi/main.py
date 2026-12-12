from __future__ import annotations

import asyncio
import loza
from loza.middleware.fastapi.middleware import Middleware


def _build_asgi_app():
    try:
        from fastapi import FastAPI
    except ImportError:
        async def fallback_asgi_app(scope, receive, send):
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-type", b"application/json")],
                }
            )
            await send(
                {
                    "type": "http.response.body",
                    "body": b'{"status":"ok"}',
                }
            )

        return Middleware(fallback_asgi_app, service="fastapi-example")

    app = FastAPI()

    @app.get("/checkout")
    async def checkout():
        return {"status": "ok"}

    app.add_middleware(Middleware, service="fastapi-example")
    return app


async def _run_request(asgi_app) -> None:
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/checkout",
        "raw_path": b"/checkout",
        "query_string": b"",
        "headers": [(b"user-agent", b"loza-fastapi-example/1.0")],
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8000),
    }
    sent_messages: list[dict] = []

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent_messages.append(message)

    await asgi_app(scope, receive, send)
    if not sent_messages:
        raise RuntimeError("expected an ASGI response from fastapi example")


def main() -> None:
    sink = loza.MemorySink()
    loza.configure(loza.test("fastapi-example").with_sink(sink))

    asgi_app = _build_asgi_app()
    asyncio.run(_run_request(asgi_app))

    if not sink.events:
        raise RuntimeError("expected at least one emitted LOZA event")

    print(sink.events[-1])
    loza.shutdown()


if __name__ == "__main__":
    main()
