from __future__ import annotations

import loza
from loza.middleware.flask.middleware import Middleware


def _build_wsgi_app():
    try:
        from flask import Flask, jsonify
    except ImportError:
        def fallback_wsgi_app(environ, start_response):
            body = b'{"status":"ok"}'
            start_response(
                "200 OK",
                [("Content-Type", "application/json"), ("Content-Length", str(len(body)))],
            )
            return [body]

        return Middleware(fallback_wsgi_app, service="flask-example")

    app = Flask(__name__)

    @app.get("/checkout")
    def checkout():
        return jsonify({"status": "ok"})

    app.wsgi_app = Middleware(app.wsgi_app, service="flask-example")
    return app.wsgi_app


def main() -> None:
    sink = loza.MemorySink()
    loza.configure(loza.test("flask-example").with_sink(sink))

    wsgi_app = _build_wsgi_app()
    captured_status: list[str] = []

    def start_response(status, response_headers, exc_info=None):
        captured_status.append(status)

    environ = {
        "REQUEST_METHOD": "GET",
        "PATH_INFO": "/checkout",
        "QUERY_STRING": "",
        "SERVER_NAME": "localhost",
        "SERVER_PORT": "5000",
        "wsgi.url_scheme": "http",
        "HTTP_USER_AGENT": "loza-flask-example/1.0",
        "REMOTE_ADDR": "127.0.0.1",
    }
    response_chunks = list(wsgi_app(environ, start_response))
    if not response_chunks or not captured_status:
        raise RuntimeError("expected a WSGI response from flask example")
    if not sink.events:
        raise RuntimeError("expected at least one emitted LOZA event")

    print(sink.events[-1])
    loza.shutdown()


if __name__ == "__main__":
    main()
