import gzip
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from loza.core.client import Logger as ClientLogger
from loza.core.config import Config
from loza.core.event import Params
from loza.core.http_client import CollectorClient
from loza.core.logger import Logger
from loza.sinks.httpbatch import HTTPBatchSink


@pytest.mark.parametrize("logger_type", [Logger, ClientLogger])
def test_collector_base_url_targets_ingest_route(logger_type):
    logger = logger_type(Config.production("checkout").with_collector_endpoint("https://collector.example/"))

    sink = next(sink for sink in logger._config.sinks if isinstance(sink, HTTPBatchSink))

    assert sink.endpoint == "https://collector.example/events"
    assert sink.headers == {"X-Loza-Service": "checkout", "X-Loza-Env": "production"}


@pytest.mark.parametrize(
    ("dsn", "username", "password", "collector"),
    [
        (
            "loza://private-user:private-secret@collector.example/private-collector",
            "private-user",
            "private-secret",
            "private-collector",
        ),
        (
            "loza://lz_pub_6DJvd3D0izOaQx3n5BhKqN:@collector.example/public-collector",
            "lz_pub_6DJvd3D0izOaQx3n5BhKqN",
            "",
            "public-collector",
        ),
    ],
)
def test_credentialed_dsn_installs_scoped_credential_free_endpoint(dsn, username, password, collector):
    logger = ClientLogger(Config.production("checkout").with_collector_endpoint(dsn))

    sink = next(sink for sink in logger._config.sinks if isinstance(sink, HTTPBatchSink))

    assert logger._config.collector_name == collector
    assert sink.endpoint == f"https://collector.example:443/collectors/{collector}/events"
    assert sink.username == username
    assert sink.password == password
    assert username not in sink.endpoint


def test_api_key_requires_https_for_non_local_endpoints() -> None:
    with pytest.raises(ValueError, match="require HTTPS"):
        Config.dev("checkout").with_collector_endpoint("http://collector.example:80").with_api_key(
            "lz_sec_live_key"
        ).validate()
    with pytest.raises(ValueError, match="require HTTPS"):
        Config.dev("checkout").with_collector_endpoint("loza://collector.example/events?tls=false").with_api_key(
            "lz_sec_live_key"
        ).validate()
    with pytest.raises(ValueError, match="require HTTPS"):
        CollectorClient("http://collector.example/events", api_key="lz_sec_live_key")

    # Loopback remains permitted for local development.
    Config.dev("checkout").with_collector_endpoint("http://localhost:9308").with_api_key("local-key").validate()
    CollectorClient("http://localhost:9308/events", api_key="local-key")


def test_api_key_precedes_public_basic_auth() -> None:
    sink = HTTPBatchSink(
        "https://collector.example/collectors/public-collector/events",
        api_key="api-key",
        username="lz_pub_6DJvd3D0izOaQx3n5BhKqN",
        password="",
    )

    assert sink._auth_headers() == {"Authorization": "Bearer api-key"}


@pytest.mark.parametrize(
    "kwargs",
    [
        {"api_key": "lz_sec_secret"},
        {"username": "basic", "password": "secret"},
    ],
)
def test_credentials_reject_plaintext_http_remote_collector(kwargs) -> None:
    config = Config(collector_endpoint="http://remote.example/events", **kwargs)

    with pytest.raises(ValueError, match="HTTPS"):
        config.validate()


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://remote.example/events",
        "http://localhost:8080/events",
        "http://127.0.0.1:8080/events",
        "http://[::1]:8080/events",
    ],
)
def test_api_key_allows_https_and_local_http_collectors(endpoint) -> None:
    Config(collector_endpoint=endpoint, api_key="lz_sec_secret").validate()


def test_plaintext_http_remote_collector_without_credentials_is_allowed() -> None:
    Config(collector_endpoint="http://remote.example/events").validate()


@pytest.mark.parametrize(
    ("service", "environment", "expected_service_header", "expected_env_header"),
    [
        ("東京", "本番", "東京", "本番"),
        ("東京", "production", "東京", "production"),
        ("café", "préprod", "café", "préprod"),
        ("checkout\r\nX-Injected: 1", "prod\nnext", None, None),
    ],
)
def test_unicode_and_unsafe_service_environment_deliver_over_http(
    service: str,
    environment: str,
    expected_service_header: str | None,
    expected_env_header: str | None,
) -> None:
    received: list[tuple[str, dict[str, str], dict]] = []

    class _CaptureHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length)
            if self.headers.get("Content-Encoding") == "gzip":
                raw_body = gzip.decompress(raw_body)
            payload = json.loads(raw_body.decode("utf-8"))
            received.append((self.path, {k.lower(): v for k, v in self.headers.items()}, payload))
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"accepted","accepted":1}')

        def log_message(self, fmt: str, *args: object) -> None:  # noqa: A003
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), _CaptureHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger: Logger | None = None
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        config = Config(service=service, environment=environment, collector_endpoint=url)
        logger = Logger(config)

        ctx = logger.start_event(Params(event="unicode.delivery.test", message="hello"))
        logger.finish(ctx, "success")
        logger.emit(ctx)
        logger.flush()
    finally:
        if logger is not None:
            logger.shutdown()
        server.shutdown()
        server.server_close()

    assert len(received) == 1
    path, headers, payload = received[0]
    assert path == "/events"
    raw_service = headers.get("x-loza-service")
    raw_env = headers.get("x-loza-env")
    decoded_service = raw_service.encode("latin-1").decode("utf-8") if raw_service is not None else None
    decoded_env = raw_env.encode("latin-1").decode("utf-8") if raw_env is not None else None
    assert decoded_service == expected_service_header
    assert decoded_env == expected_env_header
    assert "x-injected" not in headers
    assert payload["source"]["service"] == service
    assert len(payload["events"]) == 1
    assert payload["events"][0]["service"] == service
    assert payload["events"][0]["environment"] == environment


def test_generated_scope_headers_utf8_wire_bytes_preserve_auth_and_overrides() -> None:
    captured: list[dict[bytes, bytes]] = []

    class _RawWireHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            _ = self.rfile.read(length)
            raw_headers = {k.lower().encode("ascii"): v.encode("latin-1") for k, v in self.headers.items()}
            captured.append(raw_headers)
            self.send_response(202)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"accepted","accepted":1}')

        def log_message(self, fmt: str, *args: object) -> None:  # noqa: A003
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), _RawWireHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger: Logger | None = None
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        config = Config(
            service="東京",
            environment="本番",
            api_key="café",
            collector_endpoint=url,
        )
        logger = Logger(config)
        sink = next(s for s in logger._config.sinks if isinstance(s, HTTPBatchSink))

        ctx = logger.start_event(Params(event="unicode.scope.default", message="hello"))
        logger.finish(ctx, "success")
        logger.emit(ctx)
        logger.flush()

        # Override generated X-Loza-Service and add a caller custom header:
        # caller-supplied values must retain Latin-1 wire bytes, while the
        # untouched generated X-Loza-Env continues transmitting UTF-8 bytes.
        sink.headers["X-Loza-Service"] = "café"
        sink.headers["X-Client"] = "café"
        ctx2 = logger.start_event(Params(event="unicode.scope.override", message="hello"))
        logger.finish(ctx2, "success")
        logger.emit(ctx2)
        logger.flush()

        # Lowercase caller header overrides generated X-Loza-Env when auth_header
        # targets a different header.
        sink.headers["x-loza-env"] = "manual"
        ctx3 = logger.start_event(Params(event="unicode.scope.lowercase_override", message="hello"))
        logger.finish(ctx3, "success")
        logger.emit(ctx3)
        logger.flush()

        # Mixed-case collision: generated X-Loza-Env + caller x-loza-env='manual'
        # + auth_header='X-Loza-Env' with API key -> auth value must win.
        sink.auth_header = "X-Loza-Env"
        ctx4 = logger.start_event(Params(event="unicode.scope.auth_mixed_case_collision", message="hello"))
        logger.finish(ctx4, "success")
        logger.emit(ctx4)
        logger.flush()

        # Lowercase auth_header targeting generated/manual X-Loza-Env must also win.
        sink.auth_header = "x-loza-env"
        ctx5 = logger.start_event(Params(event="unicode.scope.lowercase_auth_override", message="hello"))
        logger.finish(ctx5, "success")
        logger.emit(ctx5)
        logger.flush()
    finally:
        if logger is not None:
            logger.shutdown()
        server.shutdown()
        server.server_close()

    assert len(captured) == 5

    default_headers = captured[0]
    assert default_headers[b"x-loza-service"] == "東京".encode("utf-8")
    assert default_headers[b"x-loza-env"] == "本番".encode("utf-8")
    assert default_headers[b"authorization"] == b"Bearer caf\xe9"

    override_headers = captured[1]
    assert override_headers[b"x-loza-service"] == b"caf\xe9"
    assert override_headers[b"x-client"] == b"caf\xe9"
    assert override_headers[b"x-loza-env"] == "本番".encode("utf-8")
    assert override_headers[b"authorization"] == b"Bearer caf\xe9"

    lowercase_override_headers = captured[2]
    assert lowercase_override_headers[b"x-loza-env"] == b"manual"
    assert lowercase_override_headers[b"authorization"] == b"Bearer caf\xe9"

    auth_override_headers = captured[3]
    assert auth_override_headers[b"x-loza-env"] == b"caf\xe9"

    lowercase_auth_override_headers = captured[4]
    assert lowercase_auth_override_headers[b"x-loza-env"] == b"caf\xe9"
