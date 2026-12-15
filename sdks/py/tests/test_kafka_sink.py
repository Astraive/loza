from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from loza.sinks import KAFKA_TOPIC_HEADER, kafka_sink


def _start_capture_server() -> tuple[ThreadingHTTPServer, str, list[dict[str, Any]]]:
    captured: list[dict[str, Any]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            captured.append(
                {
                    "headers": {k.lower(): v for k, v in self.headers.items()},
                    "body": json.loads(body.decode("utf-8")),
                }
            )
            resp = json.dumps(
                {
                    "request_id": "req-1",
                    "status": "accepted",
                    "accepted": 1,
                    "rejected": 0,
                    "invalid": 0,
                    "acks": [],
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

        def log_message(self, format: str, *args: object) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}/events", captured


def test_kafka_sink_sends_topic_header_without_overwriting_service() -> None:
    """Topic is attached via X-Loza-Kafka-Topic while service remains untouched."""
    sink = kafka_sink(topic="orders", service="checkout")

    assert sink.service == "checkout"
    assert sink.headers[KAFKA_TOPIC_HEADER] == "orders"


def test_kafka_sink_omits_header_when_topic_is_empty_or_whitespace() -> None:
    empty_sink = kafka_sink(topic="", service="checkout")
    whitespace_sink = kafka_sink(topic="   \t\n ", service="checkout")

    assert empty_sink.service == "checkout"
    assert KAFKA_TOPIC_HEADER not in empty_sink.headers
    assert whitespace_sink.service == "checkout"
    assert KAFKA_TOPIC_HEADER not in whitespace_sink.headers


def test_kafka_sink_without_service_leaves_service_empty() -> None:
    sink_with_topic = kafka_sink(topic="orders")
    default_sink = kafka_sink()

    assert sink_with_topic.service == ""
    assert sink_with_topic.headers[KAFKA_TOPIC_HEADER] == "orders"
    assert default_sink.service == ""
    assert KAFKA_TOPIC_HEADER not in default_sink.headers


def test_kafka_sink_delivers_topic_header_over_http() -> None:
    import loza

    server, endpoint, captured = _start_capture_server()
    try:
        sink = kafka_sink(
            endpoint=endpoint,
            topic="orders-events",
            service="checkout",
            enable_compression=False,
            retries=0,
        )
        logger = loza.new(loza.Config.test("checkout").with_sink(sink))
        logger.info("order.created")
        sink.flush()

        assert len(captured) == 1
        assert captured[0]["headers"].get("x-loza-kafka-topic") == "orders-events"
        assert captured[0]["body"]["source"]["service"] == "checkout"

        empty_topic_sink = kafka_sink(
            endpoint=endpoint,
            topic="   ",
            service="checkout",
            enable_compression=False,
            retries=0,
        )
        logger2 = loza.new(loza.Config.test("checkout").with_sink(empty_topic_sink))
        logger2.info("order.updated")
        empty_topic_sink.flush()

        assert len(captured) == 2
        assert "x-loza-kafka-topic" not in captured[1]["headers"]
        assert captured[1]["body"]["source"]["service"] == "checkout"
    finally:
        server.shutdown()
        server.server_close()
