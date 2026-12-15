from __future__ import annotations

from typing import Any

from .file import FileSink
from .httpbatch import HTTPBatchSink, NoopSink
from .memory import MemorySink
from .stdout import StdoutSink


class MultiSink:
    """Fan-out sink that writes to multiple sinks."""

    def __init__(self, *sinks: Any) -> None:
        self._sinks = list(sinks)

    def write(self, encoded: str) -> None:
        for sink in self._sinks:
            sink.write(encoded)

    def write_batch(self, encoded_events: list[str]) -> None:
        for sink in self._sinks:
            write_batch = getattr(sink, "write_batch", None)
            if callable(write_batch):
                write_batch(encoded_events)
            else:
                for event in encoded_events:
                    sink.write(event)

    def flush(self) -> None:
        for sink in self._sinks:
            flush_fn = getattr(sink, "flush", None)
            if callable(flush_fn):
                flush_fn()

    def close(self) -> None:
        for sink in self._sinks:
            close_fn = getattr(sink, "close", None)
            if callable(close_fn):
                close_fn()


def multi_sink(*sinks: Any) -> MultiSink:
    return MultiSink(*sinks)


def drain(sink: Any) -> None:
    flush_fn = getattr(sink, "flush", None)
    if callable(flush_fn):
        flush_fn()


def pause(sink: Any) -> None:
    pause_fn = getattr(sink, "pause", None)
    if callable(pause_fn):
        pause_fn()


def resume(sink: Any) -> None:
    resume_fn = getattr(sink, "resume", None)
    if callable(resume_fn):
        resume_fn()


def queue_size(sink: Any) -> int:
    qs = getattr(sink, "queue_size", None)
    if callable(qs):
        return qs()
    if isinstance(qs, int):
        return qs
    return 0


def health(sink: Any) -> bool | None:
    """Return the sink's reported health, or ``None`` when no check exists.

    ``True``/``False`` are verdicts reported by a sink that implements
    ``health()``. ``None`` means the check is unavailable, so the sink's health
    is *unverified* rather than healthy. Callers must handle ``None`` instead of
    interpreting the former unconditional ``True`` as a clean bill of health.
    """
    health_fn = getattr(sink, "health", None)
    if callable(health_fn):
        return health_fn()
    return None


def otlp_sink(endpoint: str = "", **kwargs: Any) -> HTTPBatchSink:
    return HTTPBatchSink(
        endpoint=endpoint or "http://127.0.0.1:9308/events",
        **kwargs,
    )


KAFKA_TOPIC_HEADER = "X-Loza-Kafka-Topic"


def kafka_sink(endpoint: str = "", topic: str = "", **kwargs: Any) -> HTTPBatchSink:
    """Send events to the collector with Kafka routing metadata.

    The collector must have a Kafka sink configured to handle these events.
    When ``topic`` is non-empty (after stripping whitespace), it is sent via the
    ``X-Loza-Kafka-Topic`` HTTP header without overwriting ``service``.
    """
    headers = dict(kwargs.pop("headers", None) or {})
    if topic.strip():
        headers[KAFKA_TOPIC_HEADER] = topic
    return HTTPBatchSink(
        endpoint=endpoint or "http://127.0.0.1:9308/events",
        headers=headers,
        **kwargs,
    )


# PascalCase aliases
MultiSinkFactory = multi_sink
Drain = drain
Pause = pause
Resume = resume
QueueSize = queue_size
Health = health
OTLPSink = otlp_sink
KafkaSink = kafka_sink

__all__ = [
    "FileSink",
    "HTTPBatchSink",
    "MemorySink",
    "NoopSink",
    "StdoutSink",
    "MultiSink",
    "multi_sink",
    "MultiSinkFactory",
    "drain",
    "Drain",
    "pause",
    "Pause",
    "resume",
    "Resume",
    "queue_size",
    "QueueSize",
    "health",
    "Health",
    "otlp_sink",
    "OTLPSink",
    "KAFKA_TOPIC_HEADER",
    "kafka_sink",
    "KafkaSink",
]
