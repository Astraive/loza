from __future__ import annotations

import threading
from typing import Any

import pytest

import loza
from loza.core.config import Config
from loza.core.logger import Logger
from loza.core.metric import MetricsCollector
from loza.core.pipeline import Pipeline, RetryPolicy


class _FailingSink:
    def __init__(self, message: str = "sink failed") -> None:
        self.message = message
        self.calls = 0

    def write(self, encoded: str) -> None:
        self.calls += 1
        raise RuntimeError(self.message)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


class _RecordingSink:
    def __init__(self) -> None:
        self.events: list[str] = []
        self.flushed = False
        self.closed = False

    def write(self, encoded: str) -> None:
        self.events.append(encoded)

    def flush(self) -> None:
        self.flushed = True

    def close(self) -> None:
        self.closed = True


class _StatsProbe:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.emits: list[Any] = []
        self.drops: list[str] = []
        self.errors: list[Exception] = []
        self.delivery_failures: list[tuple[Any, Exception]] = []

    def on_emit(self, event: Any) -> None:
        with self._lock:
            self.emits.append(event)

    def on_drop(self, reason: str) -> None:
        with self._lock:
            self.drops.append(reason)

    def on_error(self, error: Exception) -> None:
        with self._lock:
            self.errors.append(error)

    def on_collector_ack(self, acks: list, errors: list, request_id: str, deduped: int) -> None:
        pass

    def on_delivery_failed(self, event: Any, error: Exception) -> None:
        with self._lock:
            self.delivery_failures.append((event, error))


class _ExplodingStatsHandler:
    def on_emit(self, event: Any) -> None:
        raise RuntimeError("on_emit boom")

    def on_drop(self, reason: str) -> None:
        raise RuntimeError("on_drop boom")

    def on_error(self, error: Exception) -> None:
        raise RuntimeError("on_error boom")

    def on_collector_ack(self, acks: list, errors: list, request_id: str, deduped: int) -> None:
        raise RuntimeError("on_collector_ack boom")

    def on_delivery_failed(self, event: Any, error: Exception) -> None:
        raise RuntimeError("on_delivery_failed boom")


def test_sync_fallback_sink_success_calls_on_emit() -> None:
    primary = _FailingSink("primary down")
    fallback = _RecordingSink()
    stats = _StatsProbe()
    metrics = MetricsCollector()

    cfg = Config.test("py-fallback-sync-ok").with_sink(primary).with_fallback_sink(fallback).with_metrics(metrics)
    cfg.stats_handler = stats
    logger = Logger(cfg)

    ctx = logger.start_event(loza.Params(event="order.created"))
    logger.finish(ctx, "success")
    encoded = logger.emit(ctx)

    assert encoded != ""
    assert len(fallback.events) == 1
    assert len(stats.emits) == 1
    assert len(stats.delivery_failures) == 0
    assert len(stats.errors) == 1
    snap = metrics.snapshot()
    assert snap["counter_vecs"]["events_emitted_total"].get("success") == 1
    assert snap["counter_vecs"]["events_emitted_total"].get("failure", 0) == 0

    logger.shutdown()
    assert fallback.flushed
    assert fallback.closed


def test_sync_fallback_sink_failure_calls_on_delivery_failed_once() -> None:
    primary = _FailingSink("primary down")
    fallback = _FailingSink("fallback down")
    stats = _StatsProbe()
    metrics = MetricsCollector()

    cfg = loza.WithFallbackSink(fallback)(Config.test("py-fallback-sync-fail").with_sink(primary).with_metrics(metrics))
    cfg.stats_handler = stats
    logger = Logger(cfg)

    ctx = logger.start_event(loza.Params(event="order.failed"))
    logger.finish(ctx, "success")
    with pytest.raises(loza.DeliveryError, match="fallback down"):
        logger.emit(ctx)

    assert fallback.calls == 1
    assert len(stats.emits) == 0
    assert len(stats.errors) == 2
    assert len(stats.delivery_failures) == 1
    snap = metrics.snapshot()
    assert snap["counter_vecs"]["events_emitted_total"].get("failure") == 1


def test_async_fallback_sink_success_calls_on_emit() -> None:
    primary = _FailingSink("primary async down")
    fallback = _RecordingSink()
    stats = _StatsProbe()
    metrics = MetricsCollector()

    cfg = (
        Config.test("py-fallback-async-ok")
        .with_async(True)
        .with_sink(primary)
        .with_fallback_sink(fallback)
        .with_metrics(metrics)
    )
    cfg.stats_handler = stats
    logger = Logger(cfg)
    assert logger._pipeline is not None
    logger._pipeline.retry_policy = RetryPolicy(max_attempts=1, base_delay=0.0, max_delay=0.0)

    ctx = logger.start_event(loza.Params(event="async.fallback.ok"))
    logger.finish(ctx, "success")
    logger.emit(ctx)
    logger.shutdown()

    assert len(fallback.events) == 1
    assert len(stats.emits) == 1
    assert len(stats.delivery_failures) == 0
    assert fallback.flushed
    assert fallback.closed


def test_async_fallback_sink_failure_invokes_stats_on_error_and_delivery_failed() -> None:
    primary = _FailingSink("primary async down")
    fallback = _FailingSink("fallback async down")
    stats = _StatsProbe()
    metrics = MetricsCollector()

    cfg = (
        Config.test("py-fallback-async-fail")
        .with_async(True)
        .with_sink(primary)
        .with_fallback_sink(fallback)
        .with_metrics(metrics)
    )
    cfg.stats_handler = stats
    logger = Logger(cfg)
    assert logger._pipeline is not None
    logger._pipeline.retry_policy = RetryPolicy(max_attempts=1, base_delay=0.0, max_delay=0.0)
    logger._pipeline.offline_buffer = None

    ctx = logger.start_event(loza.Params(event="async.fallback.fail"))
    logger.finish(ctx, "success")
    logger.emit(ctx)
    logger.shutdown()

    assert fallback.calls == 1
    assert len(stats.errors) >= 2
    assert len(stats.delivery_failures) == 1
    snap = metrics.snapshot()
    assert snap["counter_vecs"]["events_emitted_total"].get("failure", 0) >= 1


def test_reconfigure_passes_stats_handler_and_fallback_to_pipeline() -> None:
    primary = _FailingSink("reconfig primary down")
    fallback = _FailingSink("reconfig fallback down")
    stats = _StatsProbe()

    logger = Logger(Config.test("initial"))
    cfg = Config.test("reconfigured").with_async(True).with_sink(primary).with_fallback_sink(fallback)
    cfg.stats_handler = stats
    logger._reconfigure(cfg)
    assert logger._pipeline is not None
    logger._pipeline.retry_policy = RetryPolicy(max_attempts=1, base_delay=0.0, max_delay=0.0)
    logger._pipeline.offline_buffer = None

    ctx = logger.start_event(loza.Params(event="reconfig.event"))
    logger.finish(ctx, "success")
    logger.emit(ctx)
    logger.shutdown()

    assert len(stats.errors) >= 2
    assert len(stats.delivery_failures) == 1


def test_exploding_stats_handler_is_isolated_in_sync_and_async() -> None:
    stats = _ExplodingStatsHandler()

    # Sync path
    sync_cfg = (
        Config.test("py-exploding-sync")
        .with_sink(_FailingSink("boom"))
        .with_fallback_sink(_FailingSink("fallback boom"))
    )
    sync_cfg.stats_handler = stats
    sync_logger = Logger(sync_cfg)
    ctx = sync_logger.start_event(loza.Params(event="sync.boom"))
    sync_logger.finish(ctx, "success")
    with pytest.raises(loza.DeliveryError, match="fallback boom"):
        sync_logger.emit(ctx)

    # Async path
    pipeline = Pipeline(
        [_FailingSink("async boom")],
        retry_policy=RetryPolicy(max_attempts=1, base_delay=0.0, max_delay=0.0),
        fallback_sink=_FailingSink("async fallback boom"),
        stats_handler=stats,
    )
    pipeline.start(1)
    pipeline.enqueue('{"event":"async.boom"}')
    pipeline.close()
