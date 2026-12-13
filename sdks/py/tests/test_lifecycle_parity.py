from __future__ import annotations

import json
import re
import threading
import time

import pytest

import loza
from loza.core.errors import EventAlreadyFinishedError, EventClosedError, EventValidationError
from loza.core.uuidv7 import reset_id_generator, set_id_generator

UUIDV7_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


class _FailingSink:
    def write(self, payload: str) -> None:
        raise RuntimeError("boom")

    def flush(self) -> None:
        pass

    def close(self) -> None:
        pass


class _SlowCloseSink:
    def __init__(self, delay: float) -> None:
        self._delay = delay

    def write(self, payload: str) -> None:
        pass

    def flush(self) -> None:
        pass

    def flush_with_timeout(self, timeout: float) -> None:
        pass

    def close(self) -> None:
        time.sleep(self._delay)

    def close_with_timeout(self, timeout: float) -> None:
        if timeout < self._delay:
            time.sleep(max(0.0, timeout))
            raise TimeoutError("close timed out")
        time.sleep(self._delay)


def test_event_id_is_monotonic_rfc9562_uuidv7_and_custom_hook_works() -> None:
    reset_id_generator()
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("parity-py").with_sink(sink))

    ids = [logger.start_event(loza.Params(event="id.check")).event_id for _ in range(32)]
    for event_id in ids:
        assert UUIDV7_RE.match(event_id), f"invalid UUIDv7: {event_id}"
    assert len(set(ids)) == len(ids)
    # Timestamp + 12-bit sequence prefix (first 18 chars: 8-4-4) must be non-decreasing
    prefixes = [eid[:18] for eid in ids]
    assert prefixes == sorted(prefixes)

    try:
        set_id_generator(lambda prefix: f"{prefix}_custom_fixed")
        custom_ctx = logger.start_event(loza.Params(event="id.custom"))
        assert custom_ctx.event_id == "evt_custom_fixed"
    finally:
        reset_id_generator()


def test_zero_duration_ms_serialized_for_finished_event() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("parity-py").with_sink(sink))

    ctx = logger.start_event(loza.Params(event="fast.op"))
    logger.finish(ctx, "success")
    ctx.finished_at = ctx.started_at
    raw = logger.emit(ctx)
    payload = json.loads(raw)
    assert "duration_ms" in payload
    assert payload["duration_ms"] == 0


def test_post_finish_immutability_and_double_finish() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("parity-py").with_sink(sink))

    ctx = logger.start_event(loza.Params(event="immutable.op"))
    logger.finish(ctx, "success")

    with pytest.raises(EventClosedError):
        logger.enrich(ctx, loza.String("after", "nope"))
    with pytest.raises(EventClosedError):
        ctx.checkpoint("after")
    with pytest.raises(EventClosedError):
        ctx.start_process("after")
    with pytest.raises(EventClosedError):
        ctx.start_group("after")
    with pytest.raises(EventClosedError):
        ctx.start_timer("after")
    with pytest.raises(EventAlreadyFinishedError):
        logger.finish(ctx, "success")


def test_canonical_outcome_validation_in_finish() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("parity-py").with_sink(sink))

    ctx = logger.start_event(loza.Params(event="outcome.check"))
    with pytest.raises(EventValidationError):
        logger.finish(ctx, "not_a_canonical_outcome")
    # Failed finish must leave event mutable so a valid finish can still succeed.
    logger.finish(ctx, "success")
    assert ctx.outcome == "success"


def test_idempotent_reemit_and_failed_reemit_error() -> None:
    sink = loza.MemorySink()
    metrics = loza.MetricsCollector()
    cfg = loza.Test("parity-py").with_sink(sink)
    cfg.metrics = metrics
    logger = loza.New(cfg)

    ctx = logger.start_event(loza.Params(event="reemit.ok"))
    logger.finish(ctx, "success")
    first = logger.emit(ctx)
    second = logger.emit(ctx)
    assert first == second
    assert len(sink.events) == 1
    assert 'events_emitted_total{status="success"} 1' in metrics.render_prometheus()

    fail_logger = loza.New(loza.Test("parity-py").with_sink(_FailingSink()))
    fail_ctx = fail_logger.start_event(loza.Params(event="reemit.fail"))
    fail_logger.finish(fail_ctx, "success")
    with pytest.raises(loza.DeliveryError):
        fail_logger.emit(fail_ctx)
    with pytest.raises(EventClosedError):
        fail_logger.emit(fail_ctx)


def test_shutdown_idempotency_timeout_and_post_shutdown_guards() -> None:
    # Sync logger
    sink = loza.MemorySink()
    sync_logger = loza.New(loza.Test("parity-py").with_sink(sink))
    sync_logger.shutdown(timeout=1.0)
    sync_logger.shutdown(timeout=1.0)

    ctx = sync_logger.start_event(loza.Params(event="after.shutdown.sync"))
    sync_logger.finish(ctx, "success")
    with pytest.raises(RuntimeError):
        sync_logger.emit(ctx)

    # Async logger
    async_sink = loza.MemorySink()
    cfg = loza.Test("parity-py").with_sink(async_sink)
    cfg.async_config.enabled = True
    async_logger = loza.New(cfg)
    async_logger.shutdown(timeout=1.0)
    async_logger.shutdown(timeout=1.0)

    actx = async_logger.start_event(loza.Params(event="after.shutdown.async"))
    async_logger.finish(actx, "success")
    with pytest.raises(RuntimeError):
        async_logger.emit(actx)

    # Timeout support
    slow_logger = loza.New(loza.Test("parity-py").with_sink(_SlowCloseSink(0.25)))
    with pytest.raises(TimeoutError):
        slow_logger.shutdown(timeout=0.02)
