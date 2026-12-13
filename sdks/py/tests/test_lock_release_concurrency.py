"""Gated concurrency regression tests for lock release before blocking I/O.

These tests use deterministic barriers and events (not sleep-based timing races)
to prove that:
- Synchronous ``Logger.emit`` executes ``sink.write`` concurrently across threads.
- ``Pipeline.enqueue`` does not block behind ``Pipeline.flush_until``.
- ``Logger.shutdown`` rejects new emits immediately, waits for in-flight writes,
  and times out cleanly without closing sinks if in-flight work exceeds the deadline.
- ``Pipeline.enqueue`` releases ``Pipeline._lock`` before spooling to
  ``DiskOfflineBuffer``, ``Pipeline._close_until`` waits for in-flight spools,
  and ``DiskOfflineBuffer.append`` coalesces concurrent writers into a single
  ``os.fsync`` while preserving per-call durability.
"""

from __future__ import annotations

import os
import threading
from pathlib import Path

import pytest

import loza
from loza.core.pipeline import DiskOfflineBuffer, EnqueueOutcome, Pipeline, RetryPolicy


class _BarrierWriteSink:
    """Blocks inside write() until `parties` threads are simultaneously inside."""

    def __init__(self, parties: int = 2) -> None:
        self.barrier = threading.Barrier(parties, timeout=2.0)
        self._lock = threading.Lock()
        self.events: list[str] = []

    def write(self, encoded: str) -> None:
        self.barrier.wait()
        with self._lock:
            self.events.append(encoded)

    def flush(self) -> None:
        return None

    def close(self) -> None:
        return None


def test_sync_logger_emit_enters_sink_write_concurrently() -> None:
    sink = _BarrierWriteSink(parties=2)
    logger = loza.Logger(loza.Config.test("parallel-sync-emit").with_sink(sink))
    errors: list[BaseException] = []

    def emit_one(idx: int) -> None:
        try:
            logger.info(f"concurrent-{idx}")
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=emit_one, args=(i,)) for i in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)

    logger.shutdown()
    assert errors == [], f"concurrent sync emits failed or deadlocked: {errors}"
    assert len(sink.events) == 2


class _GatedFlushSink:
    def __init__(self) -> None:
        self.flush_entered = threading.Event()
        self.flush_release = threading.Event()
        self.write_entered = threading.Event()
        self.write_release = threading.Event()
        self.gate_write = False
        self._lock = threading.Lock()
        self.events: list[str] = []

    def write_batch(self, encoded_events: list[str]) -> None:
        if self.gate_write:
            self.write_entered.set()
            assert self.write_release.wait(timeout=5.0)
        with self._lock:
            self.events.extend(encoded_events)

    def flush(self) -> None:
        self.flush_entered.set()
        assert self.flush_release.wait(timeout=5.0)

    def close(self) -> None:
        return None


def test_pipeline_enqueue_succeeds_while_flush_until_blocked_in_sink_flush() -> None:
    sink = _GatedFlushSink()
    pipeline = Pipeline([sink], queue_size=32, retry_policy=RetryPolicy(max_attempts=1, base_delay=0))

    flusher = threading.Thread(target=pipeline.flush_until, args=(None,))
    flusher.start()
    assert sink.flush_entered.wait(timeout=2.0)

    # While flush_until is blocked inside sink.flush(), enqueue must succeed immediately.
    enqueued_done = threading.Event()
    outcome_holder: list[EnqueueOutcome] = []

    def produce() -> None:
        outcome_holder.append(pipeline.enqueue('{"event":"during-flush"}'))
        enqueued_done.set()

    producer = threading.Thread(target=produce)
    producer.start()
    assert enqueued_done.wait(timeout=1.0), "Pipeline.enqueue blocked behind Pipeline.flush_until"
    producer.join(timeout=2.0)
    assert outcome_holder == [EnqueueOutcome.QUEUED]

    sink.flush_release.set()
    flusher.join(timeout=2.0)
    pipeline.close()
    assert '{"event":"during-flush"}' in sink.events


def test_pipeline_enqueue_succeeds_while_flush_until_blocked_in_drain_once() -> None:
    sink = _GatedFlushSink()
    sink.gate_write = True
    sink.flush_release.set()
    pipeline = Pipeline([sink], queue_size=32, retry_policy=RetryPolicy(max_attempts=1, base_delay=0))
    assert pipeline.enqueue('{"event":"initial"}') is EnqueueOutcome.QUEUED

    flusher = threading.Thread(target=pipeline.flush_until, args=(None,))
    flusher.start()
    assert sink.write_entered.wait(timeout=2.0)

    # While flush_until is blocked inside drain_once -> write_batch, enqueue must not stall.
    enqueued_done = threading.Event()
    outcome_holder: list[EnqueueOutcome] = []

    def produce() -> None:
        outcome_holder.append(pipeline.enqueue('{"event":"during-drain"}'))
        enqueued_done.set()

    producer = threading.Thread(target=produce)
    producer.start()
    assert enqueued_done.wait(timeout=1.0), "Pipeline.enqueue blocked behind drain_once"
    producer.join(timeout=2.0)
    assert outcome_holder == [EnqueueOutcome.QUEUED]

    sink.gate_write = False
    sink.write_release.set()
    flusher.join(timeout=2.0)
    pipeline.close()
    assert '{"event":"initial"}' in sink.events
    assert '{"event":"during-drain"}' in sink.events


class _GatedLifecycleSink:
    def __init__(self) -> None:
        self.write_entered = threading.Event()
        self.write_release = threading.Event()
        self.write_finished = threading.Event()
        self.order: list[str] = []
        self._lock = threading.Lock()
        self.close_calls = 0

    def write(self, _encoded: str) -> None:
        self.write_entered.set()
        assert self.write_release.wait(timeout=5.0)
        with self._lock:
            self.order.append("write_done")
        self.write_finished.set()

    def flush(self) -> None:
        with self._lock:
            self.order.append("flush")

    def flush_with_timeout(self, _timeout: float) -> None:
        self.flush()

    def close(self) -> None:
        with self._lock:
            self.close_calls += 1
            self.order.append("close")

    def close_with_timeout(self, _timeout: float) -> None:
        self.close()


def test_logger_shutdown_rejects_new_emits_waits_for_inflight_and_times_out_cleanly() -> None:
    sink = _GatedLifecycleSink()
    logger = loza.Logger(loza.Config.test("shutdown-inflight").with_sink(sink))

    emitter = threading.Thread(target=logger.info, args=("in-flight",))
    emitter.start()
    assert sink.write_entered.wait(timeout=2.0)

    # Shutdown with a short deadline must reject new emits and time out without closing sinks.
    shutdown_error: list[BaseException] = []
    shutdown_started = threading.Event()

    def run_short_shutdown() -> None:
        shutdown_started.set()
        try:
            logger.shutdown(timeout=0.08)
        except BaseException as exc:
            shutdown_error.append(exc)

    shutter = threading.Thread(target=run_short_shutdown)
    shutter.start()
    assert shutdown_started.wait(timeout=1.0)

    # Wait until shutdown sets _closing = True
    with logger._lifecycle_cond:
        assert logger._lifecycle_cond.wait_for(lambda: logger._closing, timeout=1.0)

    # New emit must be rejected immediately with RuntimeError while shutdown is waiting.
    with pytest.raises(RuntimeError, match="shut down"):
        logger.info("rejected-during-shutdown")

    shutter.join(timeout=2.0)
    assert len(shutdown_error) == 1
    assert isinstance(shutdown_error[0], TimeoutError)
    assert sink.close_calls == 0

    # Release the in-flight write, wait for it to finish, then retry shutdown.
    sink.write_release.set()
    emitter.join(timeout=2.0)
    assert sink.write_finished.is_set()

    logger.shutdown(timeout=1.0)
    assert sink.close_calls == 1
    assert sink.order == ["write_done", "flush", "close"]


def test_logger_shutdown_waits_for_inflight_write_before_closing_sink() -> None:
    sink = _GatedLifecycleSink()
    logger = loza.Logger(loza.Config.test("shutdown-wait").with_sink(sink))

    emitter = threading.Thread(target=logger.info, args=("in-flight",))
    emitter.start()
    assert sink.write_entered.wait(timeout=2.0)

    shutdown_done = threading.Event()

    def run_shutdown() -> None:
        logger.shutdown()
        shutdown_done.set()

    shutter = threading.Thread(target=run_shutdown)
    shutter.start()

    with logger._lifecycle_cond:
        assert logger._lifecycle_cond.wait_for(lambda: logger._closing, timeout=1.0)

    assert not shutdown_done.is_set()
    assert sink.close_calls == 0

    sink.write_release.set()
    emitter.join(timeout=2.0)
    shutter.join(timeout=2.0)

    assert shutdown_done.is_set()
    assert sink.close_calls == 1
    assert sink.order == ["write_done", "flush", "close"]


class _GatedOfflineBuffer:
    """Offline buffer that verifies Pipeline._lock is not held during append()."""

    def __init__(self, pipeline_ref: list[Pipeline]) -> None:
        self.pipeline_ref = pipeline_ref
        self.append_entered = threading.Event()
        self.append_release = threading.Event()
        self.lock_was_free: bool | None = None
        self._lock = threading.Lock()
        self._items: list[str] = []

    def append(self, encoded: str) -> None:
        pipe = self.pipeline_ref[0]
        acquired = pipe._lock.acquire(blocking=False)
        self.lock_was_free = acquired
        if acquired:
            pipe._lock.release()
        self.append_entered.set()
        assert self.append_release.wait(timeout=5.0)
        with self._lock:
            self._items.append(encoded)

    def peek(self, limit: int = 1024) -> list[str]:
        with self._lock:
            return list(self._items)[:limit]

    def ack(self, count: int) -> None:
        with self._lock:
            del self._items[:count]


class _CloseTrackingSink:
    def __init__(self) -> None:
        self.events: list[str] = []
        self.close_calls = 0

    def write_batch(self, encoded_events: list[str]) -> None:
        self.events.extend(encoded_events)

    def write_batch_until(self, encoded_events: list[str], _deadline: float) -> None:
        self.write_batch(encoded_events)

    def flush_with_timeout(self, _timeout: float) -> None:
        return None

    def close_with_timeout(self, _timeout: float) -> None:
        self.close_calls += 1


def test_pipeline_enqueue_releases_lock_during_spool_and_close_waits_for_spools() -> None:
    pipe_ref: list[Pipeline] = []
    offline = _GatedOfflineBuffer(pipe_ref)
    sink = _CloseTrackingSink()
    pipeline = Pipeline(
        [sink],
        queue_size=1,
        offline_buffer=offline,  # type: ignore[arg-type]
        retry_policy=RetryPolicy(max_attempts=1, base_delay=0),
    )
    pipe_ref.append(pipeline)

    # Fill the live queue so the next enqueue triggers offline spooling.
    assert pipeline.enqueue("queued-1") is EnqueueOutcome.QUEUED

    spool_outcome: list[EnqueueOutcome] = []

    def run_spool() -> None:
        spool_outcome.append(pipeline.enqueue("spooled-1"))

    spooler = threading.Thread(target=run_spool)
    spooler.start()
    assert offline.append_entered.wait(timeout=2.0)

    # Pipeline._lock must NOT have been held when offline.append() ran.
    assert offline.lock_was_free is True

    # Closing with a short timeout while a spool is in-flight must time out without closing sinks.
    with pytest.raises(TimeoutError, match="spool"):
        pipeline.close(timeout=0.05)
    assert sink.close_calls == 0

    # Release the spool, then retry close: spooled event must be replayed and sink closed once.
    offline.append_release.set()
    spooler.join(timeout=2.0)
    assert spool_outcome == [EnqueueOutcome.BUFFERED]

    pipeline.close(timeout=1.0)
    assert sink.close_calls == 1
    assert sorted(sink.events) == ["queued-1", "spooled-1"]


def test_disk_offline_buffer_coalesces_concurrent_appends_into_single_fsync(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spool_path = tmp_path / "group-commit.ndjson"
    buf = DiskOfflineBuffer(spool_path)

    real_fsync = os.fsync
    first_fsync_entered = threading.Event()
    first_fsync_release = threading.Event()
    fsync_lock = threading.Lock()
    fsync_calls = [0]

    def gated_fsync(fd: int) -> None:
        with fsync_lock:
            call_num = fsync_calls[0] + 1
            fsync_calls[0] = call_num
        if call_num == 1:
            first_fsync_entered.set()
            assert first_fsync_release.wait(timeout=5.0)
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", gated_fsync)

    # Thread 1 becomes leader for the first batch and blocks inside os.fsync().
    leader = threading.Thread(target=buf.append, args=('{"id":0}',))
    leader.start()
    assert first_fsync_entered.wait(timeout=2.0)

    # Start 4 concurrent waiters while leader is inside os.fsync().
    waiter_count = 4
    waiters = [threading.Thread(target=buf.append, args=(f'{{"id":{i}}}',)) for i in range(1, waiter_count + 1)]
    for t in waiters:
        t.start()

    # Wait until all 4 waiters have appended to the pending batch.
    with buf._batch_cond:
        assert buf._batch_cond.wait_for(
            lambda: buf._pending_batch is not None and len(buf._pending_batch.lines) == waiter_count,
            timeout=2.0,
        )

    # Release the first fsync; all 4 waiters must coalesce into a single 2nd fsync.
    first_fsync_release.set()
    leader.join(timeout=2.0)
    for t in waiters:
        t.join(timeout=2.0)

    assert fsync_calls[0] == 2, f"expected 2 fsyncs (1 leader + 1 coalesced batch), got {fsync_calls[0]}"

    # Durability check: all 5 events must be on disk immediately after return.
    persisted = DiskOfflineBuffer(spool_path).peek(limit=10)
    assert sorted(persisted) == [f'{{"id":{i}}}' for i in range(waiter_count + 1)]


def test_disk_offline_buffer_propagates_fsync_error_to_all_batch_waiters(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spool_path = tmp_path / "group-commit-err.ndjson"
    buf = DiskOfflineBuffer(spool_path)

    real_fsync = os.fsync
    first_entered = threading.Event()
    first_release = threading.Event()
    calls = [0]

    def flaky_fsync(fd: int) -> None:
        calls[0] += 1
        if calls[0] == 1:
            first_entered.set()
            assert first_release.wait(timeout=5.0)
            real_fsync(fd)
            return
        if calls[0] == 2:
            raise OSError("disk full")
        real_fsync(fd)

    monkeypatch.setattr(os, "fsync", flaky_fsync)

    leader = threading.Thread(target=buf.append, args=('{"id":0}',))
    leader.start()
    assert first_entered.wait(timeout=2.0)

    errors: list[BaseException] = []
    err_lock = threading.Lock()

    def failing_append(i: int) -> None:
        try:
            buf.append(f'{{"id":{i}}}')
        except BaseException as exc:
            with err_lock:
                errors.append(exc)

    waiters = [threading.Thread(target=failing_append, args=(i,)) for i in range(1, 4)]
    for t in waiters:
        t.start()

    with buf._batch_cond:
        assert buf._batch_cond.wait_for(
            lambda: buf._pending_batch is not None and len(buf._pending_batch.lines) == 3,
            timeout=2.0,
        )

    first_release.set()
    leader.join(timeout=2.0)
    for t in waiters:
        t.join(timeout=2.0)

    assert len(errors) == 3
    assert all(isinstance(e, OSError) and "disk full" in str(e) for e in errors)

    # Buffer remains usable after error.
    buf.append('{"id":99}')
    assert '{"id":99}' in DiskOfflineBuffer(spool_path).peek(limit=20)
