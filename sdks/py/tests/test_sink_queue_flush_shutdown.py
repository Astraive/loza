from __future__ import annotations

import time
from threading import Event, Thread, current_thread

import pytest

import loza
from loza.core.pipeline import DiskOfflineBuffer, Pipeline, RetryPolicy
from loza.core.sink import SinkTimeoutUnsupportedError


def test_sink_queue_flush_shutdown_helpers():
    logger, sink = loza.TestLogger()
    logger.info("hello")
    logger.flush()
    assert len(loza.DecodeEvents(sink)) == 1

    ms = loza.multi_sink(loza.MemorySink(), loza.MemorySink())
    ms.write('{"test": true}')
    assert len(ms._sinks) == 2

    s = loza.MemorySink()
    loza.drain(s)
    loza.pause(s)
    loza.resume(s)
    assert loza.queue_size(s) == 0
    assert loza.health(s) is True
    assert loza.otlp_sink() is not None

    loza.flush()
    loza.shutdown()


class _RecordingTimeoutLogger:
    def __init__(self) -> None:
        self.flush_calls: list[float] = []
        self.shutdown_calls: list[float] = []

    def flush(self, timeout: float = 30.0) -> None:
        self.flush_calls.append(timeout)

    def shutdown(self, timeout: float = 30.0) -> None:
        self.shutdown_calls.append(timeout)


def test_flush_and_shutdown_forward_timeout(monkeypatch):
    recorder = _RecordingTimeoutLogger()
    monkeypatch.setattr(loza, "_default", recorder)

    loza.flush(2.5)
    loza.shutdown(1.5)

    assert recorder.flush_calls == [2.5]
    assert recorder.shutdown_calls == [1.5]


def test_flush_and_shutdown_omit_timeout_when_unspecified(monkeypatch):
    recorder = _RecordingTimeoutLogger()
    monkeypatch.setattr(loza, "_default", recorder)

    loza.flush()
    loza.shutdown()

    assert recorder.flush_calls == [30.0]
    assert recorder.shutdown_calls == [30.0]


def test_disk_offline_buffer_acknowledges_only_after_delivery(tmp_path):
    path = tmp_path / "offline.ndjson"
    buffer = DiskOfflineBuffer(path)
    buffer.append("one")
    buffer.append("two")

    assert buffer.peek(1) == ["one"]
    assert DiskOfflineBuffer(path).peek(2) == ["one", "two"]

    buffer.ack(1)
    assert DiskOfflineBuffer(path).peek(2) == ["two"]


class _ReplaySink:
    def __init__(self, failure: Exception | None = None) -> None:
        self.failure = failure
        self.events: list[str] = []

    def write_batch(self, events: list[str]) -> None:
        if self.failure is not None:
            raise self.failure
        self.events.extend(events)


def test_pipeline_acknowledges_successful_disk_replay(tmp_path):
    buffer = DiskOfflineBuffer(tmp_path / "successful.ndjson")
    buffer.append("one")
    sink = _ReplaySink()

    Pipeline([sink], offline_buffer=buffer).close()

    assert sink.events == ["one"]
    assert buffer.peek() == []


def test_pipeline_retains_failed_disk_replay(tmp_path):
    buffer = DiskOfflineBuffer(tmp_path / "failed.ndjson")
    buffer.append("one")

    Pipeline(
        [_ReplaySink(RuntimeError("offline"))],
        retry_policy=RetryPolicy(max_attempts=1, base_delay=0),
        offline_buffer=buffer,
    ).close()

    assert DiskOfflineBuffer(buffer.path).peek() == ["one"]


class _BlockingSink:
    def __init__(self) -> None:
        self.entered = Event()
        self.release = Event()
        self.closed = False

    def write_batch(self, _events: list[str]) -> None:
        self.entered.set()
        self.release.wait()

    def write_batch_until(self, _events: list[str], deadline: float) -> None:
        remaining = max(0.0, deadline - time.monotonic())
        if not self.release.wait(remaining):
            raise TimeoutError("blocking test sink expired")

    def write_until(self, _encoded: str, _deadline: float) -> None:
        return None

    def flush(self) -> None:
        return None

    def flush_with_timeout(self, _timeout: float) -> None:
        return None

    def close(self) -> None:
        self.closed = True

    def close_with_timeout(self, _timeout: float) -> None:
        self.closed = True


def test_pipeline_timeout_does_not_close_sinks_under_live_workers():
    sink = _BlockingSink()
    pipeline = Pipeline([sink], retry_policy=RetryPolicy(max_attempts=1, base_delay=0))
    pipeline.start()
    assert pipeline.try_enqueue("event")
    assert sink.entered.wait(1)

    with pytest.raises(TimeoutError, match="worker"):
        pipeline.close(timeout=0.01)
    assert sink.closed is False

    sink.release.set()
    pipeline.close(timeout=1)
    assert sink.closed is True


class _LegacyBlockingSink:
    def __init__(self) -> None:
        self.entered = Event()
        self.release = Event()
        self.close_calls = 0

    def write_batch(self, _events: list[str]) -> None:
        self.entered.set()
        self.release.wait()

    def flush(self) -> None:
        return None

    def close(self) -> None:
        self.close_calls += 1


def test_timed_async_shutdown_preflights_legacy_worker_write() -> None:
    sink = _LegacyBlockingSink()
    pipeline = Pipeline([sink], retry_policy=RetryPolicy(max_attempts=1, base_delay=0))
    pipeline.start()
    assert pipeline.try_enqueue("event")
    assert sink.entered.wait(1)

    with pytest.raises(SinkTimeoutUnsupportedError, match="write_until"):
        pipeline.close_until(time.monotonic() + 0.1)
    assert sink.close_calls == 0
    assert pipeline.stop.is_set() is False

    sink.release.set()
    pipeline.close()


def test_timed_pipeline_preflights_legacy_write_before_worker_signal() -> None:
    sink = _LegacyBlockingSink()
    pipeline = Pipeline([sink], retry_policy=RetryPolicy(max_attempts=1, base_delay=0))
    assert pipeline.try_enqueue("event")

    with pytest.raises(SinkTimeoutUnsupportedError, match="write_until"):
        pipeline.flush_until(time.monotonic() + 0.1)
    assert sink.entered.is_set() is False
    assert pipeline.queue.qsize() == 1
    assert pipeline._flush_requested is False

    with pytest.raises(SinkTimeoutUnsupportedError, match="write_until"):
        pipeline.close_until(time.monotonic() + 0.1)
    assert sink.entered.is_set() is False
    assert pipeline.stop.is_set() is False
    assert pipeline.queue.qsize() == 1

    sink.release.set()
    pipeline.close()
    assert sink.entered.is_set() is True


class _TimedWorkerSink(loza.MemorySink):
    def __init__(self) -> None:
        super().__init__()
        self.deadlines: list[float] = []
        self.write_threads: list[str] = []
        self.legacy_writes = 0
        self.timed_write_called = Event()

    def write(self, encoded: str) -> None:
        self.legacy_writes += 1
        super().write(encoded)

    def write_batch_until(self, encoded_events: list[str], deadline: float) -> None:
        self.deadlines.append(deadline)
        self.write_threads.append(current_thread().name)
        self.timed_write_called.set()
        raise TimeoutError("cooperative worker write expired")


def test_timed_async_flush_deadline_race_uses_worker_cooperative_write_deadline() -> None:
    sink = _TimedWorkerSink()
    pipeline = Pipeline([sink], max_batch_bytes=1024, retry_policy=RetryPolicy(max_attempts=1, base_delay=0))
    worker_before_sink_dispatch = Event()
    release_worker = Event()
    write_sink = pipeline._write_sink_with_retry

    def pause_before_sink_dispatch(
        target: object,
        events: list[str],
        *,
        deadline: float | None = None,
    ) -> Exception | None:
        worker_before_sink_dispatch.set()
        assert release_worker.wait(1)
        return write_sink(target, events, deadline=deadline)

    pipeline._write_sink_with_retry = pause_before_sink_dispatch
    pipeline.start()
    assert pipeline.try_enqueue("event")
    assert worker_before_sink_dispatch.wait(1)

    deadline = time.monotonic() + 1

    def release_after_flush_request() -> None:
        with pipeline._work_condition:
            assert pipeline._work_condition.wait_for(lambda: pipeline._flush_requested, timeout=1)
        release_worker.set()

    releaser = Thread(target=release_after_flush_request)
    releaser.start()
    with pytest.raises(TimeoutError, match="worker write"):
        pipeline.flush_until(deadline)
    releaser.join(1)

    assert release_worker.is_set()
    assert sink.timed_write_called.is_set()
    assert sink.deadlines == [deadline]
    assert sink.write_threads[0].startswith("loza-pipeline-")
    assert sink.legacy_writes == 0
    assert pipeline.queue.qsize() == 1


class _CooperativeSlowSink(loza.MemorySink):
    def __init__(self, flush_delay: float = 0.0) -> None:
        super().__init__()
        self.flush_delay = flush_delay
        self.flush_timeouts: list[float] = []
        self.close_timeouts: list[float] = []
        self.closed = False

    def flush_with_timeout(self, timeout: float) -> None:
        self.flush_timeouts.append(timeout)
        if self.flush_delay > timeout:
            time.sleep(timeout)
            raise TimeoutError("finite sink flush expired")
        time.sleep(self.flush_delay)

    def close_with_timeout(self, timeout: float) -> None:
        self.close_timeouts.append(timeout)
        self.closed = True


class _LegacySlowSink:
    def __init__(self, delay: float = 0.12) -> None:
        self.delay = delay
        self.flush_calls = 0
        self.close_calls = 0

    def write(self, _encoded: str) -> None:
        pass

    def flush(self) -> None:
        self.flush_calls += 1
        time.sleep(self.delay)

    def close(self) -> None:
        self.close_calls += 1


def test_actual_logger_flush_observes_cooperative_sink_timeout() -> None:
    sink = _CooperativeSlowSink(flush_delay=0.12)
    logger = loza.Logger(loza.Config.test("flush-timeout").with_sink(sink))
    started = time.monotonic()

    with pytest.raises(TimeoutError, match="expired"):
        logger.flush(timeout=0.01)

    assert sink.flush_timeouts[0] <= 0.01
    assert time.monotonic() - started < 0.1
    assert sink.closed is False


def test_finite_timeout_rejects_legacy_sink_before_calling_it() -> None:
    sink = _LegacySlowSink()
    logger = loza.Logger(loza.Config.test("legacy-timeout").with_sink(sink))

    with pytest.raises(SinkTimeoutUnsupportedError, match="flush_with_timeout"):
        logger.flush(timeout=0.001)
    assert sink.flush_calls == 0

    with pytest.raises(SinkTimeoutUnsupportedError, match="flush_with_timeout"):
        logger.shutdown(timeout=0.001)
    assert sink.flush_calls == 0
    assert sink.close_calls == 0


def test_actual_sync_shutdown_keeps_sink_open_when_flush_times_out() -> None:
    sink = _CooperativeSlowSink(flush_delay=0.12)
    logger = loza.Logger(loza.Config.test("shutdown-timeout").with_sink(sink))
    started = time.monotonic()

    with pytest.raises(TimeoutError, match="expired"):
        logger.shutdown(timeout=0.01)

    assert time.monotonic() - started < 0.1
    assert sink.close_timeouts == []
    assert sink.closed is False


def test_sync_shutdown_shares_one_remaining_deadline_across_sink_calls() -> None:
    sink = _CooperativeSlowSink(flush_delay=0.005)
    logger = loza.Logger(loza.Config.test("shutdown-deadline").with_sink(sink))

    logger.shutdown(timeout=0.5)

    assert sink.flush_timeouts[0] <= 0.5
    assert sink.close_timeouts[0] < sink.flush_timeouts[0]
    assert sink.closed is True


def test_omitted_timeout_keeps_legacy_sink_lifecycle() -> None:
    sink = _LegacySlowSink(delay=0)
    logger = loza.Logger(loza.Config.test("legacy-default").with_sink(sink))

    logger.flush()
    logger.shutdown()

    assert sink.flush_calls == 2
    assert sink.close_calls == 1


class _CloseRetrySink(loza.MemorySink):
    def __init__(self, fail_first_close: bool = False) -> None:
        super().__init__()
        self.fail_first_close = fail_first_close
        self.close_calls = 0

    def close_with_timeout(self, _timeout: float) -> None:
        self.close_calls += 1
        if self.fail_first_close and self.close_calls == 1:
            raise TimeoutError("later sink close expired")


def test_shutdown_retry_does_not_close_earlier_sinks_twice() -> None:
    first = _CloseRetrySink()
    second = _CloseRetrySink(fail_first_close=True)
    config = loza.Config.test("partial-close").with_sink(first).with_sink(second)
    logger = loza.Logger(config)

    with pytest.raises(TimeoutError, match="later sink"):
        logger.shutdown(timeout=0.5)

    assert first.close_calls == 1
    assert second.close_calls == 1

    logger.shutdown(timeout=0.5)

    assert first.close_calls == 1
    assert second.close_calls == 2
