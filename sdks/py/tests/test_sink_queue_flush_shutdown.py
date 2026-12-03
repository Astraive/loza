from __future__ import annotations

import time
from threading import Event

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

    def write_batch_with_timeout(self, events: list[str], _timeout: float) -> None:
        self.write_batch(events)

    def write_with_timeout(self, _encoded: str, _timeout: float) -> None:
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
