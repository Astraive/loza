from __future__ import annotations

import json
import os
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Condition, Event, Lock, RLock, Thread
from typing import Any, Callable, Iterable, Protocol, cast

from ..version import SDK_VERSION
from .sink import (
    SinkTimeoutUnsupportedError,
    _call_until,
    _call_with_timeout,
    _remaining_timeout,
    _timeout_method,
)


class WritableSink(Protocol):
    def write(self, encoded: str) -> None: ...


class BatchWritableSink(Protocol):
    def write_batch(self, encoded_events: list[str]) -> None: ...


class PipelineMetrics(Protocol):
    def on_backpressure(self) -> None: ...
    def on_event_dropped(self, reason: str) -> None: ...
    def on_event_emitted(self, success: bool) -> None: ...
    def set_buffer_size(self, size: int) -> None: ...
    def on_retry(self, attempt: int) -> None: ...


def _remaining(deadline: float | None, operation: str) -> float | None:
    return None if deadline is None else _remaining_timeout(deadline, operation)


def _safe_buffer_path(path: str | os.PathLike[str]) -> Path:
    candidate = Path(path)
    if "\x00" in str(candidate):
        raise ValueError("offline buffer path contains a null byte")
    if any(part == ".." for part in candidate.parts):
        raise ValueError("offline buffer path must not contain parent-directory traversal")
    if candidate.exists() and candidate.is_dir():
        raise ValueError("offline buffer path must be a file")
    return candidate


@dataclass(slots=True)
class DeliveryStats:
    enqueued: int = 0
    emitted: int = 0
    dropped: int = 0
    buffered: int = 0
    failed: int = 0
    retried: int = 0
    batches: int = 0
    last_error: str = ""
    _lock: RLock = field(default_factory=RLock, repr=False, compare=False)

    # Callers must use these helpers: ``+=`` on a shared attribute is a
    # non-atomic LOAD/ADD/STORE sequence and loses increments across threads.
    def record_enqueued(self) -> None:
        with self._lock:
            self.enqueued += 1

    def record_dropped(self) -> None:
        with self._lock:
            self.dropped += 1

    def record_emitted(self, count: int) -> None:
        with self._lock:
            self.emitted += count

    def record_failed(self, count: int, error: str) -> None:
        with self._lock:
            self.failed += count
            self.last_error = error

    def record_retried(self, count: int) -> None:
        with self._lock:
            self.retried += count

    def record_batch(self) -> None:
        with self._lock:
            self.batches += 1

    def increase(self, name: str, amount: int = 1) -> None:
        """Atomically add to a counter. All counter writes go through this lock."""
        with self._lock:
            setattr(self, name, getattr(self, name) + amount)

    def set_last_error(self, message: str) -> None:
        with self._lock:
            self.last_error = message

    def snapshot(self) -> dict[str, int | str]:
        """Return a consistent view taken while no mutation is in progress."""
        with self._lock:
            return {
                "enqueued": self.enqueued,
                "emitted": self.emitted,
                "dropped": self.dropped,
                "buffered": self.buffered,
                "failed": self.failed,
                "retried": self.retried,
                "batches": self.batches,
                "last_error": self.last_error,
            }


class EnqueueOutcome(Enum):
    """Where an event ended up when it was handed to the async pipeline."""

    QUEUED = "queued"
    BUFFERED = "buffered"
    DROPPED = "dropped"


class ByteBatcher:
    """Byte-bounded batcher used by async delivery and collector transports.

    Batches are kept at or below ``max_batch_bytes``. As a documented exception,
    a single event whose own UTF-8 size already exceeds ``max_batch_bytes``
    cannot be byte-bounded with anything else, so it is emitted alone as its
    own single-event batch (and never merged into a larger batch).
    """

    def __init__(self, max_batch_bytes: int = 256 * 1024, max_events: int = 1024) -> None:
        self.max_batch_bytes = max(1, max_batch_bytes)
        self.max_events = max(1, max_events)
        self._events: list[str] = []
        self._bytes = 0

    def push(self, encoded: str) -> list[str] | None:
        size = len(encoded.encode("utf-8"))
        if size > self.max_batch_bytes and not self._events:
            # A single event larger than the byte bound cannot share a batch.
            # Emit it alone immediately instead of buffering it until a later
            # push or drain, where it would still violate the byte bound.
            return [encoded]
        should_flush = bool(self._events) and (
            self._bytes + size > self.max_batch_bytes or len(self._events) >= self.max_events
        )
        if should_flush:
            flushed = self.drain()
            self._events.append(encoded)
            self._bytes = size
            return flushed
        self._events.append(encoded)
        self._bytes += size
        return None

    def drain(self) -> list[str]:
        events = self._events
        self._events = []
        self._bytes = 0
        return events

    @property
    def pending(self) -> int:
        return len(self._events)


class MemoryOfflineBuffer:
    """Bounded in-memory retry buffer for collector disconnects."""

    def __init__(self, max_events: int = 8192) -> None:
        self.max_events = max(1, max_events)
        self._events: deque[str] = deque()
        self._lock = Lock()
        self.dropped = 0

    def append(self, encoded: str) -> None:
        with self._lock:
            if len(self._events) >= self.max_events:
                self._events.popleft()
                self.dropped += 1
            self._events.append(encoded)

    def peek(self, limit: int = 1024) -> list[str]:
        with self._lock:
            return list(self._events)[: max(0, limit)]

    def ack(self, count: int) -> None:
        with self._lock:
            for _ in range(min(max(0, count), len(self._events))):
                self._events.popleft()

    def __len__(self) -> int:
        with self._lock:
            return len(self._events)


class _PendingDiskBatch:
    __slots__ = ("lines", "done", "error")

    def __init__(self) -> None:
        self.lines: list[str] = []
        self.done: bool = False
        self.error: BaseException | None = None


class DiskOfflineBuffer:
    """Small disk spool for SDK-to-collector retry without becoming a collector."""

    def __init__(self, path: str | os.PathLike[str], max_bytes: int = 32 * 1024 * 1024) -> None:
        self.path = _safe_buffer_path(path)
        self.max_bytes = max_bytes
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = Lock()
        self._batch_cond = Condition()
        self._pending_batch: _PendingDiskBatch | None = None
        self._committing = False
        self.dropped = 0

    def append(self, encoded: str) -> None:
        line = encoded.rstrip("\n") + "\n"
        with self._batch_cond:
            if self._pending_batch is None:
                self._pending_batch = _PendingDiskBatch()
            batch = self._pending_batch
            batch.lines.append(line)

            while True:
                if batch.done:
                    if batch.error is not None:
                        raise batch.error
                    return
                if not self._committing and self._pending_batch is batch:
                    self._committing = True
                    self._pending_batch = None
                    break
                self._batch_cond.wait()

        error: BaseException | None = None
        try:
            self._commit_lines(batch.lines)
        except BaseException as exc:
            error = exc
        finally:
            with self._batch_cond:
                batch.error = error
                batch.done = True
                self._committing = False
                self._batch_cond.notify_all()
        if error is not None:
            raise error

    def _commit_lines(self, lines: list[str]) -> None:
        payload = "".join(lines)
        payload_bytes = len(payload.encode("utf-8"))
        with self._lock:
            if self.path.exists() and self.path.stat().st_size + payload_bytes > self.max_bytes:
                self._truncate_half()
            with self.path.open("a", encoding="utf-8") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())

    def peek(self, limit: int = 1024) -> list[str]:
        with self._lock:
            return self._read_lines()[: max(0, limit)]

    def ack(self, count: int) -> None:
        with self._lock:
            lines = self._read_lines()
            self._replace_lines(lines[min(max(0, count), len(lines)) :])

    def _read_lines(self) -> list[str]:
        if not self.path.exists():
            return []
        return [line for line in self.path.read_text(encoding="utf-8").splitlines() if line.strip()]

    def _replace_lines(self, lines: list[str]) -> None:
        if not lines:
            self.path.unlink(missing_ok=True)
            return
        temporary = self.path.with_name(f".{self.path.name}.tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self.path)

    def _truncate_half(self) -> None:
        lines = self._read_lines()
        kept = lines[len(lines) // 2 :]
        self.dropped += len(lines) - len(kept)
        self._replace_lines(kept)


@dataclass(slots=True)
class RetryPolicy:
    max_attempts: int = 3
    base_delay: float = 0.05
    max_delay: float = 2.0

    def delay(self, attempt: int) -> float:
        return min(self.max_delay, self.base_delay * (2 ** max(0, attempt - 1)))


class Pipeline:
    def __init__(
        self,
        sinks: Iterable[object],
        queue_size: int = 8192,
        max_batch_bytes: int = 256 * 1024,
        batch_size: int = 100,
        flush_interval_ms: int = 0,
        retry_policy: RetryPolicy | None = None,
        offline_buffer: MemoryOfflineBuffer | DiskOfflineBuffer | None = None,
        error_handler: Callable[[Exception], None] | None = None,
        metrics: PipelineMetrics | None = None,
        fallback_sink: object | None = None,
        stats_handler: Any = None,
    ) -> None:
        self.sinks = list(sinks)
        self.fallback_sink = fallback_sink
        self.stats_handler = stats_handler
        self.queue: Queue[str] = Queue(maxsize=queue_size)
        self.stop = Event()
        self.max_batch_bytes = max_batch_bytes
        self.batch_size = max(1, batch_size)
        self.flush_interval_ms = max(0, flush_interval_ms)
        self.retry_policy = retry_policy or RetryPolicy()
        self.offline_buffer = offline_buffer
        self.error_handler = error_handler
        self.stats = DeliveryStats()
        self._metrics = metrics
        self._workers: list[Thread] = []
        self._closed = False
        self._accepting = True
        self._lock = Lock()
        self._spool_cond = Condition(self._lock)
        self._inflight_spools = 0
        self._flush_lock = Lock()
        self._offline_lock = Lock()
        self._work_condition = Condition()
        self._flush_requested = False
        self._inflight = 0
        self._worker_deadline: float | None = None
        self._worker_timeout: TimeoutError | None = None
        self._closed_sinks: set[int] = set()

    def write_sync(self, encoded: str) -> None:
        self._write_batch([encoded])

    def try_enqueue(self, encoded: str) -> bool:
        """Return True only when the event was accepted into the live queue."""
        return self.enqueue(encoded) is EnqueueOutcome.QUEUED

    def enqueue(self, encoded: str) -> EnqueueOutcome:
        """Hand an event to the async pipeline and report where it actually went.

        A full queue with an offline buffer means the event was *buffered* for a
        later replay, not emitted and not dropped. Those outcomes remain distinct.
        """
        offline_buffer: MemoryOfflineBuffer | DiskOfflineBuffer | None = None
        with self._lock:
            if not self._accepting:
                raise RuntimeError("pipeline is shutting down")
            try:
                self.queue.put_nowait(encoded)
            except Full:
                if self.offline_buffer is not None:
                    offline_buffer = self.offline_buffer
                    self._inflight_spools += 1
                else:
                    self.stats.increase("dropped")
                    if self._metrics is not None:
                        self._metrics.on_event_dropped("queue_full")
                    return EnqueueOutcome.DROPPED
            else:
                self.stats.increase("enqueued")
                if self._metrics is not None:
                    self._metrics.set_buffer_size(self.queue.qsize())
                with self._work_condition:
                    self._work_condition.notify_all()
                return EnqueueOutcome.QUEUED

        try:
            offline_buffer.append(encoded)
            self.stats.increase("buffered")
            if self._metrics is not None:
                self._metrics.on_backpressure()
        finally:
            with self._spool_cond:
                self._inflight_spools -= 1
                if self._inflight_spools == 0:
                    self._spool_cond.notify_all()
        return EnqueueOutcome.BUFFERED

    def _has_offline_events(self) -> bool:
        return self.offline_buffer is not None and bool(self.offline_buffer.peek(limit=1))

    def _all_sinks(self) -> list[object]:
        sinks = list(self.sinks)
        if self.fallback_sink is not None:
            sinks.append(self.fallback_sink)
        return sinks

    def _validate_timed_writes(self) -> None:
        for sink in self._all_sinks():
            if callable(getattr(sink, "write_batch_until", None)):
                continue
            if callable(getattr(sink, "write_until", None)):
                continue
            if callable(getattr(sink, "write_batch", None)) or callable(getattr(sink, "write", None)):
                raise SinkTimeoutUnsupportedError(
                    f"{type(sink).__name__} does not implement write_until() or "
                    "write_batch_until() required for bounded draining"
                )

    def _timed_lifecycle_methods(self, operation: str) -> list[tuple[object, Callable[[float], None]]]:
        methods = []
        for sink in self._all_sinks():
            if id(sink) in self._closed_sinks:
                continue
            method = _timeout_method(sink, operation)
            if method is not None:
                methods.append((sink, method))
        return methods

    @staticmethod
    def _invoke_timed_methods(
        methods: list[tuple[object, Callable[[float], None]]],
        deadline: float,
        operation: str,
        *,
        completed: set[int] | None = None,
    ) -> None:
        for sink, method in methods:
            sink_id = id(sink)
            if completed is not None and sink_id in completed:
                continue
            _call_with_timeout(method, deadline, operation)
            if completed is not None:
                completed.add(sink_id)

    def _flush_sinks(self, deadline: float | None) -> None:
        if deadline is None:
            for sink in self._all_sinks():
                if id(sink) in self._closed_sinks:
                    continue
                flush = getattr(sink, "flush", None)
                if callable(flush):
                    flush()
            return
        methods = self._timed_lifecycle_methods("flush")
        self._invoke_timed_methods(methods, deadline, "sink flush")

    def _close_sinks(self, deadline: float | None) -> None:
        if deadline is None:
            for sink in self._all_sinks():
                sink_id = id(sink)
                if sink_id in self._closed_sinks:
                    continue
                close = getattr(sink, "close", None)
                if callable(close):
                    close()
                    self._closed_sinks.add(sink_id)
            return
        methods = self._timed_lifecycle_methods("close")
        self._invoke_timed_methods(methods, deadline, "sink close", completed=self._closed_sinks)

    def flush_until(self, deadline: float | None) -> None:
        if deadline is None:
            self._flush_lock.acquire()
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self._flush_lock.acquire(timeout=remaining):
                raise TimeoutError("pipeline flush exceeded its timeout")
        try:
            with self._lock:
                if self._closed:
                    return
                with self._work_condition:
                    if deadline is not None:
                        if (
                            not self.queue.empty()
                            or self._inflight
                            or self._inflight_spools
                            or self._has_offline_events()
                        ):
                            self._validate_timed_writes()
                        flush_methods = self._timed_lifecycle_methods("flush")
                        self._worker_deadline = deadline
                        self._worker_timeout = None
                    else:
                        flush_methods = []
                        self._worker_deadline = None
                        self._worker_timeout = None
                    self._flush_requested = True
                    self._work_condition.notify_all()
            try:
                with self._work_condition:
                    while self._inflight and self._worker_timeout is None:
                        wait_timeout = _remaining(deadline, "pipeline flush")
                        self._work_condition.wait(wait_timeout)
                    if self._worker_timeout is not None:
                        error = self._worker_timeout
                        self._worker_timeout = None
                        raise TimeoutError("pipeline worker write exceeded its timeout") from error
                self.drain_once(deadline=deadline)
                self.replay_offline(deadline=deadline)
                if deadline is None:
                    self._flush_sinks(None)
                else:
                    self._invoke_timed_methods(flush_methods, deadline, "sink flush")
            finally:
                with self._work_condition:
                    self._flush_requested = False
                    self._worker_deadline = None
                    self._work_condition.notify_all()
        finally:
            self._flush_lock.release()

    def drain_once(self, deadline: float | None = None) -> int:
        batcher = ByteBatcher(self.max_batch_bytes, max_events=self.batch_size)
        drained = 0
        try:
            while True:
                try:
                    encoded = self.queue.get_nowait()
                except Empty:
                    break
                flushed = batcher.push(encoded)
                if flushed:
                    self._write_batch(flushed, deadline=deadline)
                drained += 1
            tail = batcher.drain()
            if tail:
                self._write_batch(tail, deadline=deadline)
        except TimeoutError:
            tail = batcher.drain()
            if tail:
                self._retain_events(tail)
            raise
        if self._metrics is not None:
            self._metrics.set_buffer_size(self.queue.qsize())
        return drained

    def _retain_events(self, encoded_events: list[str]) -> None:
        if self.offline_buffer is not None:
            for encoded in encoded_events:
                self.offline_buffer.append(encoded)
            return
        for encoded in encoded_events:
            try:
                self.queue.put_nowait(encoded)
            except Full:
                self.stats.record_dropped()

    def replay_offline(self, limit: int = 4096, deadline: float | None = None) -> int:
        if self.offline_buffer is None:
            return 0
        delivered = 0
        with self._offline_lock:
            while buffered := self.offline_buffer.peek(limit=limit):
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError("offline replay exceeded its timeout")
                if not self._write_batch(buffered, buffer_on_failure=False, deadline=deadline):
                    break
                self.offline_buffer.ack(len(buffered))
                delivered += len(buffered)
        return delivered

    def start(self, workers: int = 1) -> None:
        with self._lock:
            if self._workers:
                return
            for idx in range(max(1, workers)):
                worker = Thread(target=self._run_worker, name=f"loza-pipeline-{idx}", daemon=True)
                worker.start()
                self._workers.append(worker)

    def close(self, timeout: float | None = None) -> None:
        """Close the pipeline; omitted timeout retains the legacy 30s worker join."""
        if timeout is None:
            self._close_until(time.monotonic() + 30.0, timed=False)
        else:
            self.close_until(time.monotonic() + max(0.0, timeout))

    def close_until(self, deadline: float) -> None:
        self._close_until(deadline, timed=True)

    def _close_until(self, deadline: float, *, timed: bool) -> None:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not self._flush_lock.acquire(timeout=remaining):
            raise TimeoutError("pipeline shutdown exceeded its timeout")
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self._spool_cond.acquire(timeout=remaining):
                raise TimeoutError("pipeline shutdown exceeded its timeout")
            try:
                if self._closed:
                    return
                with self._work_condition:
                    if timed:
                        if (
                            not self.queue.empty()
                            or self._inflight
                            or self._inflight_spools
                            or self._has_offline_events()
                        ):
                            self._validate_timed_writes()
                        flush_methods = self._timed_lifecycle_methods("flush")
                        close_methods = self._timed_lifecycle_methods("close")
                        self._worker_deadline = deadline
                        self._worker_timeout = None
                    else:
                        flush_methods = []
                        close_methods = []
                        self._worker_deadline = None
                        self._worker_timeout = None
                    self._accepting = False
                    self.stop.set()
                    self._work_condition.notify_all()

                while self._inflight_spools > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("pipeline shutdown exceeded its timeout waiting for offline spools")
                    self._spool_cond.wait(timeout=remaining)
            finally:
                self._spool_cond.release()

            for worker in self._workers:
                worker.join(max(0.0, deadline - time.monotonic()))
            live_workers = [worker.name for worker in self._workers if worker.is_alive()]
            if live_workers:
                names = ", ".join(live_workers)
                raise TimeoutError(f"pipeline workers did not stop before timeout: {names}")
            if timed and self._worker_timeout is not None:
                error = self._worker_timeout
                self._worker_timeout = None
                raise TimeoutError("pipeline worker write exceeded its timeout") from error

            self.drain_once(deadline=deadline if timed else None)
            self.replay_offline(deadline=deadline if timed else None)
            if timed:
                self._invoke_timed_methods(flush_methods, deadline, "sink flush")
                self._invoke_timed_methods(
                    close_methods,
                    deadline,
                    "sink close",
                    completed=self._closed_sinks,
                )
            else:
                self._flush_sinks(None)
                self._close_sinks(None)
            with self._lock:
                self._closed = True
        finally:
            self._flush_lock.release()

    def _run_worker(self) -> None:
        batcher = ByteBatcher(self.max_batch_bytes, max_events=self.batch_size)
        batch_deadline: float | None = None
        while True:
            events: list[str] | None = None
            write_deadline: float | None = None
            with self._work_condition:
                while self._flush_requested:
                    if batcher.pending:
                        events = batcher.drain()
                        batch_deadline = None
                        write_deadline = self._worker_deadline
                        break
                    self._work_condition.wait()
                if events is None:
                    if self.stop.is_set() and self.queue.empty():
                        events = batcher.drain()
                        batch_deadline = None
                        write_deadline = self._worker_deadline
                        if not events:
                            return
                    else:
                        try:
                            encoded = self.queue.get_nowait()
                        except Empty:
                            if batcher.pending:
                                if self.flush_interval_ms > 0 and not self._flush_requested and not self.stop.is_set():
                                    if batch_deadline is None:
                                        batch_deadline = time.monotonic() + (self.flush_interval_ms / 1000.0)
                                    remaining = batch_deadline - time.monotonic()
                                    if remaining > 0:
                                        self._work_condition.wait(remaining)
                                        continue
                                events = batcher.drain()
                                batch_deadline = None
                                if self._flush_requested or self.stop.is_set():
                                    write_deadline = self._worker_deadline
                            else:
                                batch_deadline = None
                                self._work_condition.wait()
                                continue
                        else:
                            had_pending = batcher.pending > 0
                            if not had_pending:
                                self._inflight += 1
                                if self.flush_interval_ms > 0:
                                    batch_deadline = time.monotonic() + (self.flush_interval_ms / 1000.0)
                            flushed = batcher.push(encoded)
                            if flushed:
                                if had_pending:
                                    self._inflight += 1
                                events = flushed
                                batch_deadline = (
                                    time.monotonic() + (self.flush_interval_ms / 1000.0)
                                    if batcher.pending and self.flush_interval_ms > 0
                                    else None
                                )
                                if self._flush_requested or self.stop.is_set():
                                    write_deadline = self._worker_deadline
                                self._work_condition.notify_all()
                            else:
                                self._work_condition.notify_all()
                                continue
            if events:
                try:
                    self._write_batch(events, deadline=write_deadline)
                except TimeoutError as exc:
                    with self._work_condition:
                        self._worker_timeout = exc
                        self._inflight -= 1
                        self._work_condition.notify_all()
                    return
                else:
                    with self._work_condition:
                        self._inflight -= 1
                        self._work_condition.notify_all()

    def _write_batch(
        self,
        encoded_events: list[str],
        *,
        buffer_on_failure: bool = True,
        deadline: float | None = None,
    ) -> bool:
        if deadline is None:
            with self._work_condition:
                if self._flush_requested or self.stop.is_set():
                    deadline = self._worker_deadline
        if not encoded_events:
            return True
        no_sinks = not self.sinks
        errors: list[Exception] = []
        try:
            errors = [
                error
                for sink in self.sinks
                if (error := self._write_sink_with_retry(sink, encoded_events, deadline=deadline)) is not None
            ]
        except TimeoutError as exc:
            self.stats.increase("failed", len(encoded_events))
            self.stats.set_last_error(str(exc))
            self.stats.increase("batches")
            if buffer_on_failure:
                self._retain_events(encoded_events)
            raise
        if no_sinks:
            errors.append(RuntimeError("no sinks configured"))
        if errors and not no_sinks and self.fallback_sink is not None:
            for error in errors:
                self._notify_error(error)
            fallback_error = self._write_sink_once(self.fallback_sink, encoded_events, deadline=deadline)
            if fallback_error is None:
                self.stats.increase("emitted", len(encoded_events))
                self.stats.increase("batches")
                return True
            errors = [fallback_error]
        if errors:
            self.stats.increase("failed", len(encoded_events))
            self.stats.set_last_error("; ".join(str(error) for error in errors))
            if self._metrics is not None:
                self._metrics.on_event_dropped("no_sinks" if no_sinks else "transport")
                for _ in encoded_events:
                    self._metrics.on_event_emitted(False)
            if buffer_on_failure and self.offline_buffer is not None:
                for encoded in encoded_events:
                    self.offline_buffer.append(encoded)
            for error in errors:
                self._notify_error(error)
            self._notify_delivery_failed(encoded_events, errors[-1])
        else:
            self.stats.increase("emitted", len(encoded_events))
        self.stats.increase("batches")
        return not errors

    def _notify_error(self, error: Exception) -> None:
        if self.error_handler is not None:
            try:
                self.error_handler(error)
            except Exception:
                pass
        if self.stats_handler is not None:
            on_error = getattr(self.stats_handler, "on_error", None)
            if callable(on_error):
                try:
                    on_error(error)
                except Exception:
                    pass

    def _notify_delivery_failed(self, encoded_events: list[str], error: Exception) -> None:
        if self.stats_handler is None:
            return
        on_delivery_failed = getattr(self.stats_handler, "on_delivery_failed", None)
        if not callable(on_delivery_failed):
            return
        for encoded in encoded_events:
            try:
                event: Any = json.loads(encoded)
            except Exception:
                event = encoded
            try:
                on_delivery_failed(event, error)
            except Exception:
                pass

    def _write_sink_once(
        self,
        sink: object,
        encoded_events: list[str],
        *,
        deadline: float | None = None,
    ) -> Exception | None:
        try:
            if deadline is None:
                write_batch = getattr(sink, "write_batch", None)
                if callable(write_batch):
                    write_batch(encoded_events)
                else:
                    writable = cast(WritableSink, sink)
                    for encoded in encoded_events:
                        writable.write(encoded)
            else:
                write_batch = getattr(sink, "write_batch_until", None)
                write = getattr(sink, "write_until", None)
                if callable(write_batch):
                    _call_until(lambda limit: write_batch(encoded_events, limit), deadline, "sink write")
                elif callable(write):
                    for encoded in encoded_events:
                        _call_until(lambda limit: write(encoded, limit), deadline, "sink write")
                else:
                    raise SinkTimeoutUnsupportedError(
                        f"{type(sink).__name__} does not implement write_until() or "
                        "write_batch_until() required for a bounded write"
                    )
            return None
        except TimeoutError:
            raise
        except Exception as exc:
            return exc

    def _write_sink_with_retry(
        self,
        sink: object,
        encoded_events: list[str],
        *,
        deadline: float | None = None,
    ) -> Exception | None:
        if deadline is None:
            with self._work_condition:
                if self._flush_requested or self.stop.is_set():
                    deadline = self._worker_deadline
        last_error: Exception | None = None
        max_attempts = 1 if getattr(sink, "_handles_retries", False) else self.retry_policy.max_attempts
        for attempt in range(1, max_attempts + 1):
            try:
                if deadline is None:
                    write_batch = getattr(sink, "write_batch", None)
                    if callable(write_batch):
                        write_batch(encoded_events)
                    else:
                        writable = cast(WritableSink, sink)
                        for encoded in encoded_events:
                            writable.write(encoded)
                else:
                    write_batch = getattr(sink, "write_batch_until", None)
                    write = getattr(sink, "write_until", None)
                    if callable(write_batch):
                        _call_until(lambda limit: write_batch(encoded_events, limit), deadline, "sink write")
                    elif callable(write):
                        for encoded in encoded_events:
                            _call_until(lambda limit: write(encoded, limit), deadline, "sink write")
                    else:
                        raise SinkTimeoutUnsupportedError(
                            f"{type(sink).__name__} does not implement write_until() or "
                            "write_batch_until() required for a bounded write"
                        )
                return None
            except TimeoutError:
                raise
            except Exception as exc:
                last_error = exc
                self.stats.increase("retried", int(attempt < max_attempts))
                if self._metrics is not None:
                    self._metrics.on_retry(attempt)
                if attempt < max_attempts:
                    delay = self.retry_policy.delay(attempt)
                    if deadline is not None:
                        remaining = _remaining_timeout(deadline, "sink write")
                        if delay >= remaining:
                            time.sleep(remaining)
                            raise TimeoutError("sink write exceeded its timeout") from exc
                    time.sleep(delay)
        return last_error or RuntimeError("unknown sink failure")


def encode_batch_envelope(encoded_events: Iterable[str]) -> str:
    events = []
    for encoded in encoded_events:
        try:
            events.append(json.loads(encoded))
        except json.JSONDecodeError:
            events.append({"malformed": encoded})
    service = "unknown"
    for event in events:
        if isinstance(event, dict):
            candidate = event.get("service")
            if isinstance(candidate, str) and candidate:
                service = candidate
                break
    return json.dumps(
        {
            "api_version": "v1",
            "source": {
                "sdk": "loza-py",
                "version": SDK_VERSION,
                "service": service,
            },
            "events": events,
        },
        separators=(",", ":"),
    )
