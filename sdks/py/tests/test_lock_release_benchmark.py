"""Repeatable concurrency benchmark for Logger, Pipeline, and DiskOfflineBuffer.

Run directly to print wall-clock latency and throughput metrics::

    PYTHONPATH=.:src python tests/test_lock_release_benchmark.py

Also exercised by pytest to guard against regressions in parallel emit,
concurrent enqueue during flush, and group-commit DiskOfflineBuffer throughput.
"""

from __future__ import annotations

import os
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path

import loza
from loza.core.pipeline import DiskOfflineBuffer, EnqueueOutcome, Pipeline, RetryPolicy


@dataclass(slots=True)
class SyncEmitBenchmarkResult:
    threads: int
    sink_delay_s: float
    wall_time_s: float
    throughput_eps: float


@dataclass(slots=True)
class EnqueueDuringFlushBenchmarkResult:
    enqueues: int
    flush_delay_s: float
    enqueue_wall_time_s: float
    flush_wall_time_s: float


@dataclass(slots=True)
class DiskSpoolBenchmarkResult:
    threads: int
    events_per_thread: int
    total_events: int
    wall_time_s: float
    throughput_eps: float
    fsync_calls: int


class _SlowWriteSink:
    def __init__(self, delay_s: float) -> None:
        self.delay_s = delay_s
        self._lock = threading.Lock()
        self.count = 0

    def write(self, _encoded: str) -> None:
        time.sleep(self.delay_s)
        with self._lock:
            self.count += 1

    def flush(self) -> None:
        return None

    def close(self) -> None:
        return None


class _SlowFlushSink:
    def __init__(self, flush_delay_s: float) -> None:
        self.flush_delay_s = flush_delay_s
        self.flush_entered = threading.Event()
        self._lock = threading.Lock()
        self.events: list[str] = []

    def write_batch(self, encoded_events: list[str]) -> None:
        with self._lock:
            self.events.extend(encoded_events)

    def flush(self) -> None:
        self.flush_entered.set()
        time.sleep(self.flush_delay_s)

    def close(self) -> None:
        return None


def bench_parallel_sync_emit(threads: int = 8, sink_delay_s: float = 0.04) -> SyncEmitBenchmarkResult:
    """Measure wall-clock time for N threads emitting concurrently to a slow sync sink."""
    sink = _SlowWriteSink(sink_delay_s)
    logger = loza.Logger(loza.Config.test("bench-sync-emit").with_sink(sink))
    barrier = threading.Barrier(threads)

    def worker(idx: int) -> None:
        barrier.wait()
        logger.info(f"msg-{idx}")

    workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    started = time.perf_counter()
    for t in workers:
        t.start()
    for t in workers:
        t.join()
    elapsed = time.perf_counter() - started
    logger.shutdown()

    assert sink.count == threads
    return SyncEmitBenchmarkResult(
        threads=threads,
        sink_delay_s=sink_delay_s,
        wall_time_s=elapsed,
        throughput_eps=threads / elapsed if elapsed > 0 else float("inf"),
    )


def bench_enqueue_during_flush(
    enqueues: int = 64,
    flush_delay_s: float = 0.12,
) -> EnqueueDuringFlushBenchmarkResult:
    """Measure producer enqueue latency while Pipeline.flush_until is blocked in sink.flush."""
    sink = _SlowFlushSink(flush_delay_s)
    pipeline = Pipeline(
        [sink],
        queue_size=max(256, enqueues * 2),
        retry_policy=RetryPolicy(max_attempts=1, base_delay=0),
    )

    flush_elapsed = [0.0]

    def run_flush() -> None:
        t0 = time.perf_counter()
        pipeline.flush_until(None)
        flush_elapsed[0] = time.perf_counter() - t0

    flusher = threading.Thread(target=run_flush)
    flusher.start()
    assert sink.flush_entered.wait(timeout=2.0), "flush did not enter sink.flush"

    enqueue_start = time.perf_counter()
    for i in range(enqueues):
        outcome = pipeline.enqueue(f'{{"seq":{i}}}')
        assert outcome is EnqueueOutcome.QUEUED
    enqueue_elapsed = time.perf_counter() - enqueue_start

    flusher.join(timeout=5.0)
    pipeline.close()

    return EnqueueDuringFlushBenchmarkResult(
        enqueues=enqueues,
        flush_delay_s=flush_delay_s,
        enqueue_wall_time_s=enqueue_elapsed,
        flush_wall_time_s=flush_elapsed[0],
    )


def bench_disk_offline_buffer_append(
    tmp_dir: Path,
    threads: int = 16,
    events_per_thread: int = 4,
    fsync_delay_s: float = 0.005,
) -> DiskSpoolBenchmarkResult:
    """Measure multi-threaded DiskOfflineBuffer.append throughput and fsync count."""
    spool_path = tmp_dir / "bench-spool.ndjson"
    buf = DiskOfflineBuffer(spool_path)
    barrier = threading.Barrier(threads)
    real_fsync = os.fsync
    fsync_lock = threading.Lock()
    fsync_calls = [0]

    def tracked_fsync(fd: int) -> None:
        if fsync_delay_s > 0:
            time.sleep(fsync_delay_s)
        real_fsync(fd)
        with fsync_lock:
            fsync_calls[0] += 1

    os.fsync = tracked_fsync  # type: ignore[assignment]
    try:

        def worker(tid: int) -> None:
            barrier.wait()
            for seq in range(events_per_thread):
                buf.append(f'{{"tid":{tid},"seq":{seq}}}')

        workers = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
        started = time.perf_counter()
        for t in workers:
            t.start()
        for t in workers:
            t.join()
        elapsed = time.perf_counter() - started
    finally:
        os.fsync = real_fsync  # type: ignore[assignment]

    total = threads * events_per_thread
    assert len(buf.peek(limit=total + 10)) == total
    return DiskSpoolBenchmarkResult(
        threads=threads,
        events_per_thread=events_per_thread,
        total_events=total,
        wall_time_s=elapsed,
        throughput_eps=total / elapsed if elapsed > 0 else float("inf"),
        fsync_calls=fsync_calls[0],
    )


def test_benchmark_parallel_sync_emit_scales_concurrently() -> None:
    result = bench_parallel_sync_emit(threads=6, sink_delay_s=0.05)
    # Serial execution would take >= 6 * 0.05 = 0.30s; parallel should finish near 0.05s.
    assert result.wall_time_s < 0.20, f"expected parallel emit (<0.20s), got {result.wall_time_s:.3f}s"


def test_benchmark_enqueue_does_not_block_behind_flush() -> None:
    result = bench_enqueue_during_flush(enqueues=32, flush_delay_s=0.12)
    # Enqueue must finish well before the 0.12s flush completes.
    assert result.enqueue_wall_time_s < 0.05, (
        f"enqueue stalled behind flush: {result.enqueue_wall_time_s:.3f}s vs flush {result.flush_wall_time_s:.3f}s"
    )


def test_benchmark_disk_offline_buffer_coalesces_fsyncs(tmp_path: Path) -> None:
    result = bench_disk_offline_buffer_append(tmp_path, threads=12, events_per_thread=3, fsync_delay_s=0.008)
    # Without group commit, 36 events require 36 fsync calls. Group commit coalesces concurrent writers.
    assert result.fsync_calls < result.total_events // 2, (
        f"expected fsync coalescing (<{result.total_events // 2}), got {result.fsync_calls}/{result.total_events}"
    )


def _main() -> None:
    sync_res = bench_parallel_sync_emit(threads=8, sink_delay_s=0.04)
    flush_res = bench_enqueue_during_flush(enqueues=64, flush_delay_s=0.12)
    with tempfile.TemporaryDirectory() as tmp:
        disk_res = bench_disk_offline_buffer_append(Path(tmp), threads=16, events_per_thread=4, fsync_delay_s=0.005)

    print("=== Lock Release & Group-Commit Benchmark ===")
    print(
        f"1. Parallel sync Logger.emit ({sync_res.threads} threads x {sync_res.sink_delay_s * 1000:.0f}ms sink): "
        f"wall={sync_res.wall_time_s * 1000:.1f}ms, throughput={sync_res.throughput_eps:.1f} events/s"
    )
    print(
        f"2. Pipeline.enqueue during flush_until ({flush_res.enqueues} enqueues during "
        f"{flush_res.flush_delay_s * 1000:.0f}ms flush): "
        f"enqueue_wall={flush_res.enqueue_wall_time_s * 1000:.2f}ms, "
        f"flush_wall={flush_res.flush_wall_time_s * 1000:.1f}ms"
    )
    print(
        f"3. DiskOfflineBuffer.append ({disk_res.threads} threads x {disk_res.events_per_thread} events, "
        f"{disk_res.total_events} total): "
        f"wall={disk_res.wall_time_s * 1000:.1f}ms, throughput={disk_res.throughput_eps:.1f} events/s, "
        f"fsync_calls={disk_res.fsync_calls}/{disk_res.total_events}"
    )


if __name__ == "__main__":
    _main()
