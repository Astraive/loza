from __future__ import annotations

from collections.abc import Callable
from time import monotonic
from typing import Protocol


class Sink(Protocol):
    """Target interface for emitted events.

    Built-in sinks (``HTTPBatchSink``, ``RotatingFileSink``, ``StdoutSink``,
    ``MemorySink``) manage their own internal locking. Custom sinks attached to
    a multi-threaded ``Logger`` must be thread-safe because ``Logger.emit``
    releases its lifecycle lock before invoking ``write()``.
    """

    def write(self, encoded: str) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...


class TimeoutAwareSink(Protocol):
    """Opt-in sink operations for finite logger deadlines.

    Write methods receive the absolute monotonic deadline. Flush and close
    methods receive the remaining time in seconds. Implementations must honor
    those budgets; the SDK never spawns helper threads to interrupt callbacks.
    """

    def write_until(self, encoded: str, deadline: float) -> None: ...
    def write_batch_until(self, encoded_events: list[str], deadline: float) -> None: ...
    def flush_with_timeout(self, timeout: float) -> None: ...
    def close_with_timeout(self, timeout: float) -> None: ...


class SinkTimeoutUnsupportedError(RuntimeError):
    """A sink has legacy lifecycle methods but cannot honor a finite timeout."""


def _timeout_method(sink: object, operation: str) -> Callable[[float], None] | None:
    timed_name = f"{operation}_with_timeout"
    method = getattr(sink, timed_name, None)
    if callable(method):
        return method
    if callable(getattr(sink, operation, None)):
        raise SinkTimeoutUnsupportedError(
            f"{type(sink).__name__} does not implement {timed_name}() required for a bounded {operation}"
        )
    return None


def _remaining_timeout(deadline: float, operation: str) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError(f"{operation} exceeded its timeout")
    return remaining


def _call_with_timeout(method: Callable[[float], None], deadline: float, operation: str) -> None:
    method(_remaining_timeout(deadline, operation))
    if monotonic() >= deadline:
        raise TimeoutError(f"{operation} exceeded its timeout")


def _call_until(method: Callable[[float], None], deadline: float, operation: str) -> None:
    _remaining_timeout(deadline, operation)
    method(deadline)
    if monotonic() >= deadline:
        raise TimeoutError(f"{operation} exceeded its timeout")
