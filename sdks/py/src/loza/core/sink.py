from __future__ import annotations

from collections.abc import Callable
from time import monotonic
from typing import Protocol


class Sink(Protocol):
    def write(self, encoded: str) -> None: ...
    def flush(self) -> None: ...
    def close(self) -> None: ...


class TimeoutAwareSink(Protocol):
    """Opt-in sink operations for finite logger deadlines.

    Each method receives the remaining time in seconds and must complete or
    raise ``TimeoutError`` before that budget expires. These methods run
    directly; the SDK never uses helper threads to interrupt sink callbacks.
    """

    def write_with_timeout(self, encoded: str, timeout: float) -> None: ...
    def write_batch_with_timeout(self, encoded_events: list[str], timeout: float) -> None: ...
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
