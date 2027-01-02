"""Timing primitives: Process, Timer, Group, Stopwatch."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from .errors import extract_error, normalize_error_dict

if TYPE_CHECKING:
    from .event import Attr


# Keys owned by the timing events themselves. User-supplied attrs must never be
# allowed to replace these measured values in to_dict() output.
_RESERVED_EVENT_KEYS = frozenset(
    {
        "step",
        "name",
        "started_at_ms",
        "ended_at_ms",
        "duration_ms",
        "status_code",
    }
)


def _non_reserved_attrs(attrs: dict[str, object]) -> dict[str, object]:
    """Return user attrs with reserved event fields removed."""
    return {k: v for k, v in attrs.items() if k not in _RESERVED_EVENT_KEYS}


@dataclass(slots=True)
class EventProcess:
    step: int
    name: str
    started_at_ms: int
    ended_at_ms: int
    duration_ms: int
    status_code: int = 0
    outcome: str = ""
    error: dict[str, object] | None = None
    attrs: dict[str, object] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        d: dict[str, object] = {
            "step": self.step,
            "name": self.name,
            "started_at_ms": self.started_at_ms,
            "ended_at_ms": self.ended_at_ms,
            "duration_ms": self.duration_ms,
        }
        if self.status_code:
            d["status_code"] = self.status_code
        if self.outcome:
            d["outcome"] = self.outcome
        if self.error:
            d["error"] = normalize_error_dict(self.error)
        clean_attrs = _non_reserved_attrs(self.attrs)
        if clean_attrs:
            d["attrs"] = clean_attrs
        return d


@dataclass(slots=True)
class EventGroup:
    name: str
    started_at_ms: int
    ended_at_ms: int
    duration_ms: int
    status_code: int = 0
    attrs: dict[str, object] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        d: dict[str, object] = {
            "name": self.name,
            "started_at_ms": self.started_at_ms,
            "ended_at_ms": self.ended_at_ms,
            "duration_ms": self.duration_ms,
        }
        if self.status_code:
            d["status_code"] = self.status_code
        d.update(_non_reserved_attrs(self.attrs))
        return d


@dataclass(slots=True)
class EventTimer:
    name: str
    duration_ms: int
    status_code: int = 0
    attrs: dict[str, object] = field(default_factory=dict)

    def to_dict(self) -> dict[str, object]:
        d: dict[str, object] = {
            "name": self.name,
            "duration_ms": self.duration_ms,
        }
        if self.status_code:
            d["status_code"] = self.status_code
        d.update(_non_reserved_attrs(self.attrs))
        return d


def _extract_status_code(attrs: dict[str, object]) -> tuple[int, dict[str, object]]:
    """Extract status_code from attrs if present, return (code, remaining_attrs)."""
    code = 0
    remaining = {}
    for k, v in attrs.items():
        if k == "status_code" and isinstance(v, int):
            code = v
        else:
            remaining[k] = v
    return code, remaining


def _now_ms(started_at: datetime) -> int:
    """Milliseconds since started_at."""
    return int((datetime.now(timezone.utc) - started_at).total_seconds() * 1000)


class ProcessHandle:
    """Tracks a named process step with automatic duration."""

    __slots__ = ("_event", "_name", "_step", "_started_at", "_started_at_ms", "_attrs")

    def __init__(
        self,
        event: Any,
        name: str,
        step: int,
        started_at: datetime,
        attrs: dict[str, object] | None = None,
    ):
        self._event = event
        self._name = name
        self._step = step
        self._started_at = started_at
        self._started_at_ms = _now_ms(event.started_at)
        self._attrs = attrs

    def _finish(
        self,
        *,
        outcome: str = "",
        error: dict[str, object] | None = None,
        attrs: dict[str, object],
    ) -> None:
        self._event._ensure_mutable()
        now = datetime.now(timezone.utc)
        ended_ms = int((now - self._event.started_at).total_seconds() * 1000)
        if self._attrs:
            attrs = self._attrs | attrs
        status_code, clean_attrs = _extract_status_code(attrs)
        entry = EventProcess(
            step=self._step,
            name=self._name,
            started_at_ms=self._started_at_ms,
            ended_at_ms=ended_ms,
            duration_ms=ended_ms - self._started_at_ms,
            status_code=status_code,
            outcome=outcome,
            error=error,
            attrs=clean_attrs,
        )
        self._event.processes.append(entry.to_dict())

    def finish(self, **attrs: object) -> None:
        self._finish(attrs=attrs)

    def finish_error(self, error: BaseException, **attrs: object) -> None:
        self._finish(outcome="error", error=extract_error(error), attrs=attrs)

    def duration(self) -> timedelta:
        return datetime.now(timezone.utc) - self._started_at


class TimerHandle:
    """Tracks a named duration measurement."""

    __slots__ = ("_event", "_name", "_started_at", "_attrs")

    def __init__(
        self,
        event: Any,
        name: str,
        started_at: datetime,
        attrs: dict[str, object] | None = None,
    ):
        self._event = event
        self._name = name
        self._started_at = started_at
        self._attrs = attrs

    def stop(self, **attrs: object) -> None:
        self._event._ensure_mutable()
        if self._attrs:
            attrs = self._attrs | attrs
        duration_ms = int((datetime.now(timezone.utc) - self._started_at).total_seconds() * 1000)
        status_code, clean_attrs = _extract_status_code(attrs)
        entry = EventTimer(
            name=self._name,
            duration_ms=duration_ms,
            status_code=status_code,
            attrs=clean_attrs,
        )
        self._event.timers.append(entry.to_dict())

    def duration(self) -> timedelta:
        return datetime.now(timezone.utc) - self._started_at


class GroupHandle:
    """Tracks a parent phase containing processes."""

    __slots__ = ("_event", "_name", "_started_at", "_started_at_ms", "_attrs")

    def __init__(
        self,
        event: Any,
        name: str,
        started_at: datetime,
        attrs: dict[str, object] | None = None,
    ):
        self._event = event
        self._name = name
        self._started_at = started_at
        self._started_at_ms = _now_ms(event.started_at)
        self._attrs = attrs

    def finish(self, **attrs: object) -> None:
        self._event._ensure_mutable()
        now = datetime.now(timezone.utc)
        ended_ms = int((now - self._event.started_at).total_seconds() * 1000)
        if self._attrs:
            attrs = self._attrs | attrs
        status_code, clean_attrs = _extract_status_code(attrs)
        entry = EventGroup(
            name=self._name,
            started_at_ms=self._started_at_ms,
            ended_at_ms=ended_ms,
            duration_ms=ended_ms - self._started_at_ms,
            status_code=status_code,
            attrs=clean_attrs,
        )
        self._event.groups.append(entry.to_dict())

    def duration(self) -> timedelta:
        return datetime.now(timezone.utc) - self._started_at


class StopwatchHandle:
    """Standalone elapsed-time measurer with no event reference."""

    __slots__ = ("_started_at",)

    def __init__(self) -> None:
        self._started_at = datetime.now(timezone.utc)

    def elapsed(self) -> timedelta:
        return datetime.now(timezone.utc) - self._started_at


# --- Timing helper methods (added to EventContext at runtime) ---


def _register_timing_attr_policies(ctx: Any, attrs: tuple[Attr, ...]) -> None:
    """Preserve positional Attr policies for the event sanitizer."""
    for attr in attrs:
        if attr.drop:
            keys = getattr(ctx, "_drop_keys", None)
            if keys is not None:
                keys.add(attr.key)
            continue
        if attr.hash_value:
            keys = getattr(ctx, "_hash_keys", None)
            if keys is not None:
                keys.add(attr.key)
        if attr.sensitive:
            keys = getattr(ctx, "_sensitive_keys", None)
            if keys is not None:
                keys.add(attr.key)


def _attrs_to_fields(attrs: tuple[Attr, ...], fields: dict[str, Any]) -> dict[str, Any]:
    """Convert positional ``Attr`` objects into keyword fields.

    Keyword fields win on key collisions, mirroring ``Logger.checkpoint``.
    """
    data: dict[str, Any] = {a.key: a.value for a in attrs}
    data.update(fields)
    return data


def with_process(ctx: Any, name: str, *attrs: Attr, **fields: Any) -> ProcessHandle:
    handle = ctx.start_process(name, **_attrs_to_fields(attrs, fields))
    _register_timing_attr_policies(ctx, attrs)
    return handle


def with_group(ctx: Any, name: str, *attrs: Attr, **fields: Any) -> GroupHandle:
    handle = ctx.start_group(name, **_attrs_to_fields(attrs, fields))
    _register_timing_attr_policies(ctx, attrs)
    return handle


def with_timer(ctx: Any, name: str, *attrs: Attr, **fields: Any) -> TimerHandle:
    handle = ctx.start_timer(name, **_attrs_to_fields(attrs, fields))
    _register_timing_attr_policies(ctx, attrs)
    return handle


def finish_group_error(handle: GroupHandle, error: BaseException, **attrs: object) -> None:
    attrs["error_message"] = str(error)
    handle.finish(**attrs)


def measure(ctx: Any, name: str, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    timer = ctx.start_timer(name)
    try:
        return fn(*args, **kwargs)
    finally:
        timer.stop()


def step(ctx: Any, name: str) -> ProcessHandle:
    return ctx.start_process(name)


def phase(ctx: Any, name: str) -> GroupHandle:
    return ctx.start_group(name)


def span(ctx: Any, name: str) -> TimerHandle:
    return ctx.start_timer(name)
