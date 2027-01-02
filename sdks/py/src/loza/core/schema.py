from __future__ import annotations

import copy
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol
from collections.abc import Callable

from .event import EventContext

_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _to_unix_nano(value: Any) -> int | None:
    """Convert an event timestamp into an OTLP ``time_unix_nano`` value.

    ``EventContext.to_dict`` emits ``timestamp`` as an ISO-8601 string, but
    OTLP requires ``time_unix_nano`` to be an integer count of nanoseconds
    since the Unix epoch. Accept already-numeric values defensively and
    return ``None`` when the value cannot be interpreted.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        moment = value
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        delta = moment - _UNIX_EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value * 1_000_000_000)
    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    delta = moment - _UNIX_EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


class EventView:
    """Read-only view of an EventContext for custom schemas."""

    def __init__(self, event: EventContext) -> None:
        self._event = event

    @property
    def event_id(self) -> str:
        return self._event.event_id

    def id(self) -> str:
        return self._event.event_id

    def name(self) -> str:
        return self._event.params.event or self._event.params.name

    def service(self) -> str:
        return self._event.service

    def kind(self) -> str:
        return self._event.params.kind

    def level(self) -> str:
        return self._event.params.level

    def message(self) -> str:
        return self._event.params.message

    def outcome(self) -> str:
        return self._event.outcome

    def duration_ms(self) -> int:
        return self._event.duration_ms()

    def attrs(self) -> dict[str, Any]:
        return copy.deepcopy(self._event.attrs)

    def attr(self, key: str) -> Any:
        # Resolve the path against the live attrs first, then copy only the
        # resolved value. Copying the whole dict (via attrs()) for every
        # single-field lookup is O(n) per field; this keeps EventView read-only
        # without paying that cost.
        return copy.deepcopy(_lookup_path(self._event.attrs, key))

    def group(self, name: str) -> dict[str, Any] | None:
        groups: dict[str, dict[str, Any]] = {
            "user": self._event.user,
            "tenant": self._event.tenant,
            "resource": self._event.resource,
            "http": self._event.http,
        }
        value = groups.get(name)
        return copy.deepcopy(value) if value else None

    def checkpoints(self) -> list[dict[str, Any]]:
        return copy.deepcopy(self._event.checkpoints)

    def error(self) -> dict[str, Any] | None:
        return copy.deepcopy(self._event.error)

    def to_dict(self) -> dict[str, Any]:
        return self._event.to_dict()


def _lookup_path(data: dict[str, Any], key: str) -> Any:
    current: Any = data
    for part in key.split("."):
        if not isinstance(current, dict):
            return None
        current = current.get(part)
    return current


class Schema(Protocol):
    def encode(self, event: EventView) -> dict[str, Any]: ...


SchemaFunc = Callable[[EventView], dict[str, Any]]


@dataclass(slots=True)
class CallableSchema:
    fn: SchemaFunc

    def encode(self, event: EventView) -> dict[str, Any]:
        return self.fn(event)


class DefaultSchema:
    def encode(self, event: EventView) -> dict[str, Any]:
        return event.to_dict()


class NestedSchema(DefaultSchema):
    pass


def _put_flat(out: dict[str, Any], key: str, value: Any) -> None:
    """Write a flattened field, refusing to silently overwrite another field."""
    if key in out:
        raise ValueError(f"FlatSchema: flattened key {key!r} is produced by more than one field")
    out[key] = value


class FlatSchema:
    def encode(self, event: EventView) -> dict[str, Any]:
        payload = event.to_dict()
        out: dict[str, Any] = {}
        self._flatten("", payload, out)
        return out

    def _flatten(self, prefix: str, value: Any, out: dict[str, Any]) -> None:
        if isinstance(value, dict):
            if not value:
                # Emit an explicit empty container so the field is not silently dropped.
                if prefix:
                    _put_flat(out, prefix, {})
                return
            for key, child in value.items():
                next_key = f"{prefix}_{key}" if prefix else key
                self._flatten(next_key, child, out)
            return
        _put_flat(out, prefix, value)


class OTelLogSchema:
    def encode(self, event: EventView) -> dict[str, Any]:
        payload = event.to_dict()
        attrs = {k: v for k, v in payload.items() if k not in {"timestamp", "level", "message"}}
        raw_ts = getattr(getattr(event, "_event", None), "started_at", None) or payload.get("timestamp")
        return {
            "time_unix_nano": _to_unix_nano(raw_ts),
            "severity_text": payload.get("level", "info"),
            "body": payload.get("message") or payload.get("event"),
            "attributes": attrs,
        }


class ECSchema:
    def encode(self, event: EventView) -> dict[str, Any]:
        payload = event.to_dict()
        return {
            "@timestamp": payload.get("timestamp"),
            "event": {
                "id": payload.get("event_id"),
                "action": payload.get("event"),
                "kind": payload.get("kind"),
                "outcome": payload.get("outcome"),
                "duration": payload.get("duration_ms"),
            },
            "log": {"level": payload.get("level")},
            "service": {"name": payload.get("service")},
            "labels": payload.get("attrs", {}),
        }


class DatadogSchema:
    def encode(self, event: EventView) -> dict[str, Any]:
        payload = event.to_dict()
        payload["ddsource"] = "loza"
        payload["status"] = payload.get("level", "info")
        return payload


def custom_schema(fn: SchemaFunc) -> CallableSchema:
    return CallableSchema(fn)
