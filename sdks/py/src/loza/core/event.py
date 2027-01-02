from __future__ import annotations

import copy
import math

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:
    from .timing import ProcessHandle, TimerHandle, GroupHandle
from loza_contract import ALLOWED_OUTCOMES
from .config import LOZA_EVENT_VERSION, LOZA_SPEC_VERSION
from ..generated.spec_contract import MAX_ERROR_STACK_LENGTH
from .uuidv7 import uuidv7_like
from .errors import (
    EventAlreadyFinishedError,
    EventClosedError,
    EventValidationError,
    extract_error,
    normalize_error_dict,
)
from .hashing import secure_hash

EVENT_CREATED = "created"
EVENT_ACTIVE = "active"
EVENT_FINISHED = "finished"
EVENT_EMITTING = "emitting"
EVENT_EMITTED = "emitted"
EVENT_FAILED_VALIDATION = "failed_validation"
EVENT_DELIVERY_FAILED = "delivery_failed"
_RESERVED_CHECKPOINT_KEYS = frozenset({"name", "at_ms"})


@dataclass(frozen=True, slots=True)
class Attr:
    key: str
    value: Any
    sensitive: bool = False
    hash_value: bool = False
    drop: bool = False


@dataclass(slots=True)
class Params:
    event: str = ""
    name: str = ""
    kind: str = "event"
    message: str = ""
    level: str = "info"
    method: str = ""
    path: str = ""
    route: str = ""
    host: str = ""
    status_code: int = 0
    service: str = ""
    version: str = ""
    release: str = ""
    environment: str = ""
    region: str = ""
    deployment_id: str = ""
    request_id: str = ""
    trace_id: str = ""
    span_id: str = ""
    parent_id: str = ""
    trace_flags: str = ""
    tracestate: str = ""
    trace_version: str = ""
    incident_id: str = ""
    user_id: str = ""
    tenant_id: str = ""
    workspace_id: str = ""
    custom: list[Attr] = field(default_factory=list)
    links: list[str] = field(default_factory=list)


@dataclass(slots=True)
class EventContext:
    service: str
    params: Params
    release: str = ""
    schema_version: str = LOZA_SPEC_VERSION
    event_version: str = LOZA_EVENT_VERSION
    event_id: str = field(default_factory=lambda: uuidv7_like("evt"))
    request_id: str = field(default_factory=lambda: uuidv7_like("req"))
    trace_id: str = ""
    span_id: str = ""
    parent_id: str = ""
    trace_flags: str = ""
    tracestate: str = ""
    trace_version: str = ""
    incident_id: str = ""
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    finished_at: datetime | None = None
    outcome: str = ""
    attrs: dict[str, object] = field(default_factory=dict)
    user: dict[str, object] = field(default_factory=dict)
    tenant: dict[str, object] = field(default_factory=dict)
    resource: dict[str, object] = field(default_factory=dict)
    http: dict[str, object] = field(default_factory=dict)
    error: dict[str, object] | None = None
    pii: dict[str, object] = field(default_factory=dict)
    checkpoints: list[dict[str, object]] = field(default_factory=list)
    processes: list[dict[str, object]] = field(default_factory=list)
    groups: list[dict[str, object]] = field(default_factory=list)
    timers: list[dict[str, object]] = field(default_factory=list)
    _process_step: int = field(default=0, repr=False)
    partial: bool = False
    partial_reason: str = ""
    event_state: str = EVENT_CREATED
    delivery_attempts: int = 0
    emitted: bool = False
    emitted_payload: str = ""
    _checkpoint_writer: Callable[["EventContext", dict[str, object]], None] | None = field(default=None, repr=False)
    _max_checkpoints: int = field(default=32, repr=False)
    _sensitive_keys: set[str] = field(default_factory=set, repr=False)
    _hash_keys: set[str] = field(default_factory=set, repr=False)
    _drop_keys: set[str] = field(default_factory=set, repr=False)

    def _ensure_mutable(self) -> None:
        # finish(), finish_error() and mark_partial() all close an event by
        # moving it to EVENT_FINISHED, so that state must be rejected along
        # with the emission-terminal states. finished_at is intentionally not
        # used here: retry() reopens an already finished event via a mutable
        # state before re-emitting it.
        if self.event_state in {
            EVENT_FINISHED,
            EVENT_EMITTED,
            EVENT_EMITTING,
            EVENT_DELIVERY_FAILED,
            EVENT_FAILED_VALIDATION,
        }:
            raise EventClosedError(f"event {self.event_id} is closed in state {self.event_state}")

    def _mark_active(self) -> None:
        if self.event_state == EVENT_CREATED:
            self.event_state = EVENT_ACTIVE

    def checkpoint(self, name: str, **attrs: object) -> None:
        self._ensure_mutable()
        max_cp = getattr(self, "_max_checkpoints", 32)
        if len(self.checkpoints) >= max_cp:
            return
        # Reserved fields must remain authoritative: merge caller attrs first,
        # then assign name/at_ms so they cannot be silently overwritten.
        checkpoint: dict[str, object] = dict(attrs)
        checkpoint["name"] = name
        checkpoint["at_ms"] = self.duration_ms()
        checkpoint = {
            **attrs,
            "name": name,
            "at_ms": self.duration_ms(),
        }
        self.checkpoints.append(checkpoint)
        if callable(self._checkpoint_writer):
            self._checkpoint_writer(self, dict(checkpoint))

    def start_process(self, name: str, **attrs: object) -> "ProcessHandle":
        from .timing import ProcessHandle

        self._ensure_mutable()
        self._mark_active()
        self._process_step += 1
        return ProcessHandle(self, name, self._process_step, datetime.now(timezone.utc), attrs)

    def start_timer(self, name: str, **attrs: object) -> "TimerHandle":
        from .timing import TimerHandle

        self._ensure_mutable()
        self._mark_active()
        return TimerHandle(self, name, datetime.now(timezone.utc), attrs)

    def start_group(self, name: str, **attrs: object) -> "GroupHandle":
        from .timing import GroupHandle

        self._ensure_mutable()
        self._mark_active()
        return GroupHandle(self, name, datetime.now(timezone.utc), attrs)

    def finish(self, outcome: str) -> None:
        # Keep the dedicated double-finish error, but still report the typed
        # EventClosedError for an emitted event that is finished a second time.
        if self.finished_at is not None and self.event_state == EVENT_FINISHED:
            raise EventAlreadyFinishedError(f"event {self.event_id} already finished")
        self._ensure_mutable()
        if outcome not in ALLOWED_OUTCOMES:
            raise EventValidationError(f"invalid outcome: {outcome!r}")
        self.outcome = outcome
        self.finished_at = datetime.now(timezone.utc)
        self.event_state = EVENT_FINISHED

    def finish_error(self, error: BaseException) -> None:
        if self.finished_at is not None and self.event_state == EVENT_FINISHED:
            raise EventAlreadyFinishedError(f"event {self.event_id} already finished")
        self._ensure_mutable()
        self.outcome = "error"
        self.finished_at = datetime.now(timezone.utc)
        self.event_state = EVENT_FINISHED
        self.params.level = "error"
        self.error = extract_error(error)

    def mark_partial(self, reason: str) -> None:
        self._ensure_mutable()
        self.partial = True
        self.partial_reason = reason
        self.event_state = EVENT_FINISHED

    def duration_ms(self) -> int:
        finished_at = self.finished_at or datetime.now(timezone.utc)
        return max(0, int((finished_at - self.started_at).total_seconds() * 1000))

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "timestamp": self.started_at.astimezone(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "schema_version": self.schema_version,
            "event_version": self.event_version,
            "event_id": self.event_id,
            "request_id": self.params.request_id or self.request_id,
            "service": self.service,
            "event": self.params.event or self.params.name,
            "kind": self.params.kind,
            "level": self.params.level,
        }
        if self.params.trace_id or self.trace_id:
            payload["trace_id"] = self.params.trace_id or self.trace_id
        if self.params.span_id or self.span_id:
            payload["span_id"] = self.params.span_id or self.span_id
        if self.params.parent_id or self.parent_id:
            payload["parent_span_id"] = self.params.parent_id or self.parent_id
        if self.trace_flags or self.params.trace_flags:
            payload["trace_flags"] = self.trace_flags or self.params.trace_flags
        if self.params.incident_id or self.incident_id:
            payload["incident_id"] = self.params.incident_id or self.incident_id
        if self.params.version:
            payload["version"] = self.params.version
        if self.params.release or self.release:
            payload["release"] = self.params.release or self.release
        if self.params.environment:
            payload["environment"] = self.params.environment
        if self.params.region:
            payload["region"] = self.params.region
        if self.params.deployment_id:
            payload["deployment_id"] = self.params.deployment_id
        if self.params.message:
            payload["message"] = self.params.message
        if self.outcome:
            payload["outcome"] = self.outcome
            payload["duration_ms"] = self.duration_ms()
        if self.params.method:
            payload["method"] = self.params.method
        if self.params.path:
            payload["path"] = self.params.path
        if self.params.route:
            payload["route"] = self.params.route
        if self.params.host:
            payload["host"] = self.params.host
        if self.params.status_code:
            payload["status_code"] = self.params.status_code

        http_payload = dict(self.http)
        if self.params.method:
            http_payload.setdefault("method", self.params.method)
        if self.params.path:
            http_payload.setdefault("path", self.params.path)
        if self.params.route:
            http_payload.setdefault("route", self.params.route)
        if self.params.host:
            http_payload.setdefault("host", self.params.host)
        if self.params.status_code:
            http_payload.setdefault("status_code", self.params.status_code)
        if http_payload:
            payload["http"] = http_payload
        if self.user:
            payload["user"] = dict(self.user)
        if self.tenant:
            payload["tenant"] = dict(self.tenant)
        if self.resource:
            payload["resource"] = dict(self.resource)
        if self.attrs:
            payload["attrs"] = dict(self.attrs)
        if self.error:
            payload["error"] = normalize_error_dict(self.error)
        if self.pii:
            payload["pii"] = dict(self.pii)
        if self.checkpoints:
            payload["checkpoints"] = list(self.checkpoints)
        if self.processes:
            payload["processes"] = list(self.processes)
        if self.groups:
            payload["groups"] = list(self.groups)
        if self.timers:
            payload["timers"] = list(self.timers)
        if self.partial:
            payload["partial"] = True
            payload["partial_reason"] = self.partial_reason
        if self.event_state:
            if self.event_state == EVENT_EMITTING and self.finished_at is not None:
                payload["event_state"] = EVENT_FINISHED
            else:
                payload["event_state"] = self.event_state
        if self.delivery_attempts:
            payload["delivery_attempts"] = self.delivery_attempts
        if self.params.links:
            payload["links"] = list(self.params.links)
        return payload

    def id(self) -> str:
        return self.event_id

    def is_finished(self) -> bool:
        return self.finished_at is not None

    def is_emitted(self) -> bool:
        return self.emitted


# ── Standalone sanitize_event ─────────────────────────────────────────────────


def _resolve_bucket(ctx: EventContext, key: str) -> tuple[dict[str, Any], str]:
    for prefix, bucket in [
        ("user.", ctx.user),
        ("tenant.", ctx.tenant),
        ("resource.", ctx.resource),
        ("http.", ctx.http),
    ]:
        if key.startswith(prefix):
            return bucket, key[len(prefix) :]
    return ctx.attrs, key


def _get_path(target: dict[str, Any], key: str) -> Any:
    if "." not in key:
        return target.get(key)
    parts = key.split(".")
    current = target
    for part in parts:
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _set_path_direct(target: dict[str, Any], key: str, value: Any) -> None:
    if "." not in key:
        target[key] = value
        return
    parts = key.split(".")
    current = target
    for part in parts[:-1]:
        child = current.get(part)
        if not isinstance(child, dict):
            child = {}
            current[part] = child
        current = child
    current[parts[-1]] = value


def _delete_path(target: dict[str, Any], key: str) -> None:
    if "." not in key:
        target.pop(key, None)
        return
    parts = key.split(".")
    current = target
    for part in parts[:-1]:
        child = current.get(part)
        if not isinstance(child, dict):
            return
        current = child
    current.pop(parts[-1], None)


def _truncate_utf8(value: str, max_bytes: int) -> str:
    encoded = value.encode("utf-8")
    if len(encoded) <= max_bytes:
        return value
    end = max_bytes
    while end > 0 and (encoded[end] & 0xC0) == 0x80:
        end -= 1
    return encoded[:end].decode("utf-8", errors="ignore")


def _sanitize_value(
    value: Any,
    *,
    max_field_bytes: int = 0,
    max_attrs_depth: int = 0,
    depth: int = 1,
) -> tuple[Any, bool]:
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None, True
        return value, False
    if isinstance(value, str):
        if max_field_bytes > 0 and len(value.encode("utf-8")) > max_field_bytes:
            return _truncate_utf8(value, max_field_bytes), True
        return value, False
    if isinstance(value, dict):
        changed = False
        out: dict[str, Any] = {}
        for k, v in value.items():
            if isinstance(v, dict):
                if max_attrs_depth > 0 and depth >= max_attrs_depth:
                    changed = True
                    continue
                sanitized_child, child_changed = _sanitize_value(
                    v,
                    max_field_bytes=max_field_bytes,
                    max_attrs_depth=max_attrs_depth,
                    depth=depth + 1,
                )
                if child_changed:
                    changed = True
                if sanitized_child:
                    out[k] = sanitized_child
                elif child_changed:
                    changed = True
                else:
                    out[k] = sanitized_child
            else:
                sanitized_v, v_changed = _sanitize_value(
                    v,
                    max_field_bytes=max_field_bytes,
                    max_attrs_depth=max_attrs_depth,
                    depth=depth,
                )
                if v_changed:
                    changed = True
                out[k] = sanitized_v
        return (out, True) if changed else (value, False)
    if isinstance(value, list):
        changed = False
        out_list: list[Any] = []
        for item in value:
            sanitized_item, item_changed = _sanitize_value(
                item,
                max_field_bytes=max_field_bytes,
                max_attrs_depth=max_attrs_depth,
                depth=depth,
            )
            if item_changed:
                changed = True
            out_list.append(sanitized_item)
        return (out_list, True) if changed else (value, False)
    return value, False


def _sanitize_error_dict(
    err: dict[str, Any],
    *,
    max_field_bytes: int,
    max_attrs_depth: int,
) -> tuple[dict[str, Any], bool]:
    changed = False
    out: dict[str, Any] = {}
    for k, v in err.items():
        field_limit = (
            max(max_field_bytes, MAX_ERROR_STACK_LENGTH) if k == "stack" and max_field_bytes > 0 else max_field_bytes
        )
        sanitized_v, v_changed = _sanitize_value(
            v,
            max_field_bytes=field_limit,
            max_attrs_depth=max_attrs_depth,
            depth=1,
        )
        if v_changed:
            changed = True
        out[k] = sanitized_v
    return (out, True) if changed else (err, False)


def _needs_value_sanitization(
    ctx: EventContext,
    *,
    max_field_bytes: int,
    max_attrs_depth: int,
) -> bool:
    for mapping in (ctx.attrs, ctx.user, ctx.tenant, ctx.resource, ctx.http):
        if (
            mapping
            and _sanitize_value(
                mapping,
                max_field_bytes=max_field_bytes,
                max_attrs_depth=max_attrs_depth,
                depth=1,
            )[1]
        ):
            return True
    if (
        ctx.error
        and _sanitize_error_dict(
            ctx.error,
            max_field_bytes=max_field_bytes,
            max_attrs_depth=max_attrs_depth,
        )[1]
    ):
        return True
    for entries in (ctx.checkpoints, ctx.processes, ctx.groups, ctx.timers):
        for entry in entries:
            if _sanitize_value(
                entry,
                max_field_bytes=max_field_bytes,
                max_attrs_depth=max_attrs_depth,
                depth=1,
            )[1]:
                return True
    return False


def sanitize_event(
    ctx: EventContext,
    *,
    max_field_bytes: int = 0,
    max_attrs_depth: int = 0,
) -> EventContext:
    """Create a sanitized copy: drop, hash, redact sensitive attrs, scrub non-finite floats,
    and enforce field byte and attribute depth limits.

    The original EventContext is never mutated.
    """
    has_key_ops = bool(ctx._drop_keys or ctx._hash_keys or ctx._sensitive_keys)
    if not has_key_ops and not _needs_value_sanitization(
        ctx,
        max_field_bytes=max_field_bytes,
        max_attrs_depth=max_attrs_depth,
    ):
        return ctx
    callback = ctx._checkpoint_writer
    # This bound method is internal state; copying its owner would traverse Logger locks.
    memo = {} if callback is None else {id(callback): callback}
    safe = copy.deepcopy(ctx, memo)
    from .timing import _RESERVED_EVENT_KEYS

    for key in ctx._drop_keys:
        bucket, local = _resolve_bucket(safe, key)
        _delete_path(bucket, local)
    for key in ctx._hash_keys:
        bucket, local = _resolve_bucket(safe, key)
        _hash_at_path(bucket, local)
    for key in ctx._sensitive_keys:
        bucket, local = _resolve_bucket(safe, key)
        _redact_at_path(bucket, local)
    for checkpoint in safe.checkpoints:
        _sanitize_attr_fields(
            checkpoint,
            ctx._drop_keys,
            ctx._hash_keys,
            ctx._sensitive_keys,
            _RESERVED_CHECKPOINT_KEYS,
        )
    for entry in safe.processes:
        proc_attrs = entry.get("attrs")
        if isinstance(proc_attrs, dict):
            _sanitize_attr_fields(
                proc_attrs,
                ctx._drop_keys,
                ctx._hash_keys,
                ctx._sensitive_keys,
                frozenset(),
            )
    for entries in (safe.groups, safe.timers):
        for entry in entries:
            _sanitize_attr_fields(
                entry,
                ctx._drop_keys,
                ctx._hash_keys,
                ctx._sensitive_keys,
                _RESERVED_EVENT_KEYS,
            )

    return apply_value_limits(safe, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth)


def apply_value_limits(
    ctx: EventContext,
    *,
    max_field_bytes: int = 0,
    max_attrs_depth: int = 0,
) -> EventContext:
    """Scrub non-finite floats and enforce max_field_bytes / max_attrs_depth in place on a sanitized copy."""
    ctx.attrs, _ = _sanitize_value(ctx.attrs, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)
    ctx.user, _ = _sanitize_value(ctx.user, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)
    ctx.tenant, _ = _sanitize_value(
        ctx.tenant, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1
    )
    ctx.resource, _ = _sanitize_value(
        ctx.resource, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1
    )
    ctx.http, _ = _sanitize_value(ctx.http, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)
    if ctx.error:
        ctx.error, _ = _sanitize_error_dict(ctx.error, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth)
    ctx.checkpoints = [
        _sanitize_value(cp, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)[0]
        for cp in ctx.checkpoints
    ]
    ctx.processes = [
        _sanitize_value(p, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)[0]
        for p in ctx.processes
    ]
    ctx.groups = [
        _sanitize_value(g, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)[0]
        for g in ctx.groups
    ]
    ctx.timers = [
        _sanitize_value(t, max_field_bytes=max_field_bytes, max_attrs_depth=max_attrs_depth, depth=1)[0]
        for t in ctx.timers
    ]
    return ctx


def _sanitize_attr_fields(
    fields: dict[str, Any],
    drop_keys: set[str],
    hash_keys: set[str],
    sensitive_keys: set[str],
    reserved_keys: frozenset[str] = frozenset(),
) -> None:
    """Apply path-aware policies to user attrs without altering reserved fields."""
    for key in drop_keys:
        if key not in reserved_keys:
            fields.pop(key, None)
        path_root = key.partition(".")[0]
        if "." in key and path_root not in reserved_keys:
            _delete_path(fields, key)
    for key in hash_keys:
        if key not in reserved_keys:
            value = fields.get(key)
            if value is not None:
                fields[key] = secure_hash(value)
        path_root = key.partition(".")[0]
        if "." in key and path_root not in reserved_keys:
            _hash_at_path(fields, key)
    for key in sensitive_keys:
        if key not in reserved_keys and fields.get(key) is not None:
            fields[key] = "[REDACTED]"
        path_root = key.partition(".")[0]
        if "." in key and path_root not in reserved_keys:
            _redact_at_path(fields, key)


def _hash_at_path(target: dict[str, Any], key: str) -> None:
    value = _get_path(target, key)
    if value is None:
        return
    hashed = secure_hash(value)
    _set_path_direct(target, key, hashed)


def _redact_at_path(target: dict[str, Any], key: str) -> None:
    if _get_path(target, key) is not None:
        _set_path_direct(target, key, "[REDACTED]")
