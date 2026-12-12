from __future__ import annotations

import re
import secrets
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .event import EventContext

_HEX_2 = re.compile(r"^[0-9a-f]{2}$")
_HEX_16 = re.compile(r"^[0-9a-f]{16}$")
_HEX_32 = re.compile(r"^[0-9a-f]{32}$")
_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16


def is_valid_trace_id(value: str | None) -> bool:
    """Return True if value is a valid W3C 32-lowercase-hex non-zero trace ID."""
    return isinstance(value, str) and bool(_HEX_32.match(value)) and value != _ZERO_TRACE_ID


def is_valid_span_id(value: str | None) -> bool:
    """Return True if value is a valid W3C 16-lowercase-hex non-zero span ID."""
    return isinstance(value, str) and bool(_HEX_16.match(value)) and value != _ZERO_SPAN_ID


def generate_trace_id() -> str:
    """Generate a valid W3C 32-lowercase-hex non-zero trace ID."""
    while True:
        candidate = secrets.token_hex(16)
        if candidate != _ZERO_TRACE_ID:
            return candidate


def generate_span_id() -> str:
    """Generate a valid W3C 16-lowercase-hex non-zero span ID."""
    while True:
        candidate = secrets.token_hex(8)
        if candidate != _ZERO_SPAN_ID:
            return candidate


def parse_traceparent(value: str | None) -> tuple[str, str, str, str] | None:
    """Parse and validate a W3C traceparent header.

    Returns ``(version, trace_id, parent_id, trace_flags)`` when valid, or ``None``.
    Rejects version ``ff``, all-zero trace/parent IDs, non-lowercase hex, and wrong lengths.
    """
    if not isinstance(value, str):
        return None
    trimmed = value.strip()
    if not trimmed:
        return None

    parts = trimmed.split("-")
    if len(parts) < 4:
        return None

    version, trace_id, parent_id, trace_flags = parts[0], parts[1], parts[2], parts[3]
    if not _HEX_2.match(version) or version == "ff":
        return None
    if version == "00" and len(parts) != 4:
        return None
    if not is_valid_trace_id(trace_id):
        return None
    if not is_valid_span_id(parent_id):
        return None
    if not _HEX_2.match(trace_flags):
        return None

    return (version, trace_id, parent_id, trace_flags)


def format_traceparent(trace_id: str | None, span_id: str | None, trace_flags: str = "01") -> str:
    """Format a W3C traceparent header value, or return ``""`` if IDs are not valid W3C hex."""
    if not is_valid_trace_id(trace_id) or not is_valid_span_id(span_id):
        return ""
    flags = trace_flags if isinstance(trace_flags, str) and _HEX_2.match(trace_flags) else "01"
    return f"00-{trace_id}-{span_id}-{flags}"


def _normalize_headers(headers: Mapping[str, Any] | Iterable[tuple[Any, Any]] | None) -> dict[str, str]:
    """Normalize mapping or ASGI/WSGI header pairs to lowercase keys.

    Multiple ``tracestate`` headers are joined with commas per W3C Trace Context.
    """
    if headers is None:
        return {}
    result: dict[str, str] = {}
    tracestate_parts: list[str] = []

    items = headers.items() if isinstance(headers, Mapping) else headers
    for raw_k, raw_v in items:
        key = raw_k.decode("latin1") if isinstance(raw_k, (bytes, bytearray)) else str(raw_k)
        val = raw_v.decode("latin1") if isinstance(raw_v, (bytes, bytearray)) else str(raw_v)
        lower_key = key.lower()
        stripped = val.strip()
        if lower_key == "tracestate":
            if stripped:
                tracestate_parts.append(stripped)
        elif lower_key not in result and stripped:
            result[lower_key] = stripped

    if tracestate_parts:
        result["tracestate"] = ",".join(tracestate_parts)
    return result


def extract_headers(headers: Mapping[str, Any] | Iterable[tuple[Any, Any]] | None) -> dict[str, str]:
    """Extract W3C traceparent/tracestate with X-Trace-ID and X-Request-ID fallback.

    Always returns valid ``trace_id`` and ``span_id`` (generating fresh W3C IDs
    when ``traceparent`` is absent or invalid and ``x-trace-id`` is absent), and
    never raises on malformed headers.
    """
    lower = _normalize_headers(headers)
    request_id = lower.get("x-request-id", "")
    parsed = parse_traceparent(lower.get("traceparent"))

    if parsed is not None:
        _, trace_id, parent_id, trace_flags = parsed
        return {
            "request_id": request_id,
            "trace_id": trace_id,
            "span_id": generate_span_id(),
            "parent_id": parent_id,
            "trace_flags": trace_flags,
            "tracestate": lower.get("tracestate", ""),
        }

    fallback_trace_id = lower.get("x-trace-id", "")
    return {
        "request_id": request_id,
        "trace_id": fallback_trace_id or generate_trace_id(),
        "span_id": generate_span_id(),
        "parent_id": "",
        "trace_flags": "01",
        "tracestate": "",
    }


def extract_asgi_headers(scope: Mapping[str, Any]) -> dict[str, str]:
    """Extract W3C trace context from an ASGI HTTP scope."""
    return extract_headers(scope.get("headers", ()))


def extract_wsgi_headers(environ: Mapping[str, Any]) -> dict[str, str]:
    """Extract W3C trace context from a WSGI/Django environ/META mapping."""
    headers: dict[str, str] = {}
    for env_key, header_name in (
        ("HTTP_TRACEPARENT", "traceparent"),
        ("HTTP_TRACESTATE", "tracestate"),
        ("HTTP_X_TRACE_ID", "x-trace-id"),
        ("HTTP_X_REQUEST_ID", "x-request-id"),
    ):
        val = environ.get(env_key)
        if isinstance(val, str) and val.strip():
            headers[header_name] = val
    return extract_headers(headers)


def inject_headers(
    headers: dict[str, str],
    request_id: str = "",
    trace_id: str = "",
    *,
    span_id: str = "",
    trace_flags: str = "",
    tracestate: str = "",
    ctx: EventContext | None = None,
) -> dict[str, str]:
    """Inject W3C Trace Context (``traceparent``, ``tracestate``) and correlation headers.

    When ``ctx`` is omitted and no explicit ``trace_id``/``request_id`` are supplied,
    automatically reads from the active ``current_event()`` contextvar.
    """
    if ctx is None and not request_id and not trace_id and not span_id and not tracestate:
        from .logger import _current_event

        ctx = _current_event.get()

    if ctx is not None:
        if not request_id:
            request_id = ctx.params.request_id or ctx.request_id
        if not trace_id:
            trace_id = ctx.trace_id or ctx.params.trace_id
        if not span_id:
            span_id = ctx.span_id or ctx.params.span_id
        if not trace_flags:
            trace_flags = ctx.trace_flags or ctx.params.trace_flags or "01"
        if not tracestate:
            tracestate = ctx.tracestate or ctx.params.tracestate

    if request_id:
        headers["x-request-id"] = request_id
    if trace_id:
        headers["x-trace-id"] = trace_id

    traceparent = format_traceparent(trace_id, span_id, trace_flags or "01")
    if traceparent:
        headers["traceparent"] = traceparent
        if tracestate:
            headers["tracestate"] = tracestate
    return headers
