from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

from .w3c_trace import (
    format_traceparent,
    generate_span_id,
    generate_trace_id,
    is_valid_span_id,
    is_valid_trace_id,
    parse_traceparent,
)

if TYPE_CHECKING:
    from .event import EventContext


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
    """Extract request and W3C Trace Context headers case-insensitively.

    Parses valid W3C `traceparent` headers into separate `trace_id`, `span_id`,
    `trace_flags`, and `trace_version` entries, preserves `tracestate`, and
    rejects invalid `traceparent` values (falling back to legacy `x-trace-id`
    and `x-span-id` headers when present).
    """
    lower = _normalize_headers(headers)
    request_id = lower.get("x-request-id", "")
    raw_traceparent = lower.get("traceparent", "")
    parsed = parse_traceparent(raw_traceparent) if raw_traceparent else None

    if parsed is not None:
        return {
            "request_id": request_id,
            "trace_id": parsed.trace_id,
            "span_id": parsed.span_id,
            "trace_flags": parsed.trace_flags,
            "trace_version": parsed.version,
            "tracestate": lower.get("tracestate", ""),
        }

    return {
        "request_id": request_id,
        "trace_id": lower.get("x-trace-id", ""),
        "span_id": lower.get("x-span-id", ""),
        "trace_flags": "",
        "trace_version": "",
        "tracestate": "",
    }


def extract_middleware_headers(headers: Mapping[str, Any] | Iterable[tuple[Any, Any]] | None) -> dict[str, str]:
    """Extract inbound middleware trace context with child span generation."""
    extracted = extract_headers(headers)
    if extracted["trace_flags"]:
        parent_id = extracted["span_id"]
        span_id = generate_span_id()
        while span_id == parent_id:
            span_id = generate_span_id()
        return {
            "request_id": extracted["request_id"],
            "trace_id": extracted["trace_id"],
            "span_id": span_id,
            "parent_id": parent_id,
            "trace_flags": extracted["trace_flags"],
            "trace_version": extracted["trace_version"],
            "tracestate": extracted["tracestate"],
        }

    return {
        "request_id": extracted["request_id"],
        "trace_id": extracted["trace_id"] or generate_trace_id(),
        "span_id": extracted["span_id"] or generate_span_id(),
        "parent_id": "",
        "trace_flags": "",
        "trace_version": "",
        "tracestate": "",
    }


def extract_asgi_headers(scope: Mapping[str, Any]) -> dict[str, str]:
    """Extract W3C trace context from an ASGI HTTP scope."""
    return extract_middleware_headers(scope.get("headers", ()))


def extract_wsgi_headers(environ: Mapping[str, Any]) -> dict[str, str]:
    """Extract W3C trace context from a WSGI/Django environ/META mapping."""
    headers: dict[str, str] = {}
    for env_key, header_name in (
        ("HTTP_TRACEPARENT", "traceparent"),
        ("HTTP_TRACESTATE", "tracestate"),
        ("HTTP_X_TRACE_ID", "x-trace-id"),
        ("HTTP_X_SPAN_ID", "x-span-id"),
        ("HTTP_X_REQUEST_ID", "x-request-id"),
    ):
        val = environ.get(env_key)
        if isinstance(val, str) and val.strip():
            headers[header_name] = val
    return extract_middleware_headers(headers)


def inject_headers(
    headers: dict[str, str],
    request_id: str = "",
    trace_id: str = "",
    *,
    span_id: str = "",
    trace_flags: str = "",
    tracestate: str = "",
    trace_version: str = "",
    event: EventContext | None = None,
    ctx: EventContext | None = None,
) -> dict[str, str]:
    """Inject LOZA request and W3C Trace Context headers into an outbound header dict.

    When neither ``event`` nor ``ctx`` is passed and no explicit correlation fields
    are supplied, automatically reads from the active ``current_event()`` contextvar.
    """
    active = event if event is not None else ctx
    if active is None and not request_id and not trace_id and not span_id and not tracestate:
        from .logger import _current_event

        active = _current_event.get()

    if active is not None:
        if not request_id:
            request_id = active.params.request_id or active.request_id
        if not trace_id:
            trace_id = active.trace_id or active.params.trace_id
        if not span_id:
            span_id = active.span_id or active.params.span_id
        if not trace_flags:
            trace_flags = active.trace_flags or active.params.trace_flags
        if not tracestate:
            tracestate = active.tracestate or active.params.tracestate
        if not trace_version:
            trace_version = active.trace_version or active.params.trace_version

    if request_id:
        headers["x-request-id"] = request_id

    if trace_id:
        # Backward compatibility: if caller passed an already-valid traceparent string
        # as trace_id without span_id, parse and re-emit it normalized.
        if not span_id and "-" in trace_id:
            parsed = parse_traceparent(trace_id)
            if parsed is not None:
                formatted = format_traceparent(
                    parsed.trace_id,
                    parsed.span_id,
                    trace_flags=trace_flags or parsed.trace_flags,
                    version=trace_version or parsed.version,
                )
                if formatted:
                    headers["traceparent"] = formatted
                if tracestate:
                    headers["tracestate"] = tracestate
                return headers

        effective_span = span_id
        if is_valid_trace_id(trace_id) and not is_valid_span_id(effective_span):
            effective_span = generate_span_id()

        formatted = format_traceparent(
            trace_id,
            effective_span,
            trace_flags=trace_flags or "01",
            version=trace_version or "00",
        )
        if formatted:
            headers["traceparent"] = formatted
        else:
            headers["x-trace-id"] = trace_id

    if tracestate:
        headers["tracestate"] = tracestate

    return headers


def inject_event_headers(headers: dict[str, str], event: EventContext) -> dict[str, str]:
    """Inject W3C traceparent, tracestate, and x-request-id from a LOZA EventContext."""
    return inject_headers(headers, event=event)
