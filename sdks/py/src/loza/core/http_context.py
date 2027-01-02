from __future__ import annotations

from typing import TYPE_CHECKING
from collections.abc import Mapping

from .w3c_trace import (
    format_traceparent,
    generate_span_id,
    is_valid_span_id,
    is_valid_trace_id,
    parse_traceparent,
)

if TYPE_CHECKING:
    from .event import EventContext


def _lookup_header(headers: Mapping[str, str] | None, name: str) -> str:
    if not headers:
        return ""
    wanted = name.lower()
    for key, value in headers.items():
        if isinstance(key, str) and key.lower() == wanted:
            return value.strip() if isinstance(value, str) else ""
    return ""


def extract_headers(headers: Mapping[str, str] | None) -> dict[str, str]:
    """Extract request and W3C Trace Context headers case-insensitively.

    Parses valid W3C `traceparent` headers into separate `trace_id`, `span_id`,
    `trace_flags`, and `trace_version` entries, preserves `tracestate`, and
    rejects invalid `traceparent` values (falling back to legacy `x-trace-id`
    and `x-span-id` headers when present).
    """
    request_id = _lookup_header(headers, "x-request-id")
    raw_traceparent = _lookup_header(headers, "traceparent")
    parsed = parse_traceparent(raw_traceparent) if raw_traceparent else None

    if parsed is not None:
        tracestate = _lookup_header(headers, "tracestate")
        return {
            "request_id": request_id,
            "trace_id": parsed.trace_id,
            "span_id": parsed.span_id,
            "trace_flags": parsed.trace_flags,
            "trace_version": parsed.version,
            "tracestate": tracestate,
        }

    legacy_trace_id = _lookup_header(headers, "x-trace-id")
    legacy_span_id = _lookup_header(headers, "x-span-id")
    return {
        "request_id": request_id,
        "trace_id": legacy_trace_id,
        "span_id": legacy_span_id,
        "trace_flags": "",
        "trace_version": "",
        "tracestate": "",
    }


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
) -> dict[str, str]:
    """Inject LOZA request and W3C Trace Context headers into an outbound header dict."""
    if event is not None:
        if not request_id:
            request_id = event.params.request_id or event.request_id
        if not trace_id:
            trace_id = event.trace_id or event.params.trace_id
        if not span_id:
            span_id = event.span_id or event.params.span_id
        if not trace_flags:
            trace_flags = event.trace_flags or event.params.trace_flags
        if not tracestate:
            tracestate = event.tracestate or event.params.tracestate
        if not trace_version:
            trace_version = event.trace_version or event.params.trace_version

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
