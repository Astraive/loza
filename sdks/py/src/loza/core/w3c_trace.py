"""Standalone W3C Trace Context parser, validator, and formatter (zero runtime deps)."""

from __future__ import annotations

from dataclasses import dataclass
import secrets

_HEX_CHARS = frozenset("0123456789abcdefABCDEF")


@dataclass(frozen=True, slots=True)
class W3CTraceContext:
    """Parsed W3C Trace Context header values."""

    version: str
    trace_id: str
    span_id: str
    trace_flags: str
    tracestate: str = ""

    @property
    def is_sampled(self) -> bool:
        return is_sampled_trace_flags(self.trace_flags)

    def traceparent(self) -> str | None:
        return format_traceparent(
            self.trace_id,
            self.span_id,
            trace_flags=self.trace_flags,
            version=self.version,
        )


def _is_hex(value: str, length: int) -> bool:
    return isinstance(value, str) and len(value) == length and all(ch in _HEX_CHARS for ch in value)


def _is_all_zero(value: str) -> bool:
    return all(ch == "0" for ch in value)


def is_valid_version(version: str) -> bool:
    return _is_hex(version, 2) and version.lower() != "ff"


def is_valid_trace_id(trace_id: str) -> bool:
    return _is_hex(trace_id, 32) and not _is_all_zero(trace_id)


def is_valid_span_id(span_id: str) -> bool:
    return _is_hex(span_id, 16) and not _is_all_zero(span_id)


def is_valid_trace_flags(trace_flags: str) -> bool:
    return _is_hex(trace_flags, 2)


def is_sampled_trace_flags(trace_flags: str) -> bool:
    """Return True when trace_flags is valid 2-hex and bit 0 (sampled) is set."""
    if not is_valid_trace_flags(trace_flags):
        return False
    return (int(trace_flags, 16) & 0x01) == 0x01


def parse_traceparent(header: str) -> W3CTraceContext | None:
    """Parse and validate a W3C traceparent header.

    Returns None for any malformed value, reserved version `ff`, or all-zero IDs.
    """
    if not isinstance(header, str):
        return None
    parts = header.strip().split("-")
    if len(parts) != 4:
        return None
    version, trace_id, span_id, flags = parts
    if (
        not is_valid_version(version)
        or not is_valid_trace_id(trace_id)
        or not is_valid_span_id(span_id)
        or not is_valid_trace_flags(flags)
    ):
        return None
    return W3CTraceContext(
        version=version.lower(),
        trace_id=trace_id.lower(),
        span_id=span_id.lower(),
        trace_flags=flags.lower(),
    )


def format_traceparent(
    trace_id: str,
    span_id: str,
    trace_flags: str = "01",
    version: str = "00",
) -> str | None:
    """Format a valid W3C traceparent header value, or None if any field is invalid."""
    eff_version = version if version else "00"
    eff_flags = trace_flags if trace_flags else "01"
    if (
        not is_valid_version(eff_version)
        or not is_valid_trace_id(trace_id)
        or not is_valid_span_id(span_id)
        or not is_valid_trace_flags(eff_flags)
    ):
        return None
    return f"{eff_version.lower()}-{trace_id.lower()}-{span_id.lower()}-{eff_flags.lower()}"


def generate_trace_id() -> str:
    """Generate a random non-zero 32-char lowercase hex W3C trace-id."""
    while True:
        tid = secrets.token_hex(16)
        if not _is_all_zero(tid):
            return tid


def generate_span_id() -> str:
    """Generate a random non-zero 16-char lowercase hex W3C span-id."""
    while True:
        sid = secrets.token_hex(8)
        if not _is_all_zero(sid):
            return sid
