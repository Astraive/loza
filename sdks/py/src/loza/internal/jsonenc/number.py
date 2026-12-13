"""Compatibility shim re-exporting numeric JSON helpers from ``loza.jsonenc.number``."""

from __future__ import annotations

from loza.jsonenc.number import (
    clamp_int,
    duration_ms,
    safe_number,
)

__all__ = [
    "safe_number",
    "clamp_int",
    "duration_ms",
]
