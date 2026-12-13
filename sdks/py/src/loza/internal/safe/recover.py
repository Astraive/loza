"""Compatibility shim re-exporting panic recovery symbols from ``loza.safe.recover``."""

from __future__ import annotations

from loza.safe.recover import (
    RecoveredPanic,
    recover,
    run_safely,
)

__all__ = [
    "RecoveredPanic",
    "recover",
    "run_safely",
]
