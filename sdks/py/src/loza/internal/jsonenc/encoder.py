"""Compatibility shim re-exporting JSON encoder symbols from ``loza.jsonenc.encoder``."""

from __future__ import annotations

from loza.jsonenc.encoder import (
    _compare_keys as _compare_keys,
    _key_text as _key_text,
    _sorted_keys as _sorted_keys,
    encode,
)

__all__ = ["encode"]
