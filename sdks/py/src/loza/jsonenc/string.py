from __future__ import annotations

import json
import re
from collections.abc import Iterable


CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def quote(value: str) -> str:
    return json.dumps(value)


def scrub_control_chars(value: str) -> str:
    return CONTROL_CHARS.sub("", value)


def truncate_utf8(value: str, max_bytes: int) -> str:
    """Truncate *value* to at most *max_bytes* bytes of its UTF-8 encoding."""
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    encoded = value.encode("utf-8")
    if len(encoded) <= max_bytes:
        return value
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def join_path(parts: Iterable[str]) -> str:
    return ".".join(p for part in parts if (p := part.strip(".")))
