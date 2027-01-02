from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable

_custom_id_generator: Callable[[str], str] | None = None
_lock = threading.Lock()
_last_ms = -1
_seq = 0


def set_id_generator(fn: Callable[[str], str] | None) -> None:
    global _custom_id_generator
    _custom_id_generator = fn


def reset_id_generator() -> None:
    global _custom_id_generator
    _custom_id_generator = None


def uuidv7() -> str:
    """Generate a monotonic RFC 9562 UUIDv7 string."""
    global _last_ms, _seq
    with _lock:
        now_ms = time.time_ns() // 1_000_000
        if now_ms > _last_ms:
            _last_ms = now_ms
            _seq = 0
        else:
            _seq += 1
            if _seq > 0x0FFF:
                _last_ms += 1
                _seq = 0
        ms = _last_ms
        seq = _seq

    rand_bytes = os.urandom(8)
    b = bytearray(16)
    b[0] = (ms >> 40) & 0xFF
    b[1] = (ms >> 32) & 0xFF
    b[2] = (ms >> 24) & 0xFF
    b[3] = (ms >> 16) & 0xFF
    b[4] = (ms >> 8) & 0xFF
    b[5] = ms & 0xFF
    b[6] = 0x70 | ((seq >> 8) & 0x0F)
    b[7] = seq & 0xFF
    b[8:16] = rand_bytes
    b[8] = (b[8] & 0x3F) | 0x80
    h = b.hex()
    return f"{h[0:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"


def uuidv7_like(prefix: str = "evt") -> str:
    if _custom_id_generator is not None:
        return _custom_id_generator(prefix)
    return uuidv7()
