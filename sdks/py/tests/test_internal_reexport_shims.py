"""Identity and compatibility tests for ``loza.internal`` re-export shims."""

from __future__ import annotations

import importlib

import loza.internal.jsonenc as internal_jsonenc
import loza.internal.jsonenc.encoder as internal_encoder
import loza.internal.jsonenc.number as internal_number
import loza.internal.jsonenc.string as internal_string
import loza.internal.pool as internal_pool_pkg
import loza.internal.pool.pool as internal_pool
import loza.internal.safe as internal_safe_pkg
import loza.jsonenc as public_jsonenc
import loza.jsonenc.encoder as public_encoder
import loza.jsonenc.number as public_number
import loza.jsonenc.string as public_string
import loza.pool as public_pool_pkg
import loza.pool.pool as public_pool
import loza.safe as public_safe_pkg


def test_internal_jsonenc_encoder_reexports_canonical_symbols() -> None:
    assert internal_encoder.__all__ == ["encode"]
    for name in ("encode", "_key_text", "_compare_keys", "_sorted_keys"):
        assert getattr(internal_encoder, name) is getattr(public_encoder, name)
    assert internal_jsonenc.encode is public_jsonenc.encode


def test_internal_jsonenc_number_reexports_canonical_symbols() -> None:
    assert internal_number.__all__ == ["safe_number", "clamp_int", "duration_ms"]
    for name in ("safe_number", "clamp_int", "duration_ms"):
        assert getattr(internal_number, name) is getattr(public_number, name)


def test_internal_jsonenc_string_reexports_canonical_symbols() -> None:
    assert internal_string.__all__ == [
        "CONTROL_CHARS",
        "quote",
        "scrub_control_chars",
        "truncate_utf8",
        "join_path",
    ]
    for name in ("CONTROL_CHARS", "quote", "scrub_control_chars", "truncate_utf8", "join_path"):
        assert getattr(internal_string, name) is getattr(public_string, name)


def test_internal_pool_reexports_canonical_symbols() -> None:
    assert internal_pool.__all__ == ["ObjectPool"]
    assert internal_pool.ObjectPool is public_pool.ObjectPool
    assert internal_pool_pkg.ObjectPool is public_pool_pkg.ObjectPool


def test_internal_safe_recover_reexports_canonical_symbols() -> None:
    internal_recover = importlib.import_module("loza.internal.safe.recover")
    public_recover = importlib.import_module("loza.safe.recover")
    assert internal_recover.__all__ == ["RecoveredPanic", "recover", "run_safely"]
    for name in ("RecoveredPanic", "recover", "run_safely"):
        assert getattr(internal_recover, name) is getattr(public_recover, name)
        assert getattr(internal_safe_pkg, name) is getattr(public_safe_pkg, name)
