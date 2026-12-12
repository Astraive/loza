"""Shared redaction contract conformance tests for the Python SDK."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

import loza
from loza.core.config import Config, SecurityConfig
from loza.core.event import Attr, Params
from loza.core.logger import Logger
from loza.sinks import MemorySink

FIXTURE_PATH = (
    Path(__file__).resolve().parents[3]
    / "spec"
    / "fixtures"
    / "redaction"
    / "redaction-contract.json"
)


def _load_fixture() -> dict:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def test_key_matching_conformance() -> None:
    fixture = _load_fixture()
    r = loza.DefaultRedactor()
    for key in fixture["key_matching"]["default_redactor_positive"]:
        out = r({key: "sensitive"})
        assert out[key] == fixture["redacted_value"], f"expected positive key {key!r} redacted"
    for key in fixture["key_matching"]["default_redactor_negative"]:
        out = r({key: "safe"})
        assert out[key] == "safe", f"expected negative key {key!r} preserved"

    for tc in fixture["key_matching"]["custom_key_cases"]:
        cr = loza.RedactKeys(*tc["wanted"])
        for key in tc["match"]:
            assert cr({key: "v"})[key] == fixture["redacted_value"], f"expected {key!r} to match {tc['wanted']}"
        for key in tc["no_match"]:
            assert cr({key: "v"})[key] == "v", f"expected {key!r} NOT to match {tc['wanted']}"


def test_key_patterns_conformance() -> None:
    fixture = _load_fixture()
    kp = fixture["key_patterns"]
    r = loza.RedactKeyPatterns(*kp["patterns"])
    assert r(kp["input"]) == kp["expected"]
    for invalid in kp["invalid_patterns"]:
        with pytest.raises(re.error):
            loza.RedactKeyPatterns(invalid)


def test_value_patterns_conformance() -> None:
    fixture = _load_fixture()
    vp = fixture["value_patterns"]
    r = loza.RedactValuePatterns(*vp["patterns"])
    assert r(vp["input"]) == vp["expected"]
    # Deprecated RedactPatterns preserves value-matching behavior in Python.
    assert loza.RedactPatterns(*vp["patterns"])(vp["input"]) == vp["expected"]
    for invalid in vp["invalid_patterns"]:
        with pytest.raises(re.error):
            loza.RedactValuePatterns(invalid)


def test_hashing_conformance(monkeypatch: pytest.MonkeyPatch) -> None:
    fixture = _load_fixture()
    h = fixture["hashing"]
    monkeypatch.setenv(h["env_var"], h["secret"])
    out = loza.HashKeys(h["key"])({h["key"]: h["value"]})
    assert out[h["key"]] == h["expected_hmac_sha256"]
    assert out[h["key"]] != h["bare_sha256"]
    assert len(out[h["key"]]) == 64


def test_security_opt_out_flags() -> None:
    for security in (
        SecurityConfig(redact_by_default=True, allow_pii=True),
        SecurityConfig(redact_by_default=False, allow_pii=False),
    ):
        sink = MemorySink()
        cfg = Config.test("svc")
        cfg.sinks = [sink]
        cfg.security = security
        cfg.redactor = None
        logger = Logger(cfg)
        ctx = logger.start_event(Params(event="opt.out", kind="event"))
        logger.append(ctx, Attr("password", "cleartext"))
        logger.finish(ctx, "success")
        raw = logger.emit(ctx)
        payload = json.loads(raw)
        assert payload["attrs"]["password"] == "cleartext"
