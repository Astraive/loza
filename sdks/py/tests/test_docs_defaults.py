"""Verify Python SDK markdown docs stay synchronized with SDK defaults."""

from __future__ import annotations

import re
from pathlib import Path

from loza.core.config import Config, SecurityConfig

SDK_ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = SDK_ROOT / "docs"


def test_security_md_matches_security_config_defaults() -> None:
    text = (DOCS_DIR / "SECURITY.md").read_text(encoding="utf-8")
    defaults = SecurityConfig()

    # Verify documented limits match SecurityConfig() defaults.
    event_kb = defaults.max_event_bytes // 1024
    assert re.search(
        rf"max_event_bytes.*?\b({defaults.max_event_bytes}|{event_kb}\s*KB)\b",
        text,
        re.IGNORECASE,
    ), f"SECURITY.md does not document max_event_bytes={defaults.max_event_bytes} ({event_kb} KB)"

    assert re.search(
        rf"max_attr_count.*?\b{defaults.max_attr_count}\b",
        text,
        re.IGNORECASE,
    ), f"SECURITY.md does not document max_attr_count={defaults.max_attr_count}"

    assert re.search(
        rf"max_field_bytes.*?\b{defaults.max_field_bytes}\b",
        text,
        re.IGNORECASE,
    ), f"SECURITY.md does not document max_field_bytes={defaults.max_field_bytes}"

    # Ensure SECURITY.md does not contradict itself about email_hash()/ip_hash().
    assert "remain unkeyed SHA-256" not in text
    assert "LOZA_PII_HASH_SECRET" in text


def test_testing_md_matches_config_test_preset() -> None:
    text = (DOCS_DIR / "TESTING.md").read_text(encoding="utf-8")
    preset = Config.test("my-test")

    assert preset.sinks == []
    assert preset.sampler is None
    assert preset.redactor is None

    section_match = re.search(r"### Test Config Preset.*?(?=\n## |\Z)", text, re.DOTALL)
    assert section_match is not None, "TESTING.md is missing '### Test Config Preset' section"
    section = section_match.group(0)

    assert "sinks=[]" in section
    assert "sampler=None" in section
    assert "redactor=None" in section
    assert ".with_sink" in section or "TestLogger" in section
    assert "SampleAll" not in section
    assert "NoopRedactor" not in section
