"""Unit tests for scripts/validate_py_doc_snippets.py."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT_PATH = REPO_ROOT / "scripts" / "validate_py_doc_snippets.py"

_SPEC = importlib.util.spec_from_file_location("validate_py_doc_snippets", SCRIPT_PATH)
assert _SPEC is not None and _SPEC.loader is not None
validator = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = validator
_SPEC.loader.exec_module(validator)


def test_repo_docs_pass() -> None:
    assert validator.main(["--root", str(REPO_ROOT)]) == 0


@pytest.mark.parametrize(
    ("snippet", "expected_error"),
    [
        (
            "import loza\nloza.FieldNamingConfig(expand_dot_keys=True)\n",
            "TypeError",
        ),
        (
            'import loza\nloza.production("svc").with_security(loza.SecurityConfig())\n',
            "AttributeError",
        ),
        (
            "from loza.integrations.otel import LozaSpanExporter\n",
            "ImportError",
        ),
        (
            (
                "from loza.testkit.helpers import Capture, AssertEvent\n"
                "events = Capture(lambda logger: some_function(logger))\n"
                'AssertEvent(events[0], **{"attrs.user.id": "u_123"})\n'
            ),
            "AssertionError",
        ),
        (
            "def broken(:\n    pass\n",
            "SyntaxError",
        ),
    ],
)
def test_broken_snippet_exits_nonzero(
    tmp_path: Path, snippet: str, expected_error: str
) -> None:
    doc = tmp_path / "broken.md"
    doc.write_text(f"# Test\n\n```python\n{snippet}```\n", encoding="utf-8")

    errors, executed, skipped = validator.validate_docs(REPO_ROOT, files=[doc])
    assert executed == 0
    assert skipped == 0
    assert len(errors) == 1
    assert expected_error in errors[0]


def test_skip_directive_requires_reason_and_checks_syntax(tmp_path: Path) -> None:
    no_reason = tmp_path / "no_reason.md"
    no_reason.write_text(
        "# Test\n\n<!-- loza-doc: skip -->\n```python\nx = 1\n```\n",
        encoding="utf-8",
    )
    errors, _, _ = validator.validate_docs(REPO_ROOT, files=[no_reason])
    assert len(errors) == 1
    assert "reason" in errors[0]

    bad_syntax = tmp_path / "bad_syntax.md"
    bad_syntax.write_text(
        '# Test\n\n<!-- loza-doc: skip reason="optional framework" -->\n```python\ndef oops(:\n```\n',
        encoding="utf-8",
    )
    errors, _, skipped = validator.validate_docs(REPO_ROOT, files=[bad_syntax])
    assert skipped == 0
    assert len(errors) == 1
    assert "SyntaxError" in errors[0]

    good_skip = tmp_path / "good_skip.md"
    good_skip.write_text(
        '# Test\n\n<!-- loza-doc: skip reason="optional framework" -->\n```python\nimport nonexistent_lib\n```\n',
        encoding="utf-8",
    )
    errors, executed, skipped = validator.validate_docs(REPO_ROOT, files=[good_skip])
    assert errors == []
    assert executed == 0
    assert skipped == 1
