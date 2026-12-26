"""Tests for the machine-readable spec contract (LOZA-DOCS-002)."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

SPEC_ROOT = Path(__file__).resolve().parents[1]

_spec = importlib.util.spec_from_file_location(
    "check_spec_contract", SPEC_ROOT / "scripts" / "check_spec_contract.py"
)
assert _spec is not None and _spec.loader is not None
checker = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(checker)


def _load_json(path: Path) -> object:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def test_all_schema_and_openapi_refs_resolve() -> None:
    assert checker.check_refs() == []


def test_readme_example_validates_against_canonical_schema() -> None:
    assert checker.check_readme_example() == []


def test_single_auth_mechanism_is_documented() -> None:
    assert checker.check_auth_docs() == []


def test_registry_metadata_matches_generated_artifacts() -> None:
    assert checker.check_registry_integrity() == []


def test_conformance_uses_published_strict_schema() -> None:
    assert checker.check_strict_schema_contract() == []


def test_published_strict_schema_enforces_strictness() -> None:
    """With jsonschema available, verify the published definition really works."""
    pytest.importorskip("jsonschema")
    from jsonschema import Draft202012Validator

    strict = _load_json(SPEC_ROOT / "schemas" / "json" / "event.strict.schema.json")
    assert isinstance(strict, dict)
    validator = Draft202012Validator(strict)

    alias = _load_json(SPEC_ROOT / "fixtures" / "invalid" / "strict_event_type_alias.json")
    loose_alias = _load_json(SPEC_ROOT / "fixtures" / "valid" / "loose_event_type_alias.json")
    minimal = _load_json(SPEC_ROOT / "fixtures" / "valid" / "minimal_event.json")
    http_success = _load_json(SPEC_ROOT / "fixtures" / "valid" / "http_success.json")
    assert list(validator.iter_errors(alias)), "strict schema must reject the legacy alias"
    assert list(validator.iter_errors(loose_alias)), "strict schema must reject the loose-only alias"
    assert not list(validator.iter_errors(minimal)), "strict schema must accept canonical events"
    assert not list(validator.iter_errors(http_success)), "strict schema must accept all canonical fields"


def _copy_schema_and_contract(tmp_path: Path) -> tuple[Path, Path]:
    """Create a minimal spec_root + repo_root fixture copy for drift tests."""
    repo_root = tmp_path / "repo"
    spec_root = repo_root / "spec"
    (spec_root / "schemas" / "json").mkdir(parents=True)
    (spec_root / "fixtures" / "config").mkdir(parents=True)
    (spec_root / "docs").mkdir(parents=True)
    (spec_root / "generated" / "contract").mkdir(parents=True)
    (spec_root / "generated" / "python").mkdir(parents=True)
    (spec_root / "generated" / "go" / "contract").mkdir(parents=True)
    (spec_root / "scripts").mkdir(parents=True)
    (spec_root / "conformance").mkdir(parents=True)
    (repo_root / "docs").mkdir(parents=True)
    (repo_root / "sdks" / "py" / "docs").mkdir(parents=True)
    (repo_root / "cortex" / "docs").mkdir(parents=True)

    for rel in (
        "schemas/json/event.schema.json",
        "fixtures/config/precedence.json",
        "generated/contract/loza-contract.json",
        "generated/python/loza_contract.py",
        "generated/go/contract/contract.go",
        "scripts/check_conformance.py",
        "conformance/runner.py",
        "docs/EVENT_MODEL.md",
        "docs/EVENT_STATE_MACHINE.md",
        "docs/SDK_CONFORMANCE_CONTRACT.md",
        "docs/SDK_CONFORMANCE_TEST_SUITE.md",
        "README.md",
        "MIGRATION_GUIDE.md",
        "compatibility.md",
    ):
        src = SPEC_ROOT / rel
        dst = spec_root / rel
        dst.write_bytes(src.read_bytes())

    for repo_rel in (
        "docs/architecture.md",
        "docs/configuration.md",
        "docs/DSN.md",
        "docs/authentication.md",
        "docs/ports.md",
        "sdks/py/docs/SDK.md",
        "cortex/docs/architecture.md",
    ):
        src = SPEC_ROOT.parent / repo_rel
        dst = repo_root / repo_rel
        dst.write_bytes(src.read_bytes())

    return spec_root, repo_root


def test_event_model_doc_matches_canonical_required_fields() -> None:
    assert checker.check_event_model_doc() == []


def test_event_model_doc_detects_missing_kind_and_required_fields(tmp_path: Path) -> None:
    spec_root, _ = _copy_schema_and_contract(tmp_path)
    doc = spec_root / "docs" / "EVENT_MODEL.md"
    doc.write_text(
        "# Event Model\n\n"
        "Canonical LOZA event fields:\n\n"
        "- `event_id`\n- `timestamp`\n- `schema_version`\n- `event_version`\n- `service`\n- `event`\n\n"
        "Strict validation requires:\n\n"
        "- `event_id`\n- `timestamp`\n- `service`\n- `event`\n",
        encoding="utf-8",
    )
    errors = checker.check_event_model_doc(spec_root=spec_root)
    assert any("kind" in e for e in errors)
    assert any("schema_version" in e for e in errors)


def test_sdk_conformance_enums_match_canonical_schema() -> None:
    assert checker.check_sdk_conformance_enums() == []


def test_sdk_conformance_enums_detects_invalid_and_missing_values(tmp_path: Path) -> None:
    spec_root, _ = _copy_schema_and_contract(tmp_path)
    doc = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    text = doc.read_text(encoding="utf-8")
    text = (
        text.replace(
            "- kind (event, http, job, queue, cli, cron, log, checkpoint, agent, ai)",
            "- kind (http, async, batch, cron, etc.)",
        )
        .replace(
            "- level (debug, info, notice, warn, error, fatal)",
            "- level (info, warn, error, debug, trace)",
        )
        .replace(
            "- outcome (success, error, partial, abandoned, retried, cancelled, timeout, skipped, rejected, quarantined, unknown)",
            "- outcome (success, error, partial, abandoned, retried, bogus)",
        )
    )
    doc.write_text(text, encoding="utf-8")
    errors = checker.check_sdk_conformance_enums(spec_root=spec_root)
    assert any("async" in e or "batch" in e for e in errors)
    assert any("trace" in e for e in errors)
    assert any("notice" in e or "fatal" in e for e in errors)
    assert any("outcome" in e and "cancelled" in e for e in errors)
    assert any("outcome" in e and "bogus" in e for e in errors)


def test_alias_contract_consistency_passes() -> None:
    assert checker.check_alias_contract_consistency() == []


def test_alias_contract_consistency_detects_service_mutation(tmp_path: Path) -> None:
    spec_root, _ = _copy_schema_and_contract(tmp_path)
    doc = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    text = doc.read_text(encoding="utf-8").replace(
        "- MUST create a new Logger preserving parent config, including `service`, and emit custom metadata key `loza.alias` with the alias name",
        "- MUST create a new Logger with identical config but different `service` field",
    )
    doc.write_text(text, encoding="utf-8")
    errors = checker.check_alias_contract_consistency(spec_root=spec_root)
    assert any("Section 12.3" in e and "service" in e for e in errors)
    assert any("loza.alias" in e for e in errors)


def test_lifecycle_state_alignment_passes() -> None:
    assert checker.check_lifecycle_state_alignment() == []


def test_lifecycle_state_alignment_detects_uppercase_and_duplicate_emit_error(tmp_path: Path) -> None:
    spec_root, _ = _copy_schema_and_contract(tmp_path)
    sm_doc = spec_root / "docs" / "EVENT_STATE_MACHINE.md"
    sm_doc.write_text(
        sm_doc.read_text(encoding="utf-8") + "\n- `Emit` after `emitted` MUST return `DuplicateEmitError`.\n",
        encoding="utf-8",
    )
    contract_doc = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    contract_doc.write_text(
        contract_doc.read_text(encoding="utf-8").replace("to `created`", "to STARTED"),
        encoding="utf-8",
    )
    errors = checker.check_lifecycle_state_alignment(spec_root=spec_root)
    assert any("DuplicateEmitError" in e for e in errors)
    assert any("STARTED" in e for e in errors)


def test_config_precedence_alignment_passes() -> None:
    assert checker.check_config_precedence_alignment() == []


def test_config_precedence_alignment_detects_inverted_order(tmp_path: Path) -> None:
    spec_root, repo_root = _copy_schema_and_contract(tmp_path)

    contract_doc = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    contract_doc.write_text(
        contract_doc.read_text(encoding="utf-8").replace(
            "1. Environment variables (`LOZA_*`)\n2. Explicit code / SDK Config struct fields",
            "1. Explicit code / SDK Config struct fields\n2. Environment variables (`LOZA_*`)",
        ),
        encoding="utf-8",
    )

    suite_doc = spec_root / "docs" / "SDK_CONFORMANCE_TEST_SUITE.md"
    suite_doc.write_text(
        suite_doc.read_text(encoding="utf-8")
        .replace(
            "env vars > code/struct > file > defaults",
            "code/struct > env vars > file > defaults",
        )
        .replace("LOZA_SERVICE_NAME=env-service", "LOZA_SERVICE=env-service"),
        encoding="utf-8",
    )

    arch_doc = repo_root / "docs" / "architecture.md"
    arch_doc.write_text(
        arch_doc.read_text(encoding="utf-8").replace(
            "Environment → Code → File",
            "Code → Environment → File",
        ),
        encoding="utf-8",
    )

    cfg_doc = repo_root / "docs" / "configuration.md"
    cfg_doc.write_text(
        cfg_doc.read_text(encoding="utf-8").replace(
            "1. Environment variables (`LOZA_*`)\n2. Code options",
            "1. Code options\n2. Environment variables (`LOZA_*`)",
        ),
        encoding="utf-8",
    )

    dsn_doc = repo_root / "docs" / "DSN.md"
    dsn_doc.write_text(
        dsn_doc.read_text(encoding="utf-8").replace(
            "1. Environment credential sources (`LOZA_API_KEY` and userinfo in `LOZA_DSN`).\n"
            "2. Explicit code API key or Basic credentials.",
            "1. Explicit code API key or Basic credentials.\n"
            "2. Environment credential sources (`LOZA_API_KEY` and userinfo in `LOZA_DSN`).",
        ),
        encoding="utf-8",
    )

    auth_doc = repo_root / "docs" / "authentication.md"
    auth_doc.write_text(
        auth_doc.read_text(encoding="utf-8").replace(
            "1. Environment credentials (`LOZA_API_KEY` and userinfo in `LOZA_DSN`).\n"
            "2. Explicit code API key or Basic credentials.",
            "1. Explicit code API key or Basic credentials.\n"
            "2. Environment credentials (`LOZA_API_KEY` and userinfo in `LOZA_DSN`).",
        ),
        encoding="utf-8",
    )

    ports_doc = repo_root / "docs" / "ports.md"
    ports_doc.write_text(
        ports_doc.read_text(encoding="utf-8").replace(
            "Credential precedence (highest to lowest) is: environment credentials (`LOZA_API_KEY` or userinfo in `LOZA_DSN`), "
            "then explicit code API key or Basic credentials, then credentials in an explicitly supplied code DSN.",
            "Credential precedence is: explicit code API key or Basic credentials, "
            "then credentials in an explicitly supplied code DSN, then environment credentials (`LOZA_API_KEY` or userinfo in `LOZA_DSN`).",
        ),
        encoding="utf-8",
    )

    py_doc = repo_root / "sdks" / "py" / "docs" / "SDK.md"
    py_doc.write_text(
        py_doc.read_text(encoding="utf-8").replace(
            "1. Environment variables (`LOZA_*`)\n2. Programmatic overrides (explicit code config)",
            "1. Programmatic overrides (explicit code config)\n2. Environment variables (`LOZA_*`)",
        ),
        encoding="utf-8",
    )

    errors = checker.check_config_precedence_alignment(spec_root=spec_root, repo_root=repo_root)
    assert any("SDK_CONFORMANCE_CONTRACT.md" in e for e in errors)
    assert any("SDK_CONFORMANCE_TEST_SUITE.md" in e and "inverted" in e for e in errors)
    assert any("LOZA_SERVICE" in e for e in errors)
    assert any("docs/architecture.md" in e for e in errors)
    assert any("docs/configuration.md" in e for e in errors)
    assert any("docs/DSN.md" in e for e in errors)
    assert any("docs/authentication.md" in e for e in errors)
    assert any("docs/ports.md" in e for e in errors)
    assert any("sdks/py/docs/SDK.md" in e for e in errors)


def test_readme_fences_and_contract_snippet_pass() -> None:
    assert checker.check_readme_fences_and_contract_snippet() == []


def test_readme_detects_unbalanced_fence_and_bad_contract_keys(tmp_path: Path) -> None:
    spec_root, _ = _copy_schema_and_contract(tmp_path)
    readme = spec_root / "README.md"
    text = readme.read_text(encoding="utf-8")
    text = text.replace(
        '### Validate an Event\n\n```bash\n',
        '### Validate an Event\n\n',
    ).replace(
        'contract["enums"]["levels"]',
        'contract["levels"]',
    )
    readme.write_text(text, encoding="utf-8")
    errors = checker.check_readme_fences_and_contract_snippet(spec_root=spec_root)
    assert any("fence" in e.lower() for e in errors)
    assert any("KeyError" in e for e in errors)


def test_migration_guide_passes() -> None:
    assert checker.check_migration_guide() == []


def test_migration_guide_detects_broken_paths_imports_and_links(tmp_path: Path) -> None:
    spec_root, _ = _copy_schema_and_contract(tmp_path)
    guide = spec_root / "MIGRATION_GUIDE.md"
    text = guide.read_text(encoding="utf-8")
    text = (
        text.replace("└── docs/", "└── shared/")
        .replace("from generated.python.loza_contract import CONTRACT", "from generated.contract import loza_contract")
        .replace('import "github.com/astraive/loza/spec/generated/go/contract"', 'import "generated/contract"')
        .replace("python scripts/check_conformance.py", "pytest tests/conformance.py")
        .replace("[LOZA docs](docs/)", "[LOZA docs](spec/docs/)")
    )
    guide.write_text(text, encoding="utf-8")
    errors = checker.check_migration_guide(spec_root=spec_root)
    assert any("shared/" in e for e in errors)
    assert any("generated.contract" in e for e in errors)
    assert any("tests/conformance.py" in e for e in errors)
    assert any("spec/docs/" in e for e in errors)

