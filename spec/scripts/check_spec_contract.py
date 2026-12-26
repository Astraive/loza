#!/usr/bin/env python3
"""Validate the machine-readable spec contract.

Checks (stdlib only, safe to run offline in CI):

* every local JSON Schema / OpenAPI ``$ref`` resolves to an existing file
* the README example event validates against the canonical event schema
* a single auth mechanism (``Authorization: Bearer``) is documented
* the published registry manifest matches the artifact it describes
* conformance uses the published strict schema instead of a synthesized copy
* ``EVENT_MODEL.md`` documents ``kind`` and all canonical required fields
* ``SDK_CONFORMANCE_CONTRACT.md`` documents canonical ``kind``, ``level``, and ``outcome`` enums
* ``SDK_CONFORMANCE_CONTRACT.md`` Section 12.3 ``Alias()`` semantics match Section 0
* lifecycle state names and post-emit rules align across spec docs and schema
* configuration precedence aligns across spec, ecosystem, and SDK docs against ``spec/fixtures/config/precedence.json``
* ``spec/README.md`` has balanced code fences and a runnable contract snippet
* ``spec/MIGRATION_GUIDE.md`` paths, imports, commands, and relative links resolve

The frozen ``releases/`` tree is intentionally excluded: those snapshots are
immutable and are not part of the active contract. The active contract is
documented in ``spec/README.md`` and the legacy trees are marked deprecated
there and in ``v1/README.md``.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8")  # type: ignore[union-attr]


SPEC_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = SPEC_ROOT.parent
CANONICAL_SCHEMA_DIR = SPEC_ROOT / "schemas" / "json"
ARCHIVE_DIR = SPEC_ROOT / "releases"
OPENAPI_FILES = (
    SPEC_ROOT / "openapi" / "collector.openapi.yaml",
)
AUTH_DOCS = (
    SPEC_ROOT / "auth" / "spec.md",
    SPEC_ROOT / "docs" / "SDK_CONFORMANCE_CONTRACT.md",
)

_MISSING = object()
_YAML_REF = re.compile(r"\$ref:\s*['\"]?([^\s'\"]+)")


def _load_json(path: Path) -> Any:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _is_remote(ref: str) -> bool:
    return ref.startswith(("http://", "https://", "urn:"))


def _is_archived(path: Path) -> bool:
    """Frozen release snapshots are immutable and not subject to active checks."""
    return path.is_relative_to(ARCHIVE_DIR)


def _resolve_pointer(document: Any, pointer: str) -> Any:
    if pointer in ("", "#"):
        return document
    current = document
    for raw_token in pointer.lstrip("#").split("/"):
        if raw_token == "":
            continue
        token = raw_token.replace("~1", "/").replace("~0", "~")
        if isinstance(current, dict) and token in current:
            current = current[token]
        elif isinstance(current, list) and token.isdigit() and int(token) < len(current):
            current = current[int(token)]
        else:
            return _MISSING
    return current


def _walk_refs(value: Any) -> Any:
    if isinstance(value, dict):
        for key, item in value.items():
            if key == "$ref" and isinstance(item, str):
                yield item
            else:
                yield from _walk_refs(item)
    elif isinstance(value, list):
        for item in value:
            yield from _walk_refs(item)


def check_refs() -> list[str]:
    """Every local $ref in JSON schemas and OpenAPI YAML must resolve."""
    errors: list[str] = []

    for path in sorted(SPEC_ROOT.rglob("*.json")):
        if _is_archived(path):
            continue
        try:
            document = _load_json(path)
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"invalid JSON {path.relative_to(SPEC_ROOT)}: {exc}")
            continue
        for ref in _walk_refs(document):
            if _is_remote(ref):
                continue
            if ref.startswith("#"):
                if _resolve_pointer(document, ref) is _MISSING:
                    errors.append(f"unresolved internal $ref {ref} in {path.relative_to(SPEC_ROOT)}")
                continue
            target = (path.parent / ref.split("#", 1)[0]).resolve()
            if not target.exists():
                errors.append(f"unresolved $ref {ref} in {path.relative_to(SPEC_ROOT)}")

    for path in sorted(SPEC_ROOT.rglob("*.yaml")) + sorted(SPEC_ROOT.rglob("*.yml")):
        if _is_archived(path):
            continue
        text = path.read_text(encoding="utf-8")
        for ref in _YAML_REF.findall(text):
            if _is_remote(ref) or ref.startswith("#"):
                continue
            target = (path.parent / ref.split("#", 1)[0]).resolve()
            if not target.exists():
                errors.append(f"unresolved $ref {ref} in {path.relative_to(SPEC_ROOT)}")

    return errors


def check_readme_example() -> list[str]:
    """The README example event must satisfy the canonical schema's constraints."""
    errors: list[str] = []
    readme = (SPEC_ROOT / "README.md").read_text(encoding="utf-8")
    marker = "### Example Event"
    if marker not in readme:
        return ["README.md is missing the '### Example Event' section"]
    section = readme.split(marker, 1)[1]
    match = re.search(r"```json\s*(\{.*?\})\s*```", section, re.DOTALL)
    if not match:
        return ["README.md example event is not a JSON code block"]
    try:
        example = json.loads(match.group(1))
    except json.JSONDecodeError as exc:
        return [f"README.md example event is invalid JSON: {exc}"]

    schema = _load_json(CANONICAL_SCHEMA_DIR / "event.schema.json")
    for field in schema.get("required", []):
        if field not in example:
            errors.append(f"README example missing required field {field!r}")

    properties = schema.get("properties", {})
    for field, value in example.items():
        constraint = properties.get(field, {})
        if "enum" in constraint and value not in constraint["enum"]:
            errors.append(f"README example field {field!r} has value outside its enum: {value!r}")
    if "event_type" in example:
        errors.append("README example uses legacy 'event_type' alias; use 'event'")
    return errors


def check_auth_docs() -> list[str]:
    """One auth mechanism: Authorization: Bearer, with a declared scheme."""
    errors: list[str] = []
    for path in OPENAPI_FILES:
        text = path.read_text(encoding="utf-8")
        if "X-LOZA-API-Key" in text and "not part of this contract" not in text and "not used by this contract" not in text:
            errors.append(f"{path.relative_to(SPEC_ROOT)} still documents X-LOZA-API-Key as a header")
        if "bearerAuth" not in text or "scheme: bearer" not in text:
            errors.append(f"{path.relative_to(SPEC_ROOT)} is missing the bearerAuth security scheme")
        if "Authorization: Bearer" not in text:
            errors.append(f"{path.relative_to(SPEC_ROOT)} does not document Authorization: Bearer")
    for path in AUTH_DOCS:
        text = path.read_text(encoding="utf-8")
        if "Authorization: Bearer" not in text:
            errors.append(f"{path.relative_to(SPEC_ROOT)} does not document Authorization: Bearer")
        if re.search(r"\blx\b", text):
            errors.append(f"{path.relative_to(SPEC_ROOT)} still uses the 'lx' prefix typo")
    return errors


def check_registry_integrity() -> list[str]:
    """Registry metadata must match the artifact and the generated contract."""
    errors: list[str] = []
    registry_dir = SPEC_ROOT / "generated" / "registry"
    manifest = _load_json(registry_dir / "manifest.json")
    artifact = (registry_dir / str(manifest["artifact"])).resolve()
    if not artifact.exists():
        return [f"registry artifact missing: {artifact}"]

    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    if manifest.get("sha256") != digest:
        errors.append(f"registry manifest sha256 mismatch: {manifest.get('sha256')} != {digest}")
    size = artifact.stat().st_size
    if manifest.get("size") != size:
        errors.append(f"registry manifest size mismatch: {manifest.get('size')} != {size}")

    generated = (SPEC_ROOT / "generated" / "contract" / "loza-contract.json").resolve()
    if generated.exists() and artifact.read_bytes() != generated.read_bytes():
        errors.append(f"registry artifact is stale: {artifact} != {generated}")

    contract = _load_json(generated)
    for name, rel_path in contract.get("schemas", {}).items():
        if not (REPO_ROOT / rel_path).exists():
            errors.append(f"contract schema path {name!r} does not exist: {rel_path}")
    return errors


def check_strict_schema_contract() -> list[str]:
    """Conformance must use the published strict schema definition."""
    errors: list[str] = []
    strict_schema = _load_json(CANONICAL_SCHEMA_DIR / "event.strict.schema.json")
    event_schema = _load_json(CANONICAL_SCHEMA_DIR / "event.schema.json")
    # Self-contained definition: re-declare the base schema with a closed root.
    # An allOf + sibling unevaluatedProperties definition is not portable
    # (jsonschema 4.26 does not propagate $ref properties annotations across
    # allOf branches, so every valid event is rejected).
    if strict_schema.get("additionalProperties") is not False:
        errors.append("published strict schema must set root additionalProperties: false")
    if strict_schema.get("properties") != event_schema.get("properties"):
        errors.append("published strict schema properties drifted from the canonical event schema")
    if strict_schema.get("required") != event_schema.get("required"):
        errors.append("published strict schema required fields drifted from the canonical event schema")
    if "$ref" in strict_schema or "allOf" in strict_schema:
        errors.append("published strict schema must be self-contained, not an allOf/$ref wrapper")

    manifest = _load_json(SPEC_ROOT / "conformance" / "manifest.json")
    expected = "../schemas/json/event.strict.schema.json"
    if manifest.get("strict_schema") != expected:
        errors.append(f"conformance manifest strict_schema must be {expected!r}")

    checker = (SPEC_ROOT / "scripts" / "check_conformance.py").read_text(encoding="utf-8")
    if 'schema_override=strict_event_schema' in checker or 'strict_event_schema["additionalProperties"]' in checker:
        errors.append("check_conformance.py still synthesizes a second strict schema")
    if "_build_validator(strict_schema" not in checker:
        errors.append("check_conformance.py must build its strict validator from the published schema")
    return errors


def _extract_section(text: str, heading: str, next_heading_pattern: str) -> str | None:
    """Return the markdown text from ``heading`` up to ``next_heading_pattern``."""
    idx = text.find(heading)
    if idx == -1:
        return None
    rest = text[idx + len(heading) :]
    match = re.search(next_heading_pattern, rest, re.MULTILINE)
    return rest[: match.start()] if match else rest


def _extract_bullet_fields(text: str, marker: str) -> list[str] | None:
    """Extract backtick-quoted bullet items immediately following ``marker``."""
    idx = text.find(marker)
    if idx == -1:
        return None
    fields: list[str] = []
    started = False
    for line in text[idx + len(marker) :].splitlines():
        stripped = line.strip()
        if not stripped:
            if started:
                break
            continue
        match = re.match(r"^-\s+`([^`]+)`", stripped)
        if match:
            started = True
            fields.append(match.group(1))
        elif started:
            break
    return fields


def check_event_model_doc(spec_root: Path | None = None) -> list[str]:
    """EVENT_MODEL.md must include kind and all canonical required fields."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    errors: list[str] = []
    schema_path = spec_root / "schemas" / "json" / "event.schema.json"
    doc_path = spec_root / "docs" / "EVENT_MODEL.md"
    if not doc_path.exists():
        return [f"missing {doc_path}"]

    schema = _load_json(schema_path)
    canonical_required = set(schema.get("required", []))
    text = doc_path.read_text(encoding="utf-8")

    canonical_fields = _extract_bullet_fields(text, "Canonical LOZA event fields:")
    if canonical_fields is None:
        errors.append("docs/EVENT_MODEL.md is missing 'Canonical LOZA event fields:' section")
    else:
        canonical_set = set(canonical_fields)
        missing_in_list = sorted(canonical_required - canonical_set)
        if missing_in_list:
            errors.append(
                f"docs/EVENT_MODEL.md canonical field list is missing required field(s): {missing_in_list}"
            )

    strict_fields = _extract_bullet_fields(text, "Strict validation requires:")
    if strict_fields is None:
        errors.append("docs/EVENT_MODEL.md is missing 'Strict validation requires:' section")
    else:
        strict_set = set(strict_fields)
        missing_strict = sorted(canonical_required - strict_set)
        extra_strict = sorted(strict_set - canonical_required)
        if missing_strict:
            errors.append(
                f"docs/EVENT_MODEL.md strict required list is missing field(s): {missing_strict}"
            )
        if extra_strict:
            errors.append(
                f"docs/EVENT_MODEL.md strict required list has non-required field(s): {extra_strict}"
            )
    return errors


def check_sdk_conformance_enums(spec_root: Path | None = None) -> list[str]:
    """SDK_CONFORMANCE_CONTRACT.md must list only canonical kind, level, and outcome enums."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    errors: list[str] = []
    schema = _load_json(spec_root / "schemas" / "json" / "event.schema.json")
    doc_path = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    if not doc_path.exists():
        return [f"missing {doc_path}"]

    text = doc_path.read_text(encoding="utf-8")
    section = _extract_section(text, "### 2.1 Reserved Top-Level Fields", r"^###\s+2\.2\b|^---$")
    if section is None:
        return ["docs/SDK_CONFORMANCE_CONTRACT.md is missing '### 2.1 Reserved Top-Level Fields'"]

    properties = schema.get("properties", {})
    for field_name in ("kind", "level", "outcome"):
        canonical = set(properties.get(field_name, {}).get("enum", []))
        match = re.search(rf"^-\s+`?{field_name}`?\s*\(([^)]+)\)", section, re.MULTILINE)
        if not match:
            errors.append(
                f"docs/SDK_CONFORMANCE_CONTRACT.md is missing canonical '{field_name}' enum list"
            )
            continue
        documented = {
            item.strip().strip("`")
            for item in match.group(1).split(",")
            if item.strip()
        }
        missing = sorted(canonical - documented)
        invalid = sorted(documented - canonical)
        if missing:
            errors.append(
                f"docs/SDK_CONFORMANCE_CONTRACT.md '{field_name}' enum is missing canonical value(s): {missing}"
            )
        if invalid:
            errors.append(
                f"docs/SDK_CONFORMANCE_CONTRACT.md '{field_name}' enum contains non-canonical value(s): {invalid}"
            )
    return errors


_UPPERCASE_LEGACY_STATES = re.compile(
    r"\b(INIT|STARTED|FINISHED|EMITTED|INVALID|DROPPED|EMIT_FAILED|SPOOLED|DLQ_WRITTEN)\b"
)


def check_lifecycle_state_alignment(spec_root: Path | None = None) -> list[str]:
    """Lifecycle docs must use lowercase event_state enums and match SDK post-emit semantics."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    errors: list[str] = []
    schema = _load_json(spec_root / "schemas" / "json" / "event.schema.json")
    canonical_states = set(schema.get("properties", {}).get("event_state", {}).get("enum", []))
    core_states = ("created", "active", "finished", "emitting", "emitted")

    for state in core_states:
        if state not in canonical_states:
            errors.append(f"event.schema.json event_state enum missing core state {state!r}")

    state_machine_path = spec_root / "docs" / "EVENT_STATE_MACHINE.md"
    contract_path = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    suite_path = spec_root / "docs" / "SDK_CONFORMANCE_TEST_SUITE.md"

    targets: list[tuple[str, str | None]] = []
    if state_machine_path.exists():
        sm_text = state_machine_path.read_text(encoding="utf-8")
        targets.append(("docs/EVENT_STATE_MACHINE.md", sm_text))
        if "DuplicateEmitError" in sm_text:
            errors.append(
                "docs/EVENT_STATE_MACHINE.md still mandates DuplicateEmitError (SDKs treat post-emit Emit as idempotent)"
            )
        if "idempotent" not in sm_text.lower():
            errors.append(
                "docs/EVENT_STATE_MACHINE.md must document idempotent post-emit Emit behavior"
            )
    else:
        errors.append("missing docs/EVENT_STATE_MACHINE.md")

    if contract_path.exists():
        c_text = contract_path.read_text(encoding="utf-8")
        c_sec = _extract_section(c_text, "## 1. Event Lifecycle", r"^##\s+2\.")
        if c_sec is None:
            errors.append("docs/SDK_CONFORMANCE_CONTRACT.md is missing '## 1. Event Lifecycle'")
        else:
            targets.append(("docs/SDK_CONFORMANCE_CONTRACT.md (Section 1)", c_sec))
    else:
        errors.append("missing docs/SDK_CONFORMANCE_CONTRACT.md")

    if suite_path.exists():
        s_text = suite_path.read_text(encoding="utf-8")
        s_sec = _extract_section(s_text, "## 1. State Machine Tests", r"^##\s+2\.")
        if s_sec is None:
            errors.append("docs/SDK_CONFORMANCE_TEST_SUITE.md is missing '## 1. State Machine Tests'")
        else:
            targets.append(("docs/SDK_CONFORMANCE_TEST_SUITE.md (Section 1)", s_sec))
    else:
        errors.append("missing docs/SDK_CONFORMANCE_TEST_SUITE.md")

    for label, section in targets:
        if section is None:
            continue
        legacy = sorted(set(_UPPERCASE_LEGACY_STATES.findall(section)))
        if legacy:
            errors.append(f"{label} uses deprecated uppercase lifecycle state(s): {legacy}")
        missing_states = [s for s in core_states if not re.search(rf"\b{s}\b", section)]
        if missing_states:
            errors.append(f"{label} is missing canonical lowercase state(s): {missing_states}")
    return errors


def check_alias_contract_consistency(spec_root: Path | None = None) -> list[str]:
    """SDK_CONFORMANCE_CONTRACT.md Section 12.3 must match Section 0 Alias() semantics."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    errors: list[str] = []
    doc_path = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    if not doc_path.exists():
        return [f"missing {doc_path}"]

    text = doc_path.read_text(encoding="utf-8")
    section = _extract_section(text, "### 12.3 `Alias()` Method", r"^---$|^##\s+")
    if section is None:
        return ["docs/SDK_CONFORMANCE_CONTRACT.md is missing '### 12.3 `Alias()` Method'"]

    low = section.lower()
    forbidden_patterns = (
        r"\bdifferent\s+`?service`?",
        r"\bchanges?\s+`?service`?",
        r"\boverrides?\s+`?service`?",
        r"\bmutates?\s+`?service`?",
        r"\breplaces?\s+`?service`?",
    )
    for pattern in forbidden_patterns:
        if re.search(pattern, low):
            errors.append(
                "docs/SDK_CONFORMANCE_CONTRACT.md Section 12.3 must not claim Alias() changes 'service' "
                "(Section 0 requires preserving parent 'service' and emitting 'loza.alias')"
            )
            break
    if "loza.alias" not in section:
        errors.append(
            "docs/SDK_CONFORMANCE_CONTRACT.md Section 12.3 must document emitting 'loza.alias'"
        )
    if not re.search(r"\bpreserv(?:e|es|ing)\b.*`?service`?", low):
        errors.append(
            "docs/SDK_CONFORMANCE_CONTRACT.md Section 12.3 must state that Alias() preserves parent 'service'"
        )
    return errors


def _parse_numbered_list(section: str) -> dict[int, str]:
    """Return a mapping of numbered markdown list items (1-indexed) to lowercase descriptions."""
    items = re.findall(r"^\s*(\d+)\.\s+(.+)$", section, re.MULTILINE)
    return {int(num): desc.lower() for num, desc in items}


def check_config_precedence_alignment(
    spec_root: Path | None = None, repo_root: Path | None = None
) -> list[str]:
    """Config precedence docs must match spec/fixtures/config/precedence.json (Env > Code > File > Defaults)."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    repo_root = REPO_ROOT if repo_root is None else repo_root
    errors: list[str] = []

    fixture_path = spec_root / "fixtures" / "config" / "precedence.json"
    if not fixture_path.exists():
        return [f"missing canonical precedence fixture: {fixture_path}"]
    try:
        fixture = _load_json(fixture_path)
    except (OSError, json.JSONDecodeError) as exc:
        return [f"invalid precedence fixture {fixture_path}: {exc}"]

    cases = fixture.get("cases", []) if isinstance(fixture, dict) else []
    env_case = next(
        (case for case in cases if isinstance(case, dict) and case.get("id") == "env_overrides_code_and_file"),
        None,
    )
    if env_case is None:
        return ["fixtures/config/precedence.json is missing 'env_overrides_code_and_file' case"]

    expected_service = env_case.get("expected", {}).get("service")
    env_service = env_case.get("env", {}).get("LOZA_SERVICE_NAME")
    code_service = env_case.get("code_config", {}).get("service")
    file_service = env_case.get("file_config", {}).get("service_name")
    if not env_service or expected_service != env_service or env_service in (code_service, file_service):
        return [
            "fixtures/config/precedence.json 'env_overrides_code_and_file' does not establish "
            "LOZA_SERVICE_NAME env > code > file precedence"
        ]

    # 1. spec/docs/SDK_CONFORMANCE_CONTRACT.md
    contract_path = spec_root / "docs" / "SDK_CONFORMANCE_CONTRACT.md"
    if not contract_path.exists():
        errors.append("missing docs/SDK_CONFORMANCE_CONTRACT.md")
    else:
        text = contract_path.read_text(encoding="utf-8")
        sec = _extract_section(text, "### 7.1 Priority Order", r"^###\s+7\.2\b|^---$")
        if sec is None:
            errors.append("docs/SDK_CONFORMANCE_CONTRACT.md is missing '### 7.1 Priority Order'")
        else:
            ranked = _parse_numbered_list(sec)
            first = ranked.get(1, "")
            second = ranked.get(2, "")
            third = ranked.get(3, "")
            fourth = ranked.get(4, "")
            if ("env" not in first and "loza_" not in first) or "code" in first or "struct" in first:
                errors.append(
                    f"docs/SDK_CONFORMANCE_CONTRACT.md Priority #1 must be environment variables (found: {first!r})"
                )
            if ("code" not in second and "struct" not in second) or "env" in second or "loza_" in second:
                errors.append(
                    f"docs/SDK_CONFORMANCE_CONTRACT.md Priority #2 must be explicit code/struct config (found: {second!r})"
                )
            if "file" not in third and "loza.yaml" not in third:
                errors.append(
                    f"docs/SDK_CONFORMANCE_CONTRACT.md Priority #3 must be configuration file (found: {third!r})"
                )
            if "default" not in fourth:
                errors.append(
                    f"docs/SDK_CONFORMANCE_CONTRACT.md Priority #4 must be built-in defaults (found: {fourth!r})"
                )
            if "loadconfig()" in sec.lower():
                errors.append(
                    "docs/SDK_CONFORMANCE_CONTRACT.md Section 7.1 still contains obsolete sdks/js loadConfig() note"
                )

    # 2. spec/docs/SDK_CONFORMANCE_TEST_SUITE.md
    suite_path = spec_root / "docs" / "SDK_CONFORMANCE_TEST_SUITE.md"
    if not suite_path.exists():
        errors.append("missing docs/SDK_CONFORMANCE_TEST_SUITE.md")
    else:
        text = suite_path.read_text(encoding="utf-8")
        sec = _extract_section(text, "## 7. Configuration Precedence Tests", r"^##\s+8\.")
        if sec is None:
            errors.append(
                "docs/SDK_CONFORMANCE_TEST_SUITE.md is missing '## 7. Configuration Precedence Tests'"
            )
        else:
            low = sec.lower()
            if "code/struct > env" in low or "code > env" in low or "struct > env" in low:
                errors.append(
                    "docs/SDK_CONFORMANCE_TEST_SUITE.md still documents inverted Code/Struct > Env precedence"
                )
            if "env vars > code/struct" not in low and "env > code/struct" not in low and "env > code" not in low:
                errors.append(
                    "docs/SDK_CONFORMANCE_TEST_SUITE.md must document Env > Code/Struct precedence"
                )
            if re.search(r"\bLOZA_SERVICE\b", sec):
                errors.append(
                    "docs/SDK_CONFORMANCE_TEST_SUITE.md Section 7 uses legacy LOZA_SERVICE; use canonical LOZA_SERVICE_NAME"
                )
            if "LOZA_SERVICE_NAME" not in sec:
                errors.append(
                    "docs/SDK_CONFORMANCE_TEST_SUITE.md Section 7 must use canonical LOZA_SERVICE_NAME"
                )
            if "loadconfig()" in low:
                errors.append(
                    "docs/SDK_CONFORMANCE_TEST_SUITE.md Section 7 still contains obsolete sdks/js loadConfig() note"
                )

    # 3. docs/architecture.md
    arch_path = repo_root / "docs" / "architecture.md"
    if not arch_path.exists():
        errors.append("missing docs/architecture.md")
    else:
        arch_text = arch_path.read_text(encoding="utf-8")
        for inverted in (
            "Code → Environment → File",
            "Code -> Environment -> File",
            "Environment → File → Code",
            "Environment -> File -> Code",
        ):
            if inverted in arch_text:
                errors.append(
                    f"docs/architecture.md still documents inverted '{inverted}' precedence"
                )
        if "Environment → Code → File" not in arch_text and "Environment -> Code -> File" not in arch_text:
            errors.append(
                "docs/architecture.md must document Environment → Code → File precedence"
            )
        if "loadConfig()" in arch_text and "Config Hierarchy" in arch_text:
            for line in arch_text.splitlines():
                if "Config Hierarchy" in line and "loadConfig()" in line:
                    errors.append(
                        "docs/architecture.md Config Hierarchy still contains obsolete sdks/js loadConfig() note"
                    )

    # 4. docs/configuration.md
    config_doc_path = repo_root / "docs" / "configuration.md"
    if not config_doc_path.exists():
        errors.append("missing docs/configuration.md")
    else:
        cfg_text = config_doc_path.read_text(encoding="utf-8")
        cfg_sec = _extract_section(cfg_text, "Configuration precedence:", r"^###\s+|^##\s+")
        if cfg_sec is None:
            errors.append("docs/configuration.md is missing 'Configuration precedence:' section")
        else:
            ranked = _parse_numbered_list(cfg_sec)
            first = ranked.get(1, "")
            second = ranked.get(2, "")
            third = ranked.get(3, "")
            fourth = ranked.get(4, "")
            if ("env" not in first and "loza_" not in first) or "code" in first:
                errors.append(
                    f"docs/configuration.md Priority #1 must be environment variables (found: {first!r})"
                )
            if "code" not in second or "env" in second or "loza_" in second:
                errors.append(
                    f"docs/configuration.md Priority #2 must be code options (found: {second!r})"
                )
            if "file" not in third and "loza.yaml" not in third:
                errors.append(
                    f"docs/configuration.md Priority #3 must be config file (found: {third!r})"
                )
            if "default" not in fourth:
                errors.append(
                    f"docs/configuration.md Priority #4 must be defaults (found: {fourth!r})"
                )

    # 5. docs/DSN.md and 6. docs/authentication.md
    for rel_doc in ("docs/DSN.md", "docs/authentication.md"):
        cred_path = repo_root / rel_doc
        if not cred_path.exists():
            errors.append(f"missing {rel_doc}")
            continue
        cred_text = cred_path.read_text(encoding="utf-8")
        cred_sec = _extract_section(cred_text, "## Credential Precedence", r"^##\s+")
        if cred_sec is None:
            errors.append(f"{rel_doc} is missing '## Credential Precedence'")
            continue
        ranked = _parse_numbered_list(cred_sec)
        first = ranked.get(1, "")
        second = ranked.get(2, "")
        if ("env" not in first and "loza_api_key" not in first and "loza_dsn" not in first) or "code" in first:
            errors.append(
                f"{rel_doc} Credential Precedence #1 must be environment credentials (found: {first!r})"
            )
        if "code" not in second or "env" in second:
            errors.append(
                f"{rel_doc} Credential Precedence #2 must be explicit code credentials (found: {second!r})"
            )

    # 7. docs/ports.md
    ports_path = repo_root / "docs" / "ports.md"
    if not ports_path.exists():
        errors.append("missing docs/ports.md")
    else:
        ports_text = ports_path.read_text(encoding="utf-8")
        ports_sec = _extract_section(ports_text, "### 4. Code (SDKs)", r"^##\s+")
        if ports_sec is None:
            errors.append("docs/ports.md is missing '### 4. Code (SDKs)' section")
        else:
            low = ports_sec.lower()
            env_idx = low.find("environment credentials")
            code_idx = low.find("explicit code api key")
            if env_idx == -1 or code_idx == -1 or env_idx > code_idx:
                errors.append(
                    "docs/ports.md must rank environment credentials ahead of explicit code API key credentials"
                )
            if "explicit code configuration otherwise remains the highest-precedence" in low:
                errors.append(
                    "docs/ports.md still claims explicit code configuration is the highest-precedence source"
                )

    # 8. sdks/py/docs/SDK.md
    py_sdk_path = repo_root / "sdks" / "py" / "docs" / "SDK.md"
    if not py_sdk_path.exists():
        errors.append("missing sdks/py/docs/SDK.md")
    else:
        py_text = py_sdk_path.read_text(encoding="utf-8")
        py_sec = _extract_section(py_text, "## Configuration Sources", r"^##\s+|^```")
        if py_sec is None:
            errors.append("sdks/py/docs/SDK.md is missing '## Configuration Sources' section")
        else:
            ranked = _parse_numbered_list(py_sec)
            first = ranked.get(1, "")
            second = ranked.get(2, "")
            third = ranked.get(3, "")
            fourth = ranked.get(4, "")
            if ("env" not in first and "loza_" not in first) or "code" in first or "programmatic" in first:
                errors.append(
                    f"sdks/py/docs/SDK.md Configuration Sources #1 must be environment variables (found: {first!r})"
                )
            if ("programmatic" not in second and "code" not in second) or "env" in second:
                errors.append(
                    f"sdks/py/docs/SDK.md Configuration Sources #2 must be programmatic/code overrides (found: {second!r})"
                )
            if "file" not in third and "yaml" not in third:
                errors.append(
                    f"sdks/py/docs/SDK.md Configuration Sources #3 must be config file (found: {third!r})"
                )
            if "default" not in fourth:
                errors.append(
                    f"sdks/py/docs/SDK.md Configuration Sources #4 must be defaults (found: {fourth!r})"
                )

    return errors


def check_readme_fences_and_contract_snippet(spec_root: Path | None = None) -> list[str]:
    """spec/README.md must have balanced code fences and a runnable contract snippet."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    errors: list[str] = []
    readme_path = spec_root / "README.md"
    if not readme_path.exists():
        return [f"missing {readme_path}"]

    text = readme_path.read_text(encoding="utf-8")

    # Verify triple-backtick code fences are balanced and closing fences carry no language tag.
    in_fence = False
    open_line = 0
    for lineno, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if stripped.startswith("```"):
            tag = stripped[3:].strip()
            if not in_fence:
                in_fence = True
                open_line = lineno
            else:
                if tag:
                    errors.append(
                        f"README.md line {lineno}: closing fence has unexpected language tag {tag!r} (possible missing opening fence after line {open_line})"
                    )
                in_fence = False
    if in_fence:
        errors.append(f"README.md has an unclosed code fence opened at line {open_line}")

    section = _extract_section(text, "### Using Generated Contracts", r"^##\s+")
    if section is None:
        errors.append("README.md is missing '### Using Generated Contracts' section")
        return errors

    match = re.search(r"```python\s*(.*?)\s*```", section, re.DOTALL)
    if not match:
        errors.append("README.md '### Using Generated Contracts' is missing a Python code block")
        return errors

    snippet = match.group(1)

    def _spec_path(raw: str | Path) -> Path:
        p = Path(raw)
        return p if p.is_absolute() else (spec_root / p)

    namespace: dict[str, Any] = {}
    # Replace `from pathlib import Path` binding after import by executing with a
    # local Path wrapper injected via a custom wrapper around the snippet.
    wrapped_snippet = snippet.replace(
        "from pathlib import Path",
        "# Path provided by validator",
    )
    namespace["Path"] = _spec_path
    try:
        exec(compile(wrapped_snippet, str(readme_path), "exec"), namespace)  # noqa: S102
    except Exception as exc:  # noqa: BLE001
        errors.append(
            f"README.md '### Using Generated Contracts' Python snippet failed: {type(exc).__name__}: {exc}"
        )
    return errors


_MARKDOWN_LINK = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")


def check_migration_guide(spec_root: Path | None = None) -> list[str]:
    """spec/MIGRATION_GUIDE.md paths, imports, commands, and relative links must resolve."""
    spec_root = SPEC_ROOT if spec_root is None else spec_root
    errors: list[str] = []
    guide_path = spec_root / "MIGRATION_GUIDE.md"
    if not guide_path.exists():
        return [f"missing {guide_path}"]

    text = guide_path.read_text(encoding="utf-8")

    forbidden = (
        ("spec/shared/", "references nonexistent spec/shared/ directory"),
        ("└── shared/", "references nonexistent shared/ directory"),
        ("from generated.contract import", "uses nonexistent Python import 'from generated.contract import'"),
        ('import "generated/contract"', 'uses nonexistent Go import "generated/contract"'),
        ("tests/conformance.py", "references nonexistent pytest tests/conformance.py command"),
    )
    for token, reason in forbidden:
        if token in text:
            errors.append(f"MIGRATION_GUIDE.md {reason}")

    if "loza_contract" not in text:
        errors.append("MIGRATION_GUIDE.md must document importing generated/python/loza_contract.py")
    elif not (spec_root / "generated" / "python" / "loza_contract.py").exists():
        errors.append("generated/python/loza_contract.py does not exist")

    if "github.com/astraive/loza/spec/generated/go/contract" not in text:
        errors.append(
            "MIGRATION_GUIDE.md must document Go import 'github.com/astraive/loza/spec/generated/go/contract'"
        )
    elif not (spec_root / "generated" / "go" / "contract" / "contract.go").exists():
        errors.append("generated/go/contract/contract.go does not exist")

    has_conformance_cmd = (
        "scripts/check_conformance.py" in text or "conformance/runner.py" in text
    )
    if not has_conformance_cmd:
        errors.append(
            "MIGRATION_GUIDE.md must reference working conformance command (scripts/check_conformance.py or conformance/runner.py)"
        )
    if "scripts/check_conformance.py" in text and not (spec_root / "scripts" / "check_conformance.py").exists():
        errors.append("MIGRATION_GUIDE.md references missing scripts/check_conformance.py")
    if "conformance/runner.py" in text and not (spec_root / "conformance" / "runner.py").exists():
        errors.append("MIGRATION_GUIDE.md references missing conformance/runner.py")

    for raw_target in _MARKDOWN_LINK.findall(text):
        target = raw_target.strip().split()[0]
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        rel = target.split("#", 1)[0]
        if not rel:
            continue
        resolved = (guide_path.parent / rel).resolve()
        if not resolved.exists():
            errors.append(f"MIGRATION_GUIDE.md has broken relative link: {raw_target!r}")

    return errors


CHECKS = (
    ("refs", check_refs),
    ("readme example", check_readme_example),
    ("auth docs", check_auth_docs),
    ("registry integrity", check_registry_integrity),
    ("strict schema", check_strict_schema_contract),
    ("event model doc", check_event_model_doc),
    ("sdk conformance enums", check_sdk_conformance_enums),
    ("alias contract consistency", check_alias_contract_consistency),
    ("lifecycle state alignment", check_lifecycle_state_alignment),
    ("config precedence alignment", check_config_precedence_alignment),
    ("readme fences and contract snippet", check_readme_fences_and_contract_snippet),
    ("migration guide", check_migration_guide),
)


def main() -> int:
    failed = False
    for label, check in CHECKS:
        errors = check()
        if errors:
            failed = True
            print(f"✗ {label}")
            for error in errors:
                print(f"    {error}")
        else:
            print(f"✓ {label}")
    if failed:
        print("\n✗ spec contract checks failed")
        return 1
    print("\n✓ spec contract checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
