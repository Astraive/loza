#!/usr/bin/env python3
"""Validate conformance fixtures against canonical JSON Schemas."""

from __future__ import annotations

import json
import sys
import warnings
from pathlib import Path

if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8")  # type: ignore[union-attr]

warnings.filterwarnings("ignore", category=DeprecationWarning, module="jsonschema")

from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012


_SCHEMA_DIR = Path(__file__).resolve().parents[1] / "schemas" / "json"


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key!r}")
        result[key] = value
    return result


def _load_json(path: Path) -> object:
    with path.open("r", encoding="utf-8") as handle:
        try:
            return json.load(handle, object_pairs_hook=_reject_duplicate_keys)
        except ValueError as exc:
            raise ValueError(f"{path}: {exc}") from exc


MANIFEST_FIXTURE_CATEGORIES: tuple[str, ...] = (
    "valid",
    "loose_only_valid",
    "invalid",
    "strict_only_invalid",
    "invalid_ingest",
    "invalid_collector_response",
    "invalid_limits",
    "emitted_shape",
    "collector_ack_behavior",
    "ingest_envelopes",
    "config_precedence",
    "sdk_equivalence",
    "behavioral_batching",
    "behavioral_retries",
    "behavioral_redaction",
    "behavioral_context_propagation",
    "behavioral_idempotency",
    "behavioral_error_handling",
    "behavioral_config_precedence",
    "behavioral_flush_shutdown",
)

BEHAVIORAL_CATEGORIES: tuple[str, ...] = (
    "behavioral_batching",
    "behavioral_retries",
    "behavioral_redaction",
    "behavioral_context_propagation",
    "behavioral_idempotency",
    "behavioral_error_handling",
    "behavioral_config_precedence",
    "behavioral_flush_shutdown",
)

MANIFEST_SCHEMA: dict[str, object] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "required": ["strict_schema", "loose_schema"],
    "properties": {
        "version": {"type": "string", "minLength": 1},
        "product_version": {"type": "string", "minLength": 1},
        "strict_schema": {"type": "string", "minLength": 1},
        "loose_schema": {"type": "string", "minLength": 1},
        "fixtures_by_coverage": {
            "type": "object",
            "additionalProperties": {"type": "string", "minLength": 1},
        },
        **{
            category: {
                "type": "array",
                "items": {"type": "string", "minLength": 1},
            }
            for category in MANIFEST_FIXTURE_CATEGORIES
        },
    },
    "additionalProperties": False,
}


def _validate_manifest_schema(manifest: object, manifest_path: Path) -> dict[str, object]:
    if not isinstance(manifest, dict):
        raise TypeError(f"{manifest_path}: manifest must be an object")
    validator = Draft202012Validator(MANIFEST_SCHEMA)
    errors = sorted(validator.iter_errors(manifest), key=lambda err: list(err.path))
    if errors:
        first = errors[0]
        location = ".".join(str(part) for part in first.path) or "<root>"
        raise AssertionError(
            f"manifest schema validation failed for {manifest_path} at {location}: {first.message}"
        )
    return manifest


def _build_schema_store() -> dict[str, object]:
    """Build a URI -> schema dict mapping every schema's $id to its content.

    This lets RefResolver resolve $ref URLs locally instead of fetching
    them over HTTP (the $id values are GitHub URLs that return 404).
    """
    store: dict[str, object] = {}
    for schema_file in sorted(_SCHEMA_DIR.glob("*.json")):
        schema = _load_json(schema_file)
        if isinstance(schema, dict) and "$id" in schema:
            store[str(schema["$id"])] = schema
    return store


def _build_validator(
    schema_path: Path,
    schema_override: dict[str, object] | None = None,
    store: dict[str, object] | None = None,
) -> Draft202012Validator:
    schema = _load_json(schema_path)
    if schema_override is not None:
        schema = schema_override

    # Use the modern referencing registry: unlike the legacy RefResolver it
    # resolves $refs during annotation collection, which is required for
    # unevaluatedProperties to enforce the declared strict schema.
    registry = Registry()
    for uri, resource_schema in (store or {}).items():
        if isinstance(resource_schema, dict):
            registry = registry.with_resource(
                uri,
                Resource.from_contents(resource_schema, default_specification=DRAFT202012),
            )
    return Draft202012Validator(
        schema,
        registry=registry,
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )


def _must_exist(manifest_dir: Path, rel_paths: list[str], seen: set[str], label: str) -> list[Path]:
    resolved: list[Path] = []
    for rel in rel_paths:
        path = (manifest_dir / rel).resolve()
        if not path.exists():
            raise FileNotFoundError(f"{label}: fixture missing: {path}")
        seen.add(path.as_posix())
        resolved.append(path)
    return resolved


def _validate_pass(paths: list[Path], validator: Draft202012Validator, label: str) -> None:
    for path in paths:
        payload = _load_json(path)
        errors = sorted(validator.iter_errors(payload), key=lambda err: err.path)
        if errors:
            first = errors[0]
            raise AssertionError(
                f"{label}: expected valid fixture {path} but got: {first.message}"
            )
        print(f"✓ {label} pass {path}")


def _validate_fail(paths: list[Path], validator: Draft202012Validator, label: str) -> None:
    for path in paths:
        payload = _load_json(path)
        errors = sorted(validator.iter_errors(payload), key=lambda err: err.path)
        if not errors:
            raise AssertionError(f"{label}: expected invalid fixture {path} to fail validation")
        print(f"✓ {label} fail {path}")


def _assert_fixture_coverage(spec_root: Path, referenced: set[str]) -> None:
    required_dirs = (
        spec_root / "fixtures" / "valid",
        spec_root / "fixtures" / "invalid",
        spec_root / "fixtures" / "ingest",
        spec_root / "fixtures" / "collector-responses",
        spec_root / "fixtures" / "emitted-shape",
        spec_root / "fixtures" / "config",
        spec_root / "fixtures" / "sdk-equivalence",
        spec_root / "fixtures" / "behavioral",
    )
    for directory in required_dirs:
        if not directory.exists():
            continue
        for fixture in sorted(directory.glob("*.json")):
            key = fixture.resolve().as_posix()
            if key not in referenced:
                raise AssertionError(f"fixture not referenced by conformance manifest: {fixture}")


def _validate_size_limit_fail(paths: list[Path], max_event_bytes: int, label: str) -> None:
    for path in paths:
        size = path.stat().st_size
        payload = _load_json(path)
        message = payload.get("message") if isinstance(payload, dict) else None
        message_len = len(message) if isinstance(message, str) else 0
        if size <= max_event_bytes and message_len < 800:
            raise AssertionError(
                f"{label}: expected fixture {path} to exceed limits (size={size}, message_len={message_len})"
            )
        print(f"✓ {label} fail {path}")


def _validate_emitted_shape(paths: list[Path]) -> None:
    for path in paths:
        payload = _load_json(path)
        if not isinstance(payload, dict):
            raise AssertionError(f"emitted_shape: fixture must be an object: {path}")
        expected = payload.get("expected")
        if not isinstance(expected, dict):
            raise AssertionError(f"emitted_shape: missing expected block: {path}")
        present = expected.get("present")
        equals = expected.get("equals")
        if not isinstance(present, list) or not present:
            raise AssertionError(f"emitted_shape: expected.present must be non-empty list: {path}")
        if not isinstance(equals, dict) or not equals:
            raise AssertionError(f"emitted_shape: expected.equals must be non-empty object: {path}")
        print(f"✓ emitted_shape pass {path}")


def _validate_config_precedence(paths: list[Path]) -> None:
    for path in paths:
        payload = _load_json(path)
        if not isinstance(payload, dict):
            raise AssertionError(f"config_precedence: fixture must be an object: {path}")
        name = payload.get("name")
        description = payload.get("description")
        if not isinstance(name, str) or not name.strip():
            raise AssertionError(f"config_precedence: missing non-empty name: {path}")
        if not isinstance(description, str) or not description.strip():
            raise AssertionError(f"config_precedence: missing non-empty description: {path}")
        print(f"✓ config_precedence pass {path}")


def _validate_collector_behavior(paths: list[Path], validator: Draft202012Validator) -> None:
    for path in paths:
        payload = _load_json(path)
        if not isinstance(payload, dict):
            raise AssertionError(f"collector_response: fixture must be an object: {path}")
        schema_target = payload
        if "response" in payload:
            response = payload.get("response")
            expected = payload.get("expected")
            if not isinstance(response, dict):
                raise AssertionError(f"collector_response: response must be object: {path}")
            if not isinstance(expected, dict):
                raise AssertionError(f"collector_response: expected must be object: {path}")
            schema_target = response
        errors = sorted(validator.iter_errors(schema_target), key=lambda err: err.path)
        if errors:
            first = errors[0]
            raise AssertionError(
                f"collector_response: expected valid fixture {path} but got: {first.message}"
            )
        print(f"✓ collector_response pass {path}")


def _validate_ingest_fixtures(
    paths: list[Path],
    ingest_validator: Draft202012Validator,
    event_validator: Draft202012Validator,
) -> None:
    for path in paths:
        payload = _load_json(path)
        if not isinstance(payload, dict):
            raise AssertionError(f"ingest: fixture must be an object: {path}")
        mode = payload.get("mode")
        if mode == "wrapped_batch":
            body = payload.get("body")
            if not isinstance(body, dict):
                raise AssertionError(f"ingest: wrapped_batch fixture missing object body: {path}")
            errors = sorted(ingest_validator.iter_errors(body), key=lambda err: err.path)
            if errors:
                raise AssertionError(f"ingest: wrapped_batch invalid {path}: {errors[0].message}")
            print(f"✓ ingest pass {path}")
            continue
        if mode == "single_event":
            body = payload.get("body")
            if not isinstance(body, dict):
                raise AssertionError(f"ingest: single_event fixture missing object body: {path}")
            errors = sorted(event_validator.iter_errors(body), key=lambda err: err.path)
            if errors:
                raise AssertionError(f"ingest: single_event invalid {path}: {errors[0].message}")
            print(f"✓ ingest pass {path}")
            continue
        if mode == "ndjson":
            lines = payload.get("body_lines")
            if not isinstance(lines, list) or not lines:
                raise AssertionError(f"ingest: ndjson fixture missing body_lines: {path}")
            for index, line in enumerate(lines):
                try:
                    event_payload = json.loads(str(line))
                except json.JSONDecodeError as exc:
                    raise AssertionError(f"ingest: ndjson line {index} in {path} is invalid JSON") from exc
                errors = sorted(event_validator.iter_errors(event_payload), key=lambda err: err.path)
                if errors:
                    raise AssertionError(
                        f"ingest: ndjson line {index} in {path} failed event schema: {errors[0].message}"
                    )
            print(f"✓ ingest pass {path}")
            continue
        errors = sorted(ingest_validator.iter_errors(payload), key=lambda err: err.path)
        if errors:
            raise AssertionError(f"ingest: expected valid fixture {path} but got: {errors[0].message}")
        print(f"✓ ingest pass {path}")


def _validate_ingest_invalid(paths: list[Path], validator: Draft202012Validator) -> None:
    for path in paths:
        payload = _load_json(path)
        errors = sorted(validator.iter_errors(payload), key=lambda err: err.path)
        if not errors:
            raise AssertionError(f"ingest_invalid: expected invalid fixture {path} to fail validation")
        print(f"✓ ingest_invalid fail {path}")


def _validate_sdk_equivalence(paths: list[Path]) -> None:
    required = ("schema_version", "event_version", "service", "event", "kind", "level", "outcome")
    for path in paths:
        payload = _load_json(path)
        if not isinstance(payload, dict):
            raise AssertionError(f"sdk_equivalence: fixture must be an object: {path}")
        for field in required:
            if field not in payload or not str(payload[field]).strip():
                raise AssertionError(f"sdk_equivalence: missing required field {field!r} in {path}")
        print(f"✓ sdk_equivalence pass {path}")


def _validate_behavioral_fixtures(paths: list[Path], category: str) -> None:
    expected_domain = category.removeprefix("behavioral_")
    for path in paths:
        payload = _load_json(path)
        if not isinstance(payload, dict):
            raise AssertionError(f"{category}: fixture must be an object: {path}")
        if payload.get("schema_version") != "v1":
            raise AssertionError(f"{category}: schema_version must be 'v1' in {path}")
        if not isinstance(payload.get("name"), str) or not payload["name"].strip():
            raise AssertionError(f"{category}: name must be non-empty string in {path}")
        if payload.get("domain") != expected_domain:
            raise AssertionError(
                f"{category}: expected domain {expected_domain!r}, got {payload.get('domain')!r} in {path}"
            )
        has_single = isinstance(payload.get("params"), dict) and isinstance(payload.get("finish"), dict)
        has_multi = isinstance(payload.get("events"), list) and len(payload["events"]) > 0
        if not (has_single or has_multi):
            raise AssertionError(
                f"{category}: fixture must define either params+finish or non-empty events in {path}"
            )
        if not isinstance(payload.get("expected"), dict) or not payload["expected"]:
            raise AssertionError(f"{category}: expected must be a non-empty object in {path}")
        print(f"✓ {category} pass {path}")


def _build_event_validators(
    manifest_dir: Path,
    manifest: dict[str, object],
    store: dict[str, object],
) -> tuple[Draft202012Validator, Draft202012Validator]:
    """Build loose/strict validators from the schemas declared in the manifest."""
    strict_path = (manifest_dir / str(manifest["strict_schema"])).resolve()
    loose_path = (manifest_dir / str(manifest["loose_schema"])).resolve()
    for path in (strict_path, loose_path):
        if not path.exists():
            raise FileNotFoundError(f"manifest schema path must exist: {path}")

    loose_schema = _load_json(loose_path)
    strict_schema = _load_json(strict_path)
    if not isinstance(loose_schema, dict) or not isinstance(strict_schema, dict):
        raise TypeError("manifest event schemas must be objects")

    # Pass the loaded documents explicitly so their declared $ids are used when
    # resolving relative $refs (e.g. "./event.schema.json") from the store.
    loose_validator = _build_validator(loose_path, schema_override=loose_schema, store=store)
    strict_validator = _build_validator(strict_path, schema_override=strict_schema, store=store)
    return loose_validator, strict_validator


def main() -> int:
    spec_root = Path(__file__).resolve().parents[1]
    manifest_path = spec_root / "conformance" / "manifest.json"
    if not manifest_path.exists():
        manifest_path = spec_root / "examples" / "golden" / "manifest.json"
    manifest = _validate_manifest_schema(_load_json(manifest_path), manifest_path)
    manifest_dir = manifest_path.parent

    ingest_schema = (spec_root / "schema" / "ingest.schema.json").resolve()
    collector_schema = (spec_root / "schema" / "collector-response.schema.json").resolve()

    schema_store = _build_schema_store()

    # Validate against the schemas the manifest actually declares, rather than
    # re-deriving "strict" from event.schema.json.
    loose_validator, strict_validator = _build_event_validators(
        manifest_dir, manifest, schema_store
    )
    strict_schema = (manifest_dir / str(manifest["strict_schema"])).resolve()
    loose_schema = (manifest_dir / str(manifest["loose_schema"])).resolve()
    event_schema = (spec_root / "schemas" / "json" / "event.schema.json").resolve()
    ingest_schema = (spec_root / "schemas" / "json" / "ingest.schema.json").resolve()
    collector_schema = (spec_root / "schemas" / "json" / "collector-response.schema.json").resolve()

    schema_paths = (strict_schema, loose_schema, event_schema, ingest_schema, collector_schema)
    for schema_path in schema_paths:
        if not schema_path.exists():
            raise FileNotFoundError(f"schema path must exist: {schema_path}")

    # Use the published strict schema instead of synthesizing a second,
    # conflicting definition from the canonical event schema at runtime.
    schema_store = _build_schema_store()

    loose_validator = _build_validator(loose_schema, store=schema_store)
    strict_validator = _build_validator(strict_schema, store=schema_store)
    ingest_validator = _build_validator(ingest_schema, store=schema_store)
    collector_validator = _build_validator(collector_schema, store=schema_store)

    seen: set[str] = set()
    valid = _must_exist(manifest_dir, list(manifest.get("valid", [])), seen, "valid")
    loose_only_valid = _must_exist(
        manifest_dir, list(manifest.get("loose_only_valid", [])), seen, "loose_only_valid"
    )
    invalid = _must_exist(manifest_dir, list(manifest.get("invalid", [])), seen, "invalid")
    strict_only_invalid = _must_exist(
        manifest_dir, list(manifest.get("strict_only_invalid", [])), seen, "strict_only_invalid"
    )
    invalid_ingest = _must_exist(
        manifest_dir, list(manifest.get("invalid_ingest", [])), seen, "invalid_ingest"
    )
    invalid_collector_response = _must_exist(
        manifest_dir,
        list(manifest.get("invalid_collector_response", [])),
        seen,
        "invalid_collector_response",
    )
    emitted_shape = _must_exist(
        manifest_dir, list(manifest.get("emitted_shape", [])), seen, "emitted_shape"
    )
    invalid_limits = _must_exist(
        manifest_dir, list(manifest.get("invalid_limits", [])), seen, "invalid_limits"
    )
    collector_ack_behavior = _must_exist(
        manifest_dir, list(manifest.get("collector_ack_behavior", [])), seen, "collector_ack_behavior"
    )
    ingest_envelopes = _must_exist(
        manifest_dir, list(manifest.get("ingest_envelopes", [])), seen, "ingest_envelopes"
    )
    config_precedence = _must_exist(
        manifest_dir, list(manifest.get("config_precedence", [])), seen, "config_precedence"
    )
    sdk_equivalence = _must_exist(
        manifest_dir, list(manifest.get("sdk_equivalence", [])), seen, "sdk_equivalence"
    )
    behavioral_by_category: dict[str, list[Path]] = {}
    for category in BEHAVIORAL_CATEGORIES:
        behavioral_by_category[category] = _must_exist(
            manifest_dir, list(manifest.get(category, [])), seen, category
        )

    _assert_fixture_coverage(spec_root, seen)

    _validate_pass(valid, loose_validator, "event_loose")
    _validate_pass(valid, strict_validator, "event_strict")
    _validate_pass(loose_only_valid, loose_validator, "event_loose_only")
    _validate_fail(loose_only_valid, strict_validator, "event_strict_only")
    _validate_fail(invalid, loose_validator, "event_loose_invalid")
    _validate_fail(invalid, strict_validator, "event_strict_invalid")
    _validate_pass(strict_only_invalid, loose_validator, "event_loose_strict_only")
    _validate_fail(strict_only_invalid, strict_validator, "event_strict_invalid_only")
    _validate_emitted_shape(emitted_shape)
    _validate_collector_behavior(collector_ack_behavior, collector_validator)
    _validate_fail(invalid_collector_response, collector_validator, "collector_response_invalid")
    _validate_ingest_fixtures(ingest_envelopes, ingest_validator, loose_validator)
    _validate_ingest_invalid(invalid_ingest, ingest_validator)
    _validate_config_precedence(config_precedence)
    _validate_sdk_equivalence(sdk_equivalence)
    for category, paths in behavioral_by_category.items():
        _validate_behavioral_fixtures(paths, category)
    contract_path = (spec_root / "generated" / "contract" / "loza-contract.json").resolve()
    max_event_bytes = 65536
    if contract_path.exists():
        contract_payload = _load_json(contract_path)
        if isinstance(contract_payload, dict):
            max_event_bytes = int(
                contract_payload.get("limits", {}).get("max_event_size_bytes", max_event_bytes)
            )
    _validate_size_limit_fail(invalid_limits, max_event_bytes, "event_limits_invalid")

    total = (
        len(valid)
        + len(loose_only_valid)
        + len(invalid)
        + len(strict_only_invalid)
        + len(invalid_ingest)
        + len(invalid_collector_response)
        + len(invalid_limits)
        + len(emitted_shape)
        + len(collector_ack_behavior)
        + len(ingest_envelopes)
        + len(config_precedence)
        + len(sdk_equivalence)
        + sum(len(paths) for paths in behavioral_by_category.values())
    )
    print(f"\n✓ conformance fixtures verified: {total} checks")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
