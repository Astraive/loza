"""Regression tests for manifest-declared conformance schemas."""

import importlib.util
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SPEC_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = SPEC_ROOT / "scripts" / "check_conformance.py"


def _load_module():
    module_spec = importlib.util.spec_from_file_location("check_conformance_under_test", SCRIPT)
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    return module


class TestDeclaredEventSchemas(unittest.TestCase):
    def test_main_builds_event_validators_from_manifest_declared_paths(self):
        """Conformance must use the schemas the manifest declares, not event.schema.json."""
        module = _load_module()
        with tempfile.TemporaryDirectory() as tmp:
            spec_root = Path(tmp) / "spec"
            scripts = spec_root / "scripts"
            conformance = spec_root / "conformance"
            schema_dir = spec_root / "schema"
            scripts.mkdir(parents=True)
            conformance.mkdir()
            schema_dir.mkdir()

            for src in (SPEC_ROOT / "schema").glob("*.json"):
                shutil.copy2(src, schema_dir / src.name)
            # main() also validates the published schema mirror paths.
            mirror_dir = spec_root / "schemas" / "json"
            mirror_dir.mkdir(parents=True)
            for src in (SPEC_ROOT / "schemas" / "json").glob("*.json"):
                shutil.copy2(src, mirror_dir / src.name)

            declared_strict = schema_dir / "manifest-declared.strict.json"
            declared_loose = schema_dir / "manifest-declared.loose.json"
            shutil.copy2(schema_dir / "event.strict.schema.json", declared_strict)
            shutil.copy2(schema_dir / "event.loose.schema.json", declared_loose)

            manifest = {
                "strict_schema": "../schema/manifest-declared.strict.json",
                "loose_schema": "../schema/manifest-declared.loose.json",
            }
            (conformance / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

            built = []
            original_build = module._build_validator

            def recording_build(schema_path, *args, **kwargs):
                built.append(Path(schema_path).resolve())
                return original_build(schema_path, *args, **kwargs)

            with (
                patch.object(module, "__file__", str(scripts / "check_conformance.py")),
                patch.object(module, "_SCHEMA_DIR", schema_dir),
                patch.object(module, "_build_validator", recording_build),
            ):
                module.main()

            self.assertIn(declared_strict.resolve(), built)
            self.assertIn(declared_loose.resolve(), built)

    def test_declared_schemas_enforce_loose_and_strict_semantics(self):
        """The canonical declared strict schema accepts canonical events and rejects aliases."""
        module = _load_module()
        manifest = module._load_json(SPEC_ROOT / "conformance" / "manifest.json")
        loose, strict = module._build_event_validators(
            SPEC_ROOT / "conformance", manifest, module._build_schema_store()
        )

        canonical = module._load_json(SPEC_ROOT / "fixtures" / "valid" / "http_success.json")
        alias = module._load_json(
            SPEC_ROOT / "fixtures" / "valid" / "loose_event_type_alias.json"
        )

        self.assertEqual(list(loose.iter_errors(canonical)), [])
        self.assertEqual(list(strict.iter_errors(canonical)), [])
        self.assertEqual(list(loose.iter_errors(alias)), [])
        self.assertTrue(list(strict.iter_errors(alias)))

    def test_real_manifest_has_no_duplicate_keys_and_canonical_paths(self):
        module = _load_module()
        manifest_path = SPEC_ROOT / "conformance" / "manifest.json"
        manifest = module._validate_manifest_schema(
            module._load_json(manifest_path), manifest_path
        )
        self.assertEqual(manifest["product_version"], "0.4.1")
        self.assertTrue(str(manifest["strict_schema"]).startswith("../schemas/json/"))
        self.assertTrue(str(manifest["loose_schema"]).startswith("../schemas/json/"))
        for category in module.MANIFEST_FIXTURE_CATEGORIES:
            self.assertTrue(manifest.get(category), f"expected non-empty category {category}")

    def test_duplicate_json_keys_in_manifest_are_rejected(self):
        module = _load_module()
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "manifest.json"
            bad.write_text(
                '{"product_version": "0.4.1", "product_version": "0.3.4"}',
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "duplicate JSON key"):
                module._load_json(bad)

    def test_manifest_schema_rejects_unknown_keys_and_bad_types(self):
        module = _load_module()
        with self.assertRaises(AssertionError):
            module._validate_manifest_schema(
                {"strict_schema": "a.json", "loose_schema": "b.json", "unexpected": []},
                Path("manifest.json"),
            )
        with self.assertRaises(AssertionError):
            module._validate_manifest_schema(
                {"strict_schema": "a.json", "loose_schema": "b.json", "valid": "not-a-list"},
                Path("manifest.json"),
            )

    def test_unreferenced_sdk_equivalence_and_behavioral_fixtures_fail_coverage(self):
        module = _load_module()
        for subdir in ("sdk-equivalence", "behavioral"):
            with self.subTest(subdir=subdir):
                with tempfile.TemporaryDirectory() as tmp:
                    spec_root = Path(tmp) / "spec"
                    fixture_dir = spec_root / "fixtures" / subdir
                    fixture_dir.mkdir(parents=True)
                    unregistered = fixture_dir / "orphan.json"
                    unregistered.write_text("{}", encoding="utf-8")
                    with self.assertRaisesRegex(AssertionError, "not referenced"):
                        module._assert_fixture_coverage(spec_root, set())


if __name__ == "__main__":
    unittest.main()
