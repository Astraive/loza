"""Unit tests for spec/scripts/check_compatibility_matrix.py."""

from __future__ import annotations

import shutil
import sys
import tempfile
import unittest
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

SPEC_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = SPEC_DIR.parent
SCRIPT_PATH = SPEC_DIR / "scripts" / "check_compatibility_matrix.py"


def _load_checker():
    spec = spec_from_file_location("check_compatibility_matrix", SCRIPT_PATH)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


checker = _load_checker()

PIN_FILES = (
    "loza.yaml",
    "spec/compatibility-matrix.json",
    "spec/docs/RELEASE_COMPATIBILITY.md",
    "spec/compatibility.md",
    "collector/loza-collector.defaults.yaml",
    "collector/Dockerfile",
    "collector/deploy/Dockerfile.collector",
    "collector/deploy/docker/Dockerfile.collector",
    "collector/deploy/helm/loza/values.yaml",
    ".github/workflows/publish-docker.yml",
)


class TestCompatibilityMatrixCheck(unittest.TestCase):
    def _copy_fixture_repo(self, target: Path) -> None:
        for rel in PIN_FILES:
            src = REPO_ROOT / rel
            dst = target / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)

    def test_current_repo_passes(self):
        errors = checker.check_repo(REPO_ROOT)
        self.assertEqual(errors, [])

    def test_drifting_each_lql_pin_fails(self):
        pin_mutations = (
            ("collector/loza-collector.defaults.yaml", "expected_compiler_version: 0.5.1", "expected_compiler_version: 0.5.0"),
            ("collector/Dockerfile", "ARG LQL_VERSION=0.5.1", "ARG LQL_VERSION=0.5.0"),
            ("collector/deploy/Dockerfile.collector", "ARG LQL_VERSION=0.5.1", "ARG LQL_VERSION=0.5.0"),
            ("collector/deploy/docker/Dockerfile.collector", "ARG LQL_VERSION=0.5.1", "ARG LQL_VERSION=0.5.0"),
            ("collector/deploy/helm/loza/values.yaml", "expected_compiler_version: 0.5.1", "expected_compiler_version: 0.5.0"),
            (".github/workflows/publish-docker.yml", '== "0.5.1"', '== "0.5.0"'),
        )
        for rel, old, new in pin_mutations:
            with self.subTest(pin=rel), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                self._copy_fixture_repo(root)
                target = root / rel
                text = target.read_text(encoding="utf-8")
                self.assertIn(old, text)
                target.write_text(text.replace(old, new, 1), encoding="utf-8")
                errors = checker.check_repo(root)
                self.assertTrue(
                    any(rel in err for err in errors),
                    f"expected drift in {rel} to fail, got {errors}",
                )

    def test_stale_placeholder_in_docs_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._copy_fixture_repo(root)
            doc = root / "spec" / "compatibility.md"
            doc.write_text(doc.read_text(encoding="utf-8") + "\nLegacy v0.0.2 note\n", encoding="utf-8")
            errors = checker.check_repo(root)
            self.assertTrue(any("v0.0.2" in err for err in errors), errors)

    def test_update_docs_regenerates_out_of_sync_table(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._copy_fixture_repo(root)
            doc = root / "spec" / "docs" / "RELEASE_COMPATIBILITY.md"
            text = doc.read_text(encoding="utf-8")
            doc.write_text(text.replace("0.5.1", "0.4.9", 1), encoding="utf-8")
            self.assertNotEqual(checker.check_repo(root), [])
            checker.update_docs(root)
            self.assertEqual(checker.check_repo(root), [])


if __name__ == "__main__":
    unittest.main()
