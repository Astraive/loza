"""Tests for the immutable-existing-snapshot release guard."""

import importlib.util
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "spec" / "scripts" / "check_release_changes.py"


def _load_module():
    spec = importlib.util.spec_from_file_location("check_release_changes", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestReleaseSnapshotChanges(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = _load_module()

    def test_parses_nul_delimited_git_changes(self):
        output = (
            "A\0spec/releases/v2/README.md\0"
            "A\0spec/releases/v2/schemas/event.schema.json\0"
        )

        self.assertEqual(
            self.module.parse_name_status(output),
            [
                ("A", "spec/releases/v2/README.md"),
                ("A", "spec/releases/v2/schemas/event.schema.json"),
            ],
        )

    def test_rejects_malformed_git_diff_output(self):
        with self.assertRaisesRegex(RuntimeError, "unexpected"):
            self.module.parse_name_status("A\0spec/releases/v2/README.md\0M")

    def test_allows_additions_to_a_new_major_snapshot(self):
        changes = [
            ("A", "spec/releases/v2/README.md"),
            ("A", "spec/releases/v2/schemas/event.schema.json"),
        ]

        self.assertEqual(
            self.module.validate_snapshot_changes(changes, {"v1"}),
            [],
        )

    def test_rejects_changes_to_an_existing_snapshot(self):
        changes = [
            ("M", "spec/releases/v1/README.md"),
            ("A", "spec/releases/v1/new-schema.json"),
            ("D", "spec/releases/v1/schemas/event.schema.json"),
        ]

        errors = self.module.validate_snapshot_changes(changes, {"v1"})

        self.assertEqual(len(errors), 3)
        self.assertTrue(all("immutable" in error for error in errors))

    def test_rejects_non_major_snapshot_paths(self):
        changes = [("A", "spec/releases/v2.0.0/README.md")]

        errors = self.module.validate_snapshot_changes(changes, {"v1"})

        self.assertEqual(len(errors), 1)
        self.assertIn("major-version directory", errors[0])

    def test_rejects_skipping_a_contract_major(self):
        changes = [("A", "spec/releases/v42/README.md")]

        errors = self.module.validate_snapshot_changes(changes, {"v1"})

        self.assertEqual(len(errors), 1)
        self.assertIn("next major snapshot must be v2/", errors[0])

    def test_uses_the_next_existing_major(self):
        changes = [("A", "spec/releases/v3/README.md")]

        self.assertEqual(
            self.module.validate_snapshot_changes(changes, {"v1", "v2"}),
            [],
        )

    def test_accepts_no_snapshot_changes(self):
        self.assertEqual(
            self.module.validate_snapshot_changes([], {"v1"}),
            [],
        )


if __name__ == "__main__":
    unittest.main()
