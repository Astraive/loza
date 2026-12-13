"""Regression tests for the documentation link checker."""

from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


CHECKER = Path(__file__).with_name("check-doc-links.sh")
KEBAB_CHECKER = Path(__file__).with_name("check-kebab-case.sh")


class CheckDocLinksTests(unittest.TestCase):
    def run_checker(
        self,
        markdown: str,
        targets: tuple[str, ...] = (),
        root_targets: tuple[str, ...] = (),
    ) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            tools_dir = repo_root / "tools"
            docs_dir = repo_root / "docs"
            tools_dir.mkdir()
            docs_dir.mkdir()
            shutil.copy2(CHECKER, tools_dir / CHECKER.name)
            (docs_dir / "readme.md").write_text(markdown, encoding="utf-8")
            for target in targets:
                target_path = docs_dir / target
                target_path.parent.mkdir(parents=True, exist_ok=True)
                target_path.write_text("target", encoding="utf-8")
            for target in root_targets:
                target_path = repo_root / target
                target_path.parent.mkdir(parents=True, exist_ok=True)
                target_path.write_text("target", encoding="utf-8")

            return subprocess.run(
                ["bash", str(tools_dir / CHECKER.name)],
                capture_output=True,
                text=True,
                check=False,
            )

    def test_valid_relative_link_passes(self) -> None:
        result = self.run_checker("[target](target.txt)\n", ("target.txt",))

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Checked 1 links", result.stdout)
        self.assertIn("OK: All links valid", result.stdout)

    def test_missing_relative_link_fails(self) -> None:
        result = self.run_checker("[missing](missing.txt)\n")

        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("BROKEN: docs/readme.md:1 -> missing.txt", result.stdout)
        self.assertIn("BROKEN: 1 broken link(s) found", result.stdout)

    def test_root_only_link_fails_from_subdirectory(self) -> None:
        result = self.run_checker(
            "[root-only](root-only.txt)\n",
            root_targets=("root-only.txt",),
        )

        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("BROKEN: docs/readme.md:1 -> root-only.txt", result.stdout)
        self.assertIn("BROKEN: 1 broken link(s) found", result.stdout)

    def test_parent_relative_link_to_repo_root_passes(self) -> None:
        result = self.run_checker(
            "[root-only](../root-only.txt)\n",
            root_targets=("root-only.txt",),
        )

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Checked 1 links", result.stdout)
        self.assertIn("OK: All links valid", result.stdout)

    def test_heading_before_valid_link_is_ordinary_text(self) -> None:
        result = self.run_checker("# Heading\n[target](target.txt)\n", ("target.txt",))

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Checked 1 links", result.stdout)
        self.assertIn("OK: All links valid", result.stdout)


class CheckKebabCaseTests(unittest.TestCase):
    def run_kebab_checker(self, files: tuple[str, ...]) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            tools_dir = repo_root / "tools"
            tools_dir.mkdir()
            shutil.copy2(KEBAB_CHECKER, tools_dir / KEBAB_CHECKER.name)
            for rel in files:
                path = repo_root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("# doc\n", encoding="utf-8")

            return subprocess.run(
                ["bash", str(tools_dir / KEBAB_CHECKER.name)],
                capture_output=True,
                text=True,
                check=False,
            )

    def test_exempt_standard_legacy_and_versioned_reports_pass(self) -> None:
        result = self.run_kebab_checker(
            (
                "AGENTS.md",
                "README.md",
                "CHANGELOG.md",
                "cortex/SECURITY.md",
                "spec/docs/EVENT_MODEL.md",
                "docs/api-security-v0.2.4.md",
                "docs/valid-kebab-doc.md",
            )
        )

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("OK: All markdown filenames are kebab-case", result.stdout)

    def test_new_non_kebab_case_filename_fails(self) -> None:
        result = self.run_kebab_checker(
            (
                "docs/NEW_GUIDE.md",
                "spec/docs/NEW_SPEC.md",
                "docs/CamelCase.md",
            )
        )

        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("VIOLATION: docs/NEW_GUIDE.md", result.stdout)
        self.assertIn("VIOLATION: spec/docs/NEW_SPEC.md", result.stdout)
        self.assertIn("VIOLATION: docs/CamelCase.md", result.stdout)
        self.assertIn("VIOLATIONS: 3 file(s) not using kebab-case", result.stdout)


if __name__ == "__main__":
    unittest.main()
