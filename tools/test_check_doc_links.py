"""Regression tests for the documentation link and kebab-case linters."""

from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


REPO_ROOT = Path(__file__).resolve().parent.parent
CHECKER = Path(__file__).with_name("check-doc-links.sh")
KEBAB_CHECKER = Path(__file__).with_name("check-kebab-case.sh")
LINT_DOCS = REPO_ROOT / "scripts" / "lint-docs.sh"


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


class CheckKebabCaseAndLintDocsTests(unittest.TestCase):
    def setup_temp_repo(
        self,
        temp_dir: str,
        files: dict[str, str],
        allowlist: tuple[str, ...] = (),
        chmod_non_executable: bool = False,
    ) -> Path:
        repo_root = Path(temp_dir)
        scripts_dir = repo_root / "scripts"
        tools_dir = repo_root / "tools"
        scripts_dir.mkdir()
        tools_dir.mkdir()

        for src, dst in (
            (LINT_DOCS, scripts_dir / LINT_DOCS.name),
            (CHECKER, tools_dir / CHECKER.name),
            (KEBAB_CHECKER, tools_dir / KEBAB_CHECKER.name),
        ):
            shutil.copy2(src, dst)
            if chmod_non_executable:
                dst.chmod(0o644)

        allowlist_content = "# Frozen legacy allowlist\n" + "".join(f"{entry}\n" for entry in allowlist)
        (tools_dir / "kebab-case-legacy-allowlist.txt").write_text(allowlist_content, encoding="utf-8")

        for rel_path, content in files.items():
            full_path = repo_root / rel_path
            full_path.parent.mkdir(parents=True, exist_ok=True)
            full_path.write_text(content, encoding="utf-8")

        return repo_root

    def test_exempt_and_allowlisted_files_pass(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = self.setup_temp_repo(
                temp_dir,
                files={
                    "AGENTS.md": "# Agents\n",
                    "README.md": "# Readme\n",
                    "CHANGELOG.md": "# Changelog\n",
                    "cortex/SECURITY.md": "# Security\n",
                    "docs/api-security-v0.2.4.md": "# Historical\n",
                    "docs/valid-doc.md": "# Valid\n",
                    "docs/LEGACY_DOC.md": "# Legacy\n",
                },
                allowlist=("docs/LEGACY_DOC.md",),
            )

            kebab_result = subprocess.run(
                ["bash", str(repo_root / "tools" / "check-kebab-case.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(kebab_result.returncode, 0, kebab_result.stdout + kebab_result.stderr)
            self.assertIn("OK: All markdown filenames are kebab-case", kebab_result.stdout)

            lint_result = subprocess.run(
                ["bash", str(repo_root / "scripts" / "lint-docs.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(lint_result.returncode, 0, lint_result.stdout + lint_result.stderr)
            self.assertIn("OK: All documentation lint checks passed", lint_result.stdout)

    def test_new_non_kebab_case_file_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = self.setup_temp_repo(
                temp_dir,
                files={
                    "docs/valid-doc.md": "# Valid\n",
                    "docs/NEW_BAD_NAME.md": "# Bad\n",
                    "spec/docs/NEW_SPEC.md": "# Bad spec\n",
                    "docs/CamelCase.md": "# CamelCase\n",
                },
            )

            kebab_result = subprocess.run(
                ["bash", str(repo_root / "tools" / "check-kebab-case.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(kebab_result.returncode, 0, kebab_result.stdout + kebab_result.stderr)
            self.assertIn("VIOLATION: docs/NEW_BAD_NAME.md", kebab_result.stdout)
            self.assertIn("VIOLATION: spec/docs/NEW_SPEC.md", kebab_result.stdout)
            self.assertIn("VIOLATION: docs/CamelCase.md", kebab_result.stdout)
            self.assertIn("VIOLATIONS: 3 file(s) not using kebab-case", kebab_result.stdout)

            lint_result = subprocess.run(
                ["bash", str(repo_root / "scripts" / "lint-docs.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(lint_result.returncode, 0, lint_result.stdout + lint_result.stderr)
            self.assertIn("VIOLATION: docs/NEW_BAD_NAME.md", lint_result.stdout)
            self.assertIn("FAIL: Documentation lint errors found", lint_result.stdout)

    def test_stale_allowlist_entry_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = self.setup_temp_repo(
                temp_dir,
                files={
                    "docs/valid-doc.md": "# Valid\n",
                },
                allowlist=("docs/REMOVED_LEGACY.md",),
            )

            kebab_result = subprocess.run(
                ["bash", str(repo_root / "tools" / "check-kebab-case.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(kebab_result.returncode, 0, kebab_result.stdout + kebab_result.stderr)
            self.assertIn("STALE ALLOWLIST: docs/REMOVED_LEGACY.md", kebab_result.stdout)

            lint_result = subprocess.run(
                ["bash", str(repo_root / "scripts" / "lint-docs.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(lint_result.returncode, 0, lint_result.stdout + lint_result.stderr)
            self.assertIn("STALE ALLOWLIST: docs/REMOVED_LEGACY.md", lint_result.stdout)
            self.assertIn("FAIL: Documentation lint errors found", lint_result.stdout)

    def test_lint_docs_runs_without_execute_bits(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = self.setup_temp_repo(
                temp_dir,
                files={
                    "docs/valid-doc.md": "# Valid\n",
                },
                chmod_non_executable=True,
            )

            lint_result = subprocess.run(
                ["bash", str(repo_root / "scripts" / "lint-docs.sh")],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(lint_result.returncode, 0, lint_result.stdout + lint_result.stderr)
            self.assertIn("OK: All documentation lint checks passed", lint_result.stdout)


if __name__ == "__main__":
    unittest.main()
