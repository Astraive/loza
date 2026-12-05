"""Regression tests for the documentation link checker."""

from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


CHECKER = Path(__file__).with_name("check-doc-links.sh")


class CheckDocLinksTests(unittest.TestCase):
    def run_checker(self, markdown: str, targets: tuple[str, ...] = ()) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as temp_dir:
            repo_root = Path(temp_dir)
            tools_dir = repo_root / "tools"
            docs_dir = repo_root / "docs"
            tools_dir.mkdir()
            docs_dir.mkdir()
            shutil.copy2(CHECKER, tools_dir / CHECKER.name)
            (docs_dir / "readme.md").write_text(markdown, encoding="utf-8")
            for target in targets:
                (docs_dir / target).write_text("target", encoding="utf-8")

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

    def test_heading_before_valid_link_is_ordinary_text(self) -> None:
        result = self.run_checker("# Heading\n[target](target.txt)\n", ("target.txt",))

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Checked 1 links", result.stdout)
        self.assertIn("OK: All links valid", result.stdout)


if __name__ == "__main__":
    unittest.main()
