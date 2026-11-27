"""Tests for CI shell wrappers without running benchmarks or conformance suites."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path


_SCRIPTS_DIR = Path(__file__).resolve().parent


class CIWrapperTests(unittest.TestCase):
    def assert_wrapper_status_and_output(self, wrapper_name: str, child_path: str, results_path: str) -> None:
        for child_status in (0, 7):
            with self.subTest(wrapper=wrapper_name, child_status=child_status):
                with tempfile.TemporaryDirectory() as temporary_directory:
                    repo_root = Path(temporary_directory)
                    wrapper_dir = repo_root / "scripts"
                    wrapper_dir.mkdir()
                    wrapper = wrapper_dir / wrapper_name
                    wrapper.write_bytes((_SCRIPTS_DIR / wrapper_name).read_bytes())

                    child = repo_root / child_path
                    child.parent.mkdir(parents=True)
                    child.write_text(f"#!/usr/bin/env bash\nexit {child_status}\n")
                    child.chmod(0o755)

                    output_path = repo_root / "github_output"
                    environment = os.environ.copy()
                    environment["GITHUB_OUTPUT"] = str(output_path)
                    completed = subprocess.run(
                        ["bash", str(wrapper)],
                        env=environment,
                        capture_output=True,
                        text=True,
                        check=False,
                    )

                    self.assertEqual(completed.returncode, child_status, completed.stderr)
                    self.assertEqual(
                        output_path.read_text().splitlines(),
                        [
                            f"results_dir={repo_root / results_path}",
                            f"exit_code={child_status}",
                        ],
                    )

    def test_bench_wrapper_records_child_status(self) -> None:
        self.assert_wrapper_status_and_output(
            "ci-bench.sh", "bench/run-all.sh", "bench/results"
        )

    def test_conformance_wrapper_records_child_status(self) -> None:
        self.assert_wrapper_status_and_output(
            "ci-conformance.sh", "conformance/run-all.sh", "conformance/results"
        )


if __name__ == "__main__":
    unittest.main()
