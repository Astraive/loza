"""Contract tests for the aggregate conformance wrapper."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SPEC_DIR = Path(__file__).resolve().parents[1]
RUN_SDK_WRAPPER = SPEC_DIR.parent / "conformance" / "run-sdk.sh"
RUN_ALL_WRAPPER = SPEC_DIR.parent / "conformance" / "run-all.sh"
RESULTS_DIR = RUN_ALL_WRAPPER.parent / "results"
SDK_CHOICES = ("all", "go", "python", "rust", "javascript", "lql")


class TestConformanceWrapperCLI(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.temp_path = Path(self.temp_dir.name)
        real_python = subprocess.check_output(["which", "python3"], text=True).strip()

        self.call_log = self.temp_path / "calls"
        fake_python = self.temp_path / "python3"
        fake_python.write_text(
            "#!/usr/bin/env bash\n"
            'if [[ " $* " == *" --sdk "* ]]; then\n'
            '  printf \'%s\\n\' "$*" >> "$CALL_LOG"\n'
            "  printf '%s\\n' '{\"results\": [], \"summary\": {}}'\n"
            "  printf '%s\\n' 'runner progress' >&2\n"
            "  exit 0\n"
            "fi\n"
            'if [[ " $* " == *"/verify.py --json "* || " $* " == *" verify.py --json "* ]]; then\n'
            "  printf '%s\\n' '{\"summary\": {}}'\n"
            "  exit 0\n"
            "fi\n"
            'exec "$REAL_PYTHON" "$@"\n'
        )
        fake_python.chmod(0o755)
        fake_go = self.temp_path / "go"
        fake_go.write_text(
            "#!/usr/bin/env bash\n"
            'printf \'%s\\n\' \'{"Action":"pass","Test":"stub"}\'\n'
        )
        fake_go.chmod(0o755)
        self.env = os.environ.copy()
        self.env.update(
            PATH=f"{self.temp_path}{os.pathsep}{self.env['PATH']}",
            PYTHON_BIN="python3",
            CALL_LOG=str(self.call_log),
            REAL_PYTHON=real_python,
        )
        self.artifacts_before = set(RESULTS_DIR.glob("*.json"))
        self.addCleanup(self.remove_created_artifacts)

    def remove_created_artifacts(self):
        for artifact in set(RESULTS_DIR.glob("*.json")) - self.artifacts_before:
            artifact.unlink(missing_ok=True)

    def run_sdk_wrapper(self, *args):
        return subprocess.run(
            ["bash", str(RUN_SDK_WRAPPER), *args],
            cwd=RUN_SDK_WRAPPER.parent.parent,
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_supported_sdk_choices_are_forwarded_and_saved_as_json(self):
        for sdk in SDK_CHOICES:
            with self.subTest(sdk=sdk):
                result = self.run_sdk_wrapper("--sdk", sdk)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertIn("=== SDK Conformance ===", result.stderr)
                call = self.call_log.read_text().splitlines()[-1].split()
                self.assertEqual(call[1:], ["--sdk", sdk, "--verbose", "--json"])
                expected_prefix = (
                    "sdk-conformance-" if sdk == "all" else f"sdk-{sdk}-conformance-"
                )
                artifact = next(
                    path
                    for path in set(RESULTS_DIR.glob("*.json")) - self.artifacts_before
                    if path.name.startswith(expected_prefix)
                )
                self.assertTrue(artifact.name.startswith(expected_prefix))
                if sdk == "all":
                    self.assertRegex(
                        artifact.name, r"^sdk-conformance-\d{8}T\d{6}Z\.json$"
                    )
                self.assertEqual(
                    json.loads(artifact.read_text()), {"results": [], "summary": {}}
                )

    def test_unsupported_sdk_aliases_are_rejected(self):
        for sdk in ("py", "rs", "js"):
            with self.subTest(sdk=sdk):
                result = self.run_sdk_wrapper("--sdk", sdk)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Unknown SDK", result.stderr)
        self.assertFalse(self.call_log.exists())

    def test_run_all_preserves_runner_progress_and_json_artifact(self):
        result = subprocess.run(
            ["bash", str(RUN_ALL_WRAPPER)],
            cwd=RUN_ALL_WRAPPER.parent.parent,
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertIn("=== LOZA Conformance Suite ===", result.stderr)
        self.assertIn("runner progress", result.stderr)
        artifact = next(
            path
            for path in set(RESULTS_DIR.glob("sdk-conformance-*.json"))
            - self.artifacts_before
        )
        self.assertEqual(
            json.loads(artifact.read_text()), {"results": [], "summary": {}}
        )


if __name__ == "__main__":
    unittest.main()
