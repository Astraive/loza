"""Regression tests for conformance runner subprocess timeouts."""

import io
import json
import subprocess
import sys
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

spec_dir = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(spec_dir / "conformance"))

import runner  # noqa: E402


def _check(*command):
    return runner.Check(
        sdk="python",
        group="timeout_probe",
        command=tuple(command),
        cwd=Path(__file__).resolve().parent,
        description="timeout regression probe",
    )


class TestRunCheckTimeout(unittest.TestCase):
    def test_hung_command_is_reported_as_a_failure_with_a_reason(self):
        check = _check(sys.executable, "-c", "import time; time.sleep(30)")
        started = time.perf_counter()
        result = runner._run_check(check, verbose=False, timeout=0.25)
        elapsed = time.perf_counter() - started

        self.assertLess(elapsed, 5.0, "the hung command was not stopped by the timeout")
        self.assertFalse(result.passed)
        self.assertEqual(result.returncode, runner.TIMEOUT_RETURN_CODE)
        self.assertIn("timed out", result.stderr)
        self.assertLessEqual(result.duration_s, 5.0)

    def test_timeout_normalizes_bytes_and_text_partial_output(self):
        check = _check(sys.executable, "-c", "pass")
        timeout = subprocess.TimeoutExpired(
            cmd=check.command,
            timeout=1.0,
            output=b"partial\xff",
            stderr="text stderr \t",
        )
        with (
            mock.patch.object(runner.subprocess, "run", side_effect=timeout),
            mock.patch.object(
                runner.locale, "getpreferredencoding", return_value="utf-8"
            ),
        ):
            result = runner._run_check(check, verbose=False, timeout=1.0)

        self.assertEqual(result.stdout, "partial\ufffd")
        self.assertIn("timed out after 1s", result.stderr)
        self.assertTrue(result.stderr.endswith("text stderr \t"))

    def test_timeout_preserves_output_from_each_stream(self):
        cases = (
            (
                "stdout",
                "import time; print('partial stdout', flush=True); time.sleep(30)",
                "partial stdout\n",
                None,
            ),
            (
                "stderr",
                (
                    "import sys, time; "
                    "print('partial stderr', file=sys.stderr, flush=True); "
                    "time.sleep(30)"
                ),
                "",
                "partial stderr\n",
            ),
            (
                "both",
                (
                    "import sys, time; "
                    "print('partial stdout', flush=True); "
                    "print('partial stderr', file=sys.stderr, flush=True); "
                    "time.sleep(30)"
                ),
                "partial stdout\n",
                "partial stderr\n",
            ),
            (
                "crlf",
                (
                    "import sys, time; "
                    "sys.stdout.buffer.write(b'partial stdout' + bytes((13, 10))); "
                    "sys.stdout.flush(); "
                    "sys.stderr.buffer.write(b'partial stderr' + bytes((13, 10))); "
                    "sys.stderr.flush(); "
                    "time.sleep(30)"
                ),
                "partial stdout\n",
                "partial stderr\n",
            ),
        )
        for stream, command, expected_stdout, expected_stderr in cases:
            with self.subTest(stream=stream):
                result = runner._run_check(
                    _check(sys.executable, "-c", command),
                    verbose=False,
                    timeout=0.5,
                )
                self.assertFalse(result.passed)
                self.assertEqual(result.returncode, runner.TIMEOUT_RETURN_CODE)
                self.assertEqual(result.stdout, expected_stdout)
                expected_result_stderr = "timed out after 0.5s"
                if expected_stderr is not None:
                    expected_result_stderr += f"\n{expected_stderr}"
                self.assertEqual(result.stderr, expected_result_stderr)

    def test_timeout_normalizes_bytes_and_text_output(self):
        check = _check(sys.executable, "-c", "pass")
        for output in (b"partial output", "partial output"):
            with self.subTest(output_type=type(output).__name__):
                with mock.patch.object(runner.subprocess, "run") as run:
                    run.side_effect = subprocess.TimeoutExpired(
                        cmd=check.command,
                        timeout=1.0,
                        output=output,
                        stderr=output,
                    )
                    result = runner._run_check(check, verbose=False, timeout=1.0)

                self.assertFalse(result.passed)
                self.assertEqual(result.returncode, runner.TIMEOUT_RETURN_CODE)
                self.assertEqual(result.stdout, "partial output")
                self.assertEqual(result.stderr, "timed out after 1s\npartial output")

    def test_fast_command_still_passes(self):
        result = runner._run_check(
            _check(sys.executable, "-c", "print('ok')"),
            verbose=False,
            timeout=5.0,
        )
        self.assertTrue(result.passed)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout.strip(), "ok")

    def test_timeout_is_passed_to_subprocess(self):
        check = _check(sys.executable, "-c", "pass")
        with mock.patch.object(runner.subprocess, "run") as run:
            run.return_value = subprocess.CompletedProcess(args=(), returncode=0, stdout="", stderr="")
            runner._run_check(check, verbose=False, timeout=12.5)
        self.assertEqual(run.call_args.kwargs["timeout"], 12.5)

    def test_lql_check_drops_only_ambient_api_key(self):
        env = {
            "LOZA_API_KEY": "ambient-token",
            "LOZA_TEST_COLLECTOR_URL": "http://127.0.0.1:12345",
            "LOZA_COLLECTOR_API_KEY": "collector-token",
            "LOZA_TEST_COLLECTOR_ADMIN_KEY": "admin-token",
            "UNRELATED_SETTING": "preserved",
        }
        check = runner.Check(
            sdk="lql",
            group="lql",
            command=("go", "test", "./..."),
            cwd=Path("/tmp"),
            description="standalone LQL client",
        )
        with (
            mock.patch.dict(runner.os.environ, env, clear=True),
            mock.patch.object(runner.subprocess, "run") as run,
        ):
            run.return_value = subprocess.CompletedProcess(args=(), returncode=0, stdout="", stderr="")
            runner._run_check(check, verbose=False, timeout=1.0)

        self.assertEqual(
            run.call_args.kwargs["env"],
            {key: value for key, value in env.items() if key != "LOZA_API_KEY"},
        )

    def test_go_unit_check_drops_only_ambient_api_key(self):
        env = {
            "LOZA_API_KEY": "ambient-token",
            "LOZA_TEST_COLLECTOR_URL": "http://127.0.0.1:12345",
            "LOZA_COLLECTOR_API_KEY": "collector-token",
            "LOZA_TEST_COLLECTOR_ADMIN_KEY": "admin-token",
            "UNRELATED_SETTING": "preserved",
        }
        check = runner.Check(
            sdk="go",
            group="sampling",
            command=("go", "test", "./src/core"),
            cwd=Path("/tmp"),
            description="Go unit check",
        )
        with (
            mock.patch.dict(runner.os.environ, env, clear=True),
            mock.patch.object(runner.subprocess, "run") as run,
        ):
            run.return_value = subprocess.CompletedProcess(args=(), returncode=0, stdout="", stderr="")
            runner._run_check(check, verbose=False, timeout=1.0)

        self.assertEqual(
            run.call_args.kwargs["env"],
            {key: value for key, value in env.items() if key != "LOZA_API_KEY"},
        )

    def test_go_collector_integration_keeps_collector_environment(self):
        env = {
            "LOZA_API_KEY": "ambient-token",
            "LOZA_TEST_COLLECTOR_URL": "http://127.0.0.1:12345",
            "LOZA_COLLECTOR_API_KEY": "collector-token",
            "LOZA_TEST_COLLECTOR_ADMIN_KEY": "admin-token",
            "UNRELATED_SETTING": "preserved",
        }
        check = runner.Check(
            sdk="go",
            group="collector_integration",
            command=("go", "test", "."),
            cwd=Path("/tmp"),
            description="Go collector integration",
        )
        with (
            mock.patch.dict(runner.os.environ, env, clear=True),
            mock.patch.object(runner.subprocess, "run") as run,
        ):
            run.return_value = subprocess.CompletedProcess(args=(), returncode=0, stdout="", stderr="")
            runner._run_check(check, verbose=False, timeout=1.0)
            self.assertIsNone(run.call_args.kwargs["env"])
            self.assertEqual(runner.os.environ["LOZA_API_KEY"], env["LOZA_API_KEY"])
            self.assertEqual(
                runner.os.environ["LOZA_TEST_COLLECTOR_URL"],
                env["LOZA_TEST_COLLECTOR_URL"],
            )

    def test_non_lql_check_keeps_inherited_environment(self):
        py_check = _check(sys.executable, "-c", "pass")
        js_check = runner.Check(
            sdk="js",
            group="timeout_probe",
            command=("bun", "test"),
            cwd=Path("/tmp"),
            description="JS check",
        )
        with (
            mock.patch.dict(runner.os.environ, {"LOZA_API_KEY": "ambient-token"}, clear=True),
            mock.patch.object(runner.subprocess, "run") as run,
        ):
            run.return_value = subprocess.CompletedProcess(args=(), returncode=0, stdout="", stderr="")
            runner._run_check(py_check, verbose=False, timeout=1.0)
            self.assertEqual(
                run.call_args.kwargs["env"],
                {
                    "LOZA_API_KEY": "ambient-token",
                    "PYTHONPATH": str(runner.WORKSPACE_ROOT / "sdks" / "py" / "src"),
                },
            )

            runner._run_check(js_check, verbose=False, timeout=1.0)
            self.assertIsNone(run.call_args.kwargs["env"])

    def test_rust_check_keeps_unmodified_inherited_environment(self):
        check = runner.Check(
            sdk="rust",
            group="timeout_probe",
            command=("cargo", "test"),
            cwd=Path(__file__).resolve().parent,
            description="rust inherited env probe",
        )
        with (
            mock.patch.dict(runner.os.environ, {"LOZA_API_KEY": "ambient-token"}, clear=True),
            mock.patch.object(runner.subprocess, "run") as run,
        ):
            run.return_value = subprocess.CompletedProcess(args=(), returncode=0, stdout="", stderr="")
            runner._run_check(check, verbose=False, timeout=1.0)

        self.assertIsNone(run.call_args.kwargs["env"])

    def test_json_timeout_with_partial_bytes_emits_parseable_report(self):
        check = runner.Check(
            sdk="go",
            group="timeout_probe",
            command=(sys.executable, "-c", "print('unused')"),
            cwd=Path(__file__).resolve().parent,
            description="timeout JSON regression probe",
        )
        timeout = subprocess.TimeoutExpired(
            cmd=check.command,
            timeout=0.1,
            output=b"partial stdout \xc3\xa9\n",
            stderr=b"partial stderr\n",
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [check]}),
            mock.patch.object(sys, "argv", ["runner.py", "--sdk", "go", "--verbose", "--json"]),
            mock.patch.object(runner.subprocess, "run", side_effect=timeout),
            mock.patch.object(runner, "_check_timeout_seconds", return_value=0.1),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()

        self.assertEqual(exit_code, 1)
        payload = json.loads(stdout.getvalue())
        self.assertEqual(
            payload["summary"],
            {"total": 1, "passed": 0, "failed": 1, "skipped": 0},
        )
        self.assertEqual(payload["checks"][0]["stdout"], "partial stdout é\n")
        self.assertIn("timed out after 0.1s", payload["checks"][0]["stderr"])
        self.assertIn("partial stderr", payload["checks"][0]["stderr"])
        self.assertIn("partial stdout é", stderr.getvalue())
        self.assertIn("partial stderr", stderr.getvalue())

    def test_json_missing_executable_emits_parseable_failed_report(self):
        check = runner.Check(
            sdk="go",
            group="launch_probe",
            command=("/nonexistent/loza-sdk-tool",),
            cwd=Path(__file__).resolve().parent,
            description="missing executable JSON regression probe",
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [check]}),
            mock.patch.object(
                sys, "argv", ["runner.py", "--sdk", "go", "--json"]
            ),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()

        self.assertEqual(exit_code, 1)
        payload = json.loads(stdout.getvalue())
        self.assertEqual(
            payload["summary"],
            {"total": 1, "passed": 0, "failed": 1, "skipped": 0},
        )
        result = payload["checks"][0]
        self.assertFalse(result["passed"])
        self.assertEqual(result["returncode"], 127)
        self.assertIn("loza-sdk-tool", result["stderr"])
        self.assertIn("loza-sdk-tool", stderr.getvalue())

    def test_sdk_probe_also_bounds_its_subprocess(self):
        with mock.patch.object(runner.subprocess, "run") as run:
            run.side_effect = subprocess.TimeoutExpired(cmd=["python"], timeout=1.0)
            self.assertFalse(runner._is_python_sdk_installed())
        self.assertEqual(run.call_args.kwargs["timeout"], runner.PROBE_TIMEOUT_SECONDS)


if __name__ == "__main__":
    unittest.main()
