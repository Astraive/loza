"""Regression tests for skipped-check accounting in conformance/runner.py.

A skipped check never executes, so it must not be reported as a pass. Before
the fix, ``_skip_result`` hard-coded ``passed=True``, the JSON summary counted
skips as passes, and a fully skipped run exited 0 with zero tests executed.
"""

import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest import mock

SPEC_DIR = Path(__file__).resolve().parents[1]
RUNNER_PATH = SPEC_DIR / "conformance" / "runner.py"


def _load_runner():
    spec = spec_from_file_location("loza_conformance_runner", RUNNER_PATH)
    module = module_from_spec(spec)
    # Dataclasses resolve string annotations via sys.modules on Python 3.14+.
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(spec.name, None)
        raise
    return module


runner = _load_runner()


def _check(group):
    return runner.Check("go", group, ("go", "test", "."), Path("/tmp"), "test check")


def _passed_result(check):
    # Constructing without the new skipped/skip_reason fields stays valid.
    return runner.CheckResult(
        sdk=check.sdk,
        group=check.group,
        description=check.description,
        command=check.command,
        cwd=str(check.cwd),
        passed=True,
        returncode=0,
        duration_s=0.0,
        stdout="",
        stderr="",
    )


class TestSkippedCheckAccounting(unittest.TestCase):
    def test_skip_result_is_explicitly_skipped_and_not_a_pass(self):
        with redirect_stdout(io.StringIO()):
            result = runner._skip_result(
                _check("collector_integration"), "no collector"
            )
        self.assertTrue(result.skipped)
        self.assertFalse(result.passed)
        self.assertEqual(result.skip_reason, "no collector")

    def test_json_summary_separates_skipped_from_passed(self):
        passed = _passed_result(_check("state_machine"))
        with redirect_stdout(io.StringIO()):
            skipped = runner._skip_result(
                _check("collector_integration"), "no collector"
            )

        out = io.StringIO()
        with redirect_stdout(out):
            runner._print_json([passed, skipped])
        payload = json.loads(out.getvalue())

        self.assertEqual(
            payload["summary"],
            {"total": 2, "passed": 1, "failed": 0, "skipped": 1},
        )
        self.assertFalse(payload["checks"][1]["passed"])
        self.assertTrue(payload["checks"][1]["skipped"])
        self.assertEqual(payload["checks"][1]["skip_reason"], "no collector")

    def test_all_skipped_run_exits_nonzero(self):
        skip_check = _check("collector_integration")
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [skip_check]}),
            mock.patch.object(runner, "_is_collector_reachable", return_value=False),
            mock.patch.object(
                sys,
                "argv",
                ["runner.py", "--sdk", "go", "--group", "collector_integration"],
            ),
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            exit_code = runner.main()
        self.assertEqual(exit_code, 1)

    def test_partial_skip_warns_but_succeeds_when_executed_checks_pass(self):
        pass_check = _check("state_machine")
        skip_check = _check("collector_integration")
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [pass_check, skip_check]}),
            mock.patch.object(
                runner, "_run_check", return_value=_passed_result(pass_check)
            ),
            mock.patch.object(runner, "_is_collector_reachable", return_value=False),
            mock.patch.object(
                sys, "argv", ["runner.py", "--sdk", "go", "--group", "all"]
            ),
            redirect_stdout(io.StringIO()),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()
        self.assertEqual(exit_code, 0)
        self.assertIn("WARNING", stderr.getvalue())
        self.assertIn("no collector", stderr.getvalue())

    def test_fail_on_skip_exits_nonzero_on_partial_skip(self):
        pass_check = _check("state_machine")
        skip_check = _check("collector_integration")
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [pass_check, skip_check]}),
            mock.patch.object(
                runner, "_run_check", return_value=_passed_result(pass_check)
            ),
            mock.patch.object(runner, "_is_collector_reachable", return_value=False),
            mock.patch.object(
                sys,
                "argv",
                ["runner.py", "--sdk", "go", "--group", "all", "--fail-on-skip"],
            ),
            redirect_stdout(io.StringIO()),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()
        self.assertEqual(exit_code, 1)
        self.assertIn("ERROR", stderr.getvalue())
        self.assertIn("--fail-on-skip", stderr.getvalue())

    def test_fail_on_skip_succeeds_when_no_checks_skip(self):
        pass_check = _check("state_machine")
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [pass_check]}),
            mock.patch.object(
                runner, "_run_check", return_value=_passed_result(pass_check)
            ),
            mock.patch.object(
                sys,
                "argv",
                ["runner.py", "--sdk", "go", "--group", "all", "--fail-on-skip"],
            ),
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            exit_code = runner.main()
        self.assertEqual(exit_code, 0)

    def test_json_main_writes_only_json_to_stdout(self):
        check = runner.Check(
            "go",
            "state_machine",
            (sys.executable, "-c", "print('ok')"),
            Path(__file__).resolve().parent,
            "finite stdout regression probe",
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [check]}),
            mock.patch.object(
                sys, "argv", ["runner.py", "--sdk", "go", "--verbose", "--json"]
            ),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()

        self.assertEqual(exit_code, 0)
        payload = json.loads(stdout.getvalue())
        self.assertEqual(
            payload["summary"], {"total": 1, "passed": 1, "failed": 0, "skipped": 0}
        )
        self.assertEqual(payload["checks"][0]["stdout"].strip(), "ok")
        self.assertIn("PASS", stderr.getvalue())
        self.assertIn("ok", stderr.getvalue())

    def test_json_skips_keep_stdout_parseable(self):
        skip_check = _check("collector_integration")
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [skip_check]}),
            mock.patch.object(runner, "_is_collector_reachable", return_value=False),
            mock.patch.object(
                sys,
                "argv",
                [
                    "runner.py",
                    "--sdk",
                    "go",
                    "--group",
                    "collector_integration",
                    "--json",
                ],
            ),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()

        self.assertEqual(exit_code, 1)
        payload = json.loads(stdout.getvalue())
        self.assertEqual(
            payload["summary"], {"total": 1, "passed": 0, "failed": 0, "skipped": 1}
        )
        self.assertTrue(payload["checks"][0]["skipped"])
        self.assertIn("SKIP", stderr.getvalue())

    def test_json_verbose_timeout_decodes_byte_streams(self):
        check = _check("state_machine")
        timeout = runner.subprocess.TimeoutExpired(
            check.command,
            0.5,
            output=b"timeout stdout\n",
            stderr=b"timeout stderr\n",
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with (
            mock.patch.object(runner, "SDK_GROUPS", {"go": [check]}),
            mock.patch.object(runner.subprocess, "run", side_effect=timeout),
            mock.patch.object(
                sys, "argv", ["runner.py", "--sdk", "go", "--verbose", "--json"]
            ),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            exit_code = runner.main()

        self.assertEqual(exit_code, 1)
        payload = json.loads(stdout.getvalue())
        result = payload["checks"][0]
        self.assertEqual(result["returncode"], runner.TIMEOUT_RETURN_CODE)
        self.assertIn("timeout stdout", result["stdout"])
        self.assertIn("timed out", result["stderr"])
        self.assertIn("timeout stderr", result["stderr"])
        self.assertIn("timeout stdout", stderr.getvalue())
        self.assertIn("timeout stderr", stderr.getvalue())


class TestLqlClientWorkspaceGate(unittest.TestCase):
    def _run_checks(self, standalone_repo_present, missing_client=None):
        with tempfile.TemporaryDirectory() as temp_dir:
            workspace = Path(temp_dir) / "loza"
            workspace.mkdir()
            standalone_lql_root = workspace.parent / "lql"
            cwd_by_command = {
                "cargo": standalone_lql_root / "clients" / "rust",
                "go": workspace / "clients" / "go",
                sys.executable: workspace / "clients" / "python",
                "bun": workspace / "clients" / "javascript",
            }
            if standalone_repo_present:
                standalone_lql_root.mkdir()
            for command, cwd in cwd_by_command.items():
                if command != missing_client and (
                    command != "cargo" or standalone_repo_present
                ):
                    cwd.mkdir(parents=True)

            checks = [
                replace(check, cwd=cwd_by_command[check.command[0]])
                for check in runner.SDK_GROUPS["lql"]
            ]
            executed = []
            results = []

            def run_check(check, verbose, timeout=None, json_output=False):
                executed.append(check.description)
                return _passed_result(check)
            def capture_results(check_results):
                results.extend(check_results)

            with (
                mock.patch.object(runner, "WORKSPACE_ROOT", workspace),
                mock.patch.object(runner, "SDK_GROUPS", {"lql": checks}),
                mock.patch.object(runner, "_run_check", side_effect=run_check),
                mock.patch.object(runner, "_print_json", side_effect=capture_results),
                mock.patch.object(
                    sys,
                    "argv",
                    ["runner.py", "--sdk", "lql", "--group", "lql", "--json"],
                ),
                redirect_stdout(io.StringIO()),
                redirect_stderr(io.StringIO()),
            ):
                exit_code = runner.main()

            return exit_code, executed, results

    def test_missing_sibling_skips_only_rust_client(self):
        exit_code, executed, results = self._run_checks(standalone_repo_present=False)
        checks = runner.SDK_GROUPS["lql"]
        rust_check = next(check for check in checks if check.command[0] == "cargo")

        self.assertEqual(exit_code, 0)
        self.assertEqual(
            executed,
            [check.description for check in checks if check is not rust_check],
        )
        skipped = [result for result in results if result.skipped]
        self.assertEqual(len(skipped), 1)
        self.assertEqual(skipped[0].description, rust_check.description)
        self.assertEqual(skipped[0].skip_reason, "standalone LQL repository unavailable")
        self.assertEqual(sum(result.passed for result in results), 3)

    def test_missing_client_directory_skips_only_that_check(self):
        checks = runner.SDK_GROUPS["lql"]
        for missing_command in ("cargo", "go", sys.executable, "bun"):
            with self.subTest(command=missing_command):
                exit_code, executed, results = self._run_checks(
                    standalone_repo_present=True, missing_client=missing_command
                )
                missing_check = next(
                    check for check in checks if check.command[0] == missing_command
                )

                self.assertEqual(exit_code, 0)
                self.assertEqual(
                    executed,
                    [
                        check.description
                        for check in checks
                        if check is not missing_check
                    ],
                )
                skipped = [result for result in results if result.skipped]
                self.assertEqual(len(skipped), 1)
                self.assertEqual(skipped[0].description, missing_check.description)
                self.assertEqual(
                    skipped[0].skip_reason,
                    f"LQL client directory unavailable: {skipped[0].cwd}",
                )
                self.assertEqual(sum(result.passed for result in results), 3)

    def test_all_client_directories_present_runs_four_checks(self):
        exit_code, executed, results = self._run_checks(standalone_repo_present=True)
        checks = runner.SDK_GROUPS["lql"]

        self.assertEqual(exit_code, 0)
        self.assertEqual(executed, [check.description for check in checks])
        self.assertEqual(len(results), 4)
        self.assertFalse(any(result.skipped for result in results))


if __name__ == "__main__":
    unittest.main()
