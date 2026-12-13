import contextlib
import importlib.util
import io
import re
import sys
import tempfile
import unittest
from pathlib import Path

spec_dir = Path(__file__).resolve().parents[1]
runner_path = spec_dir / "conformance" / "runner.py"

_runner_spec = importlib.util.spec_from_file_location("conformance_runner", runner_path)
runner = importlib.util.module_from_spec(_runner_spec)
sys.modules["conformance_runner"] = runner
_runner_spec.loader.exec_module(runner)

MATRIX_SDKS = ("go", "python", "rust", "javascript", "lql")
GROUP_COLUMN_WIDTH = 24


def _matrix_lines():
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        runner._print_matrix()
    return buffer.getvalue().splitlines()


class TestConformanceMatrixAlignment(unittest.TestCase):
    def test_header_and_rows_have_equal_width(self):
        lines = _matrix_lines()
        header = lines[0]
        for row in lines[2:]:
            self.assertEqual(len(row), len(header), f"row width mismatch: {row!r}")

    def test_data_cells_align_with_sdk_headers(self):
        lines = _matrix_lines()
        header = lines[0]
        # Right-hand boundary of each SDK label in the header.
        header_ends = [header.index(sdk) + len(sdk) for sdk in MATRIX_SDKS]

        for row in lines[2:]:
            # Data cells occupy the columns after the group label. Each cell
            # is one token ("yes" or "-") right-justified in its SDK column.
            data_cells = row[GROUP_COLUMN_WIDTH:]
            data_ends = [match.end() + GROUP_COLUMN_WIDTH
                         for match in re.finditer(r"yes|-", data_cells)]
            self.assertEqual(data_ends, header_ends, f"misaligned row: {row!r}")


class TestConformanceParityGate(unittest.TestCase):
    def test_javascript_groups_have_distinct_test_targets(self):
        js_checks = runner.SDK_GROUPS["javascript"]
        commands = [check.command for check in js_checks]
        self.assertEqual(
            len(commands),
            len(set(commands)),
            "JavaScript conformance groups must not repeat test targets",
        )

    def test_manifest_category_parity_is_100_percent(self):
        ok, report, errors = runner.check_sdk_category_parity()
        self.assertTrue(ok, f"Expected 100% parity, got errors: {errors}")
        categories = runner.manifest_fixture_categories()
        self.assertGreaterEqual(len(categories), 19)
        for sdk in runner.PARITY_SDKS:
            self.assertEqual(report[sdk]["covered"], len(categories))
            self.assertEqual(report[sdk]["coverage_pct"], 100.0)
            self.assertEqual(report[sdk]["missing"], [])

    def test_parity_gate_fails_when_sdk_misses_category(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            incomplete_runner = Path(tmpdir) / "incomplete_runner.py"
            incomplete_runner.write_text('manifest = "manifest.json"\nvalid = []\n', encoding="utf-8")
            patched_runners = dict(runner.SDK_GOLDEN_RUNNER_FILES)
            patched_runners["python"] = incomplete_runner

            ok, report, errors = runner.check_sdk_category_parity(runner_files=patched_runners)
            self.assertFalse(ok)
            self.assertLess(report["python"]["coverage_pct"], 100.0)
            self.assertTrue(any("python:" in err for err in errors))

    def test_parity_gate_fails_when_javascript_repeats_target(self):
        patched_groups = {
            sdk: list(checks) for sdk, checks in runner.SDK_GROUPS.items()
        }
        dup = patched_groups["javascript"][0]
        patched_groups["javascript"][1] = runner.Check(
            "javascript",
            "canonical_fields",
            dup.command,
            dup.cwd,
            "duplicate target",
        )
        ok, _report, errors = runner.check_sdk_category_parity(sdk_groups=patched_groups)
        self.assertFalse(ok)
        self.assertTrue(any("duplicates command" in err for err in errors))


if __name__ == "__main__":
    unittest.main()
