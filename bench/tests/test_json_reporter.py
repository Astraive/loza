"""Regression tests for the public shell API of the benchmark JSON reporter."""

import json
import subprocess
from pathlib import Path

import pytest

REPORTER_PATH = Path(__file__).resolve().parents[1] / "lib" / "json-reporter.sh"


def _run_suite(result_call=""):
    script = f'''
source {json.dumps(str(REPORTER_PATH))}
date() {{ printf '2026-01-02T03:04:05Z'; }}
bench_begin suite component
{result_call}
bench_end
'''
    completed = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, check=True
    )
    return json.loads(completed.stdout)


def test_empty_suite_has_empty_results_and_zero_summary():
    report = _run_suite()

    assert report["results"] == []
    assert report["summary"] == {"total": 0, "passed": 0, "failed": 0}


def test_one_success_result_is_appended():
    report = _run_suite('bench_result "works" 10 2.5 true 4 1')

    assert report["results"] == [
        {
            "name": "works",
            "iterations": 10,
            "ns_per_op": 2.5,
            "bytes_per_op": 4,
            "allocs_per_op": 1,
            "pass": True,
        }
    ]
    assert report["summary"] == {"total": 1, "passed": 1, "failed": 0}


def test_one_failure_result_is_appended():
    report = _run_suite('bench_result "fails" 3 7 false')

    assert report["results"] == [
        {
            "name": "fails",
            "iterations": 3,
            "ns_per_op": 7,
            "bytes_per_op": 0,
            "allocs_per_op": 0,
            "pass": False,
        }
    ]
    assert report["summary"] == {"total": 1, "passed": 0, "failed": 1}


def test_apostrophes_in_metadata_and_result_names_remain_valid_json():
    script = f'''
source {json.dumps(str(REPORTER_PATH))}
date() {{ printf '2026-01-02T03:04:05Z'; }}
bench_begin "it's" "component's"
bench_result "it's alive" 1 2 true
bench_end
'''
    completed = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True, check=True
    )
    report = json.loads(completed.stdout)

    assert report["suite"] == "it's"
    assert report["component"] == "component's"
    assert report["results"][0]["name"] == "it's alive"


@pytest.mark.parametrize("invalid_constant", ["NaN", "Infinity", "-Infinity"])
def test_non_json_numeric_constants_are_rejected_without_output(invalid_constant):
    script = f'''
source {json.dumps(str(REPORTER_PATH))}
date() {{ printf '2026-01-02T03:04:05Z'; }}
bench_begin suite component
if bench_result "works" 1 {invalid_constant} true; then
    exit 1
fi
test "$_BENCH_RESULTS" = '[]'
'''
    completed = subprocess.run(
        ["bash", "-c", script], capture_output=True, text=True
    )

    assert completed.returncode == 0
    assert completed.stdout == ""
    assert f"Invalid JSON constant: {invalid_constant}" in completed.stderr
