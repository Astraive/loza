#!/usr/bin/env python3
"""Regression tests for go test -json benchmark parsing and budget evaluation."""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parents[1]

PARSER = Path(__file__).with_name("parse-go-json.py")


class FakeGoProducer:
    """Emit the JSON event stream produced by go test -json."""

    def __init__(self, benchmark_output):
        self.benchmark_output = benchmark_output

    def output(self):
        return json.dumps({"Action": "output", "Output": self.benchmark_output}) + "\n"


class ParseGoJsonTests(unittest.TestCase):
    def parse(self, output, extra_args=None):
        producer = FakeGoProducer(output)
        cmd = [sys.executable, str(PARSER), "test-suite", "component", "timestamp"]
        if extra_args:
            cmd.extend(extra_args)
        return subprocess.run(
            cmd,
            input=producer.output(), capture_output=True, text=True, check=False,
        )

    def test_short_benchmark_without_memory_statistics(self):
        proc = self.parse("BenchmarkShort-8    1    42 ns/op\n")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        row = json.loads(proc.stdout)["results"][0]
        self.assertEqual(row, {
            "name": "BenchmarkShort-8", "iterations": 1,
            "ns_per_op": 42.0, "pass": True,
        })

    def test_bare_benchmark_header_lines_are_skipped(self):
        stream = (
            json.dumps({"Action": "output", "Output": "BenchmarkShort\n"}) + "\n"
            + json.dumps({"Action": "output", "Output": "BenchmarkShort-8    1    42 ns/op\n"}) + "\n"
        )
        proc = subprocess.run(
            [sys.executable, str(PARSER), "test-suite", "component", "timestamp"],
            input=stream, capture_output=True, text=True, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        results = json.loads(proc.stdout)["results"]
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["name"], "BenchmarkShort-8")

    def test_split_output_chunks_are_reassembled(self):
        stream = (
            json.dumps({"Action": "output", "Test": "BenchmarkSplit", "Output": "BenchmarkSplit-4     \t"}) + "\n"
            + json.dumps({"Action": "output", "Test": "BenchmarkSplit", "Output": "    500\t  1234 ns/op\t  1.5 roundtrips/batch\t  64 B/op\t  2 allocs/op\n"}) + "\n"
        )
        proc = subprocess.run(
            [sys.executable, str(PARSER), "test-suite", "component", "timestamp"],
            input=stream, capture_output=True, text=True, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        results = json.loads(proc.stdout)["results"]
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["name"], "BenchmarkSplit-4")
        self.assertEqual(results[0]["ns_per_op"], 1234.0)
        self.assertEqual(results[0]["custom_metrics"], {"roundtrips/batch": 1.5})

    def test_benchmark_with_memory_statistics(self):
        proc = self.parse("BenchmarkMemory-8 200 123.4 ns/op 2048 B/op 7 allocs/op\n")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        row = json.loads(proc.stdout)["results"][0]
        self.assertEqual(row["ns_per_op"], 123.4)
        self.assertEqual(row["bytes_per_op"], 2048)
        self.assertEqual(row["allocs_per_op"], 7)

    def test_benchmark_with_throughput_and_events_per_sec(self):
        proc = self.parse(
            "BenchmarkLoad-4 10 120000000 ns/op 0.12 MB/s 830.3 events/sec 1641819 B/op 39509 allocs/op\n"
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        row = json.loads(proc.stdout)["results"][0]
        self.assertEqual(row["mb_per_s"], 0.12)
        self.assertEqual(row["events_per_sec"], 830.3)
        self.assertEqual(row["bytes_per_op"], 1641819)
        self.assertEqual(row["allocs_per_op"], 39509)

    def test_custom_metrics_roundtrips_and_collector_units(self):
        proc = self.parse(
            "BenchmarkProcessBatchVsProcess/after_parallel_process_batch_100_events-4 "
            "100 2278871 ns/op 3.000 roundtrips/batch 38041 B/op 13 allocs/op\n"
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        row = json.loads(proc.stdout)["results"][0]
        self.assertEqual(row["ns_per_op"], 2278871.0)
        self.assertEqual(row["bytes_per_op"], 38041)
        self.assertEqual(row["allocs_per_op"], 13)
        self.assertEqual(row["custom_metrics"], {"roundtrips/batch": 3.0})

    def test_multiple_custom_metrics_and_fsyncs_per_event(self):
        stream = (
            FakeGoProducer(
                "BenchmarkHandleIngestDirectModeConcurrent/workers=4-4 "
                "190 602362 ns/op 1660 events/s 4.000 max-in-flight "
                "2.372 p50-ms 2.637 p99-ms 10104 B/op 84 allocs/op\n"
            ).output()
            + FakeGoProducer(
                "BenchmarkSpoolGroupCommitFsync-4 "
                "61 2298585 ns/op 0.1025 fsyncs/event 5145 B/op 77 allocs/op\n"
            ).output()
        )
        proc = subprocess.run(
            [sys.executable, str(PARSER), "collector-load", "collector", "timestamp"],
            input=stream, capture_output=True, text=True, check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        results = json.loads(proc.stdout)["results"]
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["custom_metrics"], {
            "events/s": 1660.0,
            "max-in-flight": 4.0,
            "p50-ms": 2.372,
            "p99-ms": 2.637,
        })
        self.assertEqual(results[0]["bytes_per_op"], 10104)
        self.assertEqual(results[0]["allocs_per_op"], 84)
        self.assertEqual(results[1]["custom_metrics"], {"fsyncs/event": 0.1025})
        self.assertEqual(results[1]["bytes_per_op"], 5145)
        self.assertEqual(results[1]["allocs_per_op"], 77)

    def test_unexpected_benchmark_format_is_reported(self):
        invalid_lines = [
            "BenchmarkMissingNs-8 1 42 ms/op 2048 B/op\n",
            "BenchmarkDangling-8 1 42 ns/op 2048\n",
            "BenchmarkNonNumeric-8 1 42 ns/op notanumber roundtrips/batch\n",
            "BenchmarkNaN-8 1 42 ns/op NaN roundtrips/batch\n",
            "BenchmarkInf-8 1 42 ns/op Inf roundtrips/batch\n",
            "BenchmarkNumericUnit-8 1 42 ns/op 2048 123\n",
            "BenchmarkPunctUnit-8 1 42 ns/op 2048 ///\n",
        ]
        for line in invalid_lines:
            with self.subTest(line=line.strip()):
                proc = self.parse(line)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("Go benchmark parse error", proc.stderr)

    def test_empty_benchmark_stream_is_not_success(self):
        proc = subprocess.run(
            [sys.executable, str(PARSER), "test-suite", "component", "timestamp"],
            input="{\"Action\":\"pass\"}\n", capture_output=True, text=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("no benchmark result rows", proc.stderr)

    def test_budget_violation_sets_pass_false_and_exits_nonzero(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            budget_path = Path(temp_dir) / "budgets.json"
            budget_path.write_text(json.dumps({
                "suites": {
                    "test-suite": {
                        "max_ns_per_op": 100.0,
                        "max_allocs_per_op": 5,
                    }
                }
            }), encoding="utf-8")

            proc = self.parse(
                "BenchmarkSlow-8 100 250.0 ns/op 2048 B/op 12 allocs/op\n",
                extra_args=["--budget", str(budget_path)],
            )
            self.assertNotEqual(proc.returncode, 0)
            payload = json.loads(proc.stdout)
            self.assertEqual(payload["summary"], {"total": 1, "passed": 0, "failed": 1})
            self.assertFalse(payload["results"][0]["pass"])
            self.assertEqual(len(payload["results"][0]["violations"]), 2)
            self.assertIn("Budget violation", proc.stderr)

    def test_budget_within_limits_passes(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            budget_path = Path(temp_dir) / "budgets.json"
            budget_path.write_text(json.dumps({
                "benchmarks": {
                    "BenchmarkFast": {
                        "max_ns_per_op": 500.0,
                        "max_allocs_per_op": 10,
                    }
                }
            }), encoding="utf-8")

            proc = self.parse(
                "BenchmarkFast-8 100 120.0 ns/op 64 B/op 2 allocs/op\n",
                extra_args=["--budget", str(budget_path)],
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            payload = json.loads(proc.stdout)
            self.assertEqual(payload["summary"], {"total": 1, "passed": 1, "failed": 0})
            self.assertTrue(payload["results"][0]["pass"])

    def test_collector_load_missing_benchmark_fails_without_allow_empty(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            bench_dir = root / "bench"
            lib_dir = bench_dir / "lib"
            lib_dir.mkdir(parents=True)
            (root / "collector").mkdir()
            (bench_dir / "run-collector.sh").write_text(
                (BENCH_DIR / "run-collector.sh").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (bench_dir / "budgets.json").write_text(
                (BENCH_DIR / "budgets.json").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (lib_dir / "parse-go-json.py").write_text(
                (BENCH_DIR / "lib" / "parse-go-json.py").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            (lib_dir / "json-reporter.sh").write_text(
                (BENCH_DIR / "lib" / "json-reporter.sh").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            bin_dir = root / "bin"
            bin_dir.mkdir()
            fake_go = bin_dir / "go"
            fake_go.write_text(
                r"""#!/usr/bin/env bash
case "$*" in
    *loza-collector*)
        printf '%s\n' '{"Action":"pass"}'
        ;;
    *)
        printf '%s\n' '{"Action":"output","Output":"BenchmarkFake-1 1 42 ns/op 8 B/op 1 allocs/op\n"}' '{"Action":"pass"}'
        ;;
esac
""",
                encoding="utf-8",
            )
            fake_go.chmod(0o755)
            env = os.environ.copy()
            env["PATH"] = f"{bin_dir}{os.pathsep}{env['PATH']}"
            proc = subprocess.run(
                ["bash", str(bench_dir / "run-collector.sh")],
                capture_output=True,
                check=False,
                env=env,
                text=True,
                timeout=10,
            )

            self.assertNotEqual(proc.returncode, 0, proc.stdout)
            self.assertIn("PASS: collector-bench", proc.stdout)
            self.assertIn("PASS: collector-ingest", proc.stdout)
            self.assertIn("PASS: collector-processing", proc.stdout)
            self.assertIn("PASS: collector-eventbus", proc.stdout)
            self.assertIn("PASS: collector-duckdb", proc.stdout)
            self.assertIn("PASS: collector-projection", proc.stdout)
            self.assertIn("PASS: collector-otlpconv", proc.stdout)
            self.assertIn("FAIL: collector-load", proc.stdout)


if __name__ == "__main__":
    unittest.main()
