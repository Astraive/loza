#!/usr/bin/env python3
"""Unit tests for bench/lib/check-benchstat.py."""
import subprocess
import sys
import unittest
from pathlib import Path

CHECKER = Path(__file__).with_name("check-benchstat.py")

SAMPLE_PASS = """\
goos: linux
goarch: amd64
pkg: github.com/astraive/loza/collector/bench
cpu: Intel(R) Xeon(R) CPU @ 2.30GHz
                        │ base.txt │        head.txt        │
                        │  sec/op  │  sec/op   vs base      │
IngestParseJSON-4        23.74µ ± 2%   24.10µ ± 2%   ~ (p=0.421 n=5)
IngestParseJSONArray-4   549.3µ ± 3%   520.0µ ± 2%  -5.33% (p=0.008 n=5)
geomean                  114.2µ        111.9µ       -2.01%

                        │ base.txt │        head.txt        │
                        │ allocs/op │ allocs/op  vs base    │
IngestParseJSON-4        70.00 ± 0%    70.00 ± 0%   ~ (p=1.000 n=5)
IngestParseJSONArray-4   143.0 ± 0%    145.0 ± 0%  +1.40% (p=0.008 n=5)
geomean                  100.0         100.7       +0.70%
"""

SAMPLE_TIME_REGRESSION = """\
                        │ base.txt │        head.txt        │
                        │  sec/op  │  sec/op   vs base      │
IngestParseJSON-4        23.74µ ± 2%   29.00µ ± 2%  +22.16% (p=0.008 n=5)
"""

SAMPLE_ALLOCS_REGRESSION = """\
                        │ base.txt │        head.txt        │
                        │ allocs/op │ allocs/op  vs base    │
IngestParseJSON-4        70.00 ± 0%    80.00 ± 0%  +14.29% (p=0.008 n=5)
"""

SAMPLE_INSIGNIFICANT_REGRESSION = """\
                        │ base.txt │        head.txt        │
                        │  sec/op  │  sec/op   vs base      │
IngestParseJSON-4        23.74µ ± 2%   30.00µ ± 9%  +26.37% (p=0.151 n=5)
"""


class CheckBenchstatTests(unittest.TestCase):
    def run_checker(self, text, extra_args=None):
        cmd = [sys.executable, str(CHECKER), "-"]
        if extra_args:
            cmd.extend(extra_args)
        return subprocess.run(
            cmd,
            input=text,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_passing_comparison(self):
        proc = self.run_checker(SAMPLE_PASS)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("Benchstat gate passed", proc.stdout)

    def test_significant_time_regression_fails(self):
        proc = self.run_checker(SAMPLE_TIME_REGRESSION)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("IngestParseJSON-4", proc.stderr)
        self.assertIn("sec/op", proc.stderr)

    def test_significant_allocs_regression_fails(self):
        proc = self.run_checker(SAMPLE_ALLOCS_REGRESSION)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("IngestParseJSON-4", proc.stderr)
        self.assertIn("allocs/op", proc.stderr)

    def test_statistically_insignificant_regression_is_ignored(self):
        proc = self.run_checker(SAMPLE_INSIGNIFICANT_REGRESSION)
        self.assertEqual(proc.returncode, 0, proc.stderr)


if __name__ == "__main__":
    unittest.main()
