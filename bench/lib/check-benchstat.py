#!/usr/bin/env python3
"""Parse benchstat output and fail on statistically significant regressions."""
import argparse
import re
import sys


SECTION_RE = re.compile(r"^\s*│\s+.*│\s+.*│\s+vs base\s+│\s*$")
METRIC_HEADER_RE = re.compile(r"\b(sec/op|allocs/op|B/op)\b")
# Matches rows like:
# IngestParseJSON-4   23.74µ ± 2%   28.50µ ± 3%  +20.05% (p=0.008 n=5)
DELTA_RE = re.compile(
    r"([+-]?\d+(?:\.\d+)?)%\s+\(p=([0-9.eE+-]+)\s+n=(\d+)(?:\+\d+)?\)"
)


def parse_benchstat(text):
    """Extract (section, benchmark, delta_pct, p_value, samples) tuples from benchstat output."""
    current_section = None
    rows = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if "vs base" in line:
            m = METRIC_HEADER_RE.search(line)
            if m:
                current_section = m.group(1)
            else:
                current_section = None
            continue
        if current_section is None:
            continue
        if line.startswith("geomean") or line.startswith("pkg:") or line.startswith("goos:") or line.startswith("goarch:") or line.startswith("cpu:"):
            continue
        m = DELTA_RE.search(line)
        if not m:
            continue
        bench_name = line.split()[0]
        delta_pct = float(m.group(1))
        p_value = float(m.group(2))
        samples = int(m.group(3))
        rows.append({
            "metric": current_section,
            "benchmark": bench_name,
            "delta_pct": delta_pct,
            "p_value": p_value,
            "samples": samples,
        })
    return rows


def find_regressions(rows, max_time_regression, max_allocs_regression, alpha):
    regressions = []
    for row in rows:
        if row["p_value"] >= alpha:
            continue
        metric = row["metric"]
        delta = row["delta_pct"]
        if metric == "sec/op" and delta > max_time_regression:
            regressions.append({**row, "threshold": max_time_regression})
        elif metric == "allocs/op" and delta > max_allocs_regression:
            regressions.append({**row, "threshold": max_allocs_regression})
    return regressions


def main():
    parser = argparse.ArgumentParser(
        prog="check-benchstat.py",
        description="Gate CI on statistically significant benchstat regressions.",
    )
    parser.add_argument("benchstat_file", help="Path to benchstat output file (or '-' for stdin)")
    parser.add_argument(
        "--max-time-regression",
        type=float,
        default=15.0,
        help="Maximum allowed statistically significant sec/op regression percentage (default: 15)",
    )
    parser.add_argument(
        "--max-allocs-regression",
        type=float,
        default=5.0,
        help="Maximum allowed statistically significant allocs/op regression percentage (default: 5)",
    )
    parser.add_argument(
        "--alpha",
        type=float,
        default=0.05,
        help="Significance level threshold (default: 0.05)",
    )
    args = parser.parse_args()

    if args.benchstat_file == "-":
        text = sys.stdin.read()
    else:
        with open(args.benchstat_file, encoding="utf-8") as fh:
            text = fh.read()

    rows = parse_benchstat(text)
    regressions = find_regressions(
        rows,
        max_time_regression=args.max_time_regression,
        max_allocs_regression=args.max_allocs_regression,
        alpha=args.alpha,
    )

    if regressions:
        print("Performance regressions detected:", file=sys.stderr)
        for r in regressions:
            print(
                f"  FAIL {r['benchmark']} ({r['metric']}): "
                f"+{r['delta_pct']:.2f}% > +{r['threshold']:.2f}% (p={r['p_value']:.4g}, n={r['samples']})",
                file=sys.stderr,
            )
        sys.exit(1)

    print(
        f"Benchstat gate passed: {len(rows)} statistically compared rows checked "
        f"(limits: sec/op <= +{args.max_time_regression}%, allocs/op <= +{args.max_allocs_regression}%, p < {args.alpha})."
    )


if __name__ == "__main__":
    main()
