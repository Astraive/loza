#!/usr/bin/env python3
"""Parse go test -json benchmark output into the benchmark result format."""
import argparse
import json
import math
import re
import sys


METRIC_UNITS = {
    "B/op": ("bytes_per_op", int),
    "allocs/op": ("allocs_per_op", int),
    "MB/s": ("mb_per_s", float),
    "events/sec": ("events_per_sec", float),
}

CPU_SUFFIX_RE = re.compile(r"-\d+$")
UNIT_TOKEN_RE = re.compile(r"^[\w./%-]+$")


def _parse_finite_float(raw_value, output, label):
    try:
        value = float(raw_value)
    except ValueError as exc:
        raise ValueError(f"invalid {label} value {raw_value!r}: {output.rstrip()!r}") from exc
    if not math.isfinite(value):
        raise ValueError(f"non-finite {label} value {raw_value!r}: {output.rstrip()!r}")
    return value


def _validate_custom_unit(unit, index, output):
    if not UNIT_TOKEN_RE.fullmatch(unit) or not any(ch.isalpha() for ch in unit):
        raise ValueError(f"invalid metric unit {unit!r} at token {index + 2}: {output.rstrip()!r}")
    try:
        float(unit)
    except ValueError:
        return
    raise ValueError(f"invalid metric unit {unit!r} at token {index + 2}: {output.rstrip()!r}")


def parse_benchmark(output):
    parts = output.strip().split()
    if len(parts) < 4 or not parts[0].startswith("Benchmark"):
        raise ValueError(f"unexpected benchmark output: {output.rstrip()!r}")
    if parts[3] != "ns/op":
        raise ValueError(f"expected ns/op at token 4: {output.rstrip()!r}")
    entry = {
        "name": parts[0],
        "iterations": int(parts[1]),
        "ns_per_op": _parse_finite_float(parts[2], output, "ns/op"),
        "pass": True,
    }
    custom_metrics = {}
    index = 4
    while index < len(parts):
        if index + 1 >= len(parts):
            raise ValueError(f"expected metric unit after token {index + 1}: {output.rstrip()!r}")
        raw_value = parts[index]
        unit = parts[index + 1]
        if unit in METRIC_UNITS:
            key, converter = METRIC_UNITS[unit]
            if converter is float:
                entry[key] = _parse_finite_float(raw_value, output, unit)
            else:
                entry[key] = converter(raw_value)
        else:
            _validate_custom_unit(unit, index, output)
            custom_metrics[unit] = _parse_finite_float(raw_value, output, unit)
        index += 2
    if custom_metrics:
        entry["custom_metrics"] = custom_metrics
    return entry


def normalize_benchmark_name(name):
    return CPU_SUFFIX_RE.sub("", name)


def resolve_budget(budget_config, suite, bench_name):
    if not budget_config:
        return {}
    merged = {}
    suites = budget_config.get("suites", {})
    if suite in suites and isinstance(suites[suite], dict):
        merged.update(suites[suite])

    benchmarks = budget_config.get("benchmarks", {})
    normalized = normalize_benchmark_name(bench_name)
    for candidate in (normalized, bench_name):
        if candidate in benchmarks and isinstance(benchmarks[candidate], dict):
            merged.update(benchmarks[candidate])
    return merged


def evaluate_budget(entry, budget):
    violations = []
    max_ns = budget.get("max_ns_per_op")
    if max_ns is not None and entry["ns_per_op"] > max_ns:
        violations.append(
            f"ns_per_op {entry['ns_per_op']} exceeded budget {max_ns}"
        )

    max_allocs = budget.get("max_allocs_per_op")
    if max_allocs is not None and "allocs_per_op" in entry and entry["allocs_per_op"] > max_allocs:
        violations.append(
            f"allocs_per_op {entry['allocs_per_op']} exceeded budget {max_allocs}"
        )

    min_eps = budget.get("min_events_per_sec")
    if min_eps is not None and "events_per_sec" in entry and entry["events_per_sec"] < min_eps:
        violations.append(
            f"events_per_sec {entry['events_per_sec']} below minimum {min_eps}"
        )

    if violations:
        entry["pass"] = False
        entry["violations"] = violations
    else:
        entry["pass"] = True
    return entry


def build_arg_parser():
    parser = argparse.ArgumentParser(
        prog="parse-go-json.py",
        description="Parse go test -json benchmark output and evaluate optional budgets.",
    )
    parser.add_argument("suite", help="Benchmark suite name")
    parser.add_argument("component", help="Component name")
    parser.add_argument("timestamp", help="Run timestamp")
    parser.add_argument(
        "--allow-empty",
        action="store_true",
        help="Allow zero benchmark result rows without failing",
    )
    parser.add_argument(
        "--budget",
        help="Path to JSON budget configuration file",
    )
    return parser


def main():
    parser = build_arg_parser()
    args = parser.parse_args()

    budget_config = None
    if args.budget:
        with open(args.budget, encoding="utf-8") as fh:
            budget_config = json.load(fh)

    results = []
    pending = {}
    for line in sys.stdin:
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid go test JSON: {line.rstrip()!r}") from exc
        if obj.get("Action") != "output":
            continue
        output = obj.get("Output", "")
        key = obj.get("Test", "")
        combined = pending.pop(key, "") + output
        if not combined.endswith("\n"):
            pending[key] = combined
            continue
        if combined.lstrip().startswith("Benchmark"):
            if len(combined.strip().split()) == 1:
                continue
            entry = parse_benchmark(combined)
            if budget_config is not None:
                budget = resolve_budget(budget_config, args.suite, entry["name"])
                evaluate_budget(entry, budget)
            results.append(entry)

    if not results and not args.allow_empty:
        raise ValueError("go test produced no benchmark result rows")

    passed = sum(1 for r in results if r.get("pass"))
    failed = len(results) - passed

    json.dump({
        "suite": args.suite,
        "component": args.component,
        "timestamp": args.timestamp,
        "results": results,
        "summary": {"total": len(results), "passed": passed, "failed": failed},
    }, sys.stdout, indent=2)

    if failed > 0:
        for r in results:
            if not r.get("pass"):
                reasons = "; ".join(r.get("violations", ["budget exceeded"]))
                print(f"Budget violation: {r['name']}: {reasons}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, IndexError, OSError, json.JSONDecodeError) as exc:
        print(f"Go benchmark parse error: {exc}", file=sys.stderr)
        sys.exit(1)
