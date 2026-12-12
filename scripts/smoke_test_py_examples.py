#!/usr/bin/env python3
"""Smoke test all Python SDK examples offline.

Verifies every Python script under ``sdks/py/examples/`` and
``examples/quickstart/py/main.py`` is non-empty, exits with status 0, and
produces non-empty stdout without requiring a live collector or optional web
frameworks.

Exit status is 0 when all examples pass, 1 otherwise. No third-party deps.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def discover_examples(root: Path) -> list[Path]:
    """Return sorted list of Python example scripts to smoke test."""
    py_examples_dir = root / "sdks" / "py" / "examples"
    scripts = sorted(py_examples_dir.rglob("*.py"))
    quickstart = root / "examples" / "quickstart" / "py" / "main.py"
    if quickstart.is_file():
        scripts.append(quickstart)
    return scripts


def run_examples(root: Path) -> list[str]:
    """Run every discovered Python example and return a list of failure messages."""
    scripts = discover_examples(root)
    if not scripts:
        return ["no Python example scripts found under sdks/py/examples/"]

    env = os.environ.copy()
    sdk_src = str(root / "sdks" / "py" / "src")
    existing_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{sdk_src}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else sdk_src
    # Keep httpbatch example in offline dry-run mode during CI smoke tests.
    env.pop("LOZA_COLLECTOR_URL", None)

    errors: list[str] = []
    for script in scripts:
        rel = script.relative_to(root)
        if script.stat().st_size == 0:
            errors.append(f"{rel}: example script is empty (0 bytes)")
            continue
        proc = subprocess.run(
            [sys.executable, str(script)],
            cwd=str(script.parent),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip()
            errors.append(f"{rel}: exited with code {proc.returncode}: {detail}")
            continue
        if not proc.stdout.strip():
            errors.append(f"{rel}: exited 0 but produced no stdout output")
            continue
        print(f"OK: {rel}")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="repository root (default: parent of this script's directory)",
    )
    args = parser.parse_args(argv)

    errors = run_examples(args.root.resolve())
    if errors:
        print("FAIL: Python example smoke test")
        for error in errors:
            print(f"  - {error}")
        return 1
    print("OK: all Python examples passed offline smoke tests")
    return 0


if __name__ == "__main__":
    sys.exit(main())
