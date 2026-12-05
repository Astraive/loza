#!/usr/bin/env python3
"""Allow new major snapshots while keeping published snapshots immutable."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath

REPO_ROOT = Path(__file__).resolve().parents[2]


def _git_output(args: list[str]) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=REPO_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout


def parse_name_status(output: str) -> list[tuple[str, str]]:
    """Parse NUL-delimited output from git diff --name-status --no-renames."""
    fields = output.split("\0")
    if fields[-1] == "":
        fields.pop()
    if len(fields) % 2:
        raise RuntimeError("unexpected git diff --name-status output")
    return list(zip(fields[0::2], fields[1::2]))


def get_snapshot_changes(base: str, head: str) -> list[tuple[str, str]]:
    """Return (status, path) changes under spec/releases between two refs."""
    output = _git_output(
        [
            "diff",
            "--no-renames",
            "--name-status",
            "-z",
            f"{base}...{head}",
            "--",
            "spec/releases/",
        ]
    )
    return parse_name_status(output)


def get_existing_snapshots(base: str) -> set[str]:
    """Return snapshot directory names already present at the base ref."""
    output = _git_output(["ls-tree", "--name-only", f"{base}:spec/releases"])
    return set(output.splitlines())


def next_snapshot_version(existing_snapshots: set[str]) -> str:
    majors = [
        int(match.group(1))
        for name in existing_snapshots
        if (match := re.fullmatch(r"v([1-9][0-9]*)", name))
    ]
    return f"v{max(majors, default=0) + 1}"


def validate_snapshot_changes(
    changes: list[tuple[str, str]], existing_snapshots: set[str]
) -> list[str]:
    """Reject modifications to existing snapshots and additions outside the next vN tree."""
    errors = []
    expected_version = next_snapshot_version(existing_snapshots)
    for status, path in changes:
        parts = PurePosixPath(path).parts
        if status != "A":
            errors.append(f"{path}: existing release files are immutable ({status})")
            continue
        if len(parts) < 4 or parts[:2] != ("spec", "releases"):
            errors.append(f"{path}: additions must be inside a new spec/releases/vN/ snapshot")
            continue
        version = parts[2]
        if not re.fullmatch(r"v[1-9][0-9]*", version):
            errors.append(f"{path}: new snapshots must use a major-version directory such as v2/")
            continue
        if version in existing_snapshots:
            errors.append(f"{path}: snapshot {version} already exists and is immutable")
            continue
        if version != expected_version:
            errors.append(f"{path}: next major snapshot must be {expected_version}/")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", nargs="?", default="origin/main")
    parser.add_argument("head", nargs="?", default="HEAD")
    args = parser.parse_args()

    try:
        changes = get_snapshot_changes(args.base, args.head)
        existing = get_existing_snapshots(args.base)
        errors = validate_snapshot_changes(changes, existing)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if errors:
        print("Release snapshot changes are not allowed:", file=sys.stderr)
        for error in errors:
            print(f"- {error}", file=sys.stderr)
        return 1

    if changes:
        print("Only additions to new major release snapshots detected.")
    else:
        print("No release snapshot changes.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
