#!/usr/bin/env python3
"""Validate LQL version pins and compatibility docs against spec/compatibility-matrix.json.

Dependency-free (stdlib only) so it runs offline in every CI job and local checkout.

Usage:
    python spec/scripts/check_compatibility_matrix.py
    python spec/scripts/check_compatibility_matrix.py --update-docs
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

SPEC_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = SPEC_ROOT.parent
DEFAULT_MATRIX_PATH = SPEC_ROOT / "compatibility-matrix.json"

RELEASE_COMPAT_BEGIN = "<!-- BEGIN:COMPATIBILITY_MATRIX -->"
RELEASE_COMPAT_END = "<!-- END:COMPATIBILITY_MATRIX -->"
SCHEMA_COMPAT_BEGIN = "<!-- BEGIN:COMPATIBILITY_SUPPORT_STATUS -->"
SCHEMA_COMPAT_END = "<!-- END:COMPATIBILITY_SUPPORT_STATUS -->"

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
STALE_PLACEHOLDER_RE = re.compile(r"\bv0\.0\.[12]\b")


def load_matrix(matrix_path: Path = DEFAULT_MATRIX_PATH) -> dict[str, Any]:
    with matrix_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"{matrix_path} must contain a JSON object")
    return data


def _extract_yaml_top_level_scalar(text: str, key: str) -> str | None:
    pattern = re.compile(rf"^{re.escape(key)}:\s*['\"]?([^'\"\s#]+)['\"]?\s*(?:#.*)?$", re.MULTILINE)
    match = pattern.search(text)
    return match.group(1) if match else None


def _extract_lql_yaml_section(text: str) -> dict[str, str]:
    """Extract key/value scalars from the `lql:` mapping in a YAML file."""
    lines = text.splitlines()
    in_section = False
    section_indent = 0
    values: dict[str, str] = {}
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip(" "))
        if not in_section:
            if stripped == "lql:":
                in_section = True
                section_indent = indent
            continue
        if indent <= section_indent:
            break
        if ":" in stripped:
            k, v = stripped.split(":", 1)
            val = v.split("#", 1)[0].strip().strip("'\"")
            values[k.strip()] = val
    return values


def render_release_compatibility_table(matrix: dict[str, Any]) -> str:
    loza = matrix["components"]["loza"]
    lql = matrix["components"]["lql"]
    lozana = matrix["components"]["lozana"]
    proto = matrix["protocol"]
    schema_version = matrix["active_schema_version"]
    lines = [
        RELEASE_COMPAT_BEGIN,
        "| Component | Repository | Version | Compatibility |",
        "|---|---|---|---|",
        f"| Loza Umbrella (`loza.yaml`, Collector, CLI, Cortex, SDKs) | `{loza['repository']}` | `{loza['version']}` | Event schema `{schema_version}`, ingest API `{proto['ingest_api_version']}`, LQL protocol `{proto['lql_protocol_version']}` |",
        f"| LQL Compiler & Client (`lql.yaml`) | `{lql['repository']}` | `{lql['version']}` | LQL protocol `{lql['protocol_version']}`, language `{lql['language_version']}`, event schema `{schema_version}` |",
        f"| Lozana Dashboard (`lozana.yaml`) | `{lozana['repository']}` | `{lozana['version']}` | Collector HTTP/LQL API `{proto['ingest_api_version']}`, LQL `{lql['version']}` |",
        "",
        "Supported cross-repository release combinations (source of truth: `spec/compatibility-matrix.json`):",
        "",
        "| Loza | LQL | Lozana | Event Schema | LQL Protocol | LQL Language | Status |",
        "|---|---|---|---|---|---|---|",
    ]
    for row in matrix["supported_combinations"]:
        lines.append(
            f"| `{row['loza']}` | `{row['lql']}` | `{row['lozana']}` | `{row['schema_version']}` | `{row['lql_protocol_version']}` | `{row['lql_language_version']}` | {row['status']} |"
        )
    lines.append(RELEASE_COMPAT_END)
    return "\n".join(lines)


def render_schema_support_status_table(matrix: dict[str, Any]) -> str:
    lines = [
        SCHEMA_COMPAT_BEGIN,
        "| Schema | Loza | LQL | Lozana | Status | Support Ends | Notes |",
        "|--------|------|-----|--------|--------|--------------|-------|",
    ]
    for row in matrix["supported_combinations"]:
        lines.append(
            f"| `{row['schema_version']}` | `{row['loza']}` | `{row['lql']}` | `{row['lozana']}` | {row['status']} | {row['support_ends']} | {row['notes']} |"
        )
    lines.append(SCHEMA_COMPAT_END)
    return "\n".join(lines)


def _replace_marked_block(text: str, begin: str, end: str, replacement: str) -> str:
    pattern = re.compile(rf"{re.escape(begin)}.*?{re.escape(end)}", re.DOTALL)
    if not pattern.search(text):
        raise ValueError(f"missing marker block {begin} ... {end}")
    return pattern.sub(replacement, text, count=1)


def update_docs(repo_root: Path = REPO_ROOT, matrix_path: Path | None = None) -> None:
    resolved_matrix = matrix_path or (repo_root / "spec" / "compatibility-matrix.json")
    matrix = load_matrix(resolved_matrix)

    release_doc = repo_root / "spec" / "docs" / "RELEASE_COMPATIBILITY.md"
    release_text = release_doc.read_text(encoding="utf-8")
    release_doc.write_text(
        _replace_marked_block(
            release_text,
            RELEASE_COMPAT_BEGIN,
            RELEASE_COMPAT_END,
            render_release_compatibility_table(matrix),
        ),
        encoding="utf-8",
    )

    compat_doc = repo_root / "spec" / "compatibility.md"
    compat_text = compat_doc.read_text(encoding="utf-8")
    compat_doc.write_text(
        _replace_marked_block(
            compat_text,
            SCHEMA_COMPAT_BEGIN,
            SCHEMA_COMPAT_END,
            render_schema_support_status_table(matrix),
        ),
        encoding="utf-8",
    )


def validate_matrix_schema(matrix: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    components = matrix.get("components")
    if not isinstance(components, dict):
        return ["compatibility-matrix.json is missing 'components' object"]
    for name in ("loza", "lql", "lozana"):
        comp = components.get(name)
        if not isinstance(comp, dict) or not comp.get("version"):
            errors.append(f"compatibility-matrix.json missing version for component '{name}'")
    lql = components.get("lql", {})
    binaries = lql.get("binaries", {})
    for arch in ("linux-x64", "linux-arm64"):
        entry = binaries.get(arch, {})
        sha = entry.get("sha256", "")
        if not isinstance(sha, str) or not SHA256_RE.match(sha):
            errors.append(f"compatibility-matrix.json has invalid sha256 for lql.binaries.{arch}: {sha!r}")
    combos = matrix.get("supported_combinations")
    if not isinstance(combos, list) or not combos:
        errors.append("compatibility-matrix.json must define at least one supported_combinations entry")
    return errors


def check_repo(repo_root: Path = REPO_ROOT, matrix_path: Path | None = None) -> list[str]:
    resolved_matrix = matrix_path or (repo_root / "spec" / "compatibility-matrix.json")
    errors: list[str] = []
    try:
        matrix = load_matrix(resolved_matrix)
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        return [f"failed to load compatibility matrix {resolved_matrix}: {exc}"]

    errors.extend(validate_matrix_schema(matrix))
    if errors:
        return errors

    loza_version = str(matrix["components"]["loza"]["version"])
    lql_comp = matrix["components"]["lql"]
    lql_version = str(lql_comp["version"])
    lql_protocol = str(lql_comp["protocol_version"])
    lql_language = str(lql_comp["language_version"])
    x64_sha = str(lql_comp["binaries"]["linux-x64"]["sha256"])
    arm64_sha = str(lql_comp["binaries"]["linux-arm64"]["sha256"])

    # 1. Verify loza.yaml matches matrix.components.loza.version.
    loza_yaml = repo_root / "loza.yaml"
    if not loza_yaml.is_file():
        errors.append("missing loza.yaml")
    else:
        found_loza = _extract_yaml_top_level_scalar(loza_yaml.read_text(encoding="utf-8"), "version")
        if found_loza != loza_version:
            errors.append(f"loza.yaml version is {found_loza!r}, expected {loza_version!r}")

    # 2. Verify YAML LQL pins (collector defaults + Helm values).
    for rel in (
        "collector/loza-collector.defaults.yaml",
        "collector/deploy/helm/loza/values.yaml",
    ):
        path = repo_root / rel
        if not path.is_file():
            errors.append(f"missing LQL pin file: {rel}")
            continue
        section = _extract_lql_yaml_section(path.read_text(encoding="utf-8"))
        if section.get("expected_compiler_version") != lql_version:
            errors.append(
                f"{rel}: expected_compiler_version is {section.get('expected_compiler_version')!r}, expected {lql_version!r}"
            )
        if section.get("expected_protocol_version") != lql_protocol:
            errors.append(
                f"{rel}: expected_protocol_version is {section.get('expected_protocol_version')!r}, expected {lql_protocol!r}"
            )
        if section.get("expected_language_version") != lql_language:
            errors.append(
                f"{rel}: expected_language_version is {section.get('expected_language_version')!r}, expected {lql_language!r}"
            )

    # 3. Verify the three collector Dockerfiles (version + linux-x64/linux-arm64 SHA-256).
    for rel in (
        "collector/Dockerfile",
        "collector/deploy/Dockerfile.collector",
        "collector/deploy/docker/Dockerfile.collector",
    ):
        path = repo_root / rel
        if not path.is_file():
            errors.append(f"missing Dockerfile LQL pin file: {rel}")
            continue
        text = path.read_text(encoding="utf-8")
        ver_match = re.search(r"^\s*ARG\s+LQL_VERSION=([^\s]+)", text, re.MULTILINE)
        found_ver = ver_match.group(1) if ver_match else None
        if found_ver != lql_version:
            errors.append(f"{rel}: ARG LQL_VERSION is {found_ver!r}, expected {lql_version!r}")
        amd64_match = re.search(r"amd64\)\s*lql_arch=x64;\s*lql_sha256=([0-9a-f]{64})", text)
        if not amd64_match or amd64_match.group(1) != x64_sha:
            errors.append(
                f"{rel}: amd64 lql_sha256 is {amd64_match.group(1) if amd64_match else None!r}, expected {x64_sha!r}"
            )
        arm64_match = re.search(r"arm64\)\s*lql_arch=arm64;\s*lql_sha256=([0-9a-f]{64})", text)
        if not arm64_match or arm64_match.group(1) != arm64_sha:
            errors.append(
                f"{rel}: arm64 lql_sha256 is {arm64_match.group(1) if arm64_match else None!r}, expected {arm64_sha!r}"
            )

    # 4. Verify publish-docker.yml handshake smoke test pin.
    publish_docker = repo_root / ".github" / "workflows" / "publish-docker.yml"
    if not publish_docker.is_file():
        errors.append("missing .github/workflows/publish-docker.yml")
    else:
        text = publish_docker.read_text(encoding="utf-8")
        handshake_match = re.search(
            r'compiler_version"\]\s*==\s*["\']([^"\']+)["\']',
            text,
        )
        found_handshake = handshake_match.group(1) if handshake_match else None
        if found_handshake != lql_version:
            errors.append(
                f".github/workflows/publish-docker.yml: handshake compiler_version assertion is {found_handshake!r}, expected {lql_version!r}"
            )

    # 5. Verify compatibility docs match matrix and have no stale v0.0.1 / v0.0.2 placeholders.
    doc_checks = (
        (
            "spec/docs/RELEASE_COMPATIBILITY.md",
            RELEASE_COMPAT_BEGIN,
            RELEASE_COMPAT_END,
            render_release_compatibility_table(matrix),
        ),
        (
            "spec/compatibility.md",
            SCHEMA_COMPAT_BEGIN,
            SCHEMA_COMPAT_END,
            render_schema_support_status_table(matrix),
        ),
    )
    for rel, begin, end, expected_block in doc_checks:
        path = repo_root / rel
        if not path.is_file():
            errors.append(f"missing compatibility doc: {rel}")
            continue
        text = path.read_text(encoding="utf-8")
        stale = STALE_PLACEHOLDER_RE.findall(text)
        if stale:
            errors.append(f"{rel}: contains stale version placeholder(s): {sorted(set(stale))}")
        pattern = re.compile(rf"{re.escape(begin)}.*?{re.escape(end)}", re.DOTALL)
        match = pattern.search(text)
        if not match:
            errors.append(f"{rel}: missing generated compatibility block ({begin} ... {end})")
        elif match.group(0) != expected_block:
            errors.append(
                f"{rel}: compatibility table is out of sync with spec/compatibility-matrix.json "
                f"(run `python spec/scripts/check_compatibility_matrix.py --update-docs`)"
            )

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate LQL pins and compatibility docs against spec/compatibility-matrix.json."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=REPO_ROOT,
        help="Path to the loza repository root.",
    )
    parser.add_argument(
        "--matrix",
        type=Path,
        default=None,
        help="Path to compatibility-matrix.json (defaults to <repo-root>/spec/compatibility-matrix.json).",
    )
    parser.add_argument(
        "--update-docs",
        action="store_true",
        help="Regenerate marked compatibility tables in spec/docs/RELEASE_COMPATIBILITY.md and spec/compatibility.md.",
    )
    args = parser.parse_args(argv)
    if args.update_docs:
        update_docs(args.repo_root, args.matrix)
        print("Updated compatibility documentation from compatibility-matrix.json.")
    errors = check_repo(args.repo_root, args.matrix)
    if errors:
        print("Compatibility matrix check FAILED:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        return 1
    print("Compatibility matrix check passed: all 6 LQL pins and compatibility docs are in sync.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
