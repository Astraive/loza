#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import locale
import os
import re
import subprocess
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

LOZA_SPEC_ROOT = Path(__file__).resolve().parents[1]
WORKSPACE_ROOT = LOZA_SPEC_ROOT.parent

# Shared width for every SDK column in the --matrix table, used by both the
# header row and the data rows so that values line up under their SDK labels.
MATRIX_COLUMN_WIDTH = 12
# A single SDK/test command must not be able to hang the whole conformance run.
DEFAULT_CHECK_TIMEOUT_SECONDS = 600.0
# Short bound for the lightweight "is the SDK importable?" probe.
PROBE_TIMEOUT_SECONDS = 30.0
# Mirrors GNU `timeout`'s exit status so a timed-out check is recognizable.
TIMEOUT_RETURN_CODE = 124


def _check_timeout_seconds() -> float:
    """Return the per-check timeout, overridable via the environment."""
    raw = os.environ.get("LOZA_CONFORMANCE_TIMEOUT_SECONDS")
    if raw is None:
        return DEFAULT_CHECK_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_CHECK_TIMEOUT_SECONDS
    return value if value > 0 else DEFAULT_CHECK_TIMEOUT_SECONDS


@dataclass(frozen=True)
class Check:
    sdk: str
    group: str
    command: tuple[str, ...]
    cwd: Path
    description: str


@dataclass(frozen=True)
class CheckResult:
    sdk: str
    group: str
    description: str
    command: tuple[str, ...]
    cwd: str
    passed: bool
    returncode: int
    duration_s: float
    stdout: str
    stderr: str
    skipped: bool = False
    skip_reason: str = ""


SDK_GROUPS: dict[str, list[Check]] = {
    "javascript": [
        Check(
            "javascript",
            "state_machine",
            ("bun", "test", "tests/event.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "core lifecycle state machine",
        ),
        Check(
            "javascript",
            "canonical_fields",
            ("bun", "test", "tests/canonical-fields.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "canonical field ownership",
        ),
        Check(
            "javascript",
            "duplicate_policy",
            ("bun", "test", "tests/duplicate-policy.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "duplicate policy and behavior",
        ),
        Check(
            "javascript",
            "sampling",
            ("bun", "test", "tests/sampler.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "sampling behavior",
        ),
        Check(
            "javascript",
            "redaction",
            ("bun", "test", "tests/redaction-conformance.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "redaction contract conformance",
        ),
        Check(
            "javascript",
            "delivery_semantics",
            ("bun", "test", "tests/sink.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "delivery and sink semantics",
        ),
        Check(
            "javascript",
            "panic_error_safety",
            ("bun", "test", "tests/emit-failure-state.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "panic-safe error paths",
        ),
        Check(
            "javascript",
            "error_conformance",
            ("bun", "test", "tests/error-conformance.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "error recording, delivery failure propagation, and panic safety",
        ),
        Check(
            "javascript",
            "config_precedence",
            (
                "bun",
                "test",
                "tests/facade.test.ts",
                "tests/config-conformance-fixtures.test.ts",
            ),
            WORKSPACE_ROOT / "sdks" / "js",
            "config and facade behavior",
        ),
        Check(
            "javascript",
            "metrics",
            ("bun", "test", "tests/metrics-sanitization.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "metrics exposition and sanitization",
        ),
        Check(
            "javascript",
            "golden_fixtures",
            ("bun", "test", "tests/conformance.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "shared fixture conformance",
        ),
        Check(
            "javascript",
            "collector_integration",
            ("bun", "test", "tests/e2e-collector.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "collector integration",
        ),
        Check(
            "javascript",
            "cortex_emitted_shape",
            ("bun", "test", "tests/emitted-shape.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "Cortex-consumable emitted event shape",
        ),
        Check(
            "javascript",
            "parity",
            ("bun", "test", "tests/parity.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "API parity",
        ),
        Check(
            "javascript",
            "lifecycle_parity",
            ("bun", "test", "tests/lifecycle-parity.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "unified SDK lifecycle contract parity",
        ),
        Check(
            "javascript",
            "w3c_trace_context",
            ("bun", "test", "tests/w3c-trace-conformance.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "W3C Trace Context parsing, propagation, middleware, and sampling",
        ),
        Check(
            "javascript",
            "async_context",
            ("bun", "test", "tests/async-context-conformance.test.ts"),
            WORKSPACE_ROOT / "sdks" / "js",
            "async event context propagation and concurrency isolation",
        ),
        Check(
            "javascript",
            "transport_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "transport_conformance.py"),
                "--sdk",
                "javascript",
            ),
            WORKSPACE_ROOT,
            "shared mock-collector HTTP transport conformance",
        ),
        Check(
            "javascript",
            "cortex_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "cortex_conformance.py"),
                "--sdk",
                "javascript",
            ),
            WORKSPACE_ROOT,
            "cross-SDK Cortex HTTP client behavioral conformance",
        ),
        Check(
            "javascript",
            "wire_parity",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "wire_parity.py"),
                "--sdk",
                "javascript",
            ),
            WORKSPACE_ROOT,
            "cross-SDK wire shape, security limits, and codegen freshness",
        ),
    ],
    "go": [
        Check(
            "go",
            "state_machine",
            ("go", "test", "./src/core"),
            WORKSPACE_ROOT / "sdks" / "go",
            "core lifecycle and state transitions",
        ),
        Check(
            "go",
            "canonical_fields",
            ("go", "test", "./src/core"),
            WORKSPACE_ROOT / "sdks" / "go",
            "canonical field ownership and collisions",
        ),
        Check(
            "go",
            "duplicate_policy",
            (
                "go",
                "test",
                "./tests/conformance",
                "-run",
                "TestPublicAPISurfaceCoreFlow|TestConformanceFixtures",
            ),
            WORKSPACE_ROOT / "sdks" / "go",
            "duplicate policy and public lifecycle flow",
        ),
        Check(
            "go",
            "sampling",
            ("go", "test", "./src/core"),
            WORKSPACE_ROOT / "sdks" / "go",
            "sampler and emission behavior",
        ),
        Check(
            "go",
            "redaction",
            ("go", "test", "./tests/conformance", "-run", "TestRedactionConformanceFixtures"),
            WORKSPACE_ROOT / "sdks" / "go",
            "redaction contract conformance",
        ),
        Check(
            "go",
            "delivery_semantics",
            (
                "go",
                "test",
                "./src/core",
                "-run",
                "TestCollectorAckBehaviorFixtures|TestSharedEmittedShapeFixture|Test.*HTTPTransport.*",
            ),
            WORKSPACE_ROOT / "sdks" / "go",
            "collector ack and transport retry semantics",
        ),
        Check(
            "go",
            "panic_error_safety",
            ("go", "test", "./src/core"),
            WORKSPACE_ROOT / "sdks" / "go",
            "panic-safe error paths",
        ),
        Check(
            "go",
            "error_conformance",
            ("go", "test", "./src/core", "-run", "TestErrorConformance"),
            WORKSPACE_ROOT / "sdks" / "go",
            "error recording, delivery failure propagation, and panic safety",
        ),
        Check(
            "go",
            "config_precedence",
            ("go", "test", "./src/core", "-run", "Test.*Config.*"),
            WORKSPACE_ROOT / "sdks" / "go",
            "config and env precedence",
        ),
        Check(
            "go",
            "metrics",
            ("go", "test", "./src/core", "-run", "Test.*Stats.*|Test.*Metrics.*"),
            WORKSPACE_ROOT / "sdks" / "go",
            "stats and metrics hooks",
        ),
        Check(
            "go",
            "golden_fixtures",
            ("go", "test", "./tests/conformance", "-run", "TestConformanceFixtures"),
            WORKSPACE_ROOT / "sdks" / "go",
            "shared fixture and manifest checks",
        ),
        Check(
            "go",
            "collector_integration",
            ("go", "test", "."),
            WORKSPACE_ROOT / "sdks" / "go" / "tests" / "integration",
            "end-to-end collector delivery",
        ),
        Check(
            "go",
            "cortex_emitted_shape",
            ("go", "test", "./src/core", "-run", "TestSharedEmittedShapeFixture"),
            WORKSPACE_ROOT / "sdks" / "go",
            "Cortex-consumable emitted event shape",
        ),
        Check(
            "go",
            "parity",
            (
                "go",
                "test",
                "./tests/conformance",
                "-run",
                "TestPublicAPISurfaceCoreFlow|TestRootModuleDependencyBoundary",
            ),
            WORKSPACE_ROOT / "sdks" / "go",
            "stable-v1 manifest and dependency boundary",
        ),
        Check(
            "go",
            "lifecycle_parity",
            ("go", "test", "./tests/conformance", "-run", "TestLifecycleParity"),
            WORKSPACE_ROOT / "sdks" / "go",
            "unified SDK lifecycle contract parity",
        ),
        Check(
            "go",
            "w3c_trace_context",
            ("go", "test", "./src/core", "-run", "TestW3CTraceContext"),
            WORKSPACE_ROOT / "sdks" / "go",
            "W3C Trace Context parsing, propagation, and sampling",
        ),
        Check(
            "go",
            "w3c_trace_context",
            ("go", "test", "./nethttp", "-run", "TestNetHTTPMiddlewareW3CTraceExtraction"),
            WORKSPACE_ROOT / "sdks" / "go" / "src" / "middleware",
            "W3C Trace Context net/http middleware extraction",
        ),
        Check(
            "go",
            "async_context",
            ("go", "test", "./nethttp", "-run", "TestAsyncContextConformance"),
            WORKSPACE_ROOT / "sdks" / "go" / "src" / "middleware",
            "async event context propagation and concurrency isolation",
        ),
        Check(
            "go",
            "transport_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "transport_conformance.py"),
                "--sdk",
                "go",
            ),
            WORKSPACE_ROOT,
            "shared mock-collector HTTP transport conformance",
        ),
        Check(
            "go",
            "cortex_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "cortex_conformance.py"),
                "--sdk",
                "go",
            ),
            WORKSPACE_ROOT,
            "cross-SDK Cortex HTTP client behavioral conformance",
        ),
        Check(
            "go",
            "wire_parity",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "wire_parity.py"),
                "--sdk",
                "go",
            ),
            WORKSPACE_ROOT,
            "cross-SDK wire shape, security limits, and codegen freshness",
        ),
    ],
    "python": [
        Check(
            "python",
            "state_machine",
            (sys.executable, "-m", "pytest", "-q", "tests/test_state_machine.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "core lifecycle state machine",
        ),
        Check(
            "python",
            "canonical_fields",
            (sys.executable, "-m", "pytest", "-q", "tests/test_canonical_fields.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "canonical field ownership",
        ),
        Check(
            "python",
            "duplicate_policy",
            (
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "tests/test_behavior.py",
                "tests/test_canonical_fields.py",
            ),
            WORKSPACE_ROOT / "sdks" / "py",
            "duplicate field handling and general behavior",
        ),
        Check(
            "python",
            "sampling",
            (sys.executable, "-m", "pytest", "-q", "tests/test_behavior.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "sampling and lifecycle behavior",
        ),
        Check(
            "python",
            "redaction",
            (sys.executable, "-m", "pytest", "-q", "tests/test_redaction_conformance.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "redaction contract conformance",
        ),
        Check(
            "python",
            "delivery_semantics",
            (
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "tests/test_delivery_semantics.py",
                "tests/test_httpbatch_sink.py",
                "tests/test_collector_ack_fixture.py",
                "tests/test_ingest_envelope_fixture.py",
            ),
            WORKSPACE_ROOT / "sdks" / "py",
            "collector delivery and ack handling",
        ),
        Check(
            "python",
            "panic_error_safety",
            (sys.executable, "-m", "pytest", "-q", "tests/test_panic_safety.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "panic-safe error behavior",
        ),
        Check(
            "python",
            "error_conformance",
            (sys.executable, "-m", "pytest", "-q", "tests/test_error_conformance.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "error recording, delivery failure propagation, and panic safety",
        ),
        Check(
            "python",
            "config_precedence",
            (
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "tests/test_config_loader.py",
                "tests/test_config_conformance_fixtures.py",
            ),
            WORKSPACE_ROOT / "sdks" / "py",
            "config and env precedence",
        ),
        Check(
            "python",
            "metrics",
            (sys.executable, "-m", "pytest", "-q", "tests/test_metrics_export.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "stats and metrics exports",
        ),
        Check(
            "python",
            "golden_fixtures",
            (
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "tests/test_spec_conformance.py",
                "tests/test_emitted_shape_fixture.py",
            ),
            WORKSPACE_ROOT / "sdks" / "py",
            "shared fixture conformance",
        ),
        Check(
            "python",
            "collector_integration",
            (
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "tests/test_integration.py",
                "tests/test_middleware_integration.py",
            ),
            WORKSPACE_ROOT / "sdks" / "py",
            "collector and middleware integration",
        ),
        Check(
            "python",
            "cortex_emitted_shape",
            (
                sys.executable,
                "-m",
                "pytest",
                "-q",
                "tests/test_emitted_shape_fixture.py",
            ),
            WORKSPACE_ROOT / "sdks" / "py",
            "Cortex-consumable emitted event shape",
        ),
        Check(
            "python",
            "parity",
            (sys.executable, "-m", "pytest", "-q", "tests/test_parity.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "stable-v1 API parity vs superset manifest",
        ),
        Check(
            "python",
            "lifecycle_parity",
            (sys.executable, "-m", "pytest", "-q", "tests/test_lifecycle_parity.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "unified SDK lifecycle contract parity",
        ),
        Check(
            "python",
            "w3c_trace_context",
            (sys.executable, "-m", "pytest", "-q", "tests/test_w3c_trace_conformance.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "W3C Trace Context parsing, propagation, middleware, and sampling",
        ),
        Check(
            "python",
            "async_context",
            (sys.executable, "-m", "pytest", "-q", "tests/test_async_context_conformance.py"),
            WORKSPACE_ROOT / "sdks" / "py",
            "async event context propagation and concurrency isolation",
        ),
        Check(
            "python",
            "transport_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "transport_conformance.py"),
                "--sdk",
                "python",
            ),
            WORKSPACE_ROOT,
            "shared mock-collector HTTP transport conformance",
        ),
        Check(
            "python",
            "cortex_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "cortex_conformance.py"),
                "--sdk",
                "python",
            ),
            WORKSPACE_ROOT,
            "cross-SDK Cortex HTTP client behavioral conformance",
        ),
        Check(
            "python",
            "wire_parity",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "wire_parity.py"),
                "--sdk",
                "python",
            ),
            WORKSPACE_ROOT,
            "cross-SDK wire shape, security limits, and codegen freshness",
        ),
    ],
    "rust": [
        Check(
            "rust",
            "state_machine",
            ("cargo", "test", "-q", "--test", "state_machine"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "core lifecycle state machine",
        ),
        Check(
            "rust",
            "canonical_fields",
            ("cargo", "test", "-q", "--test", "api_behavior_test"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "canonical fields and context behavior",
        ),
        Check(
            "rust",
            "duplicate_policy",
            ("cargo", "test", "-q", "--test", "behavior"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "duplicate policy and behavior",
        ),
        Check(
            "rust",
            "sampling",
            ("cargo", "test", "-q", "--test", "behavior"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "sampling and lifecycle behavior",
        ),
        Check(
            "rust",
            "redaction",
            ("cargo", "test", "-q", "--test", "redaction_conformance"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "redaction contract conformance",
        ),
        Check(
            "rust",
            "delivery_semantics",
            (
                "cargo",
                "test",
                "-q",
                "--test",
                "collector_ack_fixture",
                "--test",
                "httpbatch_transport",
                "--test",
                "ingest_envelope_fixture",
            ),
            WORKSPACE_ROOT / "sdks" / "rs",
            "collector delivery and ack handling",
        ),
        Check(
            "rust",
            "panic_error_safety",
            ("cargo", "test", "-q", "--test", "smoke"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "panic-safe error behavior",
        ),
        Check(
            "rust",
            "error_conformance",
            ("cargo", "test", "-q", "--test", "error_conformance"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "error recording, delivery failure propagation, and panic safety",
        ),
        Check(
            "rust",
            "config_precedence",
            (
                "cargo",
                "test",
                "-q",
                "--test",
                "config_defaults",
                "--test",
                "config_conformance_fixtures",
            ),
            WORKSPACE_ROOT / "sdks" / "rs",
            "config defaults and precedence",
        ),
        Check(
            "rust",
            "metrics",
            ("cargo", "test", "-q", "--test", "e2e"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "runtime behavior and metric-adjacent checks",
        ),
        Check(
            "rust",
            "golden_fixtures",
            (
                "cargo",
                "test",
                "-q",
                "--test",
                "spec_contract_test",
                "--test",
                "conformance_fixtures",
            ),
            WORKSPACE_ROOT / "sdks" / "rs",
            "shared fixture and manifest checks",
        ),
        Check(
            "rust",
            "collector_integration",
            ("cargo", "test", "-q", "--test", "integration", "--test", "e2e"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "collector delivery and integration",
        ),
        Check(
            "rust",
            "cortex_emitted_shape",
            (
                "cargo",
                "test",
                "-q",
                "--test",
                "collector_cortex_conformance",
                "--test",
                "emitted_shape_fixture",
            ),
            WORKSPACE_ROOT / "sdks" / "rs",
            "Cortex-consumable emitted event shape",
        ),
        Check(
            "rust",
            "parity",
            ("cargo", "test", "-q", "--test", "parity"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "stable-v1 API parity vs superset manifest",
        ),
        Check(
            "rust",
            "lifecycle_parity",
            ("cargo", "test", "-q", "--test", "lifecycle_parity"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "unified SDK lifecycle contract parity",
        ),
        Check(
            "rust",
            "w3c_trace_context",
            ("cargo", "test", "-q", "--all-features", "--test", "w3c_trace_conformance"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "W3C Trace Context parsing, propagation, middleware, and sampling",
        ),
        Check(
            "rust",
            "async_context",
            ("cargo", "test", "-q", "--all-features", "--test", "async_context_conformance"),
            WORKSPACE_ROOT / "sdks" / "rs",
            "async event context propagation and concurrency isolation",
        ),
        Check(
            "rust",
            "transport_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "transport_conformance.py"),
                "--sdk",
                "rust",
            ),
            WORKSPACE_ROOT,
            "shared mock-collector HTTP transport conformance",
        ),
        Check(
            "rust",
            "cortex_conformance",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "cortex_conformance.py"),
                "--sdk",
                "rust",
            ),
            WORKSPACE_ROOT,
            "cross-SDK Cortex HTTP client behavioral conformance",
        ),
        Check(
            "rust",
            "wire_parity",
            (
                sys.executable,
                str(LOZA_SPEC_ROOT / "conformance" / "wire_parity.py"),
                "--sdk",
                "rust",
            ),
            WORKSPACE_ROOT,
            "cross-SDK wire shape, security limits, and codegen freshness",
        ),
    ],
    "lql": [
        Check(
            "lql",
            "lql",
            ("cargo", "test", "-q"),
            WORKSPACE_ROOT.parent / "lql" / "clients" / "rust",
            "standalone Rust LQL client",
        ),
        Check(
            "lql",
            "lql",
            ("go", "test", "./..."),
            WORKSPACE_ROOT / "clients" / "go",
            "standalone Go LQL client",
        ),
        Check(
            "lql",
            "lql",
            (sys.executable, "-m", "pytest", "-q"),
            WORKSPACE_ROOT / "clients" / "python",
            "standalone Python LQL client",
        ),
        Check(
            "lql",
            "lql",
            ("bun", "test", "tests"),
            WORKSPACE_ROOT / "clients" / "javascript",
            "standalone JavaScript LQL client",
        ),
    ],
}


PARITY_SDKS = ("go", "python", "rust", "javascript")
MANIFEST_PATH = LOZA_SPEC_ROOT / "conformance" / "manifest.json"
SDK_GOLDEN_RUNNER_FILES: dict[str, Path] = {
    "go": WORKSPACE_ROOT / "sdks" / "go" / "tests" / "conformance" / "runner_test.go",
    "python": WORKSPACE_ROOT / "sdks" / "py" / "tests" / "test_spec_conformance.py",
    "rust": WORKSPACE_ROOT / "sdks" / "rs" / "tests" / "conformance_fixtures.rs",
    "javascript": WORKSPACE_ROOT / "sdks" / "js" / "tests" / "conformance.test.ts",
}


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    obj: dict[str, object] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key in manifest: {key!r}")
        obj[key] = value
    return obj


def _load_manifest_strict(path: Path = MANIFEST_PATH) -> dict[str, object]:
    raw = path.read_text(encoding="utf-8")
    loaded = json.loads(raw, object_pairs_hook=_reject_duplicate_keys)
    if not isinstance(loaded, dict):
        raise ValueError(f"manifest at {path} must be a JSON object")
    return loaded


def manifest_fixture_categories(manifest_path: Path = MANIFEST_PATH) -> list[str]:
    manifest = _load_manifest_strict(manifest_path)
    return [
        key
        for key, value in manifest.items()
        if isinstance(value, list) and all(isinstance(item, str) for item in value)
    ]


def check_sdk_category_parity(
    manifest_path: Path = MANIFEST_PATH,
    runner_files: dict[str, Path] | None = None,
    sdk_groups: dict[str, list[Check]] | None = None,
) -> tuple[bool, dict[str, dict[str, object]], list[str]]:
    categories = manifest_fixture_categories(manifest_path)
    runners = SDK_GOLDEN_RUNNER_FILES if runner_files is None else runner_files
    groups = SDK_GROUPS if sdk_groups is None else sdk_groups

    report: dict[str, dict[str, object]] = {}
    errors: list[str] = []

    if not categories:
        errors.append(f"manifest at {manifest_path} defines no fixture categories")

    # Ensure JavaScript conformance groups each target a distinct test file.
    js_checks = groups.get("javascript", [])
    seen_js_commands: dict[tuple[str, ...], str] = {}
    for check in js_checks:
        if check.command in seen_js_commands:
            errors.append(
                f"javascript group {check.group!r} duplicates command "
                f"{' '.join(check.command)!r} already used by {seen_js_commands[check.command]!r}"
            )
        else:
            seen_js_commands[check.command] = check.group

    for sdk in PARITY_SDKS:
        sdk_checks = groups.get(sdk, [])
        if not any(check.group == "golden_fixtures" for check in sdk_checks):
            errors.append(f"{sdk}: missing golden_fixtures conformance group")

        runner_path = runners.get(sdk)
        if runner_path is None or not runner_path.is_file():
            missing = list(categories)
            report[sdk] = {
                "covered": 0,
                "total": len(categories),
                "coverage_pct": 0.0,
                "missing": missing,
            }
            errors.append(f"{sdk}: golden fixture runner not found at {runner_path}")
            continue

        source = runner_path.read_text(encoding="utf-8")
        if "manifest.json" not in source:
            errors.append(f"{sdk}: {runner_path} does not load manifest.json")

        missing = [
            category
            for category in categories
            if not re.search(rf"\b{re.escape(category)}\b", source)
        ]
        covered = len(categories) - len(missing)
        pct = (100.0 * covered / len(categories)) if categories else 0.0
        report[sdk] = {
            "covered": covered,
            "total": len(categories),
            "coverage_pct": pct,
            "missing": missing,
        }
        if missing:
            errors.append(
                f"{sdk}: covers {covered}/{len(categories)} ({pct:.1f}%) manifest "
                f"categories; missing: {', '.join(missing)}"
            )

    return not errors, report, errors


def _print_parity_summary(
    report: dict[str, dict[str, object]], errors: list[str]
) -> None:
    print("Manifest fixture category parity:", file=sys.stderr)
    for sdk in PARITY_SDKS:
        entry = report.get(sdk)
        if entry is None:
            continue
        print(
            f"  {sdk:10s}: {entry['covered']}/{entry['total']} ({entry['coverage_pct']:.1f}%)",
            file=sys.stderr,
        )
    for err in errors:
        print(f"PARITY ERROR: {err}", file=sys.stderr)


def _all_groups() -> list[str]:
    groups = {check.group for checks in SDK_GROUPS.values() for check in checks}
    return sorted(groups)


def _normalize_timeout_output(output: str | bytes | None) -> str:
    if output is None:
        return ""
    if isinstance(output, bytes):
        output = output.decode(locale.getpreferredencoding(False), errors="replace")
    return output.replace("\r\n", "\n").replace("\r", "\n")


def _run_check(
    check: Check,
    verbose: bool,
    timeout: float | None = None,
    json_output: bool = False,
) -> CheckResult:
    print(f"[{check.sdk}:{check.group}] {' '.join(check.command)}", file=sys.stderr)
    print(f"  {check.description}", file=sys.stderr)
    if timeout is None:
        timeout = _check_timeout_seconds()
    started = time.perf_counter()
    env = None
    if check.sdk == "lql" or (
        check.sdk == "go" and check.group != "collector_integration"
    ):
        env = os.environ.copy()
        env.pop("LOZA_API_KEY", None)
    if check.sdk == "python":
        env = (env if env is not None else os.environ.copy())
        py_src = str(WORKSPACE_ROOT / "sdks" / "py" / "src")
        existing_py = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{py_src}{os.pathsep}{existing_py}" if existing_py else py_src
    try:
        result = subprocess.run(
            list(check.command),
            cwd=check.cwd,
            capture_output=not verbose or json_output,
            text=True,
            timeout=timeout,
            env=env,
        )
    except subprocess.TimeoutExpired as exc:
        duration_s = time.perf_counter() - started
        reason = f"timed out after {timeout:g}s"
        stdout = _normalize_timeout_output(exc.stdout)
        stderr = _normalize_timeout_output(exc.stderr)
        print(f"  FAIL ({reason})", file=sys.stderr)
        if not verbose or json_output:
            partial_output = stdout + stderr
            if partial_output.strip():
                print(partial_output.strip()[:5000], file=sys.stderr)
        return CheckResult(
            sdk=check.sdk,
            group=check.group,
            description=check.description,
            command=check.command,
            cwd=str(check.cwd),
            passed=False,
            returncode=TIMEOUT_RETURN_CODE,
            duration_s=duration_s,
            stdout=stdout,
            stderr=f"{reason}\n{stderr}" if stderr else reason,
        )
    except OSError as exc:
        duration_s = time.perf_counter() - started
        reason = str(exc)
        print(f"  FAIL ({reason})", file=sys.stderr)
        return CheckResult(
            sdk=check.sdk,
            group=check.group,
            description=check.description,
            command=check.command,
            cwd=str(check.cwd),
            passed=False,
            returncode=127,
            duration_s=duration_s,
            stdout="",
            stderr=reason,
        )
    duration_s = time.perf_counter() - started
    if result.returncode == 0:
        if verbose and json_output:
            for output in (result.stdout or "", result.stderr or ""):
                if output:
                    print(output, end="" if output.endswith("\n") else "\n", file=sys.stderr)
        print("  PASS", file=sys.stderr)
        return CheckResult(
            sdk=check.sdk,
            group=check.group,
            description=check.description,
            command=check.command,
            cwd=str(check.cwd),
            passed=True,
            returncode=0,
            duration_s=duration_s,
            stdout=result.stdout or "",
            stderr=result.stderr or "",
        )
    print("  FAIL", file=sys.stderr)
    if verbose and json_output:
        for output in (result.stdout or "", result.stderr or ""):
            if output:
                print(output, end="" if output.endswith("\n") else "\n", file=sys.stderr)
    elif not verbose:
        output = (result.stdout or "") + (result.stderr or "")
        if output.strip():
            print(output.strip()[:5000], file=sys.stderr)
    return CheckResult(
        sdk=check.sdk,
        group=check.group,
        description=check.description,
        command=check.command,
        cwd=str(check.cwd),
        passed=False,
        returncode=result.returncode,
        duration_s=duration_s,
        stdout=result.stdout or "",
        stderr=result.stderr or "",
    )


def _is_collector_reachable() -> bool:
    """Check the configured Collector's public health endpoint."""
    base_url = os.environ.get(
        "LOZA_TEST_COLLECTOR_URL", "http://127.0.0.1:9308"
    ).rstrip("/")
    try:
        req = urllib.request.Request(base_url + "/health", method="GET")
        with urllib.request.urlopen(req, timeout=3):
            return True
    except Exception:
        return False


def _is_python_sdk_installed() -> bool:
    """Check if the loza Python SDK can be imported."""
    env = os.environ.copy()
    py_src = str(WORKSPACE_ROOT / "sdks" / "py" / "src")
    existing_py = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{py_src}{os.pathsep}{existing_py}" if existing_py else py_src
    try:
        result = subprocess.run(
            [sys.executable, "-c", "import loza"],
            capture_output=True,
            text=True,
            timeout=PROBE_TIMEOUT_SECONDS,
            env=env,
        )
    except subprocess.TimeoutExpired:
        return False
    return result.returncode == 0


def _skip_result(check: Check, reason: str) -> CheckResult:
    """Create a CheckResult for a check that was not executed."""
    print(f"[{check.sdk}:{check.group}] SKIP ({reason})", file=sys.stderr)
    return CheckResult(
        sdk=check.sdk,
        group=check.group,
        description=check.description,
        command=check.command,
        cwd=str(check.cwd),
        # A skipped check never ran, so it is neither a pass nor a failure.
        passed=False,
        returncode=0,
        duration_s=0.0,
        stdout="",
        stderr="",
        skipped=True,
        skip_reason=reason,
    )


def _selected_checks(sdk: str, group: str) -> list[Check]:
    sdks = list(SDK_GROUPS.keys()) if sdk == "all" else [sdk]
    groups = _all_groups() if group == "all" else [group]
    selected: list[Check] = []
    for sdk_name in sdks:
        for check in SDK_GROUPS[sdk_name]:
            if check.group in groups:
                selected.append(check)
    return selected


def _print_matrix() -> None:
    groups = _all_groups()
    header = "group".ljust(24) + "".join(
        sdk.rjust(MATRIX_COLUMN_WIDTH)
        for sdk in ("go", "python", "rust", "javascript", "lql")
    )
    print(header)
    print("-" * len(header))
    for group in groups:
        row = group.ljust(24)
        for sdk in ("go", "python", "rust", "javascript", "lql"):
            present = any(check.group == group for check in SDK_GROUPS[sdk])
            row += ("yes" if present else "-").rjust(MATRIX_COLUMN_WIDTH)
        print(row)


def _print_json(results: list[CheckResult]) -> None:
    payload = {
        "checks": [
            {
                "sdk": result.sdk,
                "group": result.group,
                "description": result.description,
                "command": list(result.command),
                "cwd": result.cwd,
                "passed": result.passed,
                "skipped": result.skipped,
                "skip_reason": result.skip_reason,
                "returncode": result.returncode,
                "duration_s": result.duration_s,
                "stdout": result.stdout,
                "stderr": result.stderr,
            }
            for result in results
        ]
    }
    payload["summary"] = {
        "total": len(results),
        "passed": sum(1 for result in results if result.passed and not result.skipped),
        "failed": sum(
            1 for result in results if not result.passed and not result.skipped
        ),
        "skipped": sum(1 for result in results if result.skipped),
    }
    print(json.dumps(payload, indent=2))


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run grouped LOZA SDK conformance checks."
    )
    parser.add_argument(
        "--sdk",
        choices=("all", "go", "python", "rust", "javascript", "lql"),
        default="all",
    )
    parser.add_argument("--group", choices=("all", *_all_groups()), default="all")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument(
        "--matrix",
        action="store_true",
        help="Print grouped conformance matrix, verify 100%% fixture parity, and exit.",
    )
    parser.add_argument(
        "--check-parity",
        action="store_true",
        help="Verify 100%% manifest fixture category parity across all SDKs and exit.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print structured per-check results as JSON.",
    )
    parser.add_argument(
        "--fail-on-skip",
        action="store_true",
        help="Exit non-zero if any selected check is skipped.",
    )
    args = parser.parse_args()

    if args.matrix:
        _print_matrix()
        parity_ok, report, errors = check_sdk_category_parity()
        _print_parity_summary(report, errors)
        return 0 if parity_ok else 1

    if args.check_parity:
        parity_ok, report, errors = check_sdk_category_parity()
        _print_parity_summary(report, errors)
        return 0 if parity_ok else 1

    if args.sdk == "all" and args.group == "all":
        parity_ok, report, errors = check_sdk_category_parity()
        _print_parity_summary(report, errors)
        if not parity_ok:
            return 1

    checks = _selected_checks(args.sdk, args.group)
    results: list[CheckResult] = []

    # Pre-check: is the collector reachable? (cached, only checked if needed)
    collector_ok: bool | None = None
    python_sdk_ok: bool | None = None

    for check in checks:
        if check.sdk == "lql" and not check.cwd.is_dir():
            standalone_lql_root = WORKSPACE_ROOT.parent / "lql"
            if (
                check.cwd.is_relative_to(standalone_lql_root)
                and not standalone_lql_root.is_dir()
            ):
                reason = "standalone LQL repository unavailable"
            else:
                reason = f"LQL client directory unavailable: {check.cwd}"
            results.append(_skip_result(check, reason))
            continue
        if check.group == "collector_integration":
            if collector_ok is None:
                collector_ok = _is_collector_reachable()
            if not collector_ok:
                results.append(_skip_result(check, "no collector at 127.0.0.1:9308"))
                continue

        if check.sdk == "python":
            if python_sdk_ok is None:
                python_sdk_ok = _is_python_sdk_installed()
            if not python_sdk_ok:
                results.append(_skip_result(check, "python sdk not installed"))
                continue

        results.append(_run_check(check, args.verbose, json_output=args.json))
    if args.json:
        _print_json(results)

    skipped = [result for result in results if result.skipped]
    executed = [result for result in results if not result.skipped]
    if skipped:
        severity = "ERROR" if args.fail_on_skip else "WARNING"
        print(
            f"{severity}: {len(skipped)} check(s) were skipped and did not execute:",
            file=sys.stderr,
        )
        for result in skipped:
            print(
                f"  - [{result.sdk}:{result.group}] {result.skip_reason}",
                file=sys.stderr,
            )
        if args.fail_on_skip:
            print(
                "ERROR: failing conformance run because --fail-on-skip is enabled.",
                file=sys.stderr,
            )
            return 1

    # Skipped checks are not passes. A run only succeeds if at least one check
    # actually executed and every executed check passed; a fully skipped run
    # must not report success with zero tests executed.
    passed = bool(executed) and all(result.passed for result in executed)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
