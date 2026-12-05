#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

WORKSPACE_ROOT = Path(__file__).resolve().parents[2]
SPEC_ROOT = WORKSPACE_ROOT / "spec"
COLLECTOR_ROOT = WORKSPACE_ROOT / "collector"
CORTEX_ROOT = WORKSPACE_ROOT / "cortex"
CLI_ROOT = WORKSPACE_ROOT / "cli"
MANIFEST_PATH = SPEC_ROOT / "docs" / "sdk-parity-manifest.json"
PYTHON = sys.executable


@dataclass
class StepResult:
    id: str
    category: str
    status: str
    command: list[str] = field(default_factory=list)
    cwd: str = ""
    duration_s: float = 0.0
    returncode: int | None = None
    stdout: str = ""
    stderr: str = ""
    details: dict[str, Any] = field(default_factory=dict)

@dataclass(frozen=True)
class CollectorRuntime:
    base_url: str
    ingest_token: str
    admin_token: str


def _tool_available(name: str) -> bool:
    return shutil.which(name) is not None


def _run(
    step_id: str,
    category: str,
    command: list[str],
    cwd: Path,
    *,
    env: dict[str, str] | None = None,
    ok_returncodes: tuple[int, ...] = (0,),
    timeout_s: float | None = None,
) -> StepResult:
    started = time.perf_counter()
    try:
        proc = subprocess.run(
            command,
            cwd=cwd,
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout_s,
        )
        duration_s = time.perf_counter() - started
        status = "implemented_and_passing" if proc.returncode in ok_returncodes else "implemented_and_failing"
        return StepResult(
            id=step_id,
            category=category,
            status=status,
            command=command,
            cwd=str(cwd),
            duration_s=duration_s,
            returncode=proc.returncode,
            stdout=proc.stdout[-12000:],
            stderr=proc.stderr[-12000:],
        )
    except subprocess.TimeoutExpired as exc:
        duration_s = time.perf_counter() - started
        return StepResult(
            id=step_id,
            category=category,
            status="implemented_and_failing",
            command=command,
            cwd=str(cwd),
            duration_s=duration_s,
            returncode=None,
            stdout=((exc.stdout or "")[-12000:]),
            stderr=((exc.stderr or "")[-12000:]),
            details={"reason": f"timed out after {timeout_s}s"},
        )


def _blocked(step_id: str, category: str, reason: str, status: str = "environment_blocked") -> StepResult:
    return StepResult(id=step_id, category=category, status=status, details={"reason": reason})


# The collector creates its own listener from an ``--addr`` flag, so the probe
# socket used by ``_find_free_port`` cannot be handed off to it. That makes a
# probed port a *candidate*, not a reservation: another process can claim it
# between the probe and the collector's bind (a TOCTOU race). Startup therefore
# detects a bind conflict and retries with a fresh candidate instead of trusting
# the first probe result.
_PORT_CONFLICT_MARKERS = ("address already in use", "bind: address", "eaddrinuse")
_PORT_BIND_GRACE_S = 2.0
_COLLECTOR_PORT_ATTEMPTS = 5


def _find_free_port() -> int:
    """Return a candidate loopback port that is currently available.

    The probe socket is closed before this returns, so the port is not reserved.
    Callers that hand the port to a child process must detect bind conflicts and
    retry; see :func:`_start_collector`.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _is_port_conflict_message(text: str) -> bool:
    lowered = text.lower()
    return any(marker in lowered for marker in _PORT_CONFLICT_MARKERS)


def _collector_bind_conflict(stdout_file: Path, stderr_file: Path) -> bool:
    for path in (stderr_file, stdout_file):
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        if _is_port_conflict_message(text):
            return True
    return False


def _exited_on_bind_conflict(
    proc: subprocess.Popen[str],
    stdout_file: Path,
    stderr_file: Path,
    *,
    grace_s: float | None = None,
) -> bool:
    """True if ``proc`` exited promptly with a port-bind conflict error."""
    if grace_s is None:
        grace_s = _PORT_BIND_GRACE_S
    deadline = time.monotonic() + grace_s
    while time.monotonic() < deadline:
        # The collector logs the fatal bind error before the process has fully
        # exited, so watch the log as well as the exit status.
        if _collector_bind_conflict(stdout_file, stderr_file):
            return True
        if proc.poll() is not None:
            return _collector_bind_conflict(stdout_file, stderr_file)
        time.sleep(0.05)
    return False


def _http_request(
    method: str,
    url: str,
    *,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, str]:
    request = urllib.request.Request(url, data=body, method=method)
    for key, value in (headers or {}).items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.getcode(), response.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        body_text = exc.read().decode("utf-8", errors="replace")
        return int(exc.code), body_text


def _has_encrypted_raw(response: str) -> bool:
    try:
        payload = json.loads(response)
    except json.JSONDecodeError:
        return False
    rows = payload.get("rows", []) if isinstance(payload, dict) else []
    return any(
        isinstance(row, dict) and isinstance(row.get("raw"), str) and row["raw"].startswith("enc:")
        for row in rows
    )

def _wait_for_http(url: str, *, timeout_s: float = 20.0) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            status, _ = _http_request("GET", url, timeout=2.0)
            if 200 <= status < 300:
                return True
        except Exception:
            time.sleep(0.25)
            continue
        time.sleep(0.25)
    return False


def _build_cli_config(temp_dir: Path, collector_url: str, cortex_url: str) -> Path:
    config_path = temp_dir / "loza-cli.yaml"
    config_path.write_text(
        "\n".join(
            [
                f"collector_repo_path: {COLLECTOR_ROOT.as_posix()}",
                f"cortex_repo_path: {CORTEX_ROOT.as_posix()}",
                f"spec_repo_path: {SPEC_ROOT.as_posix()}",
                f"collector_url: {collector_url}",
                "duckdb_path: loza.db",
                "spool_dir: loza-spool",
                "spool_file: spool.ndjson",
                "dlq_path: loza-dlq.ndjson",
                "cortex:",
                f"  url: {cortex_url}",
            ]
        ),
        encoding="utf-8",
    )
    return config_path


def _start_collector(
    temp_dir: Path, port: int, *, bind_attempts: int = _COLLECTOR_PORT_ATTEMPTS
) -> tuple[subprocess.Popen[str] | None, list[StepResult], CollectorRuntime | None]:
    results: list[StepResult] = []
    if not _tool_available("go"):
        results.append(_blocked("collector.build", "collector_runtime", "go is required to build the collector"))
        return None, results, None

    binary = temp_dir / ("loza-collector.exe" if os.name == "nt" else "loza-collector")
    build = _run(
        "collector.build",
        "collector_runtime",
        ["go", "build", "-o", str(binary), "./cmd/loza-collector"],
        COLLECTOR_ROOT,
    )
    results.append(build)
    if build.status != "implemented_and_passing":
        return None, results, None

    auth_server_secret = "collector-integration-auth-server-secret"
    ingest_secret = "collector-integration-ingest-secret"
    admin_secret = "collector-integration-admin-secret"
    storage_encryption_key = "collector-integration-storage-encryption-key"
    config_path = temp_dir / "collector.yaml"
    config_path.write_text(
        "\n".join(
            [
                'version: "1.0"',
                "auth:",
                "  enabled: true",
                '  header: "Authorization"',
                "  server_secret: ${COLLECTOR_AUTH_SERVER_SECRET}",
                "  cache_ttl: 1m",
                "  negative_cache_ttl: 1s",
                "  keys:",
                "    - name: integration-ingest",
                "      key_id: kingest",
                "      secret_env: COLLECTOR_INGEST_KEY_SECRET",
                "      kind: sec",
                "      roles: [collector_ingest_server]",
                "    - name: integration-admin",
                "      key_id: kadmin",
                "      secret_env: COLLECTOR_ADMIN_KEY_SECRET",
                "      kind: sec",
                "      roles: [project_admin]",
                "lql:",
                "  enabled: false",
                "storage:",
                "  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY",
                "duckdb:",
                f"  path: {json.dumps(str(temp_dir / 'collector.duckdb'))}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    env = os.environ.copy()
    env.update(
        {
            "COLLECTOR_AUTH_SERVER_SECRET": auth_server_secret,
            "COLLECTOR_INGEST_KEY_SECRET": ingest_secret,
            "COLLECTOR_ADMIN_KEY_SECRET": admin_secret,
            "LOZA_STORAGE_ENCRYPTION_KEY": storage_encryption_key,
        }
    )
    stdout_file = temp_dir / "collector.stdout.log"
    stderr_file = temp_dir / "collector.stderr.log"

    for attempt in range(bind_attempts):
        with stdout_file.open("w", encoding="utf-8") as stdout_handle, stderr_file.open(
            "w", encoding="utf-8"
        ) as stderr_handle:
            proc = subprocess.Popen(
                [str(binary), "run", "-c", str(config_path), "--addr", f"127.0.0.1:{port}"],
                cwd=COLLECTOR_ROOT,
                env=env,
                stdout=stdout_handle,
                stderr=stderr_handle,
                text=True,
            )

        if not _exited_on_bind_conflict(proc, stdout_file, stderr_file):
            return (
                proc,
                results,
                CollectorRuntime(
                    base_url=f"http://127.0.0.1:{port}",
                    ingest_token=f"lz_sec_live_kingest_{ingest_secret}",
                    admin_token=f"lz_sec_live_kadmin_{admin_secret}",
                ),
            )

        _stop_process(proc)
        if attempt + 1 < bind_attempts:
            # Another process claimed the probed port before the collector could
            # bind it; try a fresh candidate instead of failing the whole flow.
            port = _find_free_port()

    results.append(
        _blocked(
            "collector.start",
            "collector_runtime",
            f"collector could not bind a free port after {bind_attempts} attempts",
            "implemented_and_failing",
        )
    )
    return None, results, None


def _stop_process(proc: subprocess.Popen[str] | None) -> None:
    if proc is None:
        return
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def run_collector_smoke() -> list[StepResult]:
    results: list[StepResult] = []
    with tempfile.TemporaryDirectory(prefix="loza-collector-smoke-") as raw_dir:
        temp_dir = Path(raw_dir)
        port = _find_free_port()
        proc, startup_results, collector = _start_collector(temp_dir, port)
        results.extend(startup_results)
        if proc is None or collector is None:
            return results
        try:
            started = time.perf_counter()
            healthy = _wait_for_http(collector.base_url + "/health")
            results.append(
                StepResult(
                    id="collector.health",
                    category="collector_runtime",
                    status="implemented_and_passing" if healthy else "implemented_and_failing",
                    duration_s=time.perf_counter() - started,
                    details={"url": collector.base_url + "/health"},
                )
            )
            if not healthy:
                return results

            version_status, version_body = _http_request("GET", collector.base_url + "/version")
            results.append(
                StepResult(
                    id="collector.version",
                    category="collector_runtime",
                    status="implemented_and_passing" if version_status == 200 else "implemented_and_failing",
                    duration_s=0.0,
                    details={"response": version_body},
                )
            )

            unauthorized_status, unauthorized_body = _http_request("GET", collector.base_url + "/status")
            unauthorized_ok = (
                unauthorized_status == 401
                and unauthorized_body.strip() == '{"error":"unauthorized"}'
            )
            results.append(
                StepResult(
                    id="collector.unauthenticated_request",
                    category="collector_runtime",
                    status="implemented_and_passing" if unauthorized_ok else "implemented_and_failing",
                    duration_s=0.0,
                    details={"response": unauthorized_body},
                )
            )

            marker = f"collector-smoke-{int(time.time())}"
            payload = {
                "schema_version": "v1",
                "event_version": "v1",
                "event_id": f"evt_{marker}",
                "timestamp": "2026-05-23T00:00:00Z",
                "service": "collector-smoke",
                "event": "collector.smoke",
                "kind": "cli",
                "level": "info",
                "outcome": "success",
                "event_state": "finished",
                "attrs": {"test_marker": marker},
            }
            ingest_status, ingest_body = _http_request(
                "POST",
                collector.base_url + "/events",
                body=json.dumps(payload).encode("utf-8"),
                headers={
                    "Authorization": f"Bearer {collector.ingest_token}",
                    "Content-Type": "application/json",
                },
            )
            results.append(
                StepResult(
                    id="collector.ingest",
                    category="collector_runtime",
                    status="implemented_and_passing" if ingest_status in (200, 202) else "implemented_and_failing",
                    details={"response": ingest_body, "marker": marker},
                )
            )

            time.sleep(1.0)
            query_status, query_body = _http_request(
                "POST",
                collector.base_url + "/query",
                body=json.dumps({"query": "SELECT raw FROM events ORDER BY timestamp DESC LIMIT 20"}).encode("utf-8"),
                headers={
                    "Authorization": f"Bearer {collector.admin_token}",
                    "Content-Type": "application/json",
                },
            )
            query_ok = query_status == 200 and _has_encrypted_raw(query_body)
            results.append(
                StepResult(
                    id="collector.query",
                    category="collector_runtime",
                    status="implemented_and_passing" if query_ok else "implemented_and_failing",
                    details={"response": query_body, "marker": marker},
                )
            )
        except urllib.error.URLError as exc:
            results.append(
                StepResult(
                    id="collector.http",
                    category="collector_runtime",
                    status="implemented_and_failing",
                    details={"error": str(exc)},
                )
            )
        finally:
            _stop_process(proc)
    return results


def run_cli_flow() -> list[StepResult]:
    results: list[StepResult] = []
    if not _tool_available("go"):
        return [_blocked("cli.build", "cli_runtime", "go is required to build the CLI")]

    with tempfile.TemporaryDirectory(prefix="loza-cli-flow-") as raw_dir:
        temp_dir = Path(raw_dir)
        port = _find_free_port()
        collector_proc, startup_results, collector = _start_collector(temp_dir, port)
        results.extend(startup_results)
        if collector_proc is None or collector is None:
            return results

        cli_binary = temp_dir / ("loza.exe" if os.name == "nt" else "loza")
        build = _run("cli.build", "cli_runtime", ["go", "build", "-o", str(cli_binary), "./cmd/loza"], CLI_ROOT)
        results.append(build)
        if build.status != "implemented_and_passing":
            _stop_process(collector_proc)
            return results

        config_path = _build_cli_config(temp_dir, collector.base_url, "http://127.0.0.1:9312")
        env = os.environ.copy()
        env["LOZA_CLI_CONFIG"] = str(config_path)
        env["LOZA_API_KEY"] = collector.admin_token

        if not _wait_for_http(collector.base_url + "/health"):
            results.append(_blocked("cli.collector", "cli_runtime", "collector did not become healthy", "implemented_and_failing"))
            _stop_process(collector_proc)
            return results

        results.append(_run("cli.schema_validate", "cli_runtime", [str(cli_binary), "schema", "validate"], CLI_ROOT, env=env))
        results.append(_run("cli.status", "cli_runtime", [str(cli_binary), "--output=json", "status"], CLI_ROOT, env=env))

        marker = f"cli-flow-{int(time.time())}"
        attrs = json.dumps({"test_marker": marker})
        env["LOZA_API_KEY"] = collector.ingest_token
        emit = _run(
            "cli.emit",
            "cli_runtime",
            [str(cli_binary), "emit", "sample", "--service", "cli-flow", "--event", "cli.flow", "--attrs", attrs],
            CLI_ROOT,
            env=env,
        )
        results.append(emit)

        time.sleep(1.0)
        try:
            query_status, query_body = _http_request(
                "POST",
                collector.base_url + "/query",
                body=json.dumps({"query": "SELECT raw FROM events ORDER BY timestamp DESC LIMIT 20"}).encode("utf-8"),
                headers={
                    "Authorization": f"Bearer {collector.admin_token}",
                    "Content-Type": "application/json",
                },
            )
        except urllib.error.URLError as exc:
            results.append(
                StepResult(
                    id="cli.query_roundtrip",
                    category="cli_runtime",
                    status="implemented_and_failing",
                    details={"marker": marker, "error": str(exc)},
                )
            )
        else:
            results.append(
                StepResult(
                    id="cli.query_roundtrip",
                    category="cli_runtime",
                    status="implemented_and_passing" if query_status == 200 and _has_encrypted_raw(query_body) else "implemented_and_failing",
                    details={"marker": marker, "response": query_body},
                )
            )

        _stop_process(collector_proc)
    return results


def run_cortex_full_stack() -> list[StepResult]:
    results: list[StepResult] = []
    if not _tool_available("docker"):
        return [_blocked("cortex.docker", "cortex_runtime", "docker is required for the cortex full-stack flow")]

    compose_version = _run(
        "cortex.compose.version",
        "cortex_runtime",
        ["docker", "compose", "version"],
        CORTEX_ROOT,
        timeout_s=30,
    )
    results.append(compose_version)
    if compose_version.status != "implemented_and_passing":
        results[-1].status = "environment_blocked"
        results[-1].details["reason"] = "docker compose is unavailable"
        return results

    compose_env = os.environ.copy()
    compose_env.setdefault("POSTGRES_PASSWORD", "loza-integration-postgres-password")
    compose_env.setdefault("CORTEX_API_KEYS", "integration:loza-integration-cortex-api-key:admin")

    up = _run(
        "cortex.compose.up",
        "cortex_runtime",
        ["docker", "compose", "-f", "configs/docker-compose.yml", "up", "--build", "-d", "--wait"],
        CORTEX_ROOT,
        env=compose_env,
        timeout_s=120,
    )
    compose_err = (up.stderr or "").lower()
    if up.status != "implemented_and_passing" and (
        "error during connect" in compose_err
        or "dockerdesktoplinuxengine" in compose_err
        or "cannot find the file specified" in compose_err
        or "daemon" in compose_err
    ):
        up.status = "environment_blocked"
        up.details["reason"] = "docker engine is unavailable"
    results.append(up)
    if up.status != "implemented_and_passing":
        if up.status != "environment_blocked":
            results.append(
                _run(
                    "cortex.compose.down",
                    "cortex_runtime",
                    ["docker", "compose", "-f", "configs/docker-compose.yml", "down", "--remove-orphans"],
                    CORTEX_ROOT,
                    env=compose_env,
                    ok_returncodes=(0,),
                    timeout_s=60,
                )
            )
        return results

    try:
        health_ok = _wait_for_http("http://127.0.0.1:9312/healthz", timeout_s=30.0)
        ready_ok = _wait_for_http("http://127.0.0.1:9312/readyz", timeout_s=30.0)
        results.append(
            StepResult(
                id="cortex.healthz",
                category="cortex_runtime",
                status="implemented_and_passing" if health_ok else "implemented_and_failing",
            )
        )
        results.append(
            StepResult(
                id="cortex.readyz",
                category="cortex_runtime",
                status="implemented_and_passing" if ready_ok else "implemented_and_failing",
            )
        )
        if _tool_available("go"):
            results.append(
                _run(
                    "cortex.grpc_provenance",
                    "cortex_runtime",
                    ["go", "test", "./internal/api", "-count=1", "-run", "TestGRPCServerProvenanceIsGrpc"],
                    CORTEX_ROOT,
                    timeout_s=180,
                )
            )
            results.append(
                _run(
                    "collector.cortex_bridge",
                    "cortex_runtime",
                    ["go", "test", "./cmd/loza-collector", "-count=1", "-run", "TestCortexBridge"],
                    COLLECTOR_ROOT,
                    timeout_s=180,
                )
            )
        else:
            results.append(_blocked("cortex.go_tests", "cortex_runtime", "go is unavailable for bridge/provenance tests"))
    finally:
        results.append(
            _run(
                "cortex.compose.down",
                "cortex_runtime",
                ["docker", "compose", "-f", "configs/docker-compose.yml", "down", "--remove-orphans"],
                CORTEX_ROOT,
                env=compose_env,
                ok_returncodes=(0,),
                timeout_s=60,
            )
        )
    return results


def run_baseline_product_suites() -> list[StepResult]:
    results: list[StepResult] = []
    if _tool_available("go"):
        results.append(_run("spec.go", "baseline", ["go", "test", "./..."], SPEC_ROOT, timeout_s=300))
        results.append(_run("collector.go", "baseline", ["go", "test", "./..."], COLLECTOR_ROOT, timeout_s=300))
        results.append(_run("cortex.go", "baseline", ["go", "test", "./..."], CORTEX_ROOT, timeout_s=300))
        results.append(_run("cli.go", "baseline", ["go", "test", "./..."], CLI_ROOT, timeout_s=300))
    else:
        results.extend(
            [
                _blocked("spec.go", "baseline", "go is unavailable"),
                _blocked("collector.go", "baseline", "go is unavailable"),
                _blocked("cortex.go", "baseline", "go is unavailable"),
                _blocked("cli.go", "baseline", "go is unavailable"),
            ]
        )
    results.append(_run("spec.py", "baseline", [PYTHON, "-m", "pytest", "tests", "-q"], SPEC_ROOT, timeout_s=180))
    return results


def run_shared_sdk_conformance() -> list[StepResult]:
    results: list[StepResult] = []
    # Only the JavaScript SDK checks need a JS runtime. Do not let a missing
    # `node` short-circuit the Go/Python/Rust collector e2e flows below, which
    # have their own tool guards and do not depend on node.
    node_available = _tool_available("node")

    with tempfile.TemporaryDirectory(prefix="loza-shared-conformance-") as raw_dir:
        temp_dir = Path(raw_dir)
        collector_port = _find_free_port()
        collector_proc, startup_results, collector = _start_collector(temp_dir, collector_port)
        results.extend(startup_results)
        if collector_proc is None or collector is None:
            return results
        try:
            if not _wait_for_http(collector.base_url + "/health", timeout_s=30):
                results.append(_blocked("sdk.shared_conformance", "sdk_conformance", "collector did not become healthy", "implemented_and_failing"))
                return results

            env = os.environ.copy()
            env["LOZA_TEST_COLLECTOR_URL"] = collector.base_url
            env["LOZA_API_KEY"] = collector.ingest_token
            env["LOZA_COLLECTOR_API_KEY"] = collector.ingest_token
            env["LOZA_TEST_COLLECTOR_ADMIN_KEY"] = collector.admin_token

            conformance_env = env.copy()
            for key in (
                "LOZA_TEST_COLLECTOR_URL",
                "LOZA_API_KEY",
                "LOZA_COLLECTOR_API_KEY",
                "LOZA_TEST_COLLECTOR_ADMIN_KEY",
            ):
                conformance_env.pop(key, None)

            def conformance_step(sdk: str, step_id: str) -> StepResult:
                return _run(
                    step_id,
                    "sdk_conformance",
                    [PYTHON, "conformance/runner.py", "--sdk", sdk, "--group", "all", "--json"],
                    SPEC_ROOT,
                    env=conformance_env,
                    timeout_s=600,
                )

            # The runner crashes on a missing JS runtime for the javascript
            # SDK checks, so gate just those on node. Every other SDK can be
            # checked without node.
            if node_available and _tool_available("cargo"):
                results.append(
                    _run(
                        "sdk.shared_conformance",
                        "sdk_conformance",
                        [PYTHON, "conformance/runner.py", "--sdk", "all", "--group", "all", "--json"],
                        SPEC_ROOT,
                        env=conformance_env,
                        timeout_s=600,
                    )
                )
            elif node_available:
                for sdk_name in ("javascript", "go", "python"):
                    results.append(conformance_step(sdk_name, f"sdk.shared_conformance.{sdk_name}"))
            else:
                results.append(
                    _blocked("sdk.shared_conformance.javascript", "sdk_conformance", "node is unavailable")
                )
                non_js_sdks = ["go", "python"]
                if _tool_available("cargo"):
                    non_js_sdks.append("rust")
                for sdk_name in non_js_sdks:
                    results.append(conformance_step(sdk_name, f"sdk.shared_conformance.{sdk_name}"))
            results.append(
                _run(
                    "sdk.go.collector_e2e",
                    "sdk_conformance",
                    ["go", "test", ".", "-count=1"],
                    WORKSPACE_ROOT / "sdks" / "go" / "tests" / "e2e",
                    env=env,
                    timeout_s=180,
                )
                if _tool_available("go")
                else _blocked("sdk.go.collector_e2e", "sdk_conformance", "go is unavailable")
            )
            results.append(
                _run(
                    "sdk.js.collector_e2e",
                    "sdk_conformance",
                    ["npm.cmd" if os.name == "nt" else "npm", "test"],
                    WORKSPACE_ROOT / "sdks" / "js",
                    env=env,
                    timeout_s=180,
                )
                if node_available and _tool_available("npm")
                else _blocked("sdk.js.collector_e2e", "sdk_conformance", "node/npm is unavailable")
            )
            results.append(
                _run(
                    "sdk.py.collector_e2e",
                    "sdk_conformance",
                    [PYTHON, "-m", "pytest", "-q", "tests/test_e2e_live.py"],
                    WORKSPACE_ROOT / "sdks" / "py",
                    env=env,
                    timeout_s=180,
                )
            )
            results.append(
                _run(
                    "sdk.rs.collector_e2e",
                    "sdk_conformance",
                    ["cargo", "test", "--test", "collector_e2e", "--", "--include-ignored"],
                    WORKSPACE_ROOT / "sdks" / "rs",
                    env=env,
                    timeout_s=300,
                )
                if _tool_available("cargo")
                else _blocked("sdk.rs.collector_e2e", "sdk_conformance", "cargo is unavailable")
            )
        finally:
            _stop_process(collector_proc)
    return results

def run_go_collector_e2e() -> list[StepResult]:
    if not _tool_available("go"):
        return [_blocked("sdk.go.collector_e2e", "sdk_conformance", "go is unavailable")]

    with tempfile.TemporaryDirectory(prefix="loza-go-e2e-") as raw_dir:
        temp_dir = Path(raw_dir)
        collector_proc, startup_results, collector = _start_collector(temp_dir, _find_free_port())
        results = list(startup_results)
        if collector_proc is None or collector is None:
            return results
        try:
            if not _wait_for_http(collector.base_url + "/health", timeout_s=30):
                results.append(
                    _blocked(
                        "sdk.go.collector_e2e",
                        "sdk_conformance",
                        "collector did not become healthy",
                        "implemented_and_failing",
                    )
                )
                return results

            env = os.environ.copy()
            env["LOZA_TEST_COLLECTOR_URL"] = collector.base_url
            env["LOZA_API_KEY"] = collector.ingest_token
            env["LOZA_COLLECTOR_API_KEY"] = collector.ingest_token
            env["LOZA_TEST_COLLECTOR_ADMIN_KEY"] = collector.admin_token
            results.append(
                _run(
                    "sdk.go.collector_e2e",
                    "sdk_conformance",
                    ["go", "test", ".", "-count=1"],
                    WORKSPACE_ROOT / "sdks" / "go" / "tests" / "e2e",
                    env=env,
                    timeout_s=180,
                )
            )
        finally:
            _stop_process(collector_proc)
    return results




# Each SDK method family is verified by its own dedicated behavioral test. A
# family that is absent from this table has no test covering it and must never be
# reported as implemented_and_passing (MASS-0862 / issue #950). Note that
# `http_and_framework_helpers` is intentionally omitted: no SDK category suite
# contains a behavioral test for that family.
_FAMILY_TEST_SELECTORS: dict[str, dict[str, str]] = {
    "client_creation_and_configuration": {
        "go": "TestClientCreationAndConfiguration",
        "js": "tests/client_creation.test.ts",
        "py": "tests/test_client_creation.py",
        "rs": "client_creation",
    },
    "basic_logging_and_events": {
        "go": "TestBasicLoggingAndEventFacades",
        "js": "tests/basic_logging_events.test.ts",
        "py": "tests/test_basic_logging_events.py",
        "rs": "basic_logging_events",
    },
    "lifecycle": {
        "go": "TestLifecycleEventHelpers",
        "js": "tests/lifecycle_event.test.ts",
        "py": "tests/test_lifecycle_event.py",
        "rs": "lifecycle_event",
    },
    "process_group_timer_stopwatch": {
        "go": "TestProcessGroupTimerAndStopwatchHelpers",
        "js": "tests/process_group_timer_stopwatch.test.ts",
        "py": "tests/test_process_group_timer_stopwatch.py",
        "rs": "process_group_timer_stopwatch",
    },
    "typed_attributes": {
        "go": "TestTypedAttributeHelpers",
        "js": "tests/typed_attribute_helpers.test.ts",
        "py": "tests/test_typed_attribute_helpers.py",
        "rs": "typed_attribute_helpers",
    },
    "identity_and_domain_helpers": {
        "go": "TestIdentityDomainHelpers",
        "js": "tests/identity_domain_helpers.test.ts",
        "py": "tests/test_identity_domain_helpers.py",
        "rs": "identity_domain_helpers",
    },
    "sink_queue_flush_shutdown": {
        "go": "TestSinkQueueFlushAndShutdownHelpers",
        "js": "tests/sink_queue_flush_shutdown.test.ts",
        "py": "tests/test_sink_queue_flush_shutdown.py",
        "rs": "sink_queue_flush_shutdown",
    },
    "sampling_and_policy": {
        "go": "TestSamplingAndPolicyHelpers",
        "js": "tests/sampling_policy.test.ts",
        "py": "tests/test_sampling_policy.py",
        "rs": "sampling_policy",
    },
    "testing_and_conformance": {
        "go": "TestTestingAndConformanceHelpers",
        "js": "tests/testing_conformance.test.ts",
        "py": "tests/test_testing_conformance.py",
        "rs": "testing_conformance",
    },
    "collector_api_and_cli": {
        "go": "TestCollectorAndCortexClientFamilies",
        "js": "tests/collector_api_cli.test.ts",
        "py": "tests/test_collector_api_cli.py",
        "rs": "collector_api_cli",
    },
}

_SDK_ALIASES = {
    "go": "go",
    "golang": "go",
    "js": "js",
    "javascript": "js",
    "typescript": "js",
    "py": "py",
    "python": "py",
    "rs": "rs",
    "rust": "rs",
}

_SDK_CATEGORY_ROOTS = {
    "go": WORKSPACE_ROOT / "sdks" / "go",
    "js": WORKSPACE_ROOT / "sdks" / "js",
    "py": WORKSPACE_ROOT / "sdks" / "py",
    "rs": WORKSPACE_ROOT / "sdks" / "rs",
}

# A None entry means the interpreter (PYTHON) is always available.
_SDK_CATEGORY_TOOLS = {"go": "go", "js": "node", "py": None, "rs": "cargo"}


def _normalize_sdk(sdk: str) -> str:
    return _SDK_ALIASES.get(sdk.lower(), sdk.lower())


def _family_step_id(sdk: str, family: str) -> str:
    return f"sdk.{_normalize_sdk(sdk)}.family.{family}"


def _sdk_family_command(sdk: str, selector: str) -> tuple[list[str], Path, float]:
    if sdk == "go":
        return (
            ["go", "test", "./tests/conformance", "-run", f"^{selector}$", "-count=1"],
            _SDK_CATEGORY_ROOTS["go"],
            180.0,
        )
    if sdk == "js":
        return (
            ["node", "--test", "--test-concurrency=1", "--experimental-strip-types", selector],
            _SDK_CATEGORY_ROOTS["js"],
            180.0,
        )
    if sdk == "py":
        return ([PYTHON, "-m", "pytest", selector, "-q"], _SDK_CATEGORY_ROOTS["py"], 180.0)
    if sdk == "rs":
        return (["cargo", "test", "-q", "--test", selector], _SDK_CATEGORY_ROOTS["rs"], 240.0)
    raise ValueError(f"unknown sdk: {sdk}")


def run_sdk_category_suites() -> list[StepResult]:
    results: list[StepResult] = []
    for sdk in ("go", "js", "py", "rs"):
        tool = _SDK_CATEGORY_TOOLS[sdk]
        tool_ready = tool is None or _tool_available(tool)
        for family, selectors in _FAMILY_TEST_SELECTORS.items():
            if sdk not in selectors:
                continue
            step_id = _family_step_id(sdk, family)
            if not tool_ready:
                results.append(_blocked(step_id, "sdk_categories", f"{tool} is unavailable"))
                continue
            command, cwd, timeout_s = _sdk_family_command(sdk, selectors[sdk])
            results.append(_run(step_id, "sdk_categories", command, cwd, timeout_s=timeout_s))
    return results


def _family_status_from_results(result_map: dict[str, StepResult], sdk: str, family: str) -> dict[str, Any]:
    normalized_sdk = _normalize_sdk(sdk)
    # A family can only be verified when a behavioral test actually covers it
    # for this SDK. Families without such a test (e.g. http_and_framework_helpers)
    # are never promoted to implemented_and_passing by a blanket suite result.
    if normalized_sdk not in _FAMILY_TEST_SELECTORS.get(family, {}):
        return {
            "status": "documented_but_not_behaviorally_verified",
            "reason": f"no behavioral test covers '{family}' for sdk '{normalized_sdk}'",
        }
    step_id = _family_step_id(normalized_sdk, family)
    result = result_map.get(step_id)
    if result is None:
        return {
            "status": "documented_but_not_behaviorally_verified",
            "reason": f"missing suite result {step_id}",
        }
    if result.status == "implemented_and_passing":
        return {"status": "implemented_and_passing", "evidence": step_id}
    if result.status == "environment_blocked":
        return {"status": "environment_blocked", "reason": result.details.get("reason", "")}
    return {"status": "implemented_and_failing", "evidence": step_id}


def build_matrix(results: list[StepResult]) -> dict[str, Any]:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    result_map = {result.id: result for result in results}
    family_matrix: dict[str, dict[str, Any]] = {}
    for sdk in manifest["sdks"]:
        family_matrix[sdk] = {}
        for family, methods in manifest["method_catalog"].items():
            family_matrix[sdk][family] = {
                "methods": methods,
                **_family_status_from_results(result_map, sdk, family),
            }
    return {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "workspace_root": str(WORKSPACE_ROOT),
        "manifest": {
            "path": str(MANIFEST_PATH),
            "version": manifest["version"],
            "stability": manifest["stability"],
        },
        "results": [asdict(result) for result in results],
        "sdk_method_families": family_matrix,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run platform-safe LOZA verification flows and emit a machine-readable matrix.")
    parser.add_argument(
        "--flow",
        choices=("collector_smoke", "cli_flow", "cortex_full_stack", "sdk_collector_e2e", "go_collector_e2e", "matrix"),
        default="matrix",
    )
    parser.add_argument("--json-out", help="Write JSON output to this path.")
    args = parser.parse_args()

    if args.flow == "collector_smoke":
        results = run_collector_smoke()
        payload: dict[str, Any] = {"flow": args.flow, "results": [asdict(result) for result in results]}
    elif args.flow == "cli_flow":
        results = run_cli_flow()
        payload = {"flow": args.flow, "results": [asdict(result) for result in results]}
    elif args.flow == "cortex_full_stack":
        results = run_cortex_full_stack()
        payload = {"flow": args.flow, "results": [asdict(result) for result in results]}
    elif args.flow == "sdk_collector_e2e":
        results = run_shared_sdk_conformance()
        payload = {"flow": args.flow, "results": [asdict(result) for result in results]}
    elif args.flow == "go_collector_e2e":
        results = run_go_collector_e2e()
        payload = {"flow": args.flow, "results": [asdict(result) for result in results]}
    else:
        results = []
        results.extend(run_baseline_product_suites())
        results.extend(run_shared_sdk_conformance())
        results.extend(run_sdk_category_suites())
        results.extend(run_collector_smoke())
        results.extend(run_cli_flow())
        results.extend(run_cortex_full_stack())
        payload = build_matrix(results)

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(json.dumps(payload, indent=2))

    statuses = [result["status"] if isinstance(result, dict) else result.status for result in payload.get("results", [])]
    if args.flow == "matrix":
        statuses = [result["status"] for result in payload["results"]]
    failed = any(status == "implemented_and_failing" for status in statuses)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
