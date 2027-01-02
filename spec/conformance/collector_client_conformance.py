#!/usr/bin/env python3
"""BuildMux-backed cross-SDK CollectorClient conformance harness.

Starts the real collector HTTP router (`collector/server/http.BuildMux`) via
`collector/cmd/conformance-router` and exercises all four SDKs (Python, Go,
Rust, JS/TS) in both `legacy` (unscoped) and `scoped` (`collectorName="prod-east"`)
modes. Fails if any SDK sends a mismatched HTTP verb, wrong path, missing
`application/json` Content-Type, non-canonical ingest envelope, scopes a
`globalRoute`/`public` endpoint, forgets to scope a `dataRoute` endpoint, or
swallows 4xx/5xx responses.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
COLLECTOR_DIR = REPO_ROOT / "collector"
GO_SDK_DIR = REPO_ROOT / "sdks" / "go"
RS_SDK_DIR = REPO_ROOT / "sdks" / "rs"
JS_SDK_DIR = REPO_ROOT / "sdks" / "js"
PY_SDK_SRC = REPO_ROOT / "sdks" / "py" / "src"
ROUTES_MANIFEST = REPO_ROOT / "spec" / "collector-routes.json"

SCOPED_COLLECTOR = "prod-east"


def _http_json(method: str, url: str) -> Any:
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _run_python_driver(base_url: str, collector_name: str | None) -> None:
    if str(PY_SDK_SRC) not in sys.path:
        sys.path.insert(0, str(PY_SDK_SRC))
    import loza

    client = loza.CollectorClient(
        base_url,
        collector_name=collector_name,
        service="conformance",
        enable_compression=False,
    )

    # Public routes
    assert client.health() is True, "python health() returned False"
    assert client.ready() is True, "python ready() returned False"
    assert client.version()["version"] == "1.0.0"

    # Data routes
    assert client.status()["status"] == "ok"
    valid_event = {
        "schema_version": "v1",
        "event_version": "v1",
        "event_id": "evt_1",
        "timestamp": "2026-05-24T00:00:00Z",
        "service": "conformance",
        "event": "conformance.event",
        "kind": "event",
        "level": "info",
        "outcome": "success",
        "event_state": "finished",
    }
    res = client.ingest([json.dumps(valid_event)])
    assert res.accepted == 1, f"python ingest accepted={res.accepted}"
    assert client.validate({"event": "conformance.event"})["valid"] is True
    assert isinstance(client.query(query="select 1"), dict)
    assert client.query_lql("service = 'conformance'", limit=10)["total"] == 0
    assert isinstance(client.tail(limit="5"), dict)
    assert isinstance(client.delete(event_id="evt_1"), dict)
    assert isinstance(client.delete(tenant_id="ten_1"), dict)
    assert isinstance(client.delete(user_id="usr_1"), dict)
    assert isinstance(client.keys_create(name="conformance-key"), dict)
    assert isinstance(client.keys_revoke("key_1"), dict)
    assert isinstance(client.keys_rotate("key_1"), dict)
    assert isinstance(client.sinks_list(), dict)
    assert client.policy_validate({"sample_rate": 1.0})["valid"] is True
    assert client.schema_check({"event": "conformance.event"})["valid"] is True

    # Global routes
    assert isinstance(client.replay(event_ids=["evt_1"]), dict)
    assert isinstance(client.dlq_list(limit="5"), dict)
    assert isinstance(client.dlq_read("dlq_1"), dict)
    assert isinstance(client.dlq_replay("dlq_1"), dict)
    assert isinstance(client.dlq_replay_all(), dict)
    assert isinstance(client.sinks_test("stdout"), dict)
    assert client.schema_publish({"schema": "v1"})["published"] is True
    assert client.retention_apply({"days": 7})["applied"] is True

    # Verify 5xx error is raised (not swallowed)
    _http_json("POST", f"{base_url}/__conformance/fail-next?status=500")
    try:
        client.query(query="select 1")
    except urllib.error.HTTPError as exc:
        assert exc.code == 500, f"expected HTTP 500, got {exc.code}"
    else:
        raise AssertionError("python CollectorClient swallowed HTTP 500 on query()")


def _run_subprocess(cmd: list[str], cwd: Path, label: str) -> None:
    proc = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, timeout=180)
    if proc.returncode != 0:
        raise RuntimeError(
            f"{label} failed (exit {proc.returncode}):\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )


def _run_sdk(sdk: str, base_url: str, collector_name: str | None) -> None:
    if sdk == "python":
        _run_python_driver(base_url, collector_name)
        return
    if sdk == "go":
        cmd = ["go", "run", "./cmd/collector-client-conformance", "--url", base_url]
        if collector_name:
            cmd.extend(["--collector", collector_name])
        _run_subprocess(cmd, GO_SDK_DIR, f"go ({collector_name or 'legacy'})")
        return
    if sdk == "rust":
        cmd = [
            "cargo",
            "run",
            "--quiet",
            "--example",
            "collector_client_conformance",
            "--",
            "--url",
            base_url,
        ]
        if collector_name:
            cmd.extend(["--collector", collector_name])
        _run_subprocess(cmd, RS_SDK_DIR, f"rust ({collector_name or 'legacy'})")
        return
    if sdk == "js":
        cmd = ["bun", "run", "scripts/collector-client-conformance.ts", "--url", base_url]
        if collector_name:
            cmd.extend(["--collector", collector_name])
        _run_subprocess(cmd, JS_SDK_DIR, f"js ({collector_name or 'legacy'})")
        return
    raise ValueError(f"unknown sdk: {sdk}")


def _verify_recorded_requests(
    sdk: str,
    mode: str,
    collector_name: str | None,
    requests: list[dict[str, Any]],
) -> None:
    prefix = f"/collectors/{collector_name}" if collector_name else ""

    # Separate normal requests from the intentional injected 500 check.
    normal = [r for r in requests if r["route_mode"] != "injected"]
    injected = [r for r in requests if r["route_mode"] == "injected"]

    assert len(injected) == 1 and injected[0]["status"] == 500, (
        f"[{sdk}/{mode}] expected 1 injected 500 request, got: {injected}"
    )

    bad = [r for r in normal if not (200 <= r["status"] < 300)]
    assert not bad, f"[{sdk}/{mode}] non-2xx requests hit BuildMux: {bad}"

    seen = {(r["method"], r["path"]) for r in normal}

    expected_public = {
        ("GET", "/health"),
        ("GET", "/ready"),
        ("GET", "/version"),
    }
    expected_data = {
        ("GET", f"{prefix}/status"),
        ("POST", f"{prefix}/events"),
        ("POST", f"{prefix}/validate"),
        ("POST", f"{prefix}/query"),
        ("POST", f"{prefix}/lql/query"),
        ("GET", f"{prefix}/tail"),
        ("DELETE", f"{prefix}/events/evt_1"),
        ("DELETE", f"{prefix}/events/by-tenant/ten_1"),
        ("DELETE", f"{prefix}/events/by-user/usr_1"),
        ("POST", f"{prefix}/keys"),
        ("DELETE", f"{prefix}/keys/key_1"),
        ("POST", f"{prefix}/keys/key_1/rotate"),
        ("GET", f"{prefix}/sinks"),
        ("POST", f"{prefix}/policy/validate"),
        ("POST", f"{prefix}/schema/check"),
    }
    expected_global = {
        ("POST", "/replay"),
        ("GET", "/dlq"),
        ("GET", "/dlq/dlq_1"),
        ("POST", "/dlq/dlq_1/replay"),
        ("POST", "/dlq/replay"),
        ("POST", "/sinks/stdout/test"),
        ("POST", "/schema/publish"),
        ("POST", "/retention/apply"),
    }

    expected_all = expected_public | expected_data | expected_global
    missing = sorted(expected_all - seen)
    assert not missing, f"[{sdk}/{mode}] missing expected BuildMux routes: {missing}"

    # Bare DELETE /events must never be issued.
    assert ("DELETE", "/events") not in seen and ("DELETE", f"{prefix}/events") not in seen, (
        f"[{sdk}/{mode}] bare DELETE /events must never be issued"
    )

    # Verify scoping modes reported by BuildMux collectorProtect.
    for req in normal:
        pair = (req["method"], req["path"])
        if pair in expected_public:
            assert req["route_mode"] == "public", (
                f"[{sdk}/{mode}] public route {pair} had unexpected mode {req['route_mode']}"
            )
        elif pair in expected_data:
            if collector_name:
                assert req["route_mode"] == "canonical" and req["collector"] == collector_name, (
                    f"[{sdk}/{mode}] data route {pair} was not routed canonically to {collector_name}: {req}"
                )
            else:
                assert req["route_mode"] == "legacy" and req["collector"] == "default", (
                    f"[{sdk}/{mode}] data route {pair} was not routed in legacy mode: {req}"
                )
        elif pair in expected_global:
            assert not req["path"].startswith("/collectors/"), (
                f"[{sdk}/{mode}] global route {pair} must remain unscoped"
            )
            assert req["route_mode"] == "legacy", (
                f"[{sdk}/{mode}] global route {pair} had unexpected mode {req['route_mode']}"
            )


def main() -> int:
    assert ROUTES_MANIFEST.is_file(), f"missing route manifest: {ROUTES_MANIFEST}"

    # Pre-build the Go router binary once so startup is fast and deterministic.
    router_bin = Path("/tmp/loza-conformance-router")
    _run_subprocess(
        ["go", "build", "-o", str(router_bin), "./cmd/conformance-router"],
        COLLECTOR_DIR,
        "build conformance-router",
    )

    proc = subprocess.Popen(
        [str(router_bin)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=os.environ.copy(),
    )
    try:
        assert proc.stdout is not None
        ready_line = ""
        deadline = time.time() + 15.0
        while time.time() < deadline:
            line = proc.stdout.readline()
            if line.startswith("READY "):
                ready_line = line.strip()
                break
            if proc.poll() is not None:
                err = proc.stderr.read() if proc.stderr else ""
                raise RuntimeError(f"conformance-router exited early: {err}")
        if not ready_line:
            raise RuntimeError("timed out waiting for conformance-router READY line")
        base_url = ready_line.split(" ", 1)[1].strip()
        print(f"BuildMux conformance router ready at {base_url}")

        for sdk in ("python", "go", "rust", "js"):
            for mode, collector_name in (("legacy", None), ("scoped", SCOPED_COLLECTOR)):
                _http_json("POST", f"{base_url}/__conformance/reset")
                _run_sdk(sdk, base_url, collector_name)
                recorded = _http_json("GET", f"{base_url}/__conformance/requests")
                _verify_recorded_requests(sdk, mode, collector_name, recorded)
                print(f"  PASS  {sdk:6s}  {mode:6s}  ({len(recorded)} requests verified against BuildMux)")

        print("All 4 SDKs passed BuildMux conformance in both legacy and scoped modes.")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        if router_bin.exists():
            router_bin.unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main())
