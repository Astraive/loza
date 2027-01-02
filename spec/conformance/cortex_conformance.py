#!/usr/bin/env python3
"""Cross-SDK Cortex HTTP client behavioral conformance suite.

Exercises Go, Python, JavaScript, and Rust Cortex clients against a live mock
Cortex HTTP server implementing the canonical Cortex HTTP contract.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

CONFORMANCE_DIR = Path(__file__).resolve().parent
SPEC_ROOT = CONFORMANCE_DIR.parent
REPO_ROOT = SPEC_ROOT.parent

sys.path.insert(0, str(CONFORMANCE_DIR))
from mock_cortex import MockCortexServer, RecordedCortexRequest  # noqa: E402

API_KEY = "test-cortex-key"


def _run_python_driver(
    url: str, unhealthy_url: str, malformed_url: str, api_key: str
) -> dict[str, Any]:
    py_src = str(REPO_ROOT / "sdks" / "py" / "src")
    if py_src not in sys.path:
        sys.path.insert(0, py_src)
    from loza.cortex.client import CortexClient
    from loza.cortex.models import Remediation, RemediationFeedback

    def run_scenario(fn) -> dict[str, Any]:
        try:
            return {"ok": True, "value": fn()}
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def expect_error(fn) -> bool:
        try:
            fn()
            return False
        except Exception:
            return True

    client = CortexClient(url, api_key=api_key)
    unauth_client = CortexClient(url)
    bearer_client = CortexClient(url, api_key=api_key, auth_header="Authorization")
    unhealthy_client = CortexClient(unhealthy_url, api_key=api_key)
    malformed_client = CortexClient(malformed_url, api_key=api_key)

    def _reconstruct() -> dict[str, Any]:
        ctx = client.reconstruct("inc-100", mode="fast")
        return {"incident_id": ctx.incident_id, "confidence": ctx.confidence}

    def _reconstruct_incident() -> dict[str, Any]:
        ctx = client.reconstruct_incident("inc-100", mode="deep")
        return {"incident_id": ctx.incident_id, "confidence": ctx.confidence}

    def _similar() -> dict[str, Any]:
        items = client.similar_incidents("inc-100", limit=2)
        return {"count": len(items)}

    def _service_graph() -> dict[str, Any]:
        g = client.service_graph("checkout", depth=2)
        return {"nodes": len(g.nodes), "edges": len(g.edges)}

    def _incident_graph() -> dict[str, Any]:
        g = client.incident_graph("inc-100", depth=3)
        return {"nodes": len(g.nodes), "edges": len(g.edges)}

    def _record_remediation() -> bool:
        client.record_remediation(Remediation(incident_id="inc-100", action="rollback"))
        return True

    def _record_feedback() -> bool:
        client.record_feedback(
            RemediationFeedback(remediation_id="rem-1", incident_id="inc-100", outcome="success")
        )
        return True

    def _ingest_batch() -> bool:
        client.ingest_batch(
            [{"event_id": "e1", "event": "test", "kind": "event", "service": "checkout"}]
        )
        return True

    return {
        "health_ok": run_scenario(client.health),
        "ready_ok": run_scenario(client.ready),
        "health_unhealthy_503": run_scenario(unhealthy_client.health),
        "ready_unhealthy_503": run_scenario(unhealthy_client.ready),
        "health_malformed_json": run_scenario(malformed_client.health),
        "ready_malformed_legacy": run_scenario(malformed_client.ready),
        "metrics_authenticated": run_scenario(client.metrics),
        "metrics_unauthenticated": run_scenario(unauth_client.metrics),
        "bearer_auth_health": run_scenario(bearer_client.health),
        "reconstruct": run_scenario(_reconstruct),
        "reconstruct_incident_mode": run_scenario(_reconstruct_incident),
        "similar_incidents_limit": run_scenario(_similar),
        "service_graph_canonical": run_scenario(_service_graph),
        "incident_graph_canonical": run_scenario(_incident_graph),
        "record_remediation_204": run_scenario(_record_remediation),
        "record_feedback_200_empty": run_scenario(_record_feedback),
        "ingest_batch_202": run_scenario(_ingest_batch),
        "reject_insecure_http_with_key": {
            "ok": True,
            "value": expect_error(
                lambda: CortexClient("http://cortex.example:9308", api_key=api_key)
            ),
        },
        "reject_non_http_scheme": {
            "ok": True,
            "value": expect_error(lambda: CortexClient("ftp://cortex.example")),
        },
        "reject_embedded_credentials": {
            "ok": True,
            "value": expect_error(lambda: CortexClient("https://user:pass@cortex.example")),
        },
    }


def _run_subprocess_driver(cmd: list[str], cwd: Path) -> dict[str, Any]:
    proc = subprocess.run(
        cmd,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"driver failed (exit {proc.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    # Parse the last non-empty JSON line (cargo/go may emit build lines on stderr,
    # and stdout should be the JSON object).
    for line in reversed(proc.stdout.splitlines()):
        stripped = line.strip()
        if stripped.startswith("{") and stripped.endswith("}"):
            return json.loads(stripped)
    raise RuntimeError(f"driver did not emit JSON:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}")


def _run_sdk_driver(
    sdk: str, url: str, unhealthy_url: str, malformed_url: str, api_key: str
) -> dict[str, Any]:
    common_args = [
        "--url",
        url,
        "--unhealthy-url",
        unhealthy_url,
        "--malformed-url",
        malformed_url,
        "--api-key",
        api_key,
    ]
    if sdk == "python":
        return _run_python_driver(url, unhealthy_url, malformed_url, api_key)
    if sdk == "javascript":
        driver = CONFORMANCE_DIR / "drivers" / "js_cortex_driver.ts"
        return _run_subprocess_driver(["bun", "run", str(driver), *common_args], REPO_ROOT)
    if sdk == "go":
        return _run_subprocess_driver(
            ["go", "run", "./cmd/cortex-conformance", *common_args],
            REPO_ROOT / "sdks" / "go",
        )
    if sdk == "rust":
        return _run_subprocess_driver(
            ["cargo", "run", "--quiet", "--example", "cortex_conformance", "--", *common_args],
            REPO_ROOT / "sdks" / "rs",
        )
    raise ValueError(f"unknown sdk: {sdk}")


def _verify_results(
    sdk: str,
    results: dict[str, Any],
    requests: list[RecordedCortexRequest],
) -> list[str]:
    failures: list[str] = []

    def check(name: str, expected_ok: bool, predicate, desc: str) -> None:
        item = results.get(name)
        if not isinstance(item, dict):
            failures.append(f"[{sdk}] {name}: missing scenario result")
            return
        if bool(item.get("ok")) != expected_ok:
            failures.append(
                f"[{sdk}] {name}: expected ok={expected_ok}, got {item!r}"
            )
            return
        if expected_ok and not predicate(item.get("value")):
            failures.append(
                f"[{sdk}] {name}: {desc}, got value={item.get('value')!r}"
            )

    check("health_ok", True, lambda v: v is True, "expected True")
    check("ready_ok", True, lambda v: v is True, "expected True")
    check("health_unhealthy_503", True, lambda v: v is False, "expected False on 503")
    check("ready_unhealthy_503", True, lambda v: v is False, "expected False on 503")
    check("health_malformed_json", True, lambda v: v is False, "expected False on JSON /healthz")
    check(
        "ready_malformed_legacy",
        True,
        lambda v: v is False,
        "expected False on non-ready JSON /readyz",
    )
    check(
        "metrics_authenticated",
        True,
        lambda v: isinstance(v, str) and "cortex_requests_total 7" in v,
        "expected Prometheus metrics text",
    )
    check(
        "metrics_unauthenticated",
        True,
        lambda v: isinstance(v, str) and "cortex_requests_total 7" in v,
        "expected Prometheus metrics text without auth",
    )
    check("bearer_auth_health", True, lambda v: v is True, "expected True with Bearer auth")
    check(
        "reconstruct",
        True,
        lambda v: isinstance(v, dict)
        and v.get("incident_id") == "inc-100"
        and v.get("confidence") == 1.0,
        "expected normalized incident_id='inc-100' and clamped confidence=1.0",
    )
    check(
        "reconstruct_incident_mode",
        True,
        lambda v: isinstance(v, dict) and v.get("incident_id") == "inc-100",
        "expected normalized incident_id='inc-100'",
    )
    check(
        "similar_incidents_limit",
        True,
        lambda v: isinstance(v, dict) and v.get("count") == 2,
        "expected count == 2",
    )
    check(
        "service_graph_canonical",
        True,
        lambda v: isinstance(v, dict) and v.get("nodes") == 2 and v.get("edges") == 1,
        "expected nodes=2, edges=1",
    )
    check(
        "incident_graph_canonical",
        True,
        lambda v: isinstance(v, dict) and v.get("nodes") == 2 and v.get("edges") == 1,
        "expected nodes=2, edges=1",
    )
    check("record_remediation_204", True, lambda v: v is True, "expected True")
    check("record_feedback_200_empty", True, lambda v: v is True, "expected True")
    check("ingest_batch_202", True, lambda v: v is True, "expected True")
    check(
        "reject_insecure_http_with_key",
        True,
        lambda v: v is True,
        "expected remote plaintext HTTP + API key to be rejected",
    )
    check(
        "reject_non_http_scheme",
        True,
        lambda v: v is True,
        "expected non-HTTP(S) scheme to be rejected",
    )
    check(
        "reject_embedded_credentials",
        True,
        lambda v: v is True,
        "expected embedded URL credentials to be rejected",
    )

    # Server-side wire assertions on the healthy mock Cortex server.
    if any("x-loza-api-key" in r.headers for r in requests):
        failures.append(f"[{sdk}] wire: legacy x-loza-api-key header was transmitted")

    if not any(r.headers.get("x-api-key") == API_KEY for r in requests):
        failures.append(f"[{sdk}] wire: no request carried default X-API-Key header")

    if not any(r.headers.get("authorization") == f"Bearer {API_KEY}" for r in requests):
        failures.append(f"[{sdk}] wire: no request carried Authorization: Bearer header")

    metrics_reqs = [r for r in requests if r.path == "/metrics"]
    if not any(r.headers.get("x-api-key") == API_KEY for r in metrics_reqs):
        failures.append(f"[{sdk}] wire: authenticated /metrics request missing X-API-Key")
    if not any("x-api-key" not in r.headers for r in metrics_reqs):
        failures.append(f"[{sdk}] wire: unauthenticated /metrics request not observed")

    reconstruct_id_reqs = [
        r for r in requests if r.method == "POST" and r.path == "/incidents/inc-100/reconstruct"
    ]
    if not any(r.query.get("mode") == ["deep"] for r in reconstruct_id_reqs):
        failures.append(
            f"[{sdk}] wire: POST /incidents/inc-100/reconstruct missing ?mode=deep query param"
        )

    svc_graph_reqs = [r for r in requests if r.method == "GET" and r.path == "/graph/service/checkout"]
    if not any(r.query.get("depth") == ["2"] for r in svc_graph_reqs):
        failures.append(f"[{sdk}] wire: GET /graph/service/checkout missing ?depth=2 query param")

    inc_graph_reqs = [r for r in requests if r.method == "GET" and r.path == "/graph/incident/inc-100"]
    if not any(r.query.get("depth") == ["3"] for r in inc_graph_reqs):
        failures.append(f"[{sdk}] wire: GET /graph/incident/inc-100 missing ?depth=3 query param")

    return failures


def run_for_sdk(sdk: str) -> list[str]:
    with (
        MockCortexServer(expected_api_key=API_KEY, mode="healthy") as healthy,
        MockCortexServer(expected_api_key=API_KEY, mode="unhealthy") as unhealthy,
        MockCortexServer(expected_api_key=API_KEY, mode="malformed") as malformed,
    ):
        results = _run_sdk_driver(sdk, healthy.url, unhealthy.url, malformed.url, API_KEY)
        return _verify_results(sdk, results, healthy.state.snapshot())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Cross-SDK Cortex HTTP conformance suite")
    parser.add_argument(
        "--sdk",
        choices=("all", "python", "javascript", "go", "rust"),
        default="all",
        help="Target SDK to test",
    )
    args = parser.parse_args(argv)
    sdks = ["python", "javascript", "go", "rust"] if args.sdk == "all" else [args.sdk]

    all_failures: list[str] = []
    for sdk in sdks:
        failures = run_for_sdk(sdk)
        if failures:
            print(f"FAIL cortex_conformance [{sdk}] ({len(failures)} failures)")
            for f in failures:
                print(f"  - {f}")
            all_failures.extend(failures)
        else:
            print(f"PASS cortex_conformance [{sdk}] (20 scenarios + wire assertions)")

    return 1 if all_failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
