#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

CONFORMANCE_DIR = Path(__file__).resolve().parent
SPEC_ROOT = CONFORMANCE_DIR.parent
REPO_ROOT = SPEC_ROOT.parent

sys.path.insert(0, str(CONFORMANCE_DIR))
from mock_collector import MockCollectorServer, allocate_dead_endpoint  # noqa: E402


def _sample_event(name: str) -> str:
    return json.dumps(
        {
            "schema_version": "v1",
            "event_version": "v1",
            "event_id": f"evt-{name}",
            "timestamp": "2026-01-01T00:00:00Z",
            "service": "checkout",
            "event": name,
            "kind": "event",
        }
    )


def _run_python_driver(base_url: str, dead_url: str) -> dict[str, Any]:
    py_src = str(REPO_ROOT / "sdks" / "py" / "src")
    if py_src not in sys.path:
        sys.path.insert(0, py_src)
    from loza.sinks.httpbatch import HTTPBatchSink

    def run_scenario(fn) -> dict[str, Any]:
        started = time.monotonic()
        try:
            fn()
            return {"ok": True, "duration_ms": int((time.monotonic() - started) * 1000)}
        except Exception as exc:
            return {
                "ok": False,
                "error": str(exc),
                "duration_ms": int((time.monotonic() - started) * 1000),
            }

    results: dict[str, Any] = {}

    results["default_gzip_json"] = run_scenario(
        lambda: (
            lambda s: (s.write(_sample_event("default.gzip")), s.close())
        )(HTTPBatchSink(f"{base_url}/v1/events/default", service="checkout"))
    )

    results["opt_in_ndjson_uncompressed"] = run_scenario(
        lambda: (
            lambda s: (s.write(_sample_event("ndjson.one")), s.close())
        )(
            HTTPBatchSink(
                f"{base_url}/v1/events/ndjson",
                service="checkout",
                enable_compression=False,
                ndjson=True,
            )
        )
    )

    results["retry_429_clamped"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/retry-429",
            service="checkout",
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("retry.429"))
    )

    results["retry_207_ack"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/retry-207",
            service="checkout",
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("retry.207"))
    )

    results["conn_refused_retry"] = run_scenario(
        lambda: HTTPBatchSink(
            dead_url,
            service="checkout",
            retries=2,
            base_delay=0.015,
            max_delay=0.030,
            timeout=0.5,
        ).write(_sample_event("conn.refused"))
    )

    results["partial_invalid_permanent"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/partial-invalid",
            service="checkout",
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("partial.invalid"))
    )

    results["partial_quarantined_success"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/partial-quarantined",
            service="checkout",
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("partial.quarantined"))
    )

    results["malformed_202_failure"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/malformed-202",
            service="checkout",
            retries=1,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("malformed.202"))
    )

    def _batch_scenario() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/batch",
            service="checkout",
            batch_size=3,
            flush_interval_ms=80,
        )
        for name in ("b1", "b2", "b3", "b4"):
            sink.write(_sample_event(name))
        time.sleep(0.2)
        sink.close()

    results["batch_size_and_timer"] = run_scenario(_batch_scenario)
    return results


def _run_subprocess_driver(sdk: str, base_url: str, dead_url: str) -> dict[str, Any]:
    env = os.environ.copy()
    env["LOZA_MOCK_BASE_URL"] = base_url
    env["LOZA_DEAD_URL"] = dead_url

    if sdk == "javascript":
        cmd = ["bun", "run", str(CONFORMANCE_DIR / "drivers" / "js_transport_driver.ts")]
        cwd = REPO_ROOT / "sdks" / "js"
    elif sdk == "go":
        cmd = ["go", "run", "./cmd/transport-conformance"]
        cwd = REPO_ROOT / "sdks" / "go"
    elif sdk == "rust":
        cmd = ["cargo", "run", "--quiet", "--example", "transport_conformance"]
        cwd = REPO_ROOT / "sdks" / "rs"
    else:
        raise ValueError(f"unsupported sdk: {sdk}")

    proc = subprocess.run(
        cmd,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"{sdk} transport driver exited with {proc.returncode}:\n"
            f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"{sdk} transport driver produced empty output")
    return json.loads(lines[-1])


def verify_sdk(sdk: str) -> list[str]:
    server = MockCollectorServer()
    dead_url = allocate_dead_endpoint()
    failures: list[str] = []
    try:
        if sdk == "python":
            results = _run_python_driver(server.base_url, dead_url)
        else:
            results = _run_subprocess_driver(sdk, server.base_url, dead_url)

        # 1. Default gzipped JSON envelope
        r1 = results.get("default_gzip_json", {})
        if not r1.get("ok"):
            failures.append(f"default_gzip_json failed: {r1}")
        reqs1 = server.recorded("/v1/events/default")
        if len(reqs1) != 1:
            failures.append(f"default_gzip_json expected 1 request, got {len(reqs1)}")
        else:
            ct = reqs1[0].headers.get("content-type", "")
            ce = reqs1[0].headers.get("content-encoding", "")
            if not ct.startswith("application/json"):
                failures.append(f"default_gzip_json expected Content-Type application/json, got {ct!r}")
            if ce.lower() != "gzip":
                failures.append(f"default_gzip_json expected Content-Encoding gzip, got {ce!r}")
            try:
                env_payload = json.loads(reqs1[0].decoded_body.decode("utf-8"))
                if env_payload.get("api_version") != "v1" or not env_payload.get("events"):
                    failures.append(f"default_gzip_json invalid envelope: {env_payload}")
            except Exception as exc:
                failures.append(f"default_gzip_json envelope decode failed: {exc}")

        # 2. Opt-in uncompressed NDJSON
        r2 = results.get("opt_in_ndjson_uncompressed", {})
        if not r2.get("ok"):
            failures.append(f"opt_in_ndjson_uncompressed failed: {r2}")
        reqs2 = server.recorded("/v1/events/ndjson")
        if len(reqs2) != 1:
            failures.append(f"opt_in_ndjson_uncompressed expected 1 request, got {len(reqs2)}")
        else:
            ct = reqs2[0].headers.get("content-type", "")
            ce = reqs2[0].headers.get("content-encoding", "")
            if not ct.startswith("application/x-ndjson"):
                failures.append(f"opt_in_ndjson_uncompressed expected application/x-ndjson, got {ct!r}")
            if ce:
                failures.append(f"opt_in_ndjson_uncompressed expected no Content-Encoding, got {ce!r}")

        # 3. 429 retry budget (4 total attempts for max_retries=3) + Retry-After/retry_after_ms clamping
        r3 = results.get("retry_429_clamped", {})
        if r3.get("ok"):
            failures.append("retry_429_clamped unexpectedly succeeded")
        reqs3 = server.recorded("/v1/events/retry-429")
        if len(reqs3) != 4:
            failures.append(f"retry_429_clamped expected 4 attempts, got {len(reqs3)}")
        if r3.get("duration_ms", 0) > 2000:
            failures.append(f"retry_429_clamped exceeded clamped duration bound: {r3.get('duration_ms')}ms")

        # 4. 207 retryable ack retries and succeeds
        r4 = results.get("retry_207_ack", {})
        if not r4.get("ok"):
            failures.append(f"retry_207_ack failed: {r4}")
        reqs4 = server.recorded("/v1/events/retry-207")
        if len(reqs4) != 2:
            failures.append(f"retry_207_ack expected 2 attempts, got {len(reqs4)}")

        # 5. Connection-refused retry
        r5 = results.get("conn_refused_retry", {})
        if r5.get("ok"):
            failures.append("conn_refused_retry unexpectedly succeeded")
        # 2 retries with base_delay=15ms should spend at least ~15ms retrying rather than failing on attempt 1
        if r5.get("duration_ms", 0) < 10:
            failures.append(f"conn_refused_retry failed too quickly ({r5.get('duration_ms')}ms), expected retry backoff")

        # 6. Partial with invalid > 0 fails permanently without retry
        r6 = results.get("partial_invalid_permanent", {})
        if r6.get("ok"):
            failures.append("partial_invalid_permanent unexpectedly succeeded")
        reqs6 = server.recorded("/v1/events/partial-invalid")
        if len(reqs6) != 1:
            failures.append(f"partial_invalid_permanent expected 1 attempt (no retry), got {len(reqs6)}")

        # 7. Partial with quarantined-only succeeds
        r7 = results.get("partial_quarantined_success", {})
        if not r7.get("ok"):
            failures.append(f"partial_quarantined_success failed: {r7}")
        reqs7 = server.recorded("/v1/events/partial-quarantined")
        if len(reqs7) != 1:
            failures.append(f"partial_quarantined_success expected 1 attempt, got {len(reqs7)}")

        # 8. Malformed 202 response fails
        r8 = results.get("malformed_202_failure", {})
        if r8.get("ok"):
            failures.append("malformed_202_failure unexpectedly succeeded")

        # 9. Batch size and flush timer
        r9 = results.get("batch_size_and_timer", {})
        if not r9.get("ok"):
            failures.append(f"batch_size_and_timer failed: {r9}")
        reqs9 = server.recorded("/v1/events/batch")
        batch_sizes: list[int] = []
        for req in reqs9:
            payload = json.loads(req.decoded_body.decode("utf-8"))
            batch_sizes.append(len(payload.get("events", [])))
        if batch_sizes != [3, 1]:
            failures.append(f"batch_size_and_timer expected batch sizes [3, 1], got {batch_sizes}")
    finally:
        server.close()

    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description="Shared mock-collector HTTP transport conformance suite")
    parser.add_argument(
        "--sdk",
        choices=("all", "go", "javascript", "python", "rust"),
        default="all",
    )
    args = parser.parse_args()
    sdks = ["go", "javascript", "python", "rust"] if args.sdk == "all" else [args.sdk]
    overall_ok = True
    for sdk in sdks:
        failures = verify_sdk(sdk)
        if failures:
            overall_ok = False
            print(f"FAIL [{sdk}:transport_conformance]:")
            for item in failures:
                print(f"  - {item}")
        else:
            print(f"PASS [{sdk}:transport_conformance] (9/9 scenarios)")
    return 0 if overall_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
