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
            batch_size=1,
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("retry.429"))
    )

    results["retry_207_ack"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/retry-207",
            service="checkout",
            batch_size=1,
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("retry.207"))
    )

    results["conn_refused_retry"] = run_scenario(
        lambda: HTTPBatchSink(
            dead_url,
            service="checkout",
            batch_size=1,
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
            batch_size=1,
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("partial.invalid"))
    )

    results["partial_quarantined_success"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/partial-quarantined",
            service="checkout",
            batch_size=1,
            retries=3,
            base_delay=0.005,
            max_delay=0.025,
        ).write(_sample_event("partial.quarantined"))
    )

    results["malformed_202_failure"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/malformed-202",
            service="checkout",
            batch_size=1,
            retries=2,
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

    default_sink = HTTPBatchSink(f"{base_url}/v1/events/default", service="checkout")
    results["canonical_defaults"] = {
        "ok": True,
        "duration_ms": 0,
        "batch_size": default_sink.batch_size,
        "flush_interval_ms": default_sink.flush_interval_ms,
        "timeout_ms": int(round(default_sink.timeout * 1000)),
        "base_delay_ms": int(round(default_sink.base_delay * 1000)),
        "max_delay_ms": int(round(default_sink.max_delay * 1000)),
        "max_retries": default_sink.retries,
        "max_queue_size": default_sink.max_queue_size,
    }

    results["timeout_enforcement"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/slow",
            service="checkout",
            batch_size=1,
            retries=0,
            timeout=0.1,
        ).write(_sample_event("slow.timeout"))
    )

    results["default_base_backoff"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/retry-backoff",
            service="checkout",
            batch_size=1,
            retries=1,
        ).write(_sample_event("backoff.default"))
    )

    def _drop_oldest_scenario() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/drop-oldest",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
            max_queue_size=2,
            overflow_policy="drop-oldest",
        )
        for name in ("d1", "d2", "d3"):
            sink.write(_sample_event(name))
        sink.close()

    results["drop_oldest_eviction"] = run_scenario(_drop_oldest_scenario)

    def _bounded_requeue_scenario() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/fail-then-ok",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
            max_queue_size=2,
            overflow_policy="drop-oldest",
            retries=0,
        )
        for name in ("r1", "r2", "r3"):
            sink.write(_sample_event(name))
        try:
            sink.flush()
        except Exception:
            pass
        if sink.queue_size() > 2:
            raise RuntimeError(f"requeue exceeded capacity: {sink.queue_size()}")
        sink.close()

    results["bounded_requeue"] = run_scenario(_bounded_requeue_scenario)

    results["non_empty_source_service"] = run_scenario(
        lambda: (
            lambda s: (
                s.write(
                    json.dumps(
                        {
                            "schema_version": "v1",
                            "event_version": "v1",
                            "event_id": "evt-empty-svc",
                            "timestamp": "2026-01-01T00:00:00Z",
                            "service": "checkout",
                            "event": "empty.svc",
                            "kind": "event",
                        }
                    )
                ),
                s.close(),
            )
        )(HTTPBatchSink(f"{base_url}/v1/events/empty-service", service=""))
    )

    results["default_retry_no_override"] = run_scenario(
        lambda: (
            lambda s: (s.write(_sample_event("default.retry")), s.close())
        )(HTTPBatchSink(f"{base_url}/v1/events/default-retry", service="checkout"))
    )

    results["zero_retries_disabled"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/zero-retries",
            service="checkout",
            batch_size=1,
            retries=0,
        ).write(_sample_event("zero.retries"))
    )

    results["non_json_429_retry"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/non-json-429",
            service="checkout",
            batch_size=1,
            retries=2,
            base_delay=0.01,
            max_delay=0.05,
        ).write(_sample_event("nonjson.429"))
    )

    results["non_json_503_retry"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/non-json-503",
            service="checkout",
            batch_size=1,
            retries=2,
            base_delay=0.01,
            max_delay=0.05,
        ).write(_sample_event("nonjson.503"))
    )

    def _post_close_one() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/post-close-1",
            service="checkout",
            batch_size=1,
        )
        sink.close()
        sink.write(_sample_event("post.close.1"))

    results["post_close_write_batch_one"] = run_scenario(_post_close_one)

    def _post_close_batched() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/post-close-batched",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
        )
        sink.close()
        sink.write(_sample_event("post.close.batched"))

    results["post_close_write_batched"] = run_scenario(_post_close_batched)

    def _drop_newest_scenario() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/drop-newest",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
            max_queue_size=2,
            overflow_policy="drop-newest",
        )
        for name in ("n1", "n2", "n3"):
            sink.write(_sample_event(name))
        sink.close()

    results["overflow_drop_newest"] = run_scenario(_drop_newest_scenario)

    def _overflow_error_scenario() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/overflow-error",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
            max_queue_size=2,
            overflow_policy="error",
        )
        sink.write(_sample_event("e1"))
        sink.write(_sample_event("e2"))
        errored = False
        try:
            sink.write(_sample_event("e3"))
        except Exception:
            errored = True
        if not errored:
            raise RuntimeError("expected overflow_policy='error' to reject write when full")
        sink.close()

    results["overflow_error"] = run_scenario(_overflow_error_scenario)

    def _overflow_block_scenario() -> None:
        sink = HTTPBatchSink(
            f"{base_url}/v1/events/overflow-block",
            service="checkout",
            batch_size=10,
            flush_interval_ms=0,
            max_queue_size=2,
            overflow_policy="block",
            block_timeout_ms=50,
        )
        for name in ("bk1", "bk2", "bk3"):
            sink.write(_sample_event(name))
        sink.close()

    results["overflow_block"] = run_scenario(_overflow_block_scenario)

    results["bounded_jitter"] = run_scenario(
        lambda: HTTPBatchSink(
            f"{base_url}/v1/events/jitter",
            service="checkout",
            batch_size=1,
            retries=3,
            base_delay=0.04,
            max_delay=0.12,
        ).write(_sample_event("jitter.test"))
    )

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
                svc = (env_payload.get("source") or {}).get("service")
                if not isinstance(svc, str) or not svc.strip():
                    failures.append(f"default_gzip_json missing non-empty source.service: {env_payload}")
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

        # 8. Malformed 202 response fails permanently on a single attempt (no retry)
        r8 = results.get("malformed_202_failure", {})
        if r8.get("ok"):
            failures.append("malformed_202_failure unexpectedly succeeded")
        reqs8 = server.recorded("/v1/events/malformed-202")
        if len(reqs8) != 1:
            failures.append(f"malformed_202_failure expected 1 attempt (no retry), got {len(reqs8)}")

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

        # 10. Canonical transport defaults
        r10 = results.get("canonical_defaults", {})
        expected_defaults = {
            "batch_size": 100,
            "flush_interval_ms": 5000,
            "timeout_ms": 5000,
            "base_delay_ms": 100,
            "max_delay_ms": 30000,
            "max_retries": 3,
            "max_queue_size": 8192,
        }
        if not r10.get("ok"):
            failures.append(f"canonical_defaults failed: {r10}")
        else:
            for key, expected_val in expected_defaults.items():
                if r10.get(key) != expected_val:
                    failures.append(f"canonical_defaults.{key} expected {expected_val}, got {r10.get(key)!r}")

        # 11. Timeout enforcement (100ms timeout aborts before 500ms server delay)
        r11 = results.get("timeout_enforcement", {})
        if r11.get("ok"):
            failures.append("timeout_enforcement unexpectedly succeeded")
        if r11.get("duration_ms", 0) >= 450:
            failures.append(
                f"timeout_enforcement took too long ({r11.get('duration_ms')}ms), expected timeout < 450ms"
            )

        # 12. Default base backoff timing (~100ms, not 1000ms)
        r12 = results.get("default_base_backoff", {})
        if not r12.get("ok"):
            failures.append(f"default_base_backoff failed: {r12}")
        reqs12 = server.recorded("/v1/events/retry-backoff")
        if len(reqs12) != 2:
            failures.append(f"default_base_backoff expected 2 attempts, got {len(reqs12)}")
        if r12.get("duration_ms", 0) < 50 or r12.get("duration_ms", 0) > 700:
            failures.append(
                f"default_base_backoff duration {r12.get('duration_ms')}ms outside expected [50ms, 700ms]"
            )

        # 13. DropOldest eviction (capacity 2 with d1, d2, d3 delivers [d2, d3])
        r13 = results.get("drop_oldest_eviction", {})
        if not r13.get("ok"):
            failures.append(f"drop_oldest_eviction failed: {r13}")
        reqs13 = server.recorded("/v1/events/drop-oldest")
        delivered_drop_oldest: list[str] = []
        for req in reqs13:
            payload = json.loads(req.decoded_body.decode("utf-8"))
            delivered_drop_oldest.extend(e.get("event", "") for e in payload.get("events", []))
        if delivered_drop_oldest != ["d2", "d3"]:
            failures.append(f"drop_oldest_eviction expected ['d2', 'd3'], got {delivered_drop_oldest}")

        # 14. Bounded failed-batch requeuing
        r14 = results.get("bounded_requeue", {})
        if not r14.get("ok"):
            failures.append(f"bounded_requeue failed: {r14}")
        reqs14 = server.recorded("/v1/events/fail-then-ok")
        if len(reqs14) != 2:
            failures.append(f"bounded_requeue expected 2 attempts (fail then requeued flush), got {len(reqs14)}")
        else:
            payload = json.loads(reqs14[1].decoded_body.decode("utf-8"))
            requeued_events = [e.get("event", "") for e in payload.get("events", [])]
            if requeued_events != ["r2", "r3"]:
                failures.append(f"bounded_requeue expected requeued ['r2', 'r3'], got {requeued_events}")

        # 15. Non-empty source.service enforcement
        r15 = results.get("non_empty_source_service", {})
        reqs15 = server.recorded("/v1/events/empty-service")
        if sdk == "javascript":
            if r15.get("ok") or len(reqs15) != 0:
                failures.append(
                    f"non_empty_source_service expected JS pre-send rejection (ok=False, 0 requests), got {r15} and {len(reqs15)} reqs"
                )
        else:
            if r15.get("ok"):
                if len(reqs15) != 1:
                    failures.append(f"non_empty_source_service expected 1 request when accepted, got {len(reqs15)}")
                else:
                    payload = json.loads(reqs15[0].decoded_body.decode("utf-8"))
                    svc = (payload.get("source") or {}).get("service")
                    if not isinstance(svc, str) or not svc.strip():
                        failures.append(f"non_empty_source_service emitted empty source.service: {payload}")
            elif len(reqs15) != 0:
                failures.append(f"non_empty_source_service failed after sending {len(reqs15)} requests")

        # 16. Default retries without manual transport override
        r16 = results.get("default_retry_no_override", {})
        if not r16.get("ok"):
            failures.append(f"default_retry_no_override failed: {r16}")
        reqs16 = server.recorded("/v1/events/default-retry")
        if len(reqs16) != 2:
            failures.append(f"default_retry_no_override expected 2 attempts, got {len(reqs16)}")

        # 17. Explicit zero retries disables retries
        r17 = results.get("zero_retries_disabled", {})
        if r17.get("ok"):
            failures.append("zero_retries_disabled unexpectedly succeeded")
        reqs17 = server.recorded("/v1/events/zero-retries")
        if len(reqs17) != 1:
            failures.append(f"zero_retries_disabled expected 1 attempt (no retries), got {len(reqs17)}")

        # 18. Non-JSON 429 proxy error retries and succeeds
        r18 = results.get("non_json_429_retry", {})
        if not r18.get("ok"):
            failures.append(f"non_json_429_retry failed: {r18}")
        reqs18 = server.recorded("/v1/events/non-json-429")
        if len(reqs18) != 2:
            failures.append(f"non_json_429_retry expected 2 attempts, got {len(reqs18)}")

        # 19. Non-JSON 503 proxy error retries and succeeds
        r19 = results.get("non_json_503_retry", {})
        if not r19.get("ok"):
            failures.append(f"non_json_503_retry failed: {r19}")
        reqs19 = server.recorded("/v1/events/non-json-503")
        if len(reqs19) != 2:
            failures.append(f"non_json_503_retry expected 2 attempts, got {len(reqs19)}")

        # 20. Post-close write fails at batch_size = 1
        r20 = results.get("post_close_write_batch_one", {})
        if r20.get("ok"):
            failures.append("post_close_write_batch_one unexpectedly succeeded")
        reqs20 = server.recorded("/v1/events/post-close-1")
        if len(reqs20) != 0:
            failures.append(f"post_close_write_batch_one expected 0 requests, got {len(reqs20)}")

        # 21. Post-close write fails at batch_size > 1
        r21 = results.get("post_close_write_batched", {})
        if r21.get("ok"):
            failures.append("post_close_write_batched unexpectedly succeeded")
        reqs21 = server.recorded("/v1/events/post-close-batched")
        if len(reqs21) != 0:
            failures.append(f"post_close_write_batched expected 0 requests, got {len(reqs21)}")

        # 22. DropNewest overflow policy (capacity 2 with n1, n2, n3 delivers [n1, n2])
        r22 = results.get("overflow_drop_newest", {})
        if not r22.get("ok"):
            failures.append(f"overflow_drop_newest failed: {r22}")
        reqs22 = server.recorded("/v1/events/drop-newest")
        delivered_drop_newest: list[str] = []
        for req in reqs22:
            payload = json.loads(req.decoded_body.decode("utf-8"))
            delivered_drop_newest.extend(e.get("event", "") for e in payload.get("events", []))
        if delivered_drop_newest != ["n1", "n2"]:
            failures.append(f"overflow_drop_newest expected ['n1', 'n2'], got {delivered_drop_newest}")

        # 23. Error overflow policy rejects 3rd write and delivers [e1, e2]
        r23 = results.get("overflow_error", {})
        if not r23.get("ok"):
            failures.append(f"overflow_error failed: {r23}")
        reqs23 = server.recorded("/v1/events/overflow-error")
        delivered_overflow_error: list[str] = []
        for req in reqs23:
            payload = json.loads(req.decoded_body.decode("utf-8"))
            delivered_overflow_error.extend(e.get("event", "") for e in payload.get("events", []))
        if delivered_overflow_error != ["e1", "e2"]:
            failures.append(f"overflow_error expected ['e1', 'e2'], got {delivered_overflow_error}")

        # 24. Block overflow policy waits up to block_timeout_ms then sheds 3rd write
        r24 = results.get("overflow_block", {})
        if not r24.get("ok"):
            failures.append(f"overflow_block failed: {r24}")
        if r24.get("duration_ms", 0) < 30:
            failures.append(f"overflow_block finished too quickly ({r24.get('duration_ms')}ms), expected >= 30ms wait")
        reqs24 = server.recorded("/v1/events/overflow-block")
        delivered_overflow_block: list[str] = []
        for req in reqs24:
            payload = json.loads(req.decoded_body.decode("utf-8"))
            delivered_overflow_block.extend(e.get("event", "") for e in payload.get("events", []))
        if delivered_overflow_block != ["bk1", "bk2"]:
            failures.append(f"overflow_block expected ['bk1', 'bk2'], got {delivered_overflow_block}")

        # 25. Bounded jitter backoff across 3 retries (base=40ms, max=120ms -> min 30+60+90=180ms)
        r25 = results.get("bounded_jitter", {})
        if not r25.get("ok"):
            failures.append(f"bounded_jitter failed: {r25}")
        reqs25 = server.recorded("/v1/events/jitter")
        if len(reqs25) != 4:
            failures.append(f"bounded_jitter expected 4 attempts, got {len(reqs25)}")
        if r25.get("duration_ms", 0) < 150 or r25.get("duration_ms", 0) > 1500:
            failures.append(
                f"bounded_jitter duration {r25.get('duration_ms')}ms outside expected [150ms, 1500ms]"
            )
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
            print(f"PASS [{sdk}:transport_conformance] (25/25 scenarios)")
    return 0 if overall_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
