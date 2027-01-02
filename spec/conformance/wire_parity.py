#!/usr/bin/env python3
"""Cross-SDK wire-parity conformance checker.

Verifies across Go, Python, Rust, and JavaScript SDKs:
1. Codegen freshness (`spec/codegen/generate.py --check`).
2. Default security limits bound to generated contract constants (65536 / 4096 / 8).
3. Identical HTTP + timing wire shapes (top-level HTTP fields + `http` object,
   flattened timing/checkpoint attributes with no nested `.attrs`, RFC 3339 UTC
   millisecond timestamps, strict RFC 8259 JSON).
4. Uniform enforcement of `max_field_bytes`, `max_attrs_depth`, `max_event_bytes`,
   and `drop_oversized_events` (true and false).
5. Python non-finite float (`NaN`/`Infinity`) scrubbing and strict RFC 8259 JSON.
6. Rust strict-mode acceptance of `notice` level and `agent`/`ai` kinds.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

CONFORMANCE_DIR = Path(__file__).resolve().parent
SPEC_ROOT = CONFORMANCE_DIR.parent
REPO_ROOT = SPEC_ROOT.parent

RFC3339_MILLI_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
EXPECTED_MAX_EVENT_BYTES = 65536
EXPECTED_MAX_FIELD_BYTES = 4096
EXPECTED_MAX_ATTRS_DEPTH = 8


def _reject_non_finite(token: str) -> None:
    raise ValueError(f"Non-RFC-8259 JSON constant encountered: {token}")


def _strict_json_loads(raw: str) -> dict[str, Any]:
    parsed = json.loads(raw, parse_constant=_reject_non_finite)
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected JSON object, got {type(parsed).__name__}")
    return parsed


def _max_dict_depth(obj: Any, current: int = 0) -> int:
    if isinstance(obj, dict):
        if not obj:
            return current
        return max(_max_dict_depth(v, current + 1) for v in obj.values())
    if isinstance(obj, list):
        if not obj:
            return current
        return max(_max_dict_depth(v, current) for v in obj)
    return current


def _build_deep_dict(levels: int) -> dict[str, Any]:
    cur: Any = "leaf"
    for i in range(levels, 1, -1):
        cur = {f"l{i}": cur}
    return cur


def _check_codegen_freshness() -> list[str]:
    proc = subprocess.run(
        [sys.executable, str(SPEC_ROOT / "codegen" / "generate.py"), "--check"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if proc.returncode != 0:
        return [
            f"spec/codegen/generate.py --check failed (rc={proc.returncode}): "
            f"{proc.stdout.strip()} {proc.stderr.strip()}"
        ]
    return []


def _run_python_driver() -> dict[str, Any]:
    py_src = str(REPO_ROOT / "sdks" / "py" / "src")
    if py_src not in sys.path:
        sys.path.insert(0, py_src)

    from loza import Any as AnyAttr, Dev, Int, Logger, Params, String

    class MemorySink:
        def __init__(self) -> None:
            self.events: list[str] = []

        def name(self) -> str:
            return "memory"

        def write(self, data: str) -> None:
            self.events.append(data)

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

        def healthy(self) -> bool:
            return True

    def _py_cfg(sink: MemorySink):
        cfg = Dev("parity-svc")
        cfg.sinks = [sink]
        return cfg

    def_cfg = Dev("parity-svc")

    # 1. HTTP + timing + canonical fields fixture
    http_sink = MemorySink()
    http_cfg = _py_cfg(http_sink)
    http_cfg.version = "2.1.0"
    http_cfg.release = "rel-2026-04-12"
    http_logger = Logger(http_cfg)
    ev = http_logger.start_event(
        Params(
            event="http.request",
            kind="http",
            method="POST",
            path="/v1/orders",
            route="/v1/orders/:id",
            status_code=201,
            trace_id="0123456789abcdef0123456789abcdef",
            span_id="abcdef0123456789",
            parent_id="1122334455667788",
        )
    )
    ev.checkpoint("validated", step_tag="ok")
    proc = ev.start_process("db_query")
    proc.finish(status_code=200, table="orders")
    proc_err = ev.start_process("payment_charge")
    proc_err.finish_error(RuntimeError("card declined"), provider="stripe")
    tmr = ev.start_timer("serialize")
    tmr.stop(format="json")
    grp = ev.start_group("checkout")
    grp.finish(stage="final")
    ev.finish("success")
    http_logger.emit(ev)
    http_raw = http_sink.events[0] if http_sink.events else ""

    # 1b. Notice level
    notice_sink = MemorySink()
    notice_logger = Logger(_py_cfg(notice_sink))
    notice_ev = notice_logger.start_event(Params(event="notice.check", level="notice"))
    notice_ev.finish("success")
    notice_logger.emit(notice_ev)
    notice_raw = notice_sink.events[0] if notice_sink.events else ""

    # 1c. Tri-state error.retriable
    retriable_sink = MemorySink()
    retriable_logger = Logger(_py_cfg(retriable_sink))

    e_unset = retriable_logger.start_event(Params(event="err.unset"))
    e_unset.finish_error(RuntimeError("unset"))
    retriable_logger.emit(e_unset)

    class _RetriableError(RuntimeError):
        def __init__(self, msg: str, retriable: bool) -> None:
            super().__init__(msg)
            self.retriable = retriable

    e_true = retriable_logger.start_event(Params(event="err.true"))
    e_true.finish_error(_RetriableError("retry", True))
    retriable_logger.emit(e_true)

    e_false = retriable_logger.start_event(Params(event="err.false"))
    e_false.finish_error(_RetriableError("noretry", False))
    retriable_logger.emit(e_false)

    err_unset_raw = retriable_sink.events[0] if len(retriable_sink.events) > 0 else ""
    err_true_raw = retriable_sink.events[1] if len(retriable_sink.events) > 1 else ""
    err_false_raw = retriable_sink.events[2] if len(retriable_sink.events) > 2 else ""

    # 2. Field truncation (> 4096 bytes)
    trunc_sink = MemorySink()
    trunc_logger = Logger(_py_cfg(trunc_sink))
    trunc_ev = trunc_logger.start_event(Params(event="field.trunc"))
    trunc_logger.enrich(trunc_ev, String("big_field", "a" * 5000))
    trunc_ev.finish("success")
    trunc_logger.emit(trunc_ev)
    trunc_raw = trunc_sink.events[0] if trunc_sink.events else ""

    # 3. Depth cap (12 levels -> <= 8)
    depth_sink = MemorySink()
    depth_logger = Logger(_py_cfg(depth_sink))
    depth_ev = depth_logger.start_event(Params(event="depth.cap"))
    depth_logger.enrich(depth_ev, AnyAttr("deep", _build_deep_dict(12)))
    depth_ev.finish("success")
    depth_logger.emit(depth_ev)
    depth_raw = depth_sink.events[0] if depth_sink.events else ""

    # 4. Oversized event with default drop_oversized_events=True
    drop_sink = MemorySink()
    drop_logger = Logger(_py_cfg(drop_sink))
    drop_ev = drop_logger.start_event(Params(event="oversized.drop"))
    for i in range(25):
        drop_logger.enrich(drop_ev, String(f"k{i}", "x" * 4000))
    drop_ev.finish("success")
    drop_err = False
    try:
        drop_logger.emit(drop_ev)
    except Exception:
        drop_err = True

    # 5. Oversized event with drop_oversized_events=False
    nodrop_sink = MemorySink()
    nodrop_cfg = _py_cfg(nodrop_sink)
    nodrop_cfg.security.drop_oversized_events = False
    nodrop_logger = Logger(nodrop_cfg)
    nodrop_ev = nodrop_logger.start_event(Params(event="oversized.nodrop"))
    for i in range(25):
        nodrop_logger.enrich(nodrop_ev, String(f"k{i}", "x" * 4000))
    nodrop_ev.finish("success")
    nodrop_err = False
    try:
        nodrop_logger.emit(nodrop_ev)
    except Exception:
        nodrop_err = True

    # 6. Non-finite floats scrubbed to null + strict RFC 8259 JSON
    nan_sink = MemorySink()
    nan_logger = Logger(_py_cfg(nan_sink))
    nan_ev = nan_logger.start_event(Params(event="float.scrub"))
    nan_logger.enrich(
        nan_ev,
        AnyAttr("nan_val", float("nan")),
        AnyAttr("inf_val", float("inf")),
        AnyAttr("ninf_val", float("-inf")),
        AnyAttr("nested", {"bad": float("nan"), "ok": 1.5}),
    )
    nan_ev.finish("success")
    nan_logger.emit(nan_ev)
    nan_raw = nan_sink.events[0] if nan_sink.events else ""

    return {
        "defaults": {
            "max_event_bytes": def_cfg.security.max_event_bytes,
            "max_field_bytes": def_cfg.security.max_field_bytes,
            "max_attrs_depth": def_cfg.security.max_attrs_depth,
            "drop_oversized_events": def_cfg.security.drop_oversized_events,
        },
        "http_timing_raw": http_raw,
        "notice_raw": notice_raw,
        "retriable_raw": {
            "unset": err_unset_raw,
            "true": err_true_raw,
            "false": err_false_raw,
        },
        "field_truncation_raw": trunc_raw,
        "depth_cap_raw": depth_raw,
        "oversized_drop": {
            "emitted_count": len(drop_sink.events),
            "returned_error": drop_err,
        },
        "oversized_no_drop": {
            "emitted_count": len(nodrop_sink.events),
            "returned_error": nodrop_err,
        },
        "non_finite_raw": nan_raw,
    }


def _run_subprocess_driver(sdk: str) -> dict[str, Any]:
    env = os.environ.copy()
    if sdk == "javascript":
        cmd = ["bun", "run", str(CONFORMANCE_DIR / "drivers" / "js_wire_parity_driver.ts")]
        cwd = REPO_ROOT / "sdks" / "js"
    elif sdk == "go":
        cmd = ["go", "run", "./cmd/wire-parity-conformance"]
        cwd = REPO_ROOT / "sdks" / "go"
    elif sdk == "rust":
        cmd = ["cargo", "run", "--quiet", "--example", "wire_parity"]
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
            f"{sdk} wire-parity driver exited with {proc.returncode}:\n"
            f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise RuntimeError(f"{sdk} wire-parity driver produced empty output")
    return json.loads(lines[-1])


def _normalize_http_timing_shape(payload: dict[str, Any]) -> dict[str, Any]:
    """Extract the wire-parity contract projection for cross-SDK comparison."""
    cp = (payload.get("checkpoints") or [{}])[0]
    procs = payload.get("processes") or []
    proc = procs[0] if len(procs) > 0 else {}
    proc_err = procs[1] if len(procs) > 1 else {}
    proc_attrs = proc.get("attrs") if isinstance(proc.get("attrs"), dict) else {}
    proc_err_attrs = proc_err.get("attrs") if isinstance(proc_err.get("attrs"), dict) else {}
    proc_err_obj = proc_err.get("error") if isinstance(proc_err.get("error"), dict) else {}
    tmr = (payload.get("timers") or [{}])[0]
    grp = (payload.get("groups") or [{}])[0]
    http_obj = payload.get("http") or {}
    return {
        "schema_version": payload.get("schema_version"),
        "event_version": payload.get("event_version"),
        "service": payload.get("service"),
        "version": payload.get("version"),
        "release": payload.get("release"),
        "parent_span_id": payload.get("parent_span_id"),
        "has_legacy_parent_id": "parent_id" in payload,
        "event": payload.get("event"),
        "kind": payload.get("kind"),
        "outcome": payload.get("outcome"),
        "method": payload.get("method"),
        "path": payload.get("path"),
        "route": payload.get("route"),
        "status_code": payload.get("status_code"),
        "http": {
            "method": http_obj.get("method"),
            "path": http_obj.get("path"),
            "route": http_obj.get("route"),
            "status_code": http_obj.get("status_code"),
        },
        "checkpoint": {
            "name": cp.get("name"),
            "step_tag": cp.get("step_tag"),
            "has_nested_attrs": "attrs" in cp,
        },
        "process": {
            "name": proc.get("name"),
            "status_code": proc.get("status_code"),
            "table_in_attrs": proc_attrs.get("table"),
            "has_flat_table": "table" in proc,
            "has_nested_attrs": "attrs" in proc,
        },
        "process_error": {
            "name": proc_err.get("name"),
            "outcome": proc_err.get("outcome"),
            "error_message_in_obj": proc_err_obj.get("message"),
            "has_flat_error_message": "error_message" in proc_err,
            "provider_in_attrs": proc_err_attrs.get("provider"),
            "has_nested_attrs": "attrs" in proc_err,
        },
        "timer": {
            "name": tmr.get("name"),
            "format": tmr.get("format"),
            "has_nested_attrs": "attrs" in tmr,
        },
        "group": {
            "name": grp.get("name"),
            "stage": grp.get("stage"),
            "has_nested_attrs": "attrs" in grp,
        },
    }


def verify_sdk(sdk: str) -> tuple[list[str], dict[str, Any] | None]:
    failures: list[str] = []
    if sdk == "python":
        results = _run_python_driver()
    else:
        results = _run_subprocess_driver(sdk)

    # 1. Defaults bound to generated contract constants
    defaults = results.get("defaults") or {}
    if defaults.get("max_event_bytes") != EXPECTED_MAX_EVENT_BYTES:
        failures.append(
            f"[{sdk}] default max_event_bytes={defaults.get('max_event_bytes')!r}, "
            f"expected {EXPECTED_MAX_EVENT_BYTES}"
        )
    if defaults.get("max_field_bytes") != EXPECTED_MAX_FIELD_BYTES:
        failures.append(
            f"[{sdk}] default max_field_bytes={defaults.get('max_field_bytes')!r}, "
            f"expected {EXPECTED_MAX_FIELD_BYTES}"
        )
    if defaults.get("max_attrs_depth") != EXPECTED_MAX_ATTRS_DEPTH:
        failures.append(
            f"[{sdk}] default max_attrs_depth={defaults.get('max_attrs_depth')!r}, "
            f"expected {EXPECTED_MAX_ATTRS_DEPTH}"
        )
    if defaults.get("drop_oversized_events") is not True:
        failures.append(
            f"[{sdk}] default drop_oversized_events={defaults.get('drop_oversized_events')!r}, expected True"
        )

    # 2. HTTP + timing wire shape & RFC 3339 millisecond UTC timestamp
    http_raw = results.get("http_timing_raw") or ""
    normalized: dict[str, Any] | None = None
    if not http_raw:
        failures.append(f"[{sdk}] http_timing_raw was empty")
    else:
        try:
            payload = _strict_json_loads(http_raw)
        except Exception as exc:
            failures.append(f"[{sdk}] http_timing_raw invalid RFC 8259 JSON: {exc}")
            payload = None

        if payload is not None:
            ts = payload.get("timestamp", "")
            if not isinstance(ts, str) or not RFC3339_MILLI_UTC_RE.match(ts):
                failures.append(
                    f"[{sdk}] timestamp {ts!r} does not match RFC 3339 UTC millisecond format"
                )
            normalized = _normalize_http_timing_shape(payload)
            expected_shape = {
                "schema_version": "v1",
                "event_version": "v1",
                "service": "parity-svc",
                "version": "2.1.0",
                "release": "rel-2026-04-12",
                "parent_span_id": "1122334455667788",
                "has_legacy_parent_id": False,
                "event": "http.request",
                "kind": "http",
                "outcome": "success",
                "method": "POST",
                "path": "/v1/orders",
                "route": "/v1/orders/:id",
                "status_code": 201,
                "http": {
                    "method": "POST",
                    "path": "/v1/orders",
                    "route": "/v1/orders/:id",
                    "status_code": 201,
                },
                "checkpoint": {
                    "name": "validated",
                    "step_tag": "ok",
                    "has_nested_attrs": False,
                },
                "process": {
                    "name": "db_query",
                    "status_code": 200,
                    "table_in_attrs": "orders",
                    "has_flat_table": False,
                    "has_nested_attrs": True,
                },
                "process_error": {
                    "name": "payment_charge",
                    "outcome": "error",
                    "error_message_in_obj": "card declined",
                    "has_flat_error_message": False,
                    "provider_in_attrs": "stripe",
                    "has_nested_attrs": True,
                },
                "timer": {
                    "name": "serialize",
                    "format": "json",
                    "has_nested_attrs": False,
                },
                "group": {
                    "name": "checkout",
                    "stage": "final",
                    "has_nested_attrs": False,
                },
            }
            if normalized != expected_shape:
                failures.append(
                    f"[{sdk}] HTTP+timing wire shape mismatch:\n"
                    f"  got:      {json.dumps(normalized, sort_keys=True)}\n"
                    f"  expected: {json.dumps(expected_shape, sort_keys=True)}"
                )

    # 2b. Notice level across all SDKs
    notice_raw = results.get("notice_raw") or ""
    if not notice_raw:
        failures.append(f"[{sdk}] notice_raw was empty")
    else:
        notice_payload = _strict_json_loads(notice_raw)
        if notice_payload.get("level") != "notice":
            failures.append(
                f"[{sdk}] notice level mismatch: got {notice_payload.get('level')!r}, expected 'notice'"
            )

    # 2c. Tri-state error.retriable across all SDKs
    retriable_raw = results.get("retriable_raw") or {}
    for case_key, expected_present, expected_val in [
        ("unset", False, None),
        ("true", True, True),
        ("false", True, False),
    ]:
        raw_ev = retriable_raw.get(case_key) or ""
        if not raw_ev:
            failures.append(f"[{sdk}] retriable_raw.{case_key} was empty")
            continue
        err_obj = (_strict_json_loads(raw_ev)).get("error") or {}
        if expected_present:
            if "retriable" not in err_obj or err_obj["retriable"] is not expected_val:
                failures.append(
                    f"[{sdk}] retriable_raw.{case_key}: expected error.retriable={expected_val!r}, got {err_obj!r}"
                )
        else:
            if "retriable" in err_obj:
                failures.append(
                    f"[{sdk}] retriable_raw.{case_key}: expected error.retriable omitted, got {err_obj!r}"
                )

    # 3. Field truncation (<= 4096 bytes)
    trunc_raw = results.get("field_truncation_raw") or ""
    if not trunc_raw:
        failures.append(f"[{sdk}] field_truncation_raw was empty")
    else:
        trunc_payload = _strict_json_loads(trunc_raw)
        big_val = (trunc_payload.get("attrs") or {}).get("big_field")
        if not isinstance(big_val, str):
            failures.append(f"[{sdk}] big_field missing or not a string: {big_val!r}")
        elif len(big_val.encode("utf-8")) > EXPECTED_MAX_FIELD_BYTES:
            failures.append(
                f"[{sdk}] big_field exceeded max_field_bytes: "
                f"{len(big_val.encode('utf-8'))} > {EXPECTED_MAX_FIELD_BYTES}"
            )

    # 4. Depth cap (<= 8 levels inside attrs)
    depth_raw = results.get("depth_cap_raw") or ""
    if not depth_raw:
        failures.append(f"[{sdk}] depth_cap_raw was empty")
    else:
        depth_payload = _strict_json_loads(depth_raw)
        attrs_obj = depth_payload.get("attrs") or {}
        actual_depth = _max_dict_depth(attrs_obj)
        if actual_depth > EXPECTED_MAX_ATTRS_DEPTH:
            failures.append(
                f"[{sdk}] attrs nesting depth {actual_depth} exceeded max_attrs_depth {EXPECTED_MAX_ATTRS_DEPTH}"
            )

    # 5. Oversized event drop_oversized_events=true
    ov_drop = results.get("oversized_drop") or {}
    if ov_drop.get("emitted_count") != 0 or ov_drop.get("returned_error") is not False:
        failures.append(f"[{sdk}] oversized_drop expected emitted=0 error=False, got {ov_drop}")

    # 6. Oversized event drop_oversized_events=false
    ov_nodrop = results.get("oversized_no_drop") or {}
    if ov_nodrop.get("emitted_count") != 0 or ov_nodrop.get("returned_error") is not True:
        failures.append(
            f"[{sdk}] oversized_no_drop expected emitted=0 error=True, got {ov_nodrop}"
        )

    # 7. SDK-specific checks
    if sdk == "python":
        nan_raw = results.get("non_finite_raw") or ""
        if not nan_raw:
            failures.append("[python] non_finite_raw was empty")
        else:
            try:
                nan_payload = _strict_json_loads(nan_raw)
                attrs = nan_payload.get("attrs") or {}
                if attrs.get("nan_val") is not None or attrs.get("inf_val") is not None or attrs.get("ninf_val") is not None:
                    failures.append(f"[python] non-finite floats not scrubbed to null: {attrs}")
                nested = attrs.get("nested") or {}
                if nested.get("bad") is not None or nested.get("ok") != 1.5:
                    failures.append(f"[python] nested non-finite float not scrubbed: {nested}")
            except Exception as exc:
                failures.append(f"[python] non_finite_raw failed strict RFC 8259 JSON parse: {exc}")

    if sdk == "go":
        for label, field in [
            ("JSONEventEncoder", "go_non_finite_json_raw"),
            ("DefaultSchema", "go_non_finite_schema_raw"),
        ]:
            raw = results.get(field) or ""
            if not raw:
                failures.append(f"[go] {field} was empty")
                continue
            try:
                p = _strict_json_loads(raw)
                attrs = p.get("attrs") or {}
                if attrs.get("nan_val") is not None or attrs.get("inf_val") is not None or attrs.get("ninf_val") is not None:
                    failures.append(f"[go] {label} top-level non-finite floats not null: {attrs}")
                nmap = attrs.get("nested_map") or {}
                if nmap.get("bad") is not None or nmap.get("ok") != 1.5:
                    failures.append(f"[go] {label} nested_map non-finite float not null: {nmap}")
                nslice = attrs.get("nested_slice") or []
                if nslice != [None, 2.5, None]:
                    failures.append(f"[go] {label} nested_slice non-finite floats not null: {nslice}")
                nstruct = attrs.get("nested_struct") or {}
                if nstruct.get("bad") is not None or nstruct.get("ok") != 3.5:
                    failures.append(f"[go] {label} nested_struct non-finite float not null: {nstruct}")
            except Exception as exc:
                failures.append(f"[go] {label} failed strict RFC 8259 JSON parse: {exc}")
        if results.get("go_strict_validation_ok") is not True:
            failures.append("[go] strict ValidateEventBytes failed to reject invalid schema payloads")

    if sdk == "rust":
        if results.get("rust_strict_enum_ok") is not True:
            failures.append("[rust] strict mode failed to accept notice level and agent/ai kinds")

    return failures, normalized


def main() -> int:
    parser = argparse.ArgumentParser(description="Cross-SDK wire-parity conformance checker")
    parser.add_argument(
        "--sdk",
        choices=["javascript", "go", "python", "rust", "all"],
        default="all",
        help="SDK to validate (default: all)",
    )
    args = parser.parse_args()

    failures = _check_codegen_freshness()
    sdks = ["javascript", "go", "python", "rust"] if args.sdk == "all" else [args.sdk]
    shapes: dict[str, dict[str, Any]] = {}

    for sdk in sdks:
        sdk_failures, shape = verify_sdk(sdk)
        failures.extend(sdk_failures)
        if shape is not None:
            shapes[sdk] = shape

    if len(shapes) > 1:
        baseline_sdk = sdks[0]
        baseline_shape = shapes.get(baseline_sdk)
        for sdk in sdks[1:]:
            if sdk in shapes and shapes[sdk] != baseline_shape:
                failures.append(
                    f"cross-SDK wire shape mismatch between {baseline_sdk} and {sdk}:\n"
                    f"  {baseline_sdk}: {json.dumps(baseline_shape, sort_keys=True)}\n"
                    f"  {sdk}: {json.dumps(shapes[sdk], sort_keys=True)}"
                )

    if failures:
        for msg in failures:
            print(f"FAIL: {msg}", file=sys.stderr)
        return 1

    print(f"PASS: wire-parity conformance verified for {', '.join(sdks)} (codegen fresh)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
