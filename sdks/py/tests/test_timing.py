"""Tests for timing primitives: Process, Timer, Group, Stopwatch."""

import time
import loza
from loza.core.timing import EventGroup, EventProcess, EventTimer


def test_attrs_cannot_override_reserved_process_fields():
    p = EventProcess(
        step=1,
        name="real",
        started_at_ms=10,
        ended_at_ms=20,
        duration_ms=10,
        status_code=200,
        attrs={
            "step": 999,
            "name": "spoofed",
            "started_at_ms": -1,
            "ended_at_ms": -2,
            "duration_ms": 9999,
            "status_code": 500,
            "gateway": "stripe",
        },
    )
    d = p.to_dict()
    assert d["step"] == 1
    assert d["name"] == "real"
    assert d["started_at_ms"] == 10
    assert d["ended_at_ms"] == 20
    assert d["duration_ms"] == 10
    assert d["status_code"] == 200
    assert d["attrs"] == {"gateway": "stripe"}
    assert "gateway" not in d


def test_attrs_cannot_override_reserved_group_fields():
    g = EventGroup(
        name="real",
        started_at_ms=10,
        ended_at_ms=20,
        duration_ms=10,
        attrs={
            "name": "spoofed",
            "started_at_ms": -1,
            "ended_at_ms": -2,
            "duration_ms": 9999,
            "reason": "ok",
        },
    )
    d = g.to_dict()
    assert d["name"] == "real"
    assert d["started_at_ms"] == 10
    assert d["ended_at_ms"] == 20
    assert d["duration_ms"] == 10
    assert d["reason"] == "ok"


def test_attrs_cannot_override_reserved_timer_fields():
    t = EventTimer(
        name="real",
        duration_ms=10,
        attrs={"name": "spoofed", "duration_ms": 9999, "region": "us"},
    )
    d = t.to_dict()
    assert d["name"] == "real"
    assert d["duration_ms"] == 10
    assert d["region"] == "us"


def test_handle_attrs_cannot_override_measured_values():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    proc = ev.start_process("real_step")
    proc.finish(name="spoofed", duration_ms=9999, step=42, gateway="stripe")
    timer = ev.start_timer("real_timer")
    timer.stop(name="spoofed", duration_ms=9999, region="us")
    group = ev.start_group("real_group")
    group.finish(name="spoofed", duration_ms=9999, reason="ok")

    p = ev.processes[0]
    assert p["name"] == "real_step"
    assert p["step"] == 1
    assert p["duration_ms"] >= 0
    assert p["duration_ms"] != 9999
    assert p["attrs"] == {"gateway": "stripe"}
    assert "gateway" not in p

    t = ev.timers[0]
    assert t["name"] == "real_timer"
    assert t["duration_ms"] != 9999
    assert t["region"] == "us"

    g = ev.groups[0]
    assert g["name"] == "real_group"
    assert g["duration_ms"] != 9999
    assert g["reason"] == "ok"


def test_process_basic():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    proc = ev.start_process("redirect_to_gateway")
    time.sleep(0.01)
    proc.finish(status_code=302, gateway="stripe")

    assert len(ev.processes) == 1
    p = ev.processes[0]
    assert p["step"] == 1
    assert p["name"] == "redirect_to_gateway"
    assert p["status_code"] == 302
    assert p["attrs"] == {"gateway": "stripe"}
    assert "gateway" not in p
    assert p["duration_ms"] >= 1
    assert p["started_at_ms"] >= 0
    assert p["ended_at_ms"] > p["started_at_ms"]


def test_process_finish_error():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    proc = ev.start_process("payment_attempt")
    time.sleep(0.01)
    proc.finish_error(ValueError("gateway timeout"), status_code=504)

    assert len(ev.processes) == 1
    p = ev.processes[0]
    assert p["status_code"] == 504
    assert p["outcome"] == "error"
    assert p["error"]["type"] == "ValueError"
    assert p["error"]["message"] == "gateway timeout"
    assert "error_message" not in p


def test_step_counter():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    for _ in range(3):
        proc = ev.start_process("step")
        proc.finish()

    assert len(ev.processes) == 3
    for i, p in enumerate(ev.processes):
        assert p["step"] == i + 1


def test_timer_start_stop():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    timer = ev.start_timer("stripe.create_session")
    time.sleep(0.01)
    timer.stop(status_code=200)

    assert len(ev.timers) == 1
    t = ev.timers[0]
    assert t["name"] == "stripe.create_session"
    assert t["duration_ms"] >= 1
    assert t["status_code"] == 200


def test_group_start_finish():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    group = ev.start_group("payment_flow")
    time.sleep(0.01)
    group.finish(status_code=402, final_reason="insufficient_funds")

    assert len(ev.groups) == 1
    g = ev.groups[0]
    assert g["name"] == "payment_flow"
    assert g["status_code"] == 402
    assert g["duration_ms"] >= 1
    assert g["final_reason"] == "insufficient_funds"


def test_stopwatch_elapsed():
    sw = loza.stopwatch()
    time.sleep(0.01)
    elapsed = sw.elapsed()
    assert elapsed.total_seconds() >= 0.01


def test_timing_in_to_dict():
    ev = loza.start_event(loza.Params(service="test", event="test.event"))
    proc = ev.start_process("step1")
    proc.finish(status_code=200)
    group = ev.start_group("phase1")
    group.finish(status_code=200)
    timer = ev.start_timer("t1")
    timer.stop(status_code=200)

    d = ev.to_dict()
    assert "processes" in d
    assert "groups" in d
    assert "timers" in d
    assert len(d["processes"]) == 1
    assert len(d["groups"]) == 1
    assert len(d["timers"]) == 1


def test_event_emits_parent_span_id_and_release():
    cfg = loza.Dev("checkout").with_release("2027.01.02")
    sink = loza.MemorySink()
    cfg.sinks = [sink]
    logger = loza.Logger(cfg)
    ctx = logger.start_event(
        loza.Params(
            event="order.placed",
            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
            span_id="00f067aa0ba902b7",
            parent_id="b7ad6b7169203331",
        )
    )
    ctx.finish("success")
    logger.emit(ctx)
    d = ctx.to_dict()
    assert d["parent_span_id"] == "b7ad6b7169203331"
    assert "parent_id" not in d
    assert d["release"] == "2027.01.02"
