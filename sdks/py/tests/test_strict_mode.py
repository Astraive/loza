"""Tests for unified three-valued strictMode and canonical-precedence contract."""

from __future__ import annotations

import json
import pytest

import loza
from loza import (
    CanonicalWins,
    Config,
    ErrorOnDuplicate,
    EventValidationError,
    KeepBoth,
    MemorySink,
    Params,
    StrictModeEnforce,
    StrictModeOff,
    UserWins,
    WithStrictMode,
)


class _RecordingStatsHandler:
    def __init__(self) -> None:
        self.emits: list[object] = []
        self.drops: list[str] = []
        self.errors: list[Exception] = []

    def on_emit(self, event: object) -> None:
        self.emits.append(event)

    def on_drop(self, reason: str) -> None:
        self.drops.append(reason)

    def on_error(self, error: Exception) -> None:
        self.errors.append(error)

    def on_collector_ack(self, acks: list, errors: list, request_id: str, deduped: int) -> None:
        pass


def test_strict_mode_default_is_warn_and_drops_colliding_custom_attr(capsys: pytest.CaptureFixture[str]) -> None:
    sink = MemorySink()
    logger = loza.new(Config.test("orders-api").with_sink(sink))

    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed-service"), loza.String("order_id", "ord_123"))
    logger.finish(ctx, "success")
    payload = json.loads(logger.emit(ctx))

    assert payload["service"] == "orders-api"
    assert "service" not in payload.get("attrs", {})
    assert payload["attrs"]["order_id"] == "ord_123"
    assert len(sink.events) == 1
    captured = capsys.readouterr()
    assert "strictMode=warn" in captured.err
    assert "service" in captured.err


def test_strict_mode_off_still_protects_canonical_fields_silently(capsys: pytest.CaptureFixture[str]) -> None:
    sink = MemorySink()
    logger = loza.new(Config.test("orders-api").with_strict_mode(StrictModeOff).with_sink(sink))

    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed-service"), loza.String("order_id", "ord_456"))
    logger.finish(ctx, "success")
    payload = json.loads(logger.emit(ctx))

    assert payload["service"] == "orders-api"
    assert "service" not in payload.get("attrs", {})
    assert payload["attrs"]["order_id"] == "ord_456"
    assert len(sink.events) == 1
    captured = capsys.readouterr()
    assert "strictMode=warn" not in captured.err


def test_strict_mode_enforce_rejects_collision_and_invokes_stats_on_error() -> None:
    sink = MemorySink()
    stats = _RecordingStatsHandler()
    cfg = Config.test("orders-api").with_strict_mode(StrictModeEnforce).with_sink(sink)
    cfg.stats_handler = stats
    logger = loza.new(cfg)

    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed-service"))
    logger.finish(ctx, "success")

    with pytest.raises(EventValidationError, match="duplicate field"):
        logger.emit(ctx)

    assert len(sink.events) == 0
    assert len(stats.errors) == 1
    assert "duplicate field" in str(stats.errors[0])


def test_nested_canonical_objects_do_not_trigger_collision() -> None:
    sink = MemorySink()
    logger = loza.new(Config.test("orders-api").with_strict_mode(StrictModeEnforce).with_sink(sink))

    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(
        ctx,
        loza.String("http.method", "POST"),
        loza.Int("http.status_code", 201),
        loza.String("user.id", "usr_1"),
        loza.String("tenant.id", "ten_1"),
        loza.String("resource.region", "us-east-1"),
    )
    logger.finish(ctx, "success")
    payload = json.loads(logger.emit(ctx))

    assert payload["service"] == "orders-api"
    assert len(sink.events) == 1


def test_legacy_duplicate_policy_adapters_never_overwrite_or_double_nest(capsys: pytest.CaptureFixture[str]) -> None:
    for policy in (UserWins, KeepBoth, CanonicalWins):
        sink = MemorySink()
        logger = loza.new(Config.test("orders-api").with_duplicate_policy(policy).with_sink(sink))
        ctx = logger.start_event(Params(event="http.request", kind="http"))
        logger.enrich(ctx, loza.String("service", "spoofed"))
        logger.finish(ctx, "success")
        payload = json.loads(logger.emit(ctx))

        assert payload["service"] == "orders-api"
        assert "service" not in payload.get("attrs", {})
        assert "attrs" not in payload.get("attrs", {})
        assert "attrs.service" not in payload.get("attrs", {})

    captured = capsys.readouterr()
    assert "DEPRECATED" in captured.err


def test_legacy_error_on_duplicate_maps_to_enforce(capsys: pytest.CaptureFixture[str]) -> None:
    sink = MemorySink()
    logger = loza.new(Config.test("orders-api").with_duplicate_policy(ErrorOnDuplicate).with_sink(sink))
    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed"))
    logger.finish(ctx, "success")

    with pytest.raises(EventValidationError, match="duplicate field"):
        logger.emit(ctx)

    assert len(sink.events) == 0
    captured = capsys.readouterr()
    assert "DEPRECATED" in captured.err


def test_legacy_strict_bool_maps_to_enforce(capsys: pytest.CaptureFixture[str]) -> None:
    sink = MemorySink()
    logger = loza.new(Config(service="orders-api", strict=True, sinks=[sink]))
    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed"))
    logger.finish(ctx, "success")

    with pytest.raises(EventValidationError, match="duplicate field"):
        logger.emit(ctx)

    assert len(sink.events) == 0
    captured = capsys.readouterr()
    assert "DEPRECATED" in captured.err


def test_env_loza_strict_mode_overrides_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOZA_STRICT_MODE", "enforce")
    sink = MemorySink()
    logger = loza.new(Config.test("orders-api").with_sink(sink))

    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed"))
    logger.finish(ctx, "success")

    with pytest.raises(EventValidationError, match="duplicate field"):
        logger.emit(ctx)

    assert len(sink.events) == 0


def test_explicit_strict_mode_beats_legacy_and_env_beats_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LOZA_STRICT_MODE", raising=False)
    sink = MemorySink()
    cfg = WithStrictMode(StrictModeOff)(
        Config.test("orders-api").with_duplicate_policy(ErrorOnDuplicate).with_sink(sink)
    )
    logger = loza.new(cfg)

    ctx = logger.start_event(Params(event="http.request", kind="http"))
    logger.enrich(ctx, loza.String("service", "spoofed"))
    logger.finish(ctx, "success")
    payload = json.loads(logger.emit(ctx))

    assert payload["service"] == "orders-api"
    assert "service" not in payload.get("attrs", {})
    assert len(sink.events) == 1

    # Per 4-layer precedence (env > code > file > defaults), LOZA_STRICT_MODE overrides code config.
    monkeypatch.setenv("LOZA_STRICT_MODE", "enforce")
    env_sink = MemorySink()
    env_cfg = WithStrictMode(StrictModeOff)(Config.test("orders-api").with_sink(env_sink))
    env_logger = loza.new(env_cfg)

    ctx2 = env_logger.start_event(Params(event="http.request", kind="http"))
    env_logger.enrich(ctx2, loza.String("service", "spoofed"))
    env_logger.finish(ctx2, "success")
    with pytest.raises(EventValidationError, match="duplicate field"):
        env_logger.emit(ctx2)
    assert len(env_sink.events) == 0


def test_unknown_strict_mode_and_duplicate_policy_rejected_without_panic() -> None:
    with pytest.raises(ValueError, match="unknown strictMode"):
        loza.new(Config.test("orders-api").with_strict_mode("bogus"))

    with pytest.raises(ValueError, match="unknown duplicate policy"):
        loza.new(Config.test("orders-api").with_duplicate_policy("bogus"))
