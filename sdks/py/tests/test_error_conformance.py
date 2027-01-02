from __future__ import annotations

import json

import pytest

import loza


class _RichError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        code: str = "",
        retriable: bool | None = None,
        stack: str = "",
    ) -> None:
        super().__init__(message)
        self.code = code
        if retriable is not None:
            self.retriable = retriable
        if stack:
            self.stack = stack


class _StatsCapture:
    def __init__(self) -> None:
        self.errors: list[Exception] = []
        self.delivery_failures: list[tuple[object, Exception]] = []

    def on_emit(self, _event: object) -> None:
        pass

    def on_drop(self, _reason: str) -> None:
        pass

    def on_error(self, error: Exception) -> None:
        self.errors.append(error)

    def on_delivery_failed(self, event: object, error: Exception) -> None:
        self.delivery_failures.append((event, error))

    def on_collector_ack(self, *_args: object, **_kwargs: object) -> None:
        pass


def test_finish_error_canonical_fields_and_stack_truncation() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("checkout").with_sink(sink))
    ctx = logger.start_event(loza.Params(event="payment.charge", kind="event"))

    oversized_stack = "frame\n" * 4000  # 24000 chars > 16384
    root_cause = ConnectionError("tcp dial timeout")
    try:
        try:
            raise root_cause
        except ConnectionError as cause:
            raise _RichError(
                "payment gateway timeout",
                code="PAYMENT_TIMEOUT",
                retriable=True,
                stack=oversized_stack,
            ) from cause
    except _RichError as exc:
        logger.finish_error(ctx, exc, loza.Retryable(True))

    # Reject duplicate finish_error without mutating recorded error.
    with pytest.raises(loza.EventAlreadyFinishedError):
        logger.finish_error(ctx, RuntimeError("overwrite"))
    assert ctx.error is not None and ctx.error["message"] == "payment gateway timeout"

    raw = logger.emit(ctx)
    payload = json.loads(raw)

    assert payload["level"] == "error"
    assert payload["outcome"] == "error"
    err_obj = payload["error"]
    assert err_obj["type"] == "_RichError"
    assert err_obj["message"] == "payment gateway timeout"
    assert err_obj["code"] == "PAYMENT_TIMEOUT"
    assert err_obj["retriable"] is True
    assert "retryable" not in err_obj
    assert err_obj["cause"] == "tcp dial timeout"
    assert len(err_obj["stack"]) == loza.MAX_ERROR_STACK_LENGTH
    assert loza.Retryable(True).key == "error.retriable"

    # Reject finish_error on emitted (closed) event without mutation.
    with pytest.raises(loza.EventClosedError):
        logger.finish_error(ctx, RuntimeError("after emit"))
    assert ctx.error["message"] == "payment gateway timeout"


def test_sync_sink_failure_raises_delivery_error_and_notifies_stats() -> None:
    class _FailingSink:
        def write(self, _encoded: str) -> None:
            raise OSError("disk full")

        def flush(self) -> None:
            pass

        def close(self) -> None:
            pass

    stats = _StatsCapture()
    cfg = loza.Test("checkout").with_sink(_FailingSink())
    cfg.stats_handler = stats
    logger = loza.New(cfg)

    ctx = logger.start_event(loza.Params(event="payment.charge"))
    logger.finish(ctx, "success")

    with pytest.raises(loza.DeliveryError, match="disk full"):
        logger.emit(ctx)

    assert ctx.event_state == "delivery_failed"
    assert not ctx.emitted
    assert len(stats.delivery_failures) == 1
    assert len(stats.errors) == 1


def test_panic_recovery_intercepts_internal_errors_but_propagates_delivery_and_validation() -> None:
    stats = _StatsCapture()

    def _buggy_sampler(_ctx: object) -> bool:
        raise RuntimeError("sampler crashed")

    cfg = loza.Test("checkout").with_sampler(_buggy_sampler)
    cfg.panic_recovery = True
    cfg.stats_handler = stats
    logger = loza.New(cfg)

    ctx = logger.start_event(loza.Params(event="panic.test"))
    logger.finish(ctx, "success")

    # With panic_recovery=True, unexpected internal errors do not crash; state is
    # updated to delivery_failed and StatsHandler is notified.
    assert logger.emit(ctx) == ""
    assert ctx.event_state == "delivery_failed"
    assert not ctx.emitted
    assert len(stats.errors) == 1
    assert len(stats.delivery_failures) == 1

    # Explicit validation errors still propagate even with panic_recovery=True.
    bad_ctx = logger.start_event(loza.Params(event=" "))
    logger.finish(bad_ctx, "success")
    with pytest.raises(loza.EventValidationError):
        logger.emit(bad_ctx)

    # Explicit sync DeliveryError still propagates even with panic_recovery=True.
    class _FailingSink:
        def write(self, _encoded: str) -> None:
            raise OSError("sink broken")

    fail_cfg = loza.Test("checkout").with_sink(_FailingSink())
    fail_cfg.panic_recovery = True
    fail_logger = loza.New(fail_cfg)
    ok_ctx = fail_logger.start_event(loza.Params(event="sync.fail"))
    fail_logger.finish(ok_ctx, "success")
    with pytest.raises(loza.DeliveryError, match="sink broken"):
        fail_logger.emit(ok_ctx)


def test_multibyte_stack_truncation_respects_utf8_byte_limit() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("checkout").with_sink(sink))
    ctx = logger.start_event(loza.Params(event="payment.charge", kind="event"))

    multibyte_stack = "フレーム🚀\n" * 4000
    err = _RichError("multibyte failure", stack=multibyte_stack)
    logger.finish_error(ctx, err)

    payload = json.loads(logger.emit(ctx))
    stack = payload["error"]["stack"]
    encoded = stack.encode("utf-8")
    assert 0 < len(encoded) <= loza.MAX_ERROR_STACK_LENGTH
    assert encoded.decode("utf-8") == stack


def test_include_error_stack_toggle_and_custom_error_extractor() -> None:
    # Opt-out omits stack even when exception has stack and traceback.
    sink_off = loza.MemorySink()
    logger_off = loza.New(loza.Test("checkout").with_sink(sink_off).with_include_error_stack(False))
    ctx_off = logger_off.start_event(loza.Params(event="payment.charge"))
    try:
        raise _RichError("no stack", stack="frame\n" * 100)
    except _RichError as exc:
        logger_off.finish_error(ctx_off, exc)
    payload_off = json.loads(logger_off.emit(ctx_off))
    assert "stack" not in payload_off["error"]

    # Custom error_extractor still passes through retryable->retriable normalization and UTF-8 stack truncation.
    sink_custom = loza.MemorySink()
    cfg_custom = (
        loza.Test("checkout")
        .with_sink(sink_custom)
        .with_error_extractor(
            lambda err: {
                "type": "CustomExtracted",
                "message": str(err),
                "code": "CUSTOM_CODE",
                "retryable": True,
                "stack": "フレーム🚀\n" * 4000,
            }
        )
    )
    logger_custom = loza.New(cfg_custom)
    ctx_custom = logger_custom.start_event(loza.Params(event="payment.charge"))
    logger_custom.finish_error(ctx_custom, RuntimeError("custom boom"))
    payload_custom = json.loads(logger_custom.emit(ctx_custom))
    err_obj = payload_custom["error"]
    assert err_obj["type"] == "CustomExtracted"
    assert err_obj["code"] == "CUSTOM_CODE"
    assert err_obj["retriable"] is True
    assert "retryable" not in err_obj
    assert 0 < len(err_obj["stack"].encode("utf-8")) <= loza.MAX_ERROR_STACK_LENGTH


def test_duplicate_finish_error_with_attrs_raises_event_already_finished_error() -> None:
    sink = loza.MemorySink()
    logger = loza.New(loza.Test("checkout").with_sink(sink))
    ctx = logger.start_event(loza.Params(event="payment.charge"))
    logger.finish_error(ctx, RuntimeError("first error"))

    with pytest.raises(loza.EventAlreadyFinishedError):
        logger.finish_error(ctx, RuntimeError("second error"), key="val")

    assert ctx.error is not None and ctx.error["message"] == "first error"
    assert "key" not in ctx.attrs
