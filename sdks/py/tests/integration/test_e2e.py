"""Integration tests for Python SDK with collector."""

import json
import time
import loza


def test_emit_to_collector_basic() -> None:
    """Verify event can be emitted to collector."""
    # Create event
    logger = loza.New(loza.Test("integration_test"))
    ctx = logger.start_event(loza.Params(event="basic_event"))
    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    # Payload should be valid JSON
    assert payload is not None
    event = json.loads(payload)
    assert event["event"] == "basic_event"


def test_event_integrity_through_pipeline() -> None:
    """Verify event integrity is preserved through pipeline."""
    logger = loza.New(loza.Test("test_service"))

    # Create event with specific values
    ctx = logger.start_event(loza.Params(event="integrity_test", message="Test message", level="info"))
    logger.enrich(ctx, loza.String("user_id", "user123"))
    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    # Verify fields are intact
    event = json.loads(payload)
    assert event["event"] == "integrity_test"
    assert event["message"] == "Test message"
    assert event["level"] == "info"
    assert event["service"] == "test_service"
    assert event["outcome"] == "success"
    import re

    assert re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
        event["event_id"],
    )


def test_multiple_events_ordering() -> None:
    """Verify multiple events maintain order."""
    logger = loza.New(loza.Test("order_test"))

    events = []
    for i in range(5):
        ctx = logger.start_event(loza.Params(event=f"event_{i}"))
        logger.finish(ctx, "success")
        payload = logger.emit(ctx)
        event = json.loads(payload)
        events.append(event)

    # Verify all events were emitted
    assert len(events) == 5
    for i, event in enumerate(events):
        assert event["event"] == f"event_{i}"


def test_error_event_collection() -> None:
    """Verify error events are properly collected."""
    logger = loza.New(loza.Test("error_test"))

    ctx = logger.start_event(loza.Params(event="error_event", message="Something went wrong"))
    logger.enrich(ctx, loza.String("error_code", "E001"))
    logger.finish(ctx, "error")
    payload = logger.emit(ctx)

    # Error should be recorded with proper outcome
    event = json.loads(payload)
    assert event["outcome"] == "error"
    assert event["message"] == "Something went wrong"


def test_partial_event_outcome() -> None:
    """Verify partial outcome is tracked."""
    logger = loza.New(loza.Test("partial_test"))

    ctx = logger.start_event(loza.Params(event="partial_event"))
    logger.finish(ctx, "partial")
    payload = logger.emit(ctx)

    event = json.loads(payload)
    assert event["outcome"] == "partial"


def test_trace_context_preservation() -> None:
    """Verify trace context is preserved through pipeline."""
    logger = loza.New(loza.Test("trace_test"))

    ctx = logger.start_event(loza.Params(event="trace_event"))
    ctx.trace_id = "trace_abc123"
    ctx.span_id = "span_def456"
    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    event = json.loads(payload)
    # Trace context is emitted as canonical top-level fields, not a nested
    # "trace_context" object. Assert the assigned values unconditionally so a
    # dropped context fails the test instead of passing vacuously.
    assert event["trace_id"] == "trace_abc123"
    assert event["span_id"] == "span_def456"


def test_trace_context_preservation_detects_dropped_context() -> None:
    """Regression: lost trace context must be detectable, never a vacuous pass.

    The old assertion was guarded by ``if "trace_context" in event:`` and the key
    was never emitted, so no assertion ran. These canonical fields are absent
    when no context is assigned, which is exactly what the unconditional
    assertions above rely on to detect a drop.
    """
    logger = loza.New(loza.Test("trace_test"))

    ctx = logger.start_event(loza.Params(event="no_trace_event"))
    logger.finish(ctx, "success")
    event = json.loads(logger.emit(ctx))

    assert "trace_id" not in event
    assert "span_id" not in event


def test_canonical_fields_immutable() -> None:
    """Verify canonical fields cannot be modified in pipeline."""
    logger = loza.New(loza.Test("canon_test"))

    ctx = logger.start_event(loza.Params(event="canon_event"))
    original_event_id = ctx.event_id

    # Actively attempt to overwrite canonical fields while the event is in the
    # pipeline. The emitter must keep the values it generated, not these injected
    # ones; merely checking the fields at rest would not verify immutability.
    logger.enrich(
        ctx,
        loza.String("event_id", "forged_event_id"),
        loza.String("service", "forged_service"),
        loza.String("event", "forged_event"),
        loza.String("schema_version", "v999"),
        loza.String("event_version", "v999"),
        loza.String("timestamp", "1970-01-01T00:00:00Z"),
        loza.String("outcome", "forged_outcome"),
    )

    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    event = json.loads(payload)
    # Canonical fields should still match the original, pipeline-controlled values
    assert event["event_id"] == original_event_id
    assert event["event_id"] != "forged_event_id"
    assert event["service"] == "canon_test"
    assert event["event"] == "canon_event"
    assert event["schema_version"] == "v1"
    assert event["event_version"] == "v1"
    assert event["timestamp"] != "1970-01-01T00:00:00Z"
    assert event["outcome"] == "success"
    # Timestamp should exist in emitted event
    assert "timestamp" in event


def test_sampling_in_pipeline() -> None:
    """Verify sampling decision is consistent through pipeline."""
    # Create logger with deterministic sampling
    logger = loza.New(loza.Test("sample_test").with_sampler(loza.SampleAll()))

    for i in range(3):
        ctx = logger.start_event(loza.Params(event=f"sampled_{i}"))
        logger.finish(ctx, "success")
        payload = logger.emit(ctx)
        # With SampleAll, should always emit
        assert payload is not None


def test_enrichment_preserved() -> None:
    """Verify enrichments are preserved through pipeline."""
    logger = loza.New(loza.Test("enrich_test"))

    ctx = logger.start_event(loza.Params(event="enrich_event"))
    logger.enrich(ctx, loza.String("custom_field", "custom_value"))
    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    event = json.loads(payload)
    # Custom fields should be present in attrs
    assert "attrs" in event
    assert event["attrs"]["custom_field"] == "custom_value"


def test_duration_calculated() -> None:
    """Verify duration is calculated through pipeline."""

    logger = loza.New(loza.Test("duration_test"))

    ctx = logger.start_event(loza.Params(event="duration_event"))
    time.sleep(0.01)  # 10ms
    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    event = json.loads(payload)
    # Duration should be present
    assert "duration_ms" in event
    assert event["duration_ms"] > 0


def test_schema_version_set() -> None:
    """Verify schema version is set in emitted events."""
    logger = loza.New(loza.Test("schema_test"))

    ctx = logger.start_event(loza.Params(event="schema_event"))
    logger.finish(ctx, "success")
    payload = logger.emit(ctx)

    event = json.loads(payload)
    # Schema version should be canonical (v1)
    assert event["schema_version"] == loza.LOZA_SPEC_VERSION


def test_schema_version_is_canonical_value() -> None:
    """Regression: emitted events must carry the exact documented canonical value.

    Checking only for key presence lets a wrong or empty schema_version pass.
    Pin the literal canonical value so a regression in the constant is caught too.
    """
    logger = loza.New(loza.Test("schema_test"))

    ctx = logger.start_event(loza.Params(event="schema_event"))
    logger.finish(ctx, "success")
    event = json.loads(logger.emit(ctx))

    assert event["schema_version"] == "v1"


def test_collector_http_interface() -> None:
    """Verify HTTP sink can communicate with collector."""
    # This test verifies the HTTP interface works
    # but doesn't require a running collector for basic validation

    class MockHttpSink:
        def __init__(self, url: str):
            self.url = url
            self.batch = []

        def write(self, payload: str) -> None:
            self.batch.append(payload)

        def flush(self) -> None:
            if self.batch:
                # Simulate HTTP POST (don't actually send)
                pass

        def close(self) -> None:
            self.flush()

    # Create mock sink
    sink = MockHttpSink("http://localhost:4317")
    logger = loza.New(loza.Test("http_test").with_sink(sink))

    ctx = logger.start_event(loza.Params(event="http_event"))
    logger.finish(ctx, "success")
    logger.emit(ctx)

    # Verify sink received event
    assert len(sink.batch) > 0
