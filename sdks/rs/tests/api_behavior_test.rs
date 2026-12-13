use loza::core::SpanContext;
use loza::{
    AnySampler, CollectorSink, Config, ContextCarrier, EventContext, HashString, MarkSensitive,
    New, NotSampler, Params, SampleErrors, SampleRandom, SensitiveString, SinkConfig, StartEvent,
    TryNew,
};

#[test]
fn disabled_config_has_no_emitting_sinks() {
    let cfg = Config::disabled();

    assert!(
        !cfg.sinks
            .iter()
            .any(|s| matches!(s, SinkConfig::Stdout | SinkConfig::Stderr)),
        "a disabled config must not write events to stdout/stderr, got {:?}",
        cfg.sinks
    );
    assert!(
        cfg.sinks.iter().all(|s| matches!(s, SinkConfig::Noop)),
        "a disabled config should only install no-op sinks, got {:?}",
        cfg.sinks
    );

    // The logger built from a disabled config must not expose any terminal sink.
    let logger = New(Config::disabled());
    let names = logger.sink_names();
    assert!(
        !names.iter().any(|n| n == "Stdout" || n == "Stderr"),
        "a disabled logger must not emit to terminal sinks, got {names:?}"
    );
}

#[test]
fn collector_sink_matches_local_collector_default() {
    match CollectorSink() {
        SinkConfig::HttpBatch { endpoint, .. } => {
            assert_eq!(endpoint, "http://127.0.0.1:9308/events");
        }
        other => panic!("expected HTTP batch sink, got {other:?}"),
    }
}

#[test]
fn start_event_inherits_parent_ids() {
    let mut parent = EventContext::new("checkout", Params::new("parent"));
    parent.trace_id = Some("trace_123".to_string());
    parent.span_id = Some("span_123".to_string());

    let child = StartEvent(Some(&parent), Params::new("child"));
    assert_eq!(child.request_id, parent.request_id);
    assert_eq!(child.trace_id.as_deref(), Some("trace_123"));
    assert_eq!(child.span_id.as_deref(), Some("span_123"));
    assert_eq!(child.service, "checkout");
}

#[test]
fn start_event_inherits_context_carrier_ids() {
    let carrier = ContextCarrier::new()
        .with_request_id("req_123")
        .with_trace_id("0af7651916cd43dd8448eb211c80319c")
        .with_span_id("b7ad6b7169203331");

    let ctx = StartEvent(Some(&carrier), Params::new("child"));
    assert_eq!(ctx.request_id, "req_123");
    assert_eq!(
        ctx.trace_id.as_deref(),
        Some("0af7651916cd43dd8448eb211c80319c")
    );
    assert_eq!(ctx.span_id.as_deref(), Some("b7ad6b7169203331"));
}

#[test]
fn context_carrier_parses_traceparent() {
    let carrier =
        ContextCarrier::from_traceparent("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
            .expect("traceparent should parse");
    assert_eq!(
        carrier.trace_id.as_deref(),
        Some("0af7651916cd43dd8448eb211c80319c")
    );
    assert_eq!(carrier.span_id.as_deref(), Some("b7ad6b7169203331"));
}

#[test]
fn context_carrier_rejects_spec_invalid_traceparents() {
    // W3C Trace Context reserves version `ff` and forbids all-zero ids.
    for invalid in [
        "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "FF-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "00-00000000000000000000000000000000-b7ad6b7169203331-01",
        "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
        "00-00000000000000000000000000000000-0000000000000000-01",
    ] {
        assert!(
            ContextCarrier::from_traceparent(invalid).is_none(),
            "spec-invalid traceparent was accepted: {invalid}"
        );
    }

    // A non-reserved future version and uppercase hex remain valid.
    assert!(ContextCarrier::from_traceparent(
        "01-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-01"
    )
    .is_some());
}

#[test]
fn span_context_rejects_spec_invalid_traceparents() {
    for invalid in [
        "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "FF-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "00-00000000000000000000000000000000-b7ad6b7169203331-01",
        "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
        "00-00000000000000000000000000000000-0000000000000000-01",
    ] {
        assert!(
            SpanContext::from_traceparent(invalid).is_none(),
            "spec-invalid traceparent was accepted: {invalid}"
        );
    }

    assert!(SpanContext::from_traceparent(
        "01-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-01"
    )
    .is_some());
}

#[test]
fn sensitive_helpers_mark_attributes() {
    assert!(SensitiveString("user.email", "a@example.com").sensitive);
    assert!(HashString("user.email", "a@example.com").hash_value);
    assert!(MarkSensitive(loza::String("token", "secret")).sensitive);
}

#[test]
fn sampler_combinators_are_real() {
    let allow_logger =
        New(Config::test("checkout")
            .with_sampler(AnySampler(&[loza::SampleNone(), SampleErrors()])));
    let deny_logger = New(Config::test("checkout").with_sampler(NotSampler(SampleErrors())));
    let random_deny =
        New(Config::test("checkout")
            .with_sampler(AnySampler(&[loza::SampleNone(), SampleRandom(0.0)])));

    let mut allow_ctx = EventContext::new("checkout", Params::new("request"));
    let _ = allow_ctx.finish_error("boom");
    assert!(!allow_logger.emit(&allow_ctx).unwrap().is_empty());

    let mut deny_ctx = EventContext::new("checkout", Params::new("request"));
    let _ = deny_ctx.finish_error("boom");
    assert!(deny_logger.emit(&deny_ctx).unwrap().is_empty());

    let mut random_ctx = EventContext::new("checkout", Params::new("request"));
    let _ = random_ctx.finish_error("boom");
    assert!(random_deny.emit(&random_ctx).unwrap().is_empty());
}

#[test]
fn try_new_rejects_invalid_config() {
    let cfg = Config::test("").with_environment("test");
    let err = TryNew(cfg).expect_err("strict config without service should fail");
    assert!(matches!(err, loza::LozaError::Validation(_)));
}

#[test]
fn oversized_events_return_validation_error() {
    let mut cfg = Config::test("checkout");
    cfg.security.drop_oversized_events = false;
    let logger = TryNew(cfg).expect("valid config");
    let mut ctx = logger.start_event(Params::new("oversized"));
    let chunk = "x".repeat(4_000);
    for i in 0..25 {
        logger.set(&mut ctx, format!("payload_{i}"), chunk.clone());
    }
    logger
        .finish(&mut ctx, "success")
        .expect("finish should work");
    let err = logger.emit(&ctx).expect_err("oversized event should fail");
    assert!(matches!(err, loza::LozaError::Validation(_)));
}
