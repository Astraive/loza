use loza::{
    extract_http_headers, extract_http_trace_context, format_traceparent, inject_http_headers,
    is_sampled_trace_flags, Config, ContextCarrier, HTTPRequest, MemorySinkStore, Params,
    SamplerConfig, SinkConfig, SpanContext,
};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;

fn load_w3c_fixture() -> Value {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixture_path = manifest_dir.join("../../spec/conformance/w3c_trace_context.json");
    let raw = std::fs::read_to_string(&fixture_path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", fixture_path.display()));
    serde_json::from_str(&raw).expect("valid w3c_trace_context.json")
}

#[test]
fn valid_traceparent_vectors_round_trip() {
    let fixture = load_w3c_fixture();
    let cases = fixture["valid_traceparent"].as_array().expect("array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let header = case["header"].as_str().unwrap();
        let expected = &case["expected"];

        let span = SpanContext::from_traceparent(header)
            .unwrap_or_else(|| panic!("case {name}: expected valid SpanContext"));
        assert_eq!(
            span.traceparent_version.as_deref(),
            expected["version"].as_str(),
            "case {name}: version"
        );
        assert_eq!(
            span.trace_id.as_deref(),
            expected["trace_id"].as_str(),
            "case {name}: trace_id"
        );
        assert_eq!(
            span.span_id.as_deref(),
            expected["span_id"].as_str(),
            "case {name}: span_id"
        );
        assert_eq!(
            span.traceparent_flags.as_deref(),
            expected["trace_flags"].as_str(),
            "case {name}: trace_flags"
        );
        assert_eq!(
            span.is_sampled(),
            expected["sampled"].as_bool(),
            "case {name}: sampled"
        );
        assert_eq!(
            span.traceparent().as_deref(),
            expected["formatted"].as_str(),
            "case {name}: formatted"
        );

        let carrier = ContextCarrier::from_traceparent(header)
            .unwrap_or_else(|| panic!("case {name}: expected valid ContextCarrier"));
        assert_eq!(
            carrier.traceparent().as_deref(),
            expected["formatted"].as_str(),
            "case {name}: carrier formatted"
        );
    }
}

#[test]
fn invalid_traceparent_vectors_are_rejected() {
    let fixture = load_w3c_fixture();
    let cases = fixture["invalid_traceparent"].as_array().expect("array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let header = case["header"].as_str().unwrap();

        assert!(
            SpanContext::from_traceparent(header).is_none(),
            "case {name}: SpanContext should reject {header:?}"
        );
        assert!(
            ContextCarrier::from_traceparent(header).is_none(),
            "case {name}: ContextCarrier should reject {header:?}"
        );
    }

    // Formatter also rejects reserved version and all-zero IDs.
    assert!(format_traceparent(
        "00000000000000000000000000000000",
        "b7ad6b7169203331",
        Some("01"),
        Some("00")
    )
    .is_none());
    assert!(format_traceparent(
        "0af7651916cd43dd8448eb211c80319c",
        "0000000000000000",
        Some("01"),
        Some("00")
    )
    .is_none());
    assert!(format_traceparent(
        "0af7651916cd43dd8448eb211c80319c",
        "b7ad6b7169203331",
        Some("01"),
        Some("ff")
    )
    .is_none());
}

#[test]
fn tracestate_preservation_and_outbound_injection() {
    let fixture = load_w3c_fixture();
    let cases = fixture["tracestate_preservation"]
        .as_array()
        .expect("array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let expected = &case["expected"];
        let mut headers = BTreeMap::new();
        for (k, v) in case["headers"].as_object().unwrap() {
            headers.insert(k.clone(), v.as_str().unwrap().to_string());
        }

        let extracted = extract_http_trace_context(&headers);
        assert_eq!(
            extracted.trace_id.as_deref(),
            expected["trace_id"].as_str(),
            "case {name}: trace_id"
        );
        assert_eq!(
            extracted.span_id.as_deref(),
            expected["span_id"].as_str(),
            "case {name}: span_id"
        );
        assert_eq!(
            extracted.traceparent_flags.as_deref(),
            expected["trace_flags"].as_str(),
            "case {name}: trace_flags"
        );
        assert_eq!(
            extracted.tracestate.as_deref(),
            expected["tracestate"].as_str(),
            "case {name}: tracestate"
        );

        let logger = loza::create_loza(Config::test("rs-w3c-inject"));
        let params = Params::new("outbound.call").inherit_from_carrier(&extracted);
        let event = logger.start_event(params);

        let mut req = HTTPRequest::new("GET", "https://example.test/api");
        inject_http_headers(&mut req, &event);
        assert_eq!(
            req.headers.get("traceparent").map(String::as_str),
            Some(
                format!(
                    "00-{}-{}-{}",
                    expected["trace_id"].as_str().unwrap(),
                    expected["span_id"].as_str().unwrap(),
                    expected["trace_flags"].as_str().unwrap()
                )
                .as_str()
            ),
            "case {name}: injected traceparent"
        );
        assert_eq!(
            req.headers.get("tracestate").map(String::as_str),
            expected["tracestate"].as_str(),
            "case {name}: injected tracestate"
        );
    }
}

#[test]
fn middleware_extraction_vectors_and_legacy_fallback() {
    let fixture = load_w3c_fixture();
    let cases = fixture["middleware_extraction"].as_array().expect("array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let expected = &case["expected"];
        let mut headers = BTreeMap::new();
        for (k, v) in case["headers"].as_object().unwrap() {
            headers.insert(k.clone(), v.as_str().unwrap().to_string());
        }

        let extracted = extract_http_trace_context(&headers);
        let (legacy_trace, _, legacy_req) = extract_http_headers(&headers);
        assert_eq!(legacy_trace, extracted.trace_id);
        assert_eq!(legacy_req, extracted.request_id);

        if let Some(tid) = expected.get("trace_id").and_then(Value::as_str) {
            assert_eq!(
                extracted.trace_id.as_deref(),
                Some(tid),
                "case {name}: trace_id"
            );
        }
        if let Some(parent_span) = expected.get("parent_span_id").and_then(Value::as_str) {
            assert_eq!(
                extracted.span_id.as_deref(),
                Some(parent_span),
                "case {name}: parent_span_id"
            );
        }
        if let Some(flags) = expected.get("trace_flags").and_then(Value::as_str) {
            assert_eq!(
                extracted.traceparent_flags.as_deref(),
                Some(flags),
                "case {name}: trace_flags"
            );
        }
        if let Some(ts) = expected.get("tracestate").and_then(Value::as_str) {
            assert_eq!(
                extracted.tracestate.as_deref(),
                Some(ts),
                "case {name}: tracestate"
            );
        }
        if let Some(req_id) = expected.get("request_id").and_then(Value::as_str) {
            assert_eq!(
                extracted.request_id.as_deref(),
                Some(req_id),
                "case {name}: request_id"
            );
        }
        if expected
            .get("rejects_raw_traceparent")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            assert!(
                extracted.traceparent_flags.is_none(),
                "case {name}: invalid traceparent must not populate trace_flags"
            );
        }
    }
}

#[test]
fn sampled_bit_decisions_and_local_flag_persistence() {
    let fixture = load_w3c_fixture();
    let cases = fixture["sampled_bit_decisions"].as_array().expect("array");
    assert!(!cases.is_empty());

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let inbound = case["inbound_traceparent"].as_str();
        let local_sampler = case["local_sampler"].as_str().unwrap();
        let expected_emitted = case["expected_emitted"].as_bool().unwrap();
        let expected_flags = case["expected_trace_flags"].as_str().unwrap();

        let sink = MemorySinkStore::new();
        let sampler = match local_sampler {
            "sample_all" => SamplerConfig::All,
            "sample_random_0" => SamplerConfig::SampleRandom(0.0),
            other => panic!("unknown local_sampler: {other}"),
        };
        let logger = loza::create_loza(
            Config::test("rs-w3c-sampling")
                .with_sink(SinkConfig::Memory(sink.clone()))
                .with_sampler(sampler),
        );

        let mut params = Params::new("w3c.sampling.test");
        if let Some(raw_tp) = inbound {
            let carrier = ContextCarrier::from_traceparent(raw_tp).expect("valid inbound");
            params = params.inherit_from_carrier(&carrier);
        } else {
            params.trace_id = Some(loza::generate_trace_id());
            params.span_id = Some(loza::generate_span_id());
        }

        let mut ev = logger.start_event(params);
        logger.finish(&mut ev, "success").expect("finish");
        let encoded = logger.emit(&ev).expect("emit");

        assert_eq!(
            ev.effective_trace_flags().as_deref(),
            Some(expected_flags),
            "case {name}: effective_trace_flags"
        );
        assert_eq!(
            is_sampled_trace_flags(expected_flags),
            Some(expected_emitted),
            "case {name}: sampled bit"
        );

        let events = sink.events();
        if expected_emitted {
            assert_eq!(events.len(), 1, "case {name}: expected event emitted");
            let parsed: Value = serde_json::from_str(&encoded).expect("json");
            assert_eq!(
                parsed.get("trace_flags").and_then(Value::as_str),
                Some(expected_flags),
                "case {name}: serialized trace_flags"
            );
            assert!(
                parsed.get("tracestate").is_none(),
                "case {name}: tracestate must not be serialized as top-level field"
            );
        } else {
            assert!(events.is_empty(), "case {name}: expected event dropped");
            assert!(encoded.is_empty(), "case {name}: expected empty payload");
        }

        // Verify outbound injection reflects the local or inherited sampling decision.
        let mut req = HTTPRequest::new("GET", "https://downstream.test/v1");
        inject_http_headers(&mut req, &ev);
        let tp = req
            .headers
            .get("traceparent")
            .expect("injected traceparent");
        assert!(
            tp.ends_with(&format!("-{expected_flags}")),
            "case {name}: expected traceparent ending with -{expected_flags}, got {tp}"
        );
    }
}

#[cfg(feature = "axum")]
#[tokio::test]
async fn axum_middleware_extracts_w3c_and_falls_back_safely() {
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::get;
    use axum::Router;
    use loza::middleware::axum::middleware::axum_impl::LozaLayer;
    use std::future::poll_fn;
    use tower::Service;

    let fixture = load_w3c_fixture();
    let cases = fixture["middleware_extraction"].as_array().expect("array");

    for case in cases {
        let name = case["name"].as_str().unwrap();
        let expected = &case["expected"];

        let sink = MemorySinkStore::new();
        let logger = loza::create_loza(
            Config::test("rs-axum-w3c").with_sink(SinkConfig::Memory(sink.clone())),
        );

        let mut app = Router::new()
            .route("/orders", get(|| async { "ok" }))
            .layer(LozaLayer::new(logger, "rs-axum-w3c"));

        let mut builder = Request::builder().uri("/orders");
        for (k, v) in case["headers"].as_object().unwrap() {
            builder = builder.header(k.as_str(), v.as_str().unwrap());
        }
        let req = builder.body(Body::empty()).unwrap();

        poll_fn(|cx| <Router as Service<Request<Body>>>::poll_ready(&mut app, cx))
            .await
            .unwrap();
        let resp = <Router as Service<Request<Body>>>::call(&mut app, req)
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200, "case {name}: status");

        let events = sink.events();
        assert_eq!(events.len(), 1, "case {name}: emitted one event");
        let parsed: Value = serde_json::from_str(&events[0]).expect("valid json");

        if let Some(tid) = expected.get("trace_id").and_then(Value::as_str) {
            assert_eq!(
                parsed.get("trace_id").and_then(Value::as_str),
                Some(tid),
                "case {name}: trace_id"
            );
        }
        if let Some(parent_span) = expected.get("parent_span_id").and_then(Value::as_str) {
            let child_span = parsed
                .get("span_id")
                .and_then(Value::as_str)
                .expect("span_id");
            assert_eq!(child_span.len(), 16, "case {name}: child span_id length");
            assert_ne!(
                child_span, parent_span,
                "case {name}: child span_id must differ from parent"
            );
        }
        if let Some(flags) = expected.get("trace_flags").and_then(Value::as_str) {
            assert_eq!(
                parsed.get("trace_flags").and_then(Value::as_str),
                Some(flags),
                "case {name}: trace_flags"
            );
        }
        if let Some(req_id) = expected.get("request_id").and_then(Value::as_str) {
            assert_eq!(
                parsed.get("request_id").and_then(Value::as_str),
                Some(req_id),
                "case {name}: request_id"
            );
        }
        assert!(
            parsed.get("tracestate").is_none(),
            "case {name}: tracestate must not be serialized top-level"
        );
    }
}
