use flate2::read::GzDecoder;
use loza::core::client::CollectorHttpClient;
use loza::{Config, New, Params, SinkConfig};
use serde_json::Value;
use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

const ALL_MANIFEST_CATEGORIES: &[&str] = &[
    "valid",
    "loose_only_valid",
    "invalid",
    "strict_only_invalid",
    "invalid_ingest",
    "invalid_collector_response",
    "invalid_limits",
    "emitted_shape",
    "collector_ack_behavior",
    "ingest_envelopes",
    "config_precedence",
    "sdk_equivalence",
    "behavioral_batching",
    "behavioral_retries",
    "behavioral_redaction",
    "behavioral_context_propagation",
    "behavioral_idempotency",
    "behavioral_error_handling",
    "behavioral_config_precedence",
    "behavioral_flush_shutdown",
];

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
}

fn spec_root() -> PathBuf {
    repo_root().join("spec")
}

fn manifest_path() -> PathBuf {
    spec_root().join("conformance").join("manifest.json")
}

fn load_manifest() -> (Value, PathBuf) {
    let path = manifest_path();
    let raw = fs::read_to_string(&path).expect("read manifest.json");
    let value: Value = serde_json::from_str(&raw).expect("parse manifest.json");
    let dir = path.parent().expect("manifest dir").to_path_buf();
    (value, dir)
}

fn fixture_paths(manifest: &Value, manifest_dir: &Path, key: &str) -> Vec<PathBuf> {
    manifest[key]
        .as_array()
        .unwrap_or_else(|| panic!("missing manifest category {key}"))
        .iter()
        .map(|value| manifest_dir.join(value.as_str().expect("fixture path string")))
        .collect()
}

fn load_json(path: &Path) -> Value {
    let raw = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("parse {}: {e}", path.display()))
}

struct SchemaSpec {
    allowed_kinds: BTreeSet<String>,
    allowed_levels: BTreeSet<String>,
    allowed_props: BTreeSet<String>,
}

fn load_schema_spec(manifest_dir: &Path, schema_rel: &str) -> SchemaSpec {
    let base_schema = load_json(
        &spec_root()
            .join("schemas")
            .join("json")
            .join("event.schema.json"),
    );
    let target_schema = load_json(&manifest_dir.join(schema_rel));

    let mut allowed_kinds = BTreeSet::new();
    let mut allowed_levels = BTreeSet::new();
    let mut allowed_props = BTreeSet::new();

    if let Some(props) = base_schema.get("properties").and_then(Value::as_object) {
        for key in props.keys() {
            allowed_props.insert(key.clone());
        }
        if let Some(enums) = props
            .get("kind")
            .and_then(|v| v.get("enum"))
            .and_then(Value::as_array)
        {
            for item in enums {
                if let Some(s) = item.as_str() {
                    allowed_kinds.insert(s.to_string());
                }
            }
        }
        if let Some(enums) = props
            .get("level")
            .and_then(|v| v.get("enum"))
            .and_then(Value::as_array)
        {
            for item in enums {
                if let Some(s) = item.as_str() {
                    allowed_levels.insert(s.to_string());
                }
            }
        }
    }
    if let Some(props) = target_schema.get("properties").and_then(Value::as_object) {
        for key in props.keys() {
            allowed_props.insert(key.clone());
        }
    }

    SchemaSpec {
        allowed_kinds,
        allowed_levels,
        allowed_props,
    }
}

fn is_valid_rfc3339(ts: &str) -> bool {
    time::OffsetDateTime::parse(ts, &time::format_description::well_known::Rfc3339).is_ok()
}

fn validate_event_against_schema(payload: &Value, spec: &SchemaSpec, strict: bool) -> bool {
    let Some(obj) = payload.as_object() else {
        return false;
    };
    if obj.get("schema_version").and_then(Value::as_str) != Some("v1") {
        return false;
    }
    if obj.get("event_version").and_then(Value::as_str) != Some("v1") {
        return false;
    }
    if !obj
        .get("event_id")
        .and_then(Value::as_str)
        .is_some_and(|v| !v.trim().is_empty())
    {
        return false;
    }
    if !obj
        .get("timestamp")
        .and_then(Value::as_str)
        .is_some_and(is_valid_rfc3339)
    {
        return false;
    }
    match obj.get("service") {
        Some(Value::String(s)) if !s.trim().is_empty() => {}
        Some(Value::Object(m))
            if m.get("name")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.trim().is_empty()) => {}
        _ => return false,
    }
    let event_name = obj
        .get("event")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            if strict {
                None
            } else {
                obj.get("event_type")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
            }
        });
    if event_name.is_none() {
        return false;
    }
    if !obj
        .get("kind")
        .and_then(Value::as_str)
        .is_some_and(|k| spec.allowed_kinds.contains(k))
    {
        return false;
    }
    if let Some(level) = obj.get("level") {
        if !level
            .as_str()
            .is_some_and(|l| spec.allowed_levels.contains(l))
        {
            return false;
        }
    }
    if let Some(dur) = obj.get("duration_ms") {
        if !dur.as_f64().is_some_and(|n| n >= 0.0) {
            return false;
        }
    }
    if strict {
        if obj.contains_key("event_type") {
            return false;
        }
        for key in obj.keys() {
            if !spec.allowed_props.contains(key) {
                return false;
            }
        }
    }
    true
}

fn lookup_path<'a>(value: &'a Value, dot_path: &str) -> Option<&'a Value> {
    let mut current = value;
    for segment in dot_path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

fn lookup_attr<'a>(payload: &'a Value, key: &str) -> Option<&'a Value> {
    if let Some(v) = lookup_path(payload, key) {
        return Some(v);
    }
    if let Some(attrs) = payload.get("attrs") {
        if let Some(v) = attrs.get(key) {
            return Some(v);
        }
        if let Some(v) = lookup_path(attrs, key) {
            return Some(v);
        }
    }
    None
}

fn find_headers_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_content_length(headers: &str) -> usize {
    headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                return value.trim().parse::<usize>().ok();
            }
            None
        })
        .unwrap_or(0)
}

fn read_http_request(stream: &mut std::net::TcpStream) -> Vec<u8> {
    let mut raw = Vec::new();
    let mut headers_done = false;
    let mut content_length = 0usize;
    loop {
        let mut chunk = [0u8; 1024];
        let n = stream.read(&mut chunk).unwrap_or(0);
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find_headers_end(&raw) {
            if !headers_done {
                headers_done = true;
                let head = String::from_utf8_lossy(&raw[..pos]);
                content_length = parse_content_length(&head);
            }
            if raw.len() >= pos + 4 + content_length {
                break;
            }
        }
    }
    raw
}

fn decode_http_body(raw: &[u8]) -> Value {
    let pos = find_headers_end(raw).expect("http headers end");
    let head = String::from_utf8_lossy(&raw[..pos]);
    let content_length = parse_content_length(&head);
    let body = &raw[pos + 4..raw.len().min(pos + 4 + content_length)];
    let is_gzip = head
        .lines()
        .any(|line| line.to_ascii_lowercase().contains("content-encoding: gzip"));
    if is_gzip {
        let mut decoder = GzDecoder::new(body);
        let mut decoded = String::new();
        decoder.read_to_string(&mut decoded).expect("gunzip body");
        serde_json::from_str(&decoded).expect("parse gzipped json")
    } else {
        serde_json::from_slice(body).expect("parse json body")
    }
}

fn write_json_response(stream: &mut std::net::TcpStream, status: u16, body: &str) {
    let status_text = match status {
        202 => "202 Accepted",
        207 => "207 Multi-Status",
        429 => "429 Too Many Requests",
        503 => "503 Service Unavailable",
        _ => "400 Bad Request",
    };
    let response = format!(
        "HTTP/1.1 {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    stream
        .write_all(response.as_bytes())
        .expect("write response");
    let _ = stream.flush();
}

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

#[test]
fn manifest_declares_all_19_categories_and_canonical_schemas() {
    let (manifest, manifest_dir) = load_manifest();
    assert_eq!(manifest["product_version"].as_str(), Some("0.4.1"));
    assert!(manifest["strict_schema"]
        .as_str()
        .is_some_and(|s| s.starts_with("../schemas/json/")));
    assert!(manifest["loose_schema"]
        .as_str()
        .is_some_and(|s| s.starts_with("../schemas/json/")));

    for category in ALL_MANIFEST_CATEGORIES {
        let paths = fixture_paths(&manifest, &manifest_dir, category);
        assert!(!paths.is_empty(), "expected fixtures in {category}");
        for path in paths {
            assert!(path.exists(), "missing fixture {}", path.display());
        }
    }
}

#[test]
fn valid_golden_fixtures_match_manifest_schemas() {
    let (manifest, manifest_dir) = load_manifest();
    let loose = load_schema_spec(&manifest_dir, manifest["loose_schema"].as_str().unwrap());
    let strict = load_schema_spec(&manifest_dir, manifest["strict_schema"].as_str().unwrap());

    for path in fixture_paths(&manifest, &manifest_dir, "valid") {
        let payload = load_json(&path);
        assert!(
            validate_event_against_schema(&payload, &loose, false),
            "loose schema failed on {}",
            path.display()
        );
        assert!(
            validate_event_against_schema(&payload, &strict, true),
            "strict schema failed on {}",
            path.display()
        );
    }
}

#[test]
fn invalid_and_alias_fixtures_match_manifest_schemas() {
    let (manifest, manifest_dir) = load_manifest();
    let loose = load_schema_spec(&manifest_dir, manifest["loose_schema"].as_str().unwrap());
    let strict = load_schema_spec(&manifest_dir, manifest["strict_schema"].as_str().unwrap());

    for path in fixture_paths(&manifest, &manifest_dir, "invalid") {
        let payload = load_json(&path);
        assert!(
            !validate_event_against_schema(&payload, &loose, false),
            "expected loose failure on {}",
            path.display()
        );
        assert!(
            !validate_event_against_schema(&payload, &strict, true),
            "expected strict failure on {}",
            path.display()
        );
    }

    for key in ["loose_only_valid", "strict_only_invalid"] {
        for path in fixture_paths(&manifest, &manifest_dir, key) {
            let payload = load_json(&path);
            assert!(
                validate_event_against_schema(&payload, &loose, false),
                "expected loose pass on {}",
                path.display()
            );
            assert!(
                !validate_event_against_schema(&payload, &strict, true),
                "expected strict failure on {}",
                path.display()
            );
        }
    }

    let client = CollectorHttpClient::new("http://collector.example/events");
    for path in fixture_paths(&manifest, &manifest_dir, "invalid_ingest") {
        let payload = load_json(&path);
        assert!(
            client.validate_envelope(&payload).is_err(),
            "expected invalid ingest failure on {}",
            path.display()
        );
    }

    let allowed_collector_statuses = ["accepted", "partial", "rejected", "invalid", "quarantined"];
    for path in fixture_paths(&manifest, &manifest_dir, "invalid_collector_response") {
        let payload = load_json(&path);
        let status = payload["status"].as_str().unwrap_or("");
        assert!(
            !allowed_collector_statuses.contains(&status),
            "expected invalid collector status on {}",
            path.display()
        );
    }

    for path in fixture_paths(&manifest, &manifest_dir, "invalid_limits") {
        let meta = fs::metadata(&path).expect("stat invalid_limits");
        let payload = load_json(&path);
        let msg_len = payload["message"].as_str().map_or(0, str::len);
        assert!(meta.len() > 65536 || msg_len >= 800);
    }
}

#[test]
fn emitted_shape_and_ingest_envelopes_and_sdk_equivalence_fixtures() {
    let (manifest, manifest_dir) = load_manifest();
    let loose = load_schema_spec(&manifest_dir, manifest["loose_schema"].as_str().unwrap());
    let strict = load_schema_spec(&manifest_dir, manifest["strict_schema"].as_str().unwrap());

    for path in fixture_paths(&manifest, &manifest_dir, "emitted_shape") {
        let fixture = load_json(&path);
        let params = &fixture["params"];
        let logger =
            New(Config::test(params["service"].as_str().unwrap()).with_sink(SinkConfig::Noop));
        let mut ctx = logger.start_event(
            Params::new(params["event"].as_str().unwrap())
                .with_kind(params["kind"].as_str().unwrap())
                .with_method(params["method"].as_str().unwrap())
                .with_path(params["path"].as_str().unwrap())
                .with_route(params["route"].as_str().unwrap())
                .with_status_code(params["status_code"].as_u64().unwrap() as u16),
        );
        for (k, v) in fixture["attrs"].as_object().unwrap() {
            logger.set(&mut ctx, k, v.clone());
        }
        logger
            .finish(&mut ctx, fixture["finish"]["outcome"].as_str().unwrap())
            .expect("finish");
        let encoded = logger.emit(&ctx).expect("emit");
        let payload: Value = serde_json::from_str(&encoded).expect("decode emitted");
        assert!(validate_event_against_schema(&payload, &strict, true));
        for field in fixture["expected"]["present"].as_array().unwrap() {
            assert!(lookup_path(&payload, field.as_str().unwrap()).is_some());
        }
        for (field, want) in fixture["expected"]["equals"].as_object().unwrap() {
            assert_eq!(lookup_path(&payload, field), Some(want));
        }
    }

    for path in fixture_paths(&manifest, &manifest_dir, "ingest_envelopes") {
        let fixture = load_json(&path);
        match fixture["mode"].as_str().unwrap_or("") {
            "wrapped_batch" => {
                let mut client = CollectorHttpClient::new("http://collector.example/events");
                client.service = Some("checkout".to_string());
                let encoded: Vec<String> = fixture["input_events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| serde_json::to_string(v).unwrap())
                    .collect();
                let env = client.envelope(&encoded);
                client.validate_envelope(&env).expect("valid envelope");
                assert_eq!(env["api_version"], fixture["expected"]["api_version"]);
                assert_eq!(
                    env["source"]["service"],
                    fixture["expected"]["source.service"]
                );
                assert_eq!(
                    env["events"].as_array().unwrap().len(),
                    fixture["expected"]["events_count"].as_u64().unwrap() as usize
                );
            }
            "single_event" => {
                assert!(validate_event_against_schema(
                    &fixture["body"],
                    &loose,
                    false
                ));
            }
            "ndjson" => {
                for line in fixture["body_lines"].as_array().unwrap() {
                    let ev: Value = serde_json::from_str(line.as_str().unwrap()).unwrap();
                    assert!(validate_event_against_schema(&ev, &loose, false));
                }
            }
            other => panic!("unexpected ingest mode {other}"),
        }
    }

    for path in fixture_paths(&manifest, &manifest_dir, "sdk_equivalence") {
        let fixture = load_json(&path);
        let logger =
            New(Config::test(fixture["service"].as_str().unwrap()).with_sink(SinkConfig::Noop));
        let mut params = Params::new(fixture["event"].as_str().unwrap())
            .with_kind(fixture["kind"].as_str().unwrap());
        params.level = fixture["level"].as_str().unwrap().to_string();
        let mut ctx = logger.start_event(params);
        if let Some(attrs) = fixture["attrs"].as_object() {
            for (k, v) in attrs {
                logger.set(&mut ctx, k, v.clone());
            }
        }
        logger
            .finish(&mut ctx, fixture["outcome"].as_str().unwrap())
            .expect("finish");
        let encoded = logger.emit(&ctx).expect("emit");
        let emitted: Value = serde_json::from_str(&encoded).expect("decode emitted");
        assert!(validate_event_against_schema(&emitted, &strict, true));
        for field in [
            "schema_version",
            "event_version",
            "service",
            "event",
            "kind",
            "level",
            "outcome",
        ] {
            assert_eq!(
                emitted[field], fixture[field],
                "sdk_equivalence mismatch on {field}"
            );
        }
    }
}

#[test]
fn collector_ack_behavior_manifest_fixtures() {
    let (manifest, manifest_dir) = load_manifest();
    for path in fixture_paths(&manifest, &manifest_dir, "collector_ack_behavior") {
        let fixture = load_json(&path);
        if fixture.get("response").is_none() {
            assert!(fixture.get("status").and_then(Value::as_str).is_some());
            continue;
        }
        let status = fixture["http_status"].as_u64().unwrap() as u16;
        let body = serde_json::to_string(&fixture["response"]).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let addr = listener.local_addr().unwrap();

        let handle = thread::spawn(move || {
            let started = Instant::now();
            let mut accepted = 0usize;
            while accepted < 4 && started.elapsed() < Duration::from_secs(5) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        accepted += 1;
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(5)))
                            .unwrap();
                        let _ = read_http_request(&mut stream);
                        write_json_response(&mut stream, status, &body);
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        if status != 429
                            && accepted > 0
                            && started.elapsed() > Duration::from_millis(200)
                        {
                            break;
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(err) => panic!("accept: {err}"),
                }
            }
        });

        let endpoint = format!("http://{addr}/events");
        let logger = New(Config::test("checkout").with_sink(loza::HttpBatchSink(&endpoint)));
        let mut ctx = logger.start_event(Params::new("payment.completed").with_kind("event"));
        logger.finish(&mut ctx, "success").expect("finish");
        let result = logger.emit(&ctx);
        handle.join().expect("server thread");

        match fixture["expected"]["outcome"].as_str().unwrap() {
            "success" => assert!(
                result.is_ok(),
                "expected success for {}: {:?}",
                path.display(),
                result
            ),
            "failure" => {
                let err = result.expect_err("expected failure");
                if let Some(snippet) = fixture["expected"]["message_contains"].as_str() {
                    assert!(
                        err.to_string()
                            .to_lowercase()
                            .contains(&snippet.to_lowercase()),
                        "expected {snippet} in {err}"
                    );
                }
            }
            other => panic!("unexpected outcome {other}"),
        }
    }
}

#[test]
fn behavioral_batching_and_retries_fixtures() {
    let (manifest, manifest_dir) = load_manifest();

    // behavioral_batching
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_batching") {
        let fixture = load_json(&path);
        let service = fixture["config"]["service"].as_str().unwrap();
        let events = fixture["events"].as_array().unwrap();
        let expected_count = fixture["expected"]["events_count"].as_u64().unwrap() as usize;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
        let captured_clone = Arc::clone(&captured);
        let expected_requests = expected_count;

        let handle = thread::spawn(move || {
            for _ in 0..expected_requests {
                let (mut stream, _) = listener.accept().expect("accept");
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let raw = read_http_request(&mut stream);
                let decoded = decode_http_body(&raw);
                captured_clone.lock().unwrap().push(decoded);
                write_json_response(
                    &mut stream,
                    202,
                    r#"{"status":"accepted","accepted":1,"rejected":0}"#,
                );
            }
        });

        let endpoint = format!("http://{addr}/events");
        let logger = New(Config::test(service).with_sink(loza::HttpBatchSink(&endpoint)));
        for item in events {
            let p = &item["params"];
            let mut ctx = logger.start_event(
                Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
            );
            if let Some(attrs) = item["attrs"].as_object() {
                for (k, v) in attrs {
                    logger.set(&mut ctx, k, v.clone());
                }
            }
            logger
                .finish(&mut ctx, item["finish"]["outcome"].as_str().unwrap())
                .expect("finish");
            logger.emit(&ctx).expect("emit");
        }
        handle.join().expect("batch server thread");

        let envs = captured.lock().unwrap();
        let mut names = Vec::new();
        for env in envs.iter() {
            assert_eq!(env["api_version"], fixture["expected"]["api_version"]);
            assert_eq!(
                env["source"]["service"],
                fixture["expected"]["source_service"]
            );
            for ev in env["events"].as_array().unwrap() {
                names.push(ev["event"].as_str().unwrap().to_string());
            }
        }
        assert_eq!(names.len(), expected_count);
        let want_names: Vec<String> = fixture["expected"]["event_names"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(names, want_names);
    }

    // behavioral_retries
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_retries") {
        let fixture = load_json(&path);
        let service = fixture["config"]["service"].as_str().unwrap();
        let responses: Vec<(u16, String)> = fixture["transport"]["responses"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["http_status"].as_u64().unwrap() as u16,
                    serde_json::to_string(&r["body"]).unwrap(),
                )
            })
            .collect();
        let expected_attempts = fixture["expected"]["attempts"].as_u64().unwrap() as usize;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().unwrap();
        let attempts = Arc::new(Mutex::new(0usize));
        let attempts_clone = Arc::clone(&attempts);

        let handle = thread::spawn(move || {
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().expect("accept");
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let _ = read_http_request(&mut stream);
                *attempts_clone.lock().unwrap() += 1;
                write_json_response(&mut stream, status, &body);
            }
        });

        let endpoint = format!("http://{addr}/events");
        let logger = New(Config::test(service).with_sink(loza::HttpBatchSink(&endpoint)));
        let p = &fixture["params"];
        let mut ctx = logger.start_event(
            Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
        );
        if let Some(attrs) = fixture["attrs"].as_object() {
            for (k, v) in attrs {
                logger.set(&mut ctx, k, v.clone());
            }
        }
        logger
            .finish(&mut ctx, fixture["finish"]["outcome"].as_str().unwrap())
            .expect("finish");
        logger.emit(&ctx).expect("retry emit should succeed");
        handle.join().expect("retry server thread");

        assert_eq!(*attempts.lock().unwrap(), expected_attempts);
    }
}

#[test]
fn behavioral_redaction_context_idempotency_error_config_flush_fixtures() {
    let (manifest, manifest_dir) = load_manifest();
    let strict = load_schema_spec(&manifest_dir, manifest["strict_schema"].as_str().unwrap());

    // behavioral_redaction
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_redaction") {
        let fixture = load_json(&path);
        let service = fixture["config"]["service"].as_str().unwrap();
        let logger = New(Config::test(service)
            .with_sink(SinkConfig::Noop)
            .with_redactor(loza::default_redactor()));
        let p = &fixture["params"];
        let mut ctx = logger.start_event(
            Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
        );
        for (k, v) in fixture["attrs"].as_object().unwrap() {
            logger.set(&mut ctx, k, v.clone());
        }
        logger
            .finish(&mut ctx, fixture["finish"]["outcome"].as_str().unwrap())
            .expect("finish");
        let encoded = logger.emit(&ctx).expect("emit");
        let payload: Value = serde_json::from_str(&encoded).expect("decode");
        for secret in fixture["expected"]["not_contains"].as_array().unwrap() {
            assert!(!encoded.contains(secret.as_str().unwrap()));
        }
        let redacted_value = fixture["expected"]["redacted_value"].as_str().unwrap();
        for key in fixture["expected"]["redacted_keys"].as_array().unwrap() {
            assert_eq!(
                lookup_attr(&payload, key.as_str().unwrap()).and_then(Value::as_str),
                Some(redacted_value)
            );
        }
        for (key, want) in fixture["expected"]["preserved"].as_object().unwrap() {
            assert_eq!(lookup_attr(&payload, key), Some(want));
        }
    }

    // behavioral_context_propagation
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_context_propagation") {
        let fixture = load_json(&path);
        let p = &fixture["params"];
        let logger = New(Config::test(p["service"].as_str().unwrap()).with_sink(SinkConfig::Noop));
        let mut params = Params::new(p["event"].as_str().unwrap())
            .with_kind(p["kind"].as_str().unwrap())
            .with_method(p["method"].as_str().unwrap())
            .with_path(p["path"].as_str().unwrap());
        params.trace_id = Some(p["trace_id"].as_str().unwrap().to_string());
        params.span_id = Some(p["span_id"].as_str().unwrap().to_string());
        params.request_id = Some(p["request_id"].as_str().unwrap().to_string());
        let mut ctx = logger.start_event(params);
        if let Some(attrs) = fixture["attrs"].as_object() {
            for (k, v) in attrs {
                logger.set(&mut ctx, k, v.clone());
            }
        }
        logger
            .finish(&mut ctx, fixture["finish"]["outcome"].as_str().unwrap())
            .expect("finish");
        let encoded = logger.emit(&ctx).expect("emit");
        let payload: Value = serde_json::from_str(&encoded).expect("decode");
        for field in fixture["expected"]["present"].as_array().unwrap() {
            assert!(lookup_path(&payload, field.as_str().unwrap()).is_some());
        }
        for (key, want) in fixture["expected"]["equals"].as_object().unwrap() {
            assert_eq!(lookup_attr(&payload, key), Some(want));
        }
    }

    // behavioral_idempotency
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_idempotency") {
        let fixture = load_json(&path);
        let store = loza::MemorySinkStore::default();
        let p = &fixture["params"];
        let logger = New(Config::test(p["service"].as_str().unwrap())
            .with_sink(SinkConfig::Memory(store.clone())));
        let mut ctx = logger.start_event(
            Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
        );
        if let Some(attrs) = fixture["attrs"].as_object() {
            for (k, v) in attrs {
                logger.set(&mut ctx, k, v.clone());
            }
        }
        logger
            .finish(&mut ctx, fixture["finish"]["outcome"].as_str().unwrap())
            .expect("first finish");
        let _ = logger.finish(
            &mut ctx,
            fixture["duplicate_finish"]["outcome"].as_str().unwrap(),
        );
        logger.emit(&ctx).expect("first emit");
        if fixture["duplicate_emit"].as_bool().unwrap_or(false) {
            let _ = logger.emit(&ctx);
        }
        let events: Vec<Value> = store
            .events()
            .iter()
            .map(|raw| serde_json::from_str(raw).expect("decode emitted"))
            .collect();
        assert_eq!(
            events.len(),
            fixture["expected"]["emitted_count"].as_u64().unwrap() as usize
        );
        for (key, want) in fixture["expected"]["equals"].as_object().unwrap() {
            assert_eq!(lookup_attr(&events[0], key), Some(want));
        }
    }

    // behavioral_error_handling
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_error_handling") {
        let fixture = load_json(&path);
        let p = &fixture["params"];
        let logger = New(Config::test(p["service"].as_str().unwrap()).with_sink(SinkConfig::Noop));
        let mut ctx = logger.start_event(
            Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
        );
        if let Some(attrs) = fixture["attrs"].as_object() {
            for (k, v) in attrs {
                logger.set(&mut ctx, k, v.clone());
            }
        }
        let finish = &fixture["finish"];
        let err_msg = finish["error_message"].as_str().unwrap();
        if finish.get("error_code").is_some()
            || finish.get("error_retriable").is_some()
            || finish.get("error_cause").is_some()
            || finish.get("error_stack_repeat").is_some()
        {
            let mut info = loza::core::error::ErrorInfo::new(
                finish
                    .get("error_type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("error"),
                err_msg,
            );
            if let Some(code) = finish.get("error_code").and_then(|v| v.as_str()) {
                info = info.with_code(code);
            }
            if let Some(retriable) = finish.get("error_retriable").and_then(|v| v.as_bool()) {
                info = info.with_retriable(retriable);
            }
            if let Some(cause) = finish.get("error_cause").and_then(|v| v.as_str()) {
                info = info.with_cause(cause);
            }
            if let Some(repeat) = finish.get("error_stack_repeat").and_then(|v| v.as_u64()) {
                let unit = finish
                    .get("error_stack_unit")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("frame\n");
                info = info.with_stack(unit.repeat(repeat as usize));
            }
            logger
                .finish_error(&mut ctx, info)
                .expect("finish_error");
        } else {
            logger
                .finish_error(&mut ctx, err_msg)
                .expect("finish_error");
        }
        let encoded = logger.emit(&ctx).expect("emit");
        let payload: Value = serde_json::from_str(&encoded).expect("decode");
        assert!(validate_event_against_schema(&payload, &strict, true));
        for field in fixture["expected"]["present"].as_array().unwrap() {
            assert!(lookup_path(&payload, field.as_str().unwrap()).is_some());
        }
        for (key, want) in fixture["expected"]["equals"].as_object().unwrap() {
            assert_eq!(lookup_attr(&payload, key), Some(want));
        }
        if let Some(absent) = fixture["expected"].get("absent").and_then(|v| v.as_array()) {
            for field in absent {
                assert!(lookup_path(&payload, field.as_str().unwrap()).is_none());
            }
        }
        let max_stack = fixture["expected"]
            .get("max_stack_bytes")
            .or_else(|| fixture["expected"].get("max_stack_length"))
            .and_then(|v| v.as_u64());
        if let Some(max_stack) = max_stack {
            let stack = payload["error"]["stack"].as_str().expect("error.stack");
            assert!(!stack.is_empty() && stack.len() <= max_stack as usize);
        }
        assert!(encoded.contains(
            fixture["expected"]["error_message_contains"]
                .as_str()
                .unwrap()
        ));
    }

    // behavioral_config_precedence
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_config_precedence") {
        let _guard = env_lock();
        let fixture = load_json(&path);
        let mut prev: Vec<(String, Option<String>)> = Vec::new();
        for (k, v) in fixture["env"].as_object().unwrap() {
            prev.push((k.clone(), std::env::var(k).ok()));
            std::env::set_var(k, v.as_str().unwrap());
        }
        let cfg = Config::test(fixture["config"]["service"].as_str().unwrap())
            .with_environment(fixture["config"]["environment"].as_str().unwrap())
            .with_sink(SinkConfig::Noop);
        let logger = New(cfg);
        let p = &fixture["params"];
        let mut ctx = logger.start_event(
            Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
        );
        if let Some(attrs) = fixture["attrs"].as_object() {
            for (k, v) in attrs {
                logger.set(&mut ctx, k, v.clone());
            }
        }
        logger
            .finish(&mut ctx, fixture["finish"]["outcome"].as_str().unwrap())
            .expect("finish");
        let encoded = logger.emit(&ctx).expect("emit");
        for (k, old) in prev {
            match old {
                Some(v) => std::env::set_var(&k, v),
                None => std::env::remove_var(&k),
            }
        }
        let payload: Value = serde_json::from_str(&encoded).expect("decode");
        for (key, want) in fixture["expected"]["equals"].as_object().unwrap() {
            assert_eq!(lookup_attr(&payload, key), Some(want));
        }
    }

    // behavioral_flush_shutdown
    for path in fixture_paths(&manifest, &manifest_dir, "behavioral_flush_shutdown") {
        let fixture = load_json(&path);
        let store = loza::MemorySinkStore::default();
        let service = fixture["config"]["service"].as_str().unwrap();
        let logger = New(Config::test(service).with_sink(SinkConfig::Memory(store.clone())));
        for item in fixture["events"].as_array().unwrap() {
            let p = &item["params"];
            let mut ctx = logger.start_event(
                Params::new(p["event"].as_str().unwrap()).with_kind(p["kind"].as_str().unwrap()),
            );
            if let Some(attrs) = item["attrs"].as_object() {
                for (k, v) in attrs {
                    logger.set(&mut ctx, k, v.clone());
                }
            }
            logger
                .finish(&mut ctx, item["finish"]["outcome"].as_str().unwrap())
                .expect("finish");
            logger.emit(&ctx).expect("emit");
        }
        for action in fixture["actions"].as_array().unwrap() {
            match action.as_str().unwrap() {
                "flush" => logger.flush().expect("flush"),
                "shutdown" => logger.shutdown().expect("shutdown"),
                other => panic!("unexpected action {other}"),
            }
        }
        let events: Vec<Value> = store
            .events()
            .iter()
            .map(|raw| serde_json::from_str(raw).expect("decode emitted"))
            .collect();
        assert_eq!(
            events.len(),
            fixture["expected"]["emitted_count"].as_u64().unwrap() as usize
        );
        let got_names: Vec<String> = events
            .iter()
            .map(|e| e["event"].as_str().unwrap().to_string())
            .collect();
        let want_names: Vec<String> = fixture["expected"]["event_names"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(got_names, want_names);
    }
}
