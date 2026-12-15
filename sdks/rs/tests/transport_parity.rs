use flate2::read::GzDecoder;
use loza::sinks::httpbatch::HttpBatchSink;
use loza::{AsyncConfig, BackpressurePolicy, Config, New, Params, SinkConfig};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

fn read_http_request(stream: &mut TcpStream) -> (String, Vec<u8>) {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let mut header_end = None;
    let mut content_length = 0usize;
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                if header_end.is_none() {
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&raw[..pos]);
                        for line in headers.lines() {
                            let lower = line.to_ascii_lowercase();
                            if let Some(val) = lower.strip_prefix("content-length:") {
                                content_length = val.trim().parse::<usize>().unwrap_or(0);
                            }
                        }
                    }
                }
                if let Some(end) = header_end {
                    if raw.len() >= end + content_length {
                        break;
                    }
                }
            }
            Err(_) => break,
        }
    }
    let end = header_end.unwrap_or(raw.len());
    let headers = String::from_utf8_lossy(&raw[..end]).to_string();
    let body = raw[end..].to_vec();
    (headers, body)
}

fn write_response(stream: &mut TcpStream, status: u16, reason: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

fn sample_event(name: &str) -> String {
    serde_json::json!({
        "schema_version": "v1",
        "event_version": "v1",
        "event_id": format!("evt-{name}"),
        "timestamp": "2026-01-01T00:00:00Z",
        "service": "checkout",
        "event": name,
        "kind": "event",
    })
    .to_string()
}

#[test]
fn httpbatch_sink_buffers_and_flushes_by_size_and_timer() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let batches: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let batches_srv = Arc::clone(&batches);

    let server = thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().expect("accept");
            let (headers, body) = read_http_request(&mut stream);
            let decoded = if headers
                .to_ascii_lowercase()
                .contains("content-encoding: gzip")
            {
                let mut dec = GzDecoder::new(&body[..]);
                let mut out = Vec::new();
                dec.read_to_end(&mut out).expect("gunzip");
                out
            } else {
                body
            };
            let v: Value = serde_json::from_slice(&decoded).expect("json");
            let names = v["events"]
                .as_array()
                .expect("events")
                .iter()
                .map(|e| e["event"].as_str().unwrap_or_default().to_string())
                .collect::<Vec<_>>();
            batches_srv.lock().unwrap().push(names);
            write_response(
                &mut stream,
                200,
                "OK",
                r#"{"request_id":"ok","status":"accepted","accepted":1}"#,
            );
        }
    });

    let endpoint = format!("http://{addr}/v1/events");
    let sink = HttpBatchSink::new(endpoint)
        .with_batch_size(3)
        .with_flush_interval_ms(80);
    sink.write(&sample_event("e1")).expect("write e1");
    sink.write(&sample_event("e2")).expect("write e2");
    assert_eq!(batches.lock().unwrap().len(), 0);

    // 3rd event triggers immediate batch_size flush
    sink.write(&sample_event("e3")).expect("write e3");
    assert_eq!(batches.lock().unwrap().len(), 1);
    assert_eq!(batches.lock().unwrap()[0], vec!["e1", "e2", "e3"]);

    // 4th event flushes automatically via flush_interval_ms timer
    sink.write(&sample_event("e4")).expect("write e4");
    let started = Instant::now();
    while batches.lock().unwrap().len() < 2 && started.elapsed() < Duration::from_secs(2) {
        thread::sleep(Duration::from_millis(15));
    }
    sink.close().expect("close");
    server.join().expect("server");

    let recorded = batches.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[1], vec!["e4"]);
}

#[test]
fn httpbatch_sink_executes_four_total_attempts_for_max_retries_three() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let addr = listener.local_addr().expect("addr");
    let attempts = Arc::new(Mutex::new(0usize));
    let attempts_srv = Arc::clone(&attempts);

    let server = thread::spawn(move || {
        let started = Instant::now();
        while *attempts_srv.lock().unwrap() < 4 && started.elapsed() < Duration::from_secs(5) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    stream.set_nonblocking(false).expect("blocking");
                    let _ = read_http_request(&mut stream);
                    *attempts_srv.lock().unwrap() += 1;
                    write_response(
                        &mut stream,
                        429,
                        "Too Many Requests",
                        r#"{"request_id":"r","status":"rejected","error":"rate_limited","retry_after_ms":10}"#,
                    );
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("accept: {e}"),
            }
        }
    });

    let endpoint = format!("http://{addr}/v1/events");
    let sink = HttpBatchSink::new(endpoint)
        .with_batch_size(1)
        .with_max_retries(3);
    let err = sink
        .write(&sample_event("retry4"))
        .expect_err("must fail after 4 attempts");
    assert!(err.to_string().contains("429"));
    server.join().expect("server");
    assert_eq!(*attempts.lock().unwrap(), 4);
}

#[test]
fn async_runtime_enforces_batch_size_flush_interval_and_drop_newest_without_blocking() {
    // 1. Verify batch_size and flush_interval_ms with a fast collector
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let batches: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
    let batches_srv = Arc::clone(&batches);

    let server = thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().expect("accept");
            let (headers, body) = read_http_request(&mut stream);
            let decoded = if headers
                .to_ascii_lowercase()
                .contains("content-encoding: gzip")
            {
                let mut dec = GzDecoder::new(&body[..]);
                let mut out = Vec::new();
                dec.read_to_end(&mut out).expect("gunzip");
                out
            } else {
                body
            };
            let v: Value = serde_json::from_slice(&decoded).expect("json");
            batches_srv
                .lock()
                .unwrap()
                .push(v["events"].as_array().expect("events").len());
            write_response(
                &mut stream,
                200,
                "OK",
                r#"{"request_id":"ok","status":"accepted","accepted":2}"#,
            );
        }
    });

    let mut cfg = Config::test("checkout").with_sink(SinkConfig::HttpBatch {
        endpoint: format!("http://{addr}/v1/events"),
        api_key: None,
        basic_username: None,
        basic_password: None,
        insecure: false,
        timeout_ms: 2_000,
        max_batch_bytes: 256 * 1024,
        max_retries: 1,
        enable_compression: true,
        ndjson: false,
        headers: std::collections::BTreeMap::new(),
    });
    cfg.async_config = AsyncConfig {
        enabled: true,
        queue_size: 16,
        workers: 1,
        max_batch_bytes: 256 * 1024,
        batch_size: 2,
        flush_interval_ms: 80,
        max_retries: 1,
        backpressure: BackpressurePolicy::DropNewest,
    };
    let logger = New(cfg);

    // Emit 2 events -> should flush immediately as batch of 2
    for name in ["a1", "a2"] {
        let mut ctx = logger.start_event(Params::new(name).with_kind("event"));
        logger.finish(&mut ctx, "success").expect("finish");
        logger.emit(&ctx).expect("emit");
    }
    // Emit 1 more event -> should flush automatically via flush_interval_ms timer
    let mut ctx3 = logger.start_event(Params::new("a3").with_kind("event"));
    logger.finish(&mut ctx3, "success").expect("finish");
    logger.emit(&ctx3).expect("emit");

    let started = Instant::now();
    while batches.lock().unwrap().len() < 2 && started.elapsed() < Duration::from_secs(2) {
        thread::sleep(Duration::from_millis(15));
    }
    logger.shutdown().expect("shutdown");
    server.join().expect("server");
    assert_eq!(*batches.lock().unwrap(), vec![2, 1]);

    // 2. Verify DropNewest with tiny queue_size does not block caller when sink is slow
    let slow_listener = TcpListener::bind("127.0.0.1:0").expect("bind slow");
    let slow_addr = slow_listener.local_addr().expect("slow addr");
    let slow_server = thread::spawn(move || {
        if let Ok((mut stream, _)) = slow_listener.accept() {
            let _ = read_http_request(&mut stream);
            thread::sleep(Duration::from_millis(300));
            write_response(
                &mut stream,
                200,
                "OK",
                r#"{"request_id":"slow","status":"accepted","accepted":1}"#,
            );
        }
    });

    let mut drop_cfg = Config::test("checkout").with_sink(SinkConfig::HttpBatch {
        endpoint: format!("http://{slow_addr}/v1/events"),
        api_key: None,
        basic_username: None,
        basic_password: None,
        insecure: false,
        timeout_ms: 2_000,
        max_batch_bytes: 256 * 1024,
        max_retries: 0,
        enable_compression: false,
        ndjson: false,
        headers: std::collections::BTreeMap::new(),
    });
    drop_cfg.async_config = AsyncConfig {
        enabled: true,
        queue_size: 1,
        workers: 1,
        max_batch_bytes: 256 * 1024,
        batch_size: 1,
        flush_interval_ms: 5000,
        max_retries: 0,
        backpressure: BackpressurePolicy::DropNewest,
    };
    let drop_logger = New(drop_cfg);
    let emit_started = Instant::now();
    for i in 0..20 {
        let mut ctx = drop_logger.start_event(Params::new(format!("burst.{i}")).with_kind("event"));
        drop_logger.finish(&mut ctx, "success").expect("finish");
        let _ = drop_logger.emit(&ctx);
    }
    let emit_elapsed = emit_started.elapsed();
    assert!(
        emit_elapsed < Duration::from_millis(150),
        "DropNewest should not block callers when queue is full (took {emit_elapsed:?})"
    );
    let _ = drop_logger.shutdown();
    let _ = slow_server.join();
}
