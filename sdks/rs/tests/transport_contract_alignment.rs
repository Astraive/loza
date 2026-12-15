use loza::core::client::CollectorHttpClient;
use loza::sinks::httpbatch::HttpBatchSink;
use loza::{AsyncConfig, BackpressurePolicy, Config, MemorySinkStore, New, Params, SinkConfig};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn sample_event(name: &str) -> String {
    json!({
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

fn spawn_slow_server(delay: Duration) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind slow server");
    let addr = listener.local_addr().expect("local addr");
    let handle = thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
            let _ = stream.read(&mut buf);
            thread::sleep(delay);
            let body = r#"{"request_id":"slow","status":"accepted","accepted":1,"rejected":0,"invalid":0,"acks":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });
    (format!("http://{addr}/v1/events"), handle)
}

fn spawn_fail_then_ok_server(
    fail_attempts: usize,
) -> (String, Arc<AtomicUsize>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fail_then_ok server");
    let addr = listener.local_addr().expect("local addr");
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_clone = Arc::clone(&attempts);
    let handle = thread::spawn(move || {
        for _ in 0..(fail_attempts + 1) {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 8192];
            let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
            let _ = stream.read(&mut buf);
            let n = attempts_clone.fetch_add(1, Ordering::SeqCst) + 1;
            let (status_line, body) = if n <= fail_attempts {
                (
                    "HTTP/1.1 503 Service Unavailable",
                    r#"{"request_id":"fail","status":"rejected","error":"unavailable"}"#,
                )
            } else {
                (
                    "HTTP/1.1 200 OK",
                    r#"{"request_id":"ok","status":"accepted","accepted":2,"rejected":0,"invalid":0,"acks":[]}"#,
                )
            };
            let resp = format!(
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });
    (format!("http://{addr}/v1/events"), attempts, handle)
}

#[test]
fn collector_client_defaults_to_contract_timeout_ms() {
    let client = CollectorHttpClient::new("http://127.0.0.1:9000");
    assert_eq!(client.timeout_ms, 5000);
}

#[test]
fn httpbatch_sink_timeout_ms_overrides_request_timeout() {
    let (endpoint, handle) = spawn_slow_server(Duration::from_millis(500));
    let sink = HttpBatchSink::new(&endpoint)
        .with_batch_size(1)
        .with_max_retries(0)
        .with_timeout_ms(100);

    let started = Instant::now();
    let err = sink
        .write(&sample_event("slow.timeout"))
        .expect_err("expected request to time out before server responds");
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_millis(450),
        "expected timeout_ms=100 to abort before 500ms server delay, took {:?} (err: {err})",
        elapsed
    );
    let _ = handle.join();
}

#[test]
fn async_logger_drop_oldest_evicts_oldest_queued_event() {
    let store = MemorySinkStore::new();
    let sink_cfg = SinkConfig::Memory(store.clone());

    // Pause the sink so the async worker blocks/stalls on the first event or while we fill the queue.
    // Even better: use a small queue with DropOldest and burst events, or pause via SlowSink?
    // Since SinkConfig::Memory is fast, let's test the ring queue deterministically by using a
    // slow HTTP sink as first sink or pausing the memory sink isn't blocking (it returns Err).
    // Instead, use a slow HTTP server that blocks the worker on batch 1 while we enqueue events
    // into a queue of capacity 2!
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind blocker");
    let addr = listener.local_addr().expect("local addr");
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let server = thread::spawn(move || {
        // First request blocks until released so the worker stays busy while we overflow the queue.
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
            let _ = stream.read(&mut buf);
            let _ = entered_tx.send(());
            let _ = gate_rx.recv_timeout(Duration::from_secs(5));
            let body = r#"{"request_id":"r1","status":"accepted","accepted":1,"rejected":0,"invalid":0,"acks":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
        // Serve the remaining 2 retained events (e2 and e3).
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 8192];
            let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
            let _ = stream.read(&mut buf);
            let body = r#"{"request_id":"r2","status":"accepted","accepted":1,"rejected":0,"invalid":0,"acks":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    let blocking_http = SinkConfig::HttpBatch {
        endpoint: format!("http://{addr}/v1/events"),
        api_key: None,
        basic_username: None,
        basic_password: None,
        insecure: false,
        timeout_ms: 5000,
        max_batch_bytes: 256 * 1024,
        max_retries: 0,
        enable_compression: false,
        ndjson: false,
        headers: Default::default(),
    };

    let mut cfg = Config::test("checkout");
    cfg.async_config = AsyncConfig {
        enabled: true,
        queue_size: 2,
        batch_size: 1,
        flush_interval_ms: 50,
        max_batch_bytes: 256 * 1024,
        backpressure: BackpressurePolicy::DropOldest,
        ..AsyncConfig::default()
    };
    cfg.sinks = vec![blocking_http, sink_cfg];
    let logger = New(cfg);

    // Trigger worker to pick up e0 and block on the HTTP server.
    let mut e0 = logger.start_event(Params::new("e0"));
    e0.finish("success").expect("finish e0");
    logger.emit(&e0).expect("emit e0");
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("worker should reach blocking HTTP server");

    // Now the worker is blocked; queue capacity is 2. Enqueue e1, e2, e3.
    // Under DropOldest, e1 must be evicted so e2 and e3 remain in the queue.
    for name in ["e1", "e2", "e3"] {
        let mut ev = logger.start_event(Params::new(name));
        ev.finish("success").expect("finish ev");
        logger.emit(&ev).expect("emit under DropOldest");
    }

    // Release the blocking HTTP request and shut down cleanly.
    let _ = gate_tx.send(());
    logger.shutdown().expect("shutdown");

    let names: Vec<String> = store
        .events()
        .iter()
        .filter_map(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter_map(|v| v.get("event").and_then(Value::as_str).map(String::from))
        .collect();

    assert!(
        !names.contains(&"e1".to_string()),
        "expected e1 to be evicted by DropOldest, got {names:?}"
    );
    assert!(
        names.contains(&"e2".to_string()) && names.contains(&"e3".to_string()),
        "expected e2 and e3 to be retained under DropOldest, got {names:?}"
    );
    let _ = server.join();
}

#[test]
fn httpbatch_sink_bounds_buffer_and_requeues_failed_batches() {
    let (endpoint, attempts, handle) = spawn_fail_then_ok_server(1);
    let sink = HttpBatchSink::new(&endpoint)
        .with_batch_size(10)
        .with_flush_interval_ms(0)
        .with_max_queue_size(2)
        .with_overflow_policy(BackpressurePolicy::DropOldest)
        .with_max_retries(0);

    // Write 3 events into a capacity-2 buffer: oldest is dropped, buffer stays bounded at 2.
    sink.write(&sample_event("q1")).expect("write q1");
    sink.write(&sample_event("q2")).expect("write q2");
    sink.write(&sample_event("q3")).expect("write q3");
    assert_eq!(sink.queue_size(), 2);
    assert_eq!(sink.dropped_on_overflow(), 1);

    // First flush hits 503 and requeues the 2 events within capacity.
    assert!(sink.flush().is_err());
    assert_eq!(sink.queue_size(), 2);

    // Second flush succeeds and drains the requeued events.
    sink.flush()
        .expect("second flush should deliver requeued batch");
    assert_eq!(sink.queue_size(), 0);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let _ = handle.join();
}
