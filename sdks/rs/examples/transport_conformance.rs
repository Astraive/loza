use loza::sinks::httpbatch::HttpBatchSink;
use loza::BackpressurePolicy;
use serde_json::{json, Map, Value};
use std::env;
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

fn run_scenario<F>(f: F) -> Value
where
    F: FnOnce() -> std::io::Result<()>,
{
    let started = Instant::now();
    match f() {
        Ok(()) => json!({
            "ok": true,
            "duration_ms": started.elapsed().as_millis() as u64,
        }),
        Err(err) => json!({
            "ok": false,
            "error": err.to_string(),
            "duration_ms": started.elapsed().as_millis() as u64,
        }),
    }
}

fn main() {
    let base_url = env::var("LOZA_MOCK_BASE_URL").expect("LOZA_MOCK_BASE_URL required");
    let dead_url = env::var("LOZA_DEAD_URL").expect("LOZA_DEAD_URL required");

    let mut results = Map::new();

    // 1. Default gzipped JSON envelope
    results.insert(
        "default_gzip_json".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/default"));
            sink.write(&sample_event("default.gzip"))?;
            sink.close()
        }),
    );

    // 2. Opt-in uncompressed NDJSON
    results.insert(
        "opt_in_ndjson_uncompressed".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/ndjson"))
                .with_compression(false)
                .with_ndjson(true);
            sink.write(&sample_event("ndjson.one"))?;
            sink.close()
        }),
    );

    // 3. 429 retry with Retry-After and retry_after_ms clamped (4 attempts total)
    results.insert(
        "retry_429_clamped".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/retry-429"))
                .with_batch_size(1)
                .with_max_retries(3)
                .with_base_delay_ms(5)
                .with_max_delay_ms(25);
            sink.write(&sample_event("retry.429"))
        }),
    );

    // 4. 207 retryable ack succeeds on retry
    results.insert(
        "retry_207_ack".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/retry-207"))
                .with_batch_size(1)
                .with_max_retries(3)
                .with_base_delay_ms(5)
                .with_max_delay_ms(25);
            sink.write(&sample_event("retry.207"))
        }),
    );

    // 5. Connection-refused retry
    results.insert(
        "conn_refused_retry".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(dead_url.clone())
                .with_batch_size(1)
                .with_max_retries(2)
                .with_base_delay_ms(15)
                .with_max_delay_ms(30)
                .with_timeout_ms(500);
            sink.write(&sample_event("conn.refused"))
        }),
    );

    // 6. Partial with invalid > 0 fails permanently
    results.insert(
        "partial_invalid_permanent".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/partial-invalid"))
                .with_batch_size(1)
                .with_max_retries(3);
            sink.write(&sample_event("partial.invalid"))
        }),
    );

    // 7. Partial with quarantined-only succeeds
    results.insert(
        "partial_quarantined_success".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/partial-quarantined"))
                .with_batch_size(1)
                .with_max_retries(3);
            sink.write(&sample_event("partial.quarantined"))
        }),
    );

    // 8. Malformed 202 response fails without retrying
    results.insert(
        "malformed_202_failure".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/malformed-202"))
                .with_batch_size(1)
                .with_max_retries(2);
            sink.write(&sample_event("malformed.202"))
        }),
    );

    // 9. Batch size and flush interval
    results.insert(
        "batch_size_and_timer".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/batch"))
                .with_batch_size(3)
                .with_flush_interval_ms(80);
            for name in ["b1", "b2", "b3", "b4"] {
                sink.write(&sample_event(name))?;
            }
            thread::sleep(Duration::from_millis(200));
            sink.close()
        }),
    );

    // 10. Canonical defaults
    let default_sink = HttpBatchSink::new(format!("{base_url}/v1/events/default"));
    results.insert(
        "canonical_defaults".to_string(),
        json!({
            "ok": true,
            "duration_ms": 0,
            "batch_size": default_sink.batch_size(),
            "flush_interval_ms": default_sink.flush_interval_ms(),
            "timeout_ms": default_sink.timeout_ms(),
            "base_delay_ms": default_sink.base_delay_ms(),
            "max_delay_ms": default_sink.max_delay_ms(),
            "max_retries": default_sink.max_retries(),
        }),
    );
    let _ = default_sink.close();

    // 11. Timeout enforcement
    results.insert(
        "timeout_enforcement".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/slow"))
                .with_batch_size(1)
                .with_max_retries(0)
                .with_timeout_ms(100);
            sink.write(&sample_event("slow.timeout"))
        }),
    );

    // 12. Default base backoff timing
    results.insert(
        "default_base_backoff".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/retry-backoff"))
                .with_batch_size(1)
                .with_max_retries(1);
            sink.write(&sample_event("backoff.default"))
        }),
    );

    // 13. DropOldest eviction
    results.insert(
        "drop_oldest_eviction".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/drop-oldest"))
                .with_batch_size(10)
                .with_flush_interval_ms(0)
                .with_max_queue_size(2)
                .with_overflow_policy(BackpressurePolicy::DropOldest);
            for name in ["d1", "d2", "d3"] {
                sink.write(&sample_event(name))?;
            }
            sink.close()
        }),
    );

    // 14. Bounded failed-batch requeuing
    results.insert(
        "bounded_requeue".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/fail-then-ok"))
                .with_batch_size(10)
                .with_flush_interval_ms(0)
                .with_max_queue_size(2)
                .with_overflow_policy(BackpressurePolicy::DropOldest)
                .with_max_retries(0);
            for name in ["r1", "r2", "r3"] {
                sink.write(&sample_event(name))?;
            }
            let _ = sink.flush(); // expected initial 500 failure; requeues boundedly
            if sink.queue_size() > 2 {
                return Err(std::io::Error::other(format!(
                    "requeue exceeded capacity: {}",
                    sink.queue_size()
                )));
            }
            sink.close()
        }),
    );

    // 15. Non-empty source.service
    results.insert(
        "non_empty_source_service".to_string(),
        run_scenario(|| {
            let sink = HttpBatchSink::new(format!("{base_url}/v1/events/empty-service"));
            sink.write(&sample_event("empty.svc"))?;
            sink.close()
        }),
    );

    println!("{}", Value::Object(results));
}
