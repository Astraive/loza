use loza::{Attr, Config, LozaError, MemorySinkStore, New, Params, SinkConfig};
use serde_json::Value;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

// This integration test binary shares loza::testkit's process-wide clock.
// Hold the same guard for readers and writers until cleanup finishes. The ID
// hook is thread-local and is reset by the testkit helper on the calling thread.
static GLOBAL_TESTKIT: Mutex<()> = Mutex::new(());

struct IsolatedTestkit {
    _lock: MutexGuard<'static, ()>,
}

impl IsolatedTestkit {
    fn new() -> Self {
        let lock = GLOBAL_TESTKIT
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        loza::testkit::reset_for_test();
        Self { _lock: lock }
    }
}

impl Drop for IsolatedTestkit {
    fn drop(&mut self) {
        loza::testkit::reset_for_test();
    }
}

fn is_uuidv7(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 36 {
        return false;
    }
    for (i, &c) in b.iter().enumerate() {
        match i {
            8 | 13 | 18 | 23 => {
                if c != b'-' {
                    return false;
                }
            }
            14 => {
                if c != b'7' {
                    return false;
                }
            }
            19 => {
                if !matches!(c, b'8' | b'9' | b'a' | b'b') {
                    return false;
                }
            }
            _ => {
                if !matches!(c, b'0'..=b'9' | b'a'..=b'f') {
                    return false;
                }
            }
        }
    }
    true
}

#[test]
fn lifecycle_parity_uuidv7_monotonic_and_custom_hook() {
    let _testkit = IsolatedTestkit::new();
    let logger = New(Config::test("parity-rs"));
    let mut prev = String::new();
    for _ in 0..64 {
        let ev = logger.start_event(Params::new("id.test"));
        assert!(
            is_uuidv7(&ev.event_id),
            "event_id must be RFC 9562 UUIDv7, got {}",
            ev.event_id
        );
        if !prev.is_empty() {
            assert!(
                ev.event_id > prev,
                "event_id must be strictly monotonic: {} <= {}",
                ev.event_id,
                prev
            );
        }
        prev = ev.event_id;
    }

    loza::SetIDGenerator(|| "018f7f3a-0000-7000-8000-000000000042".to_string());
    let custom_ev = logger.start_event(Params::new("id.custom"));
    assert_eq!(custom_ev.event_id, "018f7f3a-0000-7000-8000-000000000042");
}

#[test]
fn lifecycle_parity_zero_duration_ms_serialized() {
    let _testkit = IsolatedTestkit::new();
    loza::testkit::fake_clock(1_700_000_000_000);
    let logger = New(Config::test("parity-rs"));
    let mut ev = logger.start_event(Params::new("zero.duration"));
    logger.finish(&mut ev, "success").expect("finish");
    let encoded = logger.emit(&ev).expect("emit");

    let payload: Value = serde_json::from_str(&encoded).expect("valid json");
    assert_eq!(
        payload.get("duration_ms").and_then(Value::as_i64),
        Some(0),
        "duration_ms must be serialized as 0 when finished immediately"
    );
}

#[test]
fn lifecycle_parity_post_finish_immutability_and_double_finish() {
    let _testkit = IsolatedTestkit::new();
    let logger = New(Config::test("parity-rs"));
    let mut ev = logger.start_event(Params::new("immut.test"));
    logger.finish(&mut ev, "success").expect("finish");

    assert!(matches!(
        ev.try_set_attr("k", "v"),
        Err(LozaError::EventClosed { .. })
    ));
    assert!(matches!(
        ev.try_append_attr(Attr::new("k2", "v2")),
        Err(LozaError::EventClosed { .. })
    ));
    assert!(matches!(
        ev.try_checkpoint("cp"),
        Err(LozaError::EventClosed { .. })
    ));
    assert!(matches!(
        ev.try_start_process("proc"),
        Err(LozaError::EventClosed { .. })
    ));
    assert!(matches!(
        ev.try_start_timer("timer"),
        Err(LozaError::EventClosed { .. })
    ));
    assert!(matches!(
        ev.try_start_group("grp"),
        Err(LozaError::EventClosed { .. })
    ));

    // Non-fallible helpers must also silently refuse mutation post-finish.
    ev.set_attr("ignored", "value");
    ev.checkpoint("ignored_cp");
    assert!(!ev.attrs.contains_key("ignored"));
    assert!(ev.checkpoints.is_empty());

    assert!(matches!(
        logger.finish(&mut ev, "error"),
        Err(LozaError::EventAlreadyFinished { .. })
    ));
    assert!(matches!(
        logger.finish_error(&mut ev, "boom"),
        Err(LozaError::EventAlreadyFinished { .. })
    ));
}

#[test]
fn lifecycle_parity_canonical_outcome_validation() {
    let _testkit = IsolatedTestkit::new();
    let logger = New(Config::test("parity-rs"));
    let valid = [
        "success",
        "error",
        "partial",
        "abandoned",
        "retried",
        "cancelled",
        "timeout",
        "skipped",
        "rejected",
        "quarantined",
        "unknown",
    ];
    for outcome in valid {
        let mut ev = logger.start_event(Params::new("outcome.valid"));
        logger
            .finish(&mut ev, outcome)
            .unwrap_or_else(|e| panic!("expected canonical outcome {outcome} to succeed: {e}"));
        assert_eq!(ev.outcome.as_deref(), Some(outcome));
    }

    for invalid in ["", "ok", "failed", "dropped", "SUCCESS"] {
        let mut ev = logger.start_event(Params::new("outcome.invalid"));
        let err = logger
            .finish(&mut ev, invalid)
            .expect_err("non-canonical outcome must fail");
        assert!(
            matches!(err, LozaError::Validation(_)),
            "expected Validation error for {invalid}, got {err:?}"
        );
        assert!(ev.outcome.is_none());
    }

    let mut dropped = logger.start_event(Params::new("drop.helper"));
    logger
        .drop_event(&mut dropped, "capacity")
        .expect("drop_event");
    assert_eq!(dropped.outcome.as_deref(), Some("abandoned"));
}

#[test]
fn lifecycle_parity_idempotent_reemit_no_double_count() {
    let _testkit = IsolatedTestkit::new();
    let mem = MemorySinkStore::default();
    let mut cfg = Config::test("parity-rs");
    cfg.sinks = vec![SinkConfig::Memory(mem.clone())];
    let logger = New(cfg);

    let mut ev = logger.start_event(Params::new("reemit.ok"));
    logger.finish(&mut ev, "success").expect("finish");

    let first = logger.emit(&ev).expect("first emit");
    let second = logger.emit(&ev).expect("second emit");
    assert_eq!(first, second);
    assert_eq!(mem.len(), 1);
    assert_eq!(logger.metrics().snapshot().events_emitted_success, 1);

    // Failed emit leaves event in terminal failed state; subsequent emit returns EventClosed.
    let mut bad_cfg = Config::test("parity-rs");
    bad_cfg.sinks = vec![SinkConfig::File("/nonexistent/dir/loza.ndjson".to_string())];
    let bad_logger = New(bad_cfg);
    let mut failed_ev = bad_logger.start_event(Params::new("reemit.fail"));
    bad_logger
        .finish(&mut failed_ev, "success")
        .expect("finish");
    assert!(bad_logger.emit(&failed_ev).is_err());
    assert_eq!(failed_ev.lifecycle_state(), "delivery_failed");
    assert!(matches!(
        bad_logger.emit(&failed_ev),
        Err(LozaError::EventClosed { .. })
    ));
}

#[test]
fn lifecycle_parity_shutdown_idempotent_timeout_and_post_shutdown_reject() {
    let _testkit = IsolatedTestkit::new();
    // Sync logger: idempotent shutdown + post-shutdown rejection
    let sync_logger = New(Config::test("parity-rs-sync"));
    sync_logger.shutdown().expect("first sync shutdown");
    sync_logger
        .shutdown()
        .expect("second sync shutdown must be idempotent");
    sync_logger
        .shutdown_with_timeout(Duration::from_millis(50))
        .expect("shutdown_with_timeout after shutdown must be idempotent");

    let mut ev = sync_logger.start_event(Params::new("post.shutdown.sync"));
    sync_logger.finish(&mut ev, "success").expect("finish");
    assert!(
        sync_logger.emit(&ev).is_err(),
        "sync emit after shutdown must be rejected"
    );

    // Async logger: idempotent shutdown + post-shutdown rejection
    let mut async_cfg = Config::test("parity-rs-async");
    async_cfg.async_enabled = true;
    let async_logger = New(async_cfg);
    async_logger
        .shutdown_with_timeout(Duration::from_secs(1))
        .expect("first async shutdown");
    async_logger
        .shutdown()
        .expect("second async shutdown must be idempotent");

    let mut async_ev = async_logger.start_event(Params::new("post.shutdown.async"));
    async_logger
        .finish(&mut async_ev, "success")
        .expect("finish");
    assert!(
        async_logger.emit(&async_ev).is_err(),
        "async emit after shutdown must be rejected"
    );
}
