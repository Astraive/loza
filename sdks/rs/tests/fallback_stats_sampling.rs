use loza::{
    Config, EventContext, MemorySinkStore, New, Params, SamplerConfig, SinkConfig, StatsHandler,
    WithFallbackSink,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[derive(Default)]
struct RecordingStats {
    emits: AtomicUsize,
    drops: Mutex<Vec<String>>,
    errors: Mutex<Vec<String>>,
    delivery_failures: AtomicUsize,
}

impl StatsHandler for RecordingStats {
    fn on_emit(&self, _event: &EventContext) {
        self.emits.fetch_add(1, Ordering::SeqCst);
    }

    fn on_drop(&self, reason: &str) {
        self.drops.lock().unwrap().push(reason.to_string());
    }

    fn on_error(&self, error: &str) {
        self.errors.lock().unwrap().push(error.to_string());
    }

    fn on_delivery_failed(&self, _event: &EventContext, _error: &str) {
        self.delivery_failures.fetch_add(1, Ordering::SeqCst);
    }
}

struct PanickingStats;

impl StatsHandler for PanickingStats {
    fn on_emit(&self, _event: &EventContext) {
        panic!("on_emit boom");
    }

    fn on_drop(&self, _reason: &str) {
        panic!("on_drop boom");
    }

    fn on_error(&self, _error: &str) {
        panic!("on_error boom");
    }

    fn on_delivery_failed(&self, _event: &EventContext, _error: &str) {
        panic!("on_delivery_failed boom");
    }
}

#[test]
fn sync_primary_failure_fallback_success_calls_on_emit() {
    let primary = loza::HttpBatchSink("http://127.0.0.1:1/rs-sync-fallback-ok");
    loza::pause(&primary);
    let fallback_store = MemorySinkStore::new();
    let stats = Arc::new(RecordingStats::default());

    let logger = New(Config::test("rs-sync-fb-ok")
        .with_sink(primary.clone())
        .with_fallback_sink(SinkConfig::Memory(fallback_store.clone()))
        .with_stats_handler(stats.clone()));

    let mut ctx = logger.start_event(Params::new("sync.fallback.ok").with_kind("cli"));
    logger.finish(&mut ctx, "success").expect("finish");
    let encoded = logger
        .emit(&ctx)
        .expect("emit should recover via fallback sink");

    assert!(!encoded.is_empty());
    assert_eq!(fallback_store.len(), 1);
    assert_eq!(stats.emits.load(Ordering::SeqCst), 1);
    assert_eq!(stats.delivery_failures.load(Ordering::SeqCst), 0);
    assert_eq!(logger.metrics().snapshot().events_emitted_success, 1);
    assert_eq!(logger.metrics().snapshot().events_emitted_failure, 0);

    loza::resume(&primary);
}

#[test]
fn sync_primary_failure_fallback_failure_calls_on_delivery_failed() {
    let primary = loza::HttpBatchSink("http://127.0.0.1:1/rs-sync-fallback-fail-primary");
    let fallback = loza::HttpBatchSink("http://127.0.0.1:1/rs-sync-fallback-fail-backup");
    loza::pause(&primary);
    loza::pause(&fallback);
    let stats = Arc::new(RecordingStats::default());

    let cfg = WithFallbackSink(fallback.clone())(
        Config::test("rs-sync-fb-fail")
            .with_sink(primary.clone())
            .with_stats_handler(stats.clone()),
    );
    let logger = New(cfg);

    let mut ctx = logger.start_event(Params::new("sync.fallback.fail").with_kind("cli"));
    logger.finish(&mut ctx, "success").expect("finish");
    let res = logger.emit(&ctx);

    assert!(res.is_err());
    assert_eq!(stats.emits.load(Ordering::SeqCst), 0);
    assert_eq!(stats.delivery_failures.load(Ordering::SeqCst), 1);
    assert!(stats.errors.lock().unwrap().len() >= 2);
    assert_eq!(logger.metrics().snapshot().events_emitted_failure, 1);

    loza::resume(&primary);
    loza::resume(&fallback);
}

#[test]
fn async_primary_failure_fallback_success_delivers_and_calls_on_emit() {
    let primary = loza::HttpBatchSink("http://127.0.0.1:1/rs-async-fallback-ok");
    loza::pause(&primary);
    let fallback_store = MemorySinkStore::new();
    let stats = Arc::new(RecordingStats::default());

    let logger = New(Config::test("rs-async-fb-ok")
        .with_async(true)
        .with_sink(primary.clone())
        .with_fallback_sink(SinkConfig::Memory(fallback_store.clone()))
        .with_stats_handler(stats.clone()));

    let mut ctx = logger.start_event(Params::new("async.fallback.ok").with_kind("cli"));
    logger.finish(&mut ctx, "success").expect("finish");
    logger.emit(&ctx).expect("enqueue should succeed");
    logger
        .shutdown()
        .expect("shutdown should succeed via fallback");

    assert_eq!(fallback_store.len(), 1);
    assert_eq!(stats.emits.load(Ordering::SeqCst), 1);
    assert_eq!(stats.delivery_failures.load(Ordering::SeqCst), 0);

    loza::resume(&primary);
}

#[test]
fn async_primary_failure_fallback_failure_calls_on_delivery_failed() {
    let primary = loza::HttpBatchSink("http://127.0.0.1:1/rs-async-fallback-fail-primary");
    let fallback = loza::HttpBatchSink("http://127.0.0.1:1/rs-async-fallback-fail-backup");
    loza::pause(&primary);
    loza::pause(&fallback);
    let stats = Arc::new(RecordingStats::default());

    let logger = New(Config::test("rs-async-fb-fail")
        .with_async(true)
        .with_sink(primary.clone())
        .with_fallback_sink(fallback.clone())
        .with_stats_handler(stats.clone()));

    let mut ctx = logger.start_event(Params::new("async.fallback.fail").with_kind("cli"));
    logger.finish(&mut ctx, "success").expect("finish");
    logger.emit(&ctx).expect("enqueue should succeed");
    let _ = logger.shutdown();

    assert_eq!(stats.delivery_failures.load(Ordering::SeqCst), 1);
    assert!(!stats.errors.lock().unwrap().is_empty());
    assert!(logger.metrics().snapshot().events_emitted_failure >= 1);

    loza::resume(&primary);
    loza::resume(&fallback);
}

#[test]
fn rate_limited_sampler_enforces_deterministic_burst_refill_and_sampled_out() {
    let store = MemorySinkStore::new();
    let stats = Arc::new(RecordingStats::default());

    // Capacity = max(5.0, 1.0) = 5 tokens; refill = 5 tokens per 200ms (1 token / 40ms).
    let logger = Arc::new(New(Config::test("rs-rate-limit")
        .with_sink(SinkConfig::Memory(store.clone()))
        .with_sampler(SamplerConfig::SampleRateLimited(
            5.0,
            Duration::from_millis(200),
        ))
        .with_stats_handler(stats.clone())));

    // Spawn 4 threads emitting 5 events each (20 total) immediately — burst must be capped at 5.
    let mut handles = Vec::new();
    for _ in 0..4 {
        let l = logger.clone();
        handles.push(thread::spawn(move || {
            for _ in 0..5 {
                let mut ctx = l.start_event(Params::new("burst.event").with_kind("cli"));
                l.finish(&mut ctx, "success").expect("finish");
                let _ = l.emit(&ctx);
            }
        }));
    }
    for h in handles {
        h.join().expect("thread join");
    }

    assert_eq!(
        store.len(),
        5,
        "initial concurrent burst must admit exactly 5 events"
    );
    let drops = stats.drops.lock().unwrap().clone();
    assert_eq!(drops.len(), 15);
    assert!(
        drops.iter().all(|r| r == "sampled_out"),
        "expected all drop reasons to be sampled_out, got {drops:?}"
    );
    assert_eq!(
        logger
            .metrics()
            .snapshot()
            .events_dropped_by_reason
            .get("sampled_out")
            .copied(),
        Some(15)
    );

    // Wait enough time for at least 1 token to refill (>= 40ms).
    thread::sleep(Duration::from_millis(90));
    let mut ctx = logger.start_event(Params::new("refill.event").with_kind("cli"));
    logger.finish(&mut ctx, "success").expect("finish");
    let encoded = logger.emit(&ctx).expect("emit after refill");
    assert!(
        !encoded.is_empty(),
        "expected refilled token to allow event"
    );
    assert_eq!(store.len(), 6);
}

#[test]
fn panicking_stats_handler_does_not_crash_sync_or_async() {
    let primary = loza::HttpBatchSink("http://127.0.0.1:1/rs-panic-stats");
    loza::pause(&primary);
    let stats = Arc::new(PanickingStats);

    let sync_logger = New(Config::test("rs-panic-sync")
        .with_sink(primary.clone())
        .with_stats_handler(stats.clone()));
    let mut ctx = sync_logger.start_event(Params::new("panic.sync").with_kind("cli"));
    sync_logger.finish(&mut ctx, "success").expect("finish");
    assert!(sync_logger.emit(&ctx).is_err());

    let async_logger = New(Config::test("rs-panic-async")
        .with_async(true)
        .with_sink(primary.clone())
        .with_stats_handler(stats));
    let mut ctx2 = async_logger.start_event(Params::new("panic.async").with_kind("cli"));
    async_logger.finish(&mut ctx2, "success").expect("finish");
    async_logger.emit(&ctx2).expect("enqueue");
    let _ = async_logger.shutdown();

    loza::resume(&primary);
}
