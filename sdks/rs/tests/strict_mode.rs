use loza::{
    Config, ErrorOnDuplicate, EventContext, KeepBoth, MemorySinkStore, Params, SinkConfig,
    StatsHandler, StrictModeEnforce, StrictModeOff, StrictModeWarn, TryNew, UserWins,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};

static ENV_LOCK: Mutex<()> = Mutex::new(());

struct RecordingStats {
    errors: Mutex<Vec<String>>,
    drops: Mutex<Vec<String>>,
}

impl RecordingStats {
    fn new() -> Self {
        Self {
            errors: Mutex::new(Vec::new()),
            drops: Mutex::new(Vec::new()),
        }
    }

    fn errors(&self) -> Vec<String> {
        self.errors.lock().unwrap().clone()
    }
}

impl StatsHandler for RecordingStats {
    fn on_emit(&self, _event: &EventContext) {}
    fn on_drop(&self, reason: &str) {
        self.drops.lock().unwrap().push(reason.to_string());
    }
    fn on_error(&self, error: &str) {
        self.errors.lock().unwrap().push(error.to_string());
    }
}

#[test]
fn strict_mode_default_warn_drops_colliding_canonical_attr() {
    let _guard = ENV_LOCK.lock().unwrap();
    let store = MemorySinkStore::new();
    let logger = TryNew(Config::test("orders-api").with_sink(SinkConfig::Memory(store.clone())))
        .expect("valid logger");

    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "service", "spoofed-service");
    logger.enrich(&mut ctx, "order_id", "ord_123");
    logger.finish(&mut ctx, "success").expect("finish");
    let raw = logger.emit(&ctx).expect("emit succeeds in warn mode");
    let payload: Value = serde_json::from_str(&raw).expect("valid json");

    assert_eq!(payload["service"], "orders-api");
    assert!(payload["attrs"].get("service").is_none());
    assert_eq!(payload["attrs"]["order_id"], "ord_123");
    assert_eq!(store.len(), 1);
}

#[test]
fn strict_mode_off_still_protects_canonical_fields() {
    let _guard = ENV_LOCK.lock().unwrap();
    let store = MemorySinkStore::new();
    let logger = TryNew(
        Config::test("orders-api")
            .with_strict_mode(StrictModeOff)
            .with_sink(SinkConfig::Memory(store.clone())),
    )
    .expect("valid logger");

    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "service", "spoofed-service");
    logger.enrich(&mut ctx, "order_id", "ord_456");
    logger.finish(&mut ctx, "success").expect("finish");
    let raw = logger.emit(&ctx).expect("emit succeeds in off mode");
    let payload: Value = serde_json::from_str(&raw).expect("valid json");

    assert_eq!(payload["service"], "orders-api");
    assert!(payload["attrs"].get("service").is_none());
    assert_eq!(payload["attrs"]["order_id"], "ord_456");
    assert_eq!(store.len(), 1);
}

#[test]
fn strict_mode_enforce_rejects_collision_and_calls_stats_on_error() {
    let _guard = ENV_LOCK.lock().unwrap();
    let store = MemorySinkStore::new();
    let stats = Arc::new(RecordingStats::new());
    let logger = TryNew(
        Config::test("orders-api")
            .with_strict_mode(StrictModeEnforce)
            .with_sink(SinkConfig::Memory(store.clone()))
            .with_stats_handler(stats.clone()),
    )
    .expect("valid logger");

    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "service", "spoofed-service");
    logger.finish(&mut ctx, "success").expect("finish");

    let err = logger
        .emit(&ctx)
        .expect_err("enforce mode must reject colliding canonical attr");
    assert!(
        err.to_string().contains("duplicate field"),
        "unexpected error: {err}"
    );
    assert_eq!(store.len(), 0);
    let errors = stats.errors();
    assert_eq!(errors.len(), 1);
    assert!(errors[0].contains("duplicate field"));
}

#[test]
fn nested_canonical_objects_do_not_trigger_collision() {
    let _guard = ENV_LOCK.lock().unwrap();
    let store = MemorySinkStore::new();
    let logger = TryNew(
        Config::test("orders-api")
            .with_strict_mode(StrictModeEnforce)
            .with_sink(SinkConfig::Memory(store.clone())),
    )
    .expect("valid logger");

    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "http.method", "POST");
    logger.enrich(&mut ctx, "http.status_code", 201);
    logger.enrich(&mut ctx, "user.id", "usr_1");
    logger.enrich(&mut ctx, "tenant.id", "ten_1");
    logger.enrich(&mut ctx, "resource.region", "us-east-1");
    logger.finish(&mut ctx, "success").expect("finish");

    let raw = logger.emit(&ctx).expect("nested canonical objects valid");
    let payload: Value = serde_json::from_str(&raw).expect("valid json");
    assert_eq!(payload["service"], "orders-api");
    assert_eq!(store.len(), 1);
}

#[test]
fn legacy_duplicate_policy_adapters_map_deterministically() {
    let _guard = ENV_LOCK.lock().unwrap();
    for legacy in [UserWins, KeepBoth] {
        let store = MemorySinkStore::new();
        let logger = TryNew(
            Config::test("orders-api")
                .with_duplicate_policy(legacy)
                .with_sink(SinkConfig::Memory(store.clone())),
        )
        .expect("valid legacy policy");

        let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
        logger.enrich(&mut ctx, "service", "spoofed");
        logger.finish(&mut ctx, "success").expect("finish");
        let raw = logger.emit(&ctx).expect("legacy non-error maps to warn");
        let payload: Value = serde_json::from_str(&raw).expect("valid json");
        assert_eq!(payload["service"], "orders-api");
        assert!(payload["attrs"].get("service").is_none());
    }

    let store = MemorySinkStore::new();
    let logger = TryNew(
        Config::test("orders-api")
            .with_duplicate_policy(ErrorOnDuplicate)
            .with_sink(SinkConfig::Memory(store.clone())),
    )
    .expect("valid legacy error policy");
    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "service", "spoofed");
    logger.finish(&mut ctx, "success").expect("finish");
    assert!(logger.emit(&ctx).is_err());
    assert_eq!(store.len(), 0);
}

#[test]
fn explicit_strict_mode_overrides_legacy_duplicate_policy() {
    let _guard = ENV_LOCK.lock().unwrap();
    let store = MemorySinkStore::new();
    let logger = TryNew(
        Config::test("orders-api")
            .with_duplicate_policy(ErrorOnDuplicate)
            .with_strict_mode(StrictModeWarn)
            .with_sink(SinkConfig::Memory(store.clone())),
    )
    .expect("valid logger");

    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "service", "spoofed");
    logger.finish(&mut ctx, "success").expect("finish");
    let raw = logger.emit(&ctx).expect("explicit warn beats legacy error");
    let payload: Value = serde_json::from_str(&raw).expect("valid json");
    assert_eq!(payload["service"], "orders-api");
    assert!(payload["attrs"].get("service").is_none());
    assert_eq!(store.len(), 1);
}

#[test]
fn unknown_strict_mode_and_duplicate_policy_return_validation_error() {
    let _guard = ENV_LOCK.lock().unwrap();
    assert!(TryNew(Config::test("orders-api").with_strict_mode("bogus")).is_err());
    assert!(TryNew(Config::test("orders-api").with_duplicate_policy("bogus")).is_err());
}

#[test]
fn env_loza_strict_mode_is_respected() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::set_var("LOZA_STRICT_MODE", "enforce");
    let store = MemorySinkStore::new();
    let logger = TryNew(Config::test("orders-api").with_sink(SinkConfig::Memory(store.clone())))
        .expect("valid logger");
    std::env::remove_var("LOZA_STRICT_MODE");

    let mut ctx = logger.start_event(Params::new("http.request").with_kind("http"));
    logger.enrich(&mut ctx, "service", "spoofed");
    logger.finish(&mut ctx, "success").expect("finish");
    assert!(logger.emit(&ctx).is_err());
    assert_eq!(store.len(), 0);
}
