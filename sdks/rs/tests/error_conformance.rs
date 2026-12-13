use loza::core::error::{ErrorInfo, MAX_ERROR_STACK_LENGTH};
use loza::{
    Config, EventContext, LozaError, MemorySinkStore, New, Params, Retryable, SamplerConfig,
    SinkConfig, StatsHandler, TryNew,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};

struct StatsCapture {
    errors: Mutex<Vec<String>>,
    delivery_failures: Mutex<Vec<String>>,
}

impl StatsCapture {
    fn new() -> Self {
        Self {
            errors: Mutex::new(Vec::new()),
            delivery_failures: Mutex::new(Vec::new()),
        }
    }
}

impl StatsHandler for StatsCapture {
    fn on_emit(&self, _event: &EventContext) {}
    fn on_drop(&self, _reason: &str) {}
    fn on_error(&self, error: &str) {
        self.errors.lock().unwrap().push(error.to_string());
    }
    fn on_delivery_failed(&self, _event: &EventContext, error: &str) {
        self.delivery_failures
            .lock()
            .unwrap()
            .push(error.to_string());
    }
}

#[test]
fn finish_error_canonical_fields_retriable_and_stack_limit() {
    let store = MemorySinkStore::default();
    let logger = New(Config::test("checkout").with_sink(SinkConfig::Memory(store.clone())));
    let mut ctx = logger.start_event(Params::new("payment.charge").with_kind("event"));

    let oversized_stack = "frame\n".repeat(4000); // 24000 bytes > 16384
    let info = ErrorInfo::new("PaymentError", "payment gateway timeout")
        .with_code("PAYMENT_TIMEOUT")
        .with_retriable(true)
        .with_cause("tcp dial timeout")
        .with_stack(oversized_stack);

    logger
        .finish_error_info(&mut ctx, info)
        .expect("finish_error_info");

    // Duplicate finish_error must fail without mutating the recorded error.
    assert!(matches!(
        logger.finish_error(&mut ctx, "overwrite"),
        Err(LozaError::EventAlreadyFinished { .. })
    ));

    let encoded = logger.emit(&ctx).expect("emit");
    let payload: Value = serde_json::from_str(&encoded).expect("decode json");

    assert_eq!(payload["level"], "error");
    assert_eq!(payload["outcome"], "error");
    let err_obj = payload["error"].as_object().expect("error object");
    assert_eq!(err_obj["type"], "PaymentError");
    assert_eq!(err_obj["message"], "payment gateway timeout");
    assert_eq!(err_obj["code"], "PAYMENT_TIMEOUT");
    assert_eq!(err_obj["retriable"], true);
    assert!(
        !err_obj.contains_key("retryable"),
        "legacy retryable key must not be emitted"
    );
    assert_eq!(err_obj["cause"], "tcp dial timeout");
    let stack = err_obj["stack"].as_str().expect("stack string");
    assert_eq!(stack.len(), MAX_ERROR_STACK_LENGTH);
    assert_eq!(Retryable(true).key, "error.retriable");

    // Emitted (closed) event must reject finish_error without mutation.
    assert!(matches!(
        logger.finish_error(&mut ctx, "after emit"),
        Err(LozaError::EventClosed { .. })
    ));
}

#[test]
fn panic_recovery_defaults_to_true_and_recovers_from_panicking_sampler() {
    let stats = Arc::new(StatsCapture::new());
    let mut cfg = Config::test("checkout").with_sink(SinkConfig::Noop);
    assert!(cfg.panic_recovery, "panic_recovery must default to true");

    cfg.sampler = SamplerConfig::Custom(Arc::new(|_| panic!("sampler boom")));
    cfg.stats_handler = Some(stats.clone());
    let logger = New(cfg);

    let mut ctx = logger.start_event(Params::new("panic.sampler"));
    logger.finish(&mut ctx, "success").expect("finish");

    let err = logger
        .emit(&ctx)
        .expect_err("panicking sampler must return Err");
    assert!(matches!(err, LozaError::Transport(ref m) if m.contains("sampler boom")));
    assert_eq!(ctx.lifecycle_state(), "delivery_failed");
    assert!(!stats.delivery_failures.lock().unwrap().is_empty());
}

#[test]
fn invalid_config_constructors_do_not_panic_and_try_new_returns_err() {
    let stats = Arc::new(StatsCapture::new());
    let mut bad_cfg = Config::test("checkout");
    bad_cfg.collector_endpoint = "http://insecure.example.com".to_string();
    bad_cfg.api_key = "secret-key".to_string();
    bad_cfg.insecure = false;
    bad_cfg.stats_handler = Some(stats.clone());

    // Fallible TryNew returns Err.
    assert!(TryNew(bad_cfg.clone()).is_err());

    // Non-panicking Logger::new / New / create_loza return a fallback logger instead of panicking.
    let logger = New(bad_cfg);
    assert!(!stats.errors.lock().unwrap().is_empty());

    let mut ctx = logger.start_event(Params::new("after.invalid.config"));
    logger.finish(&mut ctx, "success").expect("finish");
    assert!(matches!(logger.emit(&ctx), Err(LozaError::Validation(_))));
}

#[test]
fn sync_sink_failure_propagates_transport_error_and_notifies_stats() {
    let stats = Arc::new(StatsCapture::new());
    // Writing to a directory path fails synchronously on write_sink.
    let mut cfg = Config::test("checkout").with_sink(SinkConfig::File(
        std::env::temp_dir().to_string_lossy().to_string(),
    ));
    cfg.stats_handler = Some(stats.clone());
    let logger = New(cfg);

    let mut ctx = logger.start_event(Params::new("sync.sink.fail"));
    logger.finish(&mut ctx, "success").expect("finish");

    let err = logger
        .emit(&ctx)
        .expect_err("sync sink failure must return Err");
    assert!(matches!(err, LozaError::Transport(_)));
    assert_eq!(ctx.lifecycle_state(), "delivery_failed");
    assert_eq!(stats.delivery_failures.lock().unwrap().len(), 1);
}
