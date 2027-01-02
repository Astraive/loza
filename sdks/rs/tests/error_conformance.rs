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

#[derive(Debug)]
struct RootDialError(&'static str);

impl std::fmt::Display for RootDialError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for RootDialError {}

#[derive(Debug)]
struct PaymentGatewayError {
    message: &'static str,
    source: RootDialError,
}

impl std::fmt::Display for PaymentGatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for PaymentGatewayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[test]
fn finish_error_preserves_std_error_type_cause_and_respects_stack_toggle() {
    let err = PaymentGatewayError {
        message: "payment gateway timeout",
        source: RootDialError("tcp dial timeout"),
    };

    // Directly test ErrorInfo::from_std_error concrete type and source preservation.
    let direct_info = ErrorInfo::from_std_error(&err);
    assert!(
        direct_info.error_type.contains("PaymentGatewayError"),
        "expected concrete type name, got {}",
        direct_info.error_type
    );
    assert_ne!(direct_info.error_type, "error");
    assert_eq!(direct_info.cause.as_deref(), Some("tcp dial timeout"));
    assert!(direct_info.stack.is_none());

    // With include_error_stack=true (default), logger.finish_error captures type, cause, and backtrace stack.
    let store_on = MemorySinkStore::default();
    let logger_on = New(
        Config::test("checkout")
            .with_sink(SinkConfig::Memory(store_on.clone()))
            .with_include_error_stack(true),
    );
    let mut ctx_on = logger_on.start_event(Params::new("payment.charge"));
    logger_on
        .finish_error(&mut ctx_on, &err)
        .expect("finish_error with std::error::Error");
    let payload_on: Value =
        serde_json::from_str(&logger_on.emit(&ctx_on).expect("emit")).expect("json");
    let err_on = payload_on["error"].as_object().expect("error object");
    assert!(
        err_on["type"]
            .as_str()
            .unwrap()
            .contains("PaymentGatewayError"),
        "expected concrete error type, got {:?}",
        err_on["type"]
    );
    assert_eq!(err_on["message"], "payment gateway timeout");
    assert_eq!(err_on["cause"], "tcp dial timeout");
    let stack_on = err_on["stack"]
        .as_str()
        .expect("expected backtrace stack when include_error_stack=true");
    assert!(!stack_on.is_empty() && stack_on.len() <= MAX_ERROR_STACK_LENGTH);

    // With include_error_stack=false, error.stack is omitted while type and cause remain intact.
    let store_off = MemorySinkStore::default();
    let logger_off = New(
        Config::test("checkout")
            .with_sink(SinkConfig::Memory(store_off.clone()))
            .with_include_error_stack(false),
    );
    let mut ctx_off = logger_off.start_event(Params::new("payment.charge"));
    logger_off
        .finish_error(&mut ctx_off, &err)
        .expect("finish_error with stack disabled");
    let payload_off: Value =
        serde_json::from_str(&logger_off.emit(&ctx_off).expect("emit")).expect("json");
    let err_off = payload_off["error"].as_object().expect("error object");
    assert!(err_off["type"]
        .as_str()
        .unwrap()
        .contains("PaymentGatewayError"));
    assert_eq!(err_off["cause"], "tcp dial timeout");
    assert!(
        !err_off.contains_key("stack"),
        "expected error.stack to be omitted when include_error_stack=false"
    );

    // Plain &str and String continue to compile and work.
    let mut ctx_str = logger_off.start_event(Params::new("plain.str"));
    logger_off
        .finish_error(&mut ctx_str, "plain message")
        .expect("finish_error &str");
    let mut ctx_string = logger_off.start_event(Params::new("plain.string"));
    logger_off
        .finish_error(&mut ctx_string, String::from("owned message"))
        .expect("finish_error String");
}

#[test]
fn multibyte_stack_truncation_and_custom_error_extractor() {
    let multibyte_stack = "フレーム🚀\n".repeat(4000);
    let err = PaymentGatewayError {
        message: "multibyte boom",
        source: RootDialError("root cause"),
    };

    let store = MemorySinkStore::default();
    let stack_for_extractor = multibyte_stack.clone();
    let logger = New(
        Config::test("checkout")
            .with_sink(SinkConfig::Memory(store))
            .with_include_error_stack(true)
            .with_error_extractor(Arc::new(move |e| {
                ErrorInfo::new("CustomExtracted", e.to_string())
                    .with_code("CUSTOM_CODE")
                    .with_retriable(true)
                    .with_cause(e.source().map(|s| s.to_string()).unwrap_or_default())
                    .with_stack(stack_for_extractor.clone())
            })),
    );

    let mut ctx = logger.start_event(Params::new("payment.charge"));
    logger
        .finish_error(&mut ctx, &err)
        .expect("finish_error custom extractor");
    let payload: Value = serde_json::from_str(&logger.emit(&ctx).expect("emit")).expect("json");
    let err_obj = payload["error"].as_object().expect("error object");
    assert_eq!(err_obj["type"], "CustomExtracted");
    assert_eq!(err_obj["code"], "CUSTOM_CODE");
    assert_eq!(err_obj["retriable"], true);
    assert_eq!(err_obj["cause"], "root cause");
    let stack = err_obj["stack"].as_str().expect("stack");
    assert!(!stack.is_empty() && stack.len() <= MAX_ERROR_STACK_LENGTH);
}
