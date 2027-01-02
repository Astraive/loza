use loza::core::ErrorInfo;
use loza::{Attr, Config, MemorySinkStore, Params, SinkConfig};
use serde_json::Value;

#[test]
fn emits_parent_span_id_and_independent_release() {
    let store = MemorySinkStore::new();
    let cfg = Config::test("checkout")
        .with_version("2.1.0")
        .with_release("rel-2026-04-12")
        .with_sink(SinkConfig::Memory(store.clone()));
    let logger = loza::New(cfg);

    let mut ctx =
        logger.start_event(Params::new("order.created").with_parent_id("1122334455667788"));
    ctx.trace_id = Some("0123456789abcdef0123456789abcdef".to_string());
    ctx.span_id = Some("abcdef0123456789".to_string());
    logger.finish(&mut ctx, "success").unwrap();
    let payload = logger.emit(&ctx).unwrap();
    let parsed: Value = serde_json::from_str(&payload).unwrap();

    assert_eq!(parsed["parent_span_id"], "1122334455667788");
    assert!(parsed.get("parent_id").is_none());
    assert_eq!(parsed["version"], "2.1.0");
    assert_eq!(parsed["release"], "rel-2026-04-12");
}

#[test]
fn error_info_retriable_is_tristate() {
    let unset = ErrorInfo::new("Err", "boom").to_map();
    assert!(!unset.contains_key("retriable"));

    let retriable_true = ErrorInfo::new("Err", "boom").with_retriable(true).to_map();
    assert_eq!(retriable_true.get("retriable"), Some(&Value::Bool(true)));

    let retriable_false = ErrorInfo::new("Err", "boom").with_retriable(false).to_map();
    assert_eq!(retriable_false.get("retriable"), Some(&Value::Bool(false)));
}

#[test]
fn processes_nest_custom_attrs_and_structured_errors() {
    let store = MemorySinkStore::new();
    let cfg = Config::test("checkout").with_sink(SinkConfig::Memory(store.clone()));
    let logger = loza::New(cfg);

    let mut ctx = logger.start_event(Params::new("order.process"));
    let p1 = ctx.start_process("db.query");
    p1.finish(
        &mut ctx,
        &[Attr::new("status_code", 200), Attr::new("table", "orders")],
    );

    let p2 = ctx.start_process("payment.charge");
    p2.finish_error(
        &mut ctx,
        "card declined",
        &[Attr::new("provider", "stripe")],
    );

    let p3 = ctx.start_process("noop");
    p3.finish(&mut ctx, &[]);

    logger.finish(&mut ctx, "success").unwrap();
    let payload = logger.emit(&ctx).unwrap();
    let parsed: Value = serde_json::from_str(&payload).unwrap();
    let procs = parsed["processes"].as_array().unwrap();
    assert_eq!(procs.len(), 3);

    assert_eq!(procs[0]["status_code"], 200);
    assert!(procs[0].get("table").is_none());
    assert_eq!(procs[0]["attrs"]["table"], "orders");

    assert_eq!(procs[1]["outcome"], "error");
    assert_eq!(procs[1]["error"]["message"], "card declined");
    assert!(procs[1].get("error_message").is_none());
    assert_eq!(procs[1]["attrs"]["provider"], "stripe");

    assert!(procs[2].get("attrs").is_none());
}
