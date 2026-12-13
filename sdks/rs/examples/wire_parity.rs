use loza::{Attr, Config, New, Params, SinkConfig};
use serde_json::{json, Map, Value};

fn build_deep_value(levels: usize) -> Value {
    let mut cur = Value::String("leaf".to_string());
    for i in (2..=levels).rev() {
        let mut m = Map::new();
        m.insert(format!("l{i}"), cur);
        cur = Value::Object(m);
    }
    cur
}

fn silent_dev_cfg() -> Config {
    let mut cfg = Config::dev("parity-svc");
    cfg.sinks = vec![SinkConfig::Noop];
    cfg
}

fn main() {
    let def = Config::dev("parity-svc");

    // 1. Identical HTTP + timing fixture
    let http_logger = New(silent_dev_cfg());
    let mut params = Params::new("http.request");
    params.kind = "http".to_string();
    params.method = Some("POST".to_string());
    params.path = Some("/v1/orders".to_string());
    params.route = Some("/v1/orders/:id".to_string());
    params.status_code = Some(201);

    let mut ev = http_logger.start_event(params);
    ev.checkpoint_with_attrs("validated", &[Attr::new("step_tag", "ok")]);
    let proc = ev.start_process("db_query");
    proc.finish(
        &mut ev,
        &[Attr::new("status_code", 200), Attr::new("table", "orders")],
    );
    let tmr = ev.start_timer("serialize");
    tmr.stop(&mut ev, &[Attr::new("format", "json")]);
    let grp = ev.start_group("checkout");
    grp.finish(&mut ev, &[Attr::new("stage", "final")]);
    let _ = ev.finish("success");
    let http_raw = http_logger.emit(&ev).unwrap_or_default();

    // 2. Field truncation (> 4096 bytes)
    let trunc_logger = New(silent_dev_cfg());
    let mut trunc_ev = trunc_logger.start_event(Params::new("field.trunc"));
    trunc_logger.set(&mut trunc_ev, "big_field", "a".repeat(5000));
    let _ = trunc_ev.finish("success");
    let trunc_raw = trunc_logger.emit(&trunc_ev).unwrap_or_default();

    // 3. Depth cap (12 levels -> <= 8)
    let depth_logger = New(silent_dev_cfg());
    let mut depth_ev = depth_logger.start_event(Params::new("depth.cap"));
    depth_logger.set(&mut depth_ev, "deep", build_deep_value(12));
    let _ = depth_ev.finish("success");
    let depth_raw = depth_logger.emit(&depth_ev).unwrap_or_default();

    // 4. Oversized event with default drop_oversized_events=true
    let drop_logger = New(silent_dev_cfg());
    let mut drop_ev = drop_logger.start_event(Params::new("oversized.drop"));
    for i in 0..25 {
        drop_logger.set(&mut drop_ev, format!("k{i}"), "x".repeat(4000));
    }
    let _ = drop_ev.finish("success");
    let (drop_emitted, drop_err) = match drop_logger.emit(&drop_ev) {
        Ok(s) => (usize::from(!s.is_empty()), false),
        Err(_) => (0, true),
    };

    // 5. Oversized event with drop_oversized_events=false
    let mut nodrop_cfg = silent_dev_cfg();
    nodrop_cfg.security.drop_oversized_events = false;
    let nodrop_logger = New(nodrop_cfg);
    let mut nodrop_ev = nodrop_logger.start_event(Params::new("oversized.nodrop"));
    for i in 0..25 {
        nodrop_logger.set(&mut nodrop_ev, format!("k{i}"), "x".repeat(4000));
    }
    let _ = nodrop_ev.finish("success");
    let (nodrop_emitted, nodrop_err) = match nodrop_logger.emit(&nodrop_ev) {
        Ok(s) => (usize::from(!s.is_empty()), false),
        Err(_) => (0, true),
    };

    // 6. Rust strict mode accepts notice level and agent / ai kinds
    let mut strict_cfg = silent_dev_cfg();
    strict_cfg.strict = true;
    let strict_logger = New(strict_cfg);
    let mut agent_params = Params::new("agent.run");
    agent_params.kind = "agent".to_string();
    agent_params.level = "notice".to_string();
    let mut agent_ev = strict_logger.start_event(agent_params);
    let _ = agent_ev.finish("success");
    let agent_ok = strict_logger
        .emit(&agent_ev)
        .map(|s| !s.is_empty())
        .unwrap_or(false);

    let mut ai_params = Params::new("ai.completion");
    ai_params.kind = "ai".to_string();
    ai_params.level = "notice".to_string();
    let mut ai_ev = strict_logger.start_event(ai_params);
    let _ = ai_ev.finish("success");
    let ai_ok = strict_logger
        .emit(&ai_ev)
        .map(|s| !s.is_empty())
        .unwrap_or(false);

    let out = json!({
        "defaults": {
            "max_event_bytes": def.max_event_bytes,
            "max_field_bytes": def.security.max_field_bytes,
            "max_attrs_depth": def.security.max_attrs_depth,
            "drop_oversized_events": def.security.drop_oversized_events,
        },
        "http_timing_raw": http_raw,
        "field_truncation_raw": trunc_raw,
        "depth_cap_raw": depth_raw,
        "oversized_drop": {
            "emitted_count": drop_emitted,
            "returned_error": drop_err,
        },
        "oversized_no_drop": {
            "emitted_count": nodrop_emitted,
            "returned_error": nodrop_err,
        },
        "rust_strict_enum_ok": agent_ok && ai_ok,
    });
    println!("{out}");
}
