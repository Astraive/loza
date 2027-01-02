use std::env;
use std::process;

use loza::core::client::{CollectorHttpClient, HTTPClient, HTTPRequest};
use serde_json::json;

fn get_arg(args: &[String], flag: &str) -> String {
    args.iter()
        .position(|a| a == flag)
        .and_then(|idx| args.get(idx + 1))
        .cloned()
        .unwrap_or_default()
}

fn assert_ok(label: &str, res: Result<loza::core::client::CollectorResponse, String>) {
    match res {
        Ok(resp) if (200..300).contains(&resp.status_code) => {}
        Ok(resp) => {
            eprintln!(
                "rust conformance failed at {label}: unexpected status {} body={}",
                resp.status_code, resp.body
            );
            process::exit(1);
        }
        Err(err) => {
            eprintln!("rust conformance failed at {label}: {err}");
            process::exit(1);
        }
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let url = get_arg(&args, "--url");
    let collector = get_arg(&args, "--collector");
    if url.is_empty() {
        eprintln!("missing --url");
        process::exit(2);
    }

    let mut client = CollectorHttpClient::new(format!("{}/events", url))
        .with_timeout_ms(5000)
        .with_service("conformance");
    if !collector.is_empty() {
        client = client.with_collector(collector);
    }

    // Public routes
    assert_ok("health", client.health());
    assert_ok("ready", client.ready());
    assert_ok("version", client.version());

    // Data routes
    assert_ok("status", client.status());
    let encoded = vec![json!({
        "schema_version": "v1",
        "event_version": "v1",
        "event_id": "evt_1",
        "timestamp": "2026-05-24T00:00:00Z",
        "service": "conformance",
        "event": "conformance.event",
        "kind": "event",
        "level": "info",
        "outcome": "success",
        "event_state": "finished"
    })
    .to_string()];
    assert_ok("ingest", client.ingest(&encoded));
    assert_ok("validate", client.validate(&encoded));
    assert_ok("query", client.query("select 1"));
    if let Err(err) = client.query_lql(
        "service = 'conformance'",
        std::collections::HashMap::new(),
        10,
    ) {
        eprintln!("rust conformance failed at query_lql: {err}");
        process::exit(1);
    }
    assert_ok("tail", client.tail(5));
    assert_ok("delete", client.delete("evt_1"));
    assert_ok("delete_by_tenant", client.delete_by_tenant("ten_1"));
    assert_ok("delete_by_user", client.delete_by_user("usr_1"));
    assert_ok("keys_create", client.keys_create("conformance-key"));
    assert_ok("keys_revoke", client.keys_revoke("key_1"));
    assert_ok("keys_rotate", client.keys_rotate("key_1"));
    assert_ok("sinks_list", client.sinks_list());
    assert_ok(
        "policy_validate",
        client.policy_validate(&json!({"sample_rate": 1.0})),
    );
    assert_ok(
        "schema_check",
        client.schema_check(&json!({"event": "conformance.event"})),
    );

    // Global routes
    assert_ok("replay", client.replay(&["evt_1".to_string()]));
    assert_ok("dlq_list", client.dlq_list(5));
    assert_ok("dlq_read", client.dlq_read("dlq_1"));
    assert_ok("dlq_replay", client.dlq_replay(&["dlq_1".to_string()]));
    assert_ok("dlq_replay_all", client.dlq_replay_all());
    assert_ok("sinks_test", client.sinks_test("stdout"));
    assert_ok(
        "schema_publish",
        client.schema_publish(&json!({"schema": "v1"})),
    );
    assert_ok(
        "retention_apply",
        client.retention_apply(&json!({"days": 7})),
    );

    // Verify 5xx error is surfaced (not silently treated as 200)
    let raw_http = HTTPClient::with_timeout_ms(5000);
    let fail_req = HTTPRequest::new(
        "POST",
        format!("{}/__conformance/fail-next?status=500", url),
    );
    raw_http
        .send(&fail_req)
        .expect("trigger fail-next on conformance router");
    match client.query("select 1") {
        Ok(resp) if resp.status_code == 500 => {}
        Err(_) => {}
        Ok(resp) => {
            eprintln!(
                "rust conformance failed: expected 500 error on query, got status {}",
                resp.status_code
            );
            process::exit(1);
        }
    }
}
