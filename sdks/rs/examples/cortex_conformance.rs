use loza::cortex::{CortexClient, Remediation, RemediationFeedback};
use serde_json::{json, Value};

fn get_arg(args: &[String], flag: &str) -> String {
    let idx = args
        .iter()
        .position(|a| a == flag)
        .unwrap_or_else(|| panic!("missing argument {flag}"));
    args.get(idx + 1)
        .cloned()
        .unwrap_or_else(|| panic!("missing value for {flag}"))
}

fn run_result<F>(f: F) -> Value
where
    F: FnOnce() -> std::io::Result<Value>,
{
    match f() {
        Ok(val) => json!({ "ok": true, "value": val }),
        Err(err) => json!({ "ok": false, "error": err.to_string() }),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let url = get_arg(&args, "--url");
    let unhealthy_url = get_arg(&args, "--unhealthy-url");
    let malformed_url = get_arg(&args, "--malformed-url");
    let api_key = get_arg(&args, "--api-key");

    let client = CortexClient::new(&url).with_api_key(&api_key);
    let unauth_client = CortexClient::new(&url);
    let bearer_client = CortexClient::new(&url)
        .with_auth_header("Authorization")
        .with_api_key(&api_key);
    let unhealthy_client = CortexClient::new(&unhealthy_url).with_api_key(&api_key);
    let malformed_client = CortexClient::new(&malformed_url).with_api_key(&api_key);

    let results = json!({
        "health_ok": { "ok": true, "value": client.health() },
        "ready_ok": { "ok": true, "value": client.ready() },
        "health_unhealthy_503": { "ok": true, "value": unhealthy_client.health() },
        "ready_unhealthy_503": { "ok": true, "value": unhealthy_client.ready() },
        "health_malformed_json": { "ok": true, "value": malformed_client.health() },
        "ready_malformed_legacy": { "ok": true, "value": malformed_client.ready() },
        "metrics_authenticated": run_result(|| Ok(json!(client.metrics()?))),
        "metrics_unauthenticated": run_result(|| Ok(json!(unauth_client.metrics()?))),
        "bearer_auth_health": { "ok": true, "value": bearer_client.health() },
        "reconstruct": run_result(|| {
            let ctx = client.reconstruct("inc-100", "fast")?;
            Ok(json!({ "incident_id": ctx.incident_id, "confidence": ctx.confidence }))
        }),
        "reconstruct_incident_mode": run_result(|| {
            let ctx = client.reconstruct_incident("inc-100", "deep")?;
            Ok(json!({ "incident_id": ctx.incident_id, "confidence": ctx.confidence }))
        }),
        "similar_incidents_limit": run_result(|| {
            let items = client.similar_incidents("inc-100", 2)?;
            Ok(json!({ "count": items.len() }))
        }),
        "service_graph_canonical": run_result(|| {
            let graph = client.service_graph("checkout", 2)?;
            Ok(json!({ "nodes": graph.nodes.len(), "edges": graph.edges.len() }))
        }),
        "incident_graph_canonical": run_result(|| {
            let graph = client.incident_graph("inc-100", 3)?;
            Ok(json!({ "nodes": graph.nodes.len(), "edges": graph.edges.len() }))
        }),
        "record_remediation_204": run_result(|| {
            client.record_remediation(&Remediation {
                incident_id: "inc-100".to_string(),
                action: "rollback".to_string(),
                ..Default::default()
            })?;
            Ok(json!(true))
        }),
        "record_feedback_200_empty": run_result(|| {
            client.record_feedback(&RemediationFeedback {
                remediation_id: "rem-1".to_string(),
                incident_id: "inc-100".to_string(),
                outcome: "success".to_string(),
                ..Default::default()
            })?;
            Ok(json!(true))
        }),
        "ingest_batch_202": run_result(|| {
            client.ingest_batch(&[json!({
                "event_id": "e1",
                "event": "test",
                "kind": "event",
                "service": "checkout"
            })])?;
            Ok(json!(true))
        }),
        "reject_insecure_http_with_key": {
            "ok": true,
            "value": CortexClient::new("http://cortex.example:9308")
                .with_api_key(&api_key)
                .validate()
                .is_err()
        },
        "reject_non_http_scheme": {
            "ok": true,
            "value": CortexClient::new("ftp://cortex.example").validate().is_err()
        },
        "reject_embedded_credentials": {
            "ok": true,
            "value": CortexClient::new("https://user:pass@cortex.example").validate().is_err()
        }
    });

    println!("{results}");
}
