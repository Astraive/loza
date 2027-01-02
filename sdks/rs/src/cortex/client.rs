use std::io::{self, Read};
use std::time::Duration;

use crate::generated::cortex_contract::{
    CORTEX_BEARER_AUTH_HEADER, CORTEX_BEARER_AUTH_PREFIX, CORTEX_DEFAULT_AUTH_HEADER,
    CORTEX_DEFAULT_ENDPOINT, CORTEX_DEFAULT_TIMEOUT_MS, CORTEX_HEALTH_EXPECTED_BODY,
    CORTEX_HEALTH_PATH, CORTEX_INGEST_BATCH_PATH, CORTEX_LOOPBACK_HOSTS, CORTEX_MAX_RESPONSE_BYTES,
    CORTEX_METRICS_PATH, CORTEX_READY_EXPECTED_STATUS, CORTEX_READY_PATH, CORTEX_RECONSTRUCT_PATH,
    CORTEX_RECORD_FEEDBACK_PATH, CORTEX_RECORD_REMEDIATION_PATH,
};

use super::normalize::{
    normalize_graph_nodes, normalize_incident_context, normalize_remediation,
    normalize_remediation_feedback,
};
use super::schema::{GraphView, IncidentContext, Remediation, RemediationFeedback};
use super::validate::{
    validate_graph_view, validate_incident_context, validate_remediation,
    validate_remediation_feedback,
};

/// Client for the Cortex incident intelligence API.
///
/// Provides methods for incident reconstruction, graph queries,
/// similar incident lookup, and remediation recording.
pub struct CortexClient {
    endpoint: String,
    api_key: Option<String>,
    auth_header: String,
    timeout: Duration,
    max_response_bytes: usize,
    endpoint_err: Option<String>,
}

impl CortexClient {
    pub fn new(endpoint: impl Into<String>) -> Self {
        let raw = endpoint.into();
        let trimmed = raw.trim().trim_end_matches('/');
        let normalized = if trimmed.is_empty() {
            CORTEX_DEFAULT_ENDPOINT.to_string()
        } else {
            trimmed.to_string()
        };
        let endpoint_err = validate_endpoint(&normalized, false).err();
        Self {
            endpoint: normalized,
            api_key: None,
            auth_header: CORTEX_DEFAULT_AUTH_HEADER.to_string(),
            timeout: Duration::from_millis(CORTEX_DEFAULT_TIMEOUT_MS),
            max_response_bytes: CORTEX_MAX_RESPONSE_BYTES,
            endpoint_err,
        }
    }

    /// Return any endpoint or security configuration error on the client.
    pub fn validate(&self) -> io::Result<()> {
        if let Some(err) = &self.endpoint_err {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, err.clone()));
        }
        Ok(())
    }

    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        let key = api_key.into();
        let has_key = !key.is_empty();
        self.api_key = if has_key { Some(key) } else { None };
        self.endpoint_err = validate_endpoint(&self.endpoint, has_key).err();
        self
    }

    pub fn with_auth_header(mut self, header: impl Into<String>) -> Self {
        let header = header.into();
        if !header.trim().is_empty() {
            self.auth_header = header.trim().to_string();
        }
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_max_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_response_bytes = max_bytes.max(1);
        self
    }

    fn apply_auth(&self, request: ureq::Request) -> ureq::Request {
        if let Some(key) = &self.api_key {
            if self
                .auth_header
                .eq_ignore_ascii_case(CORTEX_BEARER_AUTH_HEADER)
                && !key
                    .to_ascii_lowercase()
                    .starts_with(&CORTEX_BEARER_AUTH_PREFIX.to_ascii_lowercase())
            {
                return request.set(
                    &self.auth_header,
                    &format!("{CORTEX_BEARER_AUTH_PREFIX}{key}"),
                );
            }
            return request.set(&self.auth_header, key);
        }
        request
    }

    /// Build a request path from caller-supplied segments and query pairs.
    ///
    /// Each segment is percent-encoded as a single URL path segment, so reserved
    /// characters such as `?`, `#`, `/` and `.` cannot inject query parameters
    /// or traverse the path (e.g. via `../`). Query values are encoded with the
    /// standard form encoder. The returned string always starts with `/`.
    fn encoded_path(segments: &[&str], query: &[(&str, &str)]) -> String {
        let mut path = String::new();
        for segment in segments {
            path.push('/');
            match *segment {
                "." => path.push_str("%2E"),
                ".." => path.push_str("%2E%2E"),
                _ => path.push_str(&crate::config::percent_encode_path_segment(segment)),
            }
        }
        if path.is_empty() {
            path.push('/');
        }
        if !query.is_empty() {
            path.push('?');
            for (i, (key, value)) in query.iter().enumerate() {
                if i > 0 {
                    path.push('&');
                }
                path.push_str(&form_urlencode(key));
                path.push('=');
                path.push_str(&form_urlencode(value));
            }
        }
        path
    }

    fn get_bytes(&self, path: &str) -> io::Result<(u16, Vec<u8>)> {
        self.validate()?;
        let url = format!("{}{}", self.endpoint, path);
        let request = self.apply_auth(ureq::get(&url).timeout(self.timeout));
        let response = request.call().map_err(io_err)?;
        let status = response.status();
        let bytes = read_bounded_bytes(response, self.max_response_bytes)?;
        Ok((status, bytes))
    }

    fn get(&self, path: &str) -> io::Result<serde_json::Value> {
        let (_status, bytes) = self.get_bytes(path)?;
        let body: serde_json::Value = serde_json::from_slice(&bytes).map_err(io_err)?;
        Ok(body)
    }

    fn post(&self, path: &str, body: &serde_json::Value) -> io::Result<serde_json::Value> {
        self.validate()?;
        let url = format!("{}{}", self.endpoint, path);
        let request = self.apply_auth(
            ureq::post(&url)
                .set("Content-Type", "application/json")
                .timeout(self.timeout),
        );
        let response = request.send_json(body).map_err(io_err)?;
        let bytes = read_bounded_bytes(response, self.max_response_bytes)?;
        if bytes.iter().all(|b| b.is_ascii_whitespace()) {
            return Ok(serde_json::Value::Null);
        }
        let resp_body: serde_json::Value = serde_json::from_slice(&bytes).map_err(io_err)?;
        Ok(resp_body)
    }

    /// Check if cortex is healthy.
    pub fn health(&self) -> bool {
        self.get_bytes(CORTEX_HEALTH_PATH)
            .ok()
            .and_then(|(status, bytes)| {
                if status != 200 {
                    return None;
                }
                String::from_utf8(bytes)
                    .ok()
                    .map(|text| text.trim() == CORTEX_HEALTH_EXPECTED_BODY)
            })
            .unwrap_or(false)
    }

    /// Check if cortex is ready to accept requests.
    pub fn ready(&self) -> bool {
        self.get_bytes(CORTEX_READY_PATH)
            .ok()
            .and_then(|(status, bytes)| {
                if status != 200 {
                    return None;
                }
                let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
                Some(
                    value.get("status").and_then(|s| s.as_str())
                        == Some(CORTEX_READY_EXPECTED_STATUS),
                )
            })
            .unwrap_or(false)
    }

    /// Fetch Prometheus metrics from cortex.
    pub fn metrics(&self) -> io::Result<String> {
        let (_status, bytes) = self.get_bytes(CORTEX_METRICS_PATH)?;
        String::from_utf8(bytes).map_err(io_err)
    }

    fn post_incident_context(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> io::Result<IncidentContext> {
        let resp = self.post(path, body)?;
        let mut ctx: IncidentContext = serde_json::from_value(resp).map_err(io_err)?;
        normalize_incident_context(&mut ctx);
        validate_incident_context(&ctx).map_err(io_err)?;
        Ok(ctx)
    }

    /// Reconstruct an incident timeline with root cause analysis.
    pub fn reconstruct(&self, incident_id: &str, mode: &str) -> io::Result<IncidentContext> {
        let body = serde_json::json!({
            "incident_id": incident_id,
            "mode": mode,
        });
        self.post_incident_context(CORTEX_RECONSTRUCT_PATH, &body)
    }

    /// Reconstruct an incident using the URL-param variant.
    pub fn reconstruct_incident(
        &self,
        incident_id: &str,
        mode: &str,
    ) -> io::Result<IncidentContext> {
        let query: Vec<(&str, &str)> = if mode.trim().is_empty() {
            Vec::new()
        } else {
            vec![("mode", mode)]
        };
        let path = Self::encoded_path(&["incidents", incident_id, "reconstruct"], &query);
        let body = serde_json::json!({"mode": mode});
        self.post_incident_context(&path, &body)
    }

    /// Fetch the dependency graph for a service.
    pub fn service_graph(&self, service: &str, depth: u32) -> io::Result<GraphView> {
        let depth = depth.to_string();
        let path = Self::encoded_path(&["graph", "service", service], &[("depth", &depth)]);
        let resp = self.get(&path)?;
        let mut graph: GraphView = serde_json::from_value(resp).map_err(io_err)?;
        normalize_graph_nodes(&mut graph.nodes);
        validate_graph_view(&graph).map_err(io_err)?;
        Ok(graph)
    }

    /// Fetch the graph for a specific incident.
    pub fn incident_graph(&self, incident_id: &str, depth: u32) -> io::Result<GraphView> {
        let depth = depth.to_string();
        let path = Self::encoded_path(&["graph", "incident", incident_id], &[("depth", &depth)]);
        let resp = self.get(&path)?;
        let mut graph: GraphView = serde_json::from_value(resp).map_err(io_err)?;
        normalize_graph_nodes(&mut graph.nodes);
        validate_graph_view(&graph).map_err(io_err)?;
        Ok(graph)
    }

    /// Record a remediation action taken for an incident.
    pub fn record_remediation(&self, remediation: &Remediation) -> io::Result<()> {
        let mut normalized = remediation.clone();
        normalize_remediation(&mut normalized);
        validate_remediation(&normalized).map_err(io_err)?;
        let body = serde_json::json!({
            "remediation_id": normalized.remediation_id,
            "incident_id": normalized.incident_id,
            "action": normalized.action,
            "timestamp": normalized.timestamp,
            "operator": normalized.operator,
            "attributes": normalized.attributes,
        });
        self.post(CORTEX_RECORD_REMEDIATION_PATH, &body)?;
        Ok(())
    }

    /// Record feedback on whether a remediation was successful.
    pub fn record_feedback(&self, feedback: &RemediationFeedback) -> io::Result<()> {
        let mut normalized = feedback.clone();
        normalize_remediation_feedback(&mut normalized);
        validate_remediation_feedback(&normalized).map_err(io_err)?;
        let body = serde_json::json!({
            "feedback_id": normalized.feedback_id,
            "remediation_id": normalized.remediation_id,
            "incident_id": normalized.incident_id,
            "outcome": normalized.outcome,
            "time_to_resolve_seconds": normalized.time_to_resolve_seconds,
            "timestamp": normalized.timestamp,
            "notes": normalized.notes,
        });
        self.post(CORTEX_RECORD_FEEDBACK_PATH, &body)?;
        Ok(())
    }

    /// Find incidents similar to the given one.
    pub fn similar_incidents(
        &self,
        incident_id: &str,
        limit: usize,
    ) -> io::Result<Vec<serde_json::Value>> {
        let mut body = serde_json::json!({
            "incident_id": incident_id,
            "mode": "fast",
        });
        if limit > 0 {
            body["limit"] = serde_json::json!(limit);
        }
        let ctx = self.post_incident_context(CORTEX_RECONSTRUCT_PATH, &body)?;
        let mut similar = ctx.similar_incidents.unwrap_or_default();
        if limit > 0 && similar.len() > limit {
            similar.truncate(limit);
        }
        Ok(similar)
    }

    /// Ingest a batch of events directly into cortex.
    pub fn ingest_batch(&self, events: &[serde_json::Value]) -> io::Result<()> {
        let body = serde_json::json!({"events": events});
        self.post(CORTEX_INGEST_BATCH_PATH, &body)?;
        Ok(())
    }
}

fn read_bounded_bytes(response: ureq::Response, max_bytes: usize) -> io::Result<Vec<u8>> {
    let mut reader = response
        .into_reader()
        .take((max_bytes as u64).saturating_add(1));
    let mut buf = Vec::new();
    reader.read_to_end(&mut buf)?;
    if buf.len() > max_bytes {
        return Err(io::Error::other(format!(
            "cortex client error: response exceeds {max_bytes} bytes"
        )));
    }
    Ok(buf)
}

fn is_loopback_host(hostname: &str) -> bool {
    let host = hostname
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    CORTEX_LOOPBACK_HOSTS.iter().any(|allowed| *allowed == host)
}

fn validate_endpoint(endpoint: &str, has_api_key: bool) -> Result<(), String> {
    let trimmed = endpoint.trim();
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return Err("cortex: URL must use HTTP(S)".to_string());
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err("cortex: URL must use HTTP(S)".to_string());
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err("cortex: endpoint must include a host".to_string());
    }
    if authority.contains('@') {
        return Err("cortex: credentials must not be embedded in the URL".to_string());
    }
    let host = if let Some(ipv6) = authority.strip_prefix('[') {
        ipv6.split(']').next().unwrap_or_default()
    } else {
        authority.split(':').next().unwrap_or_default()
    };
    if host.is_empty() {
        return Err("cortex: endpoint must include a host".to_string());
    }
    if has_api_key && scheme.eq_ignore_ascii_case("http") && !is_loopback_host(host) {
        return Err(
            "cortex: API keys require HTTPS (HTTP is allowed only for loopback hosts)".to_string(),
        );
    }
    Ok(())
}

fn form_urlencode(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for &byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'*' => {
                encoded.push(byte as char);
            }
            b' ' => encoded.push('+'),
            _ => {
                encoded.push('%');
                encoded.push(HEX[(byte >> 4) as usize] as char);
                encoded.push(HEX[(byte & 0x0F) as usize] as char);
            }
        }
    }
    encoded
}

fn io_err<E: std::fmt::Display>(err: E) -> io::Error {
    io::Error::other(format!("cortex client error: {err}"))
}

#[cfg(test)]
mod tests {
    use super::CortexClient;

    #[test]
    fn encoded_path_leaves_ordinary_segments_and_query_untouched() {
        let path = CortexClient::encoded_path(&["incidents", "inc-123", "reconstruct"], &[]);
        assert_eq!(path, "/incidents/inc-123/reconstruct");

        let path = CortexClient::encoded_path(&["graph", "service", "api"], &[("depth", "1")]);
        assert_eq!(path, "/graph/service/api?depth=1");
    }

    #[test]
    fn encoded_path_prevents_query_injection() {
        let path =
            CortexClient::encoded_path(&["graph", "service", "x?admin=true"], &[("depth", "1")]);
        // Only our own `?depth=1` may introduce a query; the `?` in the
        // service value must be percent-encoded into the path segment.
        assert_eq!(
            path.matches('?').count(),
            1,
            "unexpected query separator: {path}"
        );
        assert!(path.contains("%3F"), "expected '?' to be encoded: {path}");
        assert!(path.ends_with("?depth=1"));
        assert!(!path.contains("?admin=true"));
    }

    #[test]
    fn encoded_path_prevents_fragment_and_ampersand_injection() {
        let path = CortexClient::encoded_path(&["incidents", "inc#frag&x=y", "reconstruct"], &[]);
        assert!(!path.contains('#'), "fragment must not be raw: {path}");
        assert!(path.contains("%23"), "expected '#' to be encoded: {path}");
        assert!(!path.contains('?'), "no query expected: {path}");
    }

    #[test]
    fn encoded_path_prevents_path_traversal() {
        let path =
            CortexClient::encoded_path(&["graph", "service", "../../admin"], &[("depth", "1")]);
        // Slashes inside a segment must be encoded so no extra path segments
        // (and thus no traversal) can be introduced.
        assert!(!path.contains("../"), "path traversal leaked: {path}");
        assert!(path.contains("%2F"), "expected '/' to be encoded: {path}");

        // A segment that is exactly ".." is also neutralised by the URL builder.
        let path = CortexClient::encoded_path(&["incidents", "..", "reconstruct"], &[]);
        assert!(!path.contains("/../"), "dot-dot traversal leaked: {path}");
        assert!(!path.starts_with("/reconstruct"));
    }

    #[test]
    fn encoded_path_encodes_query_values() {
        let path = CortexClient::encoded_path(&["graph", "service", "api"], &[("q", "a b&c")]);
        assert!(
            path.ends_with("?q=a+b%26c"),
            "query value not encoded: {path}"
        );
    }

    #[test]
    fn endpoint_validation_enforces_scheme_credentials_and_tls() {
        assert!(CortexClient::new("ftp://cortex.example")
            .validate()
            .is_err());
        assert!(CortexClient::new("https://user:pass@cortex.example")
            .validate()
            .is_err());
        assert!(CortexClient::new("http://cortex.example:9308")
            .with_api_key("secret")
            .validate()
            .is_err());
        assert!(CortexClient::new("http://127.0.0.1:9308")
            .with_api_key("secret")
            .validate()
            .is_ok());
        assert!(CortexClient::new("http://localhost:9308")
            .with_api_key("secret")
            .validate()
            .is_ok());
        assert!(CortexClient::new("https://cortex.example")
            .with_api_key("secret")
            .validate()
            .is_ok());
    }

    fn spawn_once_server(
        status: &'static str,
        content_type: &'static str,
        body: &'static str,
    ) -> (String, std::sync::mpsc::Receiver<String>) {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(req);
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        (format!("http://127.0.0.1:{}", addr.port()), rx)
    }

    #[test]
    fn health_and_ready_follow_canonical_contract() {
        let (url, rx) = spawn_once_server("200 OK", "text/plain", "OK");
        let client = CortexClient::new(&url).with_api_key("k1");
        assert!(client.health());
        let req = rx.recv().expect("request");
        assert!(req.to_ascii_lowercase().contains("x-api-key: k1"));

        let (url, _) = spawn_once_server("200 OK", "application/json", r#"{"status":"ok"}"#);
        assert!(!CortexClient::new(&url).health());

        let (url, _) = spawn_once_server(
            "200 OK",
            "application/json",
            r#"{"status":"ready","checks":{}}"#,
        );
        assert!(CortexClient::new(&url).ready());

        let (url, _) = spawn_once_server("200 OK", "application/json", r#"{"status":"ok"}"#);
        assert!(!CortexClient::new(&url).ready());

        let (url, _) = spawn_once_server(
            "503 Service Unavailable",
            "application/json",
            r#"{"status":"not_ready"}"#,
        );
        assert!(!CortexClient::new(&url).ready());
    }

    #[test]
    fn authorization_bearer_metrics_reconstruct_empty_post_and_cap() {
        let (url, rx) = spawn_once_server("200 OK", "text/plain", "cortex_up 1\n");
        let client = CortexClient::new(&url)
            .with_auth_header("Authorization")
            .with_api_key("tok-1");
        let metrics = client.metrics().expect("metrics");
        assert!(metrics.contains("cortex_up 1"));
        let req = rx.recv().expect("request");
        assert!(
            req.contains("Authorization: Bearer tok-1")
                || req.contains("authorization: Bearer tok-1")
        );

        let (url, rx) = spawn_once_server(
            "200 OK",
            "application/json",
            r#"{"incident_id":" inc-9 ","timestamp":"2026-01-01T00:00:00Z","confidence":1.5,"similar_incidents":[{"id":"a"},{"id":"b"},{"id":"c"}]}"#,
        );
        let ctx = CortexClient::new(&url)
            .reconstruct_incident("inc-9", "deep")
            .expect("reconstruct_incident");
        assert_eq!(ctx.incident_id, "inc-9");
        assert_eq!(ctx.confidence, 1.0);
        let req = rx.recv().expect("request");
        assert!(req.starts_with("POST /incidents/inc-9/reconstruct?mode=deep "));

        let (url, _) = spawn_once_server(
            "200 OK",
            "application/json",
            r#"{"incident_id":"inc-9","timestamp":"2026-01-01T00:00:00Z","similar_incidents":[{"id":"a"},{"id":"b"},{"id":"c"}]}"#,
        );
        let similar = CortexClient::new(&url)
            .similar_incidents("inc-9", 2)
            .expect("similar_incidents");
        assert_eq!(similar.len(), 2);

        let (url, _) = spawn_once_server("204 No Content", "text/plain", "");
        CortexClient::new(&url)
            .record_remediation(&crate::cortex::models::Remediation {
                incident_id: "inc-9".to_string(),
                action: "rollback".to_string(),
                ..Default::default()
            })
            .expect("204 empty body should succeed");

        let (url, _) = spawn_once_server("200 OK", "text/plain", "0123456789abcdef");
        let err = CortexClient::new(&url)
            .with_max_response_bytes(4)
            .metrics()
            .expect_err("oversized body should fail");
        assert!(err.to_string().contains("exceed"), "unexpected err: {err}");
    }
}
