use crate::config::SinkConfig;
use crate::core::client::CollectorHttpClient;
use crate::generated::spec_contract::{
    self, clamp_retry_delay_ms, parse_collector_response_value, CollectorClassification,
};
use crate::internal::retry::RetryPolicy;
use base64::Engine as _;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::env;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::Duration;
use time::format_description::well_known::Rfc2822;
use time::OffsetDateTime;

/// Callback for collector ack/nack responses.
pub type CollectorAckHandler = Box<dyn Fn(&Value) + Send + Sync>;

/// Delivery settings sourced from `SinkConfig::HttpBatch`.
#[derive(Clone, Debug)]
struct HttpSinkOptions {
    timeout_ms: u64,
    max_retries: u32,
    base_delay_ms: u64,
    max_delay_ms: u64,
    enable_compression: bool,
    max_batch_bytes: usize,
    headers: BTreeMap<String, String>,
}

impl Default for HttpSinkOptions {
    fn default() -> Self {
        Self {
            timeout_ms: spec_contract::DEFAULT_TIMEOUT_MS,
            max_retries: spec_contract::DEFAULT_MAX_RETRIES,
            base_delay_ms: spec_contract::DEFAULT_BASE_DELAY_MS,
            max_delay_ms: spec_contract::DEFAULT_MAX_DELAY_MS,
            enable_compression: spec_contract::DEFAULT_COMPRESSION,
            max_batch_bytes: 256 * 1024,
            headers: BTreeMap::new(),
        }
    }
}

/// Global paused sink registry.
fn paused_sinks() -> &'static Mutex<HashSet<String>> {
    static PAUSED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    PAUSED.get_or_init(|| Mutex::new(HashSet::new()))
}

fn sink_key(sink: &SinkConfig) -> String {
    match sink {
        // `Memory`'s Debug renders the contents of the shared event buffer, which
        // changes on every write/clear and is identical for two distinct empty
        // stores. Key instead on the buffer's address: it is stable across content
        // changes, distinct per store, and shared by clones of the same store.
        SinkConfig::Memory(store) => {
            format!("Memory({:p})", std::sync::Arc::as_ptr(&store.events))
        }
        // Every other variant is immutable configuration data, so its Debug output
        // is a stable identity for the lifetime of the sink.
        other => format!("{other:?}"),
    }
}

pub fn pause_sink(sink: &SinkConfig) {
    paused_sinks().lock().unwrap().insert(sink_key(sink));
}

pub fn resume_sink(sink: &SinkConfig) {
    paused_sinks().lock().unwrap().remove(&sink_key(sink));
}

pub fn is_sink_paused(sink: &SinkConfig) -> bool {
    paused_sinks().lock().unwrap().contains(&sink_key(sink))
}

pub fn sink_queue_size(sink: &SinkConfig) -> usize {
    match sink {
        SinkConfig::Memory(store) => store.len(),
        _ => 0,
    }
}

pub fn sink_health(sink: &SinkConfig) -> bool {
    match sink {
        SinkConfig::HttpBatch {
            endpoint,
            timeout_ms,
            api_key,
            basic_username,
            basic_password,
            insecure,
            ..
        } => {
            let auth = (
                api_key.as_deref(),
                basic_username.as_deref(),
                basic_password.as_deref(),
                *insecure,
            );
            let client = collector_http_client(endpoint, auth);
            let auth_headers = collector_auth_headers(&client);
            if validate_http_sink_endpoint(endpoint, !auth_headers.is_empty()).is_err() {
                return false;
            }
            let url = format!("{}/healthz", endpoint.trim_end_matches('/'));
            let mut request = crate::core::client::HTTPRequest::new("GET", &url);
            for (name, value) in auth_headers {
                request = request.with_header(name, value);
            }
            crate::core::client::HTTPClient::with_timeout_ms(*timeout_ms)
                .send(&request)
                .map(|r| r.status_code < 500)
                .unwrap_or(false)
        }
        _ => true,
    }
}

pub fn write_sink(sink: &SinkConfig, encoded: &str) -> io::Result<()> {
    if is_sink_paused(sink) {
        return Err(io::Error::other("sink is paused"));
    }
    write_sink_with_ack(sink, encoded, None)
}

pub fn write_sink_with_ack(
    sink: &SinkConfig,
    encoded: &str,
    ack: Option<&CollectorAckHandler>,
) -> io::Result<()> {
    match sink {
        SinkConfig::Stdout => {
            println!("{encoded}");
            Ok(())
        }
        SinkConfig::Stderr => {
            eprintln!("{encoded}");
            Ok(())
        }
        SinkConfig::File(path) => {
            // Global mutex to prevent concurrent file writes from corrupting data
            static FILE_WRITE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();
            let _guard = FILE_WRITE_LOCK
                .get_or_init(|| Mutex::new(()))
                .lock()
                .unwrap();
            let mut file = OpenOptions::new().create(true).append(true).open(path)?;
            writeln!(file, "{encoded}")
        }
        SinkConfig::Memory(store) => {
            store.events.lock().unwrap().push(encoded.to_string());
            Ok(())
        }
        SinkConfig::Noop => Ok(()),
        SinkConfig::HttpBatch {
            endpoint,
            ndjson,
            api_key,
            basic_username,
            basic_password,
            headers,
            insecure,
            timeout_ms,
            max_retries,
            enable_compression,
            max_batch_bytes,
        } => {
            let auth = (
                api_key.as_deref(),
                basic_username.as_deref(),
                basic_password.as_deref(),
                *insecure,
            );
            let options = HttpSinkOptions {
                timeout_ms: if *timeout_ms == 0 {
                    spec_contract::DEFAULT_TIMEOUT_MS
                } else {
                    *timeout_ms
                },
                max_retries: *max_retries,
                base_delay_ms: spec_contract::DEFAULT_BASE_DELAY_MS,
                max_delay_ms: spec_contract::DEFAULT_MAX_DELAY_MS,
                enable_compression: *enable_compression,
                max_batch_bytes: *max_batch_bytes,
                headers: headers.clone(),
            };
            if *ndjson {
                post_http_ndjson_with_ack(endpoint, &[encoded.to_string()], ack, auth, &options)
            } else {
                post_http_batch_with_ack(endpoint, &[encoded.to_string()], ack, auth, &options)
            }
        }
    }
}

pub fn write_batch_sink(sink: &SinkConfig, encoded_events: &[String]) -> io::Result<()> {
    if is_sink_paused(sink) {
        return Err(io::Error::other("sink is paused"));
    }
    write_batch_sink_with_ack(sink, encoded_events, None)
}

pub fn write_batch_sink_with_ack(
    sink: &SinkConfig,
    encoded_events: &[String],
    ack: Option<&CollectorAckHandler>,
) -> io::Result<()> {
    write_batch_sink_with_delays(
        sink,
        encoded_events,
        ack,
        spec_contract::DEFAULT_BASE_DELAY_MS,
        spec_contract::DEFAULT_MAX_DELAY_MS,
    )
}

pub(crate) fn write_batch_sink_with_delays(
    sink: &SinkConfig,
    encoded_events: &[String],
    ack: Option<&CollectorAckHandler>,
    base_delay_ms: u64,
    max_delay_ms: u64,
) -> io::Result<()> {
    match sink {
        SinkConfig::HttpBatch {
            endpoint,
            ndjson,
            api_key,
            basic_username,
            basic_password,
            headers,
            insecure,
            timeout_ms,
            max_retries,
            enable_compression,
            max_batch_bytes,
        } => {
            let auth = (
                api_key.as_deref(),
                basic_username.as_deref(),
                basic_password.as_deref(),
                *insecure,
            );
            let options = HttpSinkOptions {
                timeout_ms: if *timeout_ms == 0 {
                    spec_contract::DEFAULT_TIMEOUT_MS
                } else {
                    *timeout_ms
                },
                max_retries: *max_retries,
                base_delay_ms,
                max_delay_ms,
                enable_compression: *enable_compression,
                max_batch_bytes: *max_batch_bytes,
                headers: headers.clone(),
            };
            for chunk in batch_chunks(encoded_events, options.max_batch_bytes) {
                if *ndjson {
                    post_http_ndjson_with_ack(endpoint, &chunk, ack, auth, &options)?;
                } else {
                    post_http_batch_with_ack(endpoint, &chunk, ack, auth, &options)?;
                }
            }
            Ok(())
        }
        _ => {
            for encoded in encoded_events {
                write_sink_with_ack(sink, encoded, ack)?;
            }
            Ok(())
        }
    }
}

pub fn flush_sink(sink: &SinkConfig) -> io::Result<()> {
    match sink {
        SinkConfig::Stdout => io::stdout().flush(),
        SinkConfig::Stderr => io::stderr().flush(),
        SinkConfig::File(_)
        | SinkConfig::Memory(_)
        | SinkConfig::Noop
        | SinkConfig::HttpBatch { .. } => Ok(()),
    }
}

pub fn close_sink(sink: &SinkConfig) -> io::Result<()> {
    flush_sink(sink)
}

fn post_http_batch_with_ack(
    endpoint: &str,
    encoded_events: &[String],
    ack: Option<&CollectorAckHandler>,
    auth: (Option<&str>, Option<&str>, Option<&str>, bool),
    options: &HttpSinkOptions,
) -> io::Result<()> {
    let mut client = collector_http_client(endpoint, auth);
    if options.timeout_ms > 0 {
        client.timeout_ms = options.timeout_ms;
    }
    let auth_headers = collector_auth_headers(&client);
    validate_http_sink_endpoint(endpoint, !auth_headers.is_empty()).map_err(io::Error::other)?;
    let payload = client
        .try_envelope(encoded_events)
        .map_err(|err| io::Error::other(format!("collector envelope build failed: {err}")))?;
    client
        .validate_envelope(&payload)
        .map_err(|err| io::Error::other(format!("collector envelope validation failed: {err}")))?;
    let body = serde_json::to_vec(&payload)
        .map_err(|err| io::Error::other(format!("serialize collector payload: {err}")))?;

    let (payload, compressed) = encode_http_body(body, options.enable_compression)?;

    let mut request = ureq::post(endpoint).set("Content-Type", "application/json");
    if compressed {
        request = request.set("Content-Encoding", "gzip");
    }
    request = request.timeout(std::time::Duration::from_millis(client.timeout_ms));

    for (name, value) in &options.headers {
        request = request.set(name, value);
    }
    for (name, value) in auth_headers {
        request = request.set(&name, &value);
    }
    let retry_policy = retry_policy_with_delays(
        options.max_retries,
        options.base_delay_ms,
        options.max_delay_ms,
    );

    for attempt in 1..=retry_policy.max_attempts {
        let request = request.clone();
        match request.send_bytes(&payload) {
            Ok(response) => {
                let status = response.status();
                let header_retry_after = parse_retry_after(response.header("Retry-After"));
                let raw = response.into_string().map_err(|err| {
                    io::Error::other(format!("collector response read failed: {err}"))
                })?;
                notify_ack(ack, &raw);
                match classify_collector_response(status, &raw) {
                    Ok(()) => return Ok(()),
                    Err(CollectorOutcome::Retryable(_detail, body_retry_after))
                        if attempt < retry_policy.max_attempts =>
                    {
                        sleep_before_retry(
                            &retry_policy,
                            attempt,
                            body_retry_after.or(header_retry_after),
                        );
                        continue;
                    }
                    Err(CollectorOutcome::Retryable(detail, _))
                    | Err(CollectorOutcome::Permanent(detail)) => {
                        return Err(io::Error::other(format!(
                            "collector rejected batch: status={status} {detail}"
                        )));
                    }
                }
            }
            Err(ureq::Error::Status(status, response)) => {
                let header_retry_after = parse_retry_after(response.header("Retry-After"));
                let raw = response.into_string().map_err(|err| {
                    io::Error::other(format!("collector response read failed: {err}"))
                })?;
                notify_ack(ack, &raw);
                match classify_collector_response(status, &raw) {
                    Ok(()) => return Ok(()),
                    Err(CollectorOutcome::Retryable(_detail, body_retry_after))
                        if attempt < retry_policy.max_attempts =>
                    {
                        sleep_before_retry(
                            &retry_policy,
                            attempt,
                            body_retry_after.or(header_retry_after),
                        );
                        continue;
                    }
                    Err(CollectorOutcome::Retryable(detail, _))
                    | Err(CollectorOutcome::Permanent(detail)) => {
                        return Err(io::Error::other(format!(
                            "collector rejected batch: status={status} {detail}"
                        )));
                    }
                }
            }
            Err(ureq::Error::Transport(_err)) if attempt < retry_policy.max_attempts => {
                sleep_before_retry(&retry_policy, attempt, None);
                continue;
            }
            Err(ureq::Error::Transport(err)) => {
                return Err(io::Error::other(format!("collector request failed: {err}")));
            }
        }
    }

    Ok(())
}

fn retry_policy_with_delays(
    max_retries: u32,
    base_delay_ms: u64,
    max_delay_ms: u64,
) -> RetryPolicy {
    RetryPolicy {
        max_attempts: max_retries.saturating_add(1),
        base_delay: Duration::from_millis(base_delay_ms),
        max_delay: Duration::from_millis(max_delay_ms),
    }
}

/// Compress a request body only when compression is enabled for the sink.
fn encode_http_body(body: Vec<u8>, enable_compression: bool) -> io::Result<(Vec<u8>, bool)> {
    if !enable_compression {
        return Ok((body, false));
    }
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&body)?;
    Ok((encoder.finish()?, true))
}

/// Split encoded events into chunks that respect the configured batch byte limit.
/// The `+ 1` per event accounts for the comma/newline separating serialized events.
fn batch_chunks(encoded_events: &[String], max_batch_bytes: usize) -> Vec<Vec<String>> {
    let budget = max_batch_bytes.max(1);
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes = 0usize;
    for event in encoded_events {
        let size = event.len().saturating_add(1);
        if !current.is_empty() && current_bytes.saturating_add(size) > budget {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current.push(event.clone());
        current_bytes = current_bytes.saturating_add(size);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn notify_ack(ack: Option<&CollectorAckHandler>, raw: &str) {
    if let Some(handler) = ack {
        if let Ok(parsed) = serde_json::from_str::<Value>(raw) {
            handler(&parsed);
        }
    }
}

fn post_http_ndjson_with_ack(
    endpoint: &str,
    encoded_events: &[String],
    ack: Option<&CollectorAckHandler>,
    auth: (Option<&str>, Option<&str>, Option<&str>, bool),
    options: &HttpSinkOptions,
) -> io::Result<()> {
    let mut client = collector_http_client(endpoint, auth);
    if options.timeout_ms > 0 {
        client.timeout_ms = options.timeout_ms;
    }
    let auth_headers = collector_auth_headers(&client);
    validate_http_sink_endpoint(endpoint, !auth_headers.is_empty()).map_err(io::Error::other)?;
    let body = encoded_events.join("\n");
    let body_bytes = body.into_bytes();

    let (payload, compressed) = encode_http_body(body_bytes, options.enable_compression)?;

    let mut request = ureq::post(endpoint).set("Content-Type", "application/x-ndjson");
    if compressed {
        request = request.set("Content-Encoding", "gzip");
    }
    request = request.timeout(std::time::Duration::from_millis(client.timeout_ms));

    for (name, value) in &options.headers {
        request = request.set(name, value);
    }
    for (name, value) in auth_headers {
        request = request.set(&name, &value);
    }
    let retry_policy = retry_policy_with_delays(
        options.max_retries,
        options.base_delay_ms,
        options.max_delay_ms,
    );

    for attempt in 1..=retry_policy.max_attempts {
        let request = request.clone();
        match request.send_bytes(&payload) {
            Ok(response) => {
                let status = response.status();
                let header_retry_after = parse_retry_after(response.header("Retry-After"));
                let raw = response.into_string().map_err(|err| {
                    io::Error::other(format!("collector response read failed: {err}"))
                })?;
                notify_ack(ack, &raw);
                match classify_collector_response(status, &raw) {
                    Ok(()) => return Ok(()),
                    Err(CollectorOutcome::Retryable(_detail, body_retry_after))
                        if attempt < retry_policy.max_attempts =>
                    {
                        sleep_before_retry(
                            &retry_policy,
                            attempt,
                            body_retry_after.or(header_retry_after),
                        );
                        continue;
                    }
                    Err(CollectorOutcome::Retryable(detail, _))
                    | Err(CollectorOutcome::Permanent(detail)) => {
                        return Err(io::Error::other(format!(
                            "collector rejected ndjson: status={status} {detail}"
                        )));
                    }
                }
            }
            Err(ureq::Error::Status(status, response)) => {
                let header_retry_after = parse_retry_after(response.header("Retry-After"));
                let raw = response.into_string().map_err(|err| {
                    io::Error::other(format!("collector response read failed: {err}"))
                })?;
                notify_ack(ack, &raw);
                match classify_collector_response(status, &raw) {
                    Ok(()) => return Ok(()),
                    Err(CollectorOutcome::Retryable(_detail, body_retry_after))
                        if attempt < retry_policy.max_attempts =>
                    {
                        sleep_before_retry(
                            &retry_policy,
                            attempt,
                            body_retry_after.or(header_retry_after),
                        );
                        continue;
                    }
                    Err(CollectorOutcome::Retryable(detail, _))
                    | Err(CollectorOutcome::Permanent(detail)) => {
                        return Err(io::Error::other(format!(
                            "collector rejected ndjson: status={status} {detail}"
                        )));
                    }
                }
            }
            Err(ureq::Error::Transport(_err)) if attempt < retry_policy.max_attempts => {
                sleep_before_retry(&retry_policy, attempt, None);
                continue;
            }
            Err(ureq::Error::Transport(err)) => {
                return Err(io::Error::other(format!("collector request failed: {err}")));
            }
        }
    }

    Ok(())
}

enum CollectorOutcome {
    Retryable(String, Option<Duration>),
    Permanent(String),
}

fn classify_collector_response(status: u16, raw: &str) -> Result<(), CollectorOutcome> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        if (200..300).contains(&status) {
            return Ok(());
        }
        if spec_contract::RETRYABLE_HTTP_STATUSES.contains(&status) {
            return Err(CollectorOutcome::Retryable(
                format!("status={status}"),
                None,
            ));
        }
        return Err(CollectorOutcome::Permanent(format!("status={status}")));
    }
    let parsed_value: Value = match serde_json::from_str(trimmed) {
        Ok(val) => val,
        Err(err) => {
            if (200..300).contains(&status) {
                return Err(CollectorOutcome::Permanent(format!(
                    "collector response decode failed: {err}"
                )));
            }
            let snippet: String = trimmed.chars().take(512).collect();
            if spec_contract::RETRYABLE_HTTP_STATUSES.contains(&status) {
                return Err(CollectorOutcome::Retryable(
                    format!("status={status}: {snippet}"),
                    None,
                ));
            }
            return Err(CollectorOutcome::Permanent(format!(
                "status={status}: {snippet}"
            )));
        }
    };
    let ack = match parse_collector_response_value(&parsed_value) {
        Ok(ack) => ack,
        Err(err) => {
            if (200..300).contains(&status) {
                return Err(CollectorOutcome::Permanent(format!(
                    "collector response decode failed: {err}"
                )));
            }
            let snippet: String = trimmed.chars().take(512).collect();
            if spec_contract::RETRYABLE_HTTP_STATUSES.contains(&status) {
                return Err(CollectorOutcome::Retryable(
                    format!("status={status}: {snippet}"),
                    None,
                ));
            }
            return Err(CollectorOutcome::Permanent(format!(
                "status={status}: {snippet}"
            )));
        }
    };
    let body_retry_after = ack.retry_after_ms.map(Duration::from_millis);

    match spec_contract::classify_collector_response(status, &ack) {
        CollectorClassification::Success => Ok(()),
        CollectorClassification::Retryable(detail) => {
            Err(CollectorOutcome::Retryable(detail, body_retry_after))
        }
        CollectorClassification::Permanent(detail) => Err(CollectorOutcome::Permanent(detail)),
    }
}

fn sleep_before_retry(policy: &RetryPolicy, attempt: u32, retry_after: Option<Duration>) {
    let raw_delay = retry_after.unwrap_or_else(|| policy.delay(attempt));
    let clamped_ms = clamp_retry_delay_ms(
        raw_delay.as_millis().min(u64::MAX as u128) as u64,
        policy.max_delay.as_millis().min(u64::MAX as u128) as u64,
    );
    thread::sleep(Duration::from_millis(clamped_ms));
}

fn parse_retry_after(value: Option<&str>) -> Option<Duration> {
    let raw = value?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(seconds) = raw.parse::<f64>() {
        if seconds.is_finite() {
            return Some(Duration::from_millis((seconds.max(0.0) * 1000.0) as u64));
        }
    }
    let parsed = OffsetDateTime::parse(raw, &Rfc2822).ok()?;
    let now = OffsetDateTime::now_utc();
    if parsed <= now {
        return Some(Duration::ZERO);
    }
    Some(Duration::from_secs((parsed - now).whole_seconds() as u64))
}

/// Reject embedded URL userinfo on all HTTP sink requests and require TLS for
/// non-loopback hosts whenever credentials are attached.
fn validate_http_sink_endpoint(endpoint: &str, has_credentials: bool) -> Result<(), String> {
    let trimmed = endpoint.trim();
    if let Some((_, rest)) = trimmed.split_once("://") {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        if authority.contains('@') {
            return Err("collector credentials must not be embedded in the endpoint URL".into());
        }
    }
    if has_credentials {
        crate::core::client::validate_credentialed_endpoint(trimmed)?;
    }
    Ok(())
}

/// Auth headers for a collector request, shared by the write and health paths.
fn collector_auth_headers(client: &CollectorHttpClient) -> Vec<(String, String)> {
    if let Some(api_key) = client.api_key.as_deref() {
        let value = if client.auth_header.eq_ignore_ascii_case("authorization") {
            format!("Bearer {api_key}")
        } else {
            api_key.to_string()
        };
        vec![(client.auth_header.clone(), value)]
    } else if let (Some(username), Some(password)) = (
        client.basic_username.as_deref(),
        client.basic_password.as_deref(),
    ) {
        let token =
            base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
        vec![(client.auth_header.clone(), format!("Basic {token}"))]
    } else {
        Vec::new()
    }
}

fn collector_http_client(
    endpoint: &str,
    auth: (Option<&str>, Option<&str>, Option<&str>, bool),
) -> CollectorHttpClient {
    let (api_key, basic_username, basic_password, insecure) = auth;
    let mut client = CollectorHttpClient::new(endpoint.to_string()).with_insecure(insecure);
    if let Some(api_key) = api_key.filter(|value| !value.is_empty()) {
        client = client.with_api_key(api_key.to_string());
    } else if let Ok(api_key) = env::var("LOZA_COLLECTOR_API_KEY") {
        let api_key = api_key.trim();
        if !api_key.is_empty() {
            client = client.with_api_key(api_key.to_string());
        }
    }
    if let (Some(username), Some(password)) = (basic_username, basic_password) {
        client = client.with_basic_auth(username.to_string(), password.to_string());
    }
    if let Ok(header) = env::var("LOZA_COLLECTOR_API_KEY_HEADER") {
        let header = header.trim();
        if !header.is_empty() {
            client.auth_header = header.to_string();
        }
    }
    client
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MemorySinkStore;
    use flate2::read::GzDecoder;
    use std::io::Read;

    fn memory_sink() -> SinkConfig {
        SinkConfig::Memory(MemorySinkStore::new())
    }

    #[test]
    fn distinct_empty_memory_sinks_do_not_share_pause_state() {
        let a = memory_sink();
        let b = memory_sink();

        // Before the fix both rendered as the same Debug string, so pausing `a`
        // also paused the unrelated sink `b`.
        assert_ne!(sink_key(&a), sink_key(&b));

        pause_sink(&a);
        assert!(is_sink_paused(&a));
        assert!(!is_sink_paused(&b));

        resume_sink(&a);
        assert!(!is_sink_paused(&a));
    }

    #[test]
    fn memory_sink_pause_state_survives_buffer_changes() {
        let sink = memory_sink();
        pause_sink(&sink);

        let key_before = sink_key(&sink);
        write_sink_with_ack(&sink, "event-1", None).unwrap();
        assert_eq!(key_before, sink_key(&sink));
        assert!(is_sink_paused(&sink));

        if let SinkConfig::Memory(store) = &sink {
            store.clear();
        }
        assert_eq!(key_before, sink_key(&sink));
        assert!(is_sink_paused(&sink));
        assert!(write_sink(&sink, "blocked").is_err());

        resume_sink(&sink);
        assert!(!is_sink_paused(&sink));
    }

    #[test]
    fn cloned_memory_sink_shares_pause_state() {
        let sink = memory_sink();
        let clone = sink.clone();
        assert_eq!(sink_key(&sink), sink_key(&clone));

        pause_sink(&sink);
        assert!(is_sink_paused(&clone));

        resume_sink(&clone);
        assert!(!is_sink_paused(&sink));
    }

    #[test]
    fn retry_policy_uses_configured_retry_count() {
        let base_delay_ms = spec_contract::DEFAULT_BASE_DELAY_MS;
        let max_delay_ms = spec_contract::DEFAULT_MAX_DELAY_MS;
        assert_eq!(
            retry_policy_with_delays(5, base_delay_ms, max_delay_ms).max_attempts,
            6
        );
        assert_eq!(
            retry_policy_with_delays(3, base_delay_ms, max_delay_ms).max_attempts,
            4
        );
        assert_eq!(
            retry_policy_with_delays(1, base_delay_ms, max_delay_ms).max_attempts,
            2
        );
        // Zero retries must still perform a single delivery attempt.
        assert_eq!(
            retry_policy_with_delays(0, base_delay_ms, max_delay_ms).max_attempts,
            1
        );
    }

    #[test]
    fn compression_is_applied_only_when_enabled() {
        let original = br#"{"event":"checkout"}"#.to_vec();

        let (plain, compressed) = encode_http_body(original.clone(), false).unwrap();
        assert!(!compressed);
        assert_eq!(plain, original);

        let (zipped, compressed) = encode_http_body(original.clone(), true).unwrap();
        assert!(compressed);
        assert_ne!(zipped, original);
        let mut decoded = Vec::new();
        GzDecoder::new(&zipped[..])
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(decoded, original);
    }

    #[test]
    fn batch_chunks_respect_max_batch_bytes() {
        let events = vec!["aaaa".to_string(), "bbbb".to_string(), "cccc".to_string()];
        // Each event costs len + 1 = 5 bytes; two fit exactly into a 10-byte budget.
        assert_eq!(
            batch_chunks(&events, 10),
            vec![
                vec![events[0].clone(), events[1].clone()],
                vec![events[2].clone()],
            ]
        );
        assert_eq!(
            batch_chunks(&events, 1),
            vec![
                vec![events[0].clone()],
                vec![events[1].clone()],
                vec![events[2].clone()],
            ]
        );
        assert!(batch_chunks(&[], 100).is_empty());
    }

    #[test]
    fn write_sink_and_write_batch_sink_reject_remote_plaintext_and_embedded_userinfo() {
        let encoded = r#"{"event":"checkout.paid","service":"checkout"}"#;
        for (endpoint, ndjson) in [
            ("http://collector.example.com/events", false),
            ("HTTP://collector.example.com/events", false),
            ("http://collector.example.com/events", true),
        ] {
            let sink = SinkConfig::HttpBatch {
                endpoint: endpoint.to_string(),
                api_key: Some("lz_sec_live_secret".to_string()),
                basic_username: None,
                basic_password: None,
                insecure: true,
                timeout_ms: 500,
                max_batch_bytes: 256 * 1024,
                max_retries: 1,
                enable_compression: false,
                ndjson,
                headers: std::collections::BTreeMap::new(),
            };
            let err = write_sink(&sink, encoded)
                .expect_err("write_sink must reject remote plaintext credentials");
            assert!(
                err.to_string().contains("credentialed HTTP requires TLS"),
                "unexpected write_sink error for {endpoint}: {err}"
            );
            let batch_err = write_batch_sink(&sink, &[encoded.to_string()])
                .expect_err("write_batch_sink must reject remote plaintext credentials");
            assert!(
                batch_err
                    .to_string()
                    .contains("credentialed HTTP requires TLS"),
                "unexpected write_batch_sink error for {endpoint}: {batch_err}"
            );
            assert!(!sink_health(&sink));
        }

        let embedded = SinkConfig::HttpBatch {
            endpoint: "http://user:pass@localhost:9308/events".to_string(),
            api_key: None,
            basic_username: None,
            basic_password: None,
            insecure: false,
            timeout_ms: 500,
            max_batch_bytes: 256 * 1024,
            max_retries: 1,
            enable_compression: false,
            ndjson: false,
            headers: std::collections::BTreeMap::new(),
        };
        let err = write_sink(&embedded, encoded)
            .expect_err("write_sink must reject embedded URL userinfo");
        assert!(
            err.to_string().contains("credentials must not be embedded"),
            "unexpected embedded userinfo error: {err}"
        );
        assert!(!sink_health(&embedded));
    }
}
