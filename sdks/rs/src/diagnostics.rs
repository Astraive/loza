use std::io::{self, Write};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const DEFAULT_DIAGNOSTIC_INTERVAL: Duration = Duration::from_secs(30);
const MAX_DIAGNOSTIC_ERROR_LEN: usize = 256;

pub(crate) fn is_silent_errors_env() -> bool {
    std::env::var("LOZA_SILENT_ERRORS")
        .ok()
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

pub(crate) fn should_emit_stderr_diagnostics(environment: &str, silent: bool) -> bool {
    if silent || is_silent_errors_env() {
        return false;
    }
    !environment.trim().eq_ignore_ascii_case("test")
}

pub(crate) fn sanitize_diagnostic_error(error: &str) -> String {
    let mut msg = error.replace(['\r', '\n'], " ");
    msg = redact_auth_scheme(&msg, "Bearer ");
    msg = redact_auth_scheme(&msg, "Basic ");
    for env_key in ["LOZA_API_KEY", "LOZA_COLLECTOR_API_KEY"] {
        if let Ok(secret) = std::env::var(env_key) {
            let secret = secret.trim();
            if !secret.is_empty() {
                msg = msg.replace(secret, "<redacted>");
            }
        }
    }
    let trimmed = msg.trim();
    if trimmed.len() > MAX_DIAGNOSTIC_ERROR_LEN {
        let mut end = MAX_DIAGNOSTIC_ERROR_LEN;
        while !trimmed.is_char_boundary(end) && end > 0 {
            end -= 1;
        }
        format!("{}...", &trimmed[..end])
    } else {
        trimmed.to_string()
    }
}

fn redact_auth_scheme(input: &str, scheme_prefix: &str) -> String {
    let lower_scheme = scheme_prefix.to_ascii_lowercase();
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.to_ascii_lowercase().find(&lower_scheme) {
        let prefix_end = pos + scheme_prefix.len();
        result.push_str(&rest[..prefix_end]);
        let after = &rest[prefix_end..];
        let token_len = after
            .find(|c: char| c.is_whitespace() || c == ',' || c == ';')
            .unwrap_or(after.len());
        if token_len > 0 {
            result.push_str("<redacted>");
        }
        rest = &after[token_len..];
    }
    result.push_str(rest);
    result
}

pub(crate) fn diagnostic_remediation_hint(message: &str) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if lower.contains("401")
        || lower.contains("403")
        || lower.contains("unauthorized")
        || lower.contains("forbidden")
    {
        "check LOZA_API_KEY or collector authentication settings"
    } else if lower.contains("connection refused")
        || lower.contains("dns")
        || lower.contains("unreachable")
        || lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("failed to connect")
        || lower.contains("connect error")
    {
        "verify the collector is running and reachable"
    } else if lower.contains("429")
        || lower.contains("500")
        || lower.contains("502")
        || lower.contains("503")
        || lower.contains("504")
    {
        "collector is overloaded or unavailable; check collector health"
    } else {
        "configure a StatsHandler to handle delivery errors or set LOZA_SILENT_ERRORS=true to silence"
    }
}

struct DiagnosticsState {
    last_emitted: Option<Instant>,
    suppressed: u64,
}

pub(crate) struct StderrDiagnostics {
    environment: String,
    silent: bool,
    interval: Duration,
    state: Mutex<DiagnosticsState>,
}

impl StderrDiagnostics {
    pub(crate) fn new(environment: impl Into<String>, silent: bool) -> Self {
        Self::with_interval(environment, silent, DEFAULT_DIAGNOSTIC_INTERVAL)
    }

    pub(crate) fn with_interval(
        environment: impl Into<String>,
        silent: bool,
        interval: Duration,
    ) -> Self {
        Self {
            environment: environment.into(),
            silent,
            interval: if interval.is_zero() {
                DEFAULT_DIAGNOSTIC_INTERVAL
            } else {
                interval
            },
            state: Mutex::new(DiagnosticsState {
                last_emitted: None,
                suppressed: 0,
            }),
        }
    }

    pub(crate) fn format_if_due(&self, error: &str, now: Instant) -> Option<String> {
        if !should_emit_stderr_diagnostics(&self.environment, self.silent) {
            return None;
        }
        let suppressed = {
            let mut state = match self.state.lock() {
                Ok(guard) => guard,
                Err(_) => return None,
            };
            if let Some(last) = state.last_emitted {
                if now.saturating_duration_since(last) < self.interval {
                    state.suppressed = state.suppressed.saturating_add(1);
                    return None;
                }
            }
            let count = state.suppressed;
            state.suppressed = 0;
            state.last_emitted = Some(now);
            count
        };

        let summary = sanitize_diagnostic_error(error);
        let hint = diagnostic_remediation_hint(&summary);
        if suppressed > 0 {
            Some(format!(
                "[loza-rs] collector delivery failed: {summary} ({suppressed} failures suppressed since last warning; hint: {hint})"
            ))
        } else {
            Some(format!(
                "[loza-rs] collector delivery failed: {summary} (hint: {hint})"
            ))
        }
    }

    pub(crate) fn report(&self, error: &str) {
        if let Some(line) = self.format_if_due(error, Instant::now()) {
            let _ = writeln!(io::stderr(), "{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limits_and_formats_diagnostics_without_leaking_secrets() {
        let diag = StderrDiagnostics::with_interval("production", false, Duration::from_secs(30));
        let start = Instant::now();

        let first = diag
            .format_if_due(
                "http 401 unauthorized: Bearer lz_sec_live_secret_xyz",
                start,
            )
            .expect("first failure should emit immediately");
        assert!(first.contains("[loza-rs]"));
        assert!(first.contains("401"));
        assert!(first.contains("LOZA_API_KEY"));
        assert!(!first.contains("lz_sec_live_secret_xyz"));

        assert!(diag
            .format_if_due("http 401 unauthorized", start + Duration::from_secs(5))
            .is_none());
        assert!(diag
            .format_if_due("http 401 unauthorized", start + Duration::from_secs(15))
            .is_none());

        let second = diag
            .format_if_due("connection refused", start + Duration::from_secs(31))
            .expect("failure after 30s should emit");
        assert!(second.contains("2 failures suppressed"));
        assert!(second.contains("collector is running and reachable"));
    }

    #[test]
    fn suppresses_in_test_env_or_when_silent() {
        let now = Instant::now();
        let test_diag = StderrDiagnostics::new("test", false);
        assert!(test_diag.format_if_due("http 401", now).is_none());

        let silent_diag = StderrDiagnostics::new("production", true);
        assert!(silent_diag.format_if_due("http 401", now).is_none());
    }
}
