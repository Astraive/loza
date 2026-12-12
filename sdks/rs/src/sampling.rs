use crate::{config::SamplerConfig, EventContext};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug)]
struct TokenBucketState {
    tokens: f64,
    last: Instant,
}

/// Thread-safe token-bucket rate limiter that refills at `rate / window`
/// with capacity `max(rate, 1.0)`.
#[derive(Debug)]
pub struct TokenBucket {
    rate: f64,
    window: Duration,
    state: Mutex<TokenBucketState>,
}

impl TokenBucket {
    pub fn new(rate: f64, window: Duration) -> Self {
        let initial_tokens = if rate.is_finite() && rate > 0.0 && window > Duration::ZERO {
            rate
        } else {
            0.0
        };
        Self {
            rate,
            window,
            state: Mutex::new(TokenBucketState {
                tokens: initial_tokens,
                last: Instant::now(),
            }),
        }
    }

    pub fn allow(&self) -> bool {
        if !self.rate.is_finite() || self.rate <= 0.0 || self.window <= Duration::ZERO {
            return false;
        }
        let mut state = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(state.last).as_secs_f64();
        state.last = now;

        let capacity = self.rate.max(1.0);
        let refill = elapsed * (self.rate / self.window.as_secs_f64());
        state.tokens = (state.tokens + refill).min(capacity);
        if state.tokens < 1.0 {
            return false;
        }
        state.tokens -= 1.0;
        true
    }
}

/// Runtime-compiled sampler holding stateful token buckets for `SampleRateLimited`.
pub enum CompiledSampler {
    All,
    None,
    Any(Vec<CompiledSampler>),
    AllOf(Vec<CompiledSampler>),
    Not(Box<CompiledSampler>),
    Errors,
    SlowRequests(u128),
    StatusCodes(Vec<u16>),
    Routes(Vec<String>),
    Users(Vec<String>),
    Tenants(Vec<String>),
    FeatureFlag(String, Value),
    SampleRandom(f64),
    SampleRateLimited(TokenBucket),
    SampleByHeader(String, String),
    Custom(Arc<dyn Fn(&EventContext) -> bool + Send + Sync>),
}

impl CompiledSampler {
    pub fn compile(cfg: &SamplerConfig) -> Self {
        match cfg {
            SamplerConfig::All => Self::All,
            SamplerConfig::None => Self::None,
            SamplerConfig::Any(samplers) => Self::Any(samplers.iter().map(Self::compile).collect()),
            SamplerConfig::AllOf(samplers) => {
                Self::AllOf(samplers.iter().map(Self::compile).collect())
            }
            SamplerConfig::Not(sampler) => Self::Not(Box::new(Self::compile(sampler))),
            SamplerConfig::Errors => Self::Errors,
            SamplerConfig::SlowRequests(ms) => Self::SlowRequests(*ms),
            SamplerConfig::StatusCodes(codes) => Self::StatusCodes(codes.clone()),
            SamplerConfig::Routes(routes) => Self::Routes(routes.clone()),
            SamplerConfig::Users(ids) => Self::Users(ids.clone()),
            SamplerConfig::Tenants(ids) => Self::Tenants(ids.clone()),
            SamplerConfig::FeatureFlag(name, value) => {
                Self::FeatureFlag(name.clone(), value.clone())
            }
            SamplerConfig::SampleRandom(rate) => Self::SampleRandom(*rate),
            SamplerConfig::SampleRateLimited(rate, window) => {
                Self::SampleRateLimited(TokenBucket::new(*rate, *window))
            }
            SamplerConfig::SampleByHeader(header, value) => {
                Self::SampleByHeader(header.clone(), value.clone())
            }
            SamplerConfig::Custom(f) => Self::Custom(f.clone()),
        }
    }

    pub fn should_sample(&self, event: &EventContext) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Any(samplers) => samplers.iter().any(|s| s.should_sample(event)),
            Self::AllOf(samplers) => samplers.iter().all(|s| s.should_sample(event)),
            Self::Not(sampler) => !sampler.should_sample(event),
            Self::Errors => event.outcome.as_deref() == Some("error") || event.error.is_some(),
            Self::SlowRequests(ms) => event.duration_ms.unwrap_or_default() >= *ms,
            Self::StatusCodes(codes) => event
                .status_code
                .map(|c| codes.contains(&c))
                .unwrap_or(false),
            Self::Routes(routes) => event
                .route
                .as_ref()
                .map(|route| routes.contains(route))
                .unwrap_or(false),
            Self::Users(ids) => event
                .user
                .get("id")
                .and_then(Value::as_str)
                .map(|id| ids.iter().any(|wanted| wanted == id))
                .unwrap_or(false),
            Self::Tenants(ids) => event
                .tenant
                .get("id")
                .and_then(Value::as_str)
                .map(|id| ids.iter().any(|wanted| wanted == id))
                .unwrap_or(false),
            Self::FeatureFlag(name, value) => event
                .attrs
                .get("feature")
                .and_then(Value::as_object)
                .and_then(|feature| feature.get(name))
                .map(|candidate| candidate == value)
                .unwrap_or(false),
            Self::SampleRandom(rate) => {
                let bounded = (*rate).clamp(0.0, 1.0);
                fastrand::f64() < bounded
            }
            Self::SampleRateLimited(bucket) => bucket.allow(),
            Self::Custom(f) => f(event),
            Self::SampleByHeader(header, value) => match_header(event, header, value),
        }
    }
}

fn match_header(event: &EventContext, header: &str, value: &str) -> bool {
    let normalized = header.to_lowercase().replace('_', "-");
    let keys = [
        format!("http.header.{normalized}"),
        format!("http.headers.{normalized}"),
        normalized,
    ];
    let want = value.trim();
    keys.iter().any(|key| {
        lookup_attr_string(event, key).is_some_and(|got| {
            if want.is_empty() {
                !got.trim().is_empty()
            } else {
                got.split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case(want))
            }
        })
    })
}

pub fn should_sample(event: &EventContext, sampler: &SamplerConfig) -> bool {
    match sampler {
        SamplerConfig::All => true,
        SamplerConfig::None => false,
        SamplerConfig::Any(samplers) => {
            samplers.iter().any(|sampler| should_sample(event, sampler))
        }
        SamplerConfig::AllOf(samplers) => {
            samplers.iter().all(|sampler| should_sample(event, sampler))
        }
        SamplerConfig::Not(sampler) => !should_sample(event, sampler),
        SamplerConfig::Errors => event.outcome.as_deref() == Some("error") || event.error.is_some(),
        SamplerConfig::SlowRequests(ms) => event.duration_ms.unwrap_or_default() >= *ms,
        SamplerConfig::StatusCodes(codes) => event
            .status_code
            .map(|c| codes.contains(&c))
            .unwrap_or(false),
        SamplerConfig::Routes(routes) => event
            .route
            .as_ref()
            .map(|route| routes.contains(route))
            .unwrap_or(false),
        SamplerConfig::Users(ids) => event
            .user
            .get("id")
            .and_then(Value::as_str)
            .map(|id| ids.iter().any(|wanted| wanted == id))
            .unwrap_or(false),
        SamplerConfig::Tenants(ids) => event
            .tenant
            .get("id")
            .and_then(Value::as_str)
            .map(|id| ids.iter().any(|wanted| wanted == id))
            .unwrap_or(false),
        SamplerConfig::FeatureFlag(name, value) => event
            .attrs
            .get("feature")
            .and_then(Value::as_object)
            .and_then(|feature| feature.get(name))
            .map(|candidate| candidate == value)
            .unwrap_or(false),
        SamplerConfig::SampleRandom(rate) => {
            let bounded = (*rate).clamp(0.0, 1.0);
            fastrand::f64() < bounded
        }
        SamplerConfig::SampleRateLimited(rate, window) => {
            if *rate <= 0.0 || *window <= Duration::ZERO {
                return false;
            }
            // Simple rate limit: allow events at roughly rate/window frequency
            // (Note: This is a simplified approximation; actual token-bucket tracking would require state)
            // `as_millis()` truncates sub-millisecond windows to 0, which would make
            // `rate / 0.0` evaluate to +infinity and sample every event. Compute the
            // window as a fractional number of milliseconds to keep the precision and
            // clamp the resulting probability to the valid [0, 1] range.
            let window_ms = window.as_secs_f64() * 1000.0;
            let rate_per_ms = (*rate / window_ms).clamp(0.0, 1.0);
            fastrand::f64() < rate_per_ms
        }
        SamplerConfig::Custom(f) => f(event),
        SamplerConfig::SampleByHeader(header, value) => {
            let normalized = header.to_lowercase().replace('_', "-");
            let keys = [
                format!("http.header.{normalized}"),
                format!("http.headers.{normalized}"),
                normalized.clone(),
            ];
            let want = value.trim();
            keys.iter().any(|key| {
                lookup_attr_string(event, key).is_some_and(|got| {
                    if want.is_empty() {
                        !got.trim().is_empty()
                    } else {
                        got.split(',')
                            .any(|part| part.trim().eq_ignore_ascii_case(want))
                    }
                })
            })
        }
    }
}

fn lookup_attr_string(event: &EventContext, key: &str) -> Option<String> {
    // Check in http group first
    if let Some(val) = event.http.get(key).and_then(Value::as_str) {
        return Some(val.to_string());
    }
    // Check in attrs
    if let Some(val) = event.attrs.get(key).and_then(Value::as_str) {
        return Some(val.to_string());
    }
    // Check nested keys with dot-separated paths
    let parts: Vec<&str> = key.splitn(2, '.').collect();
    if parts.len() == 2 {
        let group = event.attrs.get(parts[0]).and_then(Value::as_object);
        if let Some(obj) = group {
            if let Some(val) = obj.get(parts[1]).and_then(Value::as_str) {
                return Some(val.to_string());
            }
        }
    }
    None
}
