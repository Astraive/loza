use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::async_config::AsyncConfig;
use super::security::SecurityConfig;

/// Receives logger pipeline telemetry callbacks.
pub trait StatsHandler: Send + Sync {
    fn on_emit(&self, event: &crate::EventContext);
    fn on_drop(&self, reason: &str);
    fn on_error(&self, error: &str);
    /// Called when delivery fails. Default implementation delegates to on_error.
    fn on_delivery_failed(&self, _event: &crate::EventContext, error: &str) {
        self.on_error(error);
    }
    /// Called when collector returns ack/nack response. Default is no-op.
    fn on_collector_ack(
        &self,
        _acks: &[serde_json::Value],
        _errors: &[serde_json::Value],
        _request_id: &str,
        _deduped: u32,
    ) {
    }
}

/// Stable-v1 alias for handlers that care about explicit delivery failures.
pub trait DeliveryFailureHandler: StatsHandler {}

#[derive(Clone)]
pub struct Config {
    pub service: String,
    pub alias: String,
    pub version: String,
    pub environment: String,
    pub region: String,
    pub level: String,
    pub strict: bool,
    pub strict_mode: String,
    pub(crate) strict_mode_explicit: bool,
    pub(crate) strict_explicit: bool,
    pub(crate) duplicate_policy_explicit: bool,
    pub async_enabled: bool,
    pub collector_endpoint: String,
    pub collector_name: String,
    pub api_key: String,
    pub basic_username: Option<String>,
    pub basic_password: Option<String>,
    pub insecure: bool,
    pub duplicate_policy: String,
    pub max_event_bytes: usize,
    pub sampler: SamplerConfig,
    pub redactor: RedactorConfig,
    pub schema: SchemaConfig,
    pub sinks: Vec<SinkConfig>,
    pub stats_handler: Option<Arc<dyn StatsHandler>>,
    pub deployment_id: String,
    pub include_host: bool,
    pub panic_recovery: bool,
    pub security: SecurityConfig,
    pub async_config: AsyncConfig,
    pub timeout_ms: u64,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("service", &self.service)
            .field("alias", &self.alias)
            .field("version", &self.version)
            .field("environment", &self.environment)
            .field("level", &self.level)
            .field("strict", &self.strict)
            .field("strict_mode", &self.strict_mode)
            .field("collector_endpoint", &self.collector_endpoint)
            .field("collector_name", &self.collector_name)
            .field(
                "api_key",
                &(!self.api_key.is_empty()).then_some("<redacted>"),
            )
            .field(
                "basic_credentials",
                &self.basic_username.as_ref().map(|_| "<redacted>"),
            )
            .field("insecure", &self.insecure)
            .field("duplicate_policy", &self.duplicate_policy)
            .field("max_event_bytes", &self.max_event_bytes)
            .field("sinks", &self.sinks)
            .field(
                "stats_handler",
                &self.stats_handler.as_ref().map(|_| "Some(StatsHandler)"),
            )
            .field("deployment_id", &self.deployment_id)
            .field("include_host", &self.include_host)
            .field("panic_recovery", &self.panic_recovery)
            .field("security", &self.security)
            .field("async_config", &self.async_config)
            .finish()
    }
}
#[derive(Clone, Debug, Default)]
pub(crate) struct FileConfig {
    pub(crate) service: Option<String>,
    pub(crate) version: Option<String>,
    pub(crate) environment: Option<String>,
    pub(crate) region: Option<String>,
    pub(crate) level: Option<String>,
    pub(crate) strict: Option<bool>,
    pub(crate) strict_mode: Option<String>,
    pub(crate) async_enabled: Option<bool>,
    pub(crate) collector_url: Option<String>,
    pub(crate) collector_endpoint: Option<String>,
    pub(crate) collector_name: Option<String>,
    pub(crate) api_key: Option<String>,
    pub(crate) basic_username: Option<String>,
    pub(crate) basic_password: Option<String>,
    pub(crate) insecure: Option<bool>,
    pub(crate) duplicate_policy: Option<String>,
    pub(crate) max_event_bytes: Option<usize>,
    pub(crate) batch_size: Option<usize>,
    pub(crate) flush_interval: Option<u64>,
    pub(crate) max_buffer_size: Option<usize>,
    pub(crate) max_retries: Option<u32>,
    pub(crate) timeout: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct MemorySinkStore {
    pub(crate) events: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl MemorySinkStore {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }
    pub fn len(&self) -> usize {
        self.events.lock().unwrap().len()
    }
    pub fn is_empty(&self) -> bool {
        self.events.lock().unwrap().is_empty()
    }
    pub fn clear(&self) {
        self.events.lock().unwrap().clear();
    }
}

#[derive(Clone)]
pub enum SinkConfig {
    Stdout,
    Stderr,
    File(String),
    Memory(MemorySinkStore),
    Noop,
    HttpBatch {
        endpoint: String,
        api_key: Option<String>,
        basic_username: Option<String>,
        basic_password: Option<String>,
        headers: BTreeMap<String, String>,
        insecure: bool,
        timeout_ms: u64,
        max_batch_bytes: usize,
        max_retries: u32,
        enable_compression: bool,
        ndjson: bool,
    },
}

impl std::fmt::Debug for SinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stdout => f.write_str("Stdout"),
            Self::Stderr => f.write_str("Stderr"),
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Memory(store) => f.debug_tuple("Memory").field(store).finish(),
            Self::Noop => f.write_str("Noop"),
            Self::HttpBatch {
                endpoint,
                api_key,
                basic_username,
                basic_password: _basic_password,
                headers,
                insecure,
                timeout_ms,
                max_batch_bytes,
                max_retries,
                enable_compression,
                ndjson,
            } => f
                .debug_struct("HttpBatch")
                .field("endpoint", endpoint)
                .field("api_key", &api_key.as_ref().map(|_| "<redacted>"))
                .field(
                    "basic_credentials",
                    &basic_username.as_ref().map(|_| "<redacted>"),
                )
                .field("headers", headers)
                .field("insecure", insecure)
                .field("timeout_ms", timeout_ms)
                .field("max_batch_bytes", max_batch_bytes)
                .field("max_retries", max_retries)
                .field("enable_compression", enable_compression)
                .field("ndjson", ndjson)
                .finish(),
        }
    }
}

#[derive(Clone)]
pub enum SamplerConfig {
    All,
    None,
    Any(Vec<SamplerConfig>),
    AllOf(Vec<SamplerConfig>),
    Not(Box<SamplerConfig>),
    Errors,
    SlowRequests(u128),
    StatusCodes(Vec<u16>),
    Routes(Vec<String>),
    Users(Vec<String>),
    Tenants(Vec<String>),
    FeatureFlag(String, serde_json::Value),
    SampleRandom(f64),
    SampleRateLimited(f64, std::time::Duration),
    SampleByHeader(String, String),
    Custom(std::sync::Arc<dyn Fn(&crate::EventContext) -> bool + Send + Sync>),
}

impl std::fmt::Debug for SamplerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::All => write!(f, "All"),
            Self::None => write!(f, "None"),
            Self::Any(s) => f.debug_tuple("Any").field(s).finish(),
            Self::AllOf(s) => f.debug_tuple("AllOf").field(s).finish(),
            Self::Not(s) => f.debug_tuple("Not").field(s).finish(),
            Self::Errors => write!(f, "Errors"),
            Self::SlowRequests(ms) => f.debug_tuple("SlowRequests").field(ms).finish(),
            Self::StatusCodes(c) => f.debug_tuple("StatusCodes").field(c).finish(),
            Self::Routes(r) => f.debug_tuple("Routes").field(r).finish(),
            Self::Users(u) => f.debug_tuple("Users").field(u).finish(),
            Self::Tenants(t) => f.debug_tuple("Tenants").field(t).finish(),
            Self::FeatureFlag(n, v) => f.debug_tuple("FeatureFlag").field(n).field(v).finish(),
            Self::SampleRandom(r) => f.debug_tuple("SampleRandom").field(r).finish(),
            Self::SampleRateLimited(r, w) => f
                .debug_tuple("SampleRateLimited")
                .field(r)
                .field(w)
                .finish(),
            Self::SampleByHeader(h, v) => {
                f.debug_tuple("SampleByHeader").field(h).field(v).finish()
            }
            Self::Custom(_) => write!(f, "Custom(<fn>)"),
        }
    }
}

#[derive(Clone, Debug)]
pub enum RedactorConfig {
    Default,
    Keys(Vec<String>),
    HashKeys(Vec<String>),
    DropKeys(Vec<String>),
    MaskKeys(Vec<String>),
    AllowKeys(Vec<String>),
    /// Precompiled case-insensitive regex patterns matched against field keys.
    #[cfg(feature = "regex")]
    KeyPatterns(Vec<regex::Regex>),
    /// Precompiled case-sensitive regex patterns matched against string values.
    #[cfg(feature = "regex")]
    ValuePatterns(Vec<regex::Regex>),
    /// Legacy raw pattern strings (deprecated; compiled into ValuePatterns at logger init).
    Patterns(Vec<String>),
    /// Deferred syntax error from infallible pattern constructors, surfaced during config validation.
    InvalidPattern(String),
    Compose(Vec<RedactorConfig>),
    None,
}

impl RedactorConfig {
    pub fn validate(&self) -> Result<(), crate::errors::LozaError> {
        match self {
            Self::InvalidPattern(msg) => Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("redactor"),
                    "invalid_redaction_pattern",
                    msg.clone(),
                ),
            )),
            Self::Patterns(patterns) => {
                #[cfg(feature = "regex")]
                {
                    for pattern in patterns {
                        if let Err(err) = regex::Regex::new(pattern) {
                            return Err(crate::errors::LozaError::Validation(
                                crate::errors::ValidationError::new(
                                    Some("redactor"),
                                    "invalid_redaction_pattern",
                                    format!("invalid redaction pattern {pattern:?}: {err}"),
                                ),
                            ));
                        }
                    }
                    Ok(())
                }
                #[cfg(not(feature = "regex"))]
                {
                    if !patterns.is_empty() {
                        return Err(crate::errors::LozaError::Validation(
                            crate::errors::ValidationError::new(
                                Some("redactor"),
                                "regex_feature_disabled",
                                "regex pattern redaction requires the `regex` Cargo feature"
                                    .to_string(),
                            ),
                        ));
                    }
                    Ok(())
                }
            }
            Self::Compose(redactors) => {
                for r in redactors {
                    r.validate()?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Precompile any legacy `Patterns(Vec<String>)` into `ValuePatterns(Vec<Regex>)`
    /// so the hot emit path performs zero regex compilations and never panics.
    pub(crate) fn compile_patterns(self) -> Result<Self, crate::errors::LozaError> {
        match self {
            Self::InvalidPattern(msg) => Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("redactor"),
                    "invalid_redaction_pattern",
                    msg,
                ),
            )),
            Self::Patterns(patterns) => {
                #[cfg(feature = "regex")]
                {
                    let mut compiled = Vec::with_capacity(patterns.len());
                    for pattern in patterns {
                        let re = regex::Regex::new(&pattern).map_err(|err| {
                            crate::errors::LozaError::Validation(
                                crate::errors::ValidationError::new(
                                    Some("redactor"),
                                    "invalid_redaction_pattern",
                                    format!("invalid redaction pattern {pattern:?}: {err}"),
                                ),
                            )
                        })?;
                        compiled.push(re);
                    }
                    Ok(Self::ValuePatterns(compiled))
                }
                #[cfg(not(feature = "regex"))]
                {
                    if !patterns.is_empty() {
                        return Err(crate::errors::LozaError::Validation(
                            crate::errors::ValidationError::new(
                                Some("redactor"),
                                "regex_feature_disabled",
                                "regex pattern redaction requires the `regex` Cargo feature"
                                    .to_string(),
                            ),
                        ));
                    }
                    Ok(Self::Patterns(patterns))
                }
            }
            Self::Compose(redactors) => {
                let mut compiled = Vec::with_capacity(redactors.len());
                for r in redactors {
                    compiled.push(r.compile_patterns()?);
                }
                Ok(Self::Compose(compiled))
            }
            other => Ok(other),
        }
    }
}

#[derive(Clone)]
pub enum SchemaConfig {
    Default,
    Flat,
    Nested,
    OTel,
    ECS,
    Datadog,
    Custom(std::sync::Arc<dyn crate::schema::Schema + Send + Sync>),
}

impl std::fmt::Debug for SchemaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Default => write!(f, "Default"),
            Self::Flat => write!(f, "Flat"),
            Self::Nested => write!(f, "Nested"),
            Self::OTel => write!(f, "OTel"),
            Self::ECS => write!(f, "ECS"),
            Self::Datadog => write!(f, "Datadog"),
            Self::Custom(_) => write!(f, "Custom(...)"),
        }
    }
}

impl Config {
    pub fn with_service(mut self, service: impl Into<String>) -> Self {
        self.service = service.into();
        self
    }

    pub fn with_alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = alias.into();
        self
    }

    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    pub fn with_environment(mut self, environment: impl Into<String>) -> Self {
        self.environment = environment.into();
        self
    }

    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = region.into();
        self
    }

    pub fn with_sink(mut self, sink: SinkConfig) -> Self {
        self.sinks.push(sink);
        self
    }

    pub fn with_sampler(mut self, sampler: SamplerConfig) -> Self {
        self.sampler = sampler;
        self
    }

    pub fn with_redactor(mut self, redactor: RedactorConfig) -> Self {
        self.redactor = redactor;
        self
    }

    pub fn with_schema(mut self, schema: SchemaConfig) -> Self {
        self.schema = schema;
        self
    }

    pub fn with_collector_endpoint(self, endpoint: impl Into<String>) -> Self {
        let endpoint = endpoint.into();
        if endpoint.starts_with("loza://") {
            self.with_dsn(endpoint)
        } else {
            let mut config = self;
            config.collector_endpoint = endpoint;
            config
        }
    }

    pub fn with_collector_name(mut self, collector_name: impl Into<String>) -> Self {
        self.collector_name = collector_name.into();
        self
    }

    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = api_key.into();
        self
    }
    pub fn with_basic_auth(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.basic_username = Some(username.into());
        self.basic_password = Some(password.into());
        self
    }

    pub fn with_dsn(mut self, raw: impl AsRef<str>) -> Self {
        match super::dsn::parse(raw.as_ref()) {
            Ok(dsn) => {
                self.collector_endpoint = dsn.base_url;
                self.collector_name = dsn.collector_name;
                self.environment = dsn.env;
                if !dsn.service.is_empty() {
                    self.service = dsn.service;
                }
                if dsn.username.is_some() && dsn.password.is_some() {
                    self.basic_username = dsn.username;
                    self.basic_password = dsn.password;
                }
                self.insecure = !dsn.tls;
            }
            Err(_) => {
                self.collector_endpoint = raw.as_ref().to_string();
            }
        }
        self
    }

    pub fn with_duplicate_policy(mut self, policy: impl Into<String>) -> Self {
        self.duplicate_policy = policy.into();
        self.duplicate_policy_explicit = true;
        self
    }

    pub fn with_strict_mode(mut self, mode: impl Into<String>) -> Self {
        self.strict_mode = mode.into();
        self.strict_mode_explicit = true;
        self
    }

    pub fn with_strict(mut self, strict: bool) -> Self {
        self.strict = strict;
        self.strict_explicit = true;
        self
    }

    pub(crate) fn effective_strict_mode(
        &self,
        warn: bool,
    ) -> Result<crate::internal::core::duplicate_policy::StrictMode, crate::errors::LozaError> {
        use crate::internal::core::duplicate_policy::{DuplicatePolicy, StrictMode};

        if self.strict_mode_explicit || self.strict_mode != "warn" {
            return StrictMode::parse(&self.strict_mode).map_err(|msg| {
                crate::errors::LozaError::Validation(crate::errors::ValidationError::new(
                    Some("strict_mode"),
                    "invalid_strict_mode",
                    msg,
                ))
            });
        }
        if self.duplicate_policy_explicit || self.duplicate_policy != "canonical_wins" {
            let policy = DuplicatePolicy::parse(&self.duplicate_policy).map_err(|msg| {
                crate::errors::LozaError::Validation(crate::errors::ValidationError::new(
                    Some("duplicate_policy"),
                    "invalid_duplicate_policy",
                    msg,
                ))
            })?;
            let mapped = StrictMode::from_legacy_policy(policy);
            if warn {
                eprintln!(
                    "[loza] DEPRECATED: duplicate_policy={:?} is deprecated; mapping to strict_mode={:?}. Use with_strict_mode({:?}) or LOZA_STRICT_MODE instead.",
                    self.duplicate_policy,
                    mapped.as_str(),
                    mapped.as_str()
                );
            }
            return Ok(mapped);
        }
        if self.strict_explicit && self.strict {
            if warn {
                eprintln!(
                    "[loza] DEPRECATED: strict=true is deprecated; mapping to strict_mode=\"enforce\". Use with_strict_mode(\"enforce\") or LOZA_STRICT_MODE=enforce instead."
                );
            }
            return Ok(StrictMode::Enforce);
        }
        Ok(StrictMode::Warn)
    }

    pub fn with_async(mut self, enabled: bool) -> Self {
        self.async_enabled = enabled;
        self
    }

    pub fn with_stats_handler(mut self, handler: Arc<dyn StatsHandler>) -> Self {
        self.stats_handler = Some(handler);
        self
    }

    pub fn with_deployment_id(mut self, deployment_id: impl Into<String>) -> Self {
        self.deployment_id = deployment_id.into();
        self
    }

    pub fn with_include_host(mut self, include_host: bool) -> Self {
        self.include_host = include_host;
        self
    }

    pub fn with_panic_recovery(mut self, panic_recovery: bool) -> Self {
        self.panic_recovery = panic_recovery;
        self
    }

    pub fn with_security(mut self, security: SecurityConfig) -> Self {
        self.security = security;
        self
    }

    pub fn with_async_config(mut self, async_config: AsyncConfig) -> Self {
        self.async_config = async_config;
        self
    }

    pub fn with_release(mut self, release: impl Into<String>) -> Self {
        self.version = release.into();
        self
    }

    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.service = format!("{}.{}", namespace.into(), self.service);
        self
    }

    pub fn with_otel_bridge(mut self, enabled: bool) -> Self {
        if enabled {
            self.async_enabled = true;
        }
        self
    }

    pub fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    pub fn with_queue_size(mut self, size: usize) -> Self {
        self.async_config.queue_size = size;
        self
    }

    pub fn with_batch_size(mut self, size: usize) -> Self {
        self.async_config.batch_size = size;
        self
    }

    pub fn with_flush_interval_ms(mut self, ms: u64) -> Self {
        self.async_config.flush_interval_ms = ms;
        self
    }

    pub fn with_retry(mut self, max_retries: u32) -> Self {
        self.async_config.max_retries = max_retries;
        self
    }

    pub fn with_logger(self, _logger: crate::Logger) -> Self {
        // In Rust, Logger IS the Config consumer — it cannot be stored inside Config
        // without a cycle. This is by design. Use StatsHandler for diagnostics.
        self
    }

    pub fn disabled() -> Self {
        let mut cfg = Self::base();
        // A disabled config must not emit events anywhere. The base preset uses
        // a Stdout sink, so override it with an explicit no-op (matching the
        // other SDKs' Disabled() presets).
        cfg.sinks = vec![SinkConfig::Noop];
        cfg
    }

    /// Build a config from the layered file configuration and environment.
    ///
    /// # Errors
    /// Returns `LozaError::Validation` when a configuration file exists but
    /// cannot be read or parsed, or when `LOZA_DSN` is malformed.
    pub fn try_from_env() -> Result<Self, crate::errors::LozaError> {
        let file_cfg =
            super::config::load_file_layers().map_err(super::config::config_load_error)?;
        let env_cfg = super::env::try_load_env_config()?;
        let combined = super::config::overlay_file_config(file_cfg, env_cfg);
        Ok(combined.apply(Self::base()))
    }

    /// Build a config from the layered file configuration and environment.
    ///
    /// Configuration load failures are reported to stderr and fall back to
    /// [`Config::base`] because this constructor cannot return a `Result`.
    /// Use [`Config::try_from_env`] to handle such failures explicitly.
    pub fn from_env() -> Self {
        match Self::try_from_env() {
            Ok(cfg) => cfg,
            Err(err) => {
                eprintln!("loza: {err}");
                Self::base()
            }
        }
    }

    /// Validate the configuration, returning an error on failure.
    ///
    /// # Errors
    /// Returns `LozaError::Validation` if any configuration field is invalid.
    pub fn validate(&self) -> Result<(), crate::errors::LozaError> {
        self.validate_result()
    }

    pub fn validate_result(&self) -> Result<(), crate::errors::LozaError> {
        // Log levels are case-insensitive (e.g. LOZA_LOG_LEVEL=INFO is not
        // lowercased when loaded from the environment), and the full supported
        // level set includes `trace` and `notice` in addition to the spec enum.
        if !matches!(
            self.level.to_ascii_lowercase().as_str(),
            "trace" | "debug" | "info" | "notice" | "warn" | "error" | "fatal"
        ) {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    None,
                    "unsupported_level",
                    "unsupported level".to_string(),
                ),
            ));
        }
        if self.max_event_bytes == 0 {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    None,
                    "invalid_max_event_bytes",
                    "max_event_bytes must be positive".to_string(),
                ),
            ));
        }
        if self.strict && self.service.is_empty() {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("service"),
                    "required",
                    "strict mode requires service".to_string(),
                ),
            ));
        }
        if let Err(msg) =
            crate::internal::core::duplicate_policy::StrictMode::parse(&self.strict_mode)
        {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("strict_mode"),
                    "invalid_strict_mode",
                    msg,
                ),
            ));
        }
        if let Err(msg) =
            crate::internal::core::duplicate_policy::DuplicatePolicy::parse(&self.duplicate_policy)
        {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("duplicate_policy"),
                    "invalid_duplicate_policy",
                    msg,
                ),
            ));
        }
        if self.basic_username.is_some() != self.basic_password.is_some() {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    None,
                    "invalid_basic_auth",
                    "basic username and password must be configured together".to_string(),
                ),
            ));
        }
        // Bearer API keys are as sensitive as Basic credentials: require TLS
        // for either credential type when the collector is not loopback. A
        // loza:// DSN with tls=false resolves to an http endpoint and is
        // rejected here whenever credentials are present.
        let has_credentials = self.basic_username.is_some() || !self.api_key.is_empty();
        // Loopback traffic never leaves the host, so plaintext HTTP is safe
        // there without requiring an explicit `insecure` opt-in. Only reject
        // credentialed plaintext HTTP when the collector is not loopback.
        let trimmed_endpoint = self.collector_endpoint.trim();
        let endpoint_scheme = trimmed_endpoint.split_once("://").map(|(scheme, _)| scheme);
        if has_credentials
            && endpoint_scheme.is_some_and(|scheme| scheme.eq_ignore_ascii_case("http"))
            && !is_local_endpoint(trimmed_endpoint)
        {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("collector_endpoint"),
                    "insecure_credentials",
                    "credentialed HTTP requires TLS (HTTP is allowed only for loopback hosts)"
                        .to_string(),
                ),
            ));
        }
        if endpoint_scheme.is_some_and(|scheme| scheme.eq_ignore_ascii_case("loza")) {
            return Err(crate::errors::LozaError::Validation(
                crate::errors::ValidationError::new(
                    Some("collector_endpoint"),
                    "invalid_endpoint",
                    "loza:// DSNs must be resolved before creating a client".to_string(),
                ),
            ));
        }
        // Sinks are the actual transports. Each HttpBatch sink carries its own
        // endpoint and credentials, so guarding only `collector_endpoint` lets a
        // credentialed sink send secrets in plaintext.
        for sink in &self.sinks {
            if let SinkConfig::HttpBatch {
                endpoint,
                api_key,
                basic_username,
                basic_password,
                ..
            } = sink
            {
                let has_credentials = api_key.as_deref().is_some_and(|key| !key.is_empty())
                    || basic_username.is_some()
                    || basic_password.is_some();
                validate_credentialed_sink(endpoint, has_credentials)?;
            }
        }
        self.redactor.validate()?;
        Ok(())
    }
}

impl FileConfig {
    pub(crate) fn apply(self, mut cfg: Config) -> Config {
        // Apply collector_url / collector_endpoint first so explicit fields below
        // override any DSN-derived values.
        let endpoint = self.collector_endpoint.or(self.collector_url);
        if let Some(value) = endpoint {
            if value.starts_with("loza://") {
                let prev_env = cfg.environment.clone();
                cfg = cfg.with_dsn(value);
                if cfg.environment == "default" {
                    cfg.environment = prev_env;
                }
            } else {
                cfg.collector_endpoint = value;
            }
        }
        if let Some(value) = self.service {
            cfg.service = value;
        }
        if let Some(value) = self.version {
            cfg.version = value;
        }
        if let Some(value) = self.environment {
            cfg.environment = value;
        }
        if let Some(value) = self.region {
            cfg.region = value;
        }
        if let Some(value) = self.level {
            cfg.level = value;
        }
        if let Some(value) = self.strict {
            cfg.strict = value;
            cfg.strict_explicit = true;
        }
        if let Some(value) = self.strict_mode {
            cfg.strict_mode = value;
            cfg.strict_mode_explicit = true;
        }
        if let Some(value) = self.async_enabled {
            cfg.async_enabled = value;
        }
        if let Some(value) = self.collector_name {
            cfg.collector_name = value;
        }
        if let Some(value) = self.api_key {
            cfg.api_key = value;
        }
        if let Some(value) = self.basic_username {
            cfg.basic_username = Some(value);
        }
        if let Some(value) = self.basic_password {
            cfg.basic_password = Some(value);
        }
        if let Some(value) = self.insecure {
            cfg.insecure = value;
        }
        if let Some(value) = self.duplicate_policy {
            cfg.duplicate_policy = value;
            cfg.duplicate_policy_explicit = true;
        }
        if let Some(value) = self.max_event_bytes {
            cfg.max_event_bytes = value;
        }
        if let Some(value) = self.batch_size {
            cfg.async_config.batch_size = value;
        }
        if let Some(value) = self.flush_interval {
            cfg.async_config.flush_interval_ms = value;
        }
        if let Some(value) = self.max_buffer_size {
            cfg.async_config.queue_size = value;
        }
        if let Some(value) = self.max_retries {
            cfg.async_config.max_retries = value;
        }
        if let Some(value) = self.timeout {
            cfg.timeout_ms = value;
        }
        cfg
    }
}

pub(crate) fn load_file_layers() -> Result<FileConfig, std::io::Error> {
    let mut cfg = load_file_config(find_defaults_config_file()?)?;
    if let Some(path) = find_user_config_file() {
        cfg = overlay_file_config(cfg, load_file_config(path)?);
    }
    Ok(cfg)
}

pub(crate) fn load_layered_file_config() -> Result<FileConfig, std::io::Error> {
    let mut cfg = load_file_layers()?;
    cfg = overlay_file_config(cfg, super::env::load_env_config());
    Ok(cfg)
}

/// Convert a config-file load failure into the public error type.
pub(crate) fn config_load_error(err: std::io::Error) -> crate::errors::LozaError {
    crate::errors::LozaError::Validation(crate::errors::ValidationError::new(
        Some("config_file"),
        "invalid_config_file",
        format!("failed to load configuration files: {err}"),
    ))
}

/// Load layered file config for infallible constructors.
///
/// Parse and IO failures are reported to stderr rather than silently
/// discarded, because the infallible constructors cannot return a `Result`.
/// Callers that need to handle such failures explicitly should use
/// [`Config::try_from_env`] instead.
pub(crate) fn load_layered_file_config_or_default() -> FileConfig {
    match load_layered_file_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("loza: failed to load configuration files: {err}");
            FileConfig::default()
        }
    }
}

/// Create a Logger with 4-layer config precedence: env > code > file > defaults.
pub fn new_client(code_config: Config) -> Result<crate::Logger, crate::errors::LozaError> {
    // Step 1: Start with hardcoded defaults
    let base = Config::base();

    // Step 2: Load file config (defaults YAML + user YAML)
    let file_cfg = load_file_layers().map_err(config_load_error)?;
    let mut merged = file_cfg.apply(base);

    // Step 3: Apply code config (overrides defaults and file config) - only non-default values
    merged = merge_code_config(merged, code_config);

    // Step 4: Apply environment variables (highest precedence per contract)
    let env_cfg = super::env::try_load_env_config()?;
    merged = env_cfg.apply(merged);

    // Step 5: Install default collector sink if endpoint is set
    if !merged.collector_endpoint.is_empty()
        && !merged
            .sinks
            .iter()
            .any(|s| matches!(s, SinkConfig::HttpBatch { .. }))
    {
        merged.sinks = vec![SinkConfig::HttpBatch {
            endpoint: collector_events_endpoint(&merged.collector_endpoint, &merged.collector_name),
            api_key: if !merged.api_key.is_empty() {
                Some(merged.api_key.clone())
            } else {
                std::env::var("LOZA_API_KEY")
                    .ok()
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        std::env::var("LOZA_COLLECTOR_API_KEY")
                            .ok()
                            .filter(|s| !s.is_empty())
                    })
            },
            insecure: merged.insecure,
            basic_username: merged.basic_username.clone(),
            basic_password: merged.basic_password.clone(),
            headers: std::collections::BTreeMap::new(),
            timeout_ms: merged.timeout_ms,
            max_batch_bytes: 256 * 1024,
            max_retries: merged.async_config.max_retries,
            enable_compression: true,
            ndjson: false,
        }];
    }

    // Step 6: Validate and create logger
    merged.validate_result()?;
    crate::Logger::try_new(merged)
}

fn merge_code_config(mut base: Config, code: Config) -> Config {
    let defaults = Config::base();
    if code.service != defaults.service {
        base.service = code.service;
    }
    if code.alias != defaults.alias {
        base.alias = code.alias;
    }
    if code.version != defaults.version {
        base.version = code.version;
    }
    if code.environment != defaults.environment {
        base.environment = code.environment;
    }
    if code.region != defaults.region {
        base.region = code.region;
    }
    if code.level != defaults.level {
        base.level = code.level;
    }
    if code.strict_explicit || code.strict != defaults.strict {
        base.strict = code.strict;
        base.strict_explicit = code.strict_explicit;
    }
    if code.strict_mode_explicit || code.strict_mode != defaults.strict_mode {
        base.strict_mode = code.strict_mode;
        base.strict_mode_explicit = code.strict_mode_explicit;
    }
    if code.async_enabled != defaults.async_enabled {
        base.async_enabled = code.async_enabled;
    }
    if code.collector_endpoint != defaults.collector_endpoint {
        base.collector_endpoint = code.collector_endpoint;
    }
    if code.collector_name != defaults.collector_name {
        base.collector_name = code.collector_name;
    }
    if code.api_key != defaults.api_key {
        base.api_key = code.api_key;
    }
    if code.basic_username.is_some() {
        base.basic_username = code.basic_username;
        base.basic_password = code.basic_password;
    }
    if code.insecure != defaults.insecure {
        base.insecure = code.insecure;
    }
    if code.duplicate_policy_explicit || code.duplicate_policy != defaults.duplicate_policy {
        base.duplicate_policy = code.duplicate_policy;
        base.duplicate_policy_explicit = code.duplicate_policy_explicit;
    }
    if code.max_event_bytes != defaults.max_event_bytes {
        base.max_event_bytes = code.max_event_bytes;
    }
    if !(code.sinks.is_empty()
        || code.sinks.len() == 1 && matches!(&code.sinks[0], SinkConfig::Stdout))
    {
        base.sinks = code.sinks;
    }
    if code.stats_handler.is_some() {
        base.stats_handler = code.stats_handler;
    }
    if !code.deployment_id.is_empty() {
        base.deployment_id = code.deployment_id;
    }
    if code.include_host {
        base.include_host = code.include_host;
    }
    if code.panic_recovery != defaults.panic_recovery {
        base.panic_recovery = code.panic_recovery;
    }
    if code.timeout_ms != defaults.timeout_ms {
        base.timeout_ms = code.timeout_ms;
    }
    if code.async_config.batch_size != defaults.async_config.batch_size {
        base.async_config.batch_size = code.async_config.batch_size;
    }
    if code.async_config.flush_interval_ms != defaults.async_config.flush_interval_ms {
        base.async_config.flush_interval_ms = code.async_config.flush_interval_ms;
    }
    if code.async_config.queue_size != defaults.async_config.queue_size {
        base.async_config.queue_size = code.async_config.queue_size;
    }
    if code.async_config.max_retries != defaults.async_config.max_retries {
        base.async_config.max_retries = code.async_config.max_retries;
    }
    base
}

fn overlay_file_config(mut base: FileConfig, override_cfg: FileConfig) -> FileConfig {
    if override_cfg.service.is_some() {
        base.service = override_cfg.service;
    }
    if override_cfg.version.is_some() {
        base.version = override_cfg.version;
    }
    if override_cfg.environment.is_some() {
        base.environment = override_cfg.environment;
    }
    if override_cfg.region.is_some() {
        base.region = override_cfg.region;
    }
    if override_cfg.level.is_some() {
        base.level = override_cfg.level;
    }
    if override_cfg.strict.is_some() {
        base.strict = override_cfg.strict;
    }
    if override_cfg.strict_mode.is_some() {
        base.strict_mode = override_cfg.strict_mode;
    }
    if override_cfg.async_enabled.is_some() {
        base.async_enabled = override_cfg.async_enabled;
    }
    if override_cfg.collector_url.is_some() {
        base.collector_url = override_cfg.collector_url;
        base.collector_endpoint = None;
    }
    if override_cfg.collector_endpoint.is_some() {
        base.collector_endpoint = override_cfg.collector_endpoint;
        base.collector_url = None;
    }
    if override_cfg.collector_name.is_some() {
        base.collector_name = override_cfg.collector_name;
    }
    if override_cfg.api_key.is_some() {
        base.api_key = override_cfg.api_key;
    }
    if override_cfg.basic_username.is_some() {
        base.basic_username = override_cfg.basic_username;
    }
    if override_cfg.basic_password.is_some() {
        base.basic_password = override_cfg.basic_password;
    }
    if override_cfg.insecure.is_some() {
        base.insecure = override_cfg.insecure;
    }
    if override_cfg.duplicate_policy.is_some() {
        base.duplicate_policy = override_cfg.duplicate_policy;
    }
    if override_cfg.max_event_bytes.is_some() {
        base.max_event_bytes = override_cfg.max_event_bytes;
    }
    if override_cfg.batch_size.is_some() {
        base.batch_size = override_cfg.batch_size;
    }
    if override_cfg.flush_interval.is_some() {
        base.flush_interval = override_cfg.flush_interval;
    }
    if override_cfg.max_buffer_size.is_some() {
        base.max_buffer_size = override_cfg.max_buffer_size;
    }
    if override_cfg.max_retries.is_some() {
        base.max_retries = override_cfg.max_retries;
    }
    if override_cfg.timeout.is_some() {
        base.timeout = override_cfg.timeout;
    }
    base
}

/// Credentials (API key or Basic auth) must never be sent over an endpoint
/// whose transport is not provably safe. Require HTTPS, or a loopback HTTP
/// endpoint for local development. Scheme-less endpoints are rejected because
/// their scheme cannot be proven safe.
fn validate_credentialed_sink(
    endpoint: &str,
    has_credentials: bool,
) -> Result<(), crate::errors::LozaError> {
    let endpoint = endpoint.trim();
    if !has_credentials || endpoint.is_empty() {
        return Ok(());
    }
    let error = |code: &str, message: &str| {
        crate::errors::LozaError::Validation(crate::errors::ValidationError::new(
            Some("sinks"),
            code,
            message.to_string(),
        ))
    };
    let Some((scheme, rest)) = endpoint.split_once("://") else {
        return Err(error(
            "insecure_basic_auth",
            "credentialed endpoints must use an explicit http:// or https:// scheme",
        ));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.contains('@') {
        return Err(error(
            "insecure_basic_auth",
            "collector credentials must not be embedded in the endpoint URL",
        ));
    }
    if scheme.eq_ignore_ascii_case("https") {
        return Ok(());
    }
    if scheme.eq_ignore_ascii_case("http") && is_local_endpoint(endpoint) {
        return Ok(());
    }
    Err(error(
        "insecure_basic_auth",
        "credentialed HTTP requires TLS (HTTP is allowed only for loopback hosts)",
    ))
}

fn is_local_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim();
    let without_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(trimmed);
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, host)| host)
        .unwrap_or(authority);
    let host = if let Some(ipv6) = host_port.strip_prefix('[') {
        ipv6.split(']').next().unwrap_or_default()
    } else {
        host_port.split(':').next().unwrap_or_default()
    };
    host.eq_ignore_ascii_case("localhost") || matches!(host, "127.0.0.1" | "::1")
}

/// Percent-encode `value` so it forms exactly one URI path segment.
///
/// Only RFC 3986 unreserved characters are left as-is; everything else
/// (including `/`, `?`, `#`, `%` and whitespace) is escaped. This prevents a
/// caller-supplied collector name from breaking out of its path segment and
/// injecting a query, fragment or extra path components.
pub(crate) fn percent_encode_path_segment(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for &byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(byte as char);
            }
            _ => {
                encoded.push('%');
                encoded.push(HEX[(byte >> 4) as usize] as char);
                encoded.push(HEX[(byte & 0x0F) as usize] as char);
            }
        }
    }
    encoded
}

pub(crate) fn collector_events_endpoint(endpoint: &str, collector_name: &str) -> String {
    let base = endpoint.trim().trim_end_matches('/');
    if collector_name.is_empty() {
        return base.to_string();
    }
    format!(
        "{base}/collectors/{}/events",
        percent_encode_path_segment(collector_name)
    )
}
fn parse_file_config(raw: &str) -> Result<FileConfig, std::io::Error> {
    let mapping = crate::internal::yaml::parse_top_level_mapping(raw)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    let mut cfg = FileConfig::default();
    for (key, value) in &mapping {
        let parsed_err = |err: String| std::io::Error::new(std::io::ErrorKind::InvalidData, err);
        match key.as_str() {
            "service" | "service_name" => cfg.service = value.as_string(key).map_err(parsed_err)?,
            "version" | "service_version" => {
                cfg.version = value.as_string(key).map_err(parsed_err)?
            }
            "environment" => cfg.environment = value.as_string(key).map_err(parsed_err)?,
            "region" => cfg.region = value.as_string(key).map_err(parsed_err)?,
            "level" | "log_level" => cfg.level = value.as_string(key).map_err(parsed_err)?,
            "strict" => cfg.strict = value.as_bool(key).map_err(parsed_err)?,
            "strict_mode" | "strictMode" => {
                cfg.strict_mode = value.as_string(key).map_err(parsed_err)?;
            }
            "async_enabled" => cfg.async_enabled = value.as_bool(key).map_err(parsed_err)?,
            "collector_url" => cfg.collector_url = value.as_string(key).map_err(parsed_err)?,
            "collector_endpoint" => {
                cfg.collector_endpoint = value.as_string(key).map_err(parsed_err)?;
            }
            "collector_name" => cfg.collector_name = value.as_string(key).map_err(parsed_err)?,
            "api_key" => cfg.api_key = value.as_string(key).map_err(parsed_err)?,
            "basic_username" => cfg.basic_username = value.as_string(key).map_err(parsed_err)?,
            "basic_password" => cfg.basic_password = value.as_string(key).map_err(parsed_err)?,
            "insecure" => cfg.insecure = value.as_bool(key).map_err(parsed_err)?,
            "duplicate_policy" => {
                cfg.duplicate_policy = value.as_string(key).map_err(parsed_err)?
            }
            "max_event_bytes" => cfg.max_event_bytes = value.as_usize(key).map_err(parsed_err)?,
            "batch_size" => cfg.batch_size = value.as_usize(key).map_err(parsed_err)?,
            "flush_interval" => cfg.flush_interval = value.as_u64(key).map_err(parsed_err)?,
            "max_buffer_size" => cfg.max_buffer_size = value.as_usize(key).map_err(parsed_err)?,
            "max_retries" => cfg.max_retries = value.as_u32(key).map_err(parsed_err)?,
            "timeout" => cfg.timeout = value.as_u64(key).map_err(parsed_err)?,
            _ => {}
        }
    }
    Ok(cfg)
}

fn load_file_config(path: impl AsRef<Path>) -> Result<FileConfig, std::io::Error> {
    let raw = match fs::read_to_string(path.as_ref()) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            // A missing config file is not a failure: it simply contributes no
            // overrides. This must stay distinct from a malformed file, which
            // is reported to the caller instead of being silently defaulted.
            return Ok(FileConfig::default());
        }
        Err(err) => return Err(err),
    };
    parse_file_config(&raw)
}

fn find_defaults_config_file() -> Result<PathBuf, std::io::Error> {
    if let Ok(value) = std::env::var("LOZA_RS_DEFAULTS") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    let cwd = std::env::current_dir()?;
    Ok([
        cwd.join("loza-rs.defaults.yaml"),
        cwd.join("../loza-rs.defaults.yaml"),
        cwd.join("../../loza-rs.defaults.yaml"),
    ]
    .into_iter()
    .find(|candidate| candidate.exists())
    .unwrap_or_else(|| cwd.join("loza-rs.defaults.yaml")))
}

fn find_user_config_file() -> Option<PathBuf> {
    if let Ok(value) = std::env::var("LOZA_RS_CONFIG") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        for candidate in [cwd.join(".loza-rs.yaml"), cwd.join("loza.yaml")] {
            if candidate.exists() {
                return Some(candidate);
            }
        }
    }
    let home = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()))?;
    let home_candidate = PathBuf::from(home).join(".loza").join("config.yaml");
    if home_candidate.exists() {
        return Some(home_candidate);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{collector_events_endpoint, percent_encode_path_segment};

    #[test]
    fn collector_events_endpoint_keeps_safe_names_verbatim() {
        assert_eq!(
            collector_events_endpoint("http://localhost:9308/", "my-collector_1.v2"),
            "http://localhost:9308/collectors/my-collector_1.v2/events"
        );
    }

    #[test]
    fn collector_events_endpoint_with_empty_name_returns_base() {
        assert_eq!(
            collector_events_endpoint("  http://localhost:9308///  ", ""),
            "http://localhost:9308"
        );
    }

    #[test]
    fn collector_events_endpoint_encodes_query_and_fragment_injection() {
        assert_eq!(
            collector_events_endpoint("http://localhost:9308", "x?y=z"),
            "http://localhost:9308/collectors/x%3Fy%3Dz/events"
        );
        assert_eq!(
            collector_events_endpoint("http://localhost:9308", "x#f"),
            "http://localhost:9308/collectors/x%23f/events"
        );
    }

    #[test]
    fn collector_events_endpoint_encodes_path_traversal() {
        assert_eq!(
            collector_events_endpoint("http://localhost:9308", "../admin"),
            "http://localhost:9308/collectors/..%2Fadmin/events"
        );
    }

    #[test]
    fn percent_encode_path_segment_escapes_reserved_and_percent_bytes() {
        assert_eq!(percent_encode_path_segment("a/b c%d"), "a%2Fb%20c%25d");
    }

    #[test]
    fn percent_encode_path_segment_preserves_unreserved_and_utf8() {
        assert_eq!(percent_encode_path_segment("AZaz09-._~"), "AZaz09-._~");
        // Multi-byte UTF-8 is escaped byte-by-byte, producing a valid segment.
        assert_eq!(percent_encode_path_segment("é"), "%C3%A9");
    }
}

#[cfg(test)]
mod config_file_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn unique_path(extension: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time")
            .as_nanos();
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "loza-rs-config-test-{}-{nanos}-{id}.{extension}",
            std::process::id()
        ))
    }

    fn write_config(content: &str) -> PathBuf {
        let path = unique_path("yaml");
        fs::write(&path, content).expect("write temp config");
        path
    }

    #[test]
    fn malformed_yaml_surfaces_invalid_data_error() {
        let path = write_config("strict: [unterminated\n");
        let err = load_file_config(&path)
            .expect_err("malformed YAML must not be silently replaced by defaults");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn type_error_surfaces_invalid_data_error() {
        let path = write_config("strict: definitely-not-a-bool\n");
        let err = load_file_config(&path).expect_err("a type mismatch must propagate");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn valid_yaml_is_parsed() {
        let path = write_config("strict: true\napi_key: test-key\nmax_event_bytes: 4096\n");
        let cfg = load_file_config(&path).expect("valid YAML must parse");
        assert_eq!(cfg.strict, Some(true));
        assert_eq!(cfg.api_key.as_deref(), Some("test-key"));
        assert_eq!(cfg.max_event_bytes, Some(4096));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn missing_file_is_empty_config_not_error() {
        let path = unique_path("yaml");
        assert!(!path.exists(), "test fixture path must not exist");
        let cfg = load_file_config(&path).expect("a missing file must not be an error");
        assert!(cfg.strict.is_none());
        assert!(cfg.api_key.is_none());
    }
}
