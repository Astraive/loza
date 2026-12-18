use crate::{
    diagnostics::StderrDiagnostics,
    errors::LozaError,
    generated::spec_contract,
    internal::core::{duplicate::resolve_duplicate, duplicate_policy::DuplicatePolicy},
    internal::queue::ByteBatcher,
    metrics::MetricsCollector,
    redaction, sampling, schema, sink, Attr, Config, EventContext, Params, StatsHandler,
};
use serde_json::Map;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const DEFAULT_ASYNC_QUEUE_SIZE: usize = 8192;
const DEFAULT_ASYNC_MAX_BATCH_BYTES: usize = 256 * 1024;

// An allowlist redactor redacts every key it is not told to keep. The raw
// event carries the canonical envelope fields, which must survive redaction
// for validation to succeed, so add them to the caller's allowlist before
// applying the redactor to a raw event.
fn with_envelope_allowlist(redactor: &crate::RedactorConfig) -> crate::RedactorConfig {
    match redactor {
        crate::RedactorConfig::AllowKeys(keys) => {
            let mut allowed = keys.clone();
            for field in spec_contract::ALLOWED_TOP_LEVEL_FIELDS {
                if !allowed.iter().any(|key| key == field) {
                    allowed.push((*field).to_string());
                }
            }
            crate::RedactorConfig::AllowKeys(allowed)
        }
        other => other.clone(),
    }
}

pub struct Logger {
    config: Config,
    async_runtime: Option<Arc<AsyncRuntime>>,
    metrics: Arc<MetricsCollector>,
    closed: Arc<AtomicBool>,
    shutdown_completed: Arc<AtomicBool>,
    shutdown_lock: Arc<Mutex<()>>,
    init_error: Option<String>,
}

impl Clone for Logger {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            async_runtime: self.async_runtime.clone(),
            metrics: self.metrics.clone(),
            closed: self.closed.clone(),
            shutdown_completed: self.shutdown_completed.clone(),
            shutdown_lock: self.shutdown_lock.clone(),
            init_error: self.init_error.clone(),
        }
    }
}

impl std::fmt::Debug for Logger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Logger")
            .field("config", &self.config)
            .field("async_enabled", &self.async_runtime.is_some())
            .field("metrics_enabled", &true)
            .finish()
    }
}

impl Logger {
    /// Construct a logger without panicking. If configuration validation fails,
    /// notifies any configured `StatsHandler`, logs the error to stderr, and
    /// returns a fallback logger that records the initialization error instead
    /// of panicking. Prefer [`Logger::try_new`] when you want a `Result`.
    pub fn new(config: Config) -> Self {
        let fallback_stats = config.stats_handler.clone();
        match Self::try_new(config) {
            Ok(logger) => logger,
            Err(err) => {
                let err_msg = err.to_string();
                eprintln!("[loza] invalid config, using fallback error-sink logger: {err_msg}");
                if let Some(handler) = &fallback_stats {
                    handler.on_error(&err_msg);
                }
                let mut fallback_cfg = Config::base();
                fallback_cfg.sinks = vec![crate::SinkConfig::Noop];
                fallback_cfg.async_enabled = false;
                fallback_cfg.stats_handler = fallback_stats;
                Self {
                    config: fallback_cfg,
                    async_runtime: None,
                    metrics: Arc::new(MetricsCollector::new()),
                    closed: Arc::new(AtomicBool::new(false)),
                    shutdown_completed: Arc::new(AtomicBool::new(false)),
                    shutdown_lock: Arc::new(Mutex::new(())),
                    init_error: Some(err_msg),
                }
            }
        }
    }

    pub fn try_new(config: Config) -> Result<Self, LozaError> {
        let mut config = config;
        config.validate_result()?;
        config.redactor = config.redactor.compile_patterns()?;
        install_default_collector_sink(&mut config);
        // The metrics handle is created before the worker so the worker can report
        // asynchronous delivery failures through the same collector as the sync path.
        let metrics = Arc::new(MetricsCollector::new());
        let diagnostics = Arc::new(StderrDiagnostics::new(
            config.environment.clone(),
            config.silent_errors,
        ));
        let async_runtime = if config.async_enabled || config.async_config.enabled {
            Some(Arc::new(AsyncRuntime::new(
                config.sinks.clone(),
                metrics.clone(),
                config.stats_handler.clone(),
                diagnostics,
                config.async_config.clone(),
            )?))
        } else {
            None
        };
        Ok(Self {
            config,
            async_runtime,
            metrics,
            closed: Arc::new(AtomicBool::new(false)),
            shutdown_completed: Arc::new(AtomicBool::new(false)),
            shutdown_lock: Arc::new(Mutex::new(())),
            init_error: None,
        })
    }

    /// Returns the names of the configured sinks (e.g. ["HttpBatch"], ["Stdout"], ["File", "HttpBatch"]).
    pub fn sink_names(&self) -> Vec<String> {
        self.config
            .sinks
            .iter()
            .map(|s| match s {
                crate::SinkConfig::Stdout => "Stdout".to_string(),
                crate::SinkConfig::Stderr => "Stderr".to_string(),
                crate::SinkConfig::File(_) => "File".to_string(),
                crate::SinkConfig::Memory(_) => "Memory".to_string(),
                crate::SinkConfig::Noop => "Noop".to_string(),
                crate::SinkConfig::HttpBatch { .. } => "HttpBatch".to_string(),
            })
            .collect()
    }

    /// Returns the configured collector endpoint, or empty string if not set.
    pub fn collector_endpoint(&self) -> &str {
        &self.config.collector_endpoint
    }

    /// Returns a reference to the logger configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Create an immutable child logger that preserves config and emits loza.alias.
    pub fn alias(&self, name: impl Into<String>) -> Logger {
        let mut cfg = self.config.clone();
        cfg.alias = name.into();
        Logger::new(cfg)
    }

    pub fn start_event(&self, params: Params) -> EventContext {
        self.metrics.record_event_created();
        let mut params = params;
        if params.service.is_none() && !self.config.service.is_empty() {
            params.service = Some(self.config.service.clone());
        }
        if params.version.is_none() && !self.config.version.is_empty() {
            params.version = Some(self.config.version.clone());
        }
        if params.environment.is_none() && !self.config.environment.is_empty() {
            params.environment = Some(self.config.environment.clone());
        }
        if params.region.is_none() && !self.config.region.is_empty() {
            params.region = Some(self.config.region.clone());
        }
        if params.deployment_id.is_none() && !self.config.deployment_id.is_empty() {
            params.deployment_id = Some(self.config.deployment_id.clone());
        }
        let mut ctx = EventContext::new(self.config.service.clone(), params);
        if !self.config.alias.is_empty() {
            ctx.append_attr(Attr::new("loza.alias", self.config.alias.clone()));
        }
        if self.config.include_host && ctx.host.is_none() {
            let host = std::env::var("HOSTNAME").unwrap_or_else(|_| {
                hostname::get()
                    .map(|h| h.to_string_lossy().to_string())
                    .unwrap_or_default()
            });
            if !host.is_empty() {
                ctx.host = Some(host);
            }
        }
        ctx
    }

    pub fn enrich<V: Into<Value>>(&self, ctx: &mut EventContext, key: impl Into<String>, value: V) {
        self.apply_attr(ctx, Attr::new(key, value));
    }

    pub fn append(&self, ctx: &mut EventContext, attr: Attr) {
        self.apply_attr(ctx, attr);
    }

    pub fn set<V: Into<Value>>(&self, ctx: &mut EventContext, key: impl Into<String>, value: V) {
        self.enrich(ctx, key, value);
    }

    pub fn merge<V: Into<Value>>(
        &self,
        ctx: &mut EventContext,
        group: &str,
        key: impl Into<String>,
        value: V,
    ) {
        if ctx.ensure_mutable().is_err() {
            return;
        }
        ctx.mark_active_if_created();
        let target = match group {
            "http" => &mut ctx.http,
            "user" => &mut ctx.user,
            "tenant" => &mut ctx.tenant,
            "resource" => &mut ctx.resource,
            _ => &mut ctx.attrs,
        };
        if let Err(err) = apply_path(
            target,
            &key.into(),
            value.into(),
            DuplicatePolicy::parse(&self.config.duplicate_policy),
        ) {
            ctx.note_error(err);
        }
    }

    pub fn delete(&self, ctx: &mut EventContext, key: &str) {
        ctx.delete_attr(key);
    }

    pub fn checkpoint(&self, ctx: &mut EventContext, name: impl Into<String>) {
        ctx.checkpoint(&name.into());
    }

    pub fn checkpoint_with_attrs(
        &self,
        ctx: &mut EventContext,
        name: impl Into<String>,
        attrs: &[Attr],
    ) {
        ctx.checkpoint_with_attrs(&name.into(), attrs);
    }

    pub fn finish(
        &self,
        ctx: &mut EventContext,
        outcome: impl Into<String>,
    ) -> Result<(), LozaError> {
        let result = ctx.finish(outcome);
        if result.is_ok() {
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn finish_error(
        &self,
        ctx: &mut EventContext,
        message: impl Into<String>,
    ) -> Result<(), LozaError> {
        let result = ctx.finish_error(message);
        if result.is_ok() {
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn finish_error_info(
        &self,
        ctx: &mut EventContext,
        info: crate::core::error::ErrorInfo,
    ) -> Result<(), LozaError> {
        let result = ctx.finish_error_info(info);
        if result.is_ok() {
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn emit(&self, ctx: &EventContext) -> Result<String, LozaError> {
        let _guard = crate::push_current_event(Some(crate::EventHandle::new(ctx.clone())));
        if self.config.panic_recovery {
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.emit_inner(ctx)));
            match result {
                Ok(inner) => inner,
                Err(panic) => {
                    let msg = panic
                        .downcast_ref::<&str>()
                        .map(|s| s.to_string())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "panic in emit".to_string());
                    ctx.mark_delivery_failed();
                    self.metrics.record_event_dropped("panic");
                    self.notify_delivery_failed(ctx, &msg);
                    Err(LozaError::Transport(msg))
                }
            }
        } else {
            self.emit_inner(ctx)
        }
    }

    fn emit_inner(&self, ctx: &EventContext) -> Result<String, LozaError> {
        let started = Instant::now();
        if let Some(init_err) = &self.init_error {
            ctx.mark_validation_failed();
            self.metrics.record_event_dropped("invalid_config");
            self.notify_drop("invalid_config");
            self.notify_delivery_failed(ctx, init_err);
            return Err(LozaError::Validation(crate::errors::ValidationError::new(
                None,
                "invalid_config",
                init_err.clone(),
            )));
        }
        match ctx.lifecycle_state().as_str() {
            crate::event::EVENT_EMITTED => {
                return Ok(ctx.cached_emitted_payload().unwrap_or_default());
            }
            crate::event::EVENT_EMITTING
            | crate::event::EVENT_DELIVERY_FAILED
            | crate::event::EVENT_FAILED_VALIDATION => {
                self.metrics.record_event_dropped("closed");
                self.notify_drop("closed");
                return Err(LozaError::EventClosed {
                    event_id: ctx.event_id.clone(),
                    state: ctx.lifecycle_state(),
                });
            }
            _ => {}
        }
        if self.closed.load(Ordering::Acquire) {
            ctx.mark_delivery_failed();
            self.metrics.record_event_dropped("closed");
            self.notify_drop("closed");
            return Err(LozaError::Transport(
                "logger has been shut down".to_string(),
            ));
        }
        if let Err(err) = self.validate(ctx) {
            ctx.mark_validation_failed();
            self.metrics.record_event_dropped("validation");
            self.notify_drop("validation");
            return Err(err);
        }
        let sampled = match ctx
            .effective_trace_flags()
            .as_deref()
            .and_then(crate::core::span::is_sampled_trace_flags)
        {
            Some(decision) => decision,
            None => {
                let decision = sampling::should_sample(ctx, &self.config.sampler);
                ctx.set_local_trace_flags(if decision { "01" } else { "00" });
                decision
            }
        };
        if !sampled {
            ctx.mark_delivery_accepted(Some(""));
            self.metrics.record_event_dropped("sampled");
            self.notify_drop("sampled");
            return Ok(String::new());
        }
        ctx.begin_emit()?;
        let mut payload = match &self.config.schema {
            crate::SchemaConfig::Custom(schema) => {
                let encoded = schema.encode(ctx);
                let encoded = crate::event::apply_sensitive_to_value(encoded, ctx);
                redaction::redact(encoded, &self.config.redactor)
            }
            other => {
                let raw = crate::schema::event_value_for_schema(ctx, other);
                let raw = crate::event::apply_sensitive_to_value(raw, ctx);
                let redactor = with_envelope_allowlist(&self.config.redactor);
                let redacted = redaction::redact(raw, &redactor);
                schema::encode_schema_from_value(redacted, other)
            }
        };
        apply_security_limits_to_payload(&mut payload, &self.config.security);
        if self.config.strict && schema_supports_strict_validation(&self.config.schema) {
            spec_contract::validate_event_value(&payload, true).map_err(LozaError::Validation)?;
        }
        let encoded = serde_json::to_string(&payload)?;
        if self.config.max_event_bytes > 0 && encoded.len() > self.config.max_event_bytes {
            if self.config.security.drop_oversized_events {
                ctx.mark_delivery_accepted(Some(""));
                self.metrics.record_event_dropped("oversized_event");
                self.notify_drop("oversized_event");
                return Ok(String::new());
            }
            ctx.mark_validation_failed();
            self.metrics.record_event_dropped("max_event_bytes");
            self.notify_drop("max_event_bytes");
            return Err(LozaError::Validation(crate::errors::ValidationError::new(
                None,
                "max_event_bytes_exceeded",
                "event exceeds max_event_bytes".to_string(),
            )));
        }
        if let Some(runtime) = &self.async_runtime {
            match runtime.enqueue(encoded.clone()) {
                Ok(EnqueueOutcome::Enqueued) => {}
                Ok(EnqueueOutcome::EvictedOldest) => {
                    self.metrics.record_backpressure();
                    self.metrics.record_event_dropped("backpressure");
                    self.notify_drop("backpressure");
                }
                Ok(EnqueueOutcome::DroppedNewest) => {
                    ctx.mark_delivery_failed();
                    self.metrics.record_backpressure();
                    self.metrics.record_event_dropped("backpressure");
                    self.notify_drop("backpressure");
                    return Ok(String::new());
                }
                Err(err) => {
                    ctx.mark_delivery_failed();
                    self.metrics.record_backpressure();
                    self.metrics.record_event_dropped("backpressure");
                    self.notify_drop("backpressure");
                    return Err(LozaError::Transport(format!(
                        "delivery_failed for {}: {err}",
                        ctx.event_id
                    )));
                }
            }
        } else {
            for configured_sink in &self.config.sinks {
                if let Err(err) = sink::write_sink(configured_sink, &encoded) {
                    ctx.mark_delivery_failed();
                    self.metrics.record_event_dropped("transport");
                    self.notify_drop("transport");
                    let err_msg = format!("delivery_failed for {}: {err}", ctx.event_id);
                    self.notify_delivery_failed(ctx, &err_msg);
                    return Err(LozaError::Transport(err_msg));
                }
            }
        }
        ctx.mark_delivery_accepted(Some(&encoded));
        self.metrics.record_event_emitted(true);
        self.metrics.observe_emit_duration(started.elapsed());
        self.notify_emit(ctx);
        Ok(encoded)
    }

    pub fn flush(&self) -> Result<(), LozaError> {
        if let Some(runtime) = &self.async_runtime {
            runtime.flush().map_err(LozaError::Transport)?;
        }
        for configured_sink in &self.config.sinks {
            sink::flush_sink(configured_sink)
                .map_err(|err| LozaError::Transport(format!("flush failed: {err}")))?;
        }
        Ok(())
    }

    pub fn shutdown(&self) -> Result<(), LozaError> {
        self.shutdown_inner(None)
    }

    pub fn shutdown_with_timeout(&self, timeout: Duration) -> Result<(), LozaError> {
        self.shutdown_inner(Some(timeout))
    }

    fn shutdown_inner(&self, timeout: Option<Duration>) -> Result<(), LozaError> {
        self.closed.store(true, Ordering::Release);
        let _guard = self.shutdown_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown_completed.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(runtime) = &self.async_runtime {
            runtime
                .shutdown_with_timeout(timeout)
                .map_err(LozaError::Transport)?;
            self.shutdown_completed.store(true, Ordering::Release);
            return Ok(());
        }
        let sinks = self.config.sinks.clone();
        if let Some(dur) = timeout {
            let (tx, rx) = mpsc::sync_channel(1);
            thread::spawn(move || {
                let res = flush_sinks(&sinks).and_then(|_| close_sinks(&sinks));
                let _ = tx.send(res);
            });
            match rx.recv_timeout(dur) {
                Ok(Ok(())) => {
                    self.shutdown_completed.store(true, Ordering::Release);
                    Ok(())
                }
                Ok(Err(err)) => Err(LozaError::Transport(format!("shutdown failed: {err}"))),
                Err(RecvTimeoutError::Timeout) => Err(LozaError::Transport(format!(
                    "shutdown timed out after {}ms",
                    dur.as_millis()
                ))),
                Err(RecvTimeoutError::Disconnected) => Err(LozaError::Transport(
                    "shutdown worker disconnected".to_string(),
                )),
            }
        } else {
            flush_sinks(&sinks)
                .map_err(|err| LozaError::Transport(format!("flush failed: {err}")))?;
            close_sinks(&sinks)
                .map_err(|err| LozaError::Transport(format!("shutdown failed: {err}")))?;
            self.shutdown_completed.store(true, Ordering::Release);
            Ok(())
        }
    }

    pub fn metrics(&self) -> Arc<MetricsCollector> {
        self.metrics.clone()
    }

    pub fn debug(&self, message: impl Into<String>) -> Result<String, LozaError> {
        self.emit_immediate("debug", message)
    }

    pub fn info(&self, message: impl Into<String>) -> Result<String, LozaError> {
        self.emit_immediate("info", message)
    }

    pub fn warn(&self, message: impl Into<String>) -> Result<String, LozaError> {
        self.emit_immediate("warn", message)
    }

    pub fn error(&self, message: impl Into<String>) -> Result<String, LozaError> {
        self.emit_immediate("error", message)
    }

    pub fn fatal(&self, message: impl Into<String>) -> Result<String, LozaError> {
        self.emit_immediate("fatal", message)
    }

    pub fn notice(&self, message: impl Into<String>) -> Result<String, LozaError> {
        self.emit_immediate("notice", message)
    }

    pub fn breadcrumb(&self, message: impl Into<String>) -> Result<String, LozaError> {
        let mut ctx = self.start_event(
            Params::new("log.breadcrumb")
                .with_kind("log")
                .with_message(message),
        );
        ctx.level = "debug".to_string();
        let _ = ctx.finish("success");
        self.emit(&ctx)
    }

    pub fn fatal_exit(&self, message: impl Into<String>) -> ! {
        // Emit and flush before exiting, logging any errors to stderr
        if let Err(err) = self.emit_immediate("fatal", message) {
            eprintln!("loza: fatal event emit failed: {err}");
        }
        if let Err(err) = self.flush() {
            eprintln!("loza: flush on fatal exit failed: {err}");
        }
        std::process::exit(1)
    }

    pub fn drop_event(
        &self,
        ctx: &mut EventContext,
        reason: impl Into<String>,
    ) -> Result<(), LozaError> {
        let result = ctx.finish("abandoned");
        if result.is_ok() {
            ctx.partial = true;
            ctx.partial_reason = Some(reason.into());
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn cancel(&self, ctx: &mut EventContext) -> Result<(), LozaError> {
        let result = ctx.finish("cancelled");
        if result.is_ok() {
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn abandon(&self, ctx: &mut EventContext) -> Result<(), LozaError> {
        let result = ctx.finish("abandoned");
        if result.is_ok() {
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn retry(&self, ctx: &mut EventContext) -> Result<(), LozaError> {
        let result = ctx.finish("retried");
        if result.is_ok() {
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn partial(
        &self,
        ctx: &mut EventContext,
        reason: impl Into<String>,
    ) -> Result<(), LozaError> {
        let result = ctx.finish("partial");
        if result.is_ok() {
            ctx.partial = true;
            ctx.partial_reason = Some(reason.into());
            self.metrics.record_event_finished();
        }
        result
    }

    pub fn clone_event(&self, ctx: &EventContext) -> EventContext {
        ctx.clone()
    }

    pub fn link_event(&self, ctx: &mut EventContext, linked_id: impl Into<String>) {
        if ctx.ensure_mutable().is_err() {
            return;
        }
        let mut link = serde_json::Map::new();
        link.insert(
            "type".to_string(),
            serde_json::Value::String("event".to_string()),
        );
        link.insert(
            "target".to_string(),
            serde_json::Value::String(linked_id.into()),
        );
        ctx.links.push(link);
    }

    pub fn bind_event(&self, ctx: &EventContext) -> EventContext {
        ctx.clone()
    }

    pub fn wrap(&self, ctx: &mut EventContext, f: impl FnOnce(&mut EventContext)) {
        f(ctx);
    }

    pub fn with_process(
        &self,
        ctx: &mut EventContext,
        name: &str,
        f: impl FnOnce(&mut EventContext),
    ) {
        let process = ctx.start_process(name);
        f(ctx);
        process.finish(ctx, &[]);
    }

    pub fn with_group(
        &self,
        ctx: &mut EventContext,
        name: &str,
        f: impl FnOnce(&mut EventContext),
    ) {
        let group = ctx.start_group(name);
        f(ctx);
        group.finish(ctx, &[]);
    }

    pub fn with_timer(
        &self,
        ctx: &mut EventContext,
        name: &str,
        f: impl FnOnce(&mut EventContext),
    ) {
        let timer = ctx.start_timer(name);
        f(ctx);
        timer.stop(ctx, &[]);
    }

    pub fn measure(&self, ctx: &mut EventContext, name: &str, f: impl FnOnce(&mut EventContext)) {
        self.with_timer(ctx, name, f);
    }

    pub fn step(&self, ctx: &mut EventContext, name: &str, f: impl FnOnce(&mut EventContext)) {
        self.with_process(ctx, name, f);
    }

    pub fn phase(&self, ctx: &mut EventContext, name: &str, f: impl FnOnce(&mut EventContext)) {
        self.with_group(ctx, name, f);
    }

    pub fn span(&self, ctx: &mut EventContext, name: &str, f: impl FnOnce(&mut EventContext)) {
        self.with_timer(ctx, name, f);
    }

    fn emit_immediate(&self, level: &str, message: impl Into<String>) -> Result<String, LozaError> {
        let mut ctx = self.start_event(
            Params::new(format!("log.{level}"))
                .with_kind("log")
                .with_message(message),
        );
        ctx.level = level.to_string();
        let _ = ctx.finish("success");
        self.emit(&ctx)
    }

    fn validate(&self, ctx: &EventContext) -> Result<(), LozaError> {
        if !self.config.strict {
            if let Some(error) = ctx.pending_error() {
                return Err(LozaError::Validation(crate::errors::ValidationError::new(
                    None,
                    "pending_error",
                    error,
                )));
            }
            return Ok(());
        }
        if let Some(error) = ctx.pending_error() {
            return Err(LozaError::Validation(crate::errors::ValidationError::new(
                None,
                "pending_error",
                error,
            )));
        }
        if ctx.service.is_empty() {
            return Err(LozaError::Validation(crate::errors::ValidationError::new(
                Some("service"),
                "required",
                "strict mode requires a non-empty service".to_string(),
            )));
        }
        if ctx.event.is_empty() {
            return Err(LozaError::Validation(crate::errors::ValidationError::new(
                Some("event"),
                "required",
                "strict mode requires a non-empty event".to_string(),
            )));
        }
        if ctx.kind.is_empty() {
            return Err(LozaError::Validation(crate::errors::ValidationError::new(
                Some("kind"),
                "required",
                "strict mode requires a non-empty kind".to_string(),
            )));
        }
        Ok(())
    }

    fn notify_emit(&self, ctx: &EventContext) {
        if let Some(handler) = &self.config.stats_handler {
            handler.on_emit(ctx);
        }
    }

    fn notify_drop(&self, reason: &str) {
        if let Some(handler) = &self.config.stats_handler {
            handler.on_drop(reason);
        }
    }

    fn notify_delivery_failed(&self, ctx: &EventContext, error: &str) {
        if let Some(handler) = &self.config.stats_handler {
            handler.on_delivery_failed(ctx, error);
        }
    }
}

impl Logger {
    fn apply_attr(&self, ctx: &mut EventContext, attr: Attr) {
        if ctx.ensure_mutable().is_err() {
            return;
        }
        ctx.mark_active_if_created();
        if attr.sensitive {
            ctx.sensitive_keys.push(attr.key.clone());
        }
        if attr.hash_value {
            ctx.hash_keys.push(attr.key.clone());
        }
        let target = if let Some(key) = attr.key.strip_prefix("user.") {
            (&mut ctx.user, key.to_string())
        } else if let Some(key) = attr.key.strip_prefix("tenant.") {
            (&mut ctx.tenant, key.to_string())
        } else if let Some(key) = attr.key.strip_prefix("http.") {
            (&mut ctx.http, key.to_string())
        } else if let Some(key) = attr.key.strip_prefix("resource.") {
            (&mut ctx.resource, key.to_string())
        } else {
            (&mut ctx.attrs, attr.key.clone())
        };
        if let Err(err) = apply_path(
            target.0,
            &target.1,
            attr.value,
            DuplicatePolicy::parse(&self.config.duplicate_policy),
        ) {
            ctx.note_error(err);
        }
    }
}

enum EnqueueOutcome {
    Enqueued,
    DroppedNewest,
    EvictedOldest,
}

enum AsyncCommand {
    Event(String),
    Flush(SyncSender<Result<(), String>>),
    Shutdown(SyncSender<Result<(), String>>),
}

struct AsyncQueueState {
    items: VecDeque<AsyncCommand>,
    event_count: usize,
    closed: bool,
}

struct AsyncQueue {
    capacity: usize,
    state: Mutex<AsyncQueueState>,
    not_empty: Condvar,
    not_full: Condvar,
}

impl AsyncQueue {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            state: Mutex::new(AsyncQueueState {
                items: VecDeque::with_capacity(capacity),
                event_count: 0,
                closed: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    fn push_event(
        &self,
        encoded: String,
        policy: &crate::config::BackpressurePolicy,
    ) -> Result<EnqueueOutcome, String> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| "async queue lock poisoned".to_string())?;
        if guard.closed {
            return Err("async queue disconnected".to_string());
        }
        match policy {
            crate::config::BackpressurePolicy::Block => {
                while !guard.closed && guard.event_count >= self.capacity {
                    guard = self
                        .not_full
                        .wait(guard)
                        .map_err(|_| "async queue lock poisoned".to_string())?;
                }
                if guard.closed {
                    return Err("async queue disconnected".to_string());
                }
                guard.items.push_back(AsyncCommand::Event(encoded));
                guard.event_count += 1;
                self.not_empty.notify_one();
                Ok(EnqueueOutcome::Enqueued)
            }
            crate::config::BackpressurePolicy::Error => {
                if guard.event_count >= self.capacity {
                    return Err("async queue is full".to_string());
                }
                guard.items.push_back(AsyncCommand::Event(encoded));
                guard.event_count += 1;
                self.not_empty.notify_one();
                Ok(EnqueueOutcome::Enqueued)
            }
            crate::config::BackpressurePolicy::DropNewest => {
                if guard.event_count >= self.capacity {
                    return Ok(EnqueueOutcome::DroppedNewest);
                }
                guard.items.push_back(AsyncCommand::Event(encoded));
                guard.event_count += 1;
                self.not_empty.notify_one();
                Ok(EnqueueOutcome::Enqueued)
            }
            crate::config::BackpressurePolicy::DropOldest => {
                let evicted = if guard.event_count >= self.capacity {
                    if let Some(pos) = guard
                        .items
                        .iter()
                        .position(|cmd| matches!(cmd, AsyncCommand::Event(_)))
                    {
                        guard.items.remove(pos);
                        guard.event_count = guard.event_count.saturating_sub(1);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                guard.items.push_back(AsyncCommand::Event(encoded));
                guard.event_count += 1;
                self.not_empty.notify_one();
                if evicted {
                    Ok(EnqueueOutcome::EvictedOldest)
                } else {
                    Ok(EnqueueOutcome::Enqueued)
                }
            }
        }
    }

    fn push_control(&self, cmd: AsyncCommand) -> Result<(), String> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| "async queue lock poisoned".to_string())?;
        if guard.closed {
            return Err("async queue disconnected".to_string());
        }
        let closing = matches!(cmd, AsyncCommand::Shutdown(_));
        if closing {
            guard.closed = true;
        }
        guard.items.push_back(cmd);
        self.not_empty.notify_one();
        if closing {
            self.not_full.notify_all();
        }
        Ok(())
    }

    fn close(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.closed = true;
            self.not_empty.notify_all();
            self.not_full.notify_all();
        }
    }

    fn pop(&self) -> Option<AsyncCommand> {
        let mut guard = self.state.lock().ok()?;
        loop {
            if let Some(cmd) = guard.items.pop_front() {
                if matches!(cmd, AsyncCommand::Event(_)) {
                    guard.event_count = guard.event_count.saturating_sub(1);
                    self.not_full.notify_one();
                }
                return Some(cmd);
            }
            if guard.closed {
                return None;
            }
            guard = self.not_empty.wait(guard).ok()?;
        }
    }

    fn pop_timeout(&self, timeout: Duration) -> Result<AsyncCommand, RecvTimeoutError> {
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .state
            .lock()
            .map_err(|_| RecvTimeoutError::Disconnected)?;
        loop {
            if let Some(cmd) = guard.items.pop_front() {
                if matches!(cmd, AsyncCommand::Event(_)) {
                    guard.event_count = guard.event_count.saturating_sub(1);
                    self.not_full.notify_one();
                }
                return Ok(cmd);
            }
            if guard.closed {
                return Err(RecvTimeoutError::Disconnected);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(RecvTimeoutError::Timeout);
            }
            let (next_guard, wait_res) = self
                .not_empty
                .wait_timeout(guard, remaining)
                .map_err(|_| RecvTimeoutError::Disconnected)?;
            guard = next_guard;
            if wait_res.timed_out() && guard.items.is_empty() && !guard.closed {
                return Err(RecvTimeoutError::Timeout);
            }
        }
    }
}

struct AsyncRuntime {
    queue: Arc<AsyncQueue>,
    backpressure: crate::config::BackpressurePolicy,
    worker: Mutex<Option<JoinHandle<()>>>,
    shutdown_done: AtomicBool,
    shutdown_lock: Mutex<()>,
}

impl AsyncRuntime {
    fn new(
        sinks: Vec<crate::SinkConfig>,
        metrics: Arc<MetricsCollector>,
        stats_handler: Option<Arc<dyn StatsHandler>>,
        diagnostics: Arc<StderrDiagnostics>,
        async_config: crate::config::AsyncConfig,
    ) -> Result<Self, LozaError> {
        let queue_size = if async_config.queue_size == 0 {
            DEFAULT_ASYNC_QUEUE_SIZE
        } else {
            async_config.queue_size
        };
        let max_batch_bytes = if async_config.max_batch_bytes == 0 {
            DEFAULT_ASYNC_MAX_BATCH_BYTES
        } else {
            async_config.max_batch_bytes
        };
        let batch_size = async_config.batch_size.max(1);
        let flush_interval = Duration::from_millis(async_config.flush_interval_ms);
        let backpressure = async_config.backpressure.clone();
        let queue = Arc::new(AsyncQueue::new(queue_size));
        let worker_queue = Arc::clone(&queue);
        let worker_ctx = AsyncWorker {
            sinks,
            metrics,
            stats_handler,
            diagnostics,
            max_batch_bytes,
            batch_size,
            flush_interval,
        };
        let worker = thread::spawn(move || run_async_worker(worker_queue, worker_ctx));
        Ok(Self {
            queue,
            backpressure,
            worker: Mutex::new(Some(worker)),
            shutdown_done: AtomicBool::new(false),
            shutdown_lock: Mutex::new(()),
        })
    }

    fn enqueue(&self, encoded: String) -> Result<EnqueueOutcome, String> {
        self.queue.push_event(encoded, &self.backpressure)
    }

    fn flush(&self) -> Result<(), String> {
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        self.queue
            .push_control(AsyncCommand::Flush(ack_tx))
            .map_err(|err| format!("async flush send failed: {err}"))?;
        ack_rx
            .recv()
            .map_err(|err| format!("async flush ack failed: {err}"))?
    }

    fn shutdown_with_timeout(&self, timeout: Option<Duration>) -> Result<(), String> {
        let _guard = self.shutdown_lock.lock().unwrap_or_else(|e| e.into_inner());
        if self.shutdown_done.load(Ordering::Acquire) {
            return Ok(());
        }
        let (ack_tx, ack_rx) = mpsc::sync_channel(1);
        if self
            .queue
            .push_control(AsyncCommand::Shutdown(ack_tx))
            .is_err()
        {
            // Worker/queue already closed.
            if let Ok(mut worker) = self.worker.lock() {
                if let Some(handle) = worker.take() {
                    let _ = handle.join();
                }
            }
            self.shutdown_done.store(true, Ordering::Release);
            return Ok(());
        }
        let result = match timeout {
            Some(dur) => match ack_rx.recv_timeout(dur) {
                Ok(res) => res,
                Err(RecvTimeoutError::Timeout) => {
                    return Err(format!("shutdown timed out after {}ms", dur.as_millis()));
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err("async shutdown ack failed: disconnected".to_string());
                }
            },
            None => ack_rx
                .recv()
                .map_err(|err| format!("async shutdown ack failed: {err}"))?,
        };
        if let Ok(mut worker) = self.worker.lock() {
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
        self.shutdown_done.store(true, Ordering::Release);
        result
    }
}

impl Drop for AsyncRuntime {
    fn drop(&mut self) {
        self.queue.close();
        if let Ok(mut worker) = self.worker.lock() {
            if let Some(handle) = worker.take() {
                let _ = handle.join();
            }
        }
    }
}

/// State the async delivery worker needs in order to surface delivery failures.
struct AsyncWorker {
    sinks: Vec<crate::SinkConfig>,
    metrics: Arc<MetricsCollector>,
    stats_handler: Option<Arc<dyn StatsHandler>>,
    diagnostics: Arc<StderrDiagnostics>,
    max_batch_bytes: usize,
    batch_size: usize,
    flush_interval: Duration,
}

fn run_async_worker(queue: Arc<AsyncQueue>, worker: AsyncWorker) {
    let mut batcher = ByteBatcher::with_limits(worker.max_batch_bytes, worker.batch_size);
    let mut batch_deadline: Option<Instant> = None;
    loop {
        let command = if batcher.is_empty() || worker.flush_interval.is_zero() {
            match queue.pop() {
                Some(cmd) => cmd,
                None => {
                    let tail = batcher.drain();
                    if !tail.is_empty() {
                        deliver_batch(&worker, &tail);
                    }
                    break;
                }
            }
        } else {
            let deadline = batch_deadline.unwrap_or_else(|| Instant::now() + worker.flush_interval);
            let remaining = deadline.saturating_duration_since(Instant::now());
            match queue.pop_timeout(remaining) {
                Ok(cmd) => cmd,
                Err(RecvTimeoutError::Timeout) => {
                    let flushed = batcher.drain();
                    batch_deadline = None;
                    if !flushed.is_empty() {
                        deliver_batch(&worker, &flushed);
                    }
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => {
                    let tail = batcher.drain();
                    if !tail.is_empty() {
                        deliver_batch(&worker, &tail);
                    }
                    break;
                }
            }
        };

        match command {
            AsyncCommand::Event(encoded) => {
                if batcher.is_empty() && !worker.flush_interval.is_zero() {
                    batch_deadline = Some(Instant::now() + worker.flush_interval);
                }
                if let Some(flushed) = batcher.push(encoded) {
                    deliver_batch(&worker, &flushed);
                    batch_deadline = if !batcher.is_empty() && !worker.flush_interval.is_zero() {
                        Some(Instant::now() + worker.flush_interval)
                    } else {
                        None
                    };
                }
                if batcher.len() >= worker.batch_size {
                    let flushed = batcher.drain();
                    batch_deadline = None;
                    deliver_batch(&worker, &flushed);
                }
            }
            AsyncCommand::Flush(reply) => {
                let flushed = batcher.drain();
                batch_deadline = None;
                let result = flush_batch_reported(&worker, &flushed)
                    .and_then(|_| flush_sinks(&worker.sinks));
                let _ = reply.send(result);
            }
            AsyncCommand::Shutdown(reply) => {
                let flushed = batcher.drain();
                let result = flush_batch_reported(&worker, &flushed)
                    .and_then(|_| flush_sinks(&worker.sinks))
                    .and_then(|_| close_sinks(&worker.sinks));
                let _ = reply.send(result);
                break;
            }
        }
    }
}

/// Fire-and-forget batch delivery for the `Event` path. Sink errors are recorded
/// in metrics and reported to the stats handler because no caller can receive them.
fn deliver_batch(worker: &AsyncWorker, encoded_events: &[String]) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        flush_batch(&worker.sinks, encoded_events)
    }));
    match result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => report_delivery_failure(worker, encoded_events, &err),
        Err(panic) => {
            let msg = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "panic in async worker".to_string());
            report_delivery_failure(worker, encoded_events, &msg);
        }
    }
}

/// Caller-facing batch delivery (`flush`/`shutdown`): report telemetry for the
/// failure while still returning the error to the waiting caller.
fn flush_batch_reported(worker: &AsyncWorker, encoded_events: &[String]) -> Result<(), String> {
    let result = flush_batch(&worker.sinks, encoded_events);
    if let Err(err) = &result {
        report_delivery_failure(worker, encoded_events, err);
    }
    result
}

/// Record and notify a failed asynchronous batch delivery, mirroring the
/// synchronous transport-failure path in `emit_inner`.
fn report_delivery_failure(worker: &AsyncWorker, encoded_events: &[String], error: &str) {
    for _ in encoded_events {
        worker.metrics.record_event_dropped("transport");
        // These events were counted as emitted on enqueue; correct that signal
        // now that the sink write has actually failed.
        worker.metrics.record_event_emitted(false);
    }
    if let Some(handler) = &worker.stats_handler {
        for encoded in encoded_events {
            handler.on_drop("transport");
            // Batch payloads are serialized EventContexts for the built-in
            // schemas; custom schema payloads may not parse, in which case the
            // metrics above still capture the failure.
            if let Ok(ctx) = serde_json::from_str::<EventContext>(encoded) {
                handler.on_delivery_failed(&ctx, error);
            }
        }
    } else {
        worker.diagnostics.report(error);
    }
}

fn flush_batch(sinks: &[crate::SinkConfig], encoded_events: &[String]) -> Result<(), String> {
    if encoded_events.is_empty() {
        return Ok(());
    }
    for configured_sink in sinks {
        sink::write_batch_sink(configured_sink, encoded_events)
            .map_err(|err| format!("async delivery failed: {err}"))?;
    }
    Ok(())
}

fn flush_sinks(sinks: &[crate::SinkConfig]) -> Result<(), String> {
    for configured_sink in sinks {
        sink::flush_sink(configured_sink).map_err(|err| format!("flush failed: {err}"))?;
    }
    Ok(())
}

fn close_sinks(sinks: &[crate::SinkConfig]) -> Result<(), String> {
    for configured_sink in sinks {
        sink::close_sink(configured_sink).map_err(|err| format!("close failed: {err}"))?;
    }
    Ok(())
}

fn install_default_collector_sink(config: &mut Config) {
    let endpoint = config.collector_endpoint.trim();
    if endpoint.is_empty()
        || config.sinks.iter().any(is_http_batch_sink)
        || config.environment == "test"
    {
        return;
    }

    let resolved_api_key = if !config.api_key.trim().is_empty() {
        Some(config.api_key.trim().to_string())
    } else if config.basic_username.is_none() {
        std::env::var("LOZA_API_KEY")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .or_else(|| {
                std::env::var("LOZA_COLLECTOR_API_KEY")
                    .ok()
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
            })
    } else {
        None
    };

    let ingest_endpoint = if !config.collector_name.is_empty() {
        crate::config::collector_events_endpoint(endpoint, &config.collector_name)
    } else {
        let base = endpoint.trim_end_matches('/');
        let is_bare_base_url = base
            .split_once("://")
            .map(|(scheme, rest)| {
                !scheme.is_empty() && !rest.is_empty() && !rest.contains(['/', '?', '#'])
            })
            .unwrap_or(false);
        if is_bare_base_url {
            format!("{base}/events")
        } else {
            base.to_string()
        }
    };

    let http_batch = crate::SinkConfig::HttpBatch {
        endpoint: ingest_endpoint,
        api_key: resolved_api_key,
        basic_username: config.basic_username.clone(),
        basic_password: config.basic_password.clone(),
        headers: std::collections::BTreeMap::new(),
        insecure: config.insecure,
        timeout_ms: config.timeout_ms,
        max_batch_bytes: 256 * 1024,
        max_retries: config.async_config.max_retries,
        enable_compression: true,
        ndjson: false,
    };

    if config.sinks.is_empty() || config.sinks.iter().all(is_default_terminal_sink) {
        // All sinks are default terminal sinks (Stdout/Stderr) or empty — replace with HttpBatch
        config.sinks = vec![http_batch];
    } else {
        // Explicit non-default sinks exist — append HttpBatch alongside them
        config.sinks.push(http_batch);
    }
}

fn schema_supports_strict_validation(schema: &crate::SchemaConfig) -> bool {
    matches!(
        schema,
        crate::SchemaConfig::Default | crate::SchemaConfig::Nested
    )
}

fn apply_path(
    target: &mut Map<String, Value>,
    key: &str,
    value: Value,
    policy: DuplicatePolicy,
) -> Result<(), String> {
    if !key.contains('.') {
        if let Some(existing) = target.get(key).cloned() {
            let resolved = resolve_duplicate(existing, value, policy)?;
            target.insert(key.to_string(), resolved);
        } else {
            target.insert(key.to_string(), value);
        }
        return Ok(());
    }

    let mut current = target;
    let mut parts = key.split('.').peekable();
    while let Some(part) = parts.next() {
        if parts.peek().is_none() {
            if let Some(existing) = current.get(part).cloned() {
                let resolved = resolve_duplicate(existing, value, policy)?;
                current.insert(part.to_string(), resolved);
            } else {
                current.insert(part.to_string(), value);
            }
            return Ok(());
        }
        let entry = current
            .entry(part.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        current = entry.as_object_mut().expect("object");
    }
    Ok(())
}

fn is_http_batch_sink(sink: &crate::SinkConfig) -> bool {
    matches!(sink, crate::SinkConfig::HttpBatch { .. })
}

fn is_default_terminal_sink(sink: &crate::SinkConfig) -> bool {
    matches!(sink, crate::SinkConfig::Stdout | crate::SinkConfig::Stderr)
}

fn truncate_str_utf8(s: &mut String, max_bytes: usize) {
    if max_bytes == 0 || s.len() <= max_bytes {
        return;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
}

fn sanitize_json_value(
    value: &mut Value,
    max_field_bytes: usize,
    max_attrs_depth: usize,
    depth: usize,
) {
    match value {
        Value::String(s) => truncate_str_utf8(s, max_field_bytes),
        Value::Array(items) => {
            for item in items.iter_mut() {
                sanitize_json_value(item, max_field_bytes, max_attrs_depth, depth);
            }
        }
        Value::Object(map) => {
            let mut drop_keys: Vec<String> = Vec::new();
            for (k, v) in map.iter_mut() {
                if v.is_object() {
                    if max_attrs_depth > 0 && depth >= max_attrs_depth {
                        drop_keys.push(k.clone());
                        continue;
                    }
                    sanitize_json_value(v, max_field_bytes, max_attrs_depth, depth + 1);
                    if v.as_object().map(|m| m.is_empty()).unwrap_or(false) {
                        drop_keys.push(k.clone());
                    }
                } else {
                    sanitize_json_value(v, max_field_bytes, max_attrs_depth, depth);
                }
            }
            for k in drop_keys {
                map.remove(&k);
            }
        }
        _ => {}
    }
}

fn apply_security_limits_to_payload(payload: &mut Value, security: &crate::config::SecurityConfig) {
    let Some(obj) = payload.as_object_mut() else {
        return;
    };
    if security.max_attr_count > 0 {
        if let Some(Value::Object(attrs)) = obj.get_mut("attrs") {
            if attrs.len() > security.max_attr_count {
                let drop_keys: Vec<String> = attrs
                    .keys()
                    .skip(security.max_attr_count)
                    .cloned()
                    .collect();
                for k in drop_keys {
                    attrs.remove(&k);
                }
                attrs.insert("_truncated".to_string(), Value::Bool(true));
            }
        }
    }
    if security.max_field_bytes > 0 || security.max_attrs_depth > 0 {
        for key in ["attrs", "user", "tenant", "resource", "http"] {
            if let Some(section) = obj.get_mut(key) {
                sanitize_json_value(
                    section,
                    security.max_field_bytes,
                    security.max_attrs_depth,
                    1,
                );
            }
        }
        for key in ["checkpoints", "processes", "groups", "timers"] {
            if let Some(section) = obj.get_mut(key) {
                sanitize_json_value(
                    section,
                    security.max_field_bytes,
                    security.max_attrs_depth,
                    1,
                );
            }
        }
    }
}
