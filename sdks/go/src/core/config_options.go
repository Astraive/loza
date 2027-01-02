package core

import (
	"time"
)

// ConfigOption mutates and returns a Config.
type ConfigOption func(Config) Config

// ApplyConfig applies options to cfg in order.
func ApplyConfig(cfg Config, options ...ConfigOption) Config {
	for _, opt := range options {
		if opt != nil {
			cfg = opt(cfg)
		}
	}
	return cfg
}

// WithService applies service name.
func WithService(service string) ConfigOption {
	return func(cfg Config) Config { return cfg.WithService(service) }
}

// WithAlias applies logical alias metadata without changing service.
func WithAlias(alias string) ConfigOption {
	return func(cfg Config) Config { return cfg.WithAlias(alias) }
}

// WithVersion applies version.
func WithVersion(version string) ConfigOption {
	return func(cfg Config) Config { return cfg.WithVersion(version) }
}

// WithEnvironment applies environment.
func WithEnvironment(environment string) ConfigOption {
	return func(cfg Config) Config { return cfg.WithEnvironment(environment) }
}

// WithSink applies sink.
func WithSink(sink Sink) ConfigOption {
	return func(cfg Config) Config { return cfg.WithSink(sink) }
}

// WithSampler applies sampler.
func WithSampler(sampler Sampler) ConfigOption {
	return func(cfg Config) Config { return cfg.WithSampler(sampler) }
}

// WithEncoder applies encoder.
func WithEncoder(encoder Encoder) ConfigOption {
	return func(cfg Config) Config { return cfg.WithEncoder(encoder) }
}

// WithRedactor applies redactor.
func WithRedactor(redactor Redactor) ConfigOption {
	return func(cfg Config) Config { return cfg.WithRedactor(redactor) }
}

// WithSchema applies event schema.
func WithSchema(schema Schema) ConfigOption {
	return func(cfg Config) Config { return cfg.WithSchema(schema) }
}

// WithEventSchema applies event schema.
func WithEventSchema(schema Schema) ConfigOption {
	return func(cfg Config) Config { return cfg.WithEventSchema(schema) }
}

// WithAsync applies async enabled state.
func WithAsync(enabled bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithAsync(enabled) }
}

// WithAsyncQueue applies async queue size.
func WithAsyncQueue(size int) ConfigOption {
	return func(cfg Config) Config { return cfg.WithAsyncQueue(size) }
}

// WithWorkers applies async worker count.
func WithWorkers(workers int) ConfigOption {
	return func(cfg Config) Config { return cfg.WithWorkers(workers) }
}

// WithAsyncFlushInterval applies async flush interval.
func WithAsyncFlushInterval(interval time.Duration) ConfigOption {
	return func(cfg Config) Config { return cfg.WithAsyncFlushInterval(interval) }
}

// WithAsyncMaxBatchBytes applies async max batch size.
func WithAsyncMaxBatchBytes(maxBytes int) ConfigOption {
	return func(cfg Config) Config { return cfg.WithAsyncMaxBatchBytes(maxBytes) }
}

// WithBackpressure applies backpressure policy.
func WithBackpressure(policy BackpressurePolicy) ConfigOption {
	return func(cfg Config) Config { return cfg.WithBackpressure(policy) }
}

// WithDuplicatePolicy applies duplicate field policy.
func WithDuplicatePolicy(policy DuplicateFieldPolicy) ConfigOption {
	return func(cfg Config) Config { return cfg.WithDuplicatePolicy(policy) }
}

// WithStrict applies strict mode.
func WithStrict(strict bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithStrict(strict) }
}

// WithValidateEncoded controls post-encode spec contract validation in strict mode.
// Default true. Set false for custom schemas that deviate from LOZA shape.
func WithValidateEncoded(validate bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithValidateEncoded(validate) }
}

// WithEnricher applies context enricher.
func WithEnricher(enricher ContextEnricher) ConfigOption {
	return func(cfg Config) Config { return cfg.WithEnricher(enricher) }
}

// WithFallbackSink applies fallback sink.
func WithFallbackSink(sink Sink) ConfigOption {
	return func(cfg Config) Config { return cfg.WithFallbackSink(sink) }
}

// WithCollectorEndpoint applies the default collector endpoint.
func WithCollectorEndpoint(endpoint string) ConfigOption {
	return func(cfg Config) Config { return cfg.WithCollectorEndpoint(endpoint) }
}

// WithStatsHandler applies stats handler callbacks.
func WithStatsHandler(handler StatsHandler) ConfigOption {
	return func(cfg Config) Config { return cfg.WithStatsHandler(handler) }
}

// WithDeploymentID applies a deployment identifier.
func WithDeploymentID(deploymentID string) ConfigOption {
	return func(cfg Config) Config { return cfg.WithDeploymentID(deploymentID) }
}

// WithIncludeHost applies host metadata inclusion.
func WithIncludeHost(includeHost bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithIncludeHost(includeHost) }
}

// WithIncludeErrorStack controls whether error.stack is captured on error events.
func WithIncludeErrorStack(include bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithIncludeErrorStack(include) }
}

// WithErrorExtractor sets a custom error extractor hook.
func WithErrorExtractor(extractor ErrorExtractor) ConfigOption {
	return func(cfg Config) Config { return cfg.WithErrorExtractor(extractor) }
}

// WithPanicRecovery applies panic recovery behavior.
func WithPanicRecovery(panicRecovery bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithPanicRecovery(panicRecovery) }
}

// WithCollectorURL applies the collector URL.
func WithCollectorURL(url string) ConfigOption {
	return func(cfg Config) Config {
		cfg.CollectorURL = url
		return cfg
	}
}

// WithCollectorName applies the canonical collector slug used for scoped routes.
func WithCollectorName(name string) ConfigOption {
	return func(cfg Config) Config {
		cfg.CollectorName = name
		return cfg
	}
}

// WithTenantID applies the tenant ID.
func WithTenantID(tenantID string) ConfigOption {
	return func(cfg Config) Config {
		cfg.TenantID = tenantID
		return cfg
	}
}

// WithBatchSize applies the batch size.
func WithBatchSize(size int) ConfigOption {
	return func(cfg Config) Config {
		cfg.BatchSize = size
		return cfg
	}
}

// WithFlushInterval applies the flush interval.
func WithFlushInterval(interval time.Duration) ConfigOption {
	return func(cfg Config) Config {
		cfg.FlushInterval = interval
		return cfg
	}
}

// WithMaxBufferSize applies the maximum buffer size.
func WithMaxBufferSize(size int) ConfigOption {
	return func(cfg Config) Config {
		cfg.MaxBufferSize = size
		return cfg
	}
}

// WithMaxRetries applies the maximum retry attempts.
func WithMaxRetries(retries int) ConfigOption {
	return func(cfg Config) Config {
		cfg.MaxRetries = retries
		return cfg
	}
}

// WithMaxBackoff applies the maximum backoff duration.
func WithMaxBackoff(backoff time.Duration) ConfigOption {
	return func(cfg Config) Config {
		cfg.MaxBackoff = backoff
		return cfg
	}
}

// WithTimeout applies the request timeout.
func WithTimeout(timeout time.Duration) ConfigOption {
	return func(cfg Config) Config {
		cfg.Timeout = timeout
		return cfg
	}
}

// WithConnectionTimeout applies the connection timeout.
func WithConnectionTimeout(timeout time.Duration) ConfigOption {
	return func(cfg Config) Config {
		cfg.ConnectionTimeout = timeout
		return cfg
	}
}

// WithCompression applies the compression setting.
func WithCompression(enabled bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithCompression(enabled) }
}

// WithLevel applies the minimum log level. Events below this level are dropped.
func WithLevel(level Level) ConfigOption {
	return func(cfg Config) Config {
		cfg.Level = level
		return cfg
	}
}

// WithRegion applies the deployment region.
func WithRegion(region string) ConfigOption {
	return func(cfg Config) Config {
		cfg.Region = region
		return cfg
	}
}

// WithRelease applies the release version (alias for WithVersion).
func WithRelease(release string) ConfigOption { return WithVersion(release) }

// WithNamespace sets the logical namespace for the SDK client (multi-tenant).
func WithNamespace(namespace string) ConfigOption {
	return func(cfg Config) Config {
		cfg.Environment = namespace
		return cfg
	}
}

// WithAPIKey sets the ingest API key for collector authentication.
func WithAPIKey(apiKey string) ConfigOption {
	return func(cfg Config) Config {
		cfg.APIKey = apiKey
		return cfg
	}
}

// WithBasicAuth sets Collector Basic-auth credentials. API-key authentication
// still takes precedence when both are configured.
func WithBasicAuth(username, password string) ConfigOption {
	return func(cfg Config) Config {
		cfg.DSNUsername = username
		cfg.DSNPassword = password
		return cfg
	}
}

// WithInsecure allows plain HTTP connections for explicitly local development.
func WithInsecure(insecure bool) ConfigOption {
	return func(cfg Config) Config {
		cfg.Insecure = insecure
		cfg.codeSetInsecure = true
		return cfg
	}
}

// WithOtelBridge enables or disables OpenTelemetry bridge integration.
func WithOtelBridge(enabled bool) ConfigOption {
	return func(cfg Config) Config { return cfg.WithOTelBridge(enabled) }
}

// WithRetry configures the maximum retry attempts.
func WithRetry(maxRetries int) ConfigOption { return WithMaxRetries(maxRetries) }

// WithQueueSize sets the async queue size.
func WithQueueSize(size int) ConfigOption { return WithAsyncQueue(size) }

// WithLogger sets a custom logger instance as the parent.
func WithLogger(l *Logger) ConfigOption {
	return func(cfg Config) Config {
		if l != nil {
			l.mu.RLock()
			cfg = l.cfg
			l.mu.RUnlock()
		}
		return cfg
	}
}

// WithDSN parses a loza:// connection URI and applies the resolved values
// to the config. It retains the credential-free collector base URL and records
// the required collector slug so the default transport targets canonical
// /collectors/{collector}/events routes.
//
// Individual config options or env vars applied after WithDSN will override
// the DSN-derived values.
//
// Example:
//
//	config.NewClient(config.Production(),
//	    config.WithDSN("loza://key-id:key-secret@collector.example/demo?env=prod"),
//	)
func WithDSN(raw string) ConfigOption {
	return func(cfg Config) Config {
		d, username, password, err := parseSDKDSN(raw)
		if err != nil {
			// Record the parse error explicitly. An empty CollectorURL cannot
			// act as a sentinel: mergeCodeConfig ignores it and a defaults-file
			// URL would be used instead. Validate surfaces this field so both
			// New and NewClient fail on a malformed DSN.
			cfg.dsnErr = err
			return cfg
		}
		cfg.CollectorURL = d.BaseURL
		cfg.CollectorName = d.CollectorName
		cfg.Environment = d.Env
		if d.Service != "" {
			cfg.Service = d.Service
		}
		if username != "" {
			cfg.DSNUsername = username
			cfg.DSNPassword = password
		}
		cfg.Insecure = !d.TLS
		cfg.codeSetInsecure = true
		return cfg
	}
}

// Disabled returns a config preset that disables all output (no-op).
func Disabled() Config {
	return Config{
		Level:   LevelFatal,
		Encoder: JSONEncoder(),
		Sinks:   []Sink{NoopSink()},
		Sampler: SampleNone(),
		Async: AsyncConfig{
			Enabled: false,
		},
		FieldNaming: FieldNamingConfig{
			ExpandDotKeys: true,
		},
		DuplicateFieldPolicy: CanonicalWins,
		IDGen:                getGlobalIDGen(),
		Clock:                realClock{},
	}
}
