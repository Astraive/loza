package core

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/spec/dsn"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

// ── Field naming ──────────────────────────────────────────────────────────────

// FieldNamingConfig controls how custom attr keys are treated during encoding.
type FieldNamingConfig struct {
	// ExpandDotKeys splits keys like "user.id" into nested JSON objects.
	// Default: true.
	ExpandDotKeys bool
}

// ── Duplicate field policy ────────────────────────────────────────────────────

// StrictMode controls how the SDK handles custom attribute collisions with
// reserved canonical top-level fields.
type StrictMode string

const (
	// StrictModeWarn keeps canonical fields, drops colliding custom attrs, and logs a warning (default).
	StrictModeWarn StrictMode = "warn"
	// StrictModeEnforce rejects events whose custom attrs collide with canonical top-level fields.
	StrictModeEnforce StrictMode = "enforce"
	// StrictModeOff keeps canonical fields and drops colliding custom attrs silently.
	StrictModeOff StrictMode = "off"
)

// ParseStrictMode parses a three-valued strictMode string ("warn", "enforce", "off").
func ParseStrictMode(raw string) (StrictMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(StrictModeWarn):
		return StrictModeWarn, nil
	case string(StrictModeEnforce):
		return StrictModeEnforce, nil
	case string(StrictModeOff):
		return StrictModeOff, nil
	default:
		return "", fmt.Errorf("invalid strictMode %q: expected one of warn, enforce, off", raw)
	}
}

// ParseDuplicateFieldPolicy parses a legacy duplicate_policy string.
//
// Deprecated: Use ParseStrictMode and StrictMode instead.
func ParseDuplicateFieldPolicy(raw string) (DuplicateFieldPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "canonical_wins", "first_wins", "drop_duplicate_attr":
		return CanonicalWins, nil
	case "user_wins", "attr_wins", "attrs_win", "last_wins":
		return AttrWins, nil
	case "keep_both", "keep_both_under_attrs":
		return KeepBothUnderAttrs, nil
	case "error_on_duplicate", "error":
		return ErrorOnDuplicate, nil
	default:
		return CanonicalWins, fmt.Errorf("unknown duplicate_policy %q", raw)
	}
}

// DuplicateFieldPolicy controls what happens when a custom Attr has the same
// key as a canonical field (e.g. loza.String("service", "x") when service is
// already set from Params).
//
// Deprecated: Use StrictMode ("warn", "enforce", "off") instead.
type DuplicateFieldPolicy int

const (
	// CanonicalWins keeps the canonical value and silently drops the attr (default).
	CanonicalWins DuplicateFieldPolicy = iota
	// UserWins lets user attrs overwrite canonical fields when possible.
	UserWins
	// KeepBoth keeps the canonical value and moves the conflicting
	// attr under an "attrs" key.
	KeepBoth
	// Reserved for legacy DropDuplicateAttr numeric value (3).
	_
	// ErrorOnDuplicate returns an error when a custom attr conflicts with a canonical field.
	ErrorOnDuplicate

	// FirstWins keeps the first canonical value for duplicate canonical attrs.
	FirstWins = CanonicalWins
	// LastWins lets the latest duplicate attr overwrite canonical fields when possible.
	LastWins = UserWins

	// AttrWins overwrites the canonical field with the attr value.
	//
	// Deprecated: Use UserWins.
	AttrWins = UserWins
	// AttrsWin lets attrs overwrite canonical fields when possible.
	//
	// Deprecated: Use UserWins.
	AttrsWin = UserWins
	// KeepBothUnderAttrs keeps the canonical value and moves the conflicting
	// attr under an "attrs" key.
	//
	// Deprecated: Use KeepBoth.
	KeepBothUnderAttrs = KeepBoth
	// DropDuplicateAttr silently drops the attr (same as CanonicalWins).
	//
	// Deprecated: Use CanonicalWins.
	DropDuplicateAttr DuplicateFieldPolicy = 3
)

// ── Checkpoint config ─────────────────────────────────────────────────────────

// CheckpointConfig controls checkpoint behaviour.
type CheckpointConfig struct {
	// Enabled allows checkpoints to be recorded. Default: true.
	Enabled bool
	// EmitImmediately emits each checkpoint as a standalone log line in
	// addition to including it in the final event. Default: false.
	EmitImmediately bool
	// MaxCheckpoints caps how many checkpoints are stored per event. Default: 32.
	MaxCheckpoints int
}

// ── Async pipeline config ─────────────────────────────────────────────────────

// BackpressurePolicy determines what happens when the async queue is full.
type BackpressurePolicy int

const (
	// Block waits until space is available (default — protects against data loss).
	Block BackpressurePolicy = iota
	// DropNewest drops the incoming event when the queue is full.
	DropNewest
	// DropOldest discards the oldest queued event to make room.
	DropOldest
	// DropDebug drops debug-level events first under pressure.
	DropDebug
	// DropSampled drops sampled (non-error) events first.
	DropSampled
	// SyncFallback writes synchronously to sinks if the queue is full.
	SyncFallback
)

// AsyncConfig configures the background async emit pipeline.
type AsyncConfig struct {
	// Enabled turns on async mode. Default: true in Production(), false in Dev().
	Enabled bool
	// QueueSize is the channel depth. Default: 8192.
	QueueSize int
	// Workers is the number of goroutines draining the queue. Default: 4.
	Workers int
	// FlushInterval is how often buffered sinks are flushed. Default: 1s.
	FlushInterval time.Duration
	// MaxBatchBytes caps the byte size of each sink batch. Default: 4MB.
	MaxBatchBytes int
	// Backpressure controls what happens when the queue is full. Default: Block.
	Backpressure BackpressurePolicy
}

// ContextEnricher appends attrs derived from request/job context during Emit.
type ContextEnricher func(ctx context.Context) []Attr

// StatsHandler receives logger pipeline telemetry callbacks.
type StatsHandler interface {
	OnEmit(ev *Event)
	OnDrop(reason string)
	OnError(err error)
}

// DeliveryFailureHandler is an optional extension for StatsHandler
// implementations that want explicit delivery-failure callbacks.
type DeliveryFailureHandler interface {
	OnDeliveryFailed(ev *Event, err error)
}

// ── Top-level config ──────────────────────────────────────────────────────────

// Config is the top-level LOZA-Go configuration.
type Config struct {
	// ── Service identity ──────────────────────────────────────────────────────
	Service      string
	Alias        string
	Version      string
	Environment  string
	DeploymentID string
	Region       string
	TenantID     string // Multi-tenant identifier

	// ── Authentication ───────────────────────────────────────────────────────
	APIKey      string // Ingest API key (e.g., "lz_sec_live_k_xxx_yyyy")
	DSNUsername string // Private Basic username or public bearer capability from a DSN.
	DSNPassword string // Basic password; intentionally empty for lz_pub_ DSNs.
	Insecure    bool   // Allow plain HTTP (local dev only). Default: false.

	// ── Collector configuration ───────────────────────────────────────────────
	CollectorURL  string // Credential-free base URL of the LOZA collector (required)
	CollectorName string // Collector slug derived from a loza:// DSN path
	// ── Batching configuration ────────────────────────────────────────────────
	BatchSize     int           // Number of events per batch (default: 100)
	FlushInterval time.Duration // Time between automatic flushes (default: 5s)
	MaxBufferSize int           // Maximum events in buffer before dropping (default: 10000)

	// ── Retry configuration ───────────────────────────────────────────────────
	MaxRetries        int           // Maximum retry attempts (default: 3)
	MaxBackoff        time.Duration // Maximum backoff duration (default: 30s)
	Timeout           time.Duration // Request timeout (default: 10s)
	ConnectionTimeout time.Duration // Connection timeout (default: 5s)

	// ── Compression ───────────────────────────────────────────────────────────
	EnableCompression bool // Enable gzip compression for HTTP requests (default: true)

	// ── Log level ─────────────────────────────────────────────────────────────
	// Events below Level are dropped before encoding. Default: LevelInfo.
	Level Level

	// ── Pipeline components ───────────────────────────────────────────────────
	Sampler           Sampler
	Encoder           Encoder
	Schema            Schema
	Sink              Sink
	Sinks             []Sink
	Redactor          Redactor
	ErrorExtractor    ErrorExtractor
	Enricher          ContextEnricher
	FallbackSink      Sink
	StatsHandler      StatsHandler
	CollectorEndpoint string // Deprecated: use CollectorURL instead

	// ── Optional metadata ─────────────────────────────────────────────────────
	IncludeHost    bool // include os.Hostname() in every event
	IncludeRuntime bool // include Go runtime version
	IncludeSource  bool // include caller file:line and default error stacks (expensive)

	// ── Subsystem configs ─────────────────────────────────────────────────────
	Async                AsyncConfig
	FieldNaming          FieldNamingConfig
	DuplicateFieldPolicy DuplicateFieldPolicy
	Checkpoints          CheckpointConfig
	PanicRecovery        bool
	// OTelBridge enables OpenTelemetry trace context extraction from context.
	// When false (default), TraceFromOTel is skipped to avoid the ~50-100ns context.Value lookup.
	OTelBridge bool
	Security   SecurityConfig
	// StrictMode controls canonical field collision handling: "warn" (default),
	// "enforce", or "off".
	StrictMode StrictMode
	// Strict enables stronger runtime validation for event shape and attrs.
	// Deprecated for collision control: use StrictMode instead.
	Strict bool
	// ValidateEncoded controls post-encode spec contract validation in strict mode.
	// Default: true when Strict is true. Set false for custom schemas
	// (FlatSchema, ECSchema, DatadogSchema) that deviate from LOZA shape.
	ValidateEncoded bool

	// ── ID generation ─────────────────────────────────────────────────────────
	IDGen IDGenerator

	// ── Clock ─────────────────────────────────────────────────────────────────
	Clock Clock
	// dsnErr records a parse failure from the WithDSN code option. It is kept
	// explicitly (rather than encoded as an empty CollectorURL) so the error
	// survives config merging and is surfaced by Validate. An empty CollectorURL
	// is a valid zero value that mergeCodeConfig deliberately ignores, so it
	// cannot be used as an invalid-state sentinel.
	dsnErr                 error
	duplicatePolicyErr     error
	codeSetCompression     bool
	codeSetAsync           bool
	codeSetBackpressure    bool
	codeSetStrict          bool
	codeSetStrictMode      bool
	codeSetDuplicatePolicy bool
	codeSetValidateEncoded bool
	codeSetRedactByDefault bool
	codeSetAllowPII        bool
	codeSetDropOversized   bool
	codeSetInsecure        bool
}

// WithService returns a copy of cfg with Service set.
func (c Config) WithService(service string) Config {
	c.Service = service
	return c
}

// WithAlias returns a copy of cfg with the logical loza.alias metadata set.
func (c Config) WithAlias(alias string) Config {
	c.Alias = alias
	return c
}

// WithVersion returns a copy of cfg with Version set.
func (c Config) WithVersion(version string) Config {
	c.Version = version
	return c
}

// WithEnvironment returns a copy of cfg with Environment set.
func (c Config) WithEnvironment(environment string) Config {
	c.Environment = environment
	return c
}

// WithSink returns a copy of cfg with sink appended to its sinks.
//
// The Sinks slice is copied before appending so that Configs derived from the
// same parent never share a backing array: appending into spare capacity of a
// shared slice would otherwise overwrite sinks written by sibling Configs.
func (c Config) WithSink(sink Sink) Config {
	c.Sinks = append(append([]Sink(nil), c.Sinks...), sink)
	return c
}

// WithSampler sets the sampler.
func (c Config) WithSampler(s Sampler) Config {
	c.Sampler = s
	return c
}

// WithEncoder sets the encoder.
func (c Config) WithEncoder(e Encoder) Config {
	c.Encoder = e
	return c
}

// WithSchema sets the output event schema.
func (c Config) WithSchema(schema Schema) Config {
	c.Schema = schema
	return c
}

// WithEventSchema sets the output event schema.
func (c Config) WithEventSchema(schema Schema) Config {
	return c.WithSchema(schema)
}

// WithRedactor sets the redactor.
func (c Config) WithRedactor(r Redactor) Config {
	c.Redactor = r
	return c
}

// WithAsync enables or disables async mode.
func (c Config) WithAsync(enabled bool) Config {
	c.Async.Enabled = enabled
	c.codeSetAsync = true
	return c
}

// WithAsyncQueue sets async queue size and enables async mode.
func (c Config) WithAsyncQueue(size int) Config {
	c.Async.Enabled = true
	c.Async.QueueSize = size
	c.codeSetAsync = true
	return c
}

// WithWorkers sets async worker count and enables async mode.
func (c Config) WithWorkers(workers int) Config {
	c.Async.Enabled = true
	c.Async.Workers = workers
	c.codeSetAsync = true
	return c
}

// WithAsyncFlushInterval sets async flush interval and enables async mode.
func (c Config) WithAsyncFlushInterval(interval time.Duration) Config {
	c.Async.Enabled = true
	c.Async.FlushInterval = interval
	c.codeSetAsync = true
	return c
}

// WithAsyncMaxBatchBytes sets async max batch size and enables async mode.
func (c Config) WithAsyncMaxBatchBytes(maxBytes int) Config {
	c.Async.Enabled = true
	c.Async.MaxBatchBytes = maxBytes
	c.codeSetAsync = true
	return c
}

// WithBackpressure sets async backpressure policy.
func (c Config) WithBackpressure(policy BackpressurePolicy) Config {
	c.Async.Enabled = true
	c.Async.Backpressure = policy
	c.codeSetAsync = true
	c.codeSetBackpressure = true
	return c
}

// WithDuplicatePolicy sets duplicate field conflict policy.
//
// Deprecated: Use WithStrictMode instead.
func (c Config) WithDuplicatePolicy(policy DuplicateFieldPolicy) Config {
	c.DuplicateFieldPolicy = policy
	c.codeSetDuplicatePolicy = true
	return c
}

// WithStrictMode sets the three-valued strict mode ("warn", "enforce", "off").
func (c Config) WithStrictMode(mode StrictMode) Config {
	c.StrictMode = mode
	c.codeSetStrictMode = true
	return c
}

// WithStrict enables or disables strict mode validation.
//
// Deprecated: Use WithStrictMode instead.
func (c Config) WithStrict(strict bool) Config {
	c.Strict = strict
	c.codeSetStrict = true
	return c
}

// EffectiveStrictMode resolves the effective three-valued StrictMode from
// StrictMode and legacy DuplicateFieldPolicy / Strict adapters.
func (c Config) EffectiveStrictMode() StrictMode {
	if strings.TrimSpace(string(c.StrictMode)) != "" {
		if parsed, err := ParseStrictMode(string(c.StrictMode)); err == nil {
			return parsed
		}
	}
	if c.codeSetDuplicatePolicy || c.DuplicateFieldPolicy != CanonicalWins {
		switch c.DuplicateFieldPolicy {
		case ErrorOnDuplicate:
			return StrictModeEnforce
		default:
			return StrictModeWarn
		}
	}
	if c.Strict {
		return StrictModeEnforce
	}
	return StrictModeWarn
}

// WithValidateEncoded returns a copy of cfg with ValidateEncoded set.
func (c Config) WithValidateEncoded(validate bool) Config {
	c.ValidateEncoded = validate
	c.codeSetValidateEncoded = true
	return c
}

// WithEnricher sets a context enricher hook that runs during Emit(ctx).
func (c Config) WithEnricher(fn ContextEnricher) Config {
	c.Enricher = fn
	return c
}

// WithFallbackSink configures a sink used when primary sink writes fail.
func (c Config) WithFallbackSink(sink Sink) Config {
	c.FallbackSink = sink
	return c
}

func (c Config) WithCollectorEndpoint(endpoint string) Config {
	c.CollectorEndpoint = strings.TrimSpace(endpoint)
	return c
}

// WithAPIKey sets the ingest API key for collector authentication.
func (c Config) WithAPIKey(apiKey string) Config {
	c.APIKey = strings.TrimSpace(apiKey)
	return c
}

// WithBasicAuth sets the Collector Basic-auth credentials.
func (c Config) WithBasicAuth(username, password string) Config {
	c.DSNUsername = username
	c.DSNPassword = password
	return c
}

// WithInsecure allows plain HTTP connections (for local dev only).
func (c Config) WithInsecure(insecure bool) Config {
	c.Insecure = insecure
	c.codeSetInsecure = true
	return c
}

// WithStatsHandler sets callbacks for emit/drop/error telemetry.
func (c Config) WithStatsHandler(handler StatsHandler) Config {
	c.StatsHandler = handler
	return c
}

// WithDeploymentID sets the deployment identifier attached to emitted events.
func (c Config) WithDeploymentID(deploymentID string) Config {
	c.DeploymentID = strings.TrimSpace(deploymentID)
	return c
}

// WithIncludeHost controls whether the host name is attached to emitted events.
func (c Config) WithIncludeHost(includeHost bool) Config {
	c.IncludeHost = includeHost
	return c
}

// WithPanicRecovery controls whether lifecycle helpers recover panics.
func (c Config) WithPanicRecovery(panicRecovery bool) Config {
	c.PanicRecovery = panicRecovery
	return c
}

// WithOTelBridge enables OpenTelemetry trace context extraction from context.
// When enabled, StartEvent extracts trace_id and span_id from OTel span context.
// When disabled (default), the OTel context.Value lookup is skipped for performance.
func (c Config) WithOTelBridge(enabled bool) Config {
	c.OTelBridge = enabled
	return c
}

// WithRedactByDefault enables or disables redaction of sensitive fields by default.
func (c Config) WithRedactByDefault(redact bool) Config {
	c.Security.RedactByDefault = redact
	c.codeSetRedactByDefault = true
	return c
}

// WithAllowPII enables or disables PII exposure when RedactByDefault is true.
func (c Config) WithAllowPII(allow bool) Config {
	c.Security.AllowPII = allow
	c.codeSetAllowPII = true
	return c
}

// WithCompression enables or disables gzip compression for collector requests.
func (c Config) WithCompression(enabled bool) Config {
	c.EnableCompression = enabled
	c.codeSetCompression = true
	return c
}

// WithMaxFieldBytes sets the maximum byte size for individual field values.
func (c Config) WithMaxFieldBytes(max int) Config {
	c.Security.MaxFieldBytes = max
	return c
}

// WithMaxEventBytes sets the maximum byte size for entire events.
func (c Config) WithMaxEventBytes(max int) Config {
	c.Security.MaxEventBytes = max
	return c
}

// WithMaxAttrCount sets the maximum number of attributes per event.
func (c Config) WithMaxAttrCount(max int) Config {
	c.Security.MaxAttrCount = max
	return c
}

// WithMaxAttrsDepth sets the maximum nesting depth for event attributes.
func (c Config) WithMaxAttrsDepth(max int) Config {
	c.Security.MaxAttrsDepth = max
	return c
}

// WithDropOversizedEvents enables or disables dropping of events that exceed max_event_bytes.
func (c Config) WithDropOversizedEvents(drop bool) Config {
	c.Security.DropOversizedEvents = drop
	c.codeSetDropOversized = true
	return c
}

// Validate validates cfg and returns explicit field-level errors.
// In strict mode, additional config checks are enforced.
func (c Config) Validate() error {
	// A malformed loza:// DSN supplied via WithDSN is a hard configuration
	// error. Surface it before any other check so callers never receive a
	// silently misdirected client when DSN parsing failed.
	if c.dsnErr != nil {
		return &ConfigValidationError{
			Field:   "DSN",
			Problem: c.dsnErr.Error(),
		}
	}
	if c.duplicatePolicyErr != nil {
		return &ConfigValidationError{
			Field:   "DuplicateFieldPolicy",
			Problem: c.duplicatePolicyErr.Error(),
		}
	}
	if strings.TrimSpace(string(c.StrictMode)) != "" {
		if _, err := ParseStrictMode(string(c.StrictMode)); err != nil {
			return &ConfigValidationError{
				Field:   "StrictMode",
				Problem: err.Error(),
			}
		}
	}
	if c.DuplicateFieldPolicy < CanonicalWins || c.DuplicateFieldPolicy > ErrorOnDuplicate {
		return &ConfigValidationError{
			Field:   "DuplicateFieldPolicy",
			Problem: fmt.Sprintf("unknown duplicate field policy %d", c.DuplicateFieldPolicy),
		}
	}

	// Validate service name (required in strict mode)
	if c.Strict && strings.TrimSpace(c.Service) == "" {
		return &ConfigValidationError{
			Field:   "Service",
			Problem: "service name is required in strict mode",
		}
	}

	// Validate batch size
	if c.BatchSize < 0 {
		return &ConfigValidationError{
			Field:   "BatchSize",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.BatchSize),
		}
	}

	// Validate flush interval
	if c.FlushInterval < 0 {
		return &ConfigValidationError{
			Field:   "FlushInterval",
			Problem: fmt.Sprintf("must be >= 0 (got %s)", c.FlushInterval),
		}
	}

	// Validate max buffer size
	if c.MaxBufferSize < 0 {
		return &ConfigValidationError{
			Field:   "MaxBufferSize",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.MaxBufferSize),
		}
	}

	// Validate max retries
	if c.MaxRetries < 0 {
		return &ConfigValidationError{
			Field:   "MaxRetries",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.MaxRetries),
		}
	}

	// Validate max backoff
	if c.MaxBackoff < 0 {
		return &ConfigValidationError{
			Field:   "MaxBackoff",
			Problem: fmt.Sprintf("must be >= 0 (got %s)", c.MaxBackoff),
		}
	}

	// Validate timeout
	if c.Timeout < 0 {
		return &ConfigValidationError{
			Field:   "Timeout",
			Problem: fmt.Sprintf("must be >= 0 (got %s)", c.Timeout),
		}
	}

	// Validate connection timeout
	if c.ConnectionTimeout < 0 {
		return &ConfigValidationError{
			Field:   "ConnectionTimeout",
			Problem: fmt.Sprintf("must be >= 0 (got %s)", c.ConnectionTimeout),
		}
	}

	if c.Async.Enabled {
		if c.Async.QueueSize < 0 {
			return &ConfigValidationError{
				Field:   "Async.QueueSize",
				Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Async.QueueSize),
			}
		}
		if c.Async.Workers < 0 {
			return &ConfigValidationError{
				Field:   "Async.Workers",
				Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Async.Workers),
			}
		}
		if c.Async.FlushInterval < 0 {
			return &ConfigValidationError{
				Field:   "Async.FlushInterval",
				Problem: fmt.Sprintf("must be >= 0 (got %s)", c.Async.FlushInterval),
			}
		}
		if c.Async.MaxBatchBytes < 0 {
			return &ConfigValidationError{
				Field:   "Async.MaxBatchBytes",
				Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Async.MaxBatchBytes),
			}
		}
	}
	if c.Security.MaxFieldBytes < 0 {
		return &ConfigValidationError{
			Field:   "Security.MaxFieldBytes",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Security.MaxFieldBytes),
		}
	}
	if c.Security.MaxEventBytes < 0 {
		return &ConfigValidationError{
			Field:   "Security.MaxEventBytes",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Security.MaxEventBytes),
		}
	}
	if c.Security.MaxAttrCount < 0 {
		return &ConfigValidationError{
			Field:   "Security.MaxAttrCount",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Security.MaxAttrCount),
		}
	}
	if c.Security.MaxAttrsDepth < 0 {
		return &ConfigValidationError{
			Field:   "Security.MaxAttrsDepth",
			Problem: fmt.Sprintf("must be >= 0 (got %d)", c.Security.MaxAttrsDepth),
		}
	}
	if endpointURL, err := url.Parse(strings.TrimSpace(c.CollectorURL)); err == nil &&
		endpointURL.User != nil {
		return &ConfigValidationError{
			Field:   "CollectorURL",
			Problem: "collector credentials must be supplied through DSN or Basic-auth fields, not embedded in the endpoint URL",
		}
	}
	if c.DSNUsername == "" && c.DSNPassword != "" {
		return &ConfigValidationError{
			Field:   "DSNUsername/DSNPassword",
			Problem: "basic auth password requires a username",
		}
	}
	if c.DSNUsername != "" && c.DSNPassword == "" && !dsn.IsPublicCredentialUsername(c.DSNUsername) {
		return &ConfigValidationError{
			Field:   "DSNUsername/DSNPassword",
			Problem: "basic auth username requires a password unless it is an lz_pub_ capability",
		}
	}
	if strings.ContainsAny(c.DSNUsername, ":\t\r\n ") {
		return &ConfigValidationError{
			Field:   "DSNUsername",
			Problem: "basic auth username must not contain ':' or whitespace",
		}
	}
	// Bearer API keys and Basic-auth credentials are both secrets. Require TLS
	// whenever either is configured for a non-loopback host. Plaintext HTTP is
	// allowed automatically only for loopback development hosts. A DSN with
	// tls=false resolves to an http endpoint and is rejected here too.
	if c.DSNUsername != "" || c.APIKey != "" {
		if endpointURL, err := url.Parse(strings.TrimSpace(c.CollectorURL)); err == nil &&
			strings.EqualFold(endpointURL.Scheme, "http") &&
			!isLocalCollectorHost(endpointURL.Hostname()) {
			return &ConfigValidationError{
				Field:   "CollectorURL",
				Problem: "credentialed collector endpoints require TLS (HTTP is allowed only for loopback hosts)",
			}
		}
	}

	if !c.Strict {
		return nil
	}
	if c.Async.Enabled {
		if c.Async.QueueSize <= 0 {
			return &ConfigValidationError{
				Field:   "Async.QueueSize",
				Problem: fmt.Sprintf("must be > 0 in strict mode (got %d)", c.Async.QueueSize),
			}
		}
		if c.Async.Workers <= 0 {
			return &ConfigValidationError{
				Field:   "Async.Workers",
				Problem: fmt.Sprintf("must be > 0 in strict mode (got %d)", c.Async.Workers),
			}
		}
		if c.Async.FlushInterval <= 0 {
			return &ConfigValidationError{
				Field:   "Async.FlushInterval",
				Problem: fmt.Sprintf("must be > 0 in strict mode (got %s)", c.Async.FlushInterval),
			}
		}
		if c.Async.MaxBatchBytes <= 0 {
			return &ConfigValidationError{
				Field:   "Async.MaxBatchBytes",
				Problem: fmt.Sprintf("must be > 0 in strict mode (got %d)", c.Async.MaxBatchBytes),
			}
		}
	}
	return nil
}

// safeCollectorEndpoint strips URL userinfo before an endpoint is retained or
// passed to net/http. DSN credentials are carried separately in Config.
func safeCollectorEndpoint(raw string) string {
	endpoint := strings.TrimSpace(raw)
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return endpoint
	}
	parsed.User = nil
	return parsed.String()
}

func basicAuthorization(username, password string) string {
	token := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return "Basic " + token
}

func collectorRouteURL(baseURL, collectorName, route string) string {
	baseURL = strings.TrimRight(baseURL, "/")
	if collectorName == "" {
		return baseURL + route
	}
	return baseURL + "/collectors/" + url.PathEscape(collectorName) + route
}

func isLocalCollectorHost(host string) bool {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "localhost", "127.0.0.1", "::1":
		return true
	default:
		return false
	}
}

func validateCollectorCredentials(endpoint, apiKey, username, password string) error {
	if endpointURL, err := url.Parse(strings.TrimSpace(endpoint)); err == nil &&
		endpointURL.User != nil {
		return fmt.Errorf("loza: collector credentials must not be embedded in the endpoint URL")
	}
	if username == "" && password != "" {
		return fmt.Errorf("loza: basic auth password requires a username")
	}
	if username != "" && password == "" && !dsn.IsPublicCredentialUsername(username) {
		return fmt.Errorf("loza: basic auth username requires a password unless it is an lz_pub_ capability")
	}
	if apiKey == "" && username == "" {
		return nil
	}
	if username != "" && strings.ContainsAny(username, ":\t\r\n ") {
		return fmt.Errorf("loza: basic auth username must not contain ':' or whitespace")
	}
	// A Bearer API key is as sensitive as Basic-auth credentials. Apply the
	// same TLS requirement whenever either credential is present, instead of
	// returning early when no Basic-auth username was supplied.
	if username != "" || apiKey != "" {
		if endpointURL, err := url.Parse(strings.TrimSpace(endpoint)); err == nil &&
			strings.EqualFold(endpointURL.Scheme, "http") &&
			!isLocalCollectorHost(endpointURL.Hostname()) {
			return fmt.Errorf("loza: credentialed collector endpoints require TLS (HTTP is allowed only for loopback hosts)")
		}
	}
	return nil
}

// ValidateCredentialedEndpoint enforces the collector credential transport
// policy for HTTP sinks that accept arbitrary headers.
func ValidateCredentialedEndpoint(endpoint string, headers map[string]string) error {
	return validateCollectorCredentials(endpoint, bearerCredential(headers), "", "")
}

// ── Preset configs ────────────────────────────────────────────────────────────

// Dev returns a config suitable for local development:
// pretty-print JSON, stdout, sync, no sampling, debug level.
func Dev() Config {
	return Config{
		Level:             LevelDebug,
		Environment:       "development",
		Version:           envOr("LOZA_SERVICE_VERSION", "unknown"),
		IncludeHost:       true,
		Encoder:           PrettyJSONEncoder(),
		Sinks:             []Sink{StdoutSink()},
		BatchSize:         100,
		FlushInterval:     5 * time.Second,
		MaxBufferSize:     10000,
		MaxRetries:        3,
		MaxBackoff:        30 * time.Second,
		Timeout:           5 * time.Second,
		ConnectionTimeout: 5 * time.Second,
		EnableCompression: true,
		Async: AsyncConfig{
			Enabled: false,
		},
		FieldNaming: FieldNamingConfig{
			ExpandDotKeys: true,
		},
		Checkpoints: CheckpointConfig{
			Enabled:        true,
			MaxCheckpoints: 32,
		},
		DuplicateFieldPolicy: CanonicalWins,
		PanicRecovery:        true,
		Security: SecurityConfig{
			RedactByDefault:     false,
			AllowPII:            true,
			MaxFieldBytes:       speccontract.MaxAttrValueLength,
			MaxEventBytes:       speccontract.MaxEventBytes,
			MaxAttrCount:        512,
			MaxAttrsDepth:       speccontract.MaxAttrsDepth,
			DropOversizedEvents: true,
		},
		IDGen: getGlobalIDGen(),
		Clock: realClock{},
	}
}

// Production returns a config suitable for production:
// compact JSON, stdout, async, sample errors + slow requests, info level.
func Production() Config {
	return Config{
		Level:             LevelInfo,
		Environment:       envOr("LOZA_ENV", "production"),
		Version:           envOr("LOZA_SERVICE_VERSION", "unknown"),
		IncludeHost:       true,
		Encoder:           JSONEncoder(),
		Sinks:             []Sink{StdoutSink()},
		Sampler:           SampleAll(),
		BatchSize:         100,
		FlushInterval:     5 * time.Second,
		MaxBufferSize:     10000,
		MaxRetries:        3,
		MaxBackoff:        30 * time.Second,
		Timeout:           5 * time.Second,
		ConnectionTimeout: 5 * time.Second,
		EnableCompression: true,
		Async: AsyncConfig{
			Enabled:       true,
			QueueSize:     8192,
			Workers:       4,
			FlushInterval: time.Second,
			MaxBatchBytes: 4 * 1024 * 1024,
			Backpressure:  Block,
		},
		FieldNaming: FieldNamingConfig{
			ExpandDotKeys: true,
		},
		Checkpoints: CheckpointConfig{
			Enabled:        true,
			MaxCheckpoints: 32,
		},
		DuplicateFieldPolicy: CanonicalWins,
		PanicRecovery:        true,
		Security: SecurityConfig{
			RedactByDefault:     true,
			AllowPII:            false,
			MaxFieldBytes:       speccontract.MaxAttrValueLength,
			MaxEventBytes:       speccontract.MaxEventBytes,
			MaxAttrCount:        512,
			MaxAttrsDepth:       speccontract.MaxAttrsDepth,
			DropOversizedEvents: true,
		},
		IDGen: getGlobalIDGen(),
		Clock: realClock{},
	}
}

// Test returns a config suitable for unit tests:
// sync, no sinks, debug level.
func Test() Config {
	return Config{
		Level:             LevelDebug,
		Environment:       "test",
		Version:           "test",
		Encoder:           JSONEncoder(),
		Sinks:             []Sink{},
		BatchSize:         100,
		FlushInterval:     5 * time.Second,
		MaxBufferSize:     10000,
		MaxRetries:        3,
		MaxBackoff:        30 * time.Second,
		Timeout:           5 * time.Second,
		ConnectionTimeout: 5 * time.Second,
		EnableCompression: true,
		Async: AsyncConfig{
			Enabled: false,
		},
		FieldNaming: FieldNamingConfig{
			ExpandDotKeys: true,
		},
		Checkpoints: CheckpointConfig{
			Enabled:        true,
			MaxCheckpoints: 32,
		},
		DuplicateFieldPolicy: CanonicalWins,
		PanicRecovery:        false,
		Security: SecurityConfig{
			RedactByDefault:     false,
			AllowPII:            true,
			MaxFieldBytes:       speccontract.MaxAttrValueLength,
			MaxEventBytes:       speccontract.MaxEventBytes,
			MaxAttrCount:        512,
			MaxAttrsDepth:       speccontract.MaxAttrsDepth,
			DropOversizedEvents: true,
		},
		IDGen: getGlobalIDGen(),
		Clock: realClock{},
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// LoadFromEnvE loads configuration from environment variables and applies them
// to the provided config, returning any parse failures to the caller.
// Environment variables have the highest precedence per SDK_CONFORMANCE_CONTRACT.md,
// overriding SDK code config, user config files, and built-in defaults.
//
// When LOZA_DSN is set, it is parsed first and sets CollectorURL, Environment,
// Service, and Insecure. Individual env vars (LOZA_COLLECTOR_URL, etc.) override
// DSN-derived values when both are present. A malformed value is reported rather
// than silently ignored; other variables are still applied.
//
// Supported environment variables:
//   - LOZA_DSN: loza:// connection URI (sets CollectorURL, Environment, Service, Insecure)
//   - LOZA_COLLECTOR_URL: Collector endpoint URL (overrides DSN)
//   - LOZA_API_KEY: Collector API key
//   - LOZA_SERVICE_NAME: Service name
//   - LOZA_SERVICE_VERSION: Service version
//   - LOZA_ENVIRONMENT: Deployment environment
//   - LOZA_LOG_LEVEL: Minimum log level (debug, info, notice, warn, error, fatal)
//   - LOZA_TENANT_ID: Tenant identifier
//   - LOZA_BATCH_SIZE: Batch size for event buffering (integer)
//   - LOZA_FLUSH_INTERVAL: Flush interval duration (e.g., "5s")
//   - LOZA_MAX_BUFFER_SIZE: Maximum buffer size (integer)
//   - LOZA_MAX_RETRIES: Maximum retry attempts (integer)
//   - LOZA_MAX_BACKOFF: Maximum backoff duration (e.g., "30s")
//   - LOZA_TIMEOUT: Request timeout (e.g., "5s")
//   - LOZA_CONNECTION_TIMEOUT: Connection timeout (e.g., "5s")
//   - LOZA_ENABLE_COMPRESSION: Enable compression (strconv.ParseBool value)
func LoadFromEnvE(base Config) (Config, error) {
	cfg := base
	var errs []error
	record := func(name, value string, err error) {
		errs = append(errs, fmt.Errorf("loza: invalid %s=%q: %w", name, value, err))
	}

	// Load DSN first (sets CollectorURL, Environment, Service, Insecure, and
	// credential fields when userinfo is present). Individual env vars below
	// can override DSN-derived values.
	if rawDSN := os.Getenv("LOZA_DSN"); rawDSN != "" {
		if d, username, password, err := parseSDKDSN(rawDSN); err == nil {
			cfg.CollectorURL = d.BaseURL
			cfg.CollectorName = d.CollectorName
			cfg.Environment = d.Env
			if d.Service != "" {
				cfg.Service = d.Service
			}
			cfg.Insecure = !d.TLS
			if username != "" {
				cfg.DSNUsername = username
				cfg.DSNPassword = password
			}
		} else {
			// Surface the parse failure instead of silently ignoring it.
			record("LOZA_DSN", rawDSN, err)
		}
	}

	// Load collector URL (overrides DSN-derived value if both are set)
	if url := os.Getenv("LOZA_COLLECTOR_URL"); url != "" {
		cfg.CollectorURL = url
	}

	// Load authentication
	if apiKey := os.Getenv("LOZA_API_KEY"); apiKey != "" {
		cfg.APIKey = apiKey
	}

	// Load service identity
	if service := os.Getenv("LOZA_SERVICE_NAME"); service != "" {
		cfg.Service = service
	}
	if version := os.Getenv("LOZA_SERVICE_VERSION"); version != "" {
		cfg.Version = version
	}
	if env := os.Getenv("LOZA_ENVIRONMENT"); env != "" {
		cfg.Environment = env
	}
	if levelStr := os.Getenv("LOZA_LOG_LEVEL"); levelStr != "" {
		if lvl, err := parseLevelStrict(levelStr); err == nil {
			cfg.Level = lvl
		} else {
			record("LOZA_LOG_LEVEL", levelStr, err)
		}
	}
	if tenantID := os.Getenv("LOZA_TENANT_ID"); tenantID != "" {
		cfg.TenantID = tenantID
	}

	// Load batching configuration
	if batchSize := os.Getenv("LOZA_BATCH_SIZE"); batchSize != "" {
		if size, err := strconv.Atoi(batchSize); err == nil {
			cfg.BatchSize = size
		} else {
			record("LOZA_BATCH_SIZE", batchSize, err)
		}
	}
	if flushInterval := os.Getenv("LOZA_FLUSH_INTERVAL"); flushInterval != "" {
		if interval, err := time.ParseDuration(flushInterval); err == nil {
			cfg.FlushInterval = interval
		} else {
			record("LOZA_FLUSH_INTERVAL", flushInterval, err)
		}
	}
	if maxBufferSize := os.Getenv("LOZA_MAX_BUFFER_SIZE"); maxBufferSize != "" {
		if size, err := strconv.Atoi(maxBufferSize); err == nil {
			cfg.MaxBufferSize = size
		} else {
			record("LOZA_MAX_BUFFER_SIZE", maxBufferSize, err)
		}
	}

	// Load retry configuration
	if maxRetries := os.Getenv("LOZA_MAX_RETRIES"); maxRetries != "" {
		if retries, err := strconv.Atoi(maxRetries); err == nil {
			cfg.MaxRetries = retries
		} else {
			record("LOZA_MAX_RETRIES", maxRetries, err)
		}
	}
	if maxBackoff := os.Getenv("LOZA_MAX_BACKOFF"); maxBackoff != "" {
		if backoff, err := time.ParseDuration(maxBackoff); err == nil {
			cfg.MaxBackoff = backoff
		} else {
			record("LOZA_MAX_BACKOFF", maxBackoff, err)
		}
	}
	if timeout := os.Getenv("LOZA_TIMEOUT"); timeout != "" {
		if t, err := time.ParseDuration(timeout); err == nil {
			cfg.Timeout = t
		} else {
			record("LOZA_TIMEOUT", timeout, err)
		}
	}
	if connTimeout := os.Getenv("LOZA_CONNECTION_TIMEOUT"); connTimeout != "" {
		if t, err := time.ParseDuration(connTimeout); err == nil {
			cfg.ConnectionTimeout = t
		} else {
			record("LOZA_CONNECTION_TIMEOUT", connTimeout, err)
		}
	}

	// Load compression setting
	if compression := os.Getenv("LOZA_ENABLE_COMPRESSION"); compression != "" {
		if enabled, err := strconv.ParseBool(compression); err == nil {
			cfg.EnableCompression = enabled
		} else {
			record("LOZA_ENABLE_COMPRESSION", compression, err)
		}
	}

	// Load strictMode and legacy strict / duplicate_policy adapters
	if rawStrictMode := os.Getenv("LOZA_STRICT_MODE"); rawStrictMode != "" {
		if mode, err := ParseStrictMode(rawStrictMode); err == nil {
			cfg.StrictMode = mode
		} else {
			cfg.StrictMode = StrictMode(rawStrictMode)
			record("LOZA_STRICT_MODE", rawStrictMode, err)
		}
	}
	if rawStrict := os.Getenv("LOZA_STRICT"); rawStrict != "" {
		if strictVal, err := strconv.ParseBool(rawStrict); err == nil {
			cfg.Strict = strictVal
		} else {
			record("LOZA_STRICT", rawStrict, err)
		}
	}
	if rawPolicy := os.Getenv("LOZA_DUPLICATE_POLICY"); rawPolicy != "" {
		if policy, err := ParseDuplicateFieldPolicy(rawPolicy); err == nil {
			cfg.DuplicateFieldPolicy = policy
			cfg.codeSetDuplicatePolicy = true
		} else {
			cfg.duplicatePolicyErr = err
			record("LOZA_DUPLICATE_POLICY", rawPolicy, err)
		}
	}

	return cfg, errors.Join(errs...)
}

// LoadFromEnv loads configuration from environment variables and applies them
// to the provided config. Parse errors are discarded for backward compatibility;
// use LoadFromEnvE to surface configuration errors to callers.
func LoadFromEnv(base Config) Config {
	cfg, _ := LoadFromEnvE(base)
	return cfg
}

// parseSDKDSN keeps the SDK compatible with released spec modules that parse
// only credential-free endpoint strings while preserving the shared parser's
// endpoint semantics and the credentialed DSN contract.
func parseSDKDSN(raw string) (*dsn.LozaDSN, string, string, error) {
	parsed, err := dsn.Parse(raw)
	if err == nil {
		username, password := credentialedDSNUserinfo(raw)
		return parsed, username, password, nil
	}

	parsedURL, urlErr := url.Parse(raw)
	if urlErr != nil || parsedURL.User == nil {
		return nil, "", "", err
	}
	username, password := parsedURL.User.Username(), ""
	var hasPassword bool
	password, hasPassword = parsedURL.User.Password()
	if username == "" || !hasPassword || (password == "" && !dsn.IsPublicCredentialUsername(username)) {
		return nil, "", "", err
	}
	parsedURL.User = nil
	endpoint, endpointErr := dsn.Parse(parsedURL.String())
	if endpointErr != nil {
		return nil, "", "", err
	}
	return endpoint, username, password, nil
}

func credentialedDSNUserinfo(raw string) (string, string) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User == nil {
		return "", ""
	}
	password, ok := parsed.User.Password()
	if !ok {
		return "", ""
	}
	return parsed.User.Username(), password
}

// validateSDKConfig validates the SDK configuration per Requirement 32.5 and 32.6.
// Returns an error if required fields are missing or values are invalid.
func validateSDKConfig(cfg Config) error {
	if strings.TrimSpace(cfg.CollectorURL) == "" && strings.TrimSpace(cfg.CollectorEndpoint) != "" {
		cfg.CollectorURL = strings.TrimSpace(cfg.CollectorEndpoint)
	}
	if strings.TrimSpace(cfg.CollectorURL) == "" {
		return &ConfigValidationError{
			Field:   "CollectorURL",
			Problem: "collector_url is required (set LOZA_COLLECTOR_URL or pass WithCollectorURL)",
		}
	}
	if strings.TrimSpace(cfg.Service) == "" {
		return &ConfigValidationError{
			Field:   "Service",
			Problem: "service_name is required (set LOZA_SERVICE_NAME or pass WithService)",
		}
	}
	return cfg.Validate()
}

// NewClient creates a new Logger applying the full configuration precedence:
// environment variables (LOZA_*) > code initialization > configuration file > defaults.
//
// This implements SDK_CONFORMANCE_CONTRACT.md section 7.1.
//
// Environment variables have the highest precedence so operators can override
// service settings in containers and CI without code changes. The cfg parameter
// represents code-level configuration. A user config file is discovered from
// loza.yaml in the current directory or ~/.loza/config.yaml.
func NewClient(cfg Config) (*Logger, error) {
	base := Config{
		Level:   LevelInfo,
		Encoder: JSONEncoder(),
		Sinks:   []Sink{StdoutSink()},
		Async: AsyncConfig{
			Enabled:       true,
			QueueSize:     8192,
			Workers:       4,
			FlushInterval: time.Second,
			MaxBatchBytes: 4 * 1024 * 1024,
			Backpressure:  Block,
		},
		FieldNaming: FieldNamingConfig{
			ExpandDotKeys: true,
		},
		Checkpoints: CheckpointConfig{
			Enabled:        true,
			MaxCheckpoints: 32,
		},
		DuplicateFieldPolicy: CanonicalWins,
		PanicRecovery:        true,
		Security: SecurityConfig{
			RedactByDefault:     true,
			AllowPII:            false,
			MaxFieldBytes:       speccontract.MaxAttrValueLength,
			MaxEventBytes:       speccontract.MaxEventBytes,
			MaxAttrCount:        512,
			MaxAttrsDepth:       speccontract.MaxAttrsDepth,
			DropOversizedEvents: true,
		},
		IDGen: getGlobalIDGen(),
		Clock: realClock{},
	}

	combinedFileCfg := FileConfig{}
	defaultsFileCfg, err := LoadDefaultsFile()
	if err != nil {
		return nil, fmt.Errorf("loza: load defaults: %w", err)
	}
	combinedFileCfg = overlayFileConfig(combinedFileCfg, defaultsFileCfg)
	if userFileCfg, err := LoadFromFile(""); err != nil {
		if !errors.Is(err, ErrConfigFileNotFound) {
			return nil, fmt.Errorf("loza: load config: %w", err)
		}
	} else {
		combinedFileCfg = overlayFileConfig(combinedFileCfg, userFileCfg)
	}

	// Step 1: Apply YAML-based defaults and user config
	merged := mergeFileConfig(base, combinedFileCfg)

	// Step 2: Apply code-level config (overrides defaults and file config)
	merged = mergeCodeConfig(merged, cfg)

	// Step 3: Apply environment variables (highest precedence per contract).
	// Surface any malformed values instead of silently misconfiguring the producer.
	merged, err = LoadFromEnvE(merged)
	if err != nil {
		return nil, fmt.Errorf("loza: invalid environment configuration: %w", err)
	}

	// Step 4: Validate the final config before sanitizing the endpoint.
	// safeCollectorEndpoint strips URL userinfo, so validating first keeps the
	// embedded-credential rejection in Config.Validate reachable and avoids
	// silently dropping credentials supplied in LOZA_COLLECTOR_URL.
	if err := validateSDKConfig(merged); err != nil {
		return nil, fmt.Errorf("loza: invalid configuration: %w", err)
	}

	merged.CollectorURL = safeCollectorEndpoint(merged.CollectorURL)
	if strings.TrimSpace(merged.CollectorURL) == "" && strings.TrimSpace(merged.CollectorEndpoint) != "" {
		merged.CollectorURL = safeCollectorEndpoint(merged.CollectorEndpoint)
	}

	// If no explicit sink was configured, route events to the collector endpoint
	if shouldInstallDefaultCollectorSink(merged) {
		// Build headers from config (auth + service identity). Bearer API-key
		// authentication takes precedence over DSN Basic credentials.
		headers := make(map[string]string)
		if merged.APIKey != "" {
			headers["Authorization"] = "Bearer " + merged.APIKey
		} else if merged.DSNUsername != "" {
			headers["Authorization"] = basicAuthorization(merged.DSNUsername, merged.DSNPassword)
		}
		if merged.Service != "" {
			headers["X-Loza-Service"] = merged.Service
		}
		if merged.Environment != "" {
			headers["X-Loza-Env"] = merged.Environment
		}

		// Build a transport that honors the configured timeout, connection
		// timeout, retry count and backoff. Previously the default sink used
		// a hard-coded HTTP client and silently ignored all four settings.
		transport := NewHTTPTransport(HTTPTransportConfig{
			MaxRetries:        merged.MaxRetries,
			MaxBackoff:        merged.MaxBackoff,
			Timeout:           merged.Timeout,
			ConnectionTimeout: merged.ConnectionTimeout,
		})

		batchSink, err := HTTPBatchSink(HTTPBatchSinkConfig{
			Endpoint:           collectorRouteURL(merged.CollectorURL, merged.CollectorName, "/events"),
			Headers:            headers,
			BatchSize:          merged.BatchSize,
			FlushInterval:      merged.FlushInterval,
			MaxBufferSize:      merged.MaxBufferSize,
			Gzip:               merged.EnableCompression,
			DisableCompression: !merged.EnableCompression,
			Service:            merged.Service,
			Insecure:           merged.Insecure,
			Client:             transport.Client(),
			Transport:          transport,
			OnError: func(err error) {
				if merged.StatsHandler != nil {
					merged.StatsHandler.OnError(err)
				}
			},
			OnDrop: func(reason string) {
				if merged.StatsHandler != nil {
					merged.StatsHandler.OnDrop(reason)
				}
			},
		})
		if err != nil {
			return nil, fmt.Errorf("loza: initialize httpbatch sink: %w", err)
		}
		merged.Sinks = []Sink{batchSink}
		merged.Sink = batchSink
	}

	return New(merged)
}

func shouldInstallDefaultCollectorSink(cfg Config) bool {
	if strings.TrimSpace(cfg.CollectorURL) == "" {
		return false
	}
	if cfg.Sink != nil || len(cfg.Sinks) == 0 {
		return false
	}
	if len(cfg.Sinks) != 1 {
		return false
	}
	return cfg.Sinks[0].Name() == "stdout"
}

// mergeCodeConfig merges code-level config into base, with code taking precedence
// for any non-zero/non-nil fields.
func mergeCodeConfig(base, code Config) Config {
	// A DSN parse failure is a sticky code-level error: propagate it so the
	// final Validate call surfaces it instead of silently falling back to a
	// defaults-file or environment collector URL.
	if code.dsnErr != nil {
		base.dsnErr = code.dsnErr
	}
	if code.CollectorURL != "" {
		base.CollectorURL = code.CollectorURL
	}
	if code.CollectorEndpoint != "" {
		base.CollectorEndpoint = code.CollectorEndpoint
		// CollectorEndpoint is deprecated in favor of CollectorURL. Only use it
		// as a fallback when CollectorURL was not supplied in code, so the
		// supported field wins when both are provided.
		if code.CollectorURL == "" {
			base.CollectorURL = code.CollectorEndpoint
		}
	}
	if code.APIKey != "" {
		base.APIKey = code.APIKey
	}
	if code.DSNUsername != "" {
		base.DSNUsername = code.DSNUsername
		base.DSNPassword = code.DSNPassword
	}
	if code.codeSetInsecure || code.Insecure {
		base.Insecure = code.Insecure
	}
	if code.Service != "" {
		base.Service = code.Service
	}
	if code.Version != "" {
		base.Version = code.Version
	}
	if code.Environment != "" {
		base.Environment = code.Environment
	}
	if code.TenantID != "" {
		base.TenantID = code.TenantID
	}
	if code.CollectorName != "" {
		base.CollectorName = code.CollectorName
	}
	if code.BatchSize != 0 {
		base.BatchSize = code.BatchSize
	}
	if code.FlushInterval != 0 {
		base.FlushInterval = code.FlushInterval
	}
	if code.MaxBufferSize != 0 {
		base.MaxBufferSize = code.MaxBufferSize
	}
	if code.MaxRetries != 0 {
		base.MaxRetries = code.MaxRetries
	}
	if code.MaxBackoff != 0 {
		base.MaxBackoff = code.MaxBackoff
	}
	if code.Timeout != 0 {
		base.Timeout = code.Timeout
	}
	if code.ConnectionTimeout != 0 {
		base.ConnectionTimeout = code.ConnectionTimeout
	}
	if code.codeSetCompression {
		base.EnableCompression = code.EnableCompression
	}
	if code.Sink != nil {
		base.Sink = code.Sink
	}
	if len(code.Sinks) > 0 {
		base.Sinks = code.Sinks
	}
	if code.Sampler != nil {
		base.Sampler = code.Sampler
	}
	if code.Encoder != nil {
		base.Encoder = code.Encoder
	}
	if code.Redactor != nil {
		base.Redactor = code.Redactor
	}
	if code.Schema != nil {
		base.Schema = code.Schema
	}
	if code.Enricher != nil {
		base.Enricher = code.Enricher
	}
	if code.FallbackSink != nil {
		base.FallbackSink = code.FallbackSink
	}
	if code.StatsHandler != nil {
		base.StatsHandler = code.StatsHandler
	}
	if code.Level != 0 {
		base.Level = code.Level
	}
	if code.IDGen != nil {
		base.IDGen = code.IDGen
	}
	if code.Clock != nil {
		base.Clock = code.Clock
	}
	if code.codeSetAsync {
		base.Async.Enabled = code.Async.Enabled
		if code.Async.QueueSize != 0 {
			base.Async.QueueSize = code.Async.QueueSize
		}
		if code.Async.Workers != 0 {
			base.Async.Workers = code.Async.Workers
		}
		if code.Async.FlushInterval != 0 {
			base.Async.FlushInterval = code.Async.FlushInterval
		}
		if code.Async.MaxBatchBytes != 0 {
			base.Async.MaxBatchBytes = code.Async.MaxBatchBytes
		}
		if code.codeSetBackpressure {
			base.Async.Backpressure = code.Async.Backpressure
		}
	}
	// Merge security config if any field is set
	if code.Security.MaxFieldBytes != 0 || code.Security.MaxEventBytes != 0 || code.Security.MaxAttrCount != 0 || code.Security.MaxAttrsDepth != 0 {
		base.Security = code.Security
	}
	if code.codeSetRedactByDefault {
		base.Security.RedactByDefault = code.Security.RedactByDefault
	}
	if code.codeSetAllowPII {
		base.Security.AllowPII = code.Security.AllowPII
	}
	if code.codeSetDropOversized {
		base.Security.DropOversizedEvents = code.Security.DropOversizedEvents
	}
	if code.codeSetStrict {
		base.Strict = code.Strict
		base.codeSetStrict = true
	} else if code.Strict {
		base.Strict = true
	}
	if code.codeSetStrictMode || strings.TrimSpace(string(code.StrictMode)) != "" {
		base.StrictMode = code.StrictMode
		base.codeSetStrictMode = true
	}
	if code.codeSetDuplicatePolicy || code.DuplicateFieldPolicy != CanonicalWins {
		base.DuplicateFieldPolicy = code.DuplicateFieldPolicy
		base.codeSetDuplicatePolicy = true
	}
	if code.duplicatePolicyErr != nil {
		base.duplicatePolicyErr = code.duplicatePolicyErr
	}
	if code.codeSetValidateEncoded {
		base.ValidateEncoded = code.ValidateEncoded
	}
	if code.DeploymentID != "" {
		base.DeploymentID = code.DeploymentID
	}
	if code.Region != "" {
		base.Region = code.Region
	}
	return base
}
