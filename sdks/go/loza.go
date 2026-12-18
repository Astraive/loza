// Package loza provides canonical wide-event logging for Go services.
package loza

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/astraive/loza/sdks/go/src/core"
	"github.com/astraive/loza/sdks/go/src/cortex"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

// ── Types ───────────────────────────────────────────────────────────────────

type (
	// Attr is a typed key-value pair.
	Attr = core.Attr
	// Event is the canonical wide event.
	Event = core.Event
	// Params carries metadata to start an event.
	Params = core.Params
	// logger is the internal logging pipeline instance.
	logger = core.Logger
	// Logger is the public logging pipeline instance type.
	Logger = core.Logger
	// Config is the SDK configuration.
	Config = core.Config
	// FileConfig is the YAML-serializable SDK configuration.
	FileConfig = core.FileConfig
	// Level is the log level.
	Level = core.Level
	// Sink is the interface for event destinations.
	Sink = core.Sink
	// Sampler decides whether an event should be emitted.
	Sampler = core.Sampler
	// Encoder serializes events for sink delivery.
	Encoder = core.Encoder
	// Redactor masks sensitive data.
	Redactor = core.Redactor
	// SecurityConfig controls event-size and sensitive-data limits.
	SecurityConfig = core.SecurityConfig
	// BackpressurePolicy determines what happens when the async queue is full.
	BackpressurePolicy = core.BackpressurePolicy
	// StrictMode controls canonical field collision handling ("warn", "enforce", "off").
	StrictMode = core.StrictMode
	// DuplicateFieldPolicy controls custom attr collisions with canonical fields.
	//
	// Deprecated: Use StrictMode ("warn", "enforce", "off") instead.
	DuplicateFieldPolicy = core.DuplicateFieldPolicy //nolint:staticcheck // Backward-compatible deprecated re-export.
	// DuplicateFieldError is returned for ErrorOnDuplicate policy violations.
	DuplicateFieldError = core.DuplicateFieldError
	// DuplicateEmitError reports an already-emitted event rejected by the internal
	// state transition guard; public Logger Emit calls for emitted events return nil.
	DuplicateEmitError = core.DuplicateEmitError
	// EventClosedError is returned when mutating or finishing a closed event.
	EventClosedError = core.EventClosedError
	// EventAlreadyFinishedError is returned when finishing twice.
	EventAlreadyFinishedError = core.EventAlreadyFinishedError
	// EventState is the canonical event lifecycle state.
	EventState = core.EventState
	// ConfigValidationError is returned when config validation fails.
	ConfigValidationError = core.ConfigValidationError
	// EventFunc wraps operation code in lifecycle helpers.
	EventFunc = core.EventFunc
	// Schema controls final output shape for emitted events.
	Schema = core.Schema
	// EventView is a read-only event view for schemas.
	EventView = core.EventView
	// SchemaFunc maps EventView to output object.
	SchemaFunc = core.SchemaFunc
	// ContextEnricher derives attrs from context during Emit(ctx).
	ContextEnricher = core.ContextEnricher
	// StatsHandler receives logger telemetry callbacks.
	StatsHandler = core.StatsHandler
	// DeliveryFailureHandler receives explicit delivery-failure callbacks.
	DeliveryFailureHandler = core.DeliveryFailureHandler
	// MetricsRecorder records SDK and transport observability metrics.
	MetricsRecorder = core.MetricsRecorder
	// MetricsSnapshot is the stable cross-SDK metrics snapshot placeholder.
	MetricsSnapshot = map[string]any
	// TraceContextExtractor extracts trace and span IDs from a context.
	TraceContextExtractor = core.TraceContextExtractor
	// TraceHeaderInjector injects trace propagation headers into an HTTP header map.
	TraceHeaderInjector = core.TraceHeaderInjector
	// ConfigOption mutates and returns Config.
	ConfigOption = core.ConfigOption
	// IDGenerator generates unique string IDs for events.
	IDGenerator = core.IDGenerator

	// ── Sink config types ────────────────────────────────────────────────────

	// HTTPBatchSinkConfig configures the HTTP batch sink.
	HTTPBatchSinkConfig = core.HTTPBatchSinkConfig
	// RotatingFileConfig configures the rotating file sink.
	RotatingFileConfig = core.RotatingFileConfig
	// MemorySinkStore holds captured events for testing.
	MemorySinkStore = core.MemorySinkStore
	// CollectorSinkConfig configures the collector sink.
	CollectorSinkConfig = core.CollectorSinkConfig
	// JSONEventEncoder is the default JSON encoder.
	JSONEventEncoder = core.JSONEventEncoder

	// ── Cortex types ──────────────────────────────────────────────────────────

	// CortexClient is an HTTP client for the Cortex incident intelligence API.
	CortexClient = cortex.Client
	// IncidentContext is the result of incident reconstruction.
	IncidentContext = cortex.IncidentContext
	// GraphView represents a service or incident dependency graph.
	GraphView = cortex.GraphView
	// Remediation records a remediation action taken for an incident.
	Remediation = cortex.Remediation
	// RemediationFeedback records the outcome of a remediation action.
	RemediationFeedback = cortex.RemediationFeedback

	// ── Timing types ─────────────────────────────────────────────────────────

	// ProcessHandle tracks a running process step.
	ProcessHandle = core.ProcessHandle
	// TimerHandle tracks a running timer.
	TimerHandle = core.TimerHandle
	// GroupHandle tracks a running group phase.
	GroupHandle = core.GroupHandle
	// StopwatchHandle is a standalone elapsed-time measurer.
	StopwatchHandle = core.StopwatchHandle

	// ── Collector types ─────────────────────────────────────────────────────────

	// CollectorClient communicates with the LOZA collector REST API.
	CollectorClient = core.CollectorClient
	// CollectorClientConfig configures the collector client.
	CollectorClientConfig = core.CollectorClientConfig
	// QueryResult contains rows returned by collector queries.
	QueryResult = core.QueryResult
	// QueryValue is a typed LQL parameter.
	QueryValue = core.QueryValue
	// LQLQueryOptions controls server-side LQL compilation.
	LQLQueryOptions = core.LQLQueryOptions
	// LQLDiagnostic is a structured compiler diagnostic.
	LQLDiagnostic = core.LQLDiagnostic
	// LQLCompilationError reports structured LQL compilation failures.
	LQLCompilationError = core.LQLCompilationError

	// ── Test types ───────────────────────────────────────────────────────────────

	// MockSink is a test sink that records events.
	MockSink = core.MockSink
	// FakeClock implements the Clock interface with a controllable time.
	FakeClock = core.FakeClock
)

var (
	// ErrInvalidConfig indicates config validation failure.
	ErrInvalidConfig = core.ErrInvalidConfig
	// ErrConfigFileNotFound is returned when no config file is found.
	ErrConfigFileNotFound = core.ErrConfigFileNotFound
)

// ── Constants ────────────────────────────────────────────────────────────────

const (
	LOZA_SPEC_VERSION       = core.LOZA_SPEC_VERSION
	LOZA_INGEST_API_VERSION = core.LOZA_INGEST_API_VERSION
	LOZA_EVENT_VERSION      = core.LOZA_EVENT_VERSION

	StrictModeWarn    = core.StrictModeWarn
	StrictModeEnforce = core.StrictModeEnforce
	StrictModeOff     = core.StrictModeOff

	LevelDebug  = core.LevelDebug
	LevelInfo   = core.LevelInfo
	LevelNotice = core.LevelNotice
	LevelWarn   = core.LevelWarn
	LevelError  = core.LevelError
	LevelFatal  = core.LevelFatal

	// Backpressure policies
	Block        = core.Block
	DropNewest   = core.DropNewest
	DropOldest   = core.DropOldest
	DropDebug    = core.DropDebug
	DropSampled  = core.DropSampled
	SyncFallback = core.SyncFallback

	// Duplicate field policies
	CanonicalWins    = core.CanonicalWins
	UserWins         = core.UserWins
	FirstWins        = core.FirstWins
	LastWins         = core.LastWins
	KeepBoth         = core.KeepBoth
	ErrorOnDuplicate = core.ErrorOnDuplicate

	// Deprecated aliases — kept for backward compatibility
	//nolint:staticcheck
	AttrWins = core.AttrWins
	//nolint:staticcheck
	AttrsWin = core.AttrsWin
	//nolint:staticcheck
	KeepBothUnderAttrs = core.KeepBothUnderAttrs
	//nolint:staticcheck
	DropDuplicateAttr = core.DropDuplicateAttr

	EventStateCreated          = core.EventStateCreated
	EventStateActive           = core.EventStateActive
	EventStateFinished         = core.EventStateFinished
	EventStateEmitting         = core.EventStateEmitting
	EventStateEmitted          = core.EventStateEmitted
	EventStateInvalid          = core.EventStateInvalid
	EventStateDropped          = core.EventStateDropped
	EventStateEmitFailed       = core.EventStateEmitFailed
	EventStateSpooled          = core.EventStateSpooled
	EventStateDLQWritten       = core.EventStateDLQWritten
	EventStateFailedValidation = core.EventStateFailedValidation
	EventStateDeliveryFailed   = core.EventStateDeliveryFailed
)

// ── Global Lifecycle API ──────────────────────────────────────────────────────

// Default returns the global default logger instance.
func Default() *logger {
	return core.Default()
}

// Configure replaces the global default logger with a new one built from cfg.
func Configure(cfg Config) error {
	return core.Configure(cfg)
}

// SetDefault replaces the global default logger instance.
func SetDefault(l *logger) {
	core.SetDefault(l)
}

// Reset restores the global default logger to the SDK development preset.
func Reset() error {
	return core.Configure(core.Dev())
}

// PanicRecoveryEnabled reports whether wrapper helpers recover panics.
func PanicRecoveryEnabled() bool {
	return core.PanicRecoveryEnabled()
}

// CreateLoza creates a new Logger. Cross-language parity factory.
func CreateLoza(cfg Config) (*logger, error) {
	return core.New(cfg)
}

// New creates a new Logger. Idiomatic Go alias for CreateLoza.
func New(cfg Config) (*logger, error) {
	return core.New(cfg)
}

// TryNew creates a new Logger and returns validation errors instead of panicking.
func TryNew(cfg Config) (*logger, error) {
	return core.New(cfg)
}

// NewClient creates a new Logger applying the full configuration precedence:
// code initialization > environment variables > configuration file > defaults.
// This is the recommended way to create a production SDK client.
// Requirements: 32.1, 32.4, 32.5, 32.6, 32.7, 32.8, 32.9
func NewClient(cfg Config) (*logger, error) {
	return core.NewClient(cfg)
}

// LoadFromFile loads configuration from a loza.yaml file.
// If path is empty, it searches for loza.yaml in the current directory
// and then in ~/.loza/loza.yaml.
// Requirements: 32.3
func LoadFromFile(path string) (FileConfig, error) {
	return core.LoadFromFile(path)
}

// StartEvent begins a canonical wide event.
func StartEvent(ctx context.Context, params Params) context.Context {
	return Default().StartEvent(ctx, params)
}

// StartHTTPEvent starts an event with HTTP defaults.
func StartHTTPEvent(ctx context.Context, params Params) context.Context {
	if params.Kind == "" {
		params.Kind = "http"
	}
	if params.Event == "" {
		params.Event = "http.request"
	}
	return StartEvent(ctx, params)
}

// StartHTTPEventFromRequest starts an HTTP event using request metadata and propagated headers.
// It fills Method/Path defaults from r when absent, extracts W3C Trace Context and legacy
// correlation headers, and starts the event with child span correlation.
func StartHTTPEventFromRequest(r *http.Request, params Params) context.Context {
	ctx := context.Background()
	if r != nil {
		ctx = r.Context()
		if params.Method == "" {
			params.Method = r.Method
		}
		if params.Path == "" && r.URL != nil {
			params.Path = r.URL.Path
		}
		extracted := core.ExtractHTTPTraceContext(ctx, r.Header)
		if params.RequestID == "" {
			if extracted.RequestID != "" {
				params.RequestID = extracted.RequestID
			} else {
				params.RequestID = RequestIDFromHTTP(r)
			}
		}
		if params.TraceID == "" && extracted.TraceID != "" {
			params.TraceID = extracted.TraceID
		}
		if extracted.SpanID != "" {
			if params.ParentID == "" {
				params.ParentID = extracted.SpanID
			}
			if params.SpanID == "" {
				childSpan := core.GenerateSpanID()
				for childSpan == extracted.SpanID {
					childSpan = core.GenerateSpanID()
				}
				params.SpanID = childSpan
			}
		}
		if params.TraceFlags == "" && extracted.TraceFlags != "" {
			params.TraceFlags = extracted.TraceFlags
		}
		if params.TraceState == "" && extracted.TraceState != "" {
			params.TraceState = extracted.TraceState
		}
		if params.TraceVersion == "" && extracted.TraceVersion != "" {
			params.TraceVersion = extracted.TraceVersion
		}
	}
	return StartHTTPEvent(ctx, params)
}

// StartJobEvent starts a background job event.
func StartJobEvent(ctx context.Context, params Params) context.Context {
	if params.Kind == "" {
		params.Kind = "job"
	}
	if params.Event == "" {
		params.Event = "job.run"
	}
	return StartEvent(ctx, params)
}

// StartQueueEvent starts a queue-processing event.
func StartQueueEvent(ctx context.Context, params Params) context.Context {
	if params.Kind == "" {
		params.Kind = "queue"
	}
	if params.Event == "" {
		params.Event = "queue.process"
	}
	return StartEvent(ctx, params)
}

// StartCLIEvent starts a CLI execution event.
func StartCLIEvent(ctx context.Context, params Params) context.Context {
	if params.Kind == "" {
		params.Kind = "cli"
	}
	if params.Event == "" {
		params.Event = "cli.run"
	}
	return StartEvent(ctx, params)
}

// StartCronEvent starts a cron execution event.
func StartCronEvent(ctx context.Context, params Params) context.Context {
	if params.Kind == "" {
		params.Kind = "cron"
	}
	if params.Event == "" {
		params.Event = "cron.run"
	}
	return StartEvent(ctx, params)
}

// StartJob is a convenience wrapper for named jobs.
func StartJob(ctx context.Context, name string) context.Context {
	return StartJobEvent(ctx, Params{Event: "job." + name, Custom: []Attr{JobName(name)}})
}

// StartQueueJob is a convenience wrapper for queue jobs.
func StartQueueJob(ctx context.Context, queue, messageID string) context.Context {
	return StartQueueEvent(ctx, Params{
		Event: "queue." + queue,
		Custom: []Attr{
			QueueName(queue),
			MessageID(messageID),
		},
	})
}

// StartCron is a convenience wrapper for cron jobs.
func StartCron(ctx context.Context, name string) context.Context {
	return StartCronEvent(ctx, Params{Event: "cron." + name, Custom: []Attr{JobName(name)}})
}

// RunEvent wraps an operation in the canonical lifecycle.
func RunEvent(ctx context.Context, params Params, fn EventFunc, finishAttrs ...Attr) error {
	return core.RunEvent(ctx, params, fn, finishAttrs...)
}

// RunHTTP wraps an operation in an HTTP canonical event lifecycle.
func RunHTTP(ctx context.Context, params Params, fn EventFunc, finishAttrs ...Attr) error {
	return core.RunHTTP(ctx, params, fn, finishAttrs...)
}

// RunJob wraps an operation in a job canonical event lifecycle.
func RunJob(ctx context.Context, params Params, fn EventFunc, finishAttrs ...Attr) error {
	return core.RunJob(ctx, params, fn, finishAttrs...)
}

// RunQueue wraps an operation in a queue canonical event lifecycle.
func RunQueue(ctx context.Context, params Params, fn EventFunc, finishAttrs ...Attr) error {
	return core.RunQueue(ctx, params, fn, finishAttrs...)
}

// RunCLI wraps an operation in a CLI canonical event lifecycle.
func RunCLI(ctx context.Context, params Params, fn EventFunc, finishAttrs ...Attr) error {
	return core.RunCLI(ctx, params, fn, finishAttrs...)
}

// RunCron wraps an operation in a cron canonical event lifecycle.
func RunCron(ctx context.Context, params Params, fn EventFunc, finishAttrs ...Attr) error {
	return core.RunCron(ctx, params, fn, finishAttrs...)
}

// Enrich appends attrs to the event in ctx.
func Enrich(ctx context.Context, attrs ...Attr) error {
	return Default().Enrich(ctx, attrs...)
}

// Append appends attrs to the event in ctx.
func Append(ctx context.Context, attrs ...Attr) error {
	return Default().Append(ctx, attrs...)
}

// Add appends a value to an array field on the event in ctx.
func Add(ctx context.Context, key string, value interface{}) error {
	return Default().Add(ctx, key, value)
}

// Set upserts attrs on the event in ctx.
func Set(ctx context.Context, attrs ...Attr) error {
	return Default().Set(ctx, attrs...)
}

// Merge merges attrs into a named group on the event in ctx.
func Merge(ctx context.Context, group string, attrs ...Attr) error {
	return Default().Merge(ctx, group, attrs...)
}

// Delete removes attrs by key from the event in ctx.
func Delete(ctx context.Context, keys ...string) error {
	return Default().Delete(ctx, keys...)
}

// Get fetches a value by key (dot-path supported) from event in ctx.
func Get(ctx context.Context, key string) (any, bool) {
	return Default().Get(ctx, key)
}

// GetGroup fetches a group object from event in ctx.
func GetGroup(ctx context.Context, name string) (map[string]any, bool) {
	return Default().GetGroup(ctx, name)
}

// EnrichGroup appends attrs as a named group.
func EnrichGroup(ctx context.Context, key string, attrs ...Attr) error {
	return Default().EnrichGroup(ctx, key, attrs...)
}

// Finish records outcome and duration.
func Finish(ctx context.Context, outcome string, attrs ...Attr) error {
	return Default().Finish(ctx, outcome, attrs...)
}

// FinishError records error outcome and metadata.
func FinishError(ctx context.Context, err error, attrs ...Attr) error {
	return Default().FinishError(ctx, err, attrs...)
}

// Emit delivers the event.
func Emit(ctx context.Context) error {
	return Default().Emit(ctx)
}

// EmitEvent delivers an event directly.
func EmitEvent(ev *Event) error {
	return Default().EmitEvent(ev)
}

// NewEvent creates a manual event instance.
func NewEvent(params Params) *Event {
	return core.NewEvent(params)
}

// Checkpoint records a named breadcrumb.
func Checkpoint(ctx context.Context, name string, attrs ...Attr) error {
	return Default().Checkpoint(ctx, name, attrs...)
}

// Process starts a named process step and returns a handle to finish it.
func Process(ctx context.Context, name string, attrs ...Attr) (*ProcessHandle, error) {
	return Default().Process(ctx, name, attrs...)
}

// StartProcess is an alias for Process.
func StartProcess(ctx context.Context, name string, attrs ...Attr) (*ProcessHandle, error) {
	return Default().StartProcess(ctx, name, attrs...)
}

// FinishProcess completes a process handle.
func FinishProcess(h *ProcessHandle, attrs ...Attr) error {
	return Default().FinishProcess(h, attrs...)
}

// FinishProcessError completes a process handle with error metadata.
func FinishProcessError(h *ProcessHandle, err error, statusCode int, attrs ...Attr) error {
	return Default().FinishProcessError(h, err, statusCode, attrs...)
}

// StartTimer starts a named timer and returns a handle to stop it.
func StartTimer(ctx context.Context, name string, attrs ...Attr) (*TimerHandle, error) {
	return Default().StartTimer(ctx, name, attrs...)
}

// Timer is an alias for StartTimer.
func Timer(ctx context.Context, name string, attrs ...Attr) (*TimerHandle, error) {
	return Default().Timer(ctx, name, attrs...)
}

// StopTimer completes a timer handle.
func StopTimer(h *TimerHandle, attrs ...Attr) error {
	return Default().StopTimer(h, attrs...)
}

// StartGroup starts a named group phase and returns a handle to finish it.
func StartGroup(ctx context.Context, name string, attrs ...Attr) (*GroupHandle, error) {
	return Default().StartGroup(ctx, name, attrs...)
}

// FinishGroup completes a group handle.
func FinishGroup(h *GroupHandle, attrs ...Attr) error {
	return Default().FinishGroup(h, attrs...)
}

// Stopwatch creates a standalone stopwatch for manual timing.
func Stopwatch() *StopwatchHandle {
	return core.Stopwatch()
}

// Measure runs fn, measures its duration, and returns it as an Attr.
func Measure(name string, fn func()) Attr { return core.Measure(name, fn) }

// Step runs fn as a named process step on the event in ctx.
func Step(ctx context.Context, name string, fn func() error) error { return core.Step(ctx, name, fn) }

// Phase runs fn as a named group phase on the event in ctx.
func Phase(ctx context.Context, name string, fn func() error) error { return core.Phase(ctx, name, fn) }

// Span runs fn as a named timer span on the event in ctx.
func Span(ctx context.Context, name string, fn func() error) error { return core.Span(ctx, name, fn) }

// WithProcess is an alias for Step — runs fn as a named process step.
func WithProcess(ctx context.Context, name string, fn func() error, attrs ...Attr) error {
	return core.WithProcess(ctx, name, fn, attrs...)
}

// WithGroup is an alias for Phase — runs fn as a named group phase.
func WithGroup(ctx context.Context, name string, fn func() error, attrs ...Attr) error {
	return core.WithGroup(ctx, name, fn, attrs...)
}

// WithTimer is an alias for Span — runs fn as a named timer span.
func WithTimer(ctx context.Context, name string, fn func() error, attrs ...Attr) error {
	return core.WithTimer(ctx, name, fn, attrs...)
}

// FinishGroupError completes a group handle with an error and status code.
func FinishGroupError(h *GroupHandle, err error, statusCode int, attrs ...Attr) error {
	return core.FinishGroupError(h, err, statusCode, attrs...)
}

// Flush drains the queue.
func Flush(ctx context.Context) error {
	return Default().Flush(ctx)
}

// Shutdown drains and closes all sinks.
func Shutdown(ctx context.Context) error {
	return Default().Shutdown(ctx)
}

// ShutdownTimeout drains and closes sinks with timeout-bound context.
func ShutdownTimeout(timeout time.Duration) error {
	if timeout <= 0 {
		return fmt.Errorf("loza: shutdown timeout must be > 0 (got %s)", timeout)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return Shutdown(ctx)
}

// MustShutdown drains and closes sinks, panicking on error.
func MustShutdown(timeout time.Duration) {
	if err := ShutdownTimeout(timeout); err != nil {
		panic(err)
	}
}

// Alias creates a same-config child Logger that emits loza.alias metadata.
func Alias(service string) (*logger, error) {
	return Default().Alias(service)
}

// ── Lifecycle outcome helpers ─────────────────────────────────────────────────

func Drop(ctx context.Context, reason string) error    { return Default().Drop(ctx, reason) }
func Cancel(ctx context.Context, reason string) error  { return Default().Cancel(ctx, reason) }
func Abandon(ctx context.Context, reason string) error { return Default().Abandon(ctx, reason) }
func Retry(ctx context.Context, attrs ...Attr) error   { return Default().Retry(ctx, attrs...) }
func Partial(ctx context.Context, attrs ...Attr) error { return Default().Partial(ctx, attrs...) }
func CloneEvent(ctx context.Context) (*Event, error)   { return Default().CloneEvent(ctx) }
func LinkEvent(ctx context.Context, target string, attrs ...Attr) (context.Context, error) {
	return Default().LinkEvent(ctx, target, attrs...)
}
func CurrentEvent(ctx context.Context) (*Event, bool) { return Default().CurrentEvent(ctx) }

// Wrap wraps fn in a named event lifecycle and returns the error.
func Wrap(name string, fn func() error) error { return core.Wrap(name, fn) }

// ── Immediate logging API ─────────────────────────────────────────────────────

func Debug(msg string, attrs ...Attr)                     { Default().Debug(msg, attrs...) }
func Info(msg string, attrs ...Attr)                      { Default().Info(msg, attrs...) }
func Notice(msg string, attrs ...Attr)                    { Default().Notice(msg, attrs...) }
func Warn(msg string, attrs ...Attr)                      { Default().Warn(msg, attrs...) }
func Error(msg string, attrs ...Attr)                     { Default().Error(msg, attrs...) }
func Fatal(msg string, attrs ...Attr)                     { Default().Fatal(msg, attrs...) }
func Track(name string, attrs ...Attr)                    { Default().Track(name, attrs...) }
func Audit(name string, attrs ...Attr)                    { Default().Audit(name, attrs...) }
func Security(name string, attrs ...Attr)                 { Default().Security(name, attrs...) }
func Metric(name string, value float64, attrs ...Attr)    { Default().Metric(name, value, attrs...) }
func Count(name string, value int64, attrs ...Attr)       { Default().Count(name, value, attrs...) }
func Gauge(name string, value float64, attrs ...Attr)     { Default().Gauge(name, value, attrs...) }
func Histogram(name string, value float64, attrs ...Attr) { Default().Histogram(name, value, attrs...) }
func Breadcrumb(name string, attrs ...Attr)               { Default().Breadcrumb(name, attrs...) }

// DebugContext emits an immediate debug log line with explicit context and event name.
func DebugContext(ctx context.Context, msg, event string, attrs ...Attr) {
	Default().DebugContext(ctx, msg, event, attrs...)
}

// InfoContext emits an immediate info log line with explicit context and event name.
func InfoContext(ctx context.Context, msg, event string, attrs ...Attr) {
	Default().InfoContext(ctx, msg, event, attrs...)
}

// WarnContext emits an immediate warn log line with explicit context and event name.
func WarnContext(ctx context.Context, msg, event string, attrs ...Attr) {
	Default().WarnContext(ctx, msg, event, attrs...)
}

// ErrorContext emits an immediate error log line with explicit context and event name.
func ErrorContext(ctx context.Context, msg string, err error, event string, attrs ...Attr) {
	Default().ErrorContext(ctx, msg, err, event, attrs...)
}

// FatalContext emits an immediate fatal log line with explicit context and exits the process.
func FatalContext(ctx context.Context, msg string, err error, event string, attrs ...Attr) {
	Default().FatalContext(ctx, msg, err, event, attrs...)
}

// NoticeContext emits an immediate notice log line with explicit context and event name.
func NoticeContext(ctx context.Context, msg, event string, attrs ...Attr) {
	Default().NoticeContext(ctx, msg, event, attrs...)
}

// FromContext retrieves the active Event from ctx.
func FromContext(ctx context.Context) (*Event, bool) {
	return core.FromContext(ctx)
}

// HasEvent returns true if ctx contains a LOZA event.
func HasEvent(ctx context.Context) bool {
	return core.HasEvent(ctx)
}

// EventID returns the ID of the active event in ctx.
func EventID(ctx context.Context) string {
	return core.EventID(ctx)
}

// RequestIDFromContext returns the request ID of the active event.
func RequestIDFromContext(ctx context.Context) string {
	return core.RequestIDFromContext(ctx)
}

// TraceIDFromContext returns the trace ID of the active event.
func TraceIDFromContext(ctx context.Context) string {
	return core.TraceIDFromContext(ctx)
}

// SpanIDFromContext returns the span ID of the active event.
func SpanIDFromContext(ctx context.Context) string {
	return core.SpanIDFromContext(ctx)
}

// IncidentIDFromContext returns the incident ID of the active event.
func IncidentIDFromContext(ctx context.Context) string {
	return core.IncidentIDFromContext(ctx)
}

// RequestIDFromHTTP resolves request id from header or active event context.
func RequestIDFromHTTP(r *http.Request) string {
	return core.RequestIDFromHTTP(r)
}

// RegisterTraceExtractor registers a pluggable trace context extractor hook
// used by StartEvent (when OTelBridge is enabled) and HTTP context helpers.
func RegisterTraceExtractor(fn TraceContextExtractor) {
	core.RegisterTraceExtractor(fn)
}

// RegisterTraceInjector registers a pluggable trace header injector hook
// used by outbound HTTP propagation helpers.
func RegisterTraceInjector(fn TraceHeaderInjector) {
	core.RegisterTraceInjector(fn)
}

// InjectHTTPHeaders injects LOZA + trace headers into an outbound request.
func InjectHTTPHeaders(req *http.Request) {
	core.InjectHTTPHeaders(req)
}

// InjectHTTPHeaderCarrier injects LOZA + trace headers into a header map.
func InjectHTTPHeaderCarrier(ctx context.Context, header http.Header) http.Header {
	return core.InjectHTTPHeaderCarrier(ctx, header)
}

// ExtractHTTPHeaders extracts common LOZA tracing/request attrs from inbound headers.
func ExtractHTTPHeaders(r *http.Request) []Attr {
	return core.ExtractHTTPHeaders(r)
}

// ExtractHTTPHeaderAttrs extracts common LOZA tracing/request attrs from headers.
func ExtractHTTPHeaderAttrs(header http.Header) []Attr {
	return core.ExtractHTTPHeaderAttrs(header)
}

// W3CTraceContext represents a parsed W3C Trace Context header.
type W3CTraceContext = core.W3CTraceContext

// ExtractedHTTPTraceContext represents extracted W3C and legacy HTTP trace headers.
type ExtractedHTTPTraceContext = core.ExtractedHTTPTraceContext

// ParseTraceparent parses and validates a W3C traceparent header value.
func ParseTraceparent(header string) (W3CTraceContext, bool) {
	return core.ParseTraceparent(header)
}

// FormatTraceparent formats a W3C traceparent header value.
func FormatTraceparent(traceID, spanID, traceFlags, version string) (string, bool) {
	return core.FormatTraceparent(traceID, spanID, traceFlags, version)
}

// IsValidTraceFlags reports whether flags is a valid 2-char hex W3C trace_flags value.
func IsValidTraceFlags(flags string) bool {
	return core.IsValidTraceFlags(flags)
}

// IsSampledTraceFlags returns whether the W3C sampled bit is set and whether flags is valid.
func IsSampledTraceFlags(flags string) (bool, bool) {
	return core.IsSampledTraceFlags(flags)
}

// TraceFlagsFromContext returns W3C trace_flags from the active LOZA event in ctx.
func TraceFlagsFromContext(ctx context.Context) string {
	return core.TraceFlagsFromContext(ctx)
}

// TraceStateFromContext returns W3C tracestate from the active LOZA event in ctx.
func TraceStateFromContext(ctx context.Context) string {
	return core.TraceStateFromContext(ctx)
}

// ExtractHTTPTraceContext extracts W3C Trace Context and legacy headers from an HTTP request.
func ExtractHTTPTraceContext(ctx context.Context, header http.Header) ExtractedHTTPTraceContext {
	return core.ExtractHTTPTraceContext(ctx, header)
}

// GenerateTraceID generates a non-zero 32-character lowercase hex W3C trace ID.
func GenerateTraceID() string {
	return core.GenerateTraceID()
}

// GenerateSpanID generates a non-zero 16-character lowercase hex W3C span ID.
func GenerateSpanID() string {
	return core.GenerateSpanID()
}

// ── Constructors (Re-exported from core) ──────────────────────────────────────

var (
	String   = core.String
	Int      = core.Int
	Int64    = core.Int64
	Uint64   = core.Uint64
	Float    = core.Float64
	Float64  = core.Float64
	Bool     = core.Bool
	Time     = core.Time
	Duration = core.Duration
	Any      = core.Any
	JSON     = core.Any
	Null     = core.Null
	Err      = core.Err
	Stringer = core.Stringer
	Group    = core.Group

	// Canonical fields
	RequestID    = core.RequestID
	TraceID      = core.TraceID
	SpanID       = core.SpanID
	IncidentID   = core.IncidentID
	Service      = core.Service
	Version      = core.Version
	DeploymentID = core.DeploymentID
	Region       = core.Region
	Method       = core.Method
	Path         = core.Path
	Route        = core.Route
	StatusCode   = core.StatusCode
	DurationMS   = core.DurationMS
	Outcome      = core.Outcome

	// Domain fields
	UserID         = core.UserID
	TenantID       = core.TenantID
	WorkspaceID    = core.WorkspaceID
	OrganizationID = core.OrganizationID
	SessionID      = core.SessionID
	OrderID        = core.OrderID
	CartID         = core.CartID
	ProductID      = core.ProductID
	CustomerID     = core.CustomerID
	Plan           = core.Plan
	Currency       = core.Currency
	Amount         = core.Amount
	Country        = core.Country
	Device         = core.Device
	Platform       = core.Platform
	AppVersion     = core.AppVersion
	JobName        = core.JobName
	QueueName      = core.QueueName
	MessageID      = core.MessageID
	Attempt        = core.Attempt
	ErrorType      = core.ErrorType
	ErrorCode      = core.ErrorCode
	ErrorMessage   = core.ErrorMessage
	ErrorStack     = core.ErrorStack
	Retryable      = core.Retryable

	// Sensitive
	MarkSensitive   = core.MarkSensitive
	SensitiveString = core.SensitiveString
	HashString      = core.HashString

	// Additional domain helpers
	PaymentID      = core.PaymentID
	SubscriptionID = core.SubscriptionID
	InvoiceID      = core.InvoiceID
	JobID          = core.JobID
	CorrelationID  = core.CorrelationID
	CommitSha      = core.CommitSha
	Release        = core.Release
	Money          = core.Money
	Percent        = core.Percent
	Bytes          = core.Bytes
	HTTPStatus     = core.HTTPStatus
	Bucket         = core.Bucket
	Tags           = core.Tags
	Masked         = core.Masked
	URL            = core.URL
	EmailHash      = core.EmailHash
	IPHash         = core.IPHash

	// Checkout domain helpers
	CheckoutCartItemCount = core.CheckoutCartItemCount
	CheckoutCartTotal     = core.CheckoutCartTotal
	CheckoutPaymentMethod = core.CheckoutPaymentMethod
	CheckoutStatus        = core.CheckoutStatus

	// Payment domain helpers
	PaymentMethod       = core.PaymentMethod
	PaymentIntentID     = core.PaymentIntentID
	PaymentFailureCode  = core.PaymentFailureCode
	PaymentRetryAttempt = core.PaymentRetryAttempt

	// Billing domain helpers
	BillingPlan           = core.BillingPlan
	BillingSubscriptionID = core.BillingSubscriptionID
	BillingInvoiceID      = core.BillingInvoiceID
	BillingAmount         = core.BillingAmount
	BillingInterval       = core.BillingInterval

	// Agent/AI domain helpers
	AgentName         = core.AgentName
	AgentProvider     = core.AgentProvider
	AgentModel        = core.AgentModel
	AgentRunType      = core.AgentRunType
	AgentToolName     = core.AgentToolName
	AgentToolOutcome  = core.AgentToolOutcome
	AgentInputTokens  = core.AgentInputTokens
	AgentOutputTokens = core.AgentOutputTokens
	AgentCost         = core.AgentCost

	// RAG domain helpers
	RAGIndex            = core.RAGIndex
	RAGEmbeddingModel   = core.RAGEmbeddingModel
	RAGChunksRetrieved  = core.RAGChunksRetrieved
	RAGTopScore         = core.RAGTopScore
	RAGQueryHash        = core.RAGQueryHash
	RAGCitationCount    = core.RAGCitationCount
	RAGRetrievalLatency = core.RAGRetrievalLatency

	// Generic typed attr constructors
	List     = core.List
	Map      = core.Map
	Enum     = core.Enum
	ID       = core.ID
	Hash     = core.Hash
	Redacted = core.Redacted

	// Domain logic
	FeatureFlag     = core.FeatureFlag
	FeatureFlagBool = core.FeatureFlagBool
	Experiment      = core.Experiment

	// Identity
	AccountID = core.AccountID
)

func HTTPRoute(route string) Attr   { return core.String("http.route", route) }
func HTTPMethod(method string) Attr { return core.String("http.method", strings.ToUpper(method)) }
func HTTPPath(path string) Attr     { return core.String("http.path", path) }
func HTTPUserAgent(ua string) Attr {
	if len(ua) > 512 {
		// Back off to the last complete UTF-8 rune so a multi-byte rune
		// straddling byte 512 is never cut in half.
		end := 512
		for end > 0 && !utf8.RuneStart(ua[end]) {
			end--
		}
		ua = ua[:end]
	}
	return core.String("http.user_agent", ua)
}
func HTTPReferer(ref string) Attr {
	if i := strings.Index(ref, "?"); i >= 0 {
		ref = ref[:i]
	}
	return core.String("http.referer", ref)
}
func HTTPRequest(r *http.Request) Attr {
	if r == nil {
		return core.Any("http.request", map[string]any{})
	}
	path := ""
	if r.URL != nil {
		path = r.URL.Path
	}
	return core.Any("http.request", map[string]any{
		"method": r.Method,
		"path":   path,
	})
}
func HTTPResponse(statusCode int) Attr {
	return core.Any("http.response", map[string]any{"status_code": statusCode})
}

// ── Core Sinks ───────────────────────────────────────────────────────────────

func StdoutSink() Sink                                      { return core.StdoutSink() }
func StderrSink() Sink                                      { return core.StderrSink() }
func FileSink(path string) (Sink, error)                    { return core.FileSink(path) }
func RotatingFileSink(cfg RotatingFileConfig) (Sink, error) { return core.RotatingFileSink(cfg) }
func MemorySink() (Sink, *MemorySinkStore)                  { return core.MemorySink() }

// TestLogger creates a Logger backed by a MemorySink for testing.
func TestLogger() (*logger, *MemorySinkStore, error) { return core.TestLogger() }

// TestKit creates a Logger backed by a MemorySink for testing.
// Spec-aligned alias for TestLogger.
func TestKit() (*logger, *MemorySinkStore, error) { return core.TestKit() }

// Capture runs fn and returns all events emitted during execution.
func Capture(fn func()) ([]*Event, error) { return core.Capture(fn) }

// MultiSink fans out events to multiple sinks.
func MultiSink(sinks ...Sink) Sink { return core.MultiSink(sinks...) }

// OTLPSink sends events to an OpenTelemetry-compatible endpoint.
func OTLPSink(endpoint string) (Sink, error) { return core.OTLPSink(endpoint) }

// OTLSink sends events to an OpenTelemetry-compatible endpoint.
//
// Deprecated: Use OTLPSink instead.
func OTLSink(endpoint string) (Sink, error) { return core.OTLPSink(endpoint) }

// Drain empties the sink's buffer if it implements Drainable, else flushes.
func Drain(ctx context.Context, s Sink) error { return core.Drain(ctx, s) }

// Pause pauses a sink if it implements Pauseable.
func Pause(s Sink) { core.Pause(s) }

// Resume resumes a paused sink if it implements Pauseable.
func Resume(s Sink) { core.Resume(s) }

// QueueSize returns the sink's queue size if it implements Sized, or 0.
func QueueSize(s Sink) int { return core.QueueSize(s) }

// Health checks sink health if it implements Checkable.
func Health(ctx context.Context, s Sink) error { return core.Health(ctx, s) }

// AssertEvent checks that ev has the expected value at the given key.
func AssertEvent(t testing.TB, ev *Event, key string, expected any) {
	core.AssertEvent(t, ev, key, expected)
}

// AssertRedacted checks that ev has "[REDACTED]" at the given key.
func AssertRedacted(t testing.TB, ev *Event, key string) {
	core.AssertRedacted(t, ev, key)
}

// AssertHasCheckpoint checks that ev contains a checkpoint with the given name.
func AssertHasCheckpoint(t testing.TB, ev *Event, name string) {
	core.AssertHasCheckpoint(t, ev, name)
}

// ExpectEvent asserts that store contains at least one event and returns it.
func ExpectEvent(t testing.TB, store *MemorySinkStore) *Event {
	return core.ExpectEvent(t, store)
}

func Testkit() (*logger, *MemorySinkStore, error) { return TestLogger() }

func LastEvent(store *MemorySinkStore) *Event {
	if store == nil {
		return nil
	}
	events := store.Events()
	if len(events) == 0 {
		return nil
	}
	return events[len(events)-1]
}

func Events(store *MemorySinkStore) []*Event {
	if store == nil {
		return nil
	}
	return store.Events()
}

func ClearEvents(store *MemorySinkStore) {
	if store != nil {
		store.Clear()
	}
}

// ExpectAttr asserts ev contains an attr with the given key and value.
func ExpectAttr(t testing.TB, ev *Event, key string, expected any) {
	core.ExpectAttr(t, ev, key, expected)
}

// SnapshotEvent returns a JSON snapshot of the event for comparison.
func SnapshotEvent(t testing.TB, ev *Event) string {
	return core.SnapshotEvent(t, ev)
}

// GoldenTest compares snapshot - a canonical JSON event snapshot such as the
// value returned by SnapshotEvent - against the golden file at path.
//
// It returns true when snapshot matches the golden file, and false on a
// mismatch or when the golden file is missing or unreadable. A missing golden
// file is deliberately not created implicitly: a mistyped path, a deleted
// fixture, or a first run must not silently pass without comparing anything.
// Pass update=true to explicitly (re)create the golden file from snapshot.
//
// Migration note: the previous GoldenTest(path) string was a no-op that simply
// returned its argument. Callers must now pass the snapshot to compare and use
// the bool result; use update=true to baseline a new golden file.
func GoldenTest(path, snapshot string, update ...bool) bool {
	canonical, err := canonicalGoldenJSON(snapshot)
	if err != nil {
		return false
	}

	if len(update) > 0 && update[0] {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return false
		}
		return os.WriteFile(path, append([]byte(canonical), '\n'), 0o644) == nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	expected, err := canonicalGoldenJSON(string(data))
	if err != nil {
		return false
	}
	return expected == canonical
}

// canonicalGoldenJSON decodes a JSON snapshot while preserving numeric
// literals and re-encodes it with sorted object keys, so golden comparisons
// are stable across object-key ordering and insignificant whitespace.
func canonicalGoldenJSON(s string) (string, error) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return "", err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return "", errors.New("unexpected second JSON value")
		}
		return "", err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func ConformanceSuite() map[string]string {
	return map[string]string{"name": "loza-go-conformance", "status": "available"}
}

// SanitizeEvent clones the event and applies the global config's redactor
// and security settings. The original event is never mutated.
func SanitizeEvent(ev *Event) *Event { return core.SanitizeEvent(ev) }

// ValidateEvent validates a single event JSON payload against the spec contract.
func ValidateEvent(raw []byte, strict bool) error {
	return core.ValidateEventBytes(raw, strict)
}

// NormalizeEvent normalizes event field aliases in a JSON map payload.
func NormalizeEvent(payload map[string]any) bool {
	return speccontract.NormalizeEventAliasesMap(payload)
}

// ValidateIngestEnvelopeBytes validates an ingest envelope against the spec contract.
func ValidateIngestEnvelopeBytes(raw []byte, strict bool) error {
	return core.ValidateIngestEnvelopeBytes(raw, strict)
}

// ResetForTest clears all global mutable state: global logger, clock, and ID generator.
func ResetForTest() { core.ResetForTest() }

// NewMockSink creates a new MockSink for testing.
func NewMockSink() *MockSink { return core.NewMockSink() }

// NewFakeClock creates a new FakeClock for testing.
func NewFakeClock(t time.Time) *FakeClock { return core.NewFakeClock(t) }

// SetIDGenerator replaces the ID generator on a Config for deterministic IDs.
func SetIDGenerator(cfg Config, gen IDGenerator) Config {
	return core.SetIDGenerator(cfg, gen)
}
func NoopSink() Sink                                      { return core.NoopSink() }
func CollectorSink(cfg CollectorSinkConfig) (Sink, error) { return core.CollectorSink(cfg) }

// KafkaTopicHeader is the HTTP header KafkaSink uses to attach Kafka routing
// metadata (the target topic) to each batch sent to the collector.
const KafkaTopicHeader = "X-Loza-Kafka-Topic"

// KafkaSink sends events to the collector with Kafka routing metadata.
// The topic is attached as the KafkaTopicHeader request header so the
// collector can route the batch to the configured Kafka sink.
// The collector must have a Kafka sink configured to handle these events.
func KafkaSink(endpoint, topic string) (Sink, error) {
	cfg := core.HTTPBatchSinkConfig{Endpoint: endpoint}
	if strings.TrimSpace(topic) != "" {
		cfg.Headers = map[string]string{KafkaTopicHeader: topic}
	}
	return core.HTTPBatchSink(cfg)
}

// HTTPBatchSink creates a sink that batches events as NDJSON and flushes
// to the endpoint when BatchSize is reached or FlushInterval elapses.
// This is the default sink when CollectorURL is configured.
func HTTPBatchSink(cfg HTTPBatchSinkConfig) (Sink, error) { return core.HTTPBatchSink(cfg) }

// LegacyHTTPBatchSink is a convenience wrapper around CollectorSink.
// Deprecated: Use HTTPBatchSink with HTTPBatchSinkConfig for real batching.
func LegacyHTTPBatchSink(endpoint string) (Sink, error) { return core.LegacyHTTPBatchSink(endpoint) }

// ── Presets ───────────────────────────────────────────────────────────────────

func Production() Config { return core.Production() }
func Dev() Config        { return core.Dev() }
func Test() Config       { return core.Test() }

// ParseLevel parses a level string.
func ParseLevel(s string) Level { return core.ParseLevel(s) }

// LoadFromEnv loads configuration from environment variables. Parse errors are
// ignored; use LoadFromEnvE to surface configuration errors to callers.
func LoadFromEnv(base Config) Config { return core.LoadFromEnv(base) }

// LoadFromEnvE loads configuration from environment variables and returns any
// parse failures so callers can surface misconfiguration.
func LoadFromEnvE(base Config) (Config, error) { return core.LoadFromEnvE(base) }

// ── Config options ─────────────────────────────────────────────────────────────

// ApplyConfig applies options to cfg in order.
func ApplyConfig(cfg Config, options ...ConfigOption) Config {
	return core.ApplyConfig(cfg, options...)
}

func WithService(service string) ConfigOption         { return core.WithService(service) }
func WithAlias(alias string) ConfigOption             { return core.WithAlias(alias) }
func WithVersion(version string) ConfigOption         { return core.WithVersion(version) }
func WithEnvironment(environment string) ConfigOption { return core.WithEnvironment(environment) }
func WithSink(sink Sink) ConfigOption                 { return core.WithSink(sink) }
func WithSampler(sampler Sampler) ConfigOption        { return core.WithSampler(sampler) }
func WithEncoder(encoder Encoder) ConfigOption        { return core.WithEncoder(encoder) }
func WithRedactor(redactor Redactor) ConfigOption     { return core.WithRedactor(redactor) }
func WithSchema(schema Schema) ConfigOption           { return core.WithSchema(schema) }
func WithEventSchema(schema Schema) ConfigOption      { return core.WithEventSchema(schema) }
func WithAsync(enabled bool) ConfigOption             { return core.WithAsync(enabled) }
func WithAsyncQueue(size int) ConfigOption            { return core.WithAsyncQueue(size) }
func WithWorkers(workers int) ConfigOption            { return core.WithWorkers(workers) }
func WithAsyncFlushInterval(interval time.Duration) ConfigOption {
	return core.WithAsyncFlushInterval(interval)
}
func WithAsyncMaxBatchBytes(maxBytes int) ConfigOption { return core.WithAsyncMaxBatchBytes(maxBytes) }
func WithBackpressure(policy BackpressurePolicy) ConfigOption {
	return core.WithBackpressure(policy)
}

// WithDuplicatePolicy sets the legacy duplicate field policy.
//
// Deprecated: Use WithStrictMode instead.
func WithDuplicatePolicy(policy DuplicateFieldPolicy) ConfigOption {
	return core.WithDuplicatePolicy(policy) //nolint:staticcheck // Backward-compatible deprecated wrapper.
}
func WithStrictMode(mode StrictMode) ConfigOption { return core.WithStrictMode(mode) }

// WithStrict enables legacy strict mode validation.
//
// Deprecated: Use WithStrictMode instead.
func WithStrict(strict bool) ConfigOption                { return core.WithStrict(strict) } //nolint:staticcheck // Backward-compatible deprecated wrapper.
func WithValidateEncoded(validate bool) ConfigOption     { return core.WithValidateEncoded(validate) }
func WithEnricher(enricher ContextEnricher) ConfigOption { return core.WithEnricher(enricher) }
func WithFallbackSink(sink Sink) ConfigOption            { return core.WithFallbackSink(sink) }
func WithCollectorEndpoint(endpoint string) ConfigOption { return core.WithCollectorEndpoint(endpoint) }
func WithStatsHandler(handler StatsHandler) ConfigOption { return core.WithStatsHandler(handler) }
func WithDeploymentID(deploymentID string) ConfigOption  { return core.WithDeploymentID(deploymentID) }
func WithIncludeHost(includeHost bool) ConfigOption      { return core.WithIncludeHost(includeHost) }
func WithPanicRecovery(panicRecovery bool) ConfigOption  { return core.WithPanicRecovery(panicRecovery) }
func WithCollectorURL(url string) ConfigOption           { return core.WithCollectorURL(url) }
func WithTenantID(tenantID string) ConfigOption          { return core.WithTenantID(tenantID) }
func WithBatchSize(size int) ConfigOption                { return core.WithBatchSize(size) }
func WithFlushInterval(interval time.Duration) ConfigOption {
	return core.WithFlushInterval(interval)
}
func WithMaxBufferSize(size int) ConfigOption { return core.WithMaxBufferSize(size) }
func WithMaxRetries(retries int) ConfigOption { return core.WithMaxRetries(retries) }
func WithMaxBackoff(backoff time.Duration) ConfigOption {
	return core.WithMaxBackoff(backoff)
}
func WithTimeout(timeout time.Duration) ConfigOption { return core.WithTimeout(timeout) }
func WithConnectionTimeout(timeout time.Duration) ConfigOption {
	return core.WithConnectionTimeout(timeout)
}
func WithCompression(enabled bool) ConfigOption   { return core.WithCompression(enabled) }
func WithLevel(level Level) ConfigOption          { return core.WithLevel(level) }
func WithRegion(region string) ConfigOption       { return core.WithRegion(region) }
func WithRelease(release string) ConfigOption     { return core.WithRelease(release) }
func WithNamespace(namespace string) ConfigOption { return core.WithNamespace(namespace) }
func WithAPIKey(apiKey string) ConfigOption       { return core.WithAPIKey(apiKey) }
func WithOtelBridge(enabled bool) ConfigOption    { return core.WithOtelBridge(enabled) }
func WithRetry(maxRetries int) ConfigOption       { return core.WithRetry(maxRetries) }
func WithQueueSize(size int) ConfigOption         { return core.WithQueueSize(size) }
func WithLogger(l *logger) ConfigOption           { return core.WithLogger(l) }
func Disabled() Config                            { return core.Disabled() }

// ── Samplers ─────────────────────────────────────────────────────────────────

func SampleAll() Sampler                { return core.SampleAll() }
func SampleNone() Sampler               { return core.SampleNone() }
func SampleRandom(rate float64) Sampler { return core.SampleRandom(rate) }
func SampleRate(rate float64) Sampler   { return core.SampleRandom(rate) }
func SampleRateLimited(rate float64, window time.Duration) Sampler {
	return core.SampleRateLimited(rate, window)
}
func SampleByHeader(header, value string) Sampler { return core.SampleByHeader(header, value) }
func SampleByEvent(names ...string) Sampler       { return core.SampleByEvent(names...) }
func SampleByOutcome(outcomes ...string) Sampler  { return core.SampleByOutcome(outcomes...) }
func AllowFields(keys ...string) Sampler          { return core.AllowFields(keys...) }
func BlockFields(keys ...string) Sampler          { return core.BlockFields(keys...) }
func ShouldSample(sampler Sampler, event *Event) bool {
	if sampler == nil || event == nil {
		return false
	}
	return sampler.ShouldSample(event)
}
func MaxAttrLength(length int) SecurityConfig {
	return SecurityConfig{MaxFieldBytes: length}
}
func MaxEventBytes(bytes int) SecurityConfig {
	return SecurityConfig{MaxEventBytes: bytes}
}
func MaxAttrs(count int) SecurityConfig {
	return SecurityConfig{MaxAttrCount: count}
}

// defaultCardinalityLimit is the maximum number of distinct attribute values
// tracked per key when a cardinality policy does not supply a positive limit.
const defaultCardinalityLimit = 1000

// cardinalityModes are the recognized overflow behaviours for a cardinality
// policy. Any other mode is replaced with the safe "drop" default.
var cardinalityModes = map[string]struct{}{
	"drop":   {},
	"sample": {},
	"hash":   {},
}

// CardinalityPolicy validates and normalizes a cardinality control policy and
// returns the resulting configuration. Unlike a pass-through, it enforces a
// valid overflow mode and a positive per-key limit so the returned policy
// actually constrains cardinality. Unknown keys are preserved for forward
// compatibility with the collector's cardinality_limit processor, and the
// returned map is a defensive copy so callers cannot mutate shared state.
func CardinalityPolicy(policy map[string]any) map[string]any {
	out := make(map[string]any, len(policy)+2)
	for key, value := range policy {
		out[key] = value
	}

	if mode, ok := out["mode"].(string); ok {
		if _, valid := cardinalityModes[mode]; !valid {
			out["mode"] = "drop"
		}
	} else {
		out["mode"] = "drop"
	}

	limit := defaultCardinalityLimit
	switch value := out["limit"].(type) {
	case int:
		if value > 0 {
			limit = value
		}
	case int64:
		if value > 0 && value <= int64(^uint(0)>>1) {
			limit = int(value)
		}
	case float64:
		if value > 0 && value <= float64(^uint(0)>>1) {
			limit = int(value)
		}
	}
	out["limit"] = limit

	return out
}

func SampleErrors() Sampler                      { return core.SampleErrors() }
func SampleSlowRequests(d time.Duration) Sampler { return core.SampleSlowRequests(d) }
func SampleStatusCodes(codes ...int) Sampler     { return core.SampleStatusCodes(codes...) }
func SampleRoutes(routes ...string) Sampler      { return core.SampleRoutes(routes...) }
func SampleUsers(ids ...string) Sampler          { return core.SampleUsers(ids...) }
func SampleTenants(ids ...string) Sampler        { return core.SampleTenants(ids...) }
func SampleFeatureFlag(name string, value any) Sampler {
	return core.SampleFeatureFlag(name, value)
}
func AnySampler(samplers ...Sampler) Sampler { return core.AnySampler(samplers...) }
func AllSampler(samplers ...Sampler) Sampler { return core.AllSampler(samplers...) }
func NotSampler(sampler Sampler) Sampler     { return core.NotSampler(sampler) }

// ── Redactors ─────────────────────────────────────────────────────────────────

func ComposeRedactors(redactors ...Redactor) Redactor {
	return core.ComposeRedactors(redactors...)
}

func DefaultRedactor() Redactor          { return core.DefaultRedactor() }
func MaskKeys(keys ...string) Redactor   { return core.MaskKeys(keys...) }
func HashKeys(keys ...string) Redactor   { return core.HashKeys(keys...) }
func Redact(keys ...string) Redactor     { return core.RedactKeys(keys...) }
func RedactKeys(keys ...string) Redactor { return core.RedactKeys(keys...) }
func DropKeys(keys ...string) Redactor   { return core.DropKeys(keys...) }

// RedactKeyPatterns redacts values for keys matching case-insensitive regex patterns.
func RedactKeyPatterns(patterns ...string) Redactor { return core.RedactKeyPatterns(patterns...) }

// TryRedactKeyPatterns is like RedactKeyPatterns but returns an error on invalid regex syntax.
func TryRedactKeyPatterns(patterns ...string) (Redactor, error) {
	return core.TryRedactKeyPatterns(patterns...)
}

// RedactValuePatterns redacts string values matching case-sensitive regex patterns.
func RedactValuePatterns(patterns ...string) Redactor { return core.RedactValuePatterns(patterns...) }

// TryRedactValuePatterns is like RedactValuePatterns but returns an error on invalid regex syntax.
func TryRedactValuePatterns(patterns ...string) (Redactor, error) {
	return core.TryRedactValuePatterns(patterns...)
}

// Deprecated: Use RedactKeyPatterns or RedactValuePatterns instead.
func RedactPatterns(patterns ...string) Redactor {
	//nolint:staticcheck
	return core.RedactPatterns(patterns...)
}

func HashKeysWithSecret(secret []byte, keys ...string) Redactor {
	return core.HashKeysWithSecret(secret, keys...)
}

// TryRedactPatterns is like RedactPatterns but returns an error instead of
// warning and skipping when a pattern is invalid.
//
// Deprecated: Use TryRedactKeyPatterns or TryRedactValuePatterns instead.
func TryRedactPatterns(patterns ...string) (Redactor, error) {
	//nolint:staticcheck
	return core.TryRedactPatterns(patterns...)
}

// ── Schemas ────────────────────────────────────────────────────────────────────

func DefaultSchema() Schema { return core.DefaultSchema() }
func FlatSchema() Schema    { return core.FlatSchema() }
func NestedSchema() Schema  { return core.NestedSchema() }
func OTelSchema() Schema    { return core.OTelLogSchema() }
func OTelLogSchema() Schema { return core.OTelLogSchema() }
func ECSchema() Schema      { return core.ECSchema() }
func DatadogSchema() Schema { return core.DatadogSchema() }
func CustomSchema(fn func(EventView) map[string]any) Schema {
	return core.CustomSchema(fn)
}

// JSONEncoder returns the default compact JSON encoder.
func JSONEncoder() *JSONEventEncoder { return core.JSONEncoder() }

// PrettyJSONEncoder returns a pretty-print JSON encoder.
func PrettyJSONEncoder() *JSONEventEncoder { return core.PrettyJSONEncoder() }

// ── HTTP Client Instrumentation ──────────────────────────────────────────────

func WrapHTTPClient(client *http.Client) *http.Client          { return core.WrapHTTPClient(client) }
func NewRoundTripper(base http.RoundTripper) http.RoundTripper { return core.NewRoundTripper(base) }

// ── Collector Client ───────────────────────────────────────────────────────

// NewCollectorClient creates a new collector REST API client.
func NewCollectorClient(cfg CollectorClientConfig) *CollectorClient {
	return core.NewCollectorClient(cfg)
}

// ── Cortex Client ───────────────────────────────────────────────────────────

// NewCortexClient creates an HTTP client for the Cortex incident intelligence API.
func NewCortexClient(endpoint string) *CortexClient { return cortex.NewClient(endpoint) }

// Cortex validation
func ValidateIncidentContext(ctx *IncidentContext) error { return cortex.ValidateIncidentContext(ctx) }
func ValidateGraphView(gv *GraphView) error              { return cortex.ValidateGraphView(gv) }
func ValidateRemediation(r *Remediation) error           { return cortex.ValidateRemediation(r) }
func ValidateRemediationFeedback(rf *RemediationFeedback) error {
	return cortex.ValidateRemediationFeedback(rf)
}

// Cortex normalization
func NormalizeIncidentContext(ctx *IncidentContext) { cortex.NormalizeIncidentContext(ctx) }
func NormalizeRemediation(r *Remediation)           { cortex.NormalizeRemediation(r) }
func NormalizeRemediationFeedback(rf *RemediationFeedback) {
	cortex.NormalizeRemediationFeedback(rf)
}
