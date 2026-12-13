package processing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/validation"
	"github.com/redis/go-redis/v9"
)

var ErrInvalidEvent = errors.New("invalid event payload: expected JSON object")
var ErrDedupeUnavailable = errors.New("dedupe backend unavailable")
var compiledPatternCache sync.Map

type Config struct {
	DeliveryPolicy          string
	RetryEnabled            bool
	RetryMaxAttempts        int
	RetryInitialBackoff     time.Duration
	RetryMaxBackoff         time.Duration
	RetryJitter             bool
	FallbackEnabled         bool
	FallbackOnPrimaryFail   bool
	FallbackOnSecondaryFail bool
	FallbackOnPolicyFail    bool
	DLQEnabled              bool
	DLQPath                 string
	DLQOnPrimaryFail        bool
	DLQOnSecondaryFail      bool
	DLQOnFallbackFail       bool
	DLQOnPolicyFail         bool
	DedupeEnabled           bool
	DedupeKey               string
	DedupeWindow            time.Duration
	DedupeBackend           string
	DedupeRedisAddr         string
	DedupeRedisPassword     string
	DedupeRedisDB           int
	DedupeRedisPrefix       string
	ValidateJSONObjects     bool
	OnDiskFull              func()
	OnDLQWrite              func(n int64)
	OnDLQWriteFail          func(n int64)
	OnSchemaWarn            func(err error)
	Schema                  SchemaConfig
	Privacy                 PrivacyConfig
	LogFunc                 func(level string, message string, fields map[string]any)
}

type PrivacyConfig struct {
	Mode       string   // off, warn, enforce
	Blocklist  []string // fields/patterns to redact
	Allowlist  []string // fields/patterns to keep (if set, only these are safe)
	SecretScan bool     // scan for secrets
}

type SchemaConfig struct {
	Mode           string // off, warn, enforce/reject, quarantine
	SchemaVersion  string
	EventVersion   string
	Registry       []SchemaRegistryEntry
	QuarantinePath string
}

type SchemaRegistryEntry struct {
	SchemaVersion  string
	EventVersion   string
	RequiredFields []string
}

type NamedSink struct {
	Name string
	Sink collectorevent.Sink
}

type SinkDeliveryFailure struct {
	Name string
	Err  error
}

type DeliveryOutcome struct {
	PrimaryErr        error
	SecondaryFailures []SinkDeliveryFailure
	SecondarySuccess  int
	FallbackAttempted bool
	FallbackErr       error
	PolicyErr         error
}

func (o DeliveryOutcome) FailureCount() int {
	total := 0
	if o.PrimaryErr != nil {
		total++
	}
	total += len(o.SecondaryFailures)
	if o.FallbackErr != nil {
		total++
	}
	return total
}

func (o DeliveryOutcome) FirstError() error {
	if o.FallbackErr != nil {
		return o.FallbackErr
	}
	if o.PrimaryErr != nil {
		return o.PrimaryErr
	}
	if len(o.SecondaryFailures) > 0 {
		return o.SecondaryFailures[0].Err
	}
	if o.PolicyErr != nil {
		return o.PolicyErr
	}
	return nil
}

type Result struct {
	Accepted    bool
	Invalid     bool
	Quarantined bool
	Deduped     bool
	DLQWritten  bool
	Outcome     DeliveryOutcome
	Err         error
}

// appendWriter is the minimal file surface used by the DLQ and quarantine
// writers. It is an interface so tests can inject a writer that simulates a
// short write together with an error.
type appendWriter interface {
	Write([]byte) (int, error)
	Close() error
}

type Processor struct {
	cfg             Config
	primarySink     collectorevent.Sink
	secondarySinks  []NamedSink
	fallbackSink    *NamedSink
	rng             *rand.Rand
	dlqFile         appendWriter
	dlqErr          error
	rngMu           sync.Mutex
	dlqMu           sync.Mutex
	quarantineFile  appendWriter
	quarantineMu    sync.Mutex
	dedupeCacheOnce sync.Once
	dedupeCache     *MemoryDedupeCache
	redisClient     *redis.Client
	dedupePrefix    string
}

// appendAll writes the whole buffer to an O_APPEND file, retrying failures.
//
// Because the file is opened with O_APPEND, every successful Write appends to
// the end of the file. If a Write reports a partial byte count n together
// with an error, those n bytes are already persisted. Re-writing the entire
// buffer from the start (the previous behaviour) duplicates that prefix and
// corrupts the JSONL record. Each attempt therefore writes only the suffix
// that has not been persisted yet. mu serializes the entire logical append,
// including retries, and maxAttempts bounds the retries.
func appendAll(f appendWriter, mu *sync.Mutex, data []byte) error {
	mu.Lock()
	defer mu.Unlock()
	return appendAllLockedWithWait(f, data, time.Sleep)
}

// appendAllLockedWithWait retries one logical append while the caller holds the
// mutex protecting f.
func appendAllLockedWithWait(f appendWriter, data []byte, wait func(time.Duration)) error {
	const maxAttempts = 3

	written := 0
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			wait(10 * time.Millisecond * time.Duration(attempt+1))
		}
		n, err := f.Write(data[written:])
		written += n
		if written >= len(data) {
			return nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = io.ErrShortWrite
	}
	return lastErr
}

func New(cfg Config, primary collectorevent.Sink, secondary []NamedSink, fallback *NamedSink, rng *rand.Rand) (*Processor, error) {
	if primary == nil {
		return nil, errors.New("primary sink is required")
	}
	if rng == nil {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}

	p := &Processor{
		cfg:            cfg,
		primarySink:    primary,
		secondarySinks: append([]NamedSink(nil), secondary...),
		fallbackSink:   fallback,
		rng:            rng,
		dedupeCache:    NewMemoryDedupeCache(maxDedupeEntries),
		dedupePrefix:   cfg.DedupeRedisPrefix,
	}
	dedupeBackend := strings.ToLower(strings.TrimSpace(cfg.DedupeBackend))
	switch dedupeBackend {
	case "", "memory":
	case "redis":
		if strings.TrimSpace(cfg.DedupeRedisAddr) == "" {
			return nil, errors.New("dedupe redis addr is required when dedupe backend is redis")
		}
		p.redisClient = redis.NewClient(&redis.Options{
			Addr:     cfg.DedupeRedisAddr,
			Password: cfg.DedupeRedisPassword,
			DB:       cfg.DedupeRedisDB,
			// Required so contexts passed to Redis commands (e.g. the bounded
			// dedupe context in isDuplicate) actually cancel socket I/O.
			ContextTimeoutEnabled: true,
		})
		pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := p.redisClient.Ping(pingCtx).Err(); err != nil {
			_ = p.redisClient.Close()
			return nil, fmt.Errorf("connect redis dedupe store: %w", err)
		}
	default:
		return nil, fmt.Errorf("unsupported dedupe backend %q", cfg.DedupeBackend)
	}
	if cfg.DLQEnabled {
		if strings.TrimSpace(cfg.DLQPath) == "" {
			return nil, errors.New("dlq path is required when dlq is enabled")
		}
		if err := os.MkdirAll(filepath.Dir(cfg.DLQPath), 0o755); err != nil {
			return nil, fmt.Errorf("mkdir dlq dir: %w", err)
		}
		dlq, err := os.OpenFile(cfg.DLQPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open dlq file: %w", err)
		}
		p.dlqFile = dlq
	}
	if cfg.Schema.Mode == "quarantine" {
		if strings.TrimSpace(cfg.Schema.QuarantinePath) == "" {
			return nil, errors.New("quarantine path is required when schema mode is quarantine")
		}
		if err := os.MkdirAll(filepath.Dir(cfg.Schema.QuarantinePath), 0o755); err != nil {
			return nil, fmt.Errorf("mkdir quarantine dir: %w", err)
		}
		q, err := os.OpenFile(cfg.Schema.QuarantinePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open quarantine file: %w", err)
		}
		p.quarantineFile = q
	}
	return p, nil
}

func (p *Processor) Close() error {
	var errs []string
	p.dlqMu.Lock()
	if p.dlqFile != nil {
		if err := p.dlqFile.Close(); err != nil {
			errs = append(errs, err.Error())
		}
		p.dlqFile = nil
	}
	p.dlqErr = nil
	p.dlqMu.Unlock()
	if p.quarantineFile != nil {
		if err := p.quarantineFile.Close(); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if p.redisClient != nil {
		if err := p.redisClient.Close(); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

// RewriteDLQ runs an administrative path replacement while excluding all DLQ
// appends. On success it reopens the configured path so future writes target
// the replacement rather than the detached inode.
func (p *Processor) RewriteDLQ(rewrite func() (bool, error)) error {
	p.dlqMu.Lock()
	defer p.dlqMu.Unlock()
	if p.cfg.DLQEnabled && p.dlqFile == nil && p.dlqErr == nil {
		return os.ErrClosed
	}
	changed, err := rewrite()
	if err != nil {
		return err
	}
	if !changed && p.dlqErr == nil {
		return nil
	}

	var replacement appendWriter
	if p.cfg.DLQEnabled {
		file, err := os.OpenFile(p.cfg.DLQPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			p.dlqErr = err
			return fmt.Errorf("reopen dlq: %w", err)
		}
		replacement = file
	}
	previous := p.dlqFile
	p.dlqFile = replacement
	p.dlqErr = nil
	if previous != nil {
		if err := previous.Close(); err != nil {
			return fmt.Errorf("close previous dlq: %w", err)
		}
	}
	return nil
}

// maxParallelSinkFanout bounds the number of concurrent sink write goroutines
// spawned during a single ProcessBatch delivery wave.
const maxParallelSinkFanout = 16

// ParsedEvent bundles an event's raw JSON bytes with a caller-owned decoded
// JSON object map and a dirty flag indicating whether payload has been mutated
// since raw was produced.
type ParsedEvent struct {
	Raw     []byte
	Payload map[string]any
	Dirty   bool
}

// prepareForDelivery decodes raw at most once (when validation, schema,
// privacy, or deduplication requires a map) and delegates to
// prepareParsedForDelivery.
func (p *Processor) prepareForDelivery(ctx context.Context, raw []byte) ([]byte, Result, bool) {
	if p.cfg.ValidateJSONObjects {
		payload, ok := validation.DecodeJSONObject(raw)
		if !ok {
			dlqWritten := p.writeDLQ(raw, ErrInvalidEvent)
			return nil, Result{Invalid: true, DLQWritten: dlqWritten, Err: ErrInvalidEvent}, false
		}
		return p.prepareParsedForDelivery(ctx, raw, payload, false)
	}

	schemaActive := strings.ToLower(p.cfg.Schema.Mode) != ""
	privacyActive := p.cfg.Privacy.Mode != "" && strings.ToLower(p.cfg.Privacy.Mode) != "off"
	if !schemaActive && !privacyActive && !p.cfg.DedupeEnabled {
		return p.prepareParsedForDelivery(ctx, raw, nil, false)
	}

	var payload map[string]any
	_ = json.Unmarshal(raw, &payload)
	return p.prepareParsedForDelivery(ctx, raw, payload, false)
}

// prepareParsedForDelivery runs per-event schema enforcement/quarantine,
// fail-closed privacy redaction, and deduplication on a pre-decoded map,
// marshaling payload to JSON bytes at most once when dirty is true. When ready
// is false, the returned Result is final and the event must not be delivered to
// sinks.
func (p *Processor) prepareParsedForDelivery(ctx context.Context, raw []byte, payload map[string]any, dirty bool) ([]byte, Result, bool) {
	mode := strings.ToLower(p.cfg.Schema.Mode)
	if mode != "" {
		var schemaErr error
		if payload == nil {
			var decoded map[string]any
			if err := json.Unmarshal(raw, &decoded); err != nil {
				schemaErr = fmt.Errorf("schema validation: invalid JSON: %w", err)
			} else {
				payload = decoded
			}
		}
		if schemaErr == nil {
			var schemaModified bool
			schemaModified, schemaErr = p.validateSchemaMap(payload)
			if schemaModified {
				dirty = true
			}
		}
		if schemaErr != nil {
			switch mode {
			case "warn":
				if p.cfg.OnSchemaWarn != nil {
					p.cfg.OnSchemaWarn(schemaErr)
				} else {
					fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", schemaErr)
				}
			case "reject", "enforce":
				return nil, Result{Invalid: true, Err: schemaErr}, false
			case "quarantine":
				quarantineRaw := raw
				if dirty && payload != nil {
					if marshaled, mErr := json.Marshal(payload); mErr == nil {
						quarantineRaw = marshaled
					}
				}
				p.writeQuarantine(quarantineRaw, schemaErr)
				return nil, Result{Accepted: true, Quarantined: true, Err: schemaErr}, false
			}
		}
	}

	// Apply privacy redaction. A redaction failure must fail closed in every
	// active mode: redactPII returns an error on unparseable payloads, so
	// continuing would ship sensitive fields to sinks. "warn" controls how
	// loudly we report the failure, never whether unredacted data is delivered.
	if p.cfg.Privacy.Mode != "" && strings.ToLower(p.cfg.Privacy.Mode) != "off" {
		if payload == nil {
			var decoded map[string]any
			if redactErr := json.Unmarshal(raw, &decoded); redactErr != nil {
				if p.cfg.LogFunc != nil {
					p.cfg.LogFunc("warn", "privacy_redaction_failed", map[string]any{"error": redactErr.Error()})
				}
				return nil, Result{Invalid: true, Err: fmt.Errorf("privacy redaction failed: %w", redactErr)}, false
			}
			payload = decoded
		}
		if p.redactPIIMap(payload) {
			dirty = true
		}
	}

	if p.cfg.DedupeEnabled {
		var eventID string
		var ok bool
		if payload != nil {
			eventID, ok = validation.ExtractStringPathFromMap(payload, p.cfg.DedupeKey)
		} else {
			eventID, ok = validation.ExtractStringPath(raw, p.cfg.DedupeKey)
		}
		if ok {
			duplicate, dedupeErr := p.isDuplicate(ctx, eventID)
			if dedupeErr != nil {
				return nil, Result{Err: fmt.Errorf("%w: %v", ErrDedupeUnavailable, dedupeErr)}, false
			}
			if duplicate {
				return nil, Result{Accepted: true, Deduped: true}, false
			}
		}
	}

	deliverRaw := raw
	if dirty && payload != nil {
		marshaled, err := json.Marshal(payload)
		if err != nil {
			return nil, Result{Invalid: true, Err: fmt.Errorf("marshal event: %w", err)}, false
		}
		deliverRaw = marshaled
	}

	return deliverRaw, Result{}, true
}

func (p *Processor) Process(ctx context.Context, raw []byte) Result {
	prepared, res, ready := p.prepareForDelivery(ctx, raw)
	if !ready {
		return res
	}

	outcome, err := p.deliverWithRetry(ctx, prepared)
	dlqWritten := false
	if p.shouldWriteDLQ(outcome) {
		dlqWritten = p.writeDLQ(prepared, outcome.FirstError())
	}
	if err != nil {
		return Result{Outcome: outcome, DLQWritten: dlqWritten, Err: err}
	}
	return Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
}

// ProcessParsed processes an event using a pre-decoded JSON object map owned by
// the caller. It inspects and mutates payload in place and marshals to JSON
// bytes at most once before delivery only when dirty becomes true.
func (p *Processor) ProcessParsed(ctx context.Context, raw []byte, payload map[string]any, dirty bool) Result {
	prepared, res, ready := p.prepareParsedForDelivery(ctx, raw, payload, dirty)
	if !ready {
		return res
	}

	outcome, err := p.deliverWithRetry(ctx, prepared)
	dlqWritten := false
	if p.shouldWriteDLQ(outcome) {
		dlqWritten = p.writeDLQ(prepared, outcome.FirstError())
	}
	if err != nil {
		return Result{Outcome: outcome, DLQWritten: dlqWritten, Err: err}
	}
	return Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
}

// ProcessBatch validates, redacts, and deduplicates each event in raws, then
// delivers all remaining valid events to primarySink and all secondarySinks in
// parallel using BatchSink.WriteBatch when supported (falling back to
// per-event WriteEvent otherwise). Returned results match raws by index.
func (p *Processor) ProcessBatch(ctx context.Context, raws [][]byte) []Result {
	if len(raws) == 0 {
		return nil
	}

	results := make([]Result, len(raws))
	deliverIndices := make([]int, 0, len(raws))
	deliverPayloads := make([][]byte, 0, len(raws))

	for i, raw := range raws {
		prepared, res, ready := p.prepareForDelivery(ctx, raw)
		if !ready {
			results[i] = res
			continue
		}
		deliverIndices = append(deliverIndices, i)
		deliverPayloads = append(deliverPayloads, prepared)
	}

	if len(deliverPayloads) == 0 {
		return results
	}

	outcomes, errs := p.deliverBatchWithRetry(ctx, deliverPayloads)
	for di, origIdx := range deliverIndices {
		outcome := outcomes[di]
		err := errs[di]
		dlqWritten := false
		if p.shouldWriteDLQ(outcome) {
			dlqWritten = p.writeDLQ(deliverPayloads[di], outcome.FirstError())
		}
		if err != nil {
			results[origIdx] = Result{Outcome: outcome, DLQWritten: dlqWritten, Err: err}
			continue
		}
		results[origIdx] = Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
	}

	return results
}

// ProcessBatchParsed validates, redacts, and deduplicates each pre-decoded
// event in events, then delivers all remaining valid events to primarySink and
// all secondarySinks in parallel using BatchSink.WriteBatch when supported
// (falling back to per-event WriteEvent otherwise). Returned results match
// events by index.
func (p *Processor) ProcessBatchParsed(ctx context.Context, events []ParsedEvent) []Result {
	if len(events) == 0 {
		return nil
	}

	results := make([]Result, len(events))
	deliverIndices := make([]int, 0, len(events))
	deliverPayloads := make([][]byte, 0, len(events))

	for i, ev := range events {
		prepared, res, ready := p.prepareParsedForDelivery(ctx, ev.Raw, ev.Payload, ev.Dirty)
		if !ready {
			results[i] = res
			continue
		}
		deliverIndices = append(deliverIndices, i)
		deliverPayloads = append(deliverPayloads, prepared)
	}

	if len(deliverPayloads) == 0 {
		return results
	}

	outcomes, errs := p.deliverBatchWithRetry(ctx, deliverPayloads)
	for di, origIdx := range deliverIndices {
		outcome := outcomes[di]
		err := errs[di]
		dlqWritten := false
		if p.shouldWriteDLQ(outcome) {
			dlqWritten = p.writeDLQ(deliverPayloads[di], outcome.FirstError())
		}
		if err != nil {
			results[origIdx] = Result{Outcome: outcome, DLQWritten: dlqWritten, Err: err}
			continue
		}
		results[origIdx] = Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
	}

	return results
}

func (p *Processor) validateSchemaMap(data map[string]any) (bool, error) {
	mode := strings.ToLower(p.cfg.Schema.Mode)
	if mode == "" {
		return false, nil
	}
	if data == nil {
		data = map[string]any{}
	}

	modified := false
	sv, _ := data["schema_version"].(string)
	ev, _ := data["event_version"].(string)

	// Normalize: fill in missing version fields from config
	if sv == "" && p.cfg.Schema.SchemaVersion != "" {
		sv = p.cfg.Schema.SchemaVersion
		data["schema_version"] = sv
		modified = true
	}
	if ev == "" && p.cfg.Schema.EventVersion != "" {
		ev = p.cfg.Schema.EventVersion
		data["event_version"] = ev
		modified = true
	}

	if len(p.cfg.Schema.Registry) > 0 {
		found := false
		var entry SchemaRegistryEntry
		for _, e := range p.cfg.Schema.Registry {
			if e.SchemaVersion == sv && e.EventVersion == ev {
				found = true
				entry = e
				break
			}
		}

		if found {
			for _, field := range entry.RequiredFields {
				if _, ok := data[field]; !ok {
					err := fmt.Errorf("schema validation: missing required field %q", field)
					if mode == "off" || mode == "warn" {
						if p.cfg.OnSchemaWarn != nil {
							p.cfg.OnSchemaWarn(err)
						} else {
							fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", err)
						}
					}
					if mode == "reject" || mode == "enforce" {
						return modified, err
					}
					if mode == "quarantine" {
						return modified, err
					}
				}
			}
		} else {
			err := fmt.Errorf("schema validation: unknown schema/event version combination (%s/%s)", sv, ev)
			if mode == "reject" || mode == "enforce" || mode == "quarantine" {
				return modified, err
			}
			if mode == "warn" {
				if p.cfg.OnSchemaWarn != nil {
					p.cfg.OnSchemaWarn(err)
				} else {
					fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", err)
				}
			}
		}
	}

	return modified, nil
}

func (p *Processor) writeQuarantine(raw []byte, err error) {
	if p.quarantineFile == nil {
		return
	}
	errMsg := "schema_validation_failed"
	if err != nil {
		errMsg = err.Error()
	}
	record := map[string]any{
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		"error":     errMsg,
		"raw":       string(raw),
	}
	b, mErr := json.Marshal(record)
	if mErr != nil {
		fmt.Fprintf(os.Stderr, "[FATAL] quarantine marshal failed: %v, raw event lost: %s\n", mErr, string(raw))
		return
	}

	// Build the newline-terminated JSONL record that gets appended.
	data := make([]byte, len(b)+1)
	copy(data, b)
	data[len(b)] = '\n'

	if err := appendAll(p.quarantineFile, &p.quarantineMu, data); err != nil {
		fmt.Fprintf(os.Stderr, "[FATAL] quarantine write failed after 3 attempts: %v, event: %s\n", err, string(raw))
	}
}

func (p *Processor) normalizedDeliveryPolicy() string {
	policy := strings.ToLower(strings.TrimSpace(p.cfg.DeliveryPolicy))
	if policy == "" {
		return "require_primary"
	}
	return policy
}

func (p *Processor) evaluatePolicy(outcome *DeliveryOutcome) {
	primaryOK := outcome.PrimaryErr == nil
	switch p.normalizedDeliveryPolicy() {
	case "best_effort":
		if primaryOK || outcome.SecondarySuccess > 0 {
			outcome.PolicyErr = nil
			return
		}
	case "require_all":
		if primaryOK && len(outcome.SecondaryFailures) == 0 && outcome.SecondarySuccess == len(p.secondarySinks) {
			outcome.PolicyErr = nil
			return
		}
	default:
		if primaryOK {
			outcome.PolicyErr = nil
			return
		}
	}

	outcome.PolicyErr = fmt.Errorf(
		"delivery policy %s failed (primary_failed=%t secondary_failures=%d secondary_success=%d)",
		p.normalizedDeliveryPolicy(),
		outcome.PrimaryErr != nil,
		len(outcome.SecondaryFailures),
		outcome.SecondarySuccess,
	)
}

func (p *Processor) shouldAttemptFallback(outcome DeliveryOutcome) bool {
	if !p.cfg.FallbackEnabled || p.fallbackSink == nil {
		return false
	}
	if outcome.PrimaryErr != nil && p.cfg.FallbackOnPrimaryFail {
		return true
	}
	if len(outcome.SecondaryFailures) > 0 && p.cfg.FallbackOnSecondaryFail {
		return true
	}
	if outcome.PolicyErr != nil && p.cfg.FallbackOnPolicyFail {
		return true
	}
	return false
}

func (p *Processor) shouldWriteDLQ(outcome DeliveryOutcome) bool {
	if !p.cfg.DLQEnabled {
		return false
	}
	if outcome.PrimaryErr != nil && p.cfg.DLQOnPrimaryFail {
		return true
	}
	if len(outcome.SecondaryFailures) > 0 && p.cfg.DLQOnSecondaryFail {
		return true
	}
	if outcome.FallbackErr != nil && p.cfg.DLQOnFallbackFail {
		return true
	}
	if outcome.PolicyErr != nil && p.cfg.DLQOnPolicyFail {
		return true
	}
	return false
}

func (p *Processor) runDeliveryAttempt(ctx context.Context, raw []byte) DeliveryOutcome {
	outcome := DeliveryOutcome{}
	if err := p.primarySink.WriteEvent(ctx, raw, nil); err != nil {
		outcome.PrimaryErr = err
		if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
			p.cfg.OnDiskFull()
		}
	}

	for _, secondary := range p.secondarySinks {
		if err := secondary.Sink.WriteEvent(ctx, raw, nil); err != nil {
			outcome.SecondaryFailures = append(outcome.SecondaryFailures, SinkDeliveryFailure{Name: secondary.Name, Err: err})
			if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
			continue
		}
		outcome.SecondarySuccess++
	}

	p.evaluatePolicy(&outcome)

	if p.shouldAttemptFallback(outcome) {
		outcome.FallbackAttempted = true
		if err := p.fallbackSink.Sink.WriteEvent(ctx, raw, nil); err != nil {
			outcome.FallbackErr = err
			if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
		}
	}

	return outcome
}

func (p *Processor) deliverWithRetry(ctx context.Context, raw []byte) (DeliveryOutcome, error) {
	attempts := 1
	if p.cfg.RetryEnabled {
		attempts = p.cfg.RetryMaxAttempts
		if attempts <= 0 {
			attempts = 1
		}
	}
	backoff := p.cfg.RetryInitialBackoff
	maxBackoff := p.cfg.RetryMaxBackoff

	var last DeliveryOutcome
	for i := 0; i < attempts; i++ {
		last = p.runDeliveryAttempt(ctx, raw)
		if last.PolicyErr == nil {
			return last, nil
		}
		if i == attempts-1 {
			break
		}
		sleep := backoff
		if sleep > 0 && p.cfg.RetryJitter {
			// math/rand.Rand is not safe for concurrent use. Process() may be
			// called by multiple request handlers under a shared read lock, so
			// guard the RNG access with a mutex.
			p.rngMu.Lock()
			jitter := p.rng.Float64()
			p.rngMu.Unlock()
			sleep = time.Duration(float64(sleep) * (0.8 + 0.4*jitter))
		}
		if sleep > 0 {
			if err := sleepContext(ctx, sleep); err != nil {
				return last, err
			}
		}
		if backoff > 0 {
			backoff *= 2
		}
		if maxBackoff > 0 && backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
	if last.PolicyErr == nil {
		last.PolicyErr = errors.New("delivery failed")
	}
	return last, last.PolicyErr
}

func (p *Processor) writeSinkBatch(ctx context.Context, s collectorevent.Sink, payloads [][]byte) []error {
	if bs, ok := s.(collectorevent.BatchSink); ok {
		if err := bs.WriteBatch(ctx, payloads); err != nil {
			errs := make([]error, len(payloads))
			for i := range errs {
				errs[i] = err
			}
			return errs
		}
		return nil
	}

	var errs []error
	for i, raw := range payloads {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errs == nil {
				errs = make([]error, len(payloads))
			}
			for j := i; j < len(payloads); j++ {
				errs[j] = ctxErr
			}
			break
		}
		if err := s.WriteEvent(ctx, raw, nil); err != nil {
			if errs == nil {
				errs = make([]error, len(payloads))
			}
			errs[i] = err
		}
	}
	return errs
}

func (p *Processor) runBatchDeliveryAttempt(ctx context.Context, payloads [][]byte) []DeliveryOutcome {
	n := len(payloads)
	totalSinks := 1 + len(p.secondarySinks)
	sinkErrs := make([][]error, totalSinks)

	if totalSinks == 1 {
		sinkErrs[0] = p.writeSinkBatch(ctx, p.primarySink, payloads)
	} else {
		limit := totalSinks
		if limit > maxParallelSinkFanout {
			limit = maxParallelSinkFanout
		}
		sem := make(chan struct{}, limit)
		var wg sync.WaitGroup
		wg.Add(totalSinks)

		// Primary sink at slot 0.
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			sinkErrs[0] = p.writeSinkBatch(ctx, p.primarySink, payloads)
		}()

		// Secondary sinks at slots 1..len(secondarySinks).
		for idx, secondary := range p.secondarySinks {
			slot := idx + 1
			secSink := secondary.Sink
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				sinkErrs[slot] = p.writeSinkBatch(ctx, secSink, payloads)
			}()
		}

		wg.Wait()
	}

	// Trigger OnDiskFull synchronously after fanout completes to avoid
	// concurrent callback races.
	if p.cfg.OnDiskFull != nil {
		for _, errs := range sinkErrs {
			for _, err := range errs {
				if isDiskFullErr(err) {
					p.cfg.OnDiskFull()
					break
				}
			}
		}
	}

	outcomes := make([]DeliveryOutcome, n)
	var fbIndices []int
	var fbPayloads [][]byte

	for i := 0; i < n; i++ {
		var outcome DeliveryOutcome
		if sinkErrs[0] != nil && sinkErrs[0][i] != nil {
			outcome.PrimaryErr = sinkErrs[0][i]
		}
		for idx, secondary := range p.secondarySinks {
			slot := idx + 1
			if sinkErrs[slot] != nil && sinkErrs[slot][i] != nil {
				outcome.SecondaryFailures = append(outcome.SecondaryFailures, SinkDeliveryFailure{
					Name: secondary.Name,
					Err:  sinkErrs[slot][i],
				})
				continue
			}
			outcome.SecondarySuccess++
		}
		p.evaluatePolicy(&outcome)
		outcomes[i] = outcome
		if p.shouldAttemptFallback(outcome) {
			fbIndices = append(fbIndices, i)
			fbPayloads = append(fbPayloads, payloads[i])
		}
	}

	if len(fbPayloads) > 0 {
		fbErrs := p.writeSinkBatch(ctx, p.fallbackSink.Sink, fbPayloads)
		diskFullNotified := false
		for fi, origIdx := range fbIndices {
			outcomes[origIdx].FallbackAttempted = true
			if fbErrs != nil && fbErrs[fi] != nil {
				outcomes[origIdx].FallbackErr = fbErrs[fi]
				if !diskFullNotified && isDiskFullErr(fbErrs[fi]) && p.cfg.OnDiskFull != nil {
					p.cfg.OnDiskFull()
					diskFullNotified = true
				}
			}
		}
	}

	return outcomes
}

func (p *Processor) deliverBatchWithRetry(ctx context.Context, payloads [][]byte) ([]DeliveryOutcome, []error) {
	attempts := 1
	if p.cfg.RetryEnabled {
		attempts = p.cfg.RetryMaxAttempts
		if attempts <= 0 {
			attempts = 1
		}
	}
	backoff := p.cfg.RetryInitialBackoff
	maxBackoff := p.cfg.RetryMaxBackoff

	outcomes := make([]DeliveryOutcome, len(payloads))
	errs := make([]error, len(payloads))
	active := make([]int, len(payloads))
	for i := range active {
		active[i] = i
	}

	for attempt := 0; attempt < attempts; attempt++ {
		var subPayloads [][]byte
		if attempt == 0 {
			subPayloads = payloads
		} else {
			subPayloads = make([][]byte, len(active))
			for i, origIdx := range active {
				subPayloads[i] = payloads[origIdx]
			}
		}

		attemptOutcomes := p.runBatchDeliveryAttempt(ctx, subPayloads)
		nextActive := active[:0]
		for ai, origIdx := range active {
			o := attemptOutcomes[ai]
			outcomes[origIdx] = o
			if o.PolicyErr == nil {
				errs[origIdx] = nil
			} else {
				errs[origIdx] = o.PolicyErr
				nextActive = append(nextActive, origIdx)
			}
		}
		active = nextActive
		if len(active) == 0 {
			return outcomes, errs
		}
		if attempt == attempts-1 {
			break
		}

		sleep := backoff
		if sleep > 0 && p.cfg.RetryJitter {
			p.rngMu.Lock()
			jitter := p.rng.Float64()
			p.rngMu.Unlock()
			sleep = time.Duration(float64(sleep) * (0.8 + 0.4*jitter))
		}
		if sleep > 0 {
			if sleepErr := sleepContext(ctx, sleep); sleepErr != nil {
				for _, origIdx := range active {
					errs[origIdx] = sleepErr
				}
				return outcomes, errs
			}
		}
		if backoff > 0 {
			backoff *= 2
		}
		if maxBackoff > 0 && backoff > maxBackoff {
			backoff = maxBackoff
		}
	}

	for _, origIdx := range active {
		if outcomes[origIdx].PolicyErr == nil {
			outcomes[origIdx].PolicyErr = errors.New("delivery failed")
		}
		errs[origIdx] = outcomes[origIdx].PolicyErr
	}
	return outcomes, errs
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (p *Processor) writeDLQ(raw []byte, err error) bool {
	return p.writeDLQWithWait(raw, err, time.Sleep)
}

func (p *Processor) writeDLQWithWait(raw []byte, err error, wait func(time.Duration)) bool {
	if !p.cfg.DLQEnabled {
		return false
	}
	errMsg := "delivery_failed"
	if err != nil {
		errMsg = err.Error()
	}
	record := map[string]any{
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		"error":     errMsg,
		"raw":       string(raw),
	}
	b, mErr := json.Marshal(record)
	if mErr != nil {
		fmt.Fprintf(os.Stderr, "[FATAL] DLQ marshal failed: %v, raw event lost: %s\n", mErr, string(raw))
		return false
	}
	data := make([]byte, len(b)+1)
	copy(data, b)
	data[len(b)] = '\n'

	p.dlqMu.Lock()
	writeErr := p.dlqErr
	if writeErr == nil {
		if p.dlqFile == nil {
			p.dlqMu.Unlock()
			return false
		}
		writeErr = appendAllLockedWithWait(p.dlqFile, data, wait)
	}
	p.dlqMu.Unlock()
	if writeErr != nil {
		fmt.Fprintf(os.Stderr, "[FATAL] DLQ write failed: %v, event: %s\n", writeErr, string(raw))
		if p.cfg.OnDLQWriteFail != nil {
			p.cfg.OnDLQWriteFail(1)
		}
		return false
	}
	if p.cfg.OnDLQWrite != nil {
		p.cfg.OnDLQWrite(1)
	}
	return true
}

// maxDedupeEntries caps the in-memory dedupe cache to prevent unbounded growth.
const maxDedupeEntries = DefaultMaxDedupeEntries

// redisDedupeTimeout bounds each Redis dedupe operation so a slow or hung
// Redis cannot block Process indefinitely. It is derived from the caller's
// context so cancellation and earlier deadlines still take precedence.
const redisDedupeTimeout = 3 * time.Second

func (p *Processor) getDedupeCache() *MemoryDedupeCache {
	p.dedupeCacheOnce.Do(func() {
		if p.dedupeCache == nil {
			p.dedupeCache = NewMemoryDedupeCache(maxDedupeEntries)
		}
	})
	return p.dedupeCache
}

func (p *Processor) isDuplicate(ctx context.Context, value string) (bool, error) {
	if strings.TrimSpace(value) == "" {
		return false, nil
	}
	if p.redisClient != nil {
		key := value
		if strings.TrimSpace(p.dedupePrefix) != "" {
			key = p.dedupePrefix + value
		}
		dedupeCtx, cancel := context.WithTimeout(ctx, redisDedupeTimeout)
		defer cancel()
		ok, err := p.redisClient.SetNX(dedupeCtx, key, "1", p.cfg.DedupeWindow).Result()
		if err != nil {
			return false, err
		}
		return !ok, nil
	}
	return p.getDedupeCache().SeenBefore(value, p.cfg.DedupeWindow), nil
}

// WriteDLQ writes a raw event to the DLQ if DLQ is enabled.
// This is exposed so that spool delivery can fall back to DLQ on failure.
func (p *Processor) WriteDLQ(raw []byte, err error) {
	if !p.cfg.DLQEnabled {
		return
	}
	dlqErr := err
	if dlqErr == nil {
		dlqErr = fmt.Errorf("spool delivery error")
	}
	p.writeDLQ(raw, dlqErr)
}

// isDiskFullErr checks whether an error indicates a full disk.
// Also used by the collector main package via a thin wrapper.
func isDiskFullErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "no space left") || strings.Contains(s, "disk full")
}

// IsDiskFullErr is the exported version for use outside this package.
func IsDiskFullErr(err error) bool { return isDiskFullErr(err) }

// redactPII applies privacy redaction to a JSON event
func (p *Processor) redactPII(raw []byte) ([]byte, error) {
	if p.cfg.Privacy.Mode == "" || strings.ToLower(p.cfg.Privacy.Mode) == "off" {
		return raw, nil
	}

	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return raw, err
	}

	if !p.redactPIIMap(data) {
		return raw, nil
	}
	result, err := json.Marshal(data)
	if err != nil {
		return raw, err
	}

	return result, nil
}

// redactPIIMap mutates data in place to redact sensitive fields and reports
// whether any field value was modified.
func (p *Processor) redactPIIMap(data map[string]any) bool {
	if data == nil {
		return false
	}
	return p.redactMapInPlace(data, "")
}

// redactMapInPlace recursively redacts sensitive fields in a map in place.
func (p *Processor) redactMapInPlace(data map[string]any, prefix string) bool {
	modified := false

	// In allowlist mode a container's own key cannot decide whether it is
	// sensitive: its sensitivity is determined by its descendants. Redacting a
	// map/array wholesale on the strength of its own key would silently destroy
	// allowlisted nested paths (e.g. allowlist ["user.email"] with a "user"
	// object). Recurse into containers instead and evaluate only leaf fields
	// against the allowlist.
	allowlistMode := len(p.cfg.Privacy.Allowlist) > 0

	for key, value := range data {
		fieldPath := key
		if prefix != "" {
			fieldPath = prefix + "." + key
		}

		nested, isMap := value.(map[string]any)
		arr, isArray := value.([]any)
		isContainer := isMap || isArray

		// Containers are never redacted based on their own key in allowlist
		// mode; they are traversed so allowlisted descendants survive.
		if p.shouldRedactField(fieldPath, key) && (!allowlistMode || !isContainer) {
			if existing, ok := value.(string); !ok || existing != "[REDACTED]" {
				data[key] = "[REDACTED]"
				modified = true
			}
			if p.cfg.LogFunc != nil {
				p.cfg.LogFunc("info", "pii_redacted", map[string]any{"field": fieldPath})
			}
		} else if isMap {
			if p.redactMapInPlace(nested, fieldPath) {
				modified = true
			}
		} else if isArray {
			if p.redactArrayInPlace(arr, fieldPath) {
				modified = true
			}
		}
	}

	return modified
}

// redactArrayInPlace recursively redacts sensitive fields in an array in place.
func (p *Processor) redactArrayInPlace(arr []any, prefix string) bool {
	modified := false
	for _, item := range arr {
		if nested, ok := item.(map[string]any); ok {
			if p.redactMapInPlace(nested, prefix) {
				modified = true
			}
		} else if nestedArr, ok := item.([]any); ok {
			if p.redactArrayInPlace(nestedArr, prefix) {
				modified = true
			}
		}
	}
	return modified
}

// shouldRedactField determines if a field should be redacted
func (p *Processor) shouldRedactField(fieldPath, key string) bool {
	keyLower := strings.ToLower(key)

	// If allowlist is specified, redact everything NOT in allowlist
	if len(p.cfg.Privacy.Allowlist) > 0 {
		allowed := false
		for _, pattern := range p.cfg.Privacy.Allowlist {
			if p.matchesPattern(fieldPath, keyLower, pattern) {
				allowed = true
				break
			}
		}
		return !allowed // Redact if NOT in allowlist
	}

	// Check blocklist
	for _, pattern := range p.cfg.Privacy.Blocklist {
		if p.matchesPattern(fieldPath, keyLower, pattern) {
			return true
		}
	}

	return false
}

// matchesPattern checks if a field matches a redaction pattern
func (p *Processor) matchesPattern(fieldPath, keyLower, pattern string) bool {
	patternLower := strings.ToLower(pattern)

	// Exact match on key
	if keyLower == patternLower {
		return true
	}

	// Match on full path
	if fieldPath == pattern || strings.ToLower(fieldPath) == patternLower {
		return true
	}

	// Match last segment of path (e.g., "email" matches "user.email")
	lastSegment := fieldPath
	if idx := strings.LastIndexByte(fieldPath, '.'); idx >= 0 {
		lastSegment = fieldPath[idx+1:]
	}
	if strings.ToLower(lastSegment) == patternLower {
		return true
	}

	// Wildcard match (e.g., "user.*" matches "user.email")
	if strings.Contains(patternLower, "*") {
		// Treat every regex metacharacter literally except "*", which is the
		// documented wildcard. QuoteMeta first so entries such as "password[.*"
		// or "a(b*" cannot form an invalid regex, then translate the escaped
		// "\*" back into ".*" to preserve glob semantics.
		wildcardRegex := strings.ReplaceAll(regexp.QuoteMeta(patternLower), `\*`, ".*")
		patternKey := "^" + wildcardRegex + "$"
		var re *regexp.Regexp
		if cached, ok := compiledPatternCache.Load(patternKey); ok {
			re = cached.(*regexp.Regexp)
		} else {
			var err error
			re, err = regexp.Compile(patternKey)
			if err != nil {
				// Defensive: the pattern is quoted, so this is unreachable in
				// practice. Skip the pattern instead of crashing the collector.
				return false
			}
			compiledPatternCache.Store(patternKey, re)
		}
		if match := re.MatchString(fieldPath); match {
			return true
		}
	}

	return false
}
