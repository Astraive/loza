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

// SupportsBatchDelivery reports whether ProcessBatch will use BatchSink or
// parallel multi-sink fanout rather than sequential single-sink WriteEvent calls.
func (p *Processor) SupportsBatchDelivery() bool {
	if len(p.secondarySinks) > 0 {
		return true
	}
	_, ok := p.primarySink.(collectorevent.BatchSink)
	return ok
}

// prepareForDelivery runs per-event validation, schema enforcement/quarantine,
// fail-closed privacy redaction, and read-only deduplication lookup. When ready
// is false, the returned Result is final and the event must not be delivered to
// sinks. When ready is true, callers must record the returned dedupeKey (if
// non-empty) only after delivery succeeds.
func (p *Processor) prepareForDelivery(ctx context.Context, raw []byte) ([]byte, string, Result, bool) {
	if p.cfg.ValidateJSONObjects && !validation.IsJSONObject(raw) {
		dlqWritten := p.writeDLQ(raw, ErrInvalidEvent)
		return nil, "", Result{Invalid: true, DLQWritten: dlqWritten, Err: ErrInvalidEvent}, false
	}

	validated, err := p.validateSchema(raw)
	if err != nil {
		mode := strings.ToLower(p.cfg.Schema.Mode)
		switch mode {
		case "warn":
			if p.cfg.OnSchemaWarn != nil {
				p.cfg.OnSchemaWarn(err)
			} else {
				fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", err)
			}
		case "reject", "enforce":
			return nil, "", Result{Invalid: true, Err: err}, false
		case "quarantine":
			p.writeQuarantine(raw, err)
			return nil, "", Result{Accepted: true, Quarantined: true, Err: err}, false
		}
	}
	if validated != nil {
		raw = validated
	}

	// Apply privacy redaction. A redaction failure must fail closed in every
	// active mode: redactPII returns the original (unredacted) payload on error,
	// so continuing would ship sensitive fields to sinks. "warn" controls how
	// loudly we report the failure, never whether unredacted data is delivered.
	if p.cfg.Privacy.Mode != "" && strings.ToLower(p.cfg.Privacy.Mode) != "off" {
		redacted, redactErr := p.redactPII(raw)
		if redactErr != nil {
			if p.cfg.LogFunc != nil {
				p.cfg.LogFunc("warn", "privacy_redaction_failed", map[string]any{"error": redactErr.Error()})
			}
			return nil, "", Result{Invalid: true, Err: fmt.Errorf("privacy redaction failed: %w", redactErr)}, false
		}
		raw = redacted
	}

	var dedupeKey string
	if p.cfg.DedupeEnabled {
		if scopedKey, ok := ExtractScopedDedupeKey(raw, p.cfg.DedupeKey); ok && scopedKey != "" {
			dedupeKey = scopedKey
			duplicate, dedupeErr := p.isDuplicate(ctx, dedupeKey)
			if dedupeErr != nil {
				return nil, "", Result{Err: fmt.Errorf("%w: %v", ErrDedupeUnavailable, dedupeErr)}, false
			}
			if duplicate {
				return nil, "", Result{Accepted: true, Deduped: true}, false
			}
		}
	}

	return raw, dedupeKey, Result{}, true
}

func (p *Processor) Process(ctx context.Context, raw []byte) Result {
	prepared, dedupeKey, res, ready := p.prepareForDelivery(ctx, raw)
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
	if dedupeKey != "" {
		if recordErr := p.recordDuplicate(ctx, dedupeKey); recordErr != nil && p.cfg.LogFunc != nil {
			p.cfg.LogFunc("warn", "dedupe_record_failed", map[string]any{"error": recordErr.Error()})
		}
	}
	return Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
}

// ProcessBatch validates, redacts, and deduplicates each event in raws, then
// delivers all remaining valid events to primarySink and all secondarySinks in
// parallel using BatchSink.WriteBatch when supported (falling back to
// per-event WriteEvent otherwise). Deduplication keys are recorded only after
// delivery succeeds. Returned results match raws by index.
func (p *Processor) ProcessBatch(ctx context.Context, raws [][]byte) []Result {
	if len(raws) == 0 {
		return nil
	}

	type intraBatchDup struct {
		origIdx int
		firstDI int
	}

	results := make([]Result, len(raws))
	deliverIndices := make([]int, 0, len(raws))
	deliverPayloads := make([][]byte, 0, len(raws))
	var deliverDedupeKeys []string
	var batchSeen map[string]int
	var intraBatchDups []intraBatchDup

	for i, raw := range raws {
		prepared, dedupeKey, res, ready := p.prepareForDelivery(ctx, raw)
		if !ready {
			results[i] = res
			continue
		}
		if dedupeKey != "" {
			if batchSeen == nil {
				batchSeen = make(map[string]int, len(raws))
				deliverDedupeKeys = make([]string, len(deliverPayloads), len(raws))
			}
			if firstDI, exists := batchSeen[dedupeKey]; exists {
				results[i] = Result{Accepted: true, Deduped: true}
				intraBatchDups = append(intraBatchDups, intraBatchDup{origIdx: i, firstDI: firstDI})
				continue
			}
			batchSeen[dedupeKey] = len(deliverPayloads)
		}
		deliverIndices = append(deliverIndices, i)
		deliverPayloads = append(deliverPayloads, prepared)
		if deliverDedupeKeys != nil {
			deliverDedupeKeys = append(deliverDedupeKeys, dedupeKey)
		}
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
		if deliverDedupeKeys != nil && deliverDedupeKeys[di] != "" {
			if recordErr := p.recordDuplicate(ctx, deliverDedupeKeys[di]); recordErr != nil && p.cfg.LogFunc != nil {
				p.cfg.LogFunc("warn", "dedupe_record_failed", map[string]any{"error": recordErr.Error()})
			}
		}
		results[origIdx] = Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
	}

	for _, dup := range intraBatchDups {
		if errs[dup.firstDI] != nil {
			results[dup.origIdx] = results[deliverIndices[dup.firstDI]]
		}
	}

	return results
}

func (p *Processor) validateSchema(raw []byte) ([]byte, error) {
	mode := strings.ToLower(p.cfg.Schema.Mode)
	if mode == "" {
		return raw, nil
	}

	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return raw, fmt.Errorf("schema validation: invalid JSON: %w", err)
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
						return raw, err
					}
					if mode == "quarantine" {
						return raw, err
					}
				}
			}
		} else {
			err := fmt.Errorf("schema validation: unknown schema/event version combination (%s/%s)", sv, ev)
			if mode == "reject" || mode == "enforce" || mode == "quarantine" {
				return raw, err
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

	if modified {
		newRaw, err := json.Marshal(data)
		if err != nil {
			return raw, err
		}
		return newRaw, nil
	}
	return raw, nil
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

type jsonOptionalString string

func (s *jsonOptionalString) UnmarshalJSON(b []byte) error {
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
		var v string
		if err := json.Unmarshal(b, &v); err == nil {
			*s = jsonOptionalString(v)
		}
	}
	return nil
}

type jsonOptionalTenant struct {
	ID jsonOptionalString `json:"id"`
}

func (t *jsonOptionalTenant) UnmarshalJSON(b []byte) error {
	if len(b) >= 2 && b[0] == '{' && b[len(b)-1] == '}' {
		type alias jsonOptionalTenant
		var a alias
		if err := json.Unmarshal(b, &a); err == nil {
			*t = jsonOptionalTenant(a)
		}
	}
	return nil
}

type dedupeScopeFields struct {
	TenantID    jsonOptionalString `json:"tenant_id"`
	Tenant      jsonOptionalTenant `json:"tenant"`
	Collector   jsonOptionalString `json:"collector"`
	Environment jsonOptionalString `json:"environment"`
}

type dedupeEventIDScopeFields struct {
	EventID     jsonOptionalString `json:"event_id"`
	TenantID    jsonOptionalString `json:"tenant_id"`
	Tenant      jsonOptionalTenant `json:"tenant"`
	Collector   jsonOptionalString `json:"collector"`
	Environment jsonOptionalString `json:"environment"`
}

func formatScopedDedupeKey(tenant, collector, env, value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	tenant = strings.TrimSpace(tenant)
	collector = strings.TrimSpace(collector)
	env = strings.TrimSpace(env)
	if tenant == "" && collector == "" && env == "" {
		return value
	}
	return fmt.Sprintf("scope:t=%d:%s,c=%d:%s,e=%d:%s,v=%s", len(tenant), tenant, len(collector), collector, len(env), env, value)
}

func extractMapStringPath(data map[string]any, path string) (string, bool) {
	var current any = data
	for _, part := range strings.Split(path, ".") {
		obj, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		next, ok := obj[part]
		if !ok {
			return "", false
		}
		current = next
	}
	value, ok := current.(string)
	return value, ok
}

// ExtractScopedDedupeKey extracts the configured deduplication key and
// ownership scope attributes (tenant_id / tenant.id, collector, environment)
// from raw in a single JSON parse pass.
func ExtractScopedDedupeKey(raw []byte, keyPath string) (string, bool) {
	if keyPath == "event_id" {
		var fields dedupeEventIDScopeFields
		if err := json.Unmarshal(raw, &fields); err != nil {
			return "", false
		}
		value := string(fields.EventID)
		if strings.TrimSpace(value) == "" {
			return "", false
		}
		tenant := string(fields.TenantID)
		if tenant == "" {
			tenant = string(fields.Tenant.ID)
		}
		return formatScopedDedupeKey(tenant, string(fields.Collector), string(fields.Environment), value), true
	}

	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return "", false
	}
	value, ok := extractMapStringPath(data, keyPath)
	if !ok || strings.TrimSpace(value) == "" {
		return "", false
	}
	tenant, _ := data["tenant_id"].(string)
	if tenant == "" {
		if t, ok := data["tenant"].(map[string]any); ok {
			tenant, _ = t["id"].(string)
		}
	}
	collector, _ := data["collector"].(string)
	env, _ := data["environment"].(string)
	return formatScopedDedupeKey(tenant, collector, env, value), true
}

// BuildScopedDedupeKey constructs a collision-free deduplication key scoped by
// any available ownership attributes (tenant_id, collector, and environment).
// When none of the ownership attributes are present on the payload, it returns
// value directly.
func BuildScopedDedupeKey(raw []byte, value string) string {
	if strings.TrimSpace(value) == "" {
		return ""
	}
	var fields dedupeScopeFields
	if err := json.Unmarshal(raw, &fields); err != nil {
		return value
	}
	tenant := string(fields.TenantID)
	if tenant == "" {
		tenant = string(fields.Tenant.ID)
	}
	return formatScopedDedupeKey(tenant, string(fields.Collector), string(fields.Environment), value)
}

func (p *Processor) redisDedupeKey(value string) string {
	if strings.TrimSpace(p.dedupePrefix) != "" {
		return p.dedupePrefix + value
	}
	return value
}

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
		key := p.redisDedupeKey(value)
		dedupeCtx, cancel := context.WithTimeout(ctx, redisDedupeTimeout)
		defer cancel()
		exists, err := p.redisClient.Exists(dedupeCtx, key).Result()
		if err != nil {
			return false, err
		}
		return exists > 0, nil
	}
	return p.getDedupeCache().Seen(value, p.cfg.DedupeWindow), nil
}

func (p *Processor) recordDuplicate(ctx context.Context, value string) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	if p.redisClient != nil {
		key := p.redisDedupeKey(value)
		dedupeCtx, cancel := context.WithTimeout(ctx, redisDedupeTimeout)
		defer cancel()
		return p.redisClient.Set(dedupeCtx, key, "1", p.cfg.DedupeWindow).Err()
	}
	p.getDedupeCache().Add(value, p.cfg.DedupeWindow)
	return nil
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

	var data map[string]interface{}
	if err := json.Unmarshal(raw, &data); err != nil {
		return raw, err
	}

	redacted := p.redactMap(data, "")
	result, err := json.Marshal(redacted)
	if err != nil {
		return raw, err
	}

	return result, nil
}

// redactMap recursively redacts sensitive fields in a map
func (p *Processor) redactMap(data map[string]interface{}, prefix string) map[string]interface{} {
	result := make(map[string]interface{})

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

		nested, isMap := value.(map[string]interface{})
		arr, isArray := value.([]interface{})
		isContainer := isMap || isArray

		// Containers are never redacted based on their own key in allowlist
		// mode; they are traversed so allowlisted descendants survive.
		if p.shouldRedactField(fieldPath, key) && (!allowlistMode || !isContainer) {
			result[key] = "[REDACTED]"
			if p.cfg.LogFunc != nil {
				p.cfg.LogFunc("info", "pii_redacted", map[string]any{"field": fieldPath})
			}
		} else if isMap {
			result[key] = p.redactMap(nested, fieldPath)
		} else if isArray {
			result[key] = p.redactArray(arr, fieldPath)
		} else {
			result[key] = value
		}
	}

	return result
}

// redactArray recursively redacts sensitive fields in an array
func (p *Processor) redactArray(arr []interface{}, prefix string) []interface{} {
	result := make([]interface{}, len(arr))

	for i, item := range arr {
		if nested, ok := item.(map[string]interface{}); ok {
			result[i] = p.redactMap(nested, prefix)
		} else if nestedArr, ok := item.([]interface{}); ok {
			result[i] = p.redactArray(nestedArr, prefix)
		} else {
			result[i] = item
		}
	}

	return result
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
	parts := strings.Split(fieldPath, ".")
	if len(parts) > 0 && strings.ToLower(parts[len(parts)-1]) == patternLower {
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
