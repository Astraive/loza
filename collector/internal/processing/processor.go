package processing

import (
	"bytes"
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
var ErrEventTooLargeAfterGovernance = errors.New("event exceeds max_event_bytes after collector governance")

type schemaRegistryKey struct {
	schemaVersion string
	eventVersion  string
}

type compiledPrivacyRuleSet struct {
	exactKeys          map[string]struct{}
	exactPaths         map[string]struct{}
	exactPathsByParent map[string]map[string]struct{}
	wildcards          []*regexp.Regexp
}

func compileWildcardPattern(patternLower string) (*regexp.Regexp, bool) {
	// Treat every regex metacharacter literally except "*", which is the
	// documented wildcard. QuoteMeta first so entries such as "password[.*"
	// or "a(b*" cannot form an invalid regex, then translate the escaped
	// "\*" back into ".*" to preserve glob semantics.
	wildcardRegex := strings.ReplaceAll(regexp.QuoteMeta(patternLower), `\*`, ".*")
	re, err := regexp.Compile("^" + wildcardRegex + "$")
	if err != nil {
		// Defensive: the pattern is quoted, so this is unreachable in
		// practice. Skip the pattern instead of crashing the collector.
		return nil, false
	}
	return re, true
}

func compilePrivacyRuleSet(patterns []string) compiledPrivacyRuleSet {
	var rs compiledPrivacyRuleSet
	for _, pattern := range patterns {
		patternLower := strings.ToLower(pattern)
		if strings.Contains(patternLower, "*") {
			if re, ok := compileWildcardPattern(patternLower); ok {
				rs.wildcards = append(rs.wildcards, re)
			}
			continue
		}
		if lastDot := strings.LastIndexByte(patternLower, '.'); lastDot >= 0 {
			if rs.exactPaths == nil {
				rs.exactPaths = make(map[string]struct{})
			}
			rs.exactPaths[patternLower] = struct{}{}

			parent := patternLower[:lastDot]
			child := patternLower[lastDot+1:]
			if rs.exactPathsByParent == nil {
				rs.exactPathsByParent = make(map[string]map[string]struct{})
			}
			children := rs.exactPathsByParent[parent]
			if children == nil {
				children = make(map[string]struct{})
				rs.exactPathsByParent[parent] = children
			}
			children[child] = struct{}{}
		} else {
			if rs.exactKeys == nil {
				rs.exactKeys = make(map[string]struct{})
			}
			rs.exactKeys[patternLower] = struct{}{}
		}
	}
	return rs
}

func (r *compiledPrivacyRuleSet) matchesWithParent(prefix, key string, parentPaths map[string]struct{}) bool {
	keyLower := strings.ToLower(key)
	if len(r.exactKeys) > 0 {
		if _, ok := r.exactKeys[keyLower]; ok {
			return true
		}
		if idx := strings.LastIndexByte(key, '.'); idx >= 0 {
			if _, ok := r.exactKeys[strings.ToLower(key[idx+1:])]; ok {
				return true
			}
		}
	}
	if len(r.exactPaths) > 0 {
		if prefix == "" {
			if _, ok := r.exactPaths[keyLower]; ok {
				return true
			}
		} else {
			if parentPaths != nil {
				if _, ok := parentPaths[keyLower]; ok {
					return true
				}
			}
			if strings.IndexByte(key, '.') >= 0 {
				if _, ok := r.exactPaths[strings.ToLower(prefix+"."+key)]; ok {
					return true
				}
			}
		}
	}
	if len(r.wildcards) > 0 {
		fieldPath := key
		if prefix != "" {
			fieldPath = prefix + "." + key
		}
		for _, re := range r.wildcards {
			if re.MatchString(fieldPath) {
				return true
			}
		}
	}
	return false
}

func (r *compiledPrivacyRuleSet) matches(fieldPath, key string) bool {
	if len(r.exactKeys) > 0 {
		if _, ok := r.exactKeys[strings.ToLower(key)]; ok {
			return true
		}
		// Match last segment of fieldPath if it differs from key (e.g., key
		// contains '.' or a direct caller passed a distinct key).
		if idx := strings.LastIndexByte(fieldPath, '.'); idx >= 0 {
			lastSeg := fieldPath[idx+1:]
			if lastSeg != key {
				if _, ok := r.exactKeys[strings.ToLower(lastSeg)]; ok {
					return true
				}
			}
		}
	}
	if len(r.exactPaths) > 0 {
		if _, ok := r.exactPaths[strings.ToLower(fieldPath)]; ok {
			return true
		}
	}
	for _, re := range r.wildcards {
		if re.MatchString(fieldPath) {
			return true
		}
	}
	return false
}

type compiledPrivacyRules struct {
	active        bool
	allowlistMode bool
	hasRules      bool
	allowlist     compiledPrivacyRuleSet
	blocklist     compiledPrivacyRuleSet
}

func (r *compiledPrivacyRules) shouldRedact(fieldPath, key string) bool {
	if r.allowlistMode {
		return !r.allowlist.matches(fieldPath, key)
	}
	return r.blocklist.matches(fieldPath, key)
}

type compiledRules struct {
	schemaMode     string
	schemaActive   bool
	schemaRegistry map[schemaRegistryKey]SchemaRegistryEntry
	privacyMode    string
	privacy        compiledPrivacyRules
}

// ParsedEvent carries an event's original raw JSON bytes alongside its decoded
// JSON object representation so ingest, governance, and processing stages share
// a single json.Unmarshal and re-marshal at most once when mutated.
type ParsedEvent struct {
	Raw           []byte
	Data          map[string]any
	Dirty         bool
	MaxEventBytes int64
}

// ParseEventObject decodes raw JSON bytes into a ParsedEvent if and only if raw
// is a valid JSON object. Non-object payloads (arrays, primitives, null, empty,
// or malformed JSON) return an error without a second parse pass.
func ParseEventObject(raw []byte) (*ParsedEvent, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return nil, ErrInvalidEvent
	}
	var data map[string]any
	if err := json.Unmarshal(trimmed, &data); err != nil {
		return nil, err
	}
	if data == nil {
		return nil, ErrInvalidEvent
	}
	return &ParsedEvent{
		Raw:  raw,
		Data: data,
	}, nil
}

// MarshalBytes returns the current serialized JSON bytes of the event. If the
// decoded map has not been modified (Dirty == false) and Raw is non-empty, it
// returns Raw directly without calling json.Marshal. When Dirty is true, it
// marshals Data once, caches the result in Raw, and clears Dirty.
func (e *ParsedEvent) MarshalBytes() ([]byte, error) {
	if !e.Dirty && len(e.Raw) > 0 {
		return e.Raw, nil
	}
	encoded, err := json.Marshal(e.Data)
	if err != nil {
		return nil, err
	}
	e.Raw = encoded
	e.Dirty = false
	return encoded, nil
}

type Config struct {
	DeliveryPolicy string
	// ConcurrentFanout runs primary and secondary sinks concurrently on
	// single-event Process calls. ProcessBatch always fans out concurrently.
	ConcurrentFanout        bool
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
	rulesOnce       sync.Once
	rules           compiledRules
}

func (p *Processor) getRules() *compiledRules {
	p.rulesOnce.Do(p.initRules)
	return &p.rules
}

func (p *Processor) initRules() {
	schemaMode := strings.ToLower(p.cfg.Schema.Mode)
	p.rules.schemaMode = schemaMode
	p.rules.schemaActive = schemaMode != "" && schemaMode != "off"

	if len(p.cfg.Schema.Registry) > 0 {
		reg := make(map[schemaRegistryKey]SchemaRegistryEntry, len(p.cfg.Schema.Registry))
		for _, entry := range p.cfg.Schema.Registry {
			key := schemaRegistryKey{
				schemaVersion: entry.SchemaVersion,
				eventVersion:  entry.EventVersion,
			}
			// Preserve first-match precedence from the previous linear scan.
			if _, exists := reg[key]; !exists {
				reg[key] = entry
			}
		}
		p.rules.schemaRegistry = reg
	}

	privacyMode := strings.ToLower(p.cfg.Privacy.Mode)
	p.rules.privacyMode = privacyMode
	p.rules.privacy.active = privacyMode != "" && privacyMode != "off"

	if len(p.cfg.Privacy.Allowlist) > 0 {
		p.rules.privacy.allowlistMode = true
		p.rules.privacy.hasRules = true
		p.rules.privacy.allowlist = compilePrivacyRuleSet(p.cfg.Privacy.Allowlist)
	} else if len(p.cfg.Privacy.Blocklist) > 0 {
		p.rules.privacy.hasRules = true
		p.rules.privacy.blocklist = compilePrivacyRuleSet(p.cfg.Privacy.Blocklist)
	}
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
	p.getRules()
	if p.rules.schemaMode == "quarantine" {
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

// batchCandidate represents an event that has passed local validation, schema,
// privacy redaction, and post-governance size checks and is awaiting
// deduplication (when enabled) and final marshaling.
type batchCandidate struct {
	origIdx   int
	raw       []byte
	ev        *ParsedEvent
	dedupeKey string
}

// prepareLocalRaw performs local validation, JSON parsing (at most once),
// schema enforcement/quarantine, fail-closed privacy redaction, post-governance
// size enforcement, and dedupe key extraction without executing deduplication
// or final marshaling.
func (p *Processor) prepareLocalRaw(raw []byte) (batchCandidate, Result, bool) {
	rules := p.getRules()
	if !rules.schemaActive && !rules.privacy.active && !p.cfg.DedupeEnabled {
		if p.cfg.ValidateJSONObjects && !validation.IsJSONObject(raw) {
			dlqWritten := p.writeDLQ(raw, ErrInvalidEvent)
			return batchCandidate{}, Result{Invalid: true, DLQWritten: dlqWritten, Err: ErrInvalidEvent}, false
		}
		return batchCandidate{raw: raw}, Result{}, true
	}

	ev, parseErr := ParseEventObject(raw)
	if parseErr != nil {
		if p.cfg.ValidateJSONObjects {
			dlqWritten := p.writeDLQ(raw, ErrInvalidEvent)
			return batchCandidate{}, Result{Invalid: true, DLQWritten: dlqWritten, Err: ErrInvalidEvent}, false
		}
		if rules.schemaActive {
			schemaErr := fmt.Errorf("schema validation: invalid JSON: %w", parseErr)
			switch rules.schemaMode {
			case "warn":
				if p.cfg.OnSchemaWarn != nil {
					p.cfg.OnSchemaWarn(schemaErr)
				} else {
					fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", schemaErr)
				}
			case "reject", "enforce":
				return batchCandidate{}, Result{Invalid: true, Err: schemaErr}, false
			case "quarantine":
				p.writeQuarantine(raw, schemaErr)
				return batchCandidate{}, Result{Accepted: true, Quarantined: true, Err: schemaErr}, false
			}
		}
		// Fail closed in every active privacy mode if JSON cannot be decoded.
		if rules.privacy.active {
			if p.cfg.LogFunc != nil {
				p.cfg.LogFunc("warn", "privacy_redaction_failed", map[string]any{"error": parseErr.Error()})
			}
			return batchCandidate{}, Result{Invalid: true, Err: fmt.Errorf("privacy redaction failed: %w", parseErr)}, false
		}
		return batchCandidate{raw: raw}, Result{}, true
	}

	return p.prepareLocalParsed(ev)
}

// prepareLocalParsed performs schema validation, fail-closed privacy redaction,
// post-governance size enforcement, and dedupe key extraction on an
// already-decoded ParsedEvent without executing deduplication or final
// marshaling.
func (p *Processor) prepareLocalParsed(ev *ParsedEvent) (batchCandidate, Result, bool) {
	rules := p.getRules()
	if ev == nil || ev.Data == nil {
		var raw []byte
		if ev != nil {
			raw = ev.Raw
		}
		if p.cfg.ValidateJSONObjects {
			dlqWritten := p.writeDLQ(raw, ErrInvalidEvent)
			return batchCandidate{}, Result{Invalid: true, DLQWritten: dlqWritten, Err: ErrInvalidEvent}, false
		}
		if rules.privacy.active {
			if p.cfg.LogFunc != nil {
				p.cfg.LogFunc("warn", "privacy_redaction_failed", map[string]any{"error": ErrInvalidEvent.Error()})
			}
			return batchCandidate{}, Result{Invalid: true, Err: fmt.Errorf("privacy redaction failed: %w", ErrInvalidEvent)}, false
		}
		return batchCandidate{}, Result{Invalid: true, Err: ErrInvalidEvent}, false
	}

	if err := p.validateSchemaParsed(ev); err != nil {
		switch rules.schemaMode {
		case "warn":
			if p.cfg.OnSchemaWarn != nil {
				p.cfg.OnSchemaWarn(err)
			} else {
				fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", err)
			}
		case "reject", "enforce":
			return batchCandidate{}, Result{Invalid: true, Err: err}, false
		case "quarantine":
			qRaw := ev.Raw
			if ev.Dirty {
				if marshaled, mErr := ev.MarshalBytes(); mErr == nil {
					qRaw = marshaled
				}
			}
			p.writeQuarantine(qRaw, err)
			return batchCandidate{}, Result{Accepted: true, Quarantined: true, Err: err}, false
		}
	}

	// Apply privacy redaction. A redaction failure must fail closed in every
	// active mode so sensitive fields are never delivered unredacted.
	if rules.privacy.active && rules.privacy.hasRules {
		if p.redactMapInPlaceWithRules(ev.Data, "", &rules.privacy) {
			ev.Dirty = true
		}
	}

	// If the event was modified and has a post-governance size limit, marshal
	// once and enforce the limit before deduplication or sink delivery.
	if ev.Dirty && ev.MaxEventBytes > 0 {
		raw, err := ev.MarshalBytes()
		if err != nil {
			return batchCandidate{}, Result{Err: fmt.Errorf("marshal event: %w", err)}, false
		}
		if int64(len(raw)) > ev.MaxEventBytes {
			return batchCandidate{}, Result{
				Invalid: true,
				Err:     fmt.Errorf("%w (%d > %d)", ErrEventTooLargeAfterGovernance, len(raw), ev.MaxEventBytes),
			}, false
		}
	}

	var dedupeKey string
	if p.cfg.DedupeEnabled {
		if eventID, ok := validation.ExtractStringPathFromMap(ev.Data, p.cfg.DedupeKey); ok && strings.TrimSpace(eventID) != "" {
			dedupeKey = eventID
		}
	}

	return batchCandidate{ev: ev, dedupeKey: dedupeKey}, Result{}, true
}

func (p *Processor) finalizeSingleCandidate(ctx context.Context, c batchCandidate) ([]byte, Result, bool) {
	if c.dedupeKey != "" {
		duplicate, dedupeErr := p.isDuplicate(ctx, c.dedupeKey)
		if dedupeErr != nil {
			return nil, Result{Err: fmt.Errorf("%w: %v", ErrDedupeUnavailable, dedupeErr)}, false
		}
		if duplicate {
			return nil, Result{Accepted: true, Deduped: true}, false
		}
	}
	if c.ev != nil {
		raw, err := c.ev.MarshalBytes()
		if err != nil {
			return nil, Result{Err: fmt.Errorf("marshal event: %w", err)}, false
		}
		return raw, Result{}, true
	}
	return c.raw, Result{}, true
}

// prepareForDelivery runs per-event validation, schema enforcement/quarantine,
// fail-closed privacy redaction, and deduplication. When ready is false, the
// returned Result is final and the event must not be delivered to sinks.
func (p *Processor) prepareForDelivery(ctx context.Context, raw []byte) ([]byte, Result, bool) {
	cand, early, ready := p.prepareLocalRaw(raw)
	if !ready {
		return nil, early, false
	}
	return p.finalizeSingleCandidate(ctx, cand)
}

// prepareParsedForDelivery runs schema validation, fail-closed privacy
// redaction, post-governance size enforcement, and deduplication on an
// already-decoded ParsedEvent, re-marshaling at most once when modified.
func (p *Processor) prepareParsedForDelivery(ctx context.Context, ev *ParsedEvent) ([]byte, Result, bool) {
	cand, early, ready := p.prepareLocalParsed(ev)
	if !ready {
		return nil, early, false
	}
	return p.finalizeSingleCandidate(ctx, cand)
}

// SupportsBatch reports whether any configured sink implements BatchSink.
func (p *Processor) SupportsBatch() bool {
	if _, ok := p.primarySink.(collectorevent.BatchSink); ok {
		return true
	}
	for _, sec := range p.secondarySinks {
		if _, ok := sec.Sink.(collectorevent.BatchSink); ok {
			return true
		}
	}
	if p.fallbackSink != nil {
		if _, ok := p.fallbackSink.Sink.(collectorevent.BatchSink); ok {
			return true
		}
	}
	return false
}

func (p *Processor) Process(ctx context.Context, raw []byte) Result {
	prepared := raw
	rules := p.getRules()
	if p.cfg.ValidateJSONObjects || rules.schemaActive || rules.privacy.active || p.cfg.DedupeEnabled {
		var (
			early Result
			ok    bool
		)
		prepared, early, ok = p.prepareForDelivery(ctx, raw)
		if !ok {
			return early
		}
	}

	var (
		outcome DeliveryOutcome
		err     error
	)
	if p.cfg.ConcurrentFanout && len(p.secondarySinks) > 0 {
		outcome, err = p.deliverWithRetry(ctx, [][]byte{prepared})
	} else {
		outcome, err = p.deliverSingleWithRetry(ctx, prepared)
	}
	dlqWritten := false
	if p.shouldWriteDLQ(outcome) {
		dlqWritten = p.writeDLQ(prepared, outcome.FirstError())
	}
	if err != nil {
		return Result{Outcome: outcome, DLQWritten: dlqWritten, Err: err}
	}
	return Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
}

// ProcessParsed processes an already-decoded ParsedEvent through schema
// validation, privacy redaction, deduplication, and sink delivery, re-marshaling
// at most once when the event map was modified.
func (p *Processor) ProcessParsed(ctx context.Context, ev *ParsedEvent) Result {
	prepared, res, ready := p.prepareParsedForDelivery(ctx, ev)
	if !ready {
		return res
	}

	var (
		outcome DeliveryOutcome
		err     error
	)
	if p.cfg.ConcurrentFanout && len(p.secondarySinks) > 0 {
		outcome, err = p.deliverWithRetry(ctx, [][]byte{prepared})
	} else {
		outcome, err = p.deliverSingleWithRetry(ctx, prepared)
	}
	dlqWritten := false
	if p.shouldWriteDLQ(outcome) {
		dlqWritten = p.writeDLQ(prepared, outcome.FirstError())
	}
	if err != nil {
		return Result{Outcome: outcome, DLQWritten: dlqWritten, Err: err}
	}
	return Result{Accepted: true, DLQWritten: dlqWritten, Outcome: outcome}
}

// resolveBatchCandidates runs batched deduplication (pipelined Redis SetNX
// when Redis is configured, or in-memory cache otherwise) and marshals
// surviving events for sink delivery.
func (p *Processor) resolveBatchCandidates(ctx context.Context, candidates []batchCandidate, results []Result) ([]int, [][]byte) {
	deliverIndices := make([]int, 0, len(candidates))
	deliverPayloads := make([][]byte, 0, len(candidates))

	if p.cfg.DedupeEnabled && p.redisClient != nil {
		seenInBatch := make(map[string]int, len(candidates))
		uniqueKeys := make([]string, 0, len(candidates))
		uniqueIdx := make([]int, len(candidates))

		for ci, c := range candidates {
			if c.dedupeKey == "" {
				uniqueIdx[ci] = -1
				continue
			}
			if _, exists := seenInBatch[c.dedupeKey]; exists {
				uniqueIdx[ci] = -2
				continue
			}
			seenInBatch[c.dedupeKey] = len(uniqueKeys)
			uniqueIdx[ci] = len(uniqueKeys)
			uniqueKeys = append(uniqueKeys, c.dedupeKey)
		}

		var cmds []*redis.BoolCmd
		var pipeErr error
		if len(uniqueKeys) > 0 {
			dedupeCtx, cancel := context.WithTimeout(ctx, redisDedupeTimeout)
			pipe := p.redisClient.Pipeline()
			cmds = make([]*redis.BoolCmd, len(uniqueKeys))
			hasPrefix := strings.TrimSpace(p.dedupePrefix) != ""
			for ui, val := range uniqueKeys {
				key := val
				if hasPrefix {
					key = p.dedupePrefix + val
				}
				cmds[ui] = pipe.SetNX(dedupeCtx, key, "1", p.cfg.DedupeWindow)
			}
			_, pipeErr = pipe.Exec(dedupeCtx)
			cancel()
		}

		for ci, c := range candidates {
			ui := uniqueIdx[ci]
			if ui == -2 {
				origUI := seenInBatch[c.dedupeKey]
				_, err := cmds[origUI].Result()
				if err == nil {
					err = pipeErr
				}
				if err != nil {
					results[c.origIdx] = Result{Err: fmt.Errorf("%w: %v", ErrDedupeUnavailable, err)}
					continue
				}
				results[c.origIdx] = Result{Accepted: true, Deduped: true}
				continue
			}
			if ui >= 0 {
				ok, err := cmds[ui].Result()
				if err == nil {
					err = pipeErr
				}
				if err != nil {
					results[c.origIdx] = Result{Err: fmt.Errorf("%w: %v", ErrDedupeUnavailable, err)}
					continue
				}
				if !ok {
					results[c.origIdx] = Result{Accepted: true, Deduped: true}
					continue
				}
			}
			payload := c.raw
			if c.ev != nil {
				var mErr error
				payload, mErr = c.ev.MarshalBytes()
				if mErr != nil {
					results[c.origIdx] = Result{Err: fmt.Errorf("marshal event: %w", mErr)}
					continue
				}
			}
			deliverIndices = append(deliverIndices, c.origIdx)
			deliverPayloads = append(deliverPayloads, payload)
		}
		return deliverIndices, deliverPayloads
	}

	var cache *MemoryDedupeCache
	if p.cfg.DedupeEnabled {
		cache = p.getDedupeCache()
	}
	for _, c := range candidates {
		if cache != nil && c.dedupeKey != "" {
			if cache.SeenBefore(c.dedupeKey, p.cfg.DedupeWindow) {
				results[c.origIdx] = Result{Accepted: true, Deduped: true}
				continue
			}
		}
		payload := c.raw
		if c.ev != nil {
			var mErr error
			payload, mErr = c.ev.MarshalBytes()
			if mErr != nil {
				results[c.origIdx] = Result{Err: fmt.Errorf("marshal event: %w", mErr)}
				continue
			}
		}
		deliverIndices = append(deliverIndices, c.origIdx)
		deliverPayloads = append(deliverPayloads, payload)
	}
	return deliverIndices, deliverPayloads
}

func (p *Processor) deliverBatchAndFinalize(ctx context.Context, deliverIndices []int, deliverPayloads [][]byte, results []Result) {
	if len(deliverPayloads) == 0 {
		return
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
	if !p.cfg.DedupeEnabled {
		deliverIndices := make([]int, 0, len(raws))
		deliverPayloads := make([][]byte, 0, len(raws))
		for i, raw := range raws {
			cand, res, ready := p.prepareLocalRaw(raw)
			if !ready {
				results[i] = res
				continue
			}
			payload := cand.raw
			if cand.ev != nil {
				var mErr error
				payload, mErr = cand.ev.MarshalBytes()
				if mErr != nil {
					results[i] = Result{Err: fmt.Errorf("marshal event: %w", mErr)}
					continue
				}
			}
			deliverIndices = append(deliverIndices, i)
			deliverPayloads = append(deliverPayloads, payload)
		}
		p.deliverBatchAndFinalize(ctx, deliverIndices, deliverPayloads, results)
		return results
	}

	candidates := make([]batchCandidate, 0, len(raws))
	for i, raw := range raws {
		cand, res, ready := p.prepareLocalRaw(raw)
		if !ready {
			results[i] = res
			continue
		}
		cand.origIdx = i
		candidates = append(candidates, cand)
	}
	if len(candidates) == 0 {
		return results
	}

	deliverIndices, deliverPayloads := p.resolveBatchCandidates(ctx, candidates, results)
	p.deliverBatchAndFinalize(ctx, deliverIndices, deliverPayloads, results)
	return results
}

// ProcessParsedBatch validates, redacts, and deduplicates each pre-decoded
// event in events, then delivers all remaining valid events in parallel using
// BatchSink.WriteBatch when supported (falling back to per-event WriteEvent
// otherwise). Returned results match events by index.
func (p *Processor) ProcessParsedBatch(ctx context.Context, events []*ParsedEvent) []Result {
	if len(events) == 0 {
		return nil
	}

	results := make([]Result, len(events))
	if !p.cfg.DedupeEnabled {
		deliverIndices := make([]int, 0, len(events))
		deliverPayloads := make([][]byte, 0, len(events))
		for i, ev := range events {
			cand, res, ready := p.prepareLocalParsed(ev)
			if !ready {
				results[i] = res
				continue
			}
			payload, mErr := cand.ev.MarshalBytes()
			if mErr != nil {
				results[i] = Result{Err: fmt.Errorf("marshal event: %w", mErr)}
				continue
			}
			deliverIndices = append(deliverIndices, i)
			deliverPayloads = append(deliverPayloads, payload)
		}
		p.deliverBatchAndFinalize(ctx, deliverIndices, deliverPayloads, results)
		return results
	}

	candidates := make([]batchCandidate, 0, len(events))
	for i, ev := range events {
		cand, res, ready := p.prepareLocalParsed(ev)
		if !ready {
			results[i] = res
			continue
		}
		cand.origIdx = i
		candidates = append(candidates, cand)
	}
	if len(candidates) == 0 {
		return results
	}

	deliverIndices, deliverPayloads := p.resolveBatchCandidates(ctx, candidates, results)
	p.deliverBatchAndFinalize(ctx, deliverIndices, deliverPayloads, results)
	return results
}

func (p *Processor) validateSchema(raw []byte) ([]byte, error) {
	if !p.getRules().schemaActive {
		return raw, nil
	}

	ev, err := ParseEventObject(raw)
	if err != nil {
		return raw, fmt.Errorf("schema validation: invalid JSON: %w", err)
	}
	if err := p.validateSchemaParsed(ev); err != nil {
		return raw, err
	}
	if ev.Dirty {
		newRaw, err := ev.MarshalBytes()
		if err != nil {
			return raw, err
		}
		return newRaw, nil
	}
	return raw, nil
}

func (p *Processor) validateSchemaParsed(ev *ParsedEvent) error {
	rules := p.getRules()
	if !rules.schemaActive {
		return nil
	}
	mode := rules.schemaMode
	if ev == nil || ev.Data == nil {
		return fmt.Errorf("schema validation: invalid JSON: %w", ErrInvalidEvent)
	}

	data := ev.Data
	sv, _ := data["schema_version"].(string)
	evVer, _ := data["event_version"].(string)

	fillSV := sv == "" && p.cfg.Schema.SchemaVersion != ""
	if fillSV {
		sv = p.cfg.Schema.SchemaVersion
	}
	fillEV := evVer == "" && p.cfg.Schema.EventVersion != ""
	if fillEV {
		evVer = p.cfg.Schema.EventVersion
	}

	if len(rules.schemaRegistry) > 0 {
		entry, found := rules.schemaRegistry[schemaRegistryKey{
			schemaVersion: sv,
			eventVersion:  evVer,
		}]

		if found {
			for _, field := range entry.RequiredFields {
				if _, ok := data[field]; !ok {
					err := fmt.Errorf("schema validation: missing required field %q", field)
					if mode == "warn" {
						if p.cfg.OnSchemaWarn != nil {
							p.cfg.OnSchemaWarn(err)
						} else {
							fmt.Fprintf(os.Stderr, "[WARN] schema validation warning: %v\n", err)
						}
					}
					if mode == "reject" || mode == "enforce" || mode == "quarantine" {
						return err
					}
				}
			}
		} else {
			err := fmt.Errorf("schema validation: unknown schema/event version combination (%s/%s)", sv, evVer)
			if mode == "reject" || mode == "enforce" || mode == "quarantine" {
				return err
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

	if fillSV {
		data["schema_version"] = sv
		ev.Dirty = true
	}
	if fillEV {
		data["event_version"] = evVer
		ev.Dirty = true
	}
	return nil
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

type deliveryState struct {
	primaryDone   bool
	secondaryDone []bool
}

func writeToSink(ctx context.Context, s collectorevent.Sink, events [][]byte) error {
	if len(events) == 0 {
		return nil
	}
	if bs, ok := s.(collectorevent.BatchSink); ok {
		return bs.WriteBatch(ctx, events)
	}
	for _, raw := range events {
		if err := s.WriteEvent(ctx, raw, nil); err != nil {
			return err
		}
	}
	return nil
}

func (p *Processor) runDeliveryAttempt(ctx context.Context, events [][]byte, state *deliveryState) DeliveryOutcome {
	outcome := DeliveryOutcome{}

	var primaryErr error
	pendingSecondaries := 0
	for i := range p.secondarySinks {
		if !state.secondaryDone[i] {
			pendingSecondaries++
		}
	}

	var secErrs []error
	if pendingSecondaries == 0 {
		if !state.primaryDone {
			primaryErr = writeToSink(ctx, p.primarySink, events)
		}
	} else {
		secErrs = make([]error, len(p.secondarySinks))
		var wg sync.WaitGroup
		for i, secondary := range p.secondarySinks {
			if state.secondaryDone[i] {
				continue
			}
			wg.Add(1)
			go func(idx int, s collectorevent.Sink) {
				defer wg.Done()
				secErrs[idx] = writeToSink(ctx, s, events)
			}(i, secondary.Sink)
		}
		if !state.primaryDone {
			primaryErr = writeToSink(ctx, p.primarySink, events)
		}
		wg.Wait()
	}

	if !state.primaryDone {
		if primaryErr != nil {
			outcome.PrimaryErr = primaryErr
			if isDiskFullErr(primaryErr) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
		} else {
			state.primaryDone = true
		}
	}

	for i, secondary := range p.secondarySinks {
		if state.secondaryDone[i] {
			outcome.SecondarySuccess++
			continue
		}
		if err := secErrs[i]; err != nil {
			outcome.SecondaryFailures = append(outcome.SecondaryFailures, SinkDeliveryFailure{Name: secondary.Name, Err: err})
			if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
			continue
		}
		state.secondaryDone[i] = true
		outcome.SecondarySuccess++
	}

	p.evaluatePolicy(&outcome)

	if p.shouldAttemptFallback(outcome) {
		outcome.FallbackAttempted = true
		if err := writeToSink(ctx, p.fallbackSink.Sink, events); err != nil {
			outcome.FallbackErr = err
			if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
		}
	}

	return outcome
}

func (p *Processor) runSingleDeliveryOnce(ctx context.Context, raw []byte) DeliveryOutcome {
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

func (p *Processor) runSingleDeliveryAttempt(ctx context.Context, raw []byte, primaryDone *bool, secondaryDone []bool) DeliveryOutcome {
	outcome := DeliveryOutcome{}

	if !*primaryDone {
		if err := p.primarySink.WriteEvent(ctx, raw, nil); err != nil {
			outcome.PrimaryErr = err
			if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
		} else {
			*primaryDone = true
		}
	}

	for i, secondary := range p.secondarySinks {
		if len(secondaryDone) > i && secondaryDone[i] {
			outcome.SecondarySuccess++
			continue
		}
		if err := secondary.Sink.WriteEvent(ctx, raw, nil); err != nil {
			outcome.SecondaryFailures = append(outcome.SecondaryFailures, SinkDeliveryFailure{Name: secondary.Name, Err: err})
			if isDiskFullErr(err) && p.cfg.OnDiskFull != nil {
				p.cfg.OnDiskFull()
			}
			continue
		}
		if len(secondaryDone) > i {
			secondaryDone[i] = true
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

func (p *Processor) sleepRetryBackoff(ctx context.Context, backoff time.Duration) error {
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
		return sleepContext(ctx, sleep)
	}
	return nil
}

func (p *Processor) deliverSingleWithRetry(ctx context.Context, raw []byte) (DeliveryOutcome, error) {
	attempts := 1
	if p.cfg.RetryEnabled {
		attempts = p.cfg.RetryMaxAttempts
		if attempts <= 0 {
			attempts = 1
		}
	}
	if attempts == 1 {
		last := p.runSingleDeliveryOnce(ctx, raw)
		if last.PolicyErr == nil {
			return last, nil
		}
		return last, last.PolicyErr
	}

	backoff := p.cfg.RetryInitialBackoff
	maxBackoff := p.cfg.RetryMaxBackoff

	primaryDone := false
	var secondaryDone []bool
	if len(p.secondarySinks) > 0 {
		secondaryDone = make([]bool, len(p.secondarySinks))
	}

	var last DeliveryOutcome
	for i := 0; i < attempts; i++ {
		last = p.runSingleDeliveryAttempt(ctx, raw, &primaryDone, secondaryDone)
		if last.PolicyErr == nil {
			return last, nil
		}
		if i == attempts-1 {
			break
		}
		if err := p.sleepRetryBackoff(ctx, backoff); err != nil {
			return last, err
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

func (p *Processor) deliverWithRetry(ctx context.Context, events [][]byte) (DeliveryOutcome, error) {
	attempts := 1
	if p.cfg.RetryEnabled {
		attempts = p.cfg.RetryMaxAttempts
		if attempts <= 0 {
			attempts = 1
		}
	}
	backoff := p.cfg.RetryInitialBackoff
	maxBackoff := p.cfg.RetryMaxBackoff

	state := deliveryState{
		secondaryDone: make([]bool, len(p.secondarySinks)),
	}

	var last DeliveryOutcome
	for i := 0; i < attempts; i++ {
		last = p.runDeliveryAttempt(ctx, events, &state)
		if last.PolicyErr == nil {
			return last, nil
		}
		if i == attempts-1 {
			break
		}
		if err := p.sleepRetryBackoff(ctx, backoff); err != nil {
			return last, err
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

func (p *Processor) runBatchDeliveryAttempt(
	ctx context.Context,
	allPayloads [][]byte,
	active []int,
	firstAttempt bool,
	primaryDone []bool,
	secondaryDone [][]bool,
) []DeliveryOutcome {
	n := len(active)
	totalSinks := 1 + len(p.secondarySinks)

	sinkErrs := make([][]error, totalSinks)
	if firstAttempt {
		if totalSinks == 1 {
			sinkErrs[0] = p.writeSinkBatch(ctx, p.primarySink, allPayloads)
		} else if totalSinks <= maxParallelSinkFanout {
			var wg sync.WaitGroup
			wg.Add(len(p.secondarySinks))
			for idx, secondary := range p.secondarySinks {
				slot := idx + 1
				secSink := secondary.Sink
				go func() {
					defer wg.Done()
					sinkErrs[slot] = p.writeSinkBatch(ctx, secSink, allPayloads)
				}()
			}
			sinkErrs[0] = p.writeSinkBatch(ctx, p.primarySink, allPayloads)
			wg.Wait()
		} else {
			sem := make(chan struct{}, maxParallelSinkFanout)
			var wg sync.WaitGroup
			wg.Add(totalSinks)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				sinkErrs[0] = p.writeSinkBatch(ctx, p.primarySink, allPayloads)
			}()
			for idx, secondary := range p.secondarySinks {
				slot := idx + 1
				secSink := secondary.Sink
				sem <- struct{}{}
				go func() {
					defer wg.Done()
					defer func() { <-sem }()
					sinkErrs[slot] = p.writeSinkBatch(ctx, secSink, allPayloads)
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

		if primaryDone != nil {
			errs := sinkErrs[0]
			for ai, origIdx := range active {
				if errs == nil || errs[ai] == nil {
					primaryDone[origIdx] = true
				}
			}
		}
		if secondaryDone != nil {
			for idx := range p.secondarySinks {
				errs := sinkErrs[idx+1]
				for ai, origIdx := range active {
					if errs == nil || errs[ai] == nil {
						secondaryDone[idx][origIdx] = true
					}
				}
			}
		}
	} else {
		type sinkJob struct {
			slot      int
			sink      collectorevent.Sink
			payloads  [][]byte
			activePos []int
		}

		jobs := make([]sinkJob, 0, totalSinks)
		var pPayloads [][]byte
		var pPos []int
		for ai, origIdx := range active {
			if primaryDone == nil || !primaryDone[origIdx] {
				pPayloads = append(pPayloads, allPayloads[origIdx])
				pPos = append(pPos, ai)
			}
		}
		if len(pPayloads) > 0 {
			jobs = append(jobs, sinkJob{
				slot:      0,
				sink:      p.primarySink,
				payloads:  pPayloads,
				activePos: pPos,
			})
		}
		for idx, secondary := range p.secondarySinks {
			var sPayloads [][]byte
			var sPos []int
			for ai, origIdx := range active {
				if secondaryDone == nil || !secondaryDone[idx][origIdx] {
					sPayloads = append(sPayloads, allPayloads[origIdx])
					sPos = append(sPos, ai)
				}
			}
			if len(sPayloads) > 0 {
				jobs = append(jobs, sinkJob{
					slot:      idx + 1,
					sink:      secondary.Sink,
					payloads:  sPayloads,
					activePos: sPos,
				})
			}
		}

		jobErrs := make([][]error, len(jobs))
		if len(jobs) == 1 {
			jobErrs[0] = p.writeSinkBatch(ctx, jobs[0].sink, jobs[0].payloads)
		} else if len(jobs) > 1 {
			limit := len(jobs)
			if limit > maxParallelSinkFanout {
				limit = maxParallelSinkFanout
			}
			sem := make(chan struct{}, limit)
			var wg sync.WaitGroup
			wg.Add(len(jobs))
			for ji := range jobs {
				j := ji
				sem <- struct{}{}
				go func() {
					defer wg.Done()
					defer func() { <-sem }()
					jobErrs[j] = p.writeSinkBatch(ctx, jobs[j].sink, jobs[j].payloads)
				}()
			}
			wg.Wait()
		}

		// Trigger OnDiskFull synchronously after fanout completes to avoid
		// concurrent callback races.
		if p.cfg.OnDiskFull != nil {
			for _, errs := range jobErrs {
				for _, err := range errs {
					if isDiskFullErr(err) {
						p.cfg.OnDiskFull()
						break
					}
				}
			}
		}

		// Map per-job errors back to [slot][activeIndex] and mark succeeded sinks done.
		for ji, job := range jobs {
			errs := jobErrs[ji]
			var mapped []error
			for subIdx, ai := range job.activePos {
				var err error
				if errs != nil {
					err = errs[subIdx]
				}
				if err != nil {
					if mapped == nil {
						mapped = make([]error, n)
					}
					mapped[ai] = err
				} else if job.slot == 0 && primaryDone != nil {
					primaryDone[active[ai]] = true
				} else if job.slot > 0 && secondaryDone != nil {
					secondaryDone[job.slot-1][active[ai]] = true
				}
			}
			sinkErrs[job.slot] = mapped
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
			fbPayloads = append(fbPayloads, allPayloads[active[i]])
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

	n := len(payloads)
	outcomes := make([]DeliveryOutcome, n)
	errs := make([]error, n)
	active := make([]int, n)
	for i := range active {
		active[i] = i
	}

	var primaryDone []bool
	var secondaryDone [][]bool
	if attempts > 1 {
		primaryDone = make([]bool, n)
		if len(p.secondarySinks) > 0 {
			secondaryDone = make([][]bool, len(p.secondarySinks))
			for idx := range p.secondarySinks {
				secondaryDone[idx] = make([]bool, n)
			}
		}
	}

	for attempt := 0; attempt < attempts; attempt++ {
		attemptOutcomes := p.runBatchDeliveryAttempt(ctx, payloads, active, attempt == 0, primaryDone, secondaryDone)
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

		if sleepErr := p.sleepRetryBackoff(ctx, backoff); sleepErr != nil {
			for _, origIdx := range active {
				errs[origIdx] = sleepErr
			}
			return outcomes, errs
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

// redactPII applies privacy redaction to a JSON event. Unchanged events skip
// deep-copying and json.Marshal and return raw directly.
func (p *Processor) redactPII(raw []byte) ([]byte, error) {
	rules := &p.getRules().privacy
	if !rules.active {
		return raw, nil
	}

	var data map[string]interface{}
	if err := json.Unmarshal(raw, &data); err != nil {
		return raw, err
	}

	if !rules.hasRules || !p.redactMapInPlaceWithRules(data, "", rules) {
		return raw, nil
	}
	result, err := json.Marshal(data)
	if err != nil {
		return raw, err
	}

	return result, nil
}

// redactMapInPlace recursively redacts sensitive fields in data without
// allocating copies of untouched maps or slices, returning true if any field
// was modified.
func (p *Processor) redactMapInPlace(data map[string]any, prefix string) bool {
	rules := &p.getRules().privacy
	if !rules.hasRules {
		return false
	}
	return p.redactMapInPlaceWithRules(data, prefix, rules)
}

func (p *Processor) redactMapInPlaceWithRules(data map[string]any, prefix string, rules *compiledPrivacyRules) bool {
	allowlistMode := rules.allowlistMode
	var ruleSet *compiledPrivacyRuleSet
	if allowlistMode {
		ruleSet = &rules.allowlist
	} else {
		ruleSet = &rules.blocklist
	}
	var parentPaths map[string]struct{}
	if prefix != "" && len(ruleSet.exactPathsByParent) > 0 {
		parentPaths = ruleSet.exactPathsByParent[strings.ToLower(prefix)]
	}

	modified := false
	// In allowlist mode a container's own key cannot decide whether it is
	// sensitive: its sensitivity is determined by its descendants. Redacting a
	// map/array wholesale on the strength of its own key would silently destroy
	// allowlisted nested paths (e.g. allowlist ["user.email"] with a "user"
	// object). Recurse into containers instead and evaluate only leaf fields
	// against the allowlist.
	for key, value := range data {
		nested, isMap := value.(map[string]interface{})
		arr, isArray := value.([]interface{})
		isContainer := isMap || isArray

		// Containers are never redacted based on their own key in allowlist
		// mode; short-circuit before rule matching and traverse descendants.
		redact := false
		if !allowlistMode || !isContainer {
			matched := ruleSet.matchesWithParent(prefix, key, parentPaths)
			if allowlistMode {
				redact = !matched
			} else {
				redact = matched
			}
		}

		if redact {
			data[key] = "[REDACTED]"
			modified = true
			if p.cfg.LogFunc != nil {
				fieldPath := key
				if prefix != "" {
					fieldPath = prefix + "." + key
				}
				p.cfg.LogFunc("info", "pii_redacted", map[string]any{"field": fieldPath})
			}
		} else if isMap {
			childPrefix := key
			if prefix != "" {
				childPrefix = prefix + "." + key
			}
			if p.redactMapInPlaceWithRules(nested, childPrefix, rules) {
				modified = true
			}
		} else if isArray {
			childPrefix := key
			if prefix != "" {
				childPrefix = prefix + "." + key
			}
			if p.redactArrayInPlaceWithRules(arr, childPrefix, rules) {
				modified = true
			}
		}
	}

	return modified
}

// redactArrayInPlace recursively redacts sensitive fields in an array in place.
func (p *Processor) redactArrayInPlace(arr []any, prefix string) bool {
	rules := &p.getRules().privacy
	if !rules.hasRules {
		return false
	}
	return p.redactArrayInPlaceWithRules(arr, prefix, rules)
}

func (p *Processor) redactArrayInPlaceWithRules(arr []any, prefix string, rules *compiledPrivacyRules) bool {
	modified := false
	for _, item := range arr {
		if nested, ok := item.(map[string]any); ok {
			if p.redactMapInPlaceWithRules(nested, prefix, rules) {
				modified = true
			}
		} else if nestedArr, ok := item.([]any); ok {
			if p.redactArrayInPlaceWithRules(nestedArr, prefix, rules) {
				modified = true
			}
		}
	}
	return modified
}

// shouldRedactField determines if a field should be redacted
func (p *Processor) shouldRedactField(fieldPath, key string) bool {
	rules := &p.getRules().privacy
	if !rules.hasRules {
		return false
	}
	return rules.shouldRedact(fieldPath, key)
}

// matchesPattern checks if a field matches a redaction pattern
func (p *Processor) matchesPattern(fieldPath, keyLower, pattern string) bool {
	patternLower := strings.ToLower(pattern)

	// Exact match on key
	if keyLower == patternLower {
		return true
	}

	// Match on full path
	if fieldPath == pattern || strings.EqualFold(fieldPath, pattern) {
		return true
	}

	// Match last segment of path (e.g., "email" matches "user.email")
	if idx := strings.LastIndexByte(fieldPath, '.'); idx >= 0 && strings.EqualFold(fieldPath[idx+1:], pattern) {
		return true
	}

	// Wildcard match (e.g., "user.*" matches "user.email")
	if strings.Contains(patternLower, "*") {
		if re, ok := compileWildcardPattern(patternLower); ok && re.MatchString(fieldPath) {
			return true
		}
	}

	return false
}
