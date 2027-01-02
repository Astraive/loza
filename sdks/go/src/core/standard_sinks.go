package core

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

func cloneHeaders(headers map[string]string) map[string]string {
	cloned := make(map[string]string, len(headers))
	for key, value := range headers {
		cloned[key] = value
	}
	return cloned
}

func hasNonEmptyHeader(headers map[string]string, name string) bool {
	for key, value := range headers {
		if strings.EqualFold(key, name) && value != "" {
			return true
		}
	}
	return false
}

// bearerCredential returns a Bearer or Basic credential supplied through an
// Authorization header, or an empty string when no such credential is present.
// Sink callers may pass credentials via Headers rather than dedicated fields,
// so they must be surfaced to validateCollectorCredentials to enforce TLS.
func bearerCredential(headers map[string]string) string {
	for key, value := range headers {
		if !strings.EqualFold(key, "Authorization") {
			continue
		}
		trimmed := strings.TrimSpace(value)
		for _, prefix := range []string{"Bearer ", "Basic "} {
			if len(trimmed) >= len(prefix) && strings.EqualFold(trimmed[:len(prefix)], prefix) {
				if token := strings.TrimSpace(trimmed[len(prefix):]); token != "" {
					return token
				}
			}
		}
	}
	return ""
}

// ── stdout / stderr sinks ─────────────────────────────────────────────────────

type writerSink struct {
	name string
	mu   sync.Mutex
	w    io.Writer
	bw   *bufio.Writer
}

func newWriterSink(name string, w io.Writer) *writerSink {
	return &writerSink{
		name: name,
		w:    w,
		bw:   bufio.NewWriterSize(w, 32*1024),
	}
}

func (s *writerSink) Name() string { return s.name }

func (s *writerSink) WriteEvent(_ context.Context, encoded []byte, _ *Event) error {
	s.mu.Lock()
	_, err := s.bw.Write(encoded)
	s.mu.Unlock()
	return err
}

func (s *writerSink) Flush(_ context.Context) error {
	s.mu.Lock()
	err := s.bw.Flush()
	s.mu.Unlock()
	return err
}

func (s *writerSink) Close(ctx context.Context) error { return s.Flush(ctx) }

// StdoutSink returns a Sink that writes NDJSON to os.Stdout.
func StdoutSink() Sink { return newWriterSink("stdout", os.Stdout) }

// StderrSink returns a Sink that writes NDJSON to os.Stderr.
func StderrSink() Sink { return newWriterSink("stderr", os.Stderr) }

// ── file sink ─────────────────────────────────────────────────────────────────

type fileSink struct {
	writerSink
	f *os.File
}

// FileSink returns a Sink that appends NDJSON to the file at path.
func FileSink(path string) (Sink, error) {
	// #nosec G304
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("loza: open file sink %q: %w", path, err)
	}
	s := &fileSink{f: f}
	s.writerSink = *newWriterSink("file:"+path, f)
	return s, nil
}

func (s *fileSink) Close(ctx context.Context) error {
	if err := s.Flush(ctx); err != nil {
		return err
	}
	return s.f.Close()
}

// ── rotating file sink ────────────────────────────────────────────────────────

// RotatingFileConfig configures the rotating file sink.
type RotatingFileConfig struct {
	Path     string
	MaxBytes int64
	MaxAge   time.Duration
}

type rotatingFileSink struct {
	mu      sync.Mutex
	cfg     RotatingFileConfig
	f       *os.File
	written int64
	opened  time.Time
}

// RotatingFileSink returns a Sink that rotates log files.
func RotatingFileSink(cfg RotatingFileConfig) (Sink, error) {
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 100 * 1024 * 1024
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = 24 * time.Hour
	}
	s := &rotatingFileSink{cfg: cfg}
	if err := s.open(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *rotatingFileSink) open() error {
	// #nosec G304
	f, err := os.OpenFile(s.cfg.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("loza: open rotating file %q: %w", s.cfg.Path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("loza: stat rotating file %q: %w", s.cfg.Path, err)
	}
	s.f = f
	s.opened = time.Now()
	s.written = info.Size()
	return nil
}

func (s *rotatingFileSink) Name() string { return "rotatingfile:" + s.cfg.Path }

func (s *rotatingFileSink) WriteEvent(_ context.Context, encoded []byte, _ *Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.written >= s.cfg.MaxBytes || time.Since(s.opened) >= s.cfg.MaxAge {
		if err := s.rotate(); err != nil {
			return err
		}
	}
	n, err := s.f.Write(encoded)
	s.written += int64(n)
	return err
}

// uniqueRotatedPath returns a rotation destination that does not exist yet.
// Timestamped names have one-second resolution, so two rotations within the
// same second would otherwise resolve to the same path and os.Rename would
// overwrite the earlier rotated file. A numeric suffix keeps each rotation
// distinct.
func uniqueRotatedPath(path string, now time.Time) string {
	base := path + "." + now.Format("20060102-150405")
	candidate := base
	for n := 1; ; n++ {
		if _, err := os.Lstat(candidate); err != nil {
			if os.IsNotExist(err) {
				return candidate
			}
		}
		candidate = fmt.Sprintf("%s.%d", base, n)
	}
}

func (s *rotatingFileSink) rotate() error {
	if s.f == nil {
		return fmt.Errorf("loza: rotating file sink %q not open", s.cfg.Path)
	}
	if err := s.f.Close(); err != nil {
		return fmt.Errorf("loza: close rotating file %q: %w", s.cfg.Path, err)
	}
	rotated := uniqueRotatedPath(s.cfg.Path, time.Now())
	if err := os.Rename(s.cfg.Path, rotated); err != nil {
		reopenErr := s.open()
		if reopenErr != nil {
			return errors.Join(
				fmt.Errorf("loza: rotate %q to %q: %w", s.cfg.Path, rotated, err),
				fmt.Errorf("loza: reopen %q after failed rotate: %w", s.cfg.Path, reopenErr),
			)
		}
		return fmt.Errorf("loza: rotate %q to %q: %w", s.cfg.Path, rotated, err)
	}
	if err := s.open(); err != nil {
		return fmt.Errorf("loza: reopen %q after rotate: %w", s.cfg.Path, err)
	}
	return nil
}

func (s *rotatingFileSink) Flush(_ context.Context) error {
	s.mu.Lock()
	err := s.f.Sync()
	s.mu.Unlock()
	return err
}

func (s *rotatingFileSink) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}

// ── memory sink ───────────────────────────────────────────────────────────────

type MemorySinkStore struct {
	mu     sync.Mutex
	events []*Event
	raw    [][]byte
}

func (m *MemorySinkStore) Events() []*Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*Event, len(m.events))
	copy(out, m.events)
	return out
}

func (m *MemorySinkStore) Raw() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.raw))
	copy(out, m.raw)
	return out
}

func (m *MemorySinkStore) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.events)
}

func (m *MemorySinkStore) Clear() {
	m.mu.Lock()
	m.events = m.events[:0]
	m.raw = m.raw[:0]
	m.mu.Unlock()
}

type memorySink struct{ store *MemorySinkStore }

func (s *memorySink) Name() string { return "memory" }

func (s *memorySink) WriteEvent(_ context.Context, encoded []byte, ev *Event) error {
	cp := make([]byte, len(encoded))
	copy(cp, encoded)
	s.store.mu.Lock()
	s.store.events = append(s.store.events, ev)
	s.store.raw = append(s.store.raw, cp)
	s.store.mu.Unlock()
	return nil
}

func (s *memorySink) Flush(_ context.Context) error { return nil }
func (s *memorySink) Close(_ context.Context) error { return nil }

func MemorySink() (Sink, *MemorySinkStore) {
	store := &MemorySinkStore{}
	return &memorySink{store: store}, store
}

// ── noop sink ─────────────────────────────────────────────────────────────────

type noopSink struct{}

func (noopSink) Name() string                                           { return "noop" }
func (noopSink) WriteEvent(_ context.Context, _ []byte, _ *Event) error { return nil }
func (noopSink) Flush(_ context.Context) error                          { return nil }
func (noopSink) Close(_ context.Context) error                          { return nil }

func NoopSink() Sink { return noopSink{} }

// CollectorSinkConfig configures the lightweight HTTP batch collector sink.
type CollectorSinkConfig struct {
	Endpoint          string
	Headers           map[string]string
	BasicUsername     string
	BasicPassword     string
	Insecure          bool
	Client            *http.Client
	Transport         *HTTPTransport
	Metrics           MetricsRecorder
	MaxRetries        int
	MaxBackoff        time.Duration
	Timeout           time.Duration
	ConnectionTimeout time.Duration
	SDKName           string
	SDKVersion        string
	Service           string
	EnableCompression bool
}

type collectorSink struct {
	cfg CollectorSinkConfig
}

func CollectorSink(cfg CollectorSinkConfig) (Sink, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, fmt.Errorf("loza: collector endpoint is required")
	}
	if err := validateCollectorCredentials(
		cfg.Endpoint,
		bearerCredential(cfg.Headers),
		cfg.BasicUsername,
		cfg.BasicPassword,
	); err != nil {
		return nil, err
	}
	cfg.Endpoint = safeCollectorEndpoint(cfg.Endpoint)
	if cfg.BasicUsername != "" {
		if cfg.Headers == nil {
			cfg.Headers = make(map[string]string)
		} else {
			cfg.Headers = cloneHeaders(cfg.Headers)
		}
		if !hasNonEmptyHeader(cfg.Headers, "Authorization") {
			cfg.Headers["Authorization"] = basicAuthorization(cfg.BasicUsername, cfg.BasicPassword)
		}
	}
	if cfg.Transport == nil {
		cfg.Transport = NewHTTPTransport(HTTPTransportConfig{
			MaxRetries:        cfg.MaxRetries,
			MaxBackoff:        cfg.MaxBackoff,
			Timeout:           cfg.Timeout,
			ConnectionTimeout: cfg.ConnectionTimeout,
			Client:            cfg.Client,
			Metrics:           cfg.Metrics,
		})
	}
	if cfg.Client == nil {
		cfg.Client = cfg.Transport.Client()
	}
	if cfg.SDKName == "" {
		cfg.SDKName = "loza-go"
	}
	if cfg.SDKVersion == "" {
		cfg.SDKVersion = SDKVersion()
	}
	return &collectorSink{cfg: cfg}, nil
}

// LegacyHTTPBatchSink is a convenience wrapper that creates a CollectorSink.
// Deprecated: Use HTTPBatchSink with HTTPBatchSinkConfig for real batching.
func LegacyHTTPBatchSink(endpoint string) (Sink, error) {
	return CollectorSink(CollectorSinkConfig{Endpoint: endpoint})
}

func (s *collectorSink) Name() string { return "collector" }

func (s *collectorSink) WriteEvent(ctx context.Context, encoded []byte, ev *Event) error {
	if ctx == nil {
		ctx = context.Background()
	}
	body := encoded
	contentType := "application/x-ndjson"
	if envelope, ok := s.envelope(encoded, ev); ok {
		body = envelope
		contentType = "application/json"
	}
	if contentType == "application/json" {
		if err := ValidateIngestEnvelopeBytes(body, false); err != nil {
			return err
		}
	}
	if s.cfg.EnableCompression {
		compressed, err := gzipBody(body)
		if err != nil {
			return err
		}
		body = compressed
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	if s.cfg.EnableCompression {
		req.Header.Set("Content-Encoding", "gzip")
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	if s.cfg.Transport != nil {
		var transportResp *HTTPResponse
		transportResp, err = s.cfg.Transport.Do(ctx, req)
		if err != nil {
			return err
		}
		if transportResp.StatusCode >= 300 {
			return fmt.Errorf("loza: collector returned status %d: %s", transportResp.StatusCode, truncateErrorBody(string(transportResp.Body)))
		}
		if err := collectorAcknowledgementError(transportResp.Body, "loza"); err != nil {
			return err
		}
		return nil
	}
	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// Drain response body to allow HTTP keep-alive reuse
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()
	raw, readErr := readSinkResponse(resp.Body)
	if readErr != nil {
		return readErr
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("loza: collector returned status %d: %s", resp.StatusCode, truncateErrorBody(string(raw)))
	}
	if err := collectorAcknowledgementError(raw, "loza"); err != nil {
		return err
	}
	return nil
}

func collectorAcknowledgementError(raw []byte, prefix string) error {
	failed, message, err := collectorResponseFailure(raw)
	if err != nil {
		return fmt.Errorf("%s: malformed collector acknowledgement: %w", prefix, err)
	}
	if failed {
		return fmt.Errorf("%s: collector reported %s", prefix, message)
	}
	return nil
}

func (s *collectorSink) envelope(encoded []byte, ev *Event) ([]byte, bool) {
	var raw json.RawMessage
	if err := json.Unmarshal(bytes.TrimSpace(encoded), &raw); err != nil {
		return nil, false
	}
	service := strings.TrimSpace(s.cfg.Service)
	if service == "" && ev != nil {
		service = strings.TrimSpace(ev.Service)
	}
	if service == "" {
		service = "unknown"
	}
	envelope := map[string]any{
		"api_version": LOZA_INGEST_API_VERSION,
		"source": map[string]any{
			"sdk":     s.cfg.SDKName,
			"version": s.cfg.SDKVersion,
			"service": service,
		},
		"events": []json.RawMessage{raw},
	}
	out, err := json.Marshal(envelope)
	return out, err == nil
}

func collectorResponseFailure(raw []byte) (bool, string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false, "", nil
	}
	if trimmed[0] != '{' {
		return false, "", errors.New("response must be a JSON object")
	}
	resp, err := speccontract.ParseCollectorResponse(trimmed)
	if err != nil {
		return false, "", err
	}

	var details struct {
		Quarantined json.RawMessage `json:"quarantined"`
		Errors      []struct {
			Index json.RawMessage `json:"index"`
		} `json:"errors"`
		Acks []struct {
			Index json.RawMessage `json:"index"`
		} `json:"acks"`
	}
	if err := json.Unmarshal(trimmed, &details); err != nil {
		return false, "", err
	}
	quarantined, err := collectorResponseCount(details.Quarantined, "quarantined")
	if err != nil {
		return false, "", err
	}
	errorIndexes := make([]*int, len(details.Errors))
	for i, item := range details.Errors {
		errorIndexes[i], err = collectorResponseIndex(item.Index, fmt.Sprintf("errors[%d].index", i))
		if err != nil {
			return false, "", err
		}
	}
	ackIndexes := make([]*int, len(details.Acks))
	for i, ack := range details.Acks {
		ackIndexes[i], err = collectorResponseIndex(ack.Index, fmt.Sprintf("acks[%d].index", i))
		if err != nil {
			return false, "", err
		}
	}

	if retryable, message := resp.RetryableError(); retryable {
		return true, "retryable error: " + message, nil
	}
	permanentFailure, message := resp.PermanentFailure()
	matched := make([]bool, len(resp.Errors))
	if quarantined > 0 && resp.Rejected == 0 && resp.Invalid == 0 {
		eventIndexes := make(map[string]map[int]struct{})
		addEventIndex := func(eventID string, index *int) {
			if eventID == "" || index == nil {
				return
			}
			if eventIndexes[eventID] == nil {
				eventIndexes[eventID] = make(map[int]struct{})
			}
			eventIndexes[eventID][*index] = struct{}{}
		}
		for i, ack := range resp.Acks {
			addEventIndex(ack.EventID, ackIndexes[i])
		}
		for i, item := range resp.Errors {
			addEventIndex(item.EventID, errorIndexes[i])
		}
		quarantineKeys := make([]string, len(resp.Acks))
		quarantineKeyIDs := make(map[string]string)
		conflictingKeys := make(map[string]bool)
		ambiguousQuarantineEvents := false
		for i, ack := range resp.Acks {
			if ack.Status != "quarantined" || ack.Retryable {
				continue
			}
			index := ackIndexes[i]
			key := ""
			switch {
			case index != nil:
				key = fmt.Sprintf("index:%d", *index)
			case ack.EventID != "":
				switch indexes := eventIndexes[ack.EventID]; len(indexes) {
				case 0:
					key = "event:" + ack.EventID
				case 1:
					for eventIndex := range indexes {
						key = fmt.Sprintf("index:%d", eventIndex)
					}
				default:
					ambiguousQuarantineEvents = true
					key = fmt.Sprintf("ambiguous-event:%d", i)
				}
			default:
				key = fmt.Sprintf("position:%d", i)
			}
			quarantineKeys[i] = key
			if previousID := quarantineKeyIDs[key]; previousID != "" && ack.EventID != "" && previousID != ack.EventID {
				conflictingKeys[key] = true
			} else if ack.EventID != "" {
				quarantineKeyIDs[key] = ack.EventID
			}
		}
		distinctQuarantineEvents := make(map[string]struct{})
		for _, key := range quarantineKeys {
			if key != "" {
				distinctQuarantineEvents[key] = struct{}{}
			}
		}
		if !ambiguousQuarantineEvents && len(distinctQuarantineEvents) == quarantined {
			for i, ack := range resp.Acks {
				key := quarantineKeys[i]
				if key == "" || conflictingKeys[key] {
					continue
				}
				for j, item := range resp.Errors {
					if item.Retryable {
						continue
					}
					errorIndex := errorIndexes[j]
					ackIndex := ackIndexes[i]
					identifiersAgree := item.EventID == "" || ack.EventID == "" || item.EventID == ack.EventID
					sameIndex := errorIndex != nil && ackIndex != nil && *errorIndex == *ackIndex
					sameEventID := item.EventID != "" && item.EventID == ack.EventID &&
						len(eventIndexes[item.EventID]) <= 1 &&
						(errorIndex == nil || ackIndex == nil || *errorIndex == *ackIndex)
					if identifiersAgree && (sameIndex || sameEventID) {
						matched[j] = true
					}
				}
			}
		}
	}

	allErrorsQuarantined := len(resp.Errors) > 0
	for i, item := range resp.Errors {
		if item.Retryable {
			allErrorsQuarantined = false
			continue
		}
		if matched[i] {
			continue
		}
		errorMessage := firstNonEmpty(item.Message, item.Code)
		if strings.TrimSpace(errorMessage) == "" || errorMessage == "schema_invalid" {
			if permanentFailure {
				errorMessage = message
			}
		}
		if errorMessage == "" {
			errorMessage = "permanent collector error"
		}
		return true, "batch failure: " + errorMessage, nil
	}
	for _, ack := range resp.Acks {
		if !ack.Retryable && (ack.Status == "invalid" || ack.Status == "rejected") {
			ackMessage := firstNonEmpty(ack.Message, ack.Reason, ack.Status, message)
			return true, "batch failure: " + ackMessage, nil
		}
	}
	if (allErrorsQuarantined && resp.Status != "rejected" && resp.Status != "invalid") || !permanentFailure {
		return false, "", nil
	}
	if strings.TrimSpace(message) == "" || message == "schema_invalid" {
		for _, ack := range resp.Acks {
			if (ack.Status == "invalid" || ack.Status == "rejected") && strings.TrimSpace(ack.Message) != "" {
				return true, "batch failure: " + ack.Message, nil
			}
		}
	}
	return true, "batch failure: " + message, nil
}

func collectorResponseCount(raw json.RawMessage, field string) (int, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return 0, fmt.Errorf("%s must be a non-negative integer", field)
	}
	var count int
	if err := json.Unmarshal(trimmed, &count); err != nil {
		return 0, fmt.Errorf("%s must be a non-negative integer: %w", field, err)
	}
	if count < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", field)
	}
	return count, nil
}

func collectorResponseIndex(raw json.RawMessage, field string) (*int, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return nil, fmt.Errorf("%s must be a non-negative integer", field)
	}
	var index int
	if err := json.Unmarshal(trimmed, &index); err != nil {
		return nil, fmt.Errorf("%s must be a non-negative integer: %w", field, err)
	}
	if index < 0 {
		return nil, fmt.Errorf("%s must be a non-negative integer", field)
	}
	return &index, nil
}

func (s *collectorSink) Flush(context.Context) error { return nil }
func (s *collectorSink) Close(context.Context) error { return nil }

// truncateErrorBody limits error messages to prevent credential leaks in logs
func truncateErrorBody(body string) string {
	if len(body) > 512 {
		return body[:512] + "... (truncated)"
	}
	return strings.TrimSpace(body)
}

func readSinkResponse(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxCollectorClientResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxCollectorClientResponseBytes {
		return raw[:maxCollectorClientResponseBytes], fmt.Errorf("response exceeds %d bytes", maxCollectorClientResponseBytes)
	}
	return raw, nil
}

func gzipBody(body []byte) ([]byte, error) {
	var buf bytes.Buffer
	writer := gzip.NewWriter(&buf)
	if _, err := writer.Write(body); err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		// Return the (possibly incomplete) compressed data along with the error
		// so callers can decide whether to use it or fall back to uncompressed.
		return buf.Bytes(), err
	}
	return buf.Bytes(), nil
}

// ── HTTPBatchSink ────────────────────────────────────────────────────────────

// HTTPBatchSinkConfig configures the HTTP batch sink.
type HTTPBatchSinkConfig struct {
	Endpoint      string
	Method        string
	Headers       map[string]string
	BasicUsername string
	BasicPassword string
	Insecure      bool
	BatchSize     int
	FlushInterval time.Duration
	// MaxBufferSize caps the number of retained events. Default: 8192.
	MaxBufferSize int
	// OverflowPolicy controls behavior when the buffer is full.
	// Supported values: "drop-oldest" (default), "drop-newest", "block", "error".
	OverflowPolicy string
	// BlockTimeout controls how long the "block" overflow policy waits for
	// buffer capacity before shedding the event. Default: 1000ms.
	BlockTimeout time.Duration
	// Gzip enables gzip compression. Compression is enabled by default unless
	// DisableCompression is true or EnableCompression is explicitly false.
	Gzip               bool
	EnableCompression  *bool
	DisableCompression bool
	// NDJSON switches wire format from the canonical JSON ingest envelope to
	// newline-delimited JSON (application/x-ndjson). Default: false.
	NDJSON         bool
	SDKName        string
	SDKVersion     string
	Service        string
	MaxRetries     int
	DisableRetries bool
	BaseDelay      time.Duration
	MaxBackoff     time.Duration
	Timeout        time.Duration
	Client         *http.Client
	// Transport, when set, is used for delivery and supplies retry/backoff
	// behavior in addition to the timeout/connection settings on Client.
	// When nil, a default HTTPTransport is constructed automatically.
	Transport *HTTPTransport
	OnError   func(error)
	// OnDrop is notified once for every event discarded by the overflow policy.
	OnDrop func(reason string)
}

type httpBatchSink struct {
	cfg          HTTPBatchSinkConfig
	mu           sync.Mutex
	spaceCond    *sync.Cond
	flushMu      sync.Mutex
	buf          [][]byte
	droppedCount int64 // guarded by mu
	closed       bool  // guarded by mu
	timer        *time.Ticker
	stop         chan struct{}
	closeOnce    sync.Once
}

func HTTPBatchSink(cfg HTTPBatchSinkConfig) (Sink, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, fmt.Errorf("loza: httpbatch endpoint is required")
	}
	if err := validateCollectorCredentials(
		cfg.Endpoint,
		bearerCredential(cfg.Headers),
		cfg.BasicUsername,
		cfg.BasicPassword,
	); err != nil {
		return nil, err
	}
	cfg.Endpoint = safeCollectorEndpoint(cfg.Endpoint)
	if strings.TrimSpace(cfg.Method) == "" {
		cfg.Method = http.MethodPost
	}
	if cfg.BasicUsername != "" {
		if cfg.Headers == nil {
			cfg.Headers = make(map[string]string)
		} else {
			cfg.Headers = cloneHeaders(cfg.Headers)
		}
		if !hasNonEmptyHeader(cfg.Headers, "Authorization") {
			cfg.Headers["Authorization"] = basicAuthorization(cfg.BasicUsername, cfg.BasicPassword)
		}
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = speccontract.DefaultBatchSize
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Duration(speccontract.DefaultFlushIntervalMS) * time.Millisecond
	}
	if cfg.MaxBufferSize <= 0 {
		cfg.MaxBufferSize = speccontract.DefaultMaxQueueSize
	}
	if strings.TrimSpace(cfg.OverflowPolicy) == "" {
		cfg.OverflowPolicy = "drop-oldest"
	} else if _, ok := speccontract.AllowedOverflowPolicies[cfg.OverflowPolicy]; !ok {
		return nil, fmt.Errorf("loza: invalid httpbatch overflow policy %q", cfg.OverflowPolicy)
	}
	if cfg.BlockTimeout <= 0 {
		cfg.BlockTimeout = time.Duration(speccontract.DefaultBlockTimeoutMS) * time.Millisecond
	}
	if cfg.SDKName == "" {
		cfg.SDKName = "loza-go"
	}
	if cfg.SDKVersion == "" {
		cfg.SDKVersion = SDKVersion()
	}
	if cfg.DisableCompression {
		cfg.Gzip = false
	} else if cfg.EnableCompression != nil {
		cfg.Gzip = *cfg.EnableCompression
	} else {
		cfg.Gzip = speccontract.DefaultCompression
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		if cfg.Client != nil && cfg.Client.Timeout > 0 {
			timeout = cfg.Client.Timeout
		} else {
			timeout = time.Duration(speccontract.DefaultTimeoutMS) * time.Millisecond
		}
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: timeout}
	}
	if cfg.Transport == nil {
		cfg.Transport = NewHTTPTransport(HTTPTransportConfig{
			MaxRetries:     cfg.MaxRetries,
			DisableRetries: cfg.DisableRetries,
			BaseDelay:      cfg.BaseDelay,
			MaxBackoff:     cfg.MaxBackoff,
			Timeout:        timeout,
			Client:         cfg.Client,
		})
	}
	s := &httpBatchSink{
		cfg:   cfg,
		buf:   make([][]byte, 0, cfg.BatchSize),
		timer: time.NewTicker(cfg.FlushInterval),
		stop:  make(chan struct{}),
	}
	s.spaceCond = sync.NewCond(&s.mu)
	go s.loop()
	return s, nil
}

func (s *httpBatchSink) Name() string { return "httpbatch" }

// BatchSize returns the resolved batch size for the sink.
func (s *httpBatchSink) BatchSize() int { return s.cfg.BatchSize }

// FlushInterval returns the resolved flush interval for the sink.
func (s *httpBatchSink) FlushInterval() time.Duration { return s.cfg.FlushInterval }

// MaxBufferSize returns the resolved maximum buffer capacity for the sink.
func (s *httpBatchSink) MaxBufferSize() int { return s.cfg.MaxBufferSize }

// MaxRetries returns the resolved retry count for the sink.
func (s *httpBatchSink) MaxRetries() int {
	if s.cfg.Transport != nil {
		return s.cfg.Transport.MaxRetries()
	}
	return speccontract.DefaultMaxRetries
}

// BaseDelay returns the resolved base retry delay for the sink.
func (s *httpBatchSink) BaseDelay() time.Duration {
	if s.cfg.Transport != nil {
		return s.cfg.Transport.BaseDelay()
	}
	return time.Duration(speccontract.DefaultBaseDelayMS) * time.Millisecond
}

// MaxBackoff returns the resolved maximum retry delay for the sink.
func (s *httpBatchSink) MaxBackoff() time.Duration {
	if s.cfg.Transport != nil {
		return s.cfg.Transport.MaxBackoff()
	}
	return time.Duration(speccontract.DefaultMaxDelayMS) * time.Millisecond
}

// Timeout returns the resolved HTTP client timeout for the sink.
func (s *httpBatchSink) Timeout() time.Duration {
	if s.cfg.Transport != nil {
		return s.cfg.Transport.Timeout()
	}
	if s.cfg.Client != nil {
		return s.cfg.Client.Timeout
	}
	return time.Duration(speccontract.DefaultTimeoutMS) * time.Millisecond
}

// enforceBufferLimitLocked trims buffered events to fit MaxBufferSize according
// to OverflowPolicy. The caller must hold s.mu. It returns the number dropped.
func (s *httpBatchSink) enforceBufferLimitLocked() int {
	dropped := len(s.buf) - s.cfg.MaxBufferSize
	if dropped <= 0 {
		return 0
	}
	if s.cfg.OverflowPolicy == "drop-newest" || s.cfg.OverflowPolicy == "error" {
		for i := s.cfg.MaxBufferSize; i < len(s.buf); i++ {
			s.buf[i] = nil
		}
		s.buf = s.buf[:s.cfg.MaxBufferSize]
	} else {
		for i := 0; i < dropped; i++ {
			s.buf[i] = nil // release the retained bytes for GC
		}
		s.buf = s.buf[dropped:]
	}
	s.droppedCount += int64(dropped)
	return dropped
}

func (s *httpBatchSink) notifyDrops(reason string, count int) {
	if s.cfg.OnDrop == nil {
		return
	}
	for range count {
		s.cfg.OnDrop(reason)
	}
}

func (s *httpBatchSink) notifyDropped(dropped int) {
	if dropped > 0 && s.cfg.OnError != nil {
		s.cfg.OnError(fmt.Errorf("httpbatch: buffer full, dropped %d events", dropped))
	}
}

func (s *httpBatchSink) WriteEvent(ctx context.Context, encoded []byte, _ *Event) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("httpbatch: sink is closed")
	}
	cp := make([]byte, len(encoded))
	copy(cp, encoded)

	dropped := 0
	dropReason := "buffer_overflow_drop_oldest"
	if len(s.buf) >= s.cfg.MaxBufferSize {
		switch s.cfg.OverflowPolicy {
		case "error":
			s.droppedCount++
			s.mu.Unlock()
			s.notifyDrops("buffer_overflow_error", 1)
			return errors.New("httpbatch: buffer is full")
		case "drop-newest":
			s.droppedCount++
			s.mu.Unlock()
			s.notifyDrops("buffer_overflow_drop_newest", 1)
			return nil
		case "block":
			timedOut := false
			timer := time.AfterFunc(s.cfg.BlockTimeout, func() {
				s.mu.Lock()
				timedOut = true
				s.spaceCond.Broadcast()
				s.mu.Unlock()
			})
			stopCtx := context.AfterFunc(ctx, func() {
				s.mu.Lock()
				s.spaceCond.Broadcast()
				s.mu.Unlock()
			})
			for len(s.buf) >= s.cfg.MaxBufferSize && !s.closed && !timedOut && ctx.Err() == nil {
				s.spaceCond.Wait()
			}
			timer.Stop()
			stopCtx()
			if s.closed {
				s.mu.Unlock()
				return errors.New("httpbatch: sink is closed")
			}
			if ctx.Err() != nil {
				s.mu.Unlock()
				return ctx.Err()
			}
			if len(s.buf) >= s.cfg.MaxBufferSize {
				s.droppedCount++
				s.mu.Unlock()
				s.notifyDrops("buffer_overflow_block_timeout", 1)
				return nil
			}
			s.buf = append(s.buf, cp)
		default:
			s.buf = append(s.buf, cp)
			dropped = s.enforceBufferLimitLocked()
		}
	} else {
		s.buf = append(s.buf, cp)
	}
	flush := len(s.buf) >= s.cfg.BatchSize
	s.mu.Unlock()
	s.notifyDrops(dropReason, dropped)
	if flush {
		// Propagate the caller's context so cancellation aborts the write.
		return s.Flush(ctx)
	}
	return nil
}

// Size returns the number of events currently buffered.
func (s *httpBatchSink) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.buf)
}

// DroppedCount returns the number of events dropped by the overflow policy.
func (s *httpBatchSink) DroppedCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.droppedCount
}

func (s *httpBatchSink) WriteBatch(ctx context.Context, encoded [][]byte, _ []*Event) error {
	if len(encoded) == 0 {
		return nil
	}
	// Keep older buffered events first, but cap retained events by dropping
	// from the oldest end before copying the incoming batch into the buffer.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("httpbatch: sink is closed")
	}
	dropped := len(s.buf) + len(encoded) - s.cfg.MaxBufferSize
	if dropped < 0 {
		dropped = 0
	}
	dropFromBuffer := dropped
	if dropFromBuffer > len(s.buf) {
		dropFromBuffer = len(s.buf)
	}
	for i := 0; i < dropFromBuffer; i++ {
		s.buf[i] = nil
	}
	s.buf = s.buf[dropFromBuffer:]
	encoded = encoded[dropped-dropFromBuffer:]
	for _, e := range encoded {
		cp := make([]byte, len(e))
		copy(cp, e)
		s.buf = append(s.buf, cp)
	}
	s.droppedCount += int64(dropped)
	s.mu.Unlock()
	s.notifyDrops("buffer_overflow_drop_oldest", dropped)
	return s.Flush(ctx)
}

func (s *httpBatchSink) Flush(ctx context.Context) error {
	s.flushMu.Lock()
	flushLocked := true
	defer func() {
		if flushLocked {
			s.flushMu.Unlock()
		}
	}()

	s.mu.Lock()
	if len(s.buf) == 0 {
		s.mu.Unlock()
		return nil
	}
	batch := s.buf
	s.buf = make([][]byte, 0, s.cfg.BatchSize)
	s.spaceCond.Broadcast()
	s.mu.Unlock()

	payload, contentType, err := s.encodeBatch(batch)
	if err != nil {
		return err
	}
	if err := s.send(ctx, payload, contentType); err != nil {
		s.mu.Lock()
		// Requeue the failed batch ahead of newer events, but keep the total
		// bounded so repeated collector failures cannot grow the buffer forever.
		batch = append(batch, s.buf...)
		s.buf = batch
		dropped := s.enforceBufferLimitLocked()
		s.mu.Unlock()
		flushLocked = false
		s.flushMu.Unlock()
		s.notifyDrops("buffer_overflow_drop_oldest", dropped)
		s.notifyDropped(dropped)
		return err
	}
	return nil
}

func (s *httpBatchSink) encodeBatch(batch [][]byte) ([]byte, string, error) {
	if s.cfg.NDJSON {
		var buf bytes.Buffer
		for i, item := range batch {
			if i > 0 && buf.Len() > 0 && buf.Bytes()[buf.Len()-1] != '\n' {
				buf.WriteByte('\n')
			}
			buf.Write(item)
		}
		return buf.Bytes(), "application/x-ndjson", nil
	}

	rawEvents := make([]json.RawMessage, 0, len(batch))
	service := strings.TrimSpace(s.cfg.Service)
	for _, item := range batch {
		trimmed := bytes.TrimSpace(item)
		if len(trimmed) == 0 {
			continue
		}
		if !json.Valid(trimmed) {
			return bytes.Join(batch, nil), "application/x-ndjson", nil
		}
		if service == "" {
			var probe struct {
				Service string `json:"service"`
			}
			if json.Unmarshal(trimmed, &probe) == nil && strings.TrimSpace(probe.Service) != "" {
				service = strings.TrimSpace(probe.Service)
			}
		}
		rawEvents = append(rawEvents, json.RawMessage(trimmed))
	}
	if len(rawEvents) == 0 {
		return nil, "application/json", nil
	}
	encoded, err := speccontract.MarshalIngestEnvelope(s.cfg.SDKName, s.cfg.SDKVersion, service, rawEvents)
	if err != nil {
		return nil, "", err
	}
	return encoded, "application/json", nil
}

func (s *httpBatchSink) send(ctx context.Context, payload []byte, contentType string) error {
	body := payload
	if s.cfg.Gzip {
		var b bytes.Buffer
		zw := gzip.NewWriter(&b)
		if _, err := zw.Write(payload); err != nil {
			_ = zw.Close()
			return err
		}
		if err := zw.Close(); err != nil {
			return fmt.Errorf("gzip compression error: %w", err)
		}
		body = b.Bytes()
	}
	req, err := http.NewRequestWithContext(ctx, s.cfg.Method, s.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	if s.cfg.Gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	if s.cfg.Transport != nil {
		transportResp, err := s.cfg.Transport.Do(ctx, req)
		if err != nil {
			if transportResp != nil && transportResp.StatusCode >= 300 {
				return fmt.Errorf("httpbatch: unexpected status %d: %s", transportResp.StatusCode, truncateErrorBody(string(transportResp.Body)))
			}
			return err
		}
		if transportResp.StatusCode >= 300 {
			return fmt.Errorf("httpbatch: unexpected status %d: %s", transportResp.StatusCode, truncateErrorBody(string(transportResp.Body)))
		}
		return collectorAcknowledgementError(transportResp.Body, "httpbatch")
	}

	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// Drain response body to allow HTTP keep-alive reuse
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()
	raw, readErr := readSinkResponse(resp.Body)
	if readErr != nil {
		return readErr
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("httpbatch: unexpected status %d: %s", resp.StatusCode, truncateErrorBody(string(raw)))
	}
	return collectorAcknowledgementError(raw, "httpbatch")
}

func (s *httpBatchSink) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.spaceCond.Broadcast()
	s.mu.Unlock()
	s.closeOnce.Do(func() {
		close(s.stop)
		s.timer.Stop()
	})
	return s.Flush(ctx)
}

func (s *httpBatchSink) loop() {
	for {
		select {
		case <-s.timer.C:
			if err := s.Flush(context.Background()); err != nil && s.cfg.OnError != nil {
				s.cfg.OnError(err)
			}
		case <-s.stop:
			return
		}
	}
}

// ── MultiSink ─────────────────────────────────────────────────────────────────

// MultiSink fans out events to multiple sinks.
func MultiSink(sinks ...Sink) Sink {
	return &multiSink{sinks: sinks}
}

type multiSink struct {
	sinks []Sink
}

func (s *multiSink) Name() string { return "multi" }

func (s *multiSink) WriteEvent(ctx context.Context, encoded []byte, ev *Event) error {
	var errs []error
	for _, snk := range s.sinks {
		if snk != nil {
			if err := snk.WriteEvent(ctx, encoded, ev); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *multiSink) Flush(ctx context.Context) error {
	var errs []error
	for _, snk := range s.sinks {
		if snk != nil {
			if err := snk.Flush(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *multiSink) Close(ctx context.Context) error {
	var errs []error
	for _, snk := range s.sinks {
		if snk != nil {
			if err := snk.Close(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// ── OTLPSink ──────────────────────────────────────────────────────────────────

// OTLPSink creates an OTLP-compatible sink that forwards events via HTTP batch.
func OTLPSink(endpoint string) (Sink, error) {
	return HTTPBatchSink(HTTPBatchSinkConfig{Endpoint: endpoint})
}

// OTLSink sends events to an OpenTelemetry-compatible endpoint.
//
// Deprecated: Use OTLPSink instead.
func OTLSink(endpoint string) (Sink, error) {
	return OTLPSink(endpoint)
}

// ── Drain / Pause / Resume / QueueSize / Health ──────────────────────────────

// Drain empties the sink's buffer.
type Drainable interface {
	Drain(ctx context.Context) error
}

// Pauseable is a sink that can be paused and resumed.
type Pauseable interface {
	Pause()
	Resume()
}

// Sized is a sink that reports its queue size.
type Sized interface {
	QueueSize() int
}

// Checkable is a sink that reports health.
type Checkable interface {
	Health(ctx context.Context) error
}

// Drain calls Drain on a sink if it implements Drainable.
func Drain(ctx context.Context, s Sink) error {
	if d, ok := s.(Drainable); ok {
		return d.Drain(ctx)
	}
	return s.Flush(ctx)
}

// Pause pauses a sink if it implements Pauseable.
func Pause(s Sink) {
	if p, ok := s.(Pauseable); ok {
		p.Pause()
	}
}

// Resume resumes a paused sink if it implements Pauseable.
func Resume(s Sink) {
	if p, ok := s.(Pauseable); ok {
		p.Resume()
	}
}

// QueueSize returns the sink's queue size if it implements Sized, or 0.
func QueueSize(s Sink) int {
	if sq, ok := s.(Sized); ok {
		return sq.QueueSize()
	}
	return 0
}

// Health checks sink health if it implements Checkable.
func Health(ctx context.Context, s Sink) error {
	if h, ok := s.(Checkable); ok {
		return h.Health(ctx)
	}
	return nil
}
