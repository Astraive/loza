package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"golang.org/x/time/rate"
)

// failingReader simulates an error while the request body is being read.
type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// errorDedupeStore simulates a failing dedupe backend. The wrapped error is
// the kind of internal detail that must never be reflected to an OTLP client.
type errorDedupeStore struct{ err error }

func (s errorDedupeStore) SeenBefore(context.Context, string, time.Duration) (bool, error) {
	return false, s.err
}
func (s errorDedupeStore) Close() error { return nil }

func captureCollectorLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(previous) })
	return &buf
}

func otlpErrorResponse(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response: %v (body=%q)", err, rec.Body.String())
	}
	return out
}

func TestHandleOTLPLogsDoesNotReflectInternalDetails(t *testing.T) {
	const secret = "internal-host:6379 password=supersecret"

	tests := []struct {
		name        string
		body        *bytes.Reader
		bodyErr     error
		contentType string
		wantStatus  int
		wantCode    string
		wantMessage string
	}{
		{
			name:        "body read failure",
			bodyErr:     errors.New(secret),
			wantStatus:  http.StatusBadRequest,
			wantCode:    "invalid_otlp_request",
			wantMessage: "failed to read OTLP request body",
		},
		{
			name:        "protobuf decode failure",
			body:        bytes.NewReader([]byte{0xff, 0xff, 0xff}),
			contentType: "application/x-protobuf",
			wantStatus:  http.StatusBadRequest,
			wantCode:    "invalid_otlp_protobuf",
			wantMessage: "invalid OTLP protobuf payload",
		},
		{
			name:        "unknown field with invalid enum",
			body:        bytes.NewReader([]byte(`{"unknownField":"ignored","resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityNumber":"INTERNAL_SECRET"}]}]}]}`)),
			wantStatus:  http.StatusBadRequest,
			wantCode:    "invalid_otlp_json",
			wantMessage: "invalid OTLP JSON payload",
		},
		{
			name:        "json decode failure",
			body:        bytes.NewReader([]byte(`{"resourceLogs":[`)),
			wantStatus:  http.StatusBadRequest,
			wantCode:    "invalid_otlp_json",
			wantMessage: "invalid OTLP JSON payload",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &collectorState{
				cfg:         testCollectorConfig(),
				ingestSink:  &fakeSink{},
				rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
			}
			state.ready.Store(true)

			var bodyReader io.Reader = tc.body
			if tc.bodyErr != nil {
				bodyReader = failingReader{err: tc.bodyErr}
			}
			req := httptest.NewRequest(http.MethodPost, "/otlp/logs", bodyReader)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			rec := httptest.NewRecorder()

			state.handleOTLPLogs(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d body=%s", tc.wantStatus, rec.Code, rec.Body.String())
			}
			resp := otlpErrorResponse(t, rec)
			if got, _ := resp["error"].(string); got != tc.wantCode {
				t.Fatalf("expected error code %q, got %q", tc.wantCode, got)
			}
			if got, _ := resp["message"].(string); got != tc.wantMessage {
				t.Fatalf("expected stable message %q, got %q", tc.wantMessage, got)
			}
			if strings.Contains(rec.Body.String(), secret) {
				t.Fatalf("response reflected internal detail: %s", rec.Body.String())
			}
		})
	}
}

func TestHandleOTLPLogsIngestFailureDoesNotReflectInternalDetails(t *testing.T) {
	const internalErr = "dedupe unavailable: connect redis://internal-host:6379 password=supersecret"

	logs := captureCollectorLogs(t)

	cfg := testCollectorConfig()
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute
	cfg.processorRegistry = []string{"dedupe"}

	state := &collectorState{
		cfg:          cfg,
		ingestSink:   &fakeSink{},
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		dedupeSeenAt: make(map[string]time.Time),
		dedupeStore:  errorDedupeStore{err: errors.New(internalErr)},
	}
	state.ready.Store(true)

	body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"payment.completed"}}]}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
	rec := httptest.NewRecorder()

	state.handleOTLPLogs(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected status 503, got %d body=%s", rec.Code, rec.Body.String())
	}
	resp := otlpErrorResponse(t, rec)
	if got, _ := resp["error"].(string); got != "otlp_ingest_failed" {
		t.Fatalf("expected error code otlp_ingest_failed, got %q", got)
	}
	const wantMessage = "OTLP ingestion temporarily unavailable"
	if got, _ := resp["message"].(string); got != wantMessage {
		t.Fatalf("expected stable message %q, got %q", wantMessage, got)
	}
	if strings.Contains(rec.Body.String(), internalErr) || strings.Contains(rec.Body.String(), "internal-host") || strings.Contains(rec.Body.String(), "supersecret") {
		t.Fatalf("response reflected internal ingest error: %s", rec.Body.String())
	}

	// The detailed error must still be available server-side for operators.
	if !strings.Contains(logs.String(), internalErr) {
		t.Fatalf("expected detailed error to be logged server-side, got logs: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "collector_otlp_ingest_failed") {
		t.Fatalf("expected server-side log event collector_otlp_ingest_failed, got logs: %s", logs.String())
	}
}

// TestHandleOTLPLogsIngestMetrics verifies that OTLP ingest traffic is included
// in the same ingest request counters as the JSON ingest handler.
func TestHandleOTLPLogsIngestMetrics(t *testing.T) {
	const otlpBody = `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"payment.completed"}}]}]}]}`

	t.Run("accepted request increments requestsTotal", func(t *testing.T) {
		sink := &fakeSink{}
		state := &collectorState{
			cfg:         testCollectorConfig(),
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(otlpBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
		}
		if got := state.metrics.requestsTotal.Load(); got != 1 {
			t.Fatalf("requestsTotal = %d, want 1", got)
		}
		if got := state.metrics.requestsAuthErr.Load(); got != 0 {
			t.Fatalf("requestsAuthErr = %d, want 0", got)
		}
	})

	t.Run("auth failure increments requestsTotal and requestsAuthErr", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.authEnabled = true
		cfg.identityMode = "api_key"
		cfg.apiKeyHeader = "X-API-Key"
		cfg.apiKey = "expected-secret"
		state := &collectorState{cfg: cfg}

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(otlpBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d body=%s", rec.Code, rec.Body.String())
		}
		if got := state.metrics.requestsTotal.Load(); got != 1 {
			t.Fatalf("requestsTotal = %d, want 1", got)
		}
		if got := state.metrics.requestsAuthErr.Load(); got != 1 {
			t.Fatalf("requestsAuthErr = %d, want 1", got)
		}
	})
}

// failAfterNSink succeeds for the first succeedCount writes and returns err thereafter.
type failAfterNSink struct {
	succeedCount int
	writes       int
	err          error
}

func (s *failAfterNSink) Name() string { return "fail-after-n" }
func (s *failAfterNSink) WriteEvent(_ context.Context, _ []byte, _ *collectorevent.Event) error {
	s.writes++
	if s.writes <= s.succeedCount {
		return nil
	}
	return s.err
}
func (s *failAfterNSink) Flush(_ context.Context) error { return nil }
func (s *failAfterNSink) Close(_ context.Context) error { return nil }

func TestHandleOTLPLogsFaultInjection(t *testing.T) {
	const singleLogBody = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"payment.completed"}}]}]}]}`
	const twoLogBody = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"evt-1"}},{"severityText":"INFO","body":{"stringValue":"evt-2"}}]}]}]}`

	t.Run("spool nil spoolFile returns 503 and increments eventsRejected", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		state := &collectorState{
			cfg:         cfg,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(singleLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		resp := otlpErrorResponse(t, rec)
		if resp["error"] != "otlp_ingest_failed" || resp["message"] != "OTLP ingestion temporarily unavailable" {
			t.Fatalf("unexpected error payload: %v", resp)
		}
		if got := state.metrics.eventsRejected.Load(); got != 1 {
			t.Fatalf("eventsRejected = %d, want 1", got)
		}
	})

	t.Run("spool maxSpoolBytes exceeded returns 503 and increments eventsRejected", func(t *testing.T) {
		spoolPath := filepath.Join(t.TempDir(), "spool.ndjson")
		f, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
		if err != nil {
			t.Fatalf("open spool file: %v", err)
		}
		t.Cleanup(func() { _ = f.Close() })

		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.maxSpoolBytes = 10
		state := &collectorState{
			cfg:         cfg,
			spoolFile:   f,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(singleLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		resp := otlpErrorResponse(t, rec)
		if resp["error"] != "otlp_ingest_failed" || resp["message"] != "OTLP ingestion temporarily unavailable" {
			t.Fatalf("unexpected error payload: %v", resp)
		}
		if got := state.metrics.eventsRejected.Load(); got != 1 {
			t.Fatalf("eventsRejected = %d, want 1", got)
		}
	})

	t.Run("direct mode errSink returns 503 without reflecting secret", func(t *testing.T) {
		const secret = "clickhouse://internal-db:9000 password=topsecret"
		state := &collectorState{
			cfg:         testCollectorConfig(),
			ingestSink:  errSink{err: errors.New(secret)},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(singleLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), secret) || strings.Contains(rec.Body.String(), "topsecret") {
			t.Fatalf("response reflected internal error: %s", rec.Body.String())
		}
		if got := state.metrics.eventsRejected.Load(); got != 1 {
			t.Fatalf("eventsRejected = %d, want 1", got)
		}
	})

	t.Run("direct mode fakeSink fail returns 503", func(t *testing.T) {
		state := &collectorState{
			cfg:         testCollectorConfig(),
			ingestSink:  &fakeSink{fail: true},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(singleLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		if got := state.metrics.eventsRejected.Load(); got != 1 {
			t.Fatalf("eventsRejected = %d, want 1", got)
		}
	})

	t.Run("direct mode processor init failure with nil sink returns 503", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "direct"
		state := &collectorState{
			cfg:         cfg,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(singleLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		if got := state.metrics.eventsRejected.Load(); got != 1 {
			t.Fatalf("eventsRejected = %d, want 1", got)
		}
	})

	t.Run("capacity throttling returns 429", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.maxInflightEvents = 1
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  &fakeSink{},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(twoLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("expected 429, got %d body=%s", rec.Code, rec.Body.String())
		}
		if got := state.metrics.eventsRejected.Load(); got != 2 {
			t.Fatalf("eventsRejected = %d, want 2", got)
		}
	})

	t.Run("partial transient sink failure returns 503 so exporter retries", func(t *testing.T) {
		state := &collectorState{
			cfg:         testCollectorConfig(),
			ingestSink:  &failAfterNSink{succeedCount: 1, err: errors.New("sink timeout")},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(twoLogBody))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 on partial transient failure, got %d body=%s", rec.Code, rec.Body.String())
		}
		if got := state.metrics.eventsAccepted.Load(); got != 1 {
			t.Fatalf("eventsAccepted = %d, want 1", got)
		}
		if got := state.metrics.eventsRejected.Load(); got != 1 {
			t.Fatalf("eventsRejected = %d, want 1", got)
		}
	})
}

func TestHandleOTLPLogsValidationAndPartialSuccess(t *testing.T) {
	oversizedMsg := strings.Repeat("x", 500)

	t.Run("all invalid records returns 400", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.processorRegistry = []string{"size_limit"}
		cfg.maxEventBytes = 256
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  &fakeSink{},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"` + oversizedMsg + `"}}]}]}]}`
		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d body=%s", rec.Code, rec.Body.String())
		}
		resp := otlpErrorResponse(t, rec)
		if resp["error"] != "otlp_invalid_records" {
			t.Fatalf("expected error otlp_invalid_records, got %v", resp["error"])
		}
	})

	t.Run("mixed valid and invalid records returns 202 with partialSuccess", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.processorRegistry = []string{"size_limit"}
		cfg.maxEventBytes = 400
		sink := &fakeSink{}
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"ok"}},{"severityText":"INFO","body":{"stringValue":"` + oversizedMsg + `"}}]}]}]}`
		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
		}
		resp := otlpErrorResponse(t, rec)
		if got, _ := resp["accepted"].(float64); got != 1 {
			t.Fatalf("accepted = %v, want 1", resp["accepted"])
		}
		ps, ok := resp["partialSuccess"].(map[string]any)
		if !ok {
			t.Fatalf("expected partialSuccess object, got %T", resp["partialSuccess"])
		}
		if got, _ := ps["rejectedLogRecords"].(float64); got != 1 {
			t.Fatalf("partialSuccess.rejectedLogRecords = %v, want 1", ps["rejectedLogRecords"])
		}
		if got, _ := ps["errorMessage"].(string); got != "some log records failed validation" {
			t.Fatalf("partialSuccess.errorMessage = %q, want %q", got, "some log records failed validation")
		}
	})

	t.Run("empty batch returns 202 with empty partialSuccess", func(t *testing.T) {
		state := &collectorState{
			cfg:         testCollectorConfig(),
			ingestSink:  &fakeSink{},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(`{"resourceLogs":[]}`))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
		}
		resp := otlpErrorResponse(t, rec)
		ps, _ := resp["partialSuccess"].(map[string]any)
		if len(ps) != 0 {
			t.Fatalf("expected empty partialSuccess, got %v", ps)
		}
	})
}
