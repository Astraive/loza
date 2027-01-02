package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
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

	"github.com/astraive/loza/collector/internal/auth"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/otlpconv"
	serverruntime "github.com/astraive/loza/collector/internal/server"
	_ "github.com/marcboeker/go-duckdb"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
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
		cfg:         cfg,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		dedupeStore: errorDedupeStore{err: errors.New(internalErr)},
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

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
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

	t.Run("mixed valid and invalid records returns 200 with partialSuccess", func(t *testing.T) {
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

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
		}
		if len(sink.events) != 1 {
			t.Fatalf("stored events = %d, want 1", len(sink.events))
		}
		var otlpResp collectorlogsv1.ExportLogsServiceResponse
		if err := protojson.Unmarshal(rec.Body.Bytes(), &otlpResp); err != nil {
			t.Fatalf("unmarshal OTLP response: %v (body=%s)", err, rec.Body.String())
		}
		if otlpResp.PartialSuccess == nil {
			t.Fatalf("expected partialSuccess in response, got body=%s", rec.Body.String())
		}
		if otlpResp.PartialSuccess.RejectedLogRecords != 1 {
			t.Fatalf("partialSuccess.rejectedLogRecords = %d, want 1", otlpResp.PartialSuccess.RejectedLogRecords)
		}
		if otlpResp.PartialSuccess.ErrorMessage != "some log records failed validation" {
			t.Fatalf("partialSuccess.errorMessage = %q, want %q", otlpResp.PartialSuccess.ErrorMessage, "some log records failed validation")
		}
	})

	t.Run("empty batch returns 200 with empty partialSuccess", func(t *testing.T) {
		state := &collectorState{
			cfg:         testCollectorConfig(),
			ingestSink:  &fakeSink{},
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)

		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(`{"resourceLogs":[]}`))
		rec := httptest.NewRecorder()
		state.handleOTLPLogs(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
		}
		var otlpResp collectorlogsv1.ExportLogsServiceResponse
		if err := protojson.Unmarshal(rec.Body.Bytes(), &otlpResp); err != nil {
			t.Fatalf("unmarshal OTLP response: %v (body=%s)", err, rec.Body.String())
		}
		if otlpResp.PartialSuccess != nil {
			t.Fatalf("expected nil partialSuccess, got %+v", otlpResp.PartialSuccess)
		}
	})
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func TestUnifiedOTLPHTTPTracesLogsMetricsProtobufJSONAndGzip(t *testing.T) {
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}

	cfg := testCollectorConfig()
	cfg.schemaMode = "enforce"
	cfg.schemaSchemaVersion = "v1"
	cfg.schemaEventVersion = "v1"
	cfg.authDefaultCollector = "default"
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	mux := buildMux(state)

	// 1. /v1/traces with protobuf + gzip
	traceReq := &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
				{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "orders"}}},
			}},
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{{
				TraceId:           traceID,
				SpanId:            spanID,
				Name:              "POST /orders",
				Kind:              tracev1.Span_SPAN_KIND_SERVER,
				StartTimeUnixNano: 1700000000000000000,
				EndTimeUnixNano:   1700000000125000000,
				Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK},
			}}}},
		}},
	}
	tracePB, err := proto.Marshal(traceReq)
	if err != nil {
		t.Fatalf("marshal trace req: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(gzipBytes(t, tracePB)))
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/v1/traces protobuf+gzip status = %d, want 200 body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/x-protobuf" {
		t.Fatalf("/v1/traces Content-Type = %q, want application/x-protobuf", ct)
	}
	var traceResp collectortracev1.ExportTraceServiceResponse
	if err := proto.Unmarshal(rec.Body.Bytes(), &traceResp); err != nil {
		t.Fatalf("unmarshal protobuf trace response: %v", err)
	}

	// 2. /v1/logs with JSON + gzip
	logsJSON := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"orders"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1700000000050000000","traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1112131415161718","severityText":"INFO","body":{"stringValue":"order.created"}}]}]}]}`
	req = httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(gzipBytes(t, []byte(logsJSON))))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/v1/logs json+gzip status = %d, want 200 body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("/v1/logs Content-Type = %q, want application/json", ct)
	}

	// 3. /v1/metrics with protobuf
	metricsReq := &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
				{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "orders"}}},
			}},
			ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: []*metricsv1.Metric{{
				Name: "orders.created",
				Unit: "{order}",
				Data: &metricsv1.Metric_Sum{
					Sum: &metricsv1.Sum{
						IsMonotonic:            true,
						AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
						DataPoints: []*metricsv1.NumberDataPoint{{
							TimeUnixNano: 1700000000100000000,
							Value:        &metricsv1.NumberDataPoint_AsInt{AsInt: 7},
						}},
					},
				},
			}}}},
		}},
	}
	metricsPB, err := proto.Marshal(metricsReq)
	if err != nil {
		t.Fatalf("marshal metrics req: %v", err)
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/metrics", bytes.NewReader(metricsPB))
	req.Header.Set("Content-Type", "application/x-protobuf")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/v1/metrics protobuf status = %d, want 200 body=%s", rec.Code, rec.Body.String())
	}
	var metricsResp collectormetricsv1.ExportMetricsServiceResponse
	if err := proto.Unmarshal(rec.Body.Bytes(), &metricsResp); err != nil {
		t.Fatalf("unmarshal protobuf metrics response: %v", err)
	}

	// All 3 events must have passed enforce-mode validation and reached the sink
	if len(sink.events) != 3 {
		t.Fatalf("expected 3 events ingested in enforce mode, got %d", len(sink.events))
	}

	// Cross-signal trace correlation: WebSocket tail filter by trace_id matches both span and log, not metric
	wantTraceID := "0102030405060708090a0b0c0d0e0f10"
	filters := serverruntime.TailFilters{TraceID: wantTraceID}
	matched := 0
	for _, raw := range sink.events {
		if serverruntime.RawMatchesTailFilters(raw, filters) {
			matched++
		}
	}
	if matched != 2 {
		t.Fatalf("RawMatchesTailFilters(trace_id=%s) matched %d events, want 2 (span + log)", wantTraceID, matched)
	}

	// Cross-signal trace correlation: SQL tail history filter by trace_id returns both span and log
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (timestamp TIMESTAMP, raw VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	for i, raw := range sink.events {
		ts := time.Unix(1700000000, int64(i)*1000).UTC()
		if _, err := db.Exec(`INSERT INTO events (timestamp, raw) VALUES (?, ?)`, ts, string(raw)); err != nil {
			t.Fatalf("insert event %d: %v", i, err)
		}
	}
	state.queryDB = db
	state.cfg.duckDBTable = "events"
	state.cfg.duckDBRawColumn = "raw"
	history, err := state.queryTailHistory(context.Background(), serverruntime.TailFilters{TraceID: wantTraceID, Limit: 100})
	if err != nil {
		t.Fatalf("queryTailHistory: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("SQL tail history matched %d events for trace_id=%s, want 2 (span + log)", len(history), wantTraceID)
	}
}

func TestScopedOTLPEndpointsEnforceGrantsAndStampOwnership(t *testing.T) {
	serverSecret := []byte("scoped-otlp-test-secret")
	authorizedKey := "lz_sec_live_kscoped_secret1"
	wrongScopeKey := "lz_sec_live_kother_secret2"

	store := &memoryKeyStore{keys: make(map[string]*auth.KeyRecord)}
	if err := store.CreateKey(&auth.KeyRecord{
		ID:         "id_scoped",
		OrgID:      "org_1",
		ProjectID:  "proj_1",
		KeyID:      "kscoped",
		SecretHash: auth.HashSecret("secret1", serverSecret),
		Kind:       auth.KeyKindSecret,
		Roles:      []auth.Role{auth.RoleIngestServer},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "payments",
			Environments: []string{"prod"},
			Permissions: map[auth.Permission]bool{
				auth.PermLogsWrite:    true,
				auth.PermTracesWrite:  true,
				auth.PermMetricsWrite: true,
			},
		}},
	}); err != nil {
		t.Fatalf("create authorized key: %v", err)
	}
	if err := store.CreateKey(&auth.KeyRecord{
		ID:         "id_other",
		OrgID:      "org_1",
		ProjectID:  "proj_1",
		KeyID:      "kother",
		SecretHash: auth.HashSecret("secret2", serverSecret),
		Kind:       auth.KeyKindSecret,
		Roles:      []auth.Role{auth.RoleIngestServer},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "other-collector",
			Environments: []string{"prod"},
			Permissions: map[auth.Permission]bool{
				auth.PermLogsWrite:    true,
				auth.PermTracesWrite:  true,
				auth.PermMetricsWrite: true,
			},
		}},
	}); err != nil {
		t.Fatalf("create wrong-scope key: %v", err)
	}

	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.schemaMode = "enforce"
	cfg.schemaSchemaVersion = "v1"
	cfg.schemaEventVersion = "v1"
	sink := &fakeSink{}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		keyStore:     store,
		keyCache:     auth.NewMemoryKeyCache(time.Minute, time.Minute),
		serverSecret: serverSecret,
	}
	defer state.keyCache.Close()
	state.ready.Store(true)
	mux := buildMux(state)

	logsPayload := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"pay"}}]},"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"pay.ok"}}]}]}]}`
	tracesPayload := `{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"pay"}}]},"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1112131415161718","name":"pay.charge","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000010000000"}]}]}]}`
	metricsPayload := `{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"pay"}}]},"scopeMetrics":[{"metrics":[{"name":"pay.count","gauge":{"dataPoints":[{"timeUnixNano":"1700000000000000000","asInt":"1"}]}}]}]}]}`

	endpoints := []struct {
		path string
		body string
	}{
		{path: "/collectors/payments/v1/logs", body: logsPayload},
		{path: "/collectors/payments/otlp/logs", body: logsPayload},
		{path: "/collectors/payments/v1/traces", body: tracesPayload},
		{path: "/collectors/payments/v1/metrics", body: metricsPayload},
	}

	for _, ep := range endpoints {
		t.Run("unauthorized_"+ep.path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.body))
			req.Header.Set("Authorization", "Bearer "+wrongScopeKey)
			req.Header.Set("X-Loza-Env", "prod")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s with unauthorized collector grant: status = %d, want 403 body=%s", ep.path, rec.Code, rec.Body.String())
			}
		})

		t.Run("authorized_"+ep.path, func(t *testing.T) {
			before := len(sink.events)
			req := httptest.NewRequest(http.MethodPost, ep.path, strings.NewReader(ep.body))
			req.Header.Set("Authorization", "Bearer "+authorizedKey)
			req.Header.Set("X-Loza-Env", "prod")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s with authorized grant: status = %d, want 200 body=%s", ep.path, rec.Code, rec.Body.String())
			}
			if len(sink.events) != before+1 {
				t.Fatalf("%s expected 1 newly stored event, got %d", ep.path, len(sink.events)-before)
			}
			var stored map[string]any
			if err := json.Unmarshal(sink.events[len(sink.events)-1], &stored); err != nil {
				t.Fatalf("unmarshal stored event: %v", err)
			}
			if stored[collectorOwnershipColumn] != "payments" || stored[environmentOwnershipColumn] != "prod" {
				t.Fatalf("%s stamped ownership = (%v, %v), want (payments, prod)", ep.path, stored[collectorOwnershipColumn], stored[environmentOwnershipColumn])
			}
		})
	}
}

func TestHandleOTLPBodySizeLimitAndInvalidGzip(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.maxBodyBytes = 32
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	// Oversized payload -> 413
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(strings.Repeat("a", 64)))
	rec := httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized payload status = %d, want 413", rec.Code)
	}

	// Invalid gzip -> 400
	req = httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader("not-gzip"))
	req.Header.Set("Content-Encoding", "gzip")
	rec = httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid gzip status = %d, want 400", rec.Code)
	}

	// Empty OTLP protobuf logs request -> 200
	emptyPB, _ := proto.Marshal(&collectorlogsv1.ExportLogsServiceRequest{})
	req = httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(emptyPB))
	req.Header.Set("Content-Type", "application/x-protobuf")
	rec = httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty OTLP request status = %d, want 200", rec.Code)
	}
}

func TestHandleOTLPMaxEventsPerRequestRejectedBeforeConversion(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.maxEventsPerRequest = 2
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	// 1. Direct check on handleOTLPRequest proving convert() is never called when count > limit.
	convertCalled := false
	reqMsg := &collectorlogsv1.ExportLogsServiceRequest{}
	body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1"},{"timeUnixNano":"2"},{"timeUnixNano":"3"}]}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	state.handleOTLPRequest(
		rec, req, reqMsg,
		func() int { return 3 },
		func(_ otlpconv.Config) ([][]byte, error) {
			convertCalled = true
			return nil, nil
		},
		func(_ int64) proto.Message { return &collectorlogsv1.ExportLogsServiceResponse{} },
	)
	if convertCalled {
		t.Fatal("convert callback was invoked despite count exceeding maxEventsPerRequest")
	}
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413 body=%s", rec.Code, rec.Body.String())
	}
	resp := otlpErrorResponse(t, rec)
	if got, _ := resp["error"].(string); got != "max_events_exceeded" {
		t.Fatalf("error = %q, want max_events_exceeded", got)
	}
	if got := state.metrics.eventsRejected.Load(); got != 3 {
		t.Fatalf("eventsRejected = %d, want 3", got)
	}

	// 2. End-to-end across /v1/logs, /v1/traces, and /v1/metrics.
	mux := buildMux(state)
	cases := []struct {
		name string
		path string
		body string
	}{
		{
			name: "logs",
			path: "/v1/logs",
			body: `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1"},{"timeUnixNano":"2"},{"timeUnixNano":"3"}]}]}]}`,
		},
		{
			name: "traces",
			path: "/v1/traces",
			body: `{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"a"},{"name":"b"},{"name":"c"}]}]}]}`,
		},
		{
			name: "metrics",
			path: "/v1/metrics",
			body: `{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"timeUnixNano":"1","asInt":"1"},{"timeUnixNano":"2","asInt":"2"},{"timeUnixNano":"3","asInt":"3"}]}}]}]}]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("%s status = %d, want 413 body=%s", tc.path, w.Code, w.Body.String())
			}
			errResp := otlpErrorResponse(t, w)
			if got, _ := errResp["error"].(string); got != "max_events_exceeded" {
				t.Fatalf("%s error = %q, want max_events_exceeded", tc.path, got)
			}
		})
	}
	if len(sink.events) != 0 {
		t.Fatalf("expected 0 ingested events, got %d", len(sink.events))
	}
}

func TestNormalizeOTLPJSONHexIDsSinglePass(t *testing.T) {
	t.Run("rewrites hex traceId, spanId, parentSpanId, and nested span links", func(t *testing.T) {
		input := []byte(`{"unknownField":123,"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"1112131415161718","parentSpanId":"2122232425262728","name":"op","links":[{"trace_id":"AABBCCDDEEFF00112233445566778899","span_id":"0102030405060708"}]}]}]}]}`)
		normalized := normalizeOTLPJSONHexIDs(input)
		var req collectortracev1.ExportTraceServiceRequest
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(normalized, &req); err != nil {
			t.Fatalf("protojson.Unmarshal: %v (normalized=%s)", err, string(normalized))
		}
		span := req.ResourceSpans[0].ScopeSpans[0].Spans[0]
		if got := strings.ToLower(string(normalized)); !strings.Contains(got, `"unknownfield":123`) {
			t.Fatalf("unknown field was not preserved: %s", string(normalized))
		}
		if len(span.TraceId) != 16 || span.TraceId[0] != 0x01 || span.TraceId[15] != 0x10 {
			t.Fatalf("unexpected decoded traceId: %x", span.TraceId)
		}
		if len(span.SpanId) != 8 || span.SpanId[0] != 0x11 || span.SpanId[7] != 0x18 {
			t.Fatalf("unexpected decoded spanId: %x", span.SpanId)
		}
		if len(span.ParentSpanId) != 8 || span.ParentSpanId[0] != 0x21 || span.ParentSpanId[7] != 0x28 {
			t.Fatalf("unexpected decoded parentSpanId: %x", span.ParentSpanId)
		}
		if len(span.Links) != 1 || len(span.Links[0].TraceId) != 16 || span.Links[0].TraceId[0] != 0xaa {
			t.Fatalf("unexpected decoded link traceId: %x", span.Links[0].TraceId)
		}
		if len(span.Links[0].SpanId) != 8 || span.Links[0].SpanId[0] != 0x01 {
			t.Fatalf("unexpected decoded link spanId: %x", span.Links[0].SpanId)
		}
	})

	t.Run("preserves existing base64 IDs and non-key strings with zero allocations", func(t *testing.T) {
		// Base64-encoded 16-byte traceId (24 chars) and 8-byte spanId (12 chars)
		input := []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"AQIDBAUGBwgJCgsMDQ4PEA==","spanId":"ERITFBUWFxg=","body":{"stringValue":"traceId"}}]}]}]}`)
		out := normalizeOTLPJSONHexIDs(input)
		if !bytes.Equal(out, input) {
			t.Fatalf("expected unchanged base64 payload:\ngot:  %s\nwant: %s", string(out), string(input))
		}
		allocs := testing.AllocsPerRun(100, func() {
			_ = normalizeOTLPJSONHexIDs(input)
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs when no hex IDs need rewriting, got %v", allocs)
		}
	})

	t.Run("returns malformed JSON unchanged with zero allocations", func(t *testing.T) {
		malformed := []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"0102030405060708090a0b0c0d0e0f10"`)
		out := normalizeOTLPJSONHexIDs(malformed)
		if !bytes.Equal(out, malformed) {
			t.Fatalf("malformed JSON was modified: %s", string(out))
		}
		// Malformed payload without any hex IDs before error -> 0 allocs
		malformedNoHex := []byte(`{"resourceLogs":[`)
		allocs := testing.AllocsPerRun(100, func() {
			_ = normalizeOTLPJSONHexIDs(malformedNoHex)
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs for malformed JSON without hex IDs, got %v", allocs)
		}
	})

	t.Run("preserves invalid enum names for rejectUnknownEnumNames", func(t *testing.T) {
		input := []byte(`{"unknownField":"x","resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"0102030405060708090a0b0c0d0e0f10","severityNumber":"NOT_A_VALID_ENUM"}]}]}]}`)
		normalized := normalizeOTLPJSONHexIDs(input)
		req := &collectorlogsv1.ExportLogsServiceRequest{}
		if err := rejectUnknownEnumNames(normalized, req.ProtoReflect().Descriptor()); err == nil {
			t.Fatalf("expected rejectUnknownEnumNames to fail on invalid enum after normalization")
		}
	})
}

func TestReadOTLPBodyGzipPoolReuse(t *testing.T) {
	payload := []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"pooled"}}]}]}]}`)
	gzData := gzipBytes(t, payload)

	for i := range 5 {
		req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(gzData))
		req.Header.Set("Content-Encoding", "gzip")
		req.ContentLength = int64(len(gzData))
		body, status, errCode, errMsg := readOTLPBody(req, defaultOTLPMaxBodyBytes)
		if errCode != "" || status != 0 {
			t.Fatalf("iteration %d: unexpected error status=%d code=%q msg=%q", i, status, errCode, errMsg)
		}
		if !bytes.Equal(body, payload) {
			t.Fatalf("iteration %d: body mismatch: got %q, want %q", i, string(body), string(payload))
		}
	}

	// Interleave an invalid gzip body and ensure subsequent valid gzip still succeeds.
	badReq := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader("not-valid-gzip"))
	badReq.Header.Set("Content-Encoding", "gzip")
	if _, status, errCode, _ := readOTLPBody(badReq, defaultOTLPMaxBodyBytes); status != http.StatusBadRequest || errCode != "invalid_otlp_request" {
		t.Fatalf("expected 400 invalid_otlp_request for bad gzip, got status=%d code=%q", status, errCode)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(gzData))
	req.Header.Set("Content-Encoding", "gzip")
	body, status, errCode, _ := readOTLPBody(req, defaultOTLPMaxBodyBytes)
	if errCode != "" || status != 0 || !bytes.Equal(body, payload) {
		t.Fatalf("post-error gzip request failed: status=%d code=%q body=%q", status, errCode, string(body))
	}
}
