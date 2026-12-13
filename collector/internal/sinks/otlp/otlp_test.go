package otlp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
)

func TestNewRejectsUnsupportedProtocol(t *testing.T) {
	_, err := New(context.Background(), Config{
		Protocol: "udp",
	})
	if err == nil {
		t.Fatalf("expected unsupported protocol error")
	}
	if !strings.Contains(err.Error(), "unsupported protocol") {
		t.Fatalf("expected unsupported protocol error, got: %v", err)
	}
}

func TestResolveConfigRejectsEndpointQuery(t *testing.T) {
	_, err := resolveConfig(Config{
		Endpoint: "https://otel.example:4317/core/logs?bad=1",
	})
	if err == nil {
		t.Fatalf("expected endpoint validation error")
	}
	if !strings.Contains(err.Error(), "must not include query") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestResolveConfigRejectsInvalidRetryWindow(t *testing.T) {
	_, err := resolveConfig(Config{
		Retry: RetryConfig{
			InitialInterval: 2 * time.Second,
			MaxInterval:     time.Second,
		},
	})
	if err == nil {
		t.Fatalf("expected retry validation error")
	}
	if !strings.Contains(err.Error(), "max interval") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestResolveConfigAppliesDefaults(t *testing.T) {
	cfg, err := resolveConfig(Config{})
	if err != nil {
		t.Fatalf("resolve config: %v", err)
	}
	if cfg.Protocol != "grpc" {
		t.Fatalf("expected default protocol grpc, got %q", cfg.Protocol)
	}
	if cfg.Logger != "loza-collector" {
		t.Fatalf("expected default logger loza-collector, got %q", cfg.Logger)
	}
	if cfg.Timeout != 10*time.Second {
		t.Fatalf("expected default timeout 10s, got %s", cfg.Timeout)
	}
	if cfg.Retry.Enabled {
		t.Fatalf("expected exporter retries disabled by default, got %+v", cfg.Retry)
	}
	if cfg.Retry.InitialInterval <= 0 || cfg.Retry.MaxInterval < cfg.Retry.InitialInterval || cfg.Retry.MaxElapsedTime > cfg.Timeout {
		t.Fatalf("unexpected default retry config: %+v", cfg.Retry)
	}
}

func TestResolveConfigHonorsExplicitRetryEnabled(t *testing.T) {
	enabled := true
	cfg, err := resolveConfig(Config{
		Retry: RetryConfig{Enabled: &enabled},
	})
	if err != nil {
		t.Fatalf("resolve config: %v", err)
	}
	if !cfg.Retry.Enabled {
		t.Fatalf("expected explicit retry enabled to be preserved")
	}
	if cfg.Retry.MaxElapsedTime > cfg.Timeout {
		t.Fatalf("expected default retry max elapsed time <= timeout (%s), got %s", cfg.Timeout, cfg.Retry.MaxElapsedTime)
	}
}

func TestNewResourceHonorsCallerResourceAttributes(t *testing.T) {
	res, err := newResource(context.Background(), resolvedConfig{
		Logger: "logger-service",
		ResourceAttributes: map[string]string{
			"service.name":       "caller-service",
			"telemetry.sdk.name": "caller-sdk",
			"custom.attribute":   "custom-value",
		},
	})
	if err != nil {
		t.Fatalf("new resource: %v", err)
	}

	got := resourceAttributes(res)
	assertResourceAttribute(t, got, "service.name", "caller-service")
	assertResourceAttribute(t, got, "telemetry.sdk.name", "caller-sdk")
	assertResourceAttribute(t, got, "custom.attribute", "custom-value")
	// Keys the caller did not override still come from the defaults.
	assertResourceAttribute(t, got, "telemetry.sdk.language", "go")
}

func TestNewResourceAppliesDefaultsWithoutCallerAttributes(t *testing.T) {
	res, err := newResource(context.Background(), resolvedConfig{Logger: "logger-service"})
	if err != nil {
		t.Fatalf("new resource: %v", err)
	}

	got := resourceAttributes(res)
	assertResourceAttribute(t, got, "service.name", "logger-service")
	assertResourceAttribute(t, got, "telemetry.sdk.name", "opentelemetry")
	assertResourceAttribute(t, got, "telemetry.sdk.language", "go")
	if got["telemetry.sdk.version"] == "" {
		t.Fatalf("expected SDK version to be set by WithTelemetrySDK")
	}
}

func resourceAttributes(res *resource.Resource) map[string]string {
	attrs := make(map[string]string)
	for _, kv := range res.Attributes() {
		attrs[string(kv.Key)] = kv.Value.AsString()
	}
	return attrs
}

func assertResourceAttribute(t *testing.T, attrs map[string]string, key, want string) {
	t.Helper()
	if got := attrs[key]; got != want {
		t.Fatalf("resource attribute %q: got %q, want %q", key, got, want)
	}
}

type shutdownSpyExporter struct {
	shutdownCalled bool
	shutdownCtx    context.Context
}

func (*shutdownSpyExporter) Export(context.Context, []log.Record) error { return nil }
func (*shutdownSpyExporter) ForceFlush(context.Context) error           { return nil }
func (s *shutdownSpyExporter) Shutdown(ctx context.Context) error {
	s.shutdownCalled = true
	s.shutdownCtx = ctx
	return nil
}

// TestNewShutsDownExporterWhenResourceCreationFails verifies that a failed
// resource creation does not leak the already-started exporter (gRPC
// connection and background goroutines).
func TestNewShutsDownExporterWhenResourceCreationFails(t *testing.T) {
	origExporter, origResource := newExporterFn, newResourceFn
	t.Cleanup(func() {
		newExporterFn, newResourceFn = origExporter, origResource
	})

	spy := &shutdownSpyExporter{}
	newExporterFn = func(context.Context, resolvedConfig) (log.Exporter, error) {
		return spy, nil
	}
	newResourceFn = func(context.Context, ...resource.Option) (*resource.Resource, error) {
		return nil, errors.New("forced resource failure")
	}

	ctx := context.Background()
	_, err := New(ctx, Config{})
	if err == nil {
		t.Fatalf("expected resource creation error")
	}
	if !strings.Contains(err.Error(), "create resource") {
		t.Fatalf("unexpected error: %v", err)
	}
	if !spy.shutdownCalled {
		t.Fatalf("expected exporter.Shutdown to be called when resource creation fails")
	}
	if spy.shutdownCtx != ctx {
		t.Fatalf("expected Shutdown to receive the provided context")
	}
}

func TestResolveConfigIgnoresGRPCReconnectionPeriodForHTTP(t *testing.T) {
	// GRPCReconnectionPeriod is only consumed by the gRPC exporter. An HTTP-only
	// configuration must not be rejected for it, and the value must not leak
	// into the resolved config.
	cfg, err := resolveConfig(Config{
		Protocol:               "http",
		GRPCReconnectionPeriod: -time.Second,
	})
	if err != nil {
		t.Fatalf("HTTP config must not be rejected for gRPC-only field: %v", err)
	}
	if cfg.GRPCReconnectionPeriod != 0 {
		t.Fatalf("expected reconnection period to be ignored for HTTP, got %s", cfg.GRPCReconnectionPeriod)
	}
}

func TestResolveConfigStillValidatesGRPCReconnectionPeriodForGRPC(t *testing.T) {
	_, err := resolveConfig(Config{
		Protocol:               "grpc",
		GRPCReconnectionPeriod: -time.Second,
	})
	if err == nil {
		t.Fatalf("expected reconnection period validation error for gRPC")
	}
	if !strings.Contains(err.Error(), "reconnection period") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestResolveConfigKeepsValidGRPCReconnectionPeriodForGRPC(t *testing.T) {
	const period = 3 * time.Second
	cfg, err := resolveConfig(Config{
		Protocol:               "grpc",
		GRPCReconnectionPeriod: period,
	})
	if err != nil {
		t.Fatalf("resolve config: %v", err)
	}
	if cfg.GRPCReconnectionPeriod != period {
		t.Fatalf("expected reconnection period %s, got %s", period, cfg.GRPCReconnectionPeriod)
	}
}

type fakeExporter struct {
	mu          sync.Mutex
	err         error
	flushErr    error
	shutdownErr error
	sent        int
	bodies      []string
	exportFn    func(ctx context.Context, records []log.Record) error
}

func (e *fakeExporter) Export(ctx context.Context, records []log.Record) error {
	if e.exportFn != nil {
		return e.exportFn(ctx, records)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.sent += len(records)
	for _, r := range records {
		e.bodies = append(e.bodies, r.Body().AsString())
	}
	return e.err
}

func (e *fakeExporter) Shutdown(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.shutdownErr
}

func (e *fakeExporter) ForceFlush(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.flushErr
}

func (e *fakeExporter) setErr(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.err = err
}

func (e *fakeExporter) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sent
}

func newSinkWithExporter(t *testing.T, exporter log.Exporter, cfg Config) collectorevent.Sink {
	t.Helper()
	origExporter := newExporterFn
	t.Cleanup(func() {
		newExporterFn = origExporter
	})
	newExporterFn = func(context.Context, resolvedConfig) (log.Exporter, error) {
		return exporter, nil
	}
	s, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func TestWriteEventRejectsEmptyPayload(t *testing.T) {
	exporter := &fakeExporter{}
	s := newSinkWithExporter(t, exporter, Config{})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	err := s.WriteEvent(context.Background(), []byte("   \n"), nil)
	if err == nil {
		t.Fatalf("expected empty payload error")
	}
	if !strings.Contains(err.Error(), "empty encoded event") {
		t.Fatalf("unexpected error: %v", err)
	}
	if exporter.count() != 0 {
		t.Fatalf("expected 0 exported records, got %d", exporter.count())
	}
}

func TestWriteEventSurfacesExportFailure(t *testing.T) {
	exportErr := errors.New("endpoint refused the batch")
	exporter := &fakeExporter{err: exportErr}
	s := newSinkWithExporter(t, exporter, Config{})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	err := s.WriteEvent(context.Background(), []byte(`{"event":"checkout.request"}`), nil)
	if err == nil {
		t.Fatal("expected WriteEvent to surface the export failure, got nil")
	}
	if !errors.Is(err, exportErr) {
		t.Fatalf("expected wrapped export error, got %v", err)
	}
	if exporter.count() != 1 {
		t.Fatalf("expected one export attempt, got %d", exporter.count())
	}
}

func TestWriteEventSucceedsAfterExportRecovers(t *testing.T) {
	outageErr := errors.New("temporary outage")
	exporter := &fakeExporter{err: outageErr}
	s := newSinkWithExporter(t, exporter, Config{})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	payload := []byte(`{"event":"recovered"}`)
	if err := s.WriteEvent(context.Background(), payload, nil); !errors.Is(err, outageErr) {
		t.Fatalf("expected outage error on first attempt, got %v", err)
	}
	if exporter.count() != 1 {
		t.Fatalf("expected 1 export attempt during outage, got %d", exporter.count())
	}

	// Simulate endpoint recovery; retrying the event should deliver it once
	// with no buffered/duplicate record left behind from the failed attempt.
	exporter.setErr(nil)
	if err := s.WriteEvent(context.Background(), payload, nil); err != nil {
		t.Fatalf("expected nil after endpoint recovery, got %v", err)
	}
	if exporter.count() != 2 {
		t.Fatalf("expected exactly 2 total export calls (1 failed + 1 succeeded), got %d", exporter.count())
	}
}

func TestWriteEventRejectsCanceledContext(t *testing.T) {
	exporter := &fakeExporter{}
	s := newSinkWithExporter(t, exporter, Config{})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := s.WriteEvent(ctx, []byte(`{"event":"cancel"}`), nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if exporter.count() != 0 {
		t.Fatalf("expected no export attempt for canceled context, got %d", exporter.count())
	}
}

func TestWriteEventRejectsWritesAfterClose(t *testing.T) {
	exporter := &fakeExporter{}
	s := newSinkWithExporter(t, exporter, Config{})
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}

	err := s.WriteEvent(context.Background(), []byte(`{"event":"after-close"}`), nil)
	if err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected closed sink error, got %v", err)
	}
	if exporter.count() != 0 {
		t.Fatalf("expected no export attempt after close, got %d", exporter.count())
	}
}

func TestWriteEventHonorsConfigTimeout(t *testing.T) {
	exporter := &fakeExporter{
		exportFn: func(ctx context.Context, _ []log.Record) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	s := newSinkWithExporter(t, exporter, Config{Timeout: 40 * time.Millisecond})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	start := time.Now()
	err := s.WriteEvent(context.Background(), []byte(`{"event":"slow"}`), nil)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("WriteEvent took too long (%s); expected bounded by Config.Timeout", elapsed)
	}
}

func TestWriteEventConcurrentSafeAndReturnsExactError(t *testing.T) {
	var inFlight atomic.Int32
	var concurrentViolation atomic.Bool
	exporter := &fakeExporter{
		exportFn: func(_ context.Context, records []log.Record) error {
			if inFlight.Add(1) > 1 {
				concurrentViolation.Store(true)
			}
			defer inFlight.Add(-1)
			time.Sleep(2 * time.Millisecond)
			body := records[0].Body().AsString()
			if strings.Contains(body, `"fail":true`) {
				return fmt.Errorf("rejected:%s", body)
			}
			return nil
		},
	}
	s := newSinkWithExporter(t, exporter, Config{Timeout: 5 * time.Second})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	const workers = 12
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			fail := idx%2 == 0
			payload := fmt.Sprintf(`{"idx":%d,"fail":%t}`, idx, fail)
			errs[idx] = s.WriteEvent(context.Background(), []byte(payload), nil)
		}(i)
	}
	wg.Wait()

	if concurrentViolation.Load() {
		t.Fatal("exporter.Export was invoked concurrently")
	}
	for i, err := range errs {
		wantFail := i%2 == 0
		if wantFail && (err == nil || !strings.Contains(err.Error(), fmt.Sprintf(`"idx":%d`, i))) {
			t.Fatalf("worker %d: expected exact per-call error, got %v", i, err)
		}
		if !wantFail && err != nil {
			t.Fatalf("worker %d: expected nil error, got %v", i, err)
		}
	}
}

func TestFlushAndCloseReturnExporterErrors(t *testing.T) {
	flushErr := errors.New("flush failed")
	shutdownErr := errors.New("shutdown failed")
	exporter := &fakeExporter{
		flushErr:    flushErr,
		shutdownErr: shutdownErr,
	}
	s := newSinkWithExporter(t, exporter, Config{})

	if err := s.Flush(context.Background()); !errors.Is(err, flushErr) {
		t.Fatalf("expected flush error %v, got %v", flushErr, err)
	}
	if err := s.Close(context.Background()); !errors.Is(err, shutdownErr) {
		t.Fatalf("expected shutdown error %v, got %v", shutdownErr, err)
	}
}

func TestWriteEventHTTPOutageAndRecovery(t *testing.T) {
	var failRequests atomic.Bool
	failRequests.Store(true)
	var acceptedRequests atomic.Int32
	var totalRequests atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		totalRequests.Add(1)
		if failRequests.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		acceptedRequests.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	s, err := New(context.Background(), Config{
		Endpoint: srv.URL,
		Protocol: "http",
		Insecure: true,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	payload := []byte(`{"event":"checkout.completed","event_id":"evt_1"}`)
	start := time.Now()
	if err := s.WriteEvent(context.Background(), payload, nil); err == nil {
		t.Fatal("expected WriteEvent to fail immediately during HTTP 503 outage")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("WriteEvent stalled for %s during outage; exporter retry default should not block", elapsed)
	}
	if got := totalRequests.Load(); got != 1 {
		t.Fatalf("expected 1 HTTP attempt during outage (no exporter retries), got %d", got)
	}

	failRequests.Store(false)
	if err := s.WriteEvent(context.Background(), payload, nil); err != nil {
		t.Fatalf("expected WriteEvent to succeed after recovery, got %v", err)
	}
	if got := acceptedRequests.Load(); got != 1 {
		t.Fatalf("expected exactly 1 delivered request after recovery, got %d", got)
	}
}
