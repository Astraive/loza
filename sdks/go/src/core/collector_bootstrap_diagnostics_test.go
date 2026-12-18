package core

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProductionVariadic(t *testing.T) {
	zero := Production()
	if zero.Service != "" {
		t.Fatalf("Production() Service = %q, want empty", zero.Service)
	}
	named := Production("checkout")
	if named.Service != "checkout" {
		t.Fatalf("Production(\"checkout\") Service = %q, want checkout", named.Service)
	}
	if !named.Async.Enabled {
		t.Fatal("Production(\"checkout\") should keep Async.Enabled = true")
	}
}

func TestCollectorBootstrap_AutoWiresHTTPBatchSinkAndAPIKey(t *testing.T) {
	const testKey = "lz_sec_live_test_secret_key_12345"
	t.Setenv("LOZA_API_KEY", testKey)

	var (
		mu       sync.Mutex
		gotPaths []string
		gotAuths []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPaths = append(gotPaths, r.URL.Path)
		gotAuths = append(gotAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted","accepted":1}`))
	}))
	defer srv.Close()

	checkDelivery := func(t *testing.T, name string, emitFn func() error) {
		t.Helper()
		mu.Lock()
		before := len(gotPaths)
		mu.Unlock()

		if err := emitFn(); err != nil {
			t.Fatalf("%s: emit/shutdown error: %v", name, err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(gotPaths) <= before {
			t.Fatalf("%s: expected collector to receive batch at /events, got 0 requests", name)
		}
		if gotPaths[before] != "/events" {
			t.Fatalf("%s: path = %q, want /events", name, gotPaths[before])
		}
		if gotAuths[before] != "Bearer "+testKey {
			t.Fatalf("%s: Authorization = %q, want Bearer %s", name, gotAuths[before], testKey)
		}
	}

	checkDelivery(t, "Configure", func() error {
		cfg := Production("checkout").WithCollectorEndpoint(srv.URL).WithSilentErrors(true)
		if err := Configure(cfg); err != nil {
			return err
		}
		ctx := Default().StartEvent(context.Background(), Params{Event: "checkout.request"})
		_ = Default().Finish(ctx, "success")
		if err := Default().Emit(ctx); err != nil {
			return err
		}
		return Default().Shutdown(context.Background())
	})

	checkDelivery(t, "New", func() error {
		cfg := Production("checkout").WithCollectorEndpoint(srv.URL).WithSilentErrors(true)
		l, err := New(cfg)
		if err != nil {
			return err
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "checkout.request"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			return err
		}
		return l.Shutdown(context.Background())
	})

	checkDelivery(t, "NewClient", func() error {
		cfg := Production("checkout").WithCollectorEndpoint(srv.URL).WithSilentErrors(true)
		l, err := NewClient(cfg)
		if err != nil {
			return err
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "checkout.request"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			return err
		}
		return l.Shutdown(context.Background())
	})
}

func TestCollectorBootstrap_PreservesTestAndExplicitSinks(t *testing.T) {
	t.Setenv("LOZA_API_KEY", "lz_sec_live_unused")

	// Test() preset must not install HTTPBatchSink.
	testLogger, err := New(Test().WithCollectorEndpoint("http://127.0.0.1:9308"))
	if err != nil {
		t.Fatalf("New(Test()) error = %v", err)
	}
	if len(testLogger.cfg.Sinks) != 0 {
		t.Fatalf("Test() installed %d sinks, want 0", len(testLogger.cfg.Sinks))
	}

	// Explicit MemorySink must not be replaced by HTTPBatchSink.
	mem, _ := MemorySink()
	memLogger, err := New(Config{
		Service:           "checkout",
		CollectorEndpoint: "http://127.0.0.1:9308",
		Sinks:             []Sink{mem},
	})
	if err != nil {
		t.Fatalf("New(MemorySink) error = %v", err)
	}
	if len(memLogger.cfg.Sinks) != 1 || memLogger.cfg.Sinks[0].Name() != "memory" {
		t.Fatalf("explicit MemorySink was overwritten: %+v", memLogger.cfg.Sinks)
	}

	// Explicit NoopSink must not be replaced by HTTPBatchSink.
	noopLogger, err := New(Config{
		Service:           "checkout",
		CollectorEndpoint: "http://127.0.0.1:9308",
		Sinks:             []Sink{NoopSink()},
	})
	if err != nil {
		t.Fatalf("New(NoopSink) error = %v", err)
	}
	if len(noopLogger.cfg.Sinks) != 1 || noopLogger.cfg.Sinks[0].Name() != "noop" {
		t.Fatalf("explicit NoopSink was overwritten: %+v", noopLogger.cfg.Sinks)
	}
}

func TestStderrDiagnostics_RateLimitFormattingAndRedaction(t *testing.T) {
	const secretKey = "lz_sec_live_super_secret_token"
	t.Setenv("LOZA_API_KEY", secretKey)
	t.Setenv("LOZA_SILENT_ERRORS", "")

	var buf bytes.Buffer
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	diag := newStderrDiagnostics("production", false)
	diag.writer = &buf
	diag.now = func() time.Time { return now }

	// First failure emits immediately and redacts secrets.
	diag.Report(errors.New("httpbatch: unexpected status 401: invalid Bearer " + secretKey))
	first := buf.String()
	if !strings.Contains(first, "[loza-go]") {
		t.Fatalf("expected [loza-go] prefix, got %q", first)
	}
	if !strings.Contains(first, "401") {
		t.Fatalf("expected status 401 in warning, got %q", first)
	}
	if !strings.Contains(first, "LOZA_API_KEY") {
		t.Fatalf("expected LOZA_API_KEY hint, got %q", first)
	}
	if strings.Contains(first, secretKey) {
		t.Fatalf("secret API key leaked into stderr diagnostic: %q", first)
	}

	// Subsequent failures within 30s are suppressed.
	buf.Reset()
	now = now.Add(5 * time.Second)
	diag.Report(errors.New("httpbatch: unexpected status 401: unauthorized"))
	now = now.Add(10 * time.Second)
	diag.Report(errors.New("httpbatch: unexpected status 401: unauthorized"))
	if buf.Len() != 0 {
		t.Fatalf("expected rate-limited suppression within 30s, got %q", buf.String())
	}

	// After 30s from first emission, next failure emits with suppressed count = 2.
	now = now.Add(20 * time.Second) // total 35s since first emission
	diag.Report(errors.New("dial tcp 127.0.0.1:9308: connect: connection refused"))
	second := buf.String()
	if !strings.Contains(second, "2 failures suppressed") {
		t.Fatalf("expected suppressed count in warning, got %q", second)
	}
	if !strings.Contains(second, "collector is running and reachable") {
		t.Fatalf("expected connection hint in warning, got %q", second)
	}
}

func TestStderrDiagnostics_SuppressionConditions(t *testing.T) {
	// 1. Test environment suppresses stderr warnings.
	var buf bytes.Buffer
	testDiag := newStderrDiagnostics("test", false)
	testDiag.writer = &buf
	testDiag.Report(errors.New("httpbatch: unexpected status 401"))
	if buf.Len() != 0 {
		t.Fatalf("expected test environment to suppress stderr warnings, got %q", buf.String())
	}

	// 2. SilentErrors config option suppresses stderr warnings.
	silentDiag := newStderrDiagnostics("production", true)
	silentDiag.writer = &buf
	silentDiag.Report(errors.New("httpbatch: unexpected status 401"))
	if buf.Len() != 0 {
		t.Fatalf("expected SilentErrors=true to suppress stderr warnings, got %q", buf.String())
	}

	// 3. LOZA_SILENT_ERRORS=true env var suppresses stderr warnings.
	t.Setenv("LOZA_SILENT_ERRORS", "true")
	envDiag := newStderrDiagnostics("production", false)
	envDiag.writer = &buf
	envDiag.Report(errors.New("httpbatch: unexpected status 401"))
	if buf.Len() != 0 {
		t.Fatalf("expected LOZA_SILENT_ERRORS=true to suppress stderr warnings, got %q", buf.String())
	}
}

type testErrorStatsHandler struct {
	errCount atomic.Int64
}

func (h *testErrorStatsHandler) OnEmit(_ *Event) {}
func (h *testErrorStatsHandler) OnDrop(_ string) {}
func (h *testErrorStatsHandler) OnError(_ error) { h.errCount.Add(1) }

func TestPipelineNotifyError_FallbackAndCustomHandler(t *testing.T) {
	t.Setenv("LOZA_SILENT_ERRORS", "")

	// Without OnError: falls back to stderrDiagnostics.
	var buf bytes.Buffer
	diag := newStderrDiagnostics("production", false)
	diag.writer = &buf
	p := &Pipeline{
		cfg:         PipelineConfig{},
		diagnostics: diag,
	}
	p.notifyError(errors.New("httpbatch: unexpected status 401: unauthorized"))
	if !strings.Contains(buf.String(), "[loza-go]") {
		t.Fatalf("expected Pipeline.notifyError fallback to emit diagnostic, got %q", buf.String())
	}

	// With custom StatsHandler / OnError: routes to handler without stderr noise.
	buf.Reset()
	handler := &testErrorStatsHandler{}
	p2 := &Pipeline{
		cfg:         PipelineConfig{OnError: handler.OnError},
		diagnostics: diag,
	}
	p2.notifyError(errors.New("httpbatch: unexpected status 401: unauthorized"))
	if handler.errCount.Load() != 1 {
		t.Fatalf("expected custom handler OnError to be called once, got %d", handler.errCount.Load())
	}
	if buf.Len() != 0 {
		t.Fatalf("expected no stderr output when custom handler is set, got %q", buf.String())
	}
}
