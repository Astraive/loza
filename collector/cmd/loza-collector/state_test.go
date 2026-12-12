package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"golang.org/x/time/rate"
)

type noopIngestSink struct {
	count atomic.Int64
}

func (n *noopIngestSink) Name() string { return "noop" }

func (n *noopIngestSink) WriteEvent(_ context.Context, _ []byte, _ *collectorevent.Event) error {
	n.count.Add(1)
	return nil
}

func (n *noopIngestSink) Flush(_ context.Context) error { return nil }
func (n *noopIngestSink) Close(_ context.Context) error { return nil }

var _ collectorevent.Sink = (*noopIngestSink)(nil)

// TestEffectiveDiskHealthyDiskFullWithoutSinkErrors reproduces MASS-0127: a
// disk-full signal (mirroring the OnDiskFull callback, which only flips
// diskHealthy to false) must be reported as unhealthy even when no sink/DLQ
// write error was recorded. Before the fix, effectiveDiskHealthy fell back to
// "sinkWriteErrors == 0" and reported a full disk as healthy, keeping
// isReady() and the readiness metric green.
func TestEffectiveDiskHealthyDiskFullWithoutSinkErrors(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	// Healthy baseline: disk is fine and there are no sink write errors.
	if !state.effectiveDiskHealthy() {
		t.Fatal("expected effectiveDiskHealthy to be true before disk-full signal")
	}
	if !state.isReady() {
		t.Fatal("expected isReady to be true before disk-full signal")
	}

	// Simulate OnDiskFull: only diskHealthy flips, sinkWriteErrors stays at 0.
	state.diskHealthy.Store(false)
	if state.metrics.sinkWriteErrors.Load() != 0 {
		t.Fatalf("test precondition violated: sinkWriteErrors = %d, want 0", state.metrics.sinkWriteErrors.Load())
	}

	if state.effectiveDiskHealthy() {
		t.Fatal("expected effectiveDiskHealthy to be false after disk-full signal with no sink write errors")
	}
	if state.isReady() {
		t.Fatal("expected isReady to be false after disk-full signal with no sink write errors")
	}
}

// TestEffectiveSinkHealthyStillUsesSinkErrors guards the adjacent sink-health
// path: sink write errors must still drive sink health, and disk health must
// depend only on diskHealthy rather than on the shared error counter.
func TestEffectiveSinkHealthyStillUsesSinkErrors(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	state.sinkHealthy.Store(false)
	state.diskHealthy.Store(true)

	state.metrics.sinkWriteErrors.Add(1)
	if state.effectiveSinkHealthy() {
		t.Fatal("expected effectiveSinkHealthy to be false when sinkWriteErrors > 0")
	}
	// A sink write error alone must not flip disk health.
	if !state.effectiveDiskHealthy() {
		t.Fatal("expected effectiveDiskHealthy to remain true when only sinkWriteErrors > 0")
	}
}

func TestConfigDirectStructInitFallback(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.schemaSchemaVersion = "v-direct"
	state := &collectorState{cfg: cfg}

	got := state.config()
	if got == nil {
		t.Fatal("config() returned nil for direct struct init")
	}
	if got.schemaSchemaVersion != "v-direct" {
		t.Fatalf("schemaSchemaVersion = %q, want v-direct", got.schemaSchemaVersion)
	}

	// After setConfig, subsequent calls return the published immutable pointer.
	cfg2 := cfg
	cfg2.schemaSchemaVersion = "v-published"
	state.setConfig(cfg2)

	p1 := state.config()
	p2 := state.config()
	if p1 != p2 {
		t.Fatal("expected lock-free config() to return the same immutable pointer")
	}
	if p1.schemaSchemaVersion != "v-published" {
		t.Fatalf("schemaSchemaVersion = %q, want v-published", p1.schemaSchemaVersion)
	}
	if got.schemaSchemaVersion != "v-direct" {
		t.Fatalf("earlier snapshot mutated: got %q, want v-direct", got.schemaSchemaVersion)
	}
}

func TestConcurrentIngestWithReloadAndShutdown(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "loza.yaml")
	writeConfig := func() {
		t.Helper()
		contents := "version: \"1\"\n" +
			"collector:\n" +
			"  addr: \"127.0.0.1:0\"\n" +
			"rate_limit:\n" +
			"  enabled: false\n" +
			"reliability:\n" +
			"  mode: direct\n" +
			"schema_governance:\n" +
			"  mode: off\n"
		if err := os.WriteFile(cfgPath, []byte(contents), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
	}
	writeConfig()

	cfg, err := loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.reliabilityMode = "direct"

	sink := &noopIngestSink{}
	state := &collectorState{
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Inf, 0),
	}
	state.setConfig(cfg)
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.diskHealthy.Store(true)

	const workers = 8
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := `{"event_id":"evt-1","timestamp":"2026-01-01T00:00:00Z","service":"test","level":"info","message":"hello"}`
			for {
				select {
				case <-stop:
					return
				default:
				}
				if id%2 == 0 {
					rec := httptest.NewRecorder()
					req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(payload))
					req.Header.Set("Content-Type", "application/json")
					state.handleIngest(rec, req)
				} else {
					_, _ = state.handleIngestBatch(context.Background(), [][]byte{[]byte(payload)})
				}
			}
		}(i)
	}

	// Trigger concurrent SIGHUP reloads that nil and recreate s.processor.
	for i := 0; i < 20; i++ {
		writeConfig()
		if err := reloadCollectorState(state); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("reload %d failed: %v", i, err)
		}
	}

	// Tear down the processor while workers are still running.
	state.closeReliability()

	close(stop)
	wg.Wait()

	if sink.count.Load() == 0 {
		t.Fatal("expected concurrent ingest workers to deliver at least one event before shutdown")
	}

	// After shutdown, direct ingest must cleanly reject with pipeline_not_initialized.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-after","timestamp":"2026-01-01T00:00:00Z","schema_version":"v1","event_version":"v1","service":"test","level":"info","message":"bye"}`))
	req.Header.Set("Content-Type", "application/json")
	state.handleIngest(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("post-shutdown status = %d, want %d (body=%s)", rec.Code, http.StatusServiceUnavailable, rec.Body.String())
	}
}

func BenchmarkCollectorStateConfig(b *testing.B) {
	state := &collectorState{}
	state.setConfig(testCollectorConfig())

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			cfg := state.config()
			if cfg.maxBodyBytes < 0 {
				b.Fatal("unexpected negative maxBodyBytes")
			}
		}
	})
}

func BenchmarkEnsureProcessorFastPath(b *testing.B) {
	state := &collectorState{
		ingestSink: &noopIngestSink{},
	}
	state.setConfig(testCollectorConfig())
	if err := state.ensureProcessor(); err != nil {
		b.Fatalf("ensureProcessor: %v", err)
	}
	defer state.closeReliability()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := state.ensureProcessor(); err != nil {
				b.Fatalf("ensureProcessor: %v", err)
			}
		}
	})
}
