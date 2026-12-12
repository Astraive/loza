package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/time/rate"

	collectorevent "github.com/astraive/loza/collector/internal/event"
)

// latencySink is a thread-safe test sink that simulates I/O latency and tracks
// concurrent in-flight writes.
type latencySink struct {
	delay       time.Duration
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	written     atomic.Int64
}

func (s *latencySink) Name() string { return "latency" }

func (s *latencySink) WriteEvent(ctx context.Context, _ []byte, _ *collectorevent.Event) error {
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxInFlight.Load()
		if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.inFlight.Add(-1)

	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.written.Add(1)
	return nil
}

func (s *latencySink) Flush(_ context.Context) error { return nil }
func (s *latencySink) Close(_ context.Context) error { return nil }

func newDirectIngestBenchState(delay time.Duration) (*collectorState, *latencySink) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "direct"
	cfg.rateLimitEnabled = false
	cfg.schemaMode = "off"
	cfg.dedupeEnabled = false
	cfg.maxInflightRequests = 0

	sink := &latencySink{delay: delay}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	return state, sink
}

type scalingResult struct {
	workers     int
	totalEvents int
	elapsed     time.Duration
	eventsPerS  float64
	p50         time.Duration
	p99         time.Duration
	maxInFlight int64
}

func percentileDuration(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func runHandleIngestScaling(tb testing.TB, workers, eventsPerWorker int, sinkDelay time.Duration) scalingResult {
	tb.Helper()

	state, sink := newDirectIngestBenchState(sinkDelay)
	if err := state.ensureProcessor(); err != nil {
		tb.Fatalf("ensureProcessor: %v", err)
	}
	defer state.closeReliability()

	payload := []byte(`{"event_id":"evt-bench","event":"bench","service":"api","timestamp":"2026-01-01T00:00:00Z"}`)
	total := workers * eventsPerWorker
	latencies := make([]time.Duration, total)

	startGate := make(chan struct{})
	var wg sync.WaitGroup
	var errCount atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			base := workerID * eventsPerWorker
			<-startGate
			for i := 0; i < eventsPerWorker; i++ {
				req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(payload))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				t0 := time.Now()
				state.handleIngest(rec, req)
				latencies[base+i] = time.Since(t0)
				if rec.Code != http.StatusAccepted {
					errCount.Add(1)
				}
			}
		}(w)
	}

	tStart := time.Now()
	close(startGate)
	wg.Wait()
	elapsed := time.Since(tStart)

	if n := errCount.Load(); n > 0 {
		tb.Fatalf("workers=%d: %d/%d requests did not return 202 Accepted", workers, n, total)
	}
	if got := sink.written.Load(); got != int64(total) {
		tb.Fatalf("workers=%d: sink wrote %d events, want %d", workers, got, total)
	}

	slices.Sort(latencies)
	return scalingResult{
		workers:     workers,
		totalEvents: total,
		elapsed:     elapsed,
		eventsPerS:  float64(total) / elapsed.Seconds(),
		p50:         percentileDuration(latencies, 0.50),
		p99:         percentileDuration(latencies, 0.99),
		maxInFlight: sink.maxInFlight.Load(),
	}
}

// TestHandleIngestDirectModeScalesConcurrently verifies that steady-state
// direct-mode ingestion acquires only a read lock on processorMu so concurrent
// requests execute Processor.Process in parallel rather than serializing behind
// an exclusive lock in ensureProcessor.
func TestHandleIngestDirectModeScalesConcurrently(t *testing.T) {
	const sinkDelay = 2 * time.Millisecond

	res1 := runHandleIngestScaling(t, 1, 20, sinkDelay)
	res32 := runHandleIngestScaling(t, 32, 10, sinkDelay)

	t.Logf("workers=1  events/s=%.1f p50=%s p99=%s max_in_flight=%d",
		res1.eventsPerS, res1.p50, res1.p99, res1.maxInFlight)
	t.Logf("workers=32 events/s=%.1f p50=%s p99=%s max_in_flight=%d",
		res32.eventsPerS, res32.p50, res32.p99, res32.maxInFlight)

	if res32.maxInFlight < 8 {
		t.Fatalf("direct-mode ingest did not run concurrently: workers=32 max_in_flight=%d (want >= 8)", res32.maxInFlight)
	}
	speedup := res32.eventsPerS / res1.eventsPerS
	if speedup < 4.0 {
		t.Fatalf("direct-mode ingest throughput did not scale: workers=1 %.1f events/s, workers=32 %.1f events/s (speedup=%.2fx, want >= 4.0x)",
			res1.eventsPerS, res32.eventsPerS, speedup)
	}
}

// BenchmarkHandleIngestDirectModeConcurrent benchmarks handleIngest in direct
// mode against a simulated 2ms latency sink across 1 to 32 concurrent workers.
func BenchmarkHandleIngestDirectModeConcurrent(b *testing.B) {
	const sinkDelay = 2 * time.Millisecond
	payload := []byte(`{"event_id":"evt-bench","event":"bench","service":"api","timestamp":"2026-01-01T00:00:00Z"}`)

	for _, workers := range []int{1, 4, 8, 16, 32} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			state, sink := newDirectIngestBenchState(sinkDelay)
			if err := state.ensureProcessor(); err != nil {
				b.Fatalf("ensureProcessor: %v", err)
			}
			defer state.closeReliability()

			var mu sync.Mutex
			latencies := make([]time.Duration, 0, b.N)

			var nextIdx atomic.Int64
			var errCount atomic.Int64

			b.ResetTimer()
			tStart := time.Now()
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					localLat := make([]time.Duration, 0, 64)
					for {
						if int(nextIdx.Add(1)) > b.N {
							break
						}
						req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(payload))
						req.Header.Set("Content-Type", "application/json")
						rec := httptest.NewRecorder()
						t0 := time.Now()
						state.handleIngest(rec, req)
						localLat = append(localLat, time.Since(t0))
						if rec.Code != http.StatusAccepted {
							errCount.Add(1)
						}
					}
					mu.Lock()
					latencies = append(latencies, localLat...)
					mu.Unlock()
				}()
			}
			wg.Wait()
			elapsed := time.Since(tStart)
			b.StopTimer()

			if n := errCount.Load(); n > 0 {
				b.Fatalf("workers=%d: %d/%d requests failed", workers, n, b.N)
			}

			slices.Sort(latencies)
			p50 := percentileDuration(latencies, 0.50)
			p99 := percentileDuration(latencies, 0.99)
			eventsPerSec := float64(b.N) / elapsed.Seconds()

			b.ReportMetric(eventsPerSec, "events/s")
			b.ReportMetric(float64(p50)/float64(time.Millisecond), "p50-ms")
			b.ReportMetric(float64(p99)/float64(time.Millisecond), "p99-ms")
			b.ReportMetric(float64(sink.maxInFlight.Load()), "max-in-flight")
		})
	}
}

func writeDirectReloadConfig(t *testing.T, path, version string) {
	t.Helper()
	contents := "version: \"1\"\n" +
		"collector:\n" +
		"  addr: \"127.0.0.1:0\"\n" +
		"auth:\n" +
		"  enabled: false\n" +
		"rate_limit:\n" +
		"  enabled: false\n" +
		"reliability:\n" +
		"  mode: \"direct\"\n" +
		"schema_governance:\n" +
		"  mode: \"off\"\n" +
		"  schema_version: \"" + version + "\"\n" +
		"  event_version: \"" + version + "\"\n"
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
}

// TestIngestConcurrentWithReloadAndSchemaPublish exercises concurrent
// handleIngest and handleIngestBatch calls alongside reloadCollectorState and
// handleSchemaPublish (both of which close and nil state.processor under
// processorMu.Lock()). Under -race this verifies zero data races and zero nil
// processor panics.
func TestIngestConcurrentWithReloadAndSchemaPublish(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "loza.yaml")
	writeDirectReloadConfig(t, cfgPath, "v1")

	cfg, err := loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.schemaRegistryFile = ""

	sink := &latencySink{delay: 50 * time.Microsecond}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Inf, 0),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	defer state.closeReliability()

	payload := []byte(`{"event_id":"evt-race","event":"race","service":"api","timestamp":"2026-01-01T00:00:00Z"}`)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Concurrent handleIngest workers.
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(payload))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				state.handleIngest(rec, req)
				if rec.Code != http.StatusAccepted {
					t.Errorf("handleIngest returned status %d: %s", rec.Code, rec.Body.String())
					return
				}
			}
		}()
	}

	// Concurrent handleIngestBatch workers.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			batch := [][]byte{payload, payload}
			for {
				select {
				case <-stop:
					return
				default:
				}
				accepted, err := state.handleIngestBatch(context.Background(), batch)
				if err != nil {
					t.Errorf("handleIngestBatch returned error: %v", err)
					return
				}
				if accepted != len(batch) {
					t.Errorf("handleIngestBatch accepted %d, want %d", accepted, len(batch))
					return
				}
			}
		}()
	}

	// Concurrent schema publish worker.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			rec := publishSchemaEntry(state, "v1", fmt.Sprintf("ev-%d", i%5), []string{"event"})
			if rec.Code != http.StatusOK {
				t.Errorf("handleSchemaPublish returned status %d: %s", rec.Code, rec.Body.String())
				return
			}
		}
	}()

	// Drive config reloads on the main goroutine.
	for i := 0; i < 30; i++ {
		version := "v1"
		if i%2 == 1 {
			version = "v2"
		}
		writeDirectReloadConfig(t, cfgPath, version)
		if err := reloadCollectorState(state); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("reloadCollectorState %d: %v", i, err)
		}
	}

	close(stop)
	wg.Wait()

	if sink.written.Load() == 0 {
		t.Fatal("expected at least one event written during concurrent reload/schema publish test")
	}
}

// TestIngestConcurrentWithTeardown exercises concurrent handleIngest,
// handleIngestBatch, and processSpoolEvent calls while closeReliability runs.
// Under -race this verifies zero data races, zero nil panics, and no processor
// resurrection after teardown.
func TestIngestConcurrentWithTeardown(t *testing.T) {
	state, _ := newDirectIngestBenchState(50 * time.Microsecond)
	if err := state.ensureProcessor(); err != nil {
		t.Fatalf("ensureProcessor: %v", err)
	}

	payload := []byte(`{"event_id":"evt-teardown","event":"teardown","service":"api","timestamp":"2026-01-01T00:00:00Z"}`)

	start := make(chan struct{})
	var wg sync.WaitGroup

	// Concurrent handleIngest workers.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 100; j++ {
				req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(payload))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				state.handleIngest(rec, req)
				if rec.Code != http.StatusAccepted && rec.Code != http.StatusServiceUnavailable {
					t.Errorf("unexpected status during teardown: %d (%s)", rec.Code, rec.Body.String())
					return
				}
			}
		}()
	}

	// Concurrent handleIngestBatch workers.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			batch := [][]byte{payload}
			for j := 0; j < 100; j++ {
				if _, err := state.handleIngestBatch(context.Background(), batch); err != nil {
					t.Errorf("unexpected handleIngestBatch error during teardown: %v", err)
					return
				}
			}
		}()
	}

	// Concurrent processSpoolEvent workers.
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 100; j++ {
				state.processSpoolEvent(spoolDelivery{payload: payload})
			}
		}()
	}

	// Teardown goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		time.Sleep(time.Millisecond)
		state.closeReliability()
	}()

	close(start)
	wg.Wait()

	// After teardown, processor must remain closed and nil.
	if err := state.ensureProcessor(); !errors.Is(err, errProcessorClosed) {
		t.Fatalf("ensureProcessor after teardown: got %v, want errProcessorClosed", err)
	}
	if _, err := state.processWithProcessor(context.Background(), payload); !errors.Is(err, errProcessorClosed) {
		t.Fatalf("processWithProcessor after teardown: got %v, want errProcessorClosed", err)
	}
	state.processorMu.RLock()
	proc := state.processor
	closed := state.processorClosed
	state.processorMu.RUnlock()
	if !closed || proc != nil {
		t.Fatalf("after teardown: processorClosed=%v processor=%v, want true and nil", closed, proc)
	}
}
