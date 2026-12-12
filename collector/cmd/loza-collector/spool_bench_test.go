package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"golang.org/x/time/rate"
)

type noopSink struct{}

func (noopSink) Name() string                                                          { return "noop" }
func (noopSink) WriteEvent(_ context.Context, _ []byte, _ *collectorevent.Event) error { return nil }
func (noopSink) Flush(_ context.Context) error                                         { return nil }
func (noopSink) Close(_ context.Context) error                                         { return nil }

func buildNDJSONBatch(n int) []byte {
	var buf bytes.Buffer
	buf.Grow(n * 96)
	for i := 0; i < n; i++ {
		fmt.Fprintf(&buf, "{\"event_id\":\"bench-%d\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"event\":\"spool_bench\",\"seq\":%d}\n", i, i)
	}
	return buf.Bytes()
}

func benchmarkSpoolBatchIngest(b *testing.B, batchSize int) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.schemaMode = "off"
	cfg.spoolDir = b.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024 * 1024
	cfg.maxBodyBytes = 64 * 1024 * 1024
	cfg.maxEventsPerRequest = batchSize + 100
	cfg.maxInflightEvents = batchSize * 10
	cfg.maxQueueBytes = 256 * 1024 * 1024
	cfg.deliveryQueueSize = max(4096, batchSize*2)
	cfg.spoolFsync = true
	cfg.rateLimitEnabled = false

	state := &collectorState{
		cfg:          cfg,
		ingestSink:   noopSink{},
		rateLimiter:  rate.NewLimiter(rate.Inf, 0),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		b.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	payload := buildNDJSONBatch(batchSize)
	fsyncsBefore := state.spoolFsyncs.Load()
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()

	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/x-ndjson")
		state.handleIngest(rec, req)
		if rec.Code != http.StatusAccepted {
			b.Fatalf("ingest status = %d, want 202: %s", rec.Code, rec.Body.String())
		}
	}

	elapsed := time.Since(start)
	b.StopTimer()
	fsyncsAfter := state.spoolFsyncs.Load()
	if b.N > 0 {
		b.ReportMetric(float64(fsyncsAfter-fsyncsBefore)/float64(b.N), "fsyncs/batch")
	}
	if elapsed > 0 {
		eventsPerSec := float64(b.N*batchSize) / elapsed.Seconds()
		b.ReportMetric(eventsPerSec, "events/s")
	}
}

func BenchmarkSpoolBatchIngest1000(b *testing.B) {
	benchmarkSpoolBatchIngest(b, 1000)
}

func BenchmarkSpoolBatchIngest5000(b *testing.B) {
	benchmarkSpoolBatchIngest(b, 5000)
}
