package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"golang.org/x/time/rate"
)

type discardSink struct{}

func (discardSink) Name() string                                                    { return "discard" }
func (discardSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error { return nil }
func (discardSink) Flush(context.Context) error                                     { return nil }
func (discardSink) Close(context.Context) error                                     { return nil }

func buildBenchmarkEvent(i int) []byte {
	ev := map[string]any{
		"schema_version": "v1",
		"event_version":  "v1",
		"event_id":       fmt.Sprintf("evt-%06d", i),
		"timestamp":      "2026-12-11T12:00:00Z",
		"service":        "checkout-api",
		"event":          "order.created",
		"kind":           "http",
		"level":          "info",
		"outcome":        "success",
		"method":         "POST",
		"route":          "/v1/orders",
		"status_code":    201,
		"duration_ms":    42,
		"attrs": map[string]any{
			"order_id": fmt.Sprintf("ord-%06d", i),
			"currency": "USD",
			"items":    3,
			"region":   "us-west-2",
		},
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		panic(err)
	}
	return raw
}

func buildBenchmarkEnvelopeBody(count int) []byte {
	events := make([]json.RawMessage, count)
	for i := 0; i < count; i++ {
		events[i] = json.RawMessage(buildBenchmarkEvent(i))
	}
	body, err := json.Marshal(map[string]any{
		"api_version": "v1",
		"source": map[string]any{
			"sdk":     "loza-go",
			"version": "1.0.0",
			"service": "checkout-api",
		},
		"events": events,
	})
	if err != nil {
		panic(err)
	}
	return body
}

func newBenchmarkCollectorState(b *testing.B, maxEvents int) *collectorState {
	b.Helper()
	cfg := testCollectorConfig()
	cfg.rateLimitEnabled = false
	cfg.maxEventsPerRequest = maxEvents
	cfg.maxBodyBytes = 64 * 1024 * 1024
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  discardSink{},
		rateLimiter: rate.NewLimiter(rate.Inf, 1),
	}
	state.ready.Store(true)
	if err := state.ensureProcessor(); err != nil {
		b.Fatalf("ensureProcessor: %v", err)
	}
	b.Cleanup(func() {
		if state.processor != nil {
			_ = state.processor.Close()
		}
	})
	return state
}

func BenchmarkDirectIngestHTTP(b *testing.B) {
	for _, batchSize := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			state := newBenchmarkCollectorState(b, batchSize)
			body := buildBenchmarkEnvelopeBody(batchSize)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				state.handleIngest(rec, req)
				if rec.Code != http.StatusAccepted {
					b.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
				}
			}
		})
	}
}

func BenchmarkDirectIngestBatch(b *testing.B) {
	for _, batchSize := range []int{1000, 5000} {
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			state := newBenchmarkCollectorState(b, batchSize)
			rawEvents := make([][]byte, batchSize)
			for i := 0; i < batchSize; i++ {
				rawEvents[i] = buildBenchmarkEvent(i)
			}
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				resp, err := state.handleIngestBatch(ctx, rawEvents)
				if err != nil {
					b.Fatalf("handleIngestBatch: %v", err)
				}
				if resp.Accepted != batchSize {
					b.Fatalf("expected %d accepted, got %d", batchSize, resp.Accepted)
				}
			}
		})
	}
}
