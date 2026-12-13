package bench

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/klauspost/compress/zstd"
)

// sampleEvent returns a realistic JSON event payload.
func sampleEvent() map[string]any {
	return map[string]any{
		"event_id":       "evt_bench_001",
		"event_name":     "payment.completed",
		"event_version":  "v1",
		"timestamp":      time.Now().UTC().Format(time.RFC3339Nano),
		"service":        "checkout-api",
		"level":          "info",
		"outcome":        "success",
		"kind":           "event",
		"schema_version": "v1",
		"duration_ms":    142,
		"http": map[string]any{
			"method": "POST",
			"path":   "/api/payments",
			"status": 200,
		},
		"user": map[string]any{
			"id":    "usr_abc123",
			"email": "user@example.com",
		},
		"payment": map[string]any{
			"amount":   99.99,
			"currency": "USD",
			"provider": "stripe",
		},
	}
}

// sampleEventJSON returns a pre-serialized JSON event.
func sampleEventJSON() []byte {
	b, _ := json.Marshal(sampleEvent())
	return b
}

func sampleEventBatchJSON(n int) []byte {
	events := make([]map[string]any, n)
	for i := range events {
		events[i] = sampleEvent()
	}
	data, _ := json.Marshal(events)
	return data
}

func sampleEnvelopeJSON(n int) []byte {
	events := make([]json.RawMessage, n)
	ev := sampleEventJSON()
	for i := range events {
		events[i] = json.RawMessage(ev)
	}
	envelope := map[string]any{
		"api_version": "v1",
		"source": map[string]any{
			"service": "checkout-api",
			"env":     "production",
		},
		"events": events,
	}
	data, _ := json.Marshal(envelope)
	return data
}

const benchMaxBodyBytes = 10 << 20 // 10 MiB

func newIngestRequest(body []byte, contentType, contentEncoding string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if contentEncoding != "" {
		req.Header.Set("Content-Encoding", contentEncoding)
	}
	return req
}

// BenchmarkIngestParseEventsJSON measures single-event JSON parsing through ingest.ParseEvents.
func BenchmarkIngestParseEventsJSON(b *testing.B) {
	data := sampleEventJSON()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(data, "application/json", ""), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 1 {
			b.Fatalf("expected 1 event, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsJSONArray measures batch JSON array parsing through ingest.ParseEvents.
func BenchmarkIngestParseEventsJSONArray(b *testing.B) {
	data := sampleEventBatchJSON(100)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(data, "application/json", ""), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 100 {
			b.Fatalf("expected 100 events, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsEnvelope measures ingest envelope parsing through ingest.ParseEvents.
func BenchmarkIngestParseEventsEnvelope(b *testing.B) {
	data := sampleEnvelopeJSON(100)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(data, "application/json", ""), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 100 {
			b.Fatalf("expected 100 events, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsNDJSON measures NDJSON (newline-delimited) parsing through ingest.ParseEvents.
func BenchmarkIngestParseEventsNDJSON(b *testing.B) {
	ev := sampleEventJSON()
	var buf bytes.Buffer
	for i := 0; i < 100; i++ {
		buf.Write(ev)
		buf.WriteByte('\n')
	}
	data := buf.Bytes()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(data, "application/x-ndjson", ""), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 100 {
			b.Fatalf("expected 100 events, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsGzip measures gzip decompression + JSON parsing through ingest.ParseEvents.
func BenchmarkIngestParseEventsGzip(b *testing.B) {
	jsonData := sampleEventBatchJSON(100)

	var gzipBuf bytes.Buffer
	gz := gzip.NewWriter(&gzipBuf)
	if _, err := gz.Write(jsonData); err != nil {
		b.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		b.Fatal(err)
	}
	compressed := gzipBuf.Bytes()

	b.SetBytes(int64(len(jsonData)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(compressed, "application/json", "gzip"), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 100 {
			b.Fatalf("expected 100 events, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsZstd measures zstd decompression + JSON parsing through ingest.ParseEvents.
func BenchmarkIngestParseEventsZstd(b *testing.B) {
	jsonData := sampleEventBatchJSON(100)

	enc, err := zstd.NewWriter(nil)
	if err != nil {
		b.Fatal(err)
	}
	compressed := enc.EncodeAll(jsonData, nil)
	if err := enc.Close(); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(jsonData)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(compressed, "application/json", "zstd"), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 100 {
			b.Fatalf("expected 100 events, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsSingleSmall measures parsing a minimal event through ingest.ParseEvents.
func BenchmarkIngestParseEventsSingleSmall(b *testing.B) {
	data := []byte(`{"event_name":"heartbeat","service":"test","timestamp":"2026-01-01T00:00:00Z"}`)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(data, "application/json", ""), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 1 {
			b.Fatalf("expected 1 event, got %d", len(events))
		}
	}
}

// BenchmarkIngestParseEventsLarge measures parsing a large event with many attributes through ingest.ParseEvents.
func BenchmarkIngestParseEventsLarge(b *testing.B) {
	evt := sampleEvent()
	for j := 0; j < 50; j++ {
		evt[fmt.Sprintf("attr_%d", j)] = fmt.Sprintf("value_%d", j)
	}
	data, _ := json.Marshal(evt)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ingest.ParseEvents(newIngestRequest(data, "application/json", ""), benchMaxBodyBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 1 {
			b.Fatalf("expected 1 event, got %d", len(events))
		}
	}
}
