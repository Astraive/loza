package bench

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/processing"
	"github.com/astraive/loza/collector/internal/validation"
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

type noopSink struct{}

func (noopSink) Name() string                                                    { return "noop" }
func (noopSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error { return nil }
func (noopSink) Flush(context.Context) error                                     { return nil }
func (noopSink) Close(context.Context) error                                     { return nil }

var defaultBenchPrivacyBlocklist = []string{
	"password", "passwd", "secret", "token", "api_key", "apikey",
	"authorization", "cookie", "set-cookie", "private_key",
	"access_token", "refresh_token", "session",
}

func newBenchProcessor(b *testing.B) *processing.Processor {
	b.Helper()
	p, err := processing.New(processing.Config{
		Schema: processing.SchemaConfig{
			Mode:          "off",
			SchemaVersion: "v1",
			EventVersion:  "v1",
		},
		Privacy: processing.PrivacyConfig{
			Mode:       "warn",
			Blocklist:  defaultBenchPrivacyBlocklist,
			SecretScan: true,
		},
	}, noopSink{}, nil, nil, nil)
	if err != nil {
		b.Fatalf("new processor: %v", err)
	}
	return p
}

// BenchmarkIngestEndToEndStandard measures the shared ParsedEvent pipeline
// (ParseEvents -> ParseEventObject -> ExtractStringPathFromMap -> ProcessParsed)
// on a standard event under default schema_governance.mode=off and privacy.mode=warn.
func BenchmarkIngestEndToEndStandard(b *testing.B) {
	p := newBenchProcessor(b)
	defer func() { _ = p.Close() }()

	raw := sampleEventJSON()
	envelope, _ := json.Marshal(map[string]any{
		"api_version": "v1",
		"events":      []json.RawMessage{json.RawMessage(raw)},
	})
	ctx := context.Background()

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(envelope))
		req.Header.Set("Content-Type", "application/json")
		events, err := ingest.ParseEvents(req, 1<<20)
		if err != nil || len(events) != 1 {
			b.Fatalf("parse events: len=%d err=%v", len(events), err)
		}
		ev, err := processing.ParseEventObject(events[0])
		if err != nil {
			b.Fatalf("parse object: %v", err)
		}
		_, _ = validation.ExtractStringPathFromMap(ev.Data, "event_id")
		res := p.ProcessParsed(ctx, ev)
		if !res.Accepted || res.Err != nil {
			b.Fatalf("process parsed: %+v", res)
		}
	}
}

// BenchmarkIngestEndToEndLarge measures the shared ParsedEvent pipeline on a
// large event with 50+ attributes under default collector settings.
func BenchmarkIngestEndToEndLarge(b *testing.B) {
	p := newBenchProcessor(b)
	defer func() { _ = p.Close() }()

	evt := sampleEvent()
	for j := 0; j < 50; j++ {
		evt[fmt.Sprintf("attr_%d", j)] = fmt.Sprintf("value_%d", j)
	}
	raw, _ := json.Marshal(evt)
	envelope, _ := json.Marshal(map[string]any{
		"api_version": "v1",
		"events":      []json.RawMessage{json.RawMessage(raw)},
	})
	ctx := context.Background()

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(envelope))
		req.Header.Set("Content-Type", "application/json")
		events, err := ingest.ParseEvents(req, 1<<20)
		if err != nil || len(events) != 1 {
			b.Fatalf("parse events: len=%d err=%v", len(events), err)
		}
		ev, err := processing.ParseEventObject(events[0])
		if err != nil {
			b.Fatalf("parse object: %v", err)
		}
		_, _ = validation.ExtractStringPathFromMap(ev.Data, "event_id")
		res := p.ProcessParsed(ctx, ev)
		if !res.Accepted || res.Err != nil {
			b.Fatalf("process parsed: %+v", res)
		}
	}
}

// BenchmarkIngestEndToEndNDJSON measures a 100-event NDJSON batch through
// ParseEvents fast-path and ProcessParsed.
func BenchmarkIngestEndToEndNDJSON(b *testing.B) {
	p := newBenchProcessor(b)
	defer func() { _ = p.Close() }()

	raw := sampleEventJSON()
	var buf bytes.Buffer
	for i := 0; i < 100; i++ {
		buf.Write(raw)
		buf.WriteByte('\n')
	}
	data := buf.Bytes()
	ctx := context.Background()

	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(data))
		req.Header.Set("Content-Type", "application/x-ndjson")
		events, err := ingest.ParseEvents(req, 4<<20)
		if err != nil || len(events) != 100 {
			b.Fatalf("parse ndjson: len=%d err=%v", len(events), err)
		}
		for _, item := range events {
			ev, err := processing.ParseEventObject(item)
			if err != nil {
				b.Fatalf("parse object: %v", err)
			}
			_, _ = validation.ExtractStringPathFromMap(ev.Data, "event_id")
			res := p.ProcessParsed(ctx, ev)
			if !res.Accepted || res.Err != nil {
				b.Fatalf("process parsed: %+v", res)
			}
		}
	}
}

// BenchmarkIngestEndToEndRedacted measures the single-marshal path when a
// sensitive field triggers processor redaction.
func BenchmarkIngestEndToEndRedacted(b *testing.B) {
	p := newBenchProcessor(b)
	defer func() { _ = p.Close() }()

	evt := sampleEvent()
	evt["password"] = "super-secret-value"
	raw, _ := json.Marshal(evt)
	ctx := context.Background()

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ev, err := processing.ParseEventObject(raw)
		if err != nil {
			b.Fatalf("parse object: %v", err)
		}
		_, _ = validation.ExtractStringPathFromMap(ev.Data, "event_id")
		res := p.ProcessParsed(ctx, ev)
		if !res.Accepted || res.Err != nil {
			b.Fatalf("process parsed: %+v", res)
		}
	}
}
