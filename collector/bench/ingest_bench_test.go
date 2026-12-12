package bench

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/processing"
	"github.com/astraive/loza/collector/internal/validation"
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

// BenchmarkIngestParseJSON measures single-event JSON parsing throughput.
func BenchmarkIngestParseJSON(b *testing.B) {
	data := sampleEventJSON()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var evt map[string]any
		if err := json.Unmarshal(data, &evt); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkIngestParseJSONArray measures batch JSON array parsing.
func BenchmarkIngestParseJSONArray(b *testing.B) {
	events := make([]map[string]any, 100)
	for i := range events {
		events[i] = sampleEvent()
	}
	data, _ := json.Marshal(events)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var batch []map[string]any
		if err := json.Unmarshal(data, &batch); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkIngestParseNDJSON measures NDJSON (newline-delimited) parsing.
func BenchmarkIngestParseNDJSON(b *testing.B) {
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
		dec := json.NewDecoder(bytes.NewReader(data))
		count := 0
		for {
			var evt map[string]any
			if err := dec.Decode(&evt); err != nil {
				if err == io.EOF {
					break
				}
				b.Fatal(err)
			}
			count++
		}
	}
}

// BenchmarkIngestParseGzip measures gzip decompression + JSON parsing.
func BenchmarkIngestParseGzip(b *testing.B) {
	events := make([]map[string]any, 100)
	for i := range events {
		events[i] = sampleEvent()
	}
	jsonData, _ := json.Marshal(events)

	var gzipBuf bytes.Buffer
	gz := gzip.NewWriter(&gzipBuf)
	_, _ = gz.Write(jsonData)
	gz.Close()
	compressed := gzipBuf.Bytes()

	b.SetBytes(int64(len(jsonData)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		gr, err := gzip.NewReader(bytes.NewReader(compressed))
		if err != nil {
			b.Fatal(err)
		}
		decompressed, err := io.ReadAll(gr)
		gr.Close()
		if err != nil {
			b.Fatal(err)
		}
		var batch []map[string]any
		if err := json.Unmarshal(decompressed, &batch); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkIngestParseSingleSmall measures parsing a minimal event.
func BenchmarkIngestParseSingleSmall(b *testing.B) {
	data := []byte(`{"event_name":"heartbeat","service":"test","timestamp":"2026-01-01T00:00:00Z"}`)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var evt map[string]any
		_ = json.Unmarshal(data, &evt)
	}
}

// BenchmarkIngestParseLarge measures parsing a large event with many attributes.
func BenchmarkIngestParseLarge(b *testing.B) {
	evt := sampleEvent()
	for j := 0; j < 50; j++ {
		evt[fmt.Sprintf("attr_%d", j)] = fmt.Sprintf("value_%d", j)
	}
	data, _ := json.Marshal(evt)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var parsed map[string]any
		_ = json.Unmarshal(data, &parsed)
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
