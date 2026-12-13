package ingest

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/klauspost/compress/zstd"
)

const parserBenchMaxBodyBytes = 10 << 20 // 10 MiB

var parserBenchEvent = []byte(`{"event_id":"evt_001","event_name":"payment.completed","event_version":"v1","schema_version":"v1","timestamp":"2026-01-01T00:00:00Z","service":"checkout-api","level":"info","outcome":"success","duration_ms":142,"user":{"id":"usr_123","email":"user@example.com"}}`)

func makeBenchArray(n int) []byte {
	events := make([]json.RawMessage, n)
	for i := range events {
		events[i] = json.RawMessage(parserBenchEvent)
	}
	data, _ := json.Marshal(events)
	return data
}

func makeBenchEnvelope(n int) []byte {
	events := make([]json.RawMessage, n)
	for i := range events {
		events[i] = json.RawMessage(parserBenchEvent)
	}
	data, _ := json.Marshal(map[string]any{
		"api_version": "v1",
		"source":      map[string]string{"service": "checkout-api"},
		"events":      events,
	})
	return data
}

func makeBenchNDJSON(n int) []byte {
	var buf bytes.Buffer
	for i := 0; i < n; i++ {
		buf.Write(parserBenchEvent)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func BenchmarkParseEventsSingle(b *testing.B) {
	b.SetBytes(int64(len(parserBenchEvent)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(parserBenchEvent))
		events, err := ParseEvents(req, parserBenchMaxBodyBytes)
		if err != nil || len(events) != 1 {
			b.Fatalf("ParseEvents failed: len=%d err=%v", len(events), err)
		}
	}
}

func BenchmarkParseEventsArray(b *testing.B) {
	data := makeBenchArray(100)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(data))
		events, err := ParseEvents(req, parserBenchMaxBodyBytes)
		if err != nil || len(events) != 100 {
			b.Fatalf("ParseEvents failed: len=%d err=%v", len(events), err)
		}
	}
}

func BenchmarkParseEventsEnvelope(b *testing.B) {
	data := makeBenchEnvelope(100)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(data))
		events, err := ParseEvents(req, parserBenchMaxBodyBytes)
		if err != nil || len(events) != 100 {
			b.Fatalf("ParseEvents failed: len=%d err=%v", len(events), err)
		}
	}
}

func BenchmarkParseEventsNDJSON(b *testing.B) {
	data := makeBenchNDJSON(100)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(data))
		events, err := ParseEvents(req, parserBenchMaxBodyBytes)
		if err != nil || len(events) != 100 {
			b.Fatalf("ParseEvents failed: len=%d err=%v", len(events), err)
		}
	}
}

func BenchmarkParseEventsGzip(b *testing.B) {
	raw := makeBenchArray(100)
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	if _, err := gz.Write(raw); err != nil {
		b.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		b.Fatal(err)
	}
	compressed := gzBuf.Bytes()

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(compressed))
		req.Header.Set("Content-Encoding", "gzip")
		events, err := ParseEvents(req, parserBenchMaxBodyBytes)
		if err != nil || len(events) != 100 {
			b.Fatalf("ParseEvents gzip failed: len=%d err=%v", len(events), err)
		}
	}
}

func BenchmarkParseEventsZstd(b *testing.B) {
	raw := makeBenchArray(100)
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		b.Fatal(err)
	}
	compressed := enc.EncodeAll(raw, nil)
	if err := enc.Close(); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(compressed))
		req.Header.Set("Content-Encoding", "zstd")
		events, err := ParseEvents(req, parserBenchMaxBodyBytes)
		if err != nil || len(events) != 100 {
			b.Fatalf("ParseEvents zstd failed: len=%d err=%v", len(events), err)
		}
	}
}

func BenchmarkParseNDJSON(b *testing.B) {
	data := makeBenchNDJSON(100)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		events, err := ParseNDJSON(data)
		if err != nil || len(events) != 100 {
			b.Fatalf("ParseNDJSON failed: len=%d err=%v", len(events), err)
		}
	}
}
