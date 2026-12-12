package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInjectAndExtractHTTPHeaders(t *testing.T) {
	req := httptest.NewRequest("GET", "http://example.com", nil)
	cfg := Test().WithService("svc")
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	ctx := l.StartEvent(req.Context(), Params{
		Event:     "http.request",
		RequestID: "req-1",
		TraceID:   "trace-1",
		SpanID:    "span-1",
	})
	req = req.WithContext(ctx)

	InjectHTTPHeaders(req)
	if got := req.Header.Get("X-Request-ID"); got != "req-1" {
		t.Fatalf("request id mismatch: %q", got)
	}
	if got := req.Header.Get("X-Trace-ID"); got != "trace-1" {
		t.Fatalf("trace id mismatch: %q", got)
	}
	if got := req.Header.Get("X-Span-ID"); got != "span-1" {
		t.Fatalf("span id mismatch: %q", got)
	}

	attrs := ExtractHTTPHeaders(req)
	if len(attrs) != 3 {
		t.Fatalf("expected 3 attrs, got %d", len(attrs))
	}
}

func TestInjectHTTPHeaderCarrierCreatesHeader(t *testing.T) {
	cfg := Test().WithService("svc")
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	ctx := l.StartEvent(context.Background(), Params{
		Event:     "http.request",
		RequestID: "req-1",
		TraceID:   "03030303030303030303030303030303",
		SpanID:    "0404040404040404",
	})

	header := InjectHTTPHeaderCarrier(ctx, nil)
	if got := header.Get("X-Request-ID"); got != "req-1" {
		t.Fatalf("request id mismatch: %q", got)
	}
	if got := header.Get("X-Trace-ID"); got != "03030303030303030303030303030303" {
		t.Fatalf("trace id mismatch: %q", got)
	}
	if got := header.Get("X-Span-ID"); got != "0404040404040404" {
		t.Fatalf("span id mismatch: %q", got)
	}
	wantTraceparent := "00-03030303030303030303030303030303-0404040404040404-01"
	if got := header.Get("traceparent"); got != wantTraceparent {
		t.Fatalf("traceparent = %q, want %q", got, wantTraceparent)
	}
}

func TestExtractHTTPHeaderAttrsTraceparentFallback(t *testing.T) {
	header := make(http.Header)
	header.Set("traceparent", "00-01010101010101010101010101010101-0202020202020202-01")

	attrs := ExtractHTTPHeaderAttrs(header)
	if len(attrs) != 2 {
		t.Fatalf("expected 2 attrs from traceparent fallback, got %d", len(attrs))
	}

	gotTrace := ""
	gotSpan := ""
	for _, a := range attrs {
		if a.Key == "trace_id" {
			gotTrace = a.Value.(string)
		}
		if a.Key == "span_id" {
			gotSpan = a.Value.(string)
		}
	}
	if gotTrace != "01010101010101010101010101010101" || gotSpan != "0202020202020202" {
		t.Fatalf("expected trace_id and span_id attrs, got trace=%q span=%q", gotTrace, gotSpan)
	}
}

func TestParseTraceparentValidation(t *testing.T) {
	if _, _, _, ok := ParseTraceparent("00-00000000000000000000000000000000-0202020202020202-01"); ok {
		t.Fatal("expected all-zero trace id to be rejected")
	}
	if _, _, _, ok := ParseTraceparent("ff-01010101010101010101010101010101-0202020202020202-01"); ok {
		t.Fatal("expected version ff to be rejected")
	}
	if _, _, _, ok := ParseTraceparent("invalid"); ok {
		t.Fatal("expected malformed traceparent to be rejected")
	}
}

func TestRegisterTraceExtractorHook(t *testing.T) {
	t.Cleanup(func() { RegisterTraceExtractor(nil) })
	RegisterTraceExtractor(func(_ context.Context) (string, string) {
		return "0102030405060708090a0b0c0d0e0f10", "0102030405060708"
	})

	traceID, spanID := ExtractTraceFromContext(context.Background())
	if traceID != "0102030405060708090a0b0c0d0e0f10" || spanID != "0102030405060708" {
		t.Fatalf("ExtractTraceFromContext() = (%q, %q)", traceID, spanID)
	}
}
