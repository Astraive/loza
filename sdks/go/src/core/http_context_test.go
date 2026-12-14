package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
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
	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3},
		SpanID:     trace.SpanID{4, 4, 4, 4, 4, 4, 4, 4},
		TraceFlags: trace.FlagsSampled,
	})
	baseCtx := trace.ContextWithSpanContext(context.Background(), spanCtx)
	ctx := l.StartEvent(baseCtx, Params{
		Event:     "http.request",
		RequestID: "req-1",
		TraceID:   "trace-1",
		SpanID:    "span-1",
	})

	header := InjectHTTPHeaderCarrier(ctx, nil)
	if got := header.Get("X-Request-ID"); got != "req-1" {
		t.Fatalf("request id mismatch: %q", got)
	}
	if got := header.Get("X-Trace-ID"); got != "trace-1" {
		t.Fatalf("trace id mismatch: %q", got)
	}
	if got := header.Get("X-Span-ID"); got != "span-1" {
		t.Fatalf("span id mismatch: %q", got)
	}
	if got := header.Get("traceparent"); got == "" {
		t.Fatalf("expected traceparent header to be injected")
	}
}

func TestExtractHTTPHeaderAttrsTraceparentFallback(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
		SpanID:     trace.SpanID{2, 2, 2, 2, 2, 2, 2, 2},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	header := make(http.Header)
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(header))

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
	if gotTrace == "" || gotSpan == "" {
		t.Fatalf("expected trace_id and span_id attrs, got trace=%q span=%q", gotTrace, gotSpan)
	}
}

func TestTraceFromOTel(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	traceID, spanID := TraceFromOTel(ctx)
	if traceID == "" || spanID == "" {
		t.Fatalf("expected non-empty trace/span ids")
	}
}

func TestExtractHTTPContextValidW3CAndOutboundPropagation(t *testing.T) {
	const (
		traceID    = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentID   = "00f067aa0ba902b7"
		traceState = "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE"
	)

	hdr := make(http.Header)
	hdr.Set("traceparent", "00-"+traceID+"-"+parentID+"-01")
	hdr.Set("tracestate", traceState)
	hdr.Set("X-Request-ID", "req-w3c")

	ctx, extracted := ExtractHTTPContext(context.Background(), hdr)
	if extracted.TraceID != traceID {
		t.Fatalf("expected traceID=%q, got %q", traceID, extracted.TraceID)
	}
	if extracted.ParentID != parentID {
		t.Fatalf("expected parentID=%q, got %q", parentID, extracted.ParentID)
	}
	if !IsValidSpanID(extracted.SpanID) || extracted.SpanID == parentID {
		t.Fatalf("expected fresh valid spanID distinct from parent, got %q", extracted.SpanID)
	}
	if extracted.TraceState != traceState {
		t.Fatalf("expected traceState=%q, got %q", traceState, extracted.TraceState)
	}
	if extracted.RequestID != "req-w3c" {
		t.Fatalf("expected requestID=req-w3c, got %q", extracted.RequestID)
	}

	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		t.Fatalf("expected valid OTel SpanContext on returned ctx")
	}
	if sc.TraceID().String() != traceID {
		t.Fatalf("ctx SpanContext traceID mismatch: %q", sc.TraceID().String())
	}
	if sc.SpanID().String() != extracted.SpanID {
		t.Fatalf("ctx SpanContext spanID mismatch: got %q want %q", sc.SpanID().String(), extracted.SpanID)
	}
	if sc.TraceState().String() != traceState {
		t.Fatalf("ctx SpanContext traceState mismatch: %q", sc.TraceState().String())
	}

	out := InjectHTTPHeaderCarrier(ctx, nil)
	wantTraceparent := "00-" + traceID + "-" + extracted.SpanID + "-01"
	if got := out.Get("traceparent"); got != wantTraceparent {
		t.Fatalf("outbound traceparent=%q, want %q", got, wantTraceparent)
	}
	if got := out.Get("tracestate"); got != traceState {
		t.Fatalf("outbound tracestate=%q, want %q", got, traceState)
	}
}

func TestExtractHTTPContextInvalidTraceparentFallbacks(t *testing.T) {
	invalidHeaders := []string{
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"00-short-00f067aa0ba902b7-01",
		"not-a-traceparent",
	}

	for _, bad := range invalidHeaders {
		hdr := make(http.Header)
		hdr.Set("traceparent", bad)
		hdr.Set("tracestate", "rojo=1")
		hdr.Set("X-Trace-ID", "legacy-trace-id")
		hdr.Set("X-Request-ID", "req-legacy")

		_, extracted := ExtractHTTPContext(context.Background(), hdr)
		if extracted.TraceID != "legacy-trace-id" {
			t.Fatalf("bad=%q: expected fallback to X-Trace-ID, got %q", bad, extracted.TraceID)
		}
		if extracted.ParentID != "" {
			t.Fatalf("bad=%q: expected empty parentID, got %q", bad, extracted.ParentID)
		}
		if extracted.TraceState != "" {
			t.Fatalf("bad=%q: expected empty traceState on invalid traceparent, got %q", bad, extracted.TraceState)
		}
		if !IsValidSpanID(extracted.SpanID) {
			t.Fatalf("bad=%q: expected valid generated spanID, got %q", bad, extracted.SpanID)
		}

		// Without X-Trace-ID, generates fresh valid W3C IDs
		hdrNoLegacy := make(http.Header)
		hdrNoLegacy.Set("traceparent", bad)
		_, fresh := ExtractHTTPContext(context.Background(), hdrNoLegacy)
		if !IsValidTraceID(fresh.TraceID) {
			t.Fatalf("bad=%q: expected fresh valid traceID, got %q", bad, fresh.TraceID)
		}
		if !IsValidSpanID(fresh.SpanID) {
			t.Fatalf("bad=%q: expected fresh valid spanID, got %q", bad, fresh.SpanID)
		}
	}
}
