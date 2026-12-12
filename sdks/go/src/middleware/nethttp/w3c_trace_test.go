package nethttp_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/middleware/nethttp"
)

func TestNetHTTPMiddlewareW3CTraceContext(t *testing.T) {
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithService("nethttp-w3c").WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}

	const (
		traceID    = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentID   = "00f067aa0ba902b7"
		traceState = "rojo=00f067aa0ba902b7,congo=t61rcWkgMzE"
	)

	var outbound http.Header
	handler := nethttp.Middleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outbound = loza.InjectHTTPHeaderCarrier(r.Context(), nil)
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/orders", nil)
	req.Header.Set("traceparent", "00-"+traceID+"-"+parentID+"-01")
	req.Header.Set("tracestate", traceState)
	req.Header.Set("X-Request-ID", "req-nethttp")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	events := store.Events()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	ev := events[0]
	if ev.TraceID != traceID {
		t.Fatalf("trace_id=%q, want %q", ev.TraceID, traceID)
	}
	if ev.ParentID != parentID {
		t.Fatalf("parent_id=%q, want %q", ev.ParentID, parentID)
	}
	if len(ev.SpanID) != 16 || ev.SpanID == parentID {
		t.Fatalf("unexpected span_id=%q", ev.SpanID)
	}
	if ev.RequestID != "req-nethttp" {
		t.Fatalf("request_id=%q, want req-nethttp", ev.RequestID)
	}
	if got := outbound.Get("traceparent"); got != "00-"+traceID+"-"+ev.SpanID+"-01" {
		t.Fatalf("outbound traceparent=%q, want %q", got, "00-"+traceID+"-"+ev.SpanID+"-01")
	}
	if got := outbound.Get("tracestate"); got != traceState {
		t.Fatalf("outbound tracestate=%q, want %q", got, traceState)
	}

	// Invalid traceparent falls back cleanly to X-Trace-ID.
	reqBad := httptest.NewRequest(http.MethodGet, "/fallback", nil)
	reqBad.Header.Set("traceparent", "ff-"+traceID+"-"+parentID+"-01")
	reqBad.Header.Set("X-Trace-ID", "legacy-nethttp")
	handler.ServeHTTP(httptest.NewRecorder(), reqBad)

	events = store.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[1].TraceID != "legacy-nethttp" {
		t.Fatalf("expected X-Trace-ID fallback, got %q", events[1].TraceID)
	}
	if events[1].ParentID != "" {
		t.Fatalf("expected empty parent_id on invalid traceparent, got %q", events[1].ParentID)
	}
}
