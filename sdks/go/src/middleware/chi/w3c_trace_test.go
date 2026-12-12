package chi_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/astraive/loza/sdks/go"
	lozachi "github.com/astraive/loza/sdks/go/src/middleware/chi"
	"github.com/go-chi/chi/v5"
)

func TestChiMiddlewareW3CTraceContext(t *testing.T) {
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithService("chi-w3c").WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}

	const (
		traceID    = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentID   = "00f067aa0ba902b7"
		traceState = "vendor=chi"
	)

	var outbound http.Header
	r := chi.NewRouter()
	r.Use(lozachi.Middleware())
	r.Get("/users/{id}", func(w http.ResponseWriter, r *http.Request) {
		outbound = loza.InjectHTTPHeaderCarrier(r.Context(), nil)
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/users/7", nil)
	req.Header.Set("traceparent", "00-"+traceID+"-"+parentID+"-01")
	req.Header.Set("tracestate", traceState)
	r.ServeHTTP(httptest.NewRecorder(), req)

	events := store.Events()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	ev := events[0]
	if ev.TraceID != traceID || ev.ParentID != parentID {
		t.Fatalf("unexpected trace fields: trace_id=%q parent_id=%q", ev.TraceID, ev.ParentID)
	}
	if got := outbound.Get("traceparent"); got != "00-"+traceID+"-"+ev.SpanID+"-01" {
		t.Fatalf("outbound traceparent=%q", got)
	}
	if got := outbound.Get("tracestate"); got != traceState {
		t.Fatalf("outbound tracestate=%q", got)
	}
}
