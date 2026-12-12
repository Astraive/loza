package gin_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/astraive/loza/sdks/go"
	lozagin "github.com/astraive/loza/sdks/go/src/middleware/gin"
	ginpkg "github.com/gin-gonic/gin"
)

func TestGinMiddlewareW3CTraceContext(t *testing.T) {
	ginpkg.SetMode(ginpkg.TestMode)
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithService("gin-w3c").WithSink(sink)); err != nil {
		t.Fatalf("configure: %v", err)
	}

	const (
		traceID    = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentID   = "00f067aa0ba902b7"
		traceState = "vendor=gin"
	)

	var outbound http.Header
	r := ginpkg.New()
	r.Use(lozagin.Middleware())
	r.GET("/items/:id", func(c *ginpkg.Context) {
		outbound = loza.InjectHTTPHeaderCarrier(c.Request.Context(), nil)
		c.Status(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/items/1", nil)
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

	// Invalid traceparent falls back cleanly to X-Trace-ID.
	reqBad := httptest.NewRequest(http.MethodGet, "/items/2", nil)
	reqBad.Header.Set("traceparent", "00-00000000000000000000000000000000-"+parentID+"-01")
	reqBad.Header.Set("X-Trace-ID", "legacy-gin")
	r.ServeHTTP(httptest.NewRecorder(), reqBad)

	events = store.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[1].TraceID != "legacy-gin" {
		t.Fatalf("expected X-Trace-ID fallback, got %q", events[1].TraceID)
	}
}
