package otel

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/astraive/loza/sdks/go"
	"go.opentelemetry.io/otel/trace"
)

type captureRT struct {
	req *http.Request
}

func (c *captureRT) RoundTrip(req *http.Request) (*http.Response, error) {
	c.req = req
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("ok")),
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func TestTraceFromOTelAndStartEventBridge(t *testing.T) {
	RegisterBridge()

	traceID := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanID := trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	gotTrace, gotSpan := TraceFromOTel(ctx)
	if gotTrace != traceID.String() || gotSpan != spanID.String() {
		t.Fatalf("TraceFromOTel() = (%q, %q), want (%q, %q)", gotTrace, gotSpan, traceID.String(), spanID.String())
	}

	sink, store := loza.MemorySink()
	logger, err := loza.New(loza.Test().WithSink(sink).WithOTelBridge(true))
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() { _ = logger.Shutdown(context.Background()) }()

	evCtx := logger.StartEvent(ctx, loza.Params{Event: "otel.bridge.test"})
	_ = logger.Finish(evCtx, "success")
	_ = logger.Emit(evCtx)
	_ = logger.Flush(context.Background())

	events := store.Events()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].TraceID != traceID.String() {
		t.Fatalf("trace_id = %q, want %q", events[0].TraceID, traceID.String())
	}
	if events[0].ParentID != spanID.String() {
		t.Fatalf("parent_id = %q, want %q", events[0].ParentID, spanID.String())
	}
}

func TestOTelBridgeInjectsTraceparentAndTracestate(t *testing.T) {
	RegisterBridge()

	tid, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("trace id: %v", err)
	}
	sid, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("span id: %v", err)
	}
	state, err := trace.ParseTraceState("vendor=value")
	if err != nil {
		t.Fatalf("tracestate: %v", err)
	}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		TraceState: state,
	}))

	header := loza.InjectHTTPHeaderCarrier(ctx, nil)
	if header.Get("traceparent") == "" {
		t.Fatal("expected traceparent header")
	}
	if header.Get("tracestate") != "vendor=value" {
		t.Fatalf("tracestate = %q, want vendor=value", header.Get("tracestate"))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.com", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	base := &captureRT{}
	if _, err := loza.NewRoundTripper(base).RoundTrip(req); err != nil {
		t.Fatalf("roundtrip: %v", err)
	}
	if base.req.Header.Get("traceparent") == "" {
		t.Fatal("expected roundtripper traceparent header")
	}
	if base.req.Header.Get("tracestate") != "vendor=value" {
		t.Fatalf("roundtripper tracestate = %q, want vendor=value", base.req.Header.Get("tracestate"))
	}
}

func TestOTelBridgeTakesPrecedenceOverStandaloneEventTrace(t *testing.T) {
	RegisterBridge()

	logger, err := loza.New(loza.Config{Service: "go-otel-precedence", Sinks: []loza.Sink{loza.NoopSink()}})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	evCtx := logger.StartEvent(context.Background(), loza.Params{Event: "standalone.op"})

	otelTraceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatal(err)
	}
	otelSpanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    otelTraceID,
		SpanID:     otelSpanID,
		TraceFlags: trace.FlagsSampled,
	})
	otelCtx := trace.ContextWithSpanContext(evCtx, sc)
	otelHeaders := loza.InjectHTTPHeaderCarrier(otelCtx, http.Header{})
	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if got := otelHeaders.Get("traceparent"); got != want {
		t.Errorf("OTel interop traceparent = %q, want %q", got, want)
	}
}
