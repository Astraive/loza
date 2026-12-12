package core

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

type w3cConformanceFixture struct {
	ValidTraceparent []struct {
		Name     string `json:"name"`
		Header   string `json:"header"`
		Expected struct {
			Version    string `json:"version"`
			TraceID    string `json:"trace_id"`
			SpanID     string `json:"span_id"`
			TraceFlags string `json:"trace_flags"`
			Sampled    bool   `json:"sampled"`
			Formatted  string `json:"formatted"`
		} `json:"expected"`
	} `json:"valid_traceparent"`
	InvalidTraceparent []struct {
		Name   string `json:"name"`
		Header string `json:"header"`
	} `json:"invalid_traceparent"`
	TracestatePreservation []struct {
		Name     string            `json:"name"`
		Headers  map[string]string `json:"headers"`
		Expected struct {
			TraceID    string `json:"trace_id"`
			SpanID     string `json:"span_id"`
			TraceFlags string `json:"trace_flags"`
			TraceState string `json:"tracestate"`
		} `json:"expected"`
	} `json:"tracestate_preservation"`
	MiddlewareExtraction []struct {
		Name     string            `json:"name"`
		Headers  map[string]string `json:"headers"`
		Expected struct {
			TraceID                 string `json:"trace_id"`
			ParentSpanID            string `json:"parent_span_id"`
			ChildSpanDiffersFromPar bool   `json:"child_span_differs_from_parent"`
			TraceFlags              string `json:"trace_flags"`
			TraceState              string `json:"tracestate"`
			RequestID               string `json:"request_id"`
			RejectsRawTraceparent   bool   `json:"rejects_raw_traceparent"`
		} `json:"expected"`
	} `json:"middleware_extraction"`
	SampledBitDecisions []struct {
		Name               string  `json:"name"`
		InboundTraceparent *string `json:"inbound_traceparent"`
		LocalSampler       string  `json:"local_sampler"`
		ExpectedEmitted    bool    `json:"expected_emitted"`
		ExpectedTraceFlags string  `json:"expected_trace_flags"`
	} `json:"sampled_bit_decisions"`
}

func loadW3CConformanceFixture(t *testing.T) w3cConformanceFixture {
	t.Helper()
	path := filepath.Join("..", "..", "..", "..", "spec", "conformance", "w3c_trace_context.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read conformance fixture %s: %v", path, err)
	}
	var fixture w3cConformanceFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("failed to unmarshal conformance fixture: %v", err)
	}
	return fixture
}

func TestW3CTraceContextValidVectors(t *testing.T) {
	fixture := loadW3CConformanceFixture(t)
	if len(fixture.ValidTraceparent) == 0 {
		t.Fatal("expected non-empty valid_traceparent vectors")
	}

	for _, tc := range fixture.ValidTraceparent {
		t.Run(tc.Name, func(t *testing.T) {
			parsed, ok := ParseTraceparent(tc.Header)
			if !ok {
				t.Fatalf("ParseTraceparent(%q) returned false, want true", tc.Header)
			}
			if parsed.Version != tc.Expected.Version {
				t.Errorf("version = %q, want %q", parsed.Version, tc.Expected.Version)
			}
			if parsed.TraceID != tc.Expected.TraceID {
				t.Errorf("trace_id = %q, want %q", parsed.TraceID, tc.Expected.TraceID)
			}
			if parsed.SpanID != tc.Expected.SpanID {
				t.Errorf("span_id = %q, want %q", parsed.SpanID, tc.Expected.SpanID)
			}
			if parsed.TraceFlags != tc.Expected.TraceFlags {
				t.Errorf("trace_flags = %q, want %q", parsed.TraceFlags, tc.Expected.TraceFlags)
			}
			if parsed.IsSampled() != tc.Expected.Sampled {
				t.Errorf("IsSampled() = %v, want %v", parsed.IsSampled(), tc.Expected.Sampled)
			}
			formatted, ok := parsed.Traceparent()
			if !ok {
				t.Fatalf("Traceparent() returned false")
			}
			if formatted != tc.Expected.Formatted {
				t.Errorf("formatted = %q, want %q", formatted, tc.Expected.Formatted)
			}
		})
	}
}

func TestW3CTraceContextInvalidVectors(t *testing.T) {
	fixture := loadW3CConformanceFixture(t)
	if len(fixture.InvalidTraceparent) == 0 {
		t.Fatal("expected non-empty invalid_traceparent vectors")
	}

	for _, tc := range fixture.InvalidTraceparent {
		t.Run(tc.Name, func(t *testing.T) {
			if parsed, ok := ParseTraceparent(tc.Header); ok {
				t.Fatalf("ParseTraceparent(%q) succeeded with %+v, want false", tc.Header, parsed)
			}
		})
	}

	// FormatTraceparent must also reject reserved version and all-zero IDs.
	if _, ok := FormatTraceparent("00000000000000000000000000000000", "b7ad6b7169203331", "01", "00"); ok {
		t.Error("expected FormatTraceparent to reject all-zero trace_id")
	}
	if _, ok := FormatTraceparent("0af7651916cd43dd8448eb211c80319c", "0000000000000000", "01", "00"); ok {
		t.Error("expected FormatTraceparent to reject all-zero span_id")
	}
	if _, ok := FormatTraceparent("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331", "01", "ff"); ok {
		t.Error("expected FormatTraceparent to reject reserved version ff")
	}
}

func TestW3CTraceContextTracestateAndStandaloneInjection(t *testing.T) {
	fixture := loadW3CConformanceFixture(t)
	for _, tc := range fixture.TracestatePreservation {
		t.Run(tc.Name, func(t *testing.T) {
			headers := make(http.Header)
			for k, v := range tc.Headers {
				headers[k] = []string{v}
			}
			extracted := ExtractHTTPTraceContext(context.Background(), headers)
			if extracted.TraceID != tc.Expected.TraceID {
				t.Errorf("trace_id = %q, want %q", extracted.TraceID, tc.Expected.TraceID)
			}
			if extracted.SpanID != tc.Expected.SpanID {
				t.Errorf("span_id = %q, want %q", extracted.SpanID, tc.Expected.SpanID)
			}
			if extracted.TraceFlags != tc.Expected.TraceFlags {
				t.Errorf("trace_flags = %q, want %q", extracted.TraceFlags, tc.Expected.TraceFlags)
			}
			if extracted.TraceState != tc.Expected.TraceState {
				t.Errorf("tracestate = %q, want %q", extracted.TraceState, tc.Expected.TraceState)
			}

			// Standalone injection without any active OTel span.
			logger, err := New(Config{Service: "go-w3c-inject", Sinks: []Sink{NoopSink()}})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), Params{
				Event:      "outbound.call",
				TraceID:    extracted.TraceID,
				SpanID:     extracted.SpanID,
				TraceFlags: extracted.TraceFlags,
				TraceState: extracted.TraceState,
			})
			outHeaders := InjectHTTPHeaderCarrier(ctx, http.Header{})
			wantTP := "00-" + tc.Expected.TraceID + "-" + tc.Expected.SpanID + "-" + tc.Expected.TraceFlags
			if got := outHeaders.Get("traceparent"); got != wantTP {
				t.Errorf("injected traceparent = %q, want %q", got, wantTP)
			}
			if got := outHeaders.Get("tracestate"); got != tc.Expected.TraceState {
				t.Errorf("injected tracestate = %q, want %q", got, tc.Expected.TraceState)
			}
		})
	}
}

func TestW3CTraceContextOTelInteropAndStandaloneFallback(t *testing.T) {
	// 1. Standalone mode: no active OTel span, event starts without explicit IDs.
	logger, err := New(Config{Service: "go-standalone", Sinks: []Sink{NoopSink()}})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	ctx := logger.StartEvent(context.Background(), Params{Event: "standalone.op"})
	headers := InjectHTTPHeaderCarrier(ctx, http.Header{})
	tp := headers.Get("traceparent")
	if _, ok := ParseTraceparent(tp); !ok {
		t.Fatalf("expected valid standalone traceparent even before Emit(), got %q", tp)
	}

	// 2. OTel interop mode: active valid OTel span takes precedence for traceparent.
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
	otelCtx := trace.ContextWithSpanContext(ctx, sc)
	otelHeaders := InjectHTTPHeaderCarrier(otelCtx, http.Header{})
	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if got := otelHeaders.Get("traceparent"); got != want {
		t.Errorf("OTel interop traceparent = %q, want %q", got, want)
	}
}

func TestW3CTraceContextSampledBitDecisions(t *testing.T) {
	fixture := loadW3CConformanceFixture(t)
	if len(fixture.SampledBitDecisions) == 0 {
		t.Fatal("expected non-empty sampled_bit_decisions vectors")
	}

	for _, tc := range fixture.SampledBitDecisions {
		t.Run(tc.Name, func(t *testing.T) {
			memSink, store := MemorySink()
			var sampler Sampler
			switch tc.LocalSampler {
			case "sample_all":
				sampler = SampleAll()
			case "sample_random_0":
				sampler = SampleNone()
			default:
				t.Fatalf("unknown local_sampler: %s", tc.LocalSampler)
			}

			logger, err := New(Config{
				Service:         "go-w3c-sampling",
				Sinks:           []Sink{memSink},
				Sampler:         sampler,
				Strict:          true,
				ValidateEncoded: true,
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			params := Params{Event: "w3c.sampling.test"}
			if tc.InboundTraceparent != nil {
				parsed, ok := ParseTraceparent(*tc.InboundTraceparent)
				if !ok {
					t.Fatalf("expected valid inbound traceparent: %q", *tc.InboundTraceparent)
				}
				params.TraceID = parsed.TraceID
				params.SpanID = parsed.SpanID
				params.TraceFlags = parsed.TraceFlags
				params.TraceVersion = parsed.Version
				params.TraceState = "vendor=test"
			} else {
				params.TraceID = GenerateTraceID()
				params.SpanID = GenerateSpanID()
			}

			ctx := logger.StartEvent(context.Background(), params)
			if err := logger.Finish(ctx, "success"); err != nil {
				t.Fatalf("Finish failed: %v", err)
			}
			if err := logger.Emit(ctx); err != nil {
				t.Fatalf("Emit failed: %v", err)
			}

			if got := TraceFlagsFromContext(ctx); got != tc.ExpectedTraceFlags {
				t.Errorf("TraceFlagsFromContext = %q, want %q", got, tc.ExpectedTraceFlags)
			}

			events := store.Raw()
			if tc.ExpectedEmitted {
				if len(events) != 1 {
					t.Fatalf("expected 1 emitted event, got %d", len(events))
				}
				var payload map[string]any
				if err := json.Unmarshal(events[0], &payload); err != nil {
					t.Fatalf("failed to decode emitted JSON: %v", err)
				}
				if got, _ := payload["trace_flags"].(string); got != tc.ExpectedTraceFlags {
					t.Errorf("serialized trace_flags = %q, want %q", got, tc.ExpectedTraceFlags)
				}
				if _, hasTS := payload["tracestate"]; hasTS {
					t.Errorf("tracestate must not be serialized as a top-level field")
				}
			} else if len(events) != 0 {
				t.Fatalf("expected event to be dropped, got %d emitted", len(events))
			}

			// Verify outbound injection reflects the sampling decision.
			outHeaders := InjectHTTPHeaderCarrier(ctx, http.Header{})
			tp := outHeaders.Get("traceparent")
			if !strings.HasSuffix(tp, "-"+tc.ExpectedTraceFlags) {
				t.Errorf("injected traceparent = %q, want suffix -%s", tp, tc.ExpectedTraceFlags)
			}
		})
	}
}
