package nethttp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/astraive/loza/sdks/go"
)

type nethttpW3CFixture struct {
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
}

func TestNetHTTPMiddlewareW3CTraceExtraction(t *testing.T) {
	path := filepath.Join("..", "..", "..", "..", "..", "spec", "conformance", "w3c_trace_context.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read conformance fixture %s: %v", path, err)
	}
	var fixture nethttpW3CFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("failed to parse conformance fixture: %v", err)
	}

	for _, tc := range fixture.MiddlewareExtraction {
		t.Run(tc.Name, func(t *testing.T) {
			memSink, store := loza.MemorySink()
			if err := loza.Configure(loza.Config{
				Service: "go-nethttp-w3c",
				Sinks:   []loza.Sink{memSink},
			}); err != nil {
				t.Fatalf("Configure failed: %v", err)
			}

			var capturedTraceState string
			var capturedTraceFlags string
			handler := Middleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				capturedTraceState = loza.TraceStateFromContext(r.Context())
				capturedTraceFlags = loza.TraceFlagsFromContext(r.Context())
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			}))

			req := httptest.NewRequest(http.MethodGet, "/orders", nil)
			for k, v := range tc.Headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rec.Code)
			}

			events := store.Raw()
			if len(events) != 1 {
				t.Fatalf("expected 1 emitted event, got %d", len(events))
			}
			var payload map[string]any
			if err := json.Unmarshal(events[0], &payload); err != nil {
				t.Fatalf("failed to decode emitted JSON: %v", err)
			}

			if tc.Expected.TraceID != "" {
				if got, _ := payload["trace_id"].(string); got != tc.Expected.TraceID {
					t.Errorf("trace_id = %q, want %q", got, tc.Expected.TraceID)
				}
			}
			if tc.Expected.ParentSpanID != "" {
				if got, _ := payload["parent_span_id"].(string); got != tc.Expected.ParentSpanID {
					t.Errorf("parent_span_id = %q, want %q", got, tc.Expected.ParentSpanID)
				}
				childSpan, _ := payload["span_id"].(string)
				if len(childSpan) != 16 {
					t.Errorf("child span_id = %q, want length 16", childSpan)
				}
				if childSpan == tc.Expected.ParentSpanID {
					t.Errorf("child span_id %q must differ from parent_span_id", childSpan)
				}
			}
			if tc.Expected.TraceFlags != "" {
				if capturedTraceFlags != tc.Expected.TraceFlags {
					t.Errorf("captured trace_flags = %q, want %q", capturedTraceFlags, tc.Expected.TraceFlags)
				}
				if got, _ := payload["trace_flags"].(string); got != tc.Expected.TraceFlags {
					t.Errorf("serialized trace_flags = %q, want %q", got, tc.Expected.TraceFlags)
				}
			}
			if tc.Expected.TraceState != "" {
				if capturedTraceState != tc.Expected.TraceState {
					t.Errorf("captured tracestate = %q, want %q", capturedTraceState, tc.Expected.TraceState)
				}
			}
			if tc.Expected.RequestID != "" {
				if got, _ := payload["request_id"].(string); got != tc.Expected.RequestID {
					t.Errorf("request_id = %q, want %q", got, tc.Expected.RequestID)
				}
			}
			if _, hasTS := payload["tracestate"]; hasTS {
				t.Errorf("tracestate must not be serialized as a top-level field")
			}
		})
	}
}
