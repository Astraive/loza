package otlpconv

import (
	"encoding/json"
	"testing"
	"time"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestConvertExportTraceRequestFullSpanAndStrictContract(t *testing.T) {
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}
	parentSpanID := []byte{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28}
	start := uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	end := uint64(time.Date(2026, 5, 1, 12, 0, 0, 250_000_000, time.UTC).UnixNano())

	req := &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{
					{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "payments"}}},
					{Key: "service.version", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "2.1.0"}}},
					{Key: "deployment.environment", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "prod"}}},
				},
			},
			ScopeSpans: []*tracev1.ScopeSpans{{
				Scope: &commonv1.InstrumentationScope{Name: "otel-http", Version: "1.2.3"},
				Spans: []*tracev1.Span{
					{
						TraceId:           traceID,
						SpanId:            spanID,
						ParentSpanId:      parentSpanID,
						Name:              "POST /v1/charge",
						Kind:              tracev1.Span_SPAN_KIND_SERVER,
						StartTimeUnixNano: start,
						EndTimeUnixNano:   end,
						Flags:             1,
						Status: &tracev1.Status{
							Code:    tracev1.Status_STATUS_CODE_OK,
							Message: "charged",
						},
						Attributes: []*commonv1.KeyValue{
							{Key: "http.request.method", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "POST"}}},
						},
						Events: []*tracev1.Span_Event{{
							TimeUnixNano: start + 50_000_000,
							Name:         "card.authorized",
							Attributes: []*commonv1.KeyValue{
								{Key: "provider", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "stripe"}}},
							},
						}},
						Links: []*tracev1.Span_Link{{
							TraceId: traceID,
							SpanId:  parentSpanID,
						}},
					},
					{
						TraceId:           traceID,
						SpanId:            []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x01},
						Name:              "db.query",
						Kind:              tracev1.Span_SPAN_KIND_CLIENT,
						StartTimeUnixNano: start,
						EndTimeUnixNano:   start + 10_000_000,
						Status: &tracev1.Status{
							Code:    tracev1.Status_STATUS_CODE_ERROR,
							Message: "connection reset",
						},
					},
				},
			}},
		}},
	}

	out, err := ConvertExportTraceRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"})
	if err != nil {
		t.Fatalf("ConvertExportTraceRequest error: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 events, got %d", len(out))
	}

	for i, raw := range out {
		if err := speccontract.ValidateEventBytes(raw, true); err != nil {
			t.Fatalf("span event %d failed strict contract validation: %v (raw=%s)", i, err, string(raw))
		}
	}

	var first map[string]any
	if err := json.Unmarshal(out[0], &first); err != nil {
		t.Fatalf("unmarshal first span: %v", err)
	}
	if first["trace_id"] != "0102030405060708090a0b0c0d0e0f10" {
		t.Fatalf("trace_id = %v", first["trace_id"])
	}
	if first["span_id"] != "1112131415161718" {
		t.Fatalf("span_id = %v", first["span_id"])
	}
	if first["trace_flags"] != "01" {
		t.Fatalf("trace_flags = %v", first["trace_flags"])
	}
	if first["service"] != "payments" {
		t.Fatalf("service = %v", first["service"])
	}
	if first["release"] != "2.1.0" {
		t.Fatalf("release = %v", first["release"])
	}
	if first["event"] != "POST /v1/charge" {
		t.Fatalf("event = %v", first["event"])
	}
	if first["kind"] != "event" {
		t.Fatalf("kind = %v", first["kind"])
	}
	if first["outcome"] != "success" {
		t.Fatalf("outcome = %v", first["outcome"])
	}
	if first["duration_ms"] != float64(250) {
		t.Fatalf("duration_ms = %v, want 250", first["duration_ms"])
	}
	if first["started_at"] == "" || first["finished_at"] == "" {
		t.Fatalf("expected started_at and finished_at, got %v / %v", first["started_at"], first["finished_at"])
	}

	attrs := first["attrs"].(map[string]any)
	if attrs["parent_span_id"] != "2122232425262728" {
		t.Fatalf("attrs.parent_span_id = %v", attrs["parent_span_id"])
	}
	if attrs["span.kind"] != "server" {
		t.Fatalf("attrs.span.kind = %v", attrs["span.kind"])
	}
	if attrs["span.status_code"] != "ok" || attrs["span.status_message"] != "charged" {
		t.Fatalf("unexpected span status attrs: %v / %v", attrs["span.status_code"], attrs["span.status_message"])
	}
	events, ok := attrs["span.events"].([]any)
	if !ok || len(events) != 1 {
		t.Fatalf("expected 1 span event, got %#v", attrs["span.events"])
	}

	var second map[string]any
	if err := json.Unmarshal(out[1], &second); err != nil {
		t.Fatalf("unmarshal second span: %v", err)
	}
	if second["outcome"] != "error" {
		t.Fatalf("error span outcome = %v, want error", second["outcome"])
	}
	secondAttrs := second["attrs"].(map[string]any)
	if _, hasParent := secondAttrs["parent_span_id"]; hasParent {
		t.Fatalf("root span should not emit parent_span_id")
	}
}

func TestConvertExportTraceRequestOmitsZeroIDsAndHandlesNil(t *testing.T) {
	if out, err := ConvertExportTraceRequest(nil, Config{}); err != nil || out != nil {
		t.Fatalf("nil request: out=%v err=%v", out, err)
	}
	req := &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			ScopeSpans: []*tracev1.ScopeSpans{{
				Spans: []*tracev1.Span{{
					TraceId:      make([]byte, 16),
					SpanId:       make([]byte, 8),
					ParentSpanId: make([]byte, 8),
					Name:         "zero.ids",
				}},
			}},
		}},
	}
	out, err := ConvertExportTraceRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
	if err != nil {
		t.Fatalf("convert error: %v", err)
	}
	if err := speccontract.ValidateEventBytes(out[0], true); err != nil {
		t.Fatalf("strict validation failed: %v", err)
	}
	var evt map[string]any
	if err := json.Unmarshal(out[0], &evt); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, exists := evt["trace_id"]; exists {
		t.Fatalf("all-zero trace_id must be omitted, got %v", evt["trace_id"])
	}
	if _, exists := evt["span_id"]; exists {
		t.Fatalf("all-zero span_id must be omitted, got %v", evt["span_id"])
	}
}
