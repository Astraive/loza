package otlpconv

import (
	"fmt"
	"testing"
	"time"

	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

func benchResource() *resourcev1.Resource {
	return &resourcev1.Resource{
		Attributes: []*commonv1.KeyValue{
			{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout-api"}}},
			{Key: "service.version", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "2.4.1"}}},
			{Key: "deployment.environment", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "production"}}},
			{Key: "cloud.region", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "us-east-1"}}},
			{Key: "host.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "ip-10-0-1-42"}}},
			{Key: "k8s.cluster.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "prod-us-east-1"}}},
		},
	}
}

func benchScope(name string) *commonv1.InstrumentationScope {
	return &commonv1.InstrumentationScope{
		Name:    name,
		Version: "1.12.0",
		Attributes: []*commonv1.KeyValue{
			{Key: "telemetry.sdk.language", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "go"}}},
			{Key: "telemetry.sdk.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "opentelemetry"}}},
		},
	}
}

func BenchmarkConvertExportLogsRequest(b *testing.B) {
	const batchSize = 100
	baseTS := uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}

	records := make([]*logsv1.LogRecord, batchSize)
	for i := range batchSize {
		records[i] = &logsv1.LogRecord{
			TimeUnixNano:         baseTS + uint64(i)*1_000_000,
			ObservedTimeUnixNano: baseTS + uint64(i)*1_000_000 + 500,
			SeverityNumber:       logsv1.SeverityNumber_SEVERITY_NUMBER_INFO,
			SeverityText:         "INFO",
			Body:                 &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.processed"}},
			TraceId:              traceID,
			SpanId:               spanID,
			Flags:                1,
			Attributes: []*commonv1.KeyValue{
				{Key: "order.id", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: fmt.Sprintf("ord_%06d", i)}}},
				{Key: "http.status_code", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 200}}},
				{Key: "latency.ms", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: 12.5 + float64(i)*0.1}}},
				{Key: "event.outcome", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "success"}}},
			},
		}
	}

	req := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource:  benchResource(),
			SchemaUrl: "https://opentelemetry.io/schemas/1.26.0",
			ScopeLogs: []*logsv1.ScopeLogs{{
				Scope:      benchScope("checkout.logger"),
				SchemaUrl:  "https://opentelemetry.io/schemas/1.26.0",
				LogRecords: records,
			}},
		}},
	}
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, err := ConvertExportLogsRequest(req, cfg)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) != batchSize {
			b.Fatalf("expected %d events, got %d", batchSize, len(out))
		}
	}
}

func BenchmarkConvertExportTraceRequest(b *testing.B) {
	const batchSize = 100
	baseTS := uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	parentSpanID := []byte{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28}

	spans := make([]*tracev1.Span, batchSize)
	for i := range batchSize {
		spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, byte(i >> 8), byte(i)}
		start := baseTS + uint64(i)*1_000_000
		spans[i] = &tracev1.Span{
			TraceId:           traceID,
			SpanId:            spanID,
			ParentSpanId:      parentSpanID,
			Name:              "POST /v1/orders",
			Kind:              tracev1.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: start,
			EndTimeUnixNano:   start + 25_000_000,
			Flags:             1,
			Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK},
			Attributes: []*commonv1.KeyValue{
				{Key: "http.request.method", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "POST"}}},
				{Key: "http.response.status_code", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 200}}},
				{Key: "order.id", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: fmt.Sprintf("ord_%06d", i)}}},
			},
		}
	}

	req := &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource:  benchResource(),
			SchemaUrl: "https://opentelemetry.io/schemas/1.26.0",
			ScopeSpans: []*tracev1.ScopeSpans{{
				Scope:     benchScope("checkout.tracer"),
				SchemaUrl: "https://opentelemetry.io/schemas/1.26.0",
				Spans:     spans,
			}},
		}},
	}
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, err := ConvertExportTraceRequest(req, cfg)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) != batchSize {
			b.Fatalf("expected %d events, got %d", batchSize, len(out))
		}
	}
}

func BenchmarkConvertExportMetricsRequest(b *testing.B) {
	const batchSize = 100
	baseTS := uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano())

	dataPoints := make([]*metricsv1.NumberDataPoint, batchSize)
	for i := range batchSize {
		dataPoints[i] = &metricsv1.NumberDataPoint{
			StartTimeUnixNano: baseTS - 60_000_000_000,
			TimeUnixNano:      baseTS + uint64(i)*1_000_000,
			Value:             &metricsv1.NumberDataPoint_AsDouble{AsDouble: 10.25 + float64(i)*0.5},
			Attributes: []*commonv1.KeyValue{
				{Key: "http.route", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "/v1/orders"}}},
				{Key: "http.status_code", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 200}}},
				{Key: "shard", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: int64(i % 8)}}},
			},
		}
	}

	req := &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			Resource:  benchResource(),
			SchemaUrl: "https://opentelemetry.io/schemas/1.26.0",
			ScopeMetrics: []*metricsv1.ScopeMetrics{{
				Scope:     benchScope("checkout.meter"),
				SchemaUrl: "https://opentelemetry.io/schemas/1.26.0",
				Metrics: []*metricsv1.Metric{{
					Name:        "http.server.request.duration",
					Description: "HTTP server request latency",
					Unit:        "ms",
					Data: &metricsv1.Metric_Sum{
						Sum: &metricsv1.Sum{
							IsMonotonic:            true,
							AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
							DataPoints:             dataPoints,
						},
					},
				}},
			}},
		}},
	}
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		out, err := ConvertExportMetricsRequest(req, cfg)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) != batchSize {
			b.Fatalf("expected %d events, got %d", batchSize, len(out))
		}
	}
}
