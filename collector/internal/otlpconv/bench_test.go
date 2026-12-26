package otlpconv

import (
	"fmt"
	"testing"

	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

func benchOTLPResource() *resourcev1.Resource {
	return &resourcev1.Resource{
		Attributes: []*commonv1.KeyValue{
			{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout-api"}}},
			{Key: "service.version", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "2.4.1"}}},
			{Key: "deployment.environment", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "production"}}},
			{Key: "cloud.region", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "us-west-2"}}},
		},
	}
}

func benchOTLPScope() *commonv1.InstrumentationScope {
	return &commonv1.InstrumentationScope{
		Name:    "github.com/astraive/checkout",
		Version: "1.0.0",
	}
}

func buildBenchLogsRequest(count int) *collectorlogsv1.ExportLogsServiceRequest {
	records := make([]*logsv1.LogRecord, count)
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}
	for i := 0; i < count; i++ {
		records[i] = &logsv1.LogRecord{
			TimeUnixNano:         uint64(1735200000000000000 + i*1000),
			ObservedTimeUnixNano: uint64(1735200000000000500 + i*1000),
			SeverityNumber:       logsv1.SeverityNumber_SEVERITY_NUMBER_INFO,
			SeverityText:         "INFO",
			Body:                 &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.processed"}},
			TraceId:              traceID,
			SpanId:               spanID,
			Flags:                1,
			Attributes: []*commonv1.KeyValue{
				{Key: "order.id", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: fmt.Sprintf("ord-%06d", i)}}},
				{Key: "http.status_code", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 200}}},
				{Key: "event.outcome", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "success"}}},
				{Key: "payment.amount", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: 49.95}}},
			},
		}
	}
	return &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: benchOTLPResource(),
			ScopeLogs: []*logsv1.ScopeLogs{{
				Scope:      benchOTLPScope(),
				LogRecords: records,
			}},
		}},
	}
}

func buildBenchMetricsRequest(pointsPerMetric int) *collectormetricsv1.ExportMetricsServiceRequest {
	gaugePoints := make([]*metricsv1.NumberDataPoint, pointsPerMetric)
	sumPoints := make([]*metricsv1.NumberDataPoint, pointsPerMetric)
	histPoints := make([]*metricsv1.HistogramDataPoint, pointsPerMetric)
	sumVal := 1250.5
	minVal := 1.2
	maxVal := 98.4
	for i := 0; i < pointsPerMetric; i++ {
		attrs := []*commonv1.KeyValue{
			{Key: "http.route", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "/v1/orders"}}},
			{Key: "http.method", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "POST"}}},
			{Key: "shard", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: int64(i)}}},
		}
		startNano := uint64(1735200000000000000 + i*1000000)
		timeNano := startNano + 60_000_000_000
		gaugePoints[i] = &metricsv1.NumberDataPoint{
			StartTimeUnixNano: startNano,
			TimeUnixNano:      timeNano,
			Attributes:        attrs,
			Value:             &metricsv1.NumberDataPoint_AsDouble{AsDouble: 0.72 + float64(i)*0.001},
		}
		sumPoints[i] = &metricsv1.NumberDataPoint{
			StartTimeUnixNano: startNano,
			TimeUnixNano:      timeNano,
			Attributes:        attrs,
			Value:             &metricsv1.NumberDataPoint_AsInt{AsInt: int64(100 + i)},
		}
		histPoints[i] = &metricsv1.HistogramDataPoint{
			StartTimeUnixNano: startNano,
			TimeUnixNano:      timeNano,
			Attributes:        attrs,
			Count:             42,
			Sum:               &sumVal,
			Min:               &minVal,
			Max:               &maxVal,
			BucketCounts:      []uint64{5, 12, 18, 5, 2},
			ExplicitBounds:    []float64{5, 15, 50, 100},
		}
	}
	return &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			Resource: benchOTLPResource(),
			ScopeMetrics: []*metricsv1.ScopeMetrics{{
				Scope: benchOTLPScope(),
				Metrics: []*metricsv1.Metric{
					{
						Name:        "system.cpu.utilization",
						Description: "CPU utilization ratio",
						Unit:        "1",
						Data:        &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: gaugePoints}},
					},
					{
						Name:        "http.server.request.count",
						Description: "Total HTTP requests",
						Unit:        "{request}",
						Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{
							AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
							IsMonotonic:            true,
							DataPoints:             sumPoints,
						}},
					},
					{
						Name:        "http.server.duration",
						Description: "HTTP request duration",
						Unit:        "ms",
						Data: &metricsv1.Metric_Histogram{Histogram: &metricsv1.Histogram{
							AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
							DataPoints:             histPoints,
						}},
					},
				},
			}},
		}},
	}
}

func buildBenchTraceRequest(count int) *collectortracev1.ExportTraceServiceRequest {
	spans := make([]*tracev1.Span, count)
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	parentSpanID := []byte{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28}
	for i := 0; i < count; i++ {
		spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, byte(i >> 8), byte(i)}
		startNano := uint64(1735200000000000000 + i*1000000)
		endNano := startNano + 42_000_000
		spans[i] = &tracev1.Span{
			TraceId:           traceID,
			SpanId:            spanID,
			ParentSpanId:      parentSpanID,
			Name:              "POST /v1/orders",
			Kind:              tracev1.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: startNano,
			EndTimeUnixNano:   endNano,
			Flags:             1,
			Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK},
			Attributes: []*commonv1.KeyValue{
				{Key: "http.method", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "POST"}}},
				{Key: "http.route", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "/v1/orders"}}},
				{Key: "http.status_code", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 201}}},
				{Key: "order.id", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: fmt.Sprintf("ord-%06d", i)}}},
			},
			Events: []*tracev1.Span_Event{{
				TimeUnixNano: startNano + 10_000_000,
				Name:         "db.query",
				Attributes: []*commonv1.KeyValue{
					{Key: "db.system", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "postgresql"}}},
				},
			}},
		}
	}
	return &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: benchOTLPResource(),
			ScopeSpans: []*tracev1.ScopeSpans{{
				Scope: benchOTLPScope(),
				Spans: spans,
			}},
		}},
	}
}

func BenchmarkConvertExportLogsSingle(b *testing.B) {
	req := buildBenchLogsRequest(1)
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := ConvertExportLogsRequest(req, cfg)
		if err != nil {
			b.Fatalf("ConvertExportLogsRequest: %v", err)
		}
		if len(out) != 1 {
			b.Fatalf("expected 1 event, got %d", len(out))
		}
	}
}

func BenchmarkConvertExportLogsBatch100(b *testing.B) {
	req := buildBenchLogsRequest(100)
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := ConvertExportLogsRequest(req, cfg)
		if err != nil {
			b.Fatalf("ConvertExportLogsRequest: %v", err)
		}
		if len(out) != 100 {
			b.Fatalf("expected 100 events, got %d", len(out))
		}
	}
}

func BenchmarkConvertExportMetricsSingle(b *testing.B) {
	req := buildBenchMetricsRequest(1)
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := ConvertExportMetricsRequest(req, cfg)
		if err != nil {
			b.Fatalf("ConvertExportMetricsRequest: %v", err)
		}
		if len(out) != 3 {
			b.Fatalf("expected 3 events, got %d", len(out))
		}
	}
}

func BenchmarkConvertExportMetricsBatch100(b *testing.B) {
	req := buildBenchMetricsRequest(34)
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := ConvertExportMetricsRequest(req, cfg)
		if err != nil {
			b.Fatalf("ConvertExportMetricsRequest: %v", err)
		}
		if len(out) != 102 {
			b.Fatalf("expected 102 events, got %d", len(out))
		}
	}
}

func BenchmarkConvertExportTraceSingle(b *testing.B) {
	req := buildBenchTraceRequest(1)
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := ConvertExportTraceRequest(req, cfg)
		if err != nil {
			b.Fatalf("ConvertExportTraceRequest: %v", err)
		}
		if len(out) != 1 {
			b.Fatalf("expected 1 event, got %d", len(out))
		}
	}
}

func BenchmarkConvertExportTraceBatch100(b *testing.B) {
	req := buildBenchTraceRequest(100)
	cfg := Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := ConvertExportTraceRequest(req, cfg)
		if err != nil {
			b.Fatalf("ConvertExportTraceRequest: %v", err)
		}
		if len(out) != 100 {
			b.Fatalf("expected 100 events, got %d", len(out))
		}
	}
}
