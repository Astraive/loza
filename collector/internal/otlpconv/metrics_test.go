package otlpconv

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
)

func TestConvertExportMetricsRequestAllDataPointTypesAndStrictContract(t *testing.T) {
	ts := uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	histSum := 42.5
	histMin := 1.0
	histMax := 20.0

	req := &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{
					{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "api-gateway"}}},
					{Key: "deployment.environment.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "staging"}}},
				},
			},
			ScopeMetrics: []*metricsv1.ScopeMetrics{{
				Scope: &commonv1.InstrumentationScope{Name: "otel-runtime", Version: "0.9.0"},
				Metrics: []*metricsv1.Metric{
					{
						Name:        "system.cpu.utilization",
						Description: "CPU usage ratio",
						Unit:        "1",
						Data: &metricsv1.Metric_Gauge{
							Gauge: &metricsv1.Gauge{
								DataPoints: []*metricsv1.NumberDataPoint{{
									TimeUnixNano: ts,
									Value:        &metricsv1.NumberDataPoint_AsDouble{AsDouble: 0.73},
									Attributes: []*commonv1.KeyValue{
										{Key: "core", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: 0}}},
									},
								}},
							},
						},
					},
					{
						Name:        "http.server.requests",
						Description: "Total HTTP requests",
						Unit:        "{request}",
						Data: &metricsv1.Metric_Sum{
							Sum: &metricsv1.Sum{
								IsMonotonic:            true,
								AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
								DataPoints: []*metricsv1.NumberDataPoint{{
									StartTimeUnixNano: ts - 1_000_000_000,
									TimeUnixNano:      ts,
									Value:             &metricsv1.NumberDataPoint_AsInt{AsInt: 128},
								}},
							},
						},
					},
					{
						Name:        "http.server.duration",
						Description: "HTTP duration",
						Unit:        "ms",
						Data: &metricsv1.Metric_Histogram{
							Histogram: &metricsv1.Histogram{
								AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
								DataPoints: []*metricsv1.HistogramDataPoint{{
									TimeUnixNano:   ts,
									Count:          5,
									Sum:            &histSum,
									Min:            &histMin,
									Max:            &histMax,
									BucketCounts:   []uint64{1, 3, 1},
									ExplicitBounds: []float64{5.0, 15.0},
								}},
							},
						},
					},
					{
						Name: "rpc.client.latency",
						Unit: "ms",
						Data: &metricsv1.Metric_Summary{
							Summary: &metricsv1.Summary{
								DataPoints: []*metricsv1.SummaryDataPoint{{
									TimeUnixNano: ts,
									Count:        10,
									Sum:          100.5,
									QuantileValues: []*metricsv1.SummaryDataPoint_ValueAtQuantile{
										{Quantile: 0.5, Value: 8.0},
										{Quantile: 0.99, Value: 22.5},
									},
								}},
							},
						},
					},
				},
			}},
		}},
	}

	out, err := ConvertExportMetricsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
	if err != nil {
		t.Fatalf("ConvertExportMetricsRequest error: %v", err)
	}
	if len(out) != 4 {
		t.Fatalf("expected 4 metric events, got %d", len(out))
	}

	typesSeen := map[string]map[string]any{}
	for i, raw := range out {
		if err := speccontract.ValidateEventBytes(raw, true); err != nil {
			t.Fatalf("metric event %d failed strict contract validation: %v (raw=%s)", i, err, string(raw))
		}
		var evt map[string]any
		if err := json.Unmarshal(raw, &evt); err != nil {
			t.Fatalf("unmarshal event %d: %v", i, err)
		}
		if evt["service"] != "api-gateway" {
			t.Fatalf("event %d service = %v", i, evt["service"])
		}
		attrs := evt["attrs"].(map[string]any)
		typesSeen[attrs["metric.type"].(string)] = attrs
	}

	if typesSeen["gauge"]["metric.value"] != 0.73 || typesSeen["gauge"]["metric.unit"] != "1" {
		t.Fatalf("unexpected gauge attrs: %#v", typesSeen["gauge"])
	}
	if typesSeen["sum"]["metric.value"] != float64(128) || typesSeen["sum"]["metric.is_monotonic"] != true || typesSeen["sum"]["metric.aggregation_temporality"] != "cumulative" {
		t.Fatalf("unexpected sum attrs: %#v", typesSeen["sum"])
	}
	if typesSeen["histogram"]["metric.count"] != float64(5) || typesSeen["histogram"]["metric.sum"] != 42.5 || typesSeen["histogram"]["metric.min"] != 1.0 || typesSeen["histogram"]["metric.max"] != 20.0 {
		t.Fatalf("unexpected histogram attrs: %#v", typesSeen["histogram"])
	}
	if typesSeen["summary"]["metric.count"] != float64(10) || typesSeen["summary"]["metric.sum"] != 100.5 {
		t.Fatalf("unexpected summary attrs: %#v", typesSeen["summary"])
	}
	quantiles, ok := typesSeen["summary"]["metric.quantiles"].([]any)
	if !ok || len(quantiles) != 2 {
		t.Fatalf("unexpected summary quantiles: %#v", typesSeen["summary"]["metric.quantiles"])
	}
}

func TestConvertExportMetricsRequestSanitizesNonFiniteFloats(t *testing.T) {
	req := &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			ScopeMetrics: []*metricsv1.ScopeMetrics{{
				Metrics: []*metricsv1.Metric{{
					Name: "weird.gauge",
					Data: &metricsv1.Metric_Gauge{
						Gauge: &metricsv1.Gauge{
							DataPoints: []*metricsv1.NumberDataPoint{
								{TimeUnixNano: 1000, Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: math.NaN()}},
								{TimeUnixNano: 2000, Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: math.Inf(1)}},
							},
						},
					},
				}},
			}},
		}},
	}
	out, err := ConvertExportMetricsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
	if err != nil {
		t.Fatalf("ConvertExportMetricsRequest error on non-finite floats: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 events, got %d", len(out))
	}
	for i, raw := range out {
		if err := speccontract.ValidateEventBytes(raw, true); err != nil {
			t.Fatalf("event %d failed strict validation: %v", i, err)
		}
	}
}
