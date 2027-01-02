package otlpconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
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

func TestCanonicalWriterMatchesJSONMarshalByteForByte(t *testing.T) {
	// Build a string containing every ASCII byte 0x00..0x7f, HTML chars,
	// line/paragraph separators, multi-byte UTF-8, and invalid UTF-8 bytes.
	allASCII := make([]byte, 128)
	for i := range 128 {
		allASCII[i] = byte(i)
	}
	trickyStr := string(allASCII) + "<script>&\"'\\\u2028\u2029\x80\xff🚀"

	cases := []struct {
		name string
		val  any
	}{
		{"tricky_string", trickyStr},
		{"nil_val", nil},
		{"bools", []any{true, false}},
		{"ints", []any{int(0), int(-42), int32(7), int64(math.MaxInt64), uint(1), uint32(99), uint64(math.MaxUint64)}},
		{"floats", []any{0.0, math.Copysign(0, -1), 1e-9, -1.23e-9, 1e-7, 1e-6, 1e-5, 0.73, 12345.6789, 1e20, 1e21, float32(1.5), float32(1e-8)}},
		{"bytes_nil_empty_nonempty", []any{[]byte(nil), []byte{}, []byte{0x01, 0x02, 0xff}}},
		{"maps_nil_empty_nested", map[string]any{
			"z":          "last",
			"a":          "first",
			"html<>&":    "<tag>&value",
			"nil_map":    map[string]any(nil),
			"empty_map":  map[string]any{},
			"nil_slice":  []any(nil),
			"empty_list": []any{},
			"uints":      []uint64{1, 2, 3},
			"nil_uints":  []uint64(nil),
			"maps_slice": []map[string]any{{"b": 2, "a": 1}, nil, {}},
			"nested":     map[string]any{"inner_b": true, "inner_a": []any{1, "two", 3.5}},
		}},
	}

	w := newCanonicalBuffer(256)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, err := json.Marshal(tc.val)
			if err != nil {
				t.Fatalf("json.Marshal(%s): %v", tc.name, err)
			}
			w.resetBuf()
			if err := w.writeValue(tc.val); err != nil {
				t.Fatalf("writeValue(%s): %v", tc.name, err)
			}
			if string(w.buf) != string(want) {
				t.Fatalf("canonical mismatch for %s:\ngot:  %s\nwant: %s", tc.name, string(w.buf), string(want))
			}
		})
	}
}

func TestEventIDMatchesLegacyJSONMarshalByteForByte(t *testing.T) {
	ts := uint64(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC).UnixNano())
	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}
	parentSpanID := []byte{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28}

	resource := &resourcev1.Resource{
		Attributes: []*commonv1.KeyValue{
			{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout<prod>&1"}}},
			{Key: "deployment.environment", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "prod"}}},
		},
		DroppedAttributesCount: 2,
	}
	scope := &commonv1.InstrumentationScope{
		Name:                   "otel.sdk",
		Version:                "1.2.3",
		DroppedAttributesCount: 1,
		Attributes: []*commonv1.KeyValue{
			{Key: "scope.tag", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "alpha"}}},
		},
	}
	const resourceSchemaURL = "https://opentelemetry.io/schemas/1.26.0"
	const scopeSchemaURL = "https://opentelemetry.io/schemas/1.27.0"

	t.Run("logs", func(t *testing.T) {
		record := &logsv1.LogRecord{
			TimeUnixNano:           ts,
			ObservedTimeUnixNano:   ts + 100,
			TraceId:                traceID,
			SpanId:                 spanID,
			Body:                   &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order<created>&ok"}},
			EventName:              "order.created",
			SeverityText:           "INFO",
			SeverityNumber:         logsv1.SeverityNumber_SEVERITY_NUMBER_INFO,
			Flags:                  1,
			DroppedAttributesCount: 3,
			Attributes: []*commonv1.KeyValue{
				{Key: "ratio", Value: doubleAttr(1e-9)},
				{Key: "count", Value: intAttr(42)},
			},
		}
		req := &collectorlogsv1.ExportLogsServiceRequest{
			ResourceLogs: []*logsv1.ResourceLogs{{
				Resource:  resource,
				SchemaUrl: resourceSchemaURL,
				ScopeLogs: []*logsv1.ScopeLogs{{
					Scope:      scope,
					SchemaUrl:  scopeSchemaURL,
					LogRecords: []*logsv1.LogRecord{record},
				}},
			}},
		}
		out, err := ConvertExportLogsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
		if err != nil {
			t.Fatalf("ConvertExportLogsRequest: %v", err)
		}
		var evt map[string]any
		if err := json.Unmarshal(out[0], &evt); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}

		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		attrs := kvToMap(resourceAttrs, record.GetAttributes())
		legacy := struct {
			TimeUnixNano                   uint64         `json:"t"`
			ObservedTimeUnixNano           uint64         `json:"o"`
			TraceID                        []byte         `json:"tr"`
			SpanID                         []byte         `json:"sp"`
			Body                           any            `json:"b"`
			EventName                      string         `json:"en"`
			SeverityText                   string         `json:"s"`
			SeverityNumber                 int32          `json:"n"`
			Flags                          uint32         `json:"f"`
			Attributes                     map[string]any `json:"a"`
			DroppedAttributesCount         uint32         `json:"dc"`
			ResourceAttributes             map[string]any `json:"ra"`
			ResourceDroppedAttributesCount uint32         `json:"rd"`
			ScopeName                      string         `json:"sn"`
			ScopeVersion                   string         `json:"sv"`
			ScopeAttributes                map[string]any `json:"sa"`
			ScopeDroppedAttributesCount    uint32         `json:"sd"`
			ResourceSchemaURL              string         `json:"ru"`
			SchemaURL                      string         `json:"su"`
		}{
			TimeUnixNano:                   ts,
			ObservedTimeUnixNano:           record.GetObservedTimeUnixNano(),
			TraceID:                        record.GetTraceId(),
			SpanID:                         record.GetSpanId(),
			Body:                           anyValue(record.GetBody()),
			EventName:                      record.GetEventName(),
			SeverityText:                   record.GetSeverityText(),
			SeverityNumber:                 int32(record.GetSeverityNumber()),
			Flags:                          record.GetFlags(),
			Attributes:                     attrs,
			DroppedAttributesCount:         record.GetDroppedAttributesCount(),
			ResourceAttributes:             resourceAttrs,
			ResourceDroppedAttributesCount: resource.GetDroppedAttributesCount(),
			ScopeName:                      scope.GetName(),
			ScopeVersion:                   scope.GetVersion(),
			ScopeAttributes:                kvToMap(nil, scope.GetAttributes()),
			ScopeDroppedAttributesCount:    scope.GetDroppedAttributesCount(),
			ResourceSchemaURL:              resourceSchemaURL,
			SchemaURL:                      scopeSchemaURL,
		}
		raw, err := json.Marshal(legacy)
		if err != nil {
			t.Fatalf("marshal legacy log fingerprint: %v", err)
		}
		sum := sha256.Sum256(raw)
		wantID := fmt.Sprintf("otlp_%d_%s", ts, hex.EncodeToString(sum[:16]))
		if evt["event_id"] != wantID {
			t.Fatalf("log event_id = %q, want %q", evt["event_id"], wantID)
		}
	})

	t.Run("traces", func(t *testing.T) {
		span := &tracev1.Span{
			TraceId:                traceID,
			SpanId:                 spanID,
			ParentSpanId:           parentSpanID,
			Name:                   "POST /v1/charge?a=1&b=2",
			Kind:                   tracev1.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano:      ts,
			EndTimeUnixNano:        ts + 50_000_000,
			Flags:                  1,
			DroppedAttributesCount: 4,
			Status:                 &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK, Message: "ok"},
			Attributes: []*commonv1.KeyValue{
				{Key: "http.method", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "POST"}}},
			},
			Events: []*tracev1.Span_Event{{TimeUnixNano: ts + 10_000_000, Name: "ev1"}},
			Links:  []*tracev1.Span_Link{{TraceId: traceID, SpanId: parentSpanID}},
		}
		req := &collectortracev1.ExportTraceServiceRequest{
			ResourceSpans: []*tracev1.ResourceSpans{{
				Resource:  resource,
				SchemaUrl: resourceSchemaURL,
				ScopeSpans: []*tracev1.ScopeSpans{{
					Scope:     scope,
					SchemaUrl: scopeSchemaURL,
					Spans:     []*tracev1.Span{span},
				}},
			}},
		}
		out, err := ConvertExportTraceRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
		if err != nil {
			t.Fatalf("ConvertExportTraceRequest: %v", err)
		}
		var evt map[string]any
		if err := json.Unmarshal(out[0], &evt); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}

		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		attrs := kvToMap(resourceAttrs, span.GetAttributes())
		attrs["otlp.signal"] = "trace"
		attrs["parent_span_id"] = formatHexID(span.GetParentSpanId())
		attrs["span.kind"] = spanKindString(span.GetKind())
		attrs["span.status_code"] = spanStatusCodeString(span.GetStatus().GetCode())
		attrs["span.status_message"] = span.GetStatus().GetMessage()
		attrs["scope.name"] = scope.GetName()
		attrs["scope.version"] = scope.GetVersion()
		attrs["span.events"] = convertSpanEvents(span.GetEvents())
		attrs["span.links"] = convertSpanLinks(span.GetLinks())

		legacy := struct {
			StartTimeUnixNano              uint64         `json:"st"`
			EndTimeUnixNano                uint64         `json:"et"`
			TraceID                        []byte         `json:"tr"`
			SpanID                         []byte         `json:"sp"`
			ParentSpanID                   []byte         `json:"ps"`
			Name                           string         `json:"n"`
			Kind                           int32          `json:"k"`
			StatusCode                     int32          `json:"sc"`
			StatusMessage                  string         `json:"sm"`
			Flags                          uint32         `json:"f"`
			Attributes                     map[string]any `json:"a"`
			DroppedAttributesCount         uint32         `json:"dc"`
			ResourceAttributes             map[string]any `json:"ra"`
			ResourceDroppedAttributesCount uint32         `json:"rd"`
			ScopeName                      string         `json:"sn"`
			ScopeVersion                   string         `json:"sv"`
			ScopeAttributes                map[string]any `json:"sa"`
			ScopeDroppedAttributesCount    uint32         `json:"sd"`
			ResourceSchemaURL              string         `json:"ru"`
			SchemaURL                      string         `json:"su"`
		}{
			StartTimeUnixNano:              ts,
			EndTimeUnixNano:                span.GetEndTimeUnixNano(),
			TraceID:                        span.GetTraceId(),
			SpanID:                         span.GetSpanId(),
			ParentSpanID:                   span.GetParentSpanId(),
			Name:                           span.GetName(),
			Kind:                           int32(span.GetKind()),
			StatusCode:                     int32(span.GetStatus().GetCode()),
			StatusMessage:                  span.GetStatus().GetMessage(),
			Flags:                          span.GetFlags(),
			Attributes:                     attrs,
			DroppedAttributesCount:         span.GetDroppedAttributesCount(),
			ResourceAttributes:             resourceAttrs,
			ResourceDroppedAttributesCount: resource.GetDroppedAttributesCount(),
			ScopeName:                      scope.GetName(),
			ScopeVersion:                   scope.GetVersion(),
			ScopeAttributes:                kvToMap(nil, scope.GetAttributes()),
			ScopeDroppedAttributesCount:    scope.GetDroppedAttributesCount(),
			ResourceSchemaURL:              resourceSchemaURL,
			SchemaURL:                      scopeSchemaURL,
		}
		raw, err := json.Marshal(legacy)
		if err != nil {
			t.Fatalf("marshal legacy trace fingerprint: %v", err)
		}
		sum := sha256.Sum256(raw)
		wantID := fmt.Sprintf("otlp_trace_%d_%s", ts, hex.EncodeToString(sum[:16]))
		if evt["event_id"] != wantID {
			t.Fatalf("trace event_id = %q, want %q", evt["event_id"], wantID)
		}
	})

	t.Run("metrics", func(t *testing.T) {
		histSum := 42.5
		req := &collectormetricsv1.ExportMetricsServiceRequest{
			ResourceMetrics: []*metricsv1.ResourceMetrics{{
				Resource:  resource,
				SchemaUrl: resourceSchemaURL,
				ScopeMetrics: []*metricsv1.ScopeMetrics{{
					Scope:     scope,
					SchemaUrl: scopeSchemaURL,
					Metrics: []*metricsv1.Metric{{
						Name:        "http.duration",
						Description: "Latency",
						Unit:        "ms",
						Data: &metricsv1.Metric_Histogram{
							Histogram: &metricsv1.Histogram{
								AggregationTemporality: metricsv1.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
								DataPoints: []*metricsv1.HistogramDataPoint{{
									StartTimeUnixNano: ts - 1_000_000_000,
									TimeUnixNano:      ts,
									Count:             5,
									Sum:               &histSum,
									BucketCounts:      []uint64{1, 3, 1},
									ExplicitBounds:    []float64{5.0, 15.0},
								}},
							},
						},
					}},
				}},
			}},
		}
		out, err := ConvertExportMetricsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
		if err != nil {
			t.Fatalf("ConvertExportMetricsRequest: %v", err)
		}
		var evt map[string]any
		if err := json.Unmarshal(out[0], &evt); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}

		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		attrs := kvToMap(resourceAttrs, nil)
		attrs["otlp.signal"] = "metric"
		attrs["metric.name"] = "http.duration"
		attrs["metric.description"] = "Latency"
		attrs["metric.unit"] = "ms"
		attrs["scope.name"] = scope.GetName()
		attrs["scope.version"] = scope.GetVersion()
		attrs["metric.type"] = "histogram"
		attrs["metric.aggregation_temporality"] = "delta"
		attrs["metric.count"] = uint64(5)
		attrs["metric.sum"] = 42.5
		attrs["metric.bucket_counts"] = []uint64{1, 3, 1}
		attrs["metric.explicit_bounds"] = []any{5.0, 15.0}

		legacy := struct {
			TimeUnixNano                   uint64         `json:"t"`
			StartTimeUnixNano              uint64         `json:"s"`
			MetricName                     string         `json:"mn"`
			Attributes                     map[string]any `json:"a"`
			ResourceAttributes             map[string]any `json:"ra"`
			ResourceDroppedAttributesCount uint32         `json:"rd"`
			ScopeName                      string         `json:"sn"`
			ScopeVersion                   string         `json:"sv"`
			ScopeAttributes                map[string]any `json:"sa"`
			ScopeDroppedAttributesCount    uint32         `json:"sd"`
			ResourceSchemaURL              string         `json:"ru"`
			SchemaURL                      string         `json:"su"`
		}{
			TimeUnixNano:                   ts,
			StartTimeUnixNano:              ts - 1_000_000_000,
			MetricName:                     "http.duration",
			Attributes:                     attrs,
			ResourceAttributes:             resourceAttrs,
			ResourceDroppedAttributesCount: resource.GetDroppedAttributesCount(),
			ScopeName:                      scope.GetName(),
			ScopeVersion:                   scope.GetVersion(),
			ScopeAttributes:                kvToMap(nil, scope.GetAttributes()),
			ScopeDroppedAttributesCount:    scope.GetDroppedAttributesCount(),
			ResourceSchemaURL:              resourceSchemaURL,
			SchemaURL:                      scopeSchemaURL,
		}
		raw, err := json.Marshal(legacy)
		if err != nil {
			t.Fatalf("marshal legacy metric fingerprint: %v", err)
		}
		sum := sha256.Sum256(raw)
		wantID := fmt.Sprintf("otlp_metric_%d_%s", ts, hex.EncodeToString(sum[:16]))
		if evt["event_id"] != wantID {
			t.Fatalf("metric event_id = %q, want %q", evt["event_id"], wantID)
		}
	})
}

func TestEventIDDeterministicForNonFiniteFloatsAcrossSignals(t *testing.T) {
	hasher := newCanonicalHasher()
	fragBuf := newCanonicalBuffer(128)
	resPrefix, err := encodeResourceFingerprintPrefix(fragBuf, map[string]any{}, 0)
	if err != nil {
		t.Fatalf("encodeResourceFingerprintPrefix: %v", err)
	}
	scopeSuffix, err := encodeScopeFingerprintSuffix(fragBuf, resPrefix, "", nil, map[string]any{}, "")
	if err != nil {
		t.Fatalf("encodeScopeFingerprintSuffix: %v", err)
	}

	span := &tracev1.Span{StartTimeUnixNano: 1000, Name: "nonfinite"}
	nanID1, err := eventIDFromSpanStreaming(hasher, span, map[string]any{"x": math.NaN()}, scopeSuffix)
	if err != nil {
		t.Fatalf("span NaN: %v", err)
	}
	nanID2, err := eventIDFromSpanStreaming(hasher, span, map[string]any{"x": math.NaN()}, scopeSuffix)
	if err != nil {
		t.Fatalf("span NaN replay: %v", err)
	}
	posInfID, err := eventIDFromSpanStreaming(hasher, span, map[string]any{"x": math.Inf(1)}, scopeSuffix)
	if err != nil {
		t.Fatalf("span +Inf: %v", err)
	}
	negInfID, err := eventIDFromSpanStreaming(hasher, span, map[string]any{"x": math.Inf(-1)}, scopeSuffix)
	if err != nil {
		t.Fatalf("span -Inf: %v", err)
	}
	strNanID, err := eventIDFromSpanStreaming(hasher, span, map[string]any{"x": "NaN"}, scopeSuffix)
	if err != nil {
		t.Fatalf("span string NaN: %v", err)
	}
	if nanID1 != nanID2 {
		t.Fatalf("span NaN ID not deterministic: %q != %q", nanID1, nanID2)
	}
	if nanID1 == posInfID || nanID1 == negInfID || posInfID == negInfID || nanID1 == strNanID {
		t.Fatalf("non-finite span IDs collided: nan=%q +inf=%q -inf=%q str=%q", nanID1, posInfID, negInfID, strNanID)
	}

	mNan1, err := eventIDFromMetricDataPointStreaming(hasher, 1000, 0, "m", map[string]any{"v": math.NaN()}, scopeSuffix)
	if err != nil {
		t.Fatalf("metric NaN: %v", err)
	}
	mNan2, err := eventIDFromMetricDataPointStreaming(hasher, 1000, 0, "m", map[string]any{"v": math.NaN()}, scopeSuffix)
	if err != nil {
		t.Fatalf("metric NaN replay: %v", err)
	}
	mNegInf, err := eventIDFromMetricDataPointStreaming(hasher, 1000, 0, "m", map[string]any{"v": math.Inf(-1)}, scopeSuffix)
	if err != nil {
		t.Fatalf("metric -Inf: %v", err)
	}
	if mNan1 != mNan2 {
		t.Fatalf("metric NaN ID not deterministic: %q != %q", mNan1, mNan2)
	}
	if mNan1 == mNegInf {
		t.Fatalf("metric NaN and -Inf collided: %q", mNan1)
	}
}

func TestCountExportRequestsMatchConvertOutputLength(t *testing.T) {
	if got := CountExportLogsRequest(nil); got != 0 {
		t.Fatalf("CountExportLogsRequest(nil) = %d, want 0", got)
	}
	if got := CountExportTraceRequest(nil); got != 0 {
		t.Fatalf("CountExportTraceRequest(nil) = %d, want 0", got)
	}
	if got := CountExportMetricsRequest(nil); got != 0 {
		t.Fatalf("CountExportMetricsRequest(nil) = %d, want 0", got)
	}

	logsReq := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{
			{ScopeLogs: []*logsv1.ScopeLogs{
				{LogRecords: []*logsv1.LogRecord{{TimeUnixNano: 1}, {TimeUnixNano: 2}}},
				{LogRecords: []*logsv1.LogRecord{{TimeUnixNano: 3}}},
			}},
		},
	}
	if got := CountExportLogsRequest(logsReq); got != 3 {
		t.Fatalf("CountExportLogsRequest = %d, want 3", got)
	}

	traceReq := &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{
			{ScopeSpans: []*tracev1.ScopeSpans{
				{Spans: []*tracev1.Span{{Name: "a"}, {Name: "b"}}},
			}},
		},
	}
	if got := CountExportTraceRequest(traceReq); got != 2 {
		t.Fatalf("CountExportTraceRequest = %d, want 2", got)
	}

	metricsReq := &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			ScopeMetrics: []*metricsv1.ScopeMetrics{{
				Metrics: []*metricsv1.Metric{
					nil,
					{Name: "empty"},
					{Name: "g", Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{nil, {TimeUnixNano: 1}}}}},
					{Name: "s", Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{DataPoints: []*metricsv1.NumberDataPoint{{TimeUnixNano: 2}}}}},
					{Name: "h", Data: &metricsv1.Metric_Histogram{Histogram: &metricsv1.Histogram{DataPoints: []*metricsv1.HistogramDataPoint{nil, {TimeUnixNano: 3}}}}},
					{Name: "sm", Data: &metricsv1.Metric_Summary{Summary: &metricsv1.Summary{DataPoints: []*metricsv1.SummaryDataPoint{{TimeUnixNano: 4}}}}},
					{Name: "eh", Data: &metricsv1.Metric_ExponentialHistogram{ExponentialHistogram: &metricsv1.ExponentialHistogram{DataPoints: []*metricsv1.ExponentialHistogramDataPoint{{TimeUnixNano: 5}}}}},
				},
			}},
		}},
	}
	if got := CountExportMetricsRequest(metricsReq); got != 5 {
		t.Fatalf("CountExportMetricsRequest = %d, want 5", got)
	}
	converted, err := ConvertExportMetricsRequest(metricsReq, Config{})
	if err != nil {
		t.Fatalf("ConvertExportMetricsRequest: %v", err)
	}
	if len(converted) != 5 {
		t.Fatalf("len(converted) = %d, want 5", len(converted))
	}
}
