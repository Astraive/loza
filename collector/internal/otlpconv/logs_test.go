package otlpconv

import (
	"encoding/json"
	"math"
	"testing"

	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
)

func TestConvertExportLogsRequestUniqueEventIDsForSharedTimestamp(t *testing.T) {
	// Two distinct records that share the same nanosecond timestamp must not
	// receive the same event_id: downstream uses event_id as an idempotency key,
	// so a collision would cause a legitimate event to be dropped as a duplicate.
	newRecord := func(body string, attrs ...*commonv1.KeyValue) *logsv1.LogRecord {
		return &logsv1.LogRecord{
			TimeUnixNano: 1630000000000,
			Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: body}},
			SeverityText: "INFO",
			Attributes:   attrs,
		}
	}
	kv := func(k, v string) *commonv1.KeyValue {
		return &commonv1.KeyValue{Key: k, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: v}}}
	}

	req := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
				{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
			}},
			ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{
				newRecord("order.created", kv("order_id", "a")),
				newRecord("order.shipped", kv("order_id", "b")),
				newRecord("order.created", kv("order_id", "a")), // byte-identical to the first
				newRecord("order.created", kv("order_id", "c")),
			}}},
		}},
	}

	out, err := ConvertExportLogsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "default"})
	if err != nil {
		t.Fatalf("convert error: %v", err)
	}
	if len(out) != 4 {
		t.Fatalf("expected 4 events, got %d", len(out))
	}

	seen := map[string]int{}
	for i, raw := range out {
		var evt map[string]interface{}
		if err := json.Unmarshal(raw, &evt); err != nil {
			t.Fatalf("event %d unmarshal: %v", i, err)
		}
		id, ok := evt["event_id"].(string)
		if !ok || id == "" {
			t.Fatalf("event %d missing event_id: %v", i, evt["event_id"])
		}
		seen[id]++
	}
	if len(seen) != len(out) {
		t.Fatalf("event_id collision: %d unique IDs for %d events: %v", len(seen), len(out), seen)
	}
}

func TestConvertExportLogsRequestEventIDIsStableForIdenticalRecord(t *testing.T) {
	// Event IDs must stay deterministic so a replayed export dedupes correctly.
	record := &logsv1.LogRecord{
		TimeUnixNano:         1630000000000,
		ObservedTimeUnixNano: 1630000000001,
		Body:                 &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.created"}},
		SeverityText:         "INFO",
		Attributes: []*commonv1.KeyValue{
			{Key: "order_id", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "a"}}},
		},
	}
	build := func(records []*logsv1.LogRecord) string {
		req := &collectorlogsv1.ExportLogsServiceRequest{
			ResourceLogs: []*logsv1.ResourceLogs{{
				ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: records}},
			}},
		}
		out, err := ConvertExportLogsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1"})
		if err != nil {
			t.Fatalf("convert error: %v", err)
		}
		var evt map[string]interface{}
		if err := json.Unmarshal(out[0], &evt); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return evt["event_id"].(string)
	}

	first := build([]*logsv1.LogRecord{record})
	replay := build([]*logsv1.LogRecord{record})
	if first != replay {
		t.Fatalf("event_id is not stable for identical records: %q != %q", first, replay)
	}
}

func TestConvertExportLogsRequestEventIDIncludesOTLPContext(t *testing.T) {
	baseRecord := &logsv1.LogRecord{
		TimeUnixNano: 1630000000000,
		Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.created"}},
		TraceId:      []byte{1, 2, 3},
		SpanId:       []byte{4, 5, 6},
	}
	baseScope := &commonv1.InstrumentationScope{Name: "logger", Version: "1.0"}
	scopeWithAttributes := &commonv1.InstrumentationScope{
		Name:    "logger",
		Version: "1.0",
		Attributes: []*commonv1.KeyValue{{
			Key:   "component",
			Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "worker"}},
		}},
	}
	baseID := eventIDForContext(t, baseRecord, baseScope, "schema-v1")

	tests := []struct {
		name      string
		record    *logsv1.LogRecord
		scope     *commonv1.InstrumentationScope
		schemaURL string
	}{
		{name: "trace ID", record: &logsv1.LogRecord{TimeUnixNano: baseRecord.TimeUnixNano, Body: baseRecord.Body, TraceId: []byte{9, 2, 3}, SpanId: baseRecord.SpanId}, scope: baseScope, schemaURL: "schema-v1"},
		{name: "span ID", record: &logsv1.LogRecord{TimeUnixNano: baseRecord.TimeUnixNano, Body: baseRecord.Body, TraceId: baseRecord.TraceId, SpanId: []byte{9, 5, 6}}, scope: baseScope, schemaURL: "schema-v1"},
		{name: "scope name", record: baseRecord, scope: &commonv1.InstrumentationScope{Name: "other", Version: "1.0"}, schemaURL: "schema-v1"},
		{name: "scope version", record: baseRecord, scope: &commonv1.InstrumentationScope{Name: "logger", Version: "2.0"}, schemaURL: "schema-v1"},
		{name: "scope attributes", record: baseRecord, scope: scopeWithAttributes, schemaURL: "schema-v1"},
		{name: "schema URL", record: baseRecord, scope: baseScope, schemaURL: "schema-v2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			id := eventIDForContext(t, test.record, test.scope, test.schemaURL)
			if id == baseID {
				t.Fatalf("event_id did not include changed %s", test.name)
			}
		})
	}
}

func TestEventIDFingerprintPreservesNonFiniteScopeAttributes(t *testing.T) {
	record := &logsv1.LogRecord{TimeUnixNano: 1630000000000}
	scopeForValue := func(value float64) *commonv1.InstrumentationScope {
		return &commonv1.InstrumentationScope{
			Name:    "logger",
			Version: "1.0",
			Attributes: []*commonv1.KeyValue{{
				Key: "ratio",
				Value: &commonv1.AnyValue{
					Value: &commonv1.AnyValue_DoubleValue{DoubleValue: value},
				},
			}},
		}
	}
	eventID := func(value float64) string {
		id, err := eventIDFromRecord(record, nil, nil, scopeForValue(value), "schema-v1")
		if err != nil {
			t.Fatalf("eventIDFromRecord: %v", err)
		}
		return id
	}

	nanID := eventID(math.NaN())
	if replayID := eventID(math.NaN()); replayID != nanID {
		t.Fatalf("non-finite scope ID is not deterministic: %q != %q", nanID, replayID)
	}
	if infiniteID := eventID(math.Inf(1)); infiniteID == nanID {
		t.Fatalf("different non-finite scope values share event ID %q", nanID)
	}
}

func eventIDForContext(t *testing.T, record *logsv1.LogRecord, scope *commonv1.InstrumentationScope, schemaURL string) string {
	t.Helper()
	req := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			ScopeLogs: []*logsv1.ScopeLogs{{Scope: scope, SchemaUrl: schemaURL, LogRecords: []*logsv1.LogRecord{record}}},
		}},
	}
	out, err := ConvertExportLogsRequest(req, Config{})
	if err != nil {
		t.Fatalf("convert error: %v", err)
	}
	var evt map[string]any
	if err := json.Unmarshal(out[0], &evt); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return evt["event_id"].(string)
}

func TestConvertExportLogsRequestBasic(t *testing.T) {
	req := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{
			{
				Resource:  &resourcev1.Resource{Attributes: []*commonv1.KeyValue{{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}}}},
				ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{TimeUnixNano: 1630000000000, Body: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.created"}}, SeverityText: "INFO"}}}},
			},
		},
	}
	out, err := ConvertExportLogsRequest(req, Config{SchemaVersion: "1", EventVersion: "1", DefaultService: "default"})
	if err != nil {
		t.Fatalf("convert error: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 event, got %d", len(out))
	}
	var evt map[string]interface{}
	if err := json.Unmarshal(out[0], &evt); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if evt["service"] != "checkout" {
		t.Fatalf("expected service checkout, got %v", evt["service"])
	}
	if evt["event"] != "order.created" {
		t.Fatalf("expected event name, got %v", evt["event"])
	}
}

// TestSeverityNumberIntAttributeOutcome reproduces the case where a
// severity_number attribute is supplied as an OTLP integer value. anyValue
// decodes AnyValue_IntValue to int64, while severityToOutcome historically
// matched only float64, so the fallback could never match and always returned
// "unknown".
func TestSeverityNumberIntAttributeOutcome(t *testing.T) {
	tests := []struct {
		name  string
		value *commonv1.AnyValue
		want  string
	}{
		{"int info", intAttr(9), "success"},
		{"int warn", intAttr(13), "partial"},
		{"int error", intAttr(17), "error"},
		{"int fatal", intAttr(21), "error"},
		{"double info", doubleAttr(9), "success"},
		{"double warn", doubleAttr(14), "partial"},
		{"double error", doubleAttr(18), "error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &collectorlogsv1.ExportLogsServiceRequest{
				ResourceLogs: []*logsv1.ResourceLogs{
					{
						ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{
							TimeUnixNano: 1630000000000,
							Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "log"}},
							Attributes: []*commonv1.KeyValue{{
								Key:   "severity_number",
								Value: tc.value,
							}},
						}}}},
					},
				},
			}
			out, err := ConvertExportLogsRequest(req, Config{SchemaVersion: "1", EventVersion: "1", DefaultService: "default"})
			if err != nil {
				t.Fatalf("convert error: %v", err)
			}
			if len(out) != 1 {
				t.Fatalf("expected 1 event, got %d", len(out))
			}
			var evt map[string]interface{}
			if err := json.Unmarshal(out[0], &evt); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if evt["outcome"] != tc.want {
				t.Fatalf("expected outcome %q, got %v", tc.want, evt["outcome"])
			}
		})
	}
}

func TestSeverityToOutcomeNumericTypes(t *testing.T) {
	tests := []struct {
		name string
		in   any
		want string
	}{
		{"int64", int64(9), "success"},
		{"float64", float64(9), "success"},
		{"int", int(13), "partial"},
		{"int32", int32(17), "error"},
		{"fractional float", float64(9.5), "unknown"},
		{"out of range", int64(99), "unknown"},
		{"non numeric", "9", "unknown"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			attrs := map[string]any{"severity_number": tc.in}
			if got := severityToOutcome(attrs); got != tc.want {
				t.Fatalf("severityToOutcome(%v (%T)) = %q, want %q", tc.in, tc.in, got, tc.want)
			}
		})
	}
	if got := severityToOutcome(map[string]any{}); got != "unknown" {
		t.Fatalf("severityToOutcome(missing) = %q, want unknown", got)
	}
}

func intAttr(v int64) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: v}}
}

func doubleAttr(v float64) *commonv1.AnyValue {
	return &commonv1.AnyValue{Value: &commonv1.AnyValue_DoubleValue{DoubleValue: v}}
}

func TestOutcomeFromAttrsFallsThroughOnUnrecognizedValue(t *testing.T) {
	tests := []struct {
		name  string
		attrs map[string]any
		want  string
	}{
		{
			name:  "unrecognized first key falls through to valid second key",
			attrs: map[string]any{"event.outcome": "bogus", "outcome": "error"},
			want:  "error",
		},
		{
			name:  "unrecognized keys fall through to severity fallback",
			attrs: map[string]any{"event.outcome": "bogus", "outcome": "bogus", "severity_number": float64(9)},
			want:  "success",
		},
		{
			name:  "unrecognized first key alone still yields unknown",
			attrs: map[string]any{"event.outcome": "bogus"},
			want:  "unknown",
		},
		{
			name:  "recognized first key still wins over second key",
			attrs: map[string]any{"event.outcome": "success", "outcome": "error"},
			want:  "success",
		},
		{
			name:  "canceled alias is normalized to cancelled",
			attrs: map[string]any{"event.outcome": "bogus", "outcome": "canceled"},
			want:  "cancelled",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := outcomeFromAttrs(tt.attrs); got != tt.want {
				t.Fatalf("outcomeFromAttrs(%v) = %q, want %q", tt.attrs, got, tt.want)
			}
		})
	}
}
