package otlpconv

import (
	"encoding/json"
	"math"
	"testing"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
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

func TestConvertExportLogsRequestDuplicateIDsStableWithinSameBatch(t *testing.T) {
	record := &logsv1.LogRecord{
		TimeUnixNano: 1630000000000,
		Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.created"}},
	}
	buildIDs := func() []string {
		req := &collectorlogsv1.ExportLogsServiceRequest{
			ResourceLogs: []*logsv1.ResourceLogs{{
				ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{record, record}}},
			}},
		}
		out, err := ConvertExportLogsRequest(req, Config{})
		if err != nil {
			t.Fatalf("convert error: %v", err)
		}
		if len(out) != 2 {
			t.Fatalf("expected 2 events, got %d", len(out))
		}
		ids := make([]string, 0, len(out))
		for _, raw := range out {
			var event map[string]any
			if err := json.Unmarshal(raw, &event); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			id, ok := event["event_id"].(string)
			if !ok {
				t.Fatalf("event_id is not a string: %v", event["event_id"])
			}
			ids = append(ids, id)
		}
		return ids
	}

	first := buildIDs()
	replay := buildIDs()
	if first[0] == first[1] {
		t.Fatalf("identical records in one batch share event ID %q", first[0])
	}
	for i := range first {
		if replay[i] != first[i] {
			t.Fatalf("same-batch replay changed event ID %d: %q != %q", i, first[i], replay[i])
		}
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
		EventName:    "order.created",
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
	baseResourceSchemaURL := "resource-schema-v1"
	baseScopeSchemaURL := "scope-schema-v1"
	baseID := eventIDForContext(t, baseRecord, baseScope, baseResourceSchemaURL, baseScopeSchemaURL)

	tests := []struct {
		name              string
		record            *logsv1.LogRecord
		scope             *commonv1.InstrumentationScope
		resourceSchemaURL string
		scopeSchemaURL    string
	}{
		{
			name: "trace ID", record: &logsv1.LogRecord{TimeUnixNano: baseRecord.TimeUnixNano, Body: baseRecord.Body, TraceId: []byte{9, 2, 3}, SpanId: baseRecord.SpanId, EventName: baseRecord.EventName},
			scope: baseScope, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: baseScopeSchemaURL,
		},
		{
			name: "span ID", record: &logsv1.LogRecord{TimeUnixNano: baseRecord.TimeUnixNano, Body: baseRecord.Body, TraceId: baseRecord.TraceId, SpanId: []byte{9, 5, 6}, EventName: baseRecord.EventName},
			scope: baseScope, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: baseScopeSchemaURL,
		},
		{
			name: "event name", record: &logsv1.LogRecord{TimeUnixNano: baseRecord.TimeUnixNano, Body: baseRecord.Body, TraceId: baseRecord.TraceId, SpanId: baseRecord.SpanId, EventName: "order.deleted"},
			scope: baseScope, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: baseScopeSchemaURL,
		},
		{name: "scope name", record: baseRecord, scope: &commonv1.InstrumentationScope{Name: "other", Version: "1.0"}, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: baseScopeSchemaURL},
		{name: "scope version", record: baseRecord, scope: &commonv1.InstrumentationScope{Name: "logger", Version: "2.0"}, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: baseScopeSchemaURL},
		{name: "scope attributes", record: baseRecord, scope: scopeWithAttributes, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: baseScopeSchemaURL},
		{name: "resource schema URL", record: baseRecord, scope: baseScope, resourceSchemaURL: "resource-schema-v2", scopeSchemaURL: baseScopeSchemaURL},
		{name: "scope schema URL", record: baseRecord, scope: baseScope, resourceSchemaURL: baseResourceSchemaURL, scopeSchemaURL: "scope-schema-v2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			id := eventIDForContext(t, test.record, test.scope, test.resourceSchemaURL, test.scopeSchemaURL)
			if id == baseID {
				t.Fatalf("event_id did not include changed %s", test.name)
			}
		})
	}
}

func TestEventIDFingerprintPreservesNonFiniteScopeAttributes(t *testing.T) {
	record := &logsv1.LogRecord{TimeUnixNano: 1630000000000}
	scopeForValue := func(value float64, reverse bool) *commonv1.InstrumentationScope {
		nested := []*commonv1.KeyValue{
			{Key: "ratio", Value: doubleAttr(value)},
			{Key: "unit", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "percent"}}},
		}
		if reverse {
			nested[0], nested[1] = nested[1], nested[0]
		}
		attributes := []*commonv1.KeyValue{
			{
				Key: "metadata",
				Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_KvlistValue{
					KvlistValue: &commonv1.KeyValueList{Values: nested},
				}},
			},
			{Key: "component", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "worker"}}},
		}
		if reverse {
			attributes[0], attributes[1] = attributes[1], attributes[0]
		}
		return &commonv1.InstrumentationScope{Name: "logger", Version: "1.0", Attributes: attributes}
	}
	eventID := func(value float64, reverse bool, resourceSchemaURL string) string {
		id, err := eventIDFromRecord(record, nil, nil, resourceSchemaURL, scopeForValue(value, reverse), "scope-schema-v1")
		if err != nil {
			t.Fatalf("eventIDFromRecord: %v", err)
		}
		return id
	}

	nanID := eventID(math.NaN(), false, "resource-schema-v1")
	if replayID := eventID(math.NaN(), false, "resource-schema-v1"); replayID != nanID {
		t.Fatalf("non-finite scope ID is not deterministic: %q != %q", nanID, replayID)
	}
	if reorderedID := eventID(math.NaN(), true, "resource-schema-v1"); reorderedID != nanID {
		t.Fatalf("attribute order changed non-finite scope ID: %q != %q", nanID, reorderedID)
	}
	if otherSchemaID := eventID(math.NaN(), false, "resource-schema-v2"); otherSchemaID == nanID {
		t.Fatalf("different resource schema URLs share non-finite scope ID %q", nanID)
	}
	if infiniteID := eventID(math.Inf(1), false, "resource-schema-v1"); infiniteID == nanID {
		t.Fatalf("different non-finite scope values share event ID %q", nanID)
	}
}

func TestEventIDFingerprintIncludesResourceAndDroppedAttributeCounts(t *testing.T) {
	serviceName := func(value string) *commonv1.KeyValue {
		return &commonv1.KeyValue{
			Key:   "service.name",
			Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: value}},
		}
	}
	recordFor := func(dropped uint32) *logsv1.LogRecord {
		return &logsv1.LogRecord{
			TimeUnixNano:           1630000000000,
			Attributes:             []*commonv1.KeyValue{serviceName("record-service")},
			DroppedAttributesCount: dropped,
		}
	}
	resourceFor := func(name string, dropped uint32) *resourcev1.Resource {
		return &resourcev1.Resource{
			Attributes:             []*commonv1.KeyValue{serviceName(name)},
			DroppedAttributesCount: dropped,
		}
	}
	scopeFor := func(dropped uint32) *commonv1.InstrumentationScope {
		return &commonv1.InstrumentationScope{
			Name:                   "logger",
			Version:                "1.0",
			DroppedAttributesCount: dropped,
		}
	}
	identity := func(record *logsv1.LogRecord, resource *resourcev1.Resource, scope *commonv1.InstrumentationScope) string {
		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		attrs := kvToMap(resourceAttrs, record.GetAttributes())
		id, err := eventIDFromRecord(record, attrs, resource, "resource-schema-v1", scope, "scope-schema-v1")
		if err != nil {
			t.Fatalf("eventIDFromRecord: %v", err)
		}
		return id
	}

	baseID := identity(recordFor(0), resourceFor("resource-one", 0), scopeFor(0))
	tests := []struct {
		name     string
		record   *logsv1.LogRecord
		resource *resourcev1.Resource
		scope    *commonv1.InstrumentationScope
	}{
		{name: "resource attribute shadowed by record attribute", record: recordFor(0), resource: resourceFor("resource-two", 0), scope: scopeFor(0)},
		{name: "record dropped-attribute count", record: recordFor(1), resource: resourceFor("resource-one", 0), scope: scopeFor(0)},
		{name: "resource dropped-attribute count", record: recordFor(0), resource: resourceFor("resource-one", 1), scope: scopeFor(0)},
		{name: "scope dropped-attribute count", record: recordFor(0), resource: resourceFor("resource-one", 0), scope: scopeFor(1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if id := identity(test.record, test.resource, test.scope); id == baseID {
				t.Fatalf("event_id did not include changed %s", test.name)
			}
		})
	}
}

func eventIDForContext(t *testing.T, record *logsv1.LogRecord, scope *commonv1.InstrumentationScope, resourceSchemaURL, scopeSchemaURL string) string {
	t.Helper()
	req := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			SchemaUrl: resourceSchemaURL,
			ScopeLogs: []*logsv1.ScopeLogs{{Scope: scope, SchemaUrl: scopeSchemaURL, LogRecords: []*logsv1.LogRecord{record}}},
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

func TestConvertExportLogsRequestTraceAndSpanIDsAndStrictContract(t *testing.T) {
	traceID := []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98}
	spanID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}

	req := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{
					{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
				},
			},
			ScopeLogs: []*logsv1.ScopeLogs{{
				LogRecords: []*logsv1.LogRecord{
					{
						TimeUnixNano:   1630000000000,
						TraceId:        traceID,
						SpanId:         spanID,
						SeverityText:   "WARNING",
						SeverityNumber: logsv1.SeverityNumber_SEVERITY_NUMBER_WARN,
						Body:           &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "payment.slow"}},
					},
					{
						TimeUnixNano: 1630000001000,
						TraceId:      make([]byte, 16), // all zeros -> omitted
						SpanId:       make([]byte, 8),  // all zeros -> omitted
						Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "background.tick"}},
					},
				},
			}},
		}},
	}

	out, err := ConvertExportLogsRequest(req, Config{SchemaVersion: "v1", EventVersion: "v1", DefaultService: "otlp"})
	if err != nil {
		t.Fatalf("ConvertExportLogsRequest error: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 events, got %d", len(out))
	}

	for i, raw := range out {
		if err := speccontract.ValidateEventBytes(raw, true); err != nil {
			t.Fatalf("log event %d failed strict contract validation: %v (raw=%s)", i, err, string(raw))
		}
	}

	var first map[string]any
	if err := json.Unmarshal(out[0], &first); err != nil {
		t.Fatalf("unmarshal first: %v", err)
	}
	if first["trace_id"] != "deadbeef0123456789abcdeffedcba98" {
		t.Fatalf("trace_id = %v, want 32-char lowercase hex", first["trace_id"])
	}
	if first["span_id"] != "0102030405060708" {
		t.Fatalf("span_id = %v, want 16-char lowercase hex", first["span_id"])
	}
	if first["level"] != "warn" {
		t.Fatalf("level = %v, want warn", first["level"])
	}

	var second map[string]any
	if err := json.Unmarshal(out[1], &second); err != nil {
		t.Fatalf("unmarshal second: %v", err)
	}
	if _, ok := second["trace_id"]; ok {
		t.Fatalf("zero trace_id must be omitted, got %v", second["trace_id"])
	}
	if _, ok := second["span_id"]; ok {
		t.Fatalf("zero span_id must be omitted, got %v", second["span_id"])
	}
	if _, ok := second["level"]; ok {
		t.Fatalf("unspecified level must be omitted, got %v", second["level"])
	}
}
