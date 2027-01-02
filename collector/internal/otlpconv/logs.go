package otlpconv

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
)

type Config struct {
	SchemaVersion  string
	EventVersion   string
	DefaultService string
}

// CountExportLogsRequest returns the exact number of events that
// ConvertExportLogsRequest will emit for req without allocating event slices.
func CountExportLogsRequest(req *collectorlogsv1.ExportLogsServiceRequest) int {
	if req == nil {
		return 0
	}
	return countResourceLogs(req.ResourceLogs)
}

func countResourceLogs(resourceLogs []*logsv1.ResourceLogs) int {
	total := 0
	for _, resourceLog := range resourceLogs {
		for _, scopeLogs := range resourceLog.GetScopeLogs() {
			total += len(scopeLogs.GetLogRecords())
		}
	}
	return total
}

func ConvertExportLogsRequest(req *collectorlogsv1.ExportLogsServiceRequest, cfg Config) ([][]byte, error) {
	if req == nil {
		return nil, nil
	}
	return convertResourceLogs(req.ResourceLogs, cfg)
}

func convertResourceLogs(resourceLogs []*logsv1.ResourceLogs, cfg Config) ([][]byte, error) {
	total := countResourceLogs(resourceLogs)
	out := make([][]byte, 0, total)
	// Only the timestamp was used to build event_id previously, so every record
	// sharing a timestamp collided. Track how often each deterministic base ID
	// occurs within this request so even byte-identical records get unique IDs.
	idOccurrences := make(map[string]int, total)
	schemaVersion := fallbackString(cfg.SchemaVersion, "v1")
	eventVersion := fallbackString(cfg.EventVersion, "v1")
	hasher := newCanonicalHasher()
	fragBuf := newCanonicalBuffer(512)

	for _, resourceLog := range resourceLogs {
		resource := resourceLog.GetResource()
		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		service, environment, release := extractResourceContext(resourceAttrs)
		resourcePrefix, err := encodeResourceFingerprintPrefix(fragBuf, resourceAttrs, resource.GetDroppedAttributesCount())
		if err != nil {
			return nil, fmt.Errorf("encode OTLP resource identity: %w", err)
		}
		resourceSchemaURL := resourceLog.GetSchemaUrl()
		for _, scopeLogs := range resourceLog.GetScopeLogs() {
			scope := scopeLogs.GetScope()
			scopeAttrs := kvToMap(nil, scope.GetAttributes())
			scopeSuffix, err := encodeScopeFingerprintSuffix(fragBuf, resourcePrefix, resourceSchemaURL, scope, scopeAttrs, scopeLogs.GetSchemaUrl())
			if err != nil {
				return nil, fmt.Errorf("encode OTLP scope identity: %w", err)
			}
			for _, record := range scopeLogs.GetLogRecords() {
				attrs := kvToMap(resourceAttrs, record.GetAttributes())
				bodyVal := anyValue(record.GetBody())
				baseID, err := eventIDFromRecordStreaming(hasher, record, bodyVal, attrs, scopeSuffix)
				if err != nil {
					return nil, fmt.Errorf("encode OTLP event identity: %w", err)
				}
				occurrence := idOccurrences[baseID]
				idOccurrences[baseID] = occurrence + 1
				eventID := baseID
				if occurrence > 0 {
					eventID = baseID + "_" + strconv.Itoa(occurrence)
				}
				event := map[string]any{
					"schema_version": schemaVersion,
					"event_version":  eventVersion,
					"timestamp":      timestampFromNano(record.GetTimeUnixNano(), record.GetObservedTimeUnixNano()),
					"event_id":       eventID,
					"service":        fallbackString(service, cfg.DefaultService, "otlp"),
					"event":          bodyValueToEventName(bodyVal),
					"kind":           "log",
					"outcome":        outcomeFromAttrs(attrs),
					"attrs":          attrs,
					"source": map[string]any{
						"sdk": "otlp",
					},
				}
				if level := normalizeLogLevel(record.GetSeverityText(), record.GetSeverityNumber()); level != "" {
					event["level"] = level
				}
				if traceID := formatHexID(record.GetTraceId()); traceID != "" {
					event["trace_id"] = traceID
				}
				if spanID := formatHexID(record.GetSpanId()); spanID != "" {
					event["span_id"] = spanID
				}
				if release != "" {
					event["release"] = release
				}
				if errors := errorsFromAttrs(attrs); len(errors) > 0 {
					event["errors"] = errors
				}
				traceFlags := traceFlagsFromRecord(record)
				if traceFlags != "" {
					event["trace_flags"] = traceFlags
				}
				if environment != "" {
					event["deployment"] = map[string]any{"environment": environment}
				}
				raw, err := json.Marshal(event)
				if err != nil {
					return nil, err
				}
				out = append(out, raw)
			}
		}
	}
	return out, nil
}

// eventIDFromRecord builds a deterministic, content-based event ID. A
// timestamp alone is not unique, so the fingerprint includes record and
// resource/scope context to keep IDs stable across replayed records.
// Exact duplicate records have no source-level identity; convertResourceLogs
// disambiguates them only within the current export request.
func eventIDFromRecord(record *logsv1.LogRecord, attrs map[string]any, resource *resourcev1.Resource, resourceSchemaURL string, scope *commonv1.InstrumentationScope, schemaURL string) (string, error) {
	resourceAttrs := kvToMap(nil, resource.GetAttributes())
	scopeAttrs := kvToMap(nil, scope.GetAttributes())
	fragBuf := newCanonicalBuffer(512)
	resourcePrefix, err := encodeResourceFingerprintPrefix(fragBuf, resourceAttrs, resource.GetDroppedAttributesCount())
	if err != nil {
		return "", err
	}
	scopeSuffix, err := encodeScopeFingerprintSuffix(fragBuf, resourcePrefix, resourceSchemaURL, scope, scopeAttrs, schemaURL)
	if err != nil {
		return "", err
	}
	return eventIDFromRecordStreaming(newCanonicalHasher(), record, anyValue(record.GetBody()), attrs, scopeSuffix)
}

func eventIDFromRecordStreaming(w *canonicalWriter, record *logsv1.LogRecord, bodyVal any, attrs map[string]any, scopeSuffix []byte) (string, error) {
	timestamp := record.GetTimeUnixNano()
	w.resetHash()
	w.writeRaw(`{"t":`)
	w.writeUint64(timestamp)
	w.writeRaw(`,"o":`)
	w.writeUint64(record.GetObservedTimeUnixNano())
	w.writeRaw(`,"tr":`)
	w.writeBytes(record.GetTraceId())
	w.writeRaw(`,"sp":`)
	w.writeBytes(record.GetSpanId())
	w.writeRaw(`,"b":`)
	if err := w.writeValue(bodyVal); err != nil {
		return "", err
	}
	w.writeRaw(`,"en":`)
	w.writeString(record.GetEventName())
	w.writeRaw(`,"s":`)
	w.writeString(record.GetSeverityText())
	w.writeRaw(`,"n":`)
	w.writeInt64(int64(record.GetSeverityNumber()))
	w.writeRaw(`,"f":`)
	w.writeUint64(uint64(record.GetFlags()))
	w.writeRaw(`,"a":`)
	if err := w.writeMap(attrs); err != nil {
		return "", err
	}
	w.writeRaw(`,"dc":`)
	w.writeUint64(uint64(record.GetDroppedAttributesCount()))
	w.writeRawBytes(scopeSuffix)
	return formatEventID("otlp_", timestamp, w.sum256()), nil
}

func outcomeFromAttrs(attrs map[string]any) string {
	for _, key := range []string{"event.outcome", "outcome"} {
		if v, ok := attrs[key].(string); ok {
			v = strings.ToLower(strings.TrimSpace(v))
			switch v {
			case "success", "error", "partial", "abandoned", "retried",
				"cancelled", "canceled", "timeout", "skipped", "rejected",
				"quarantined", "unknown":
				if v == "canceled" {
					return "cancelled"
				}
				return v
			default:
				// An unrecognized value on one key must not abort the
				// remaining candidates or the severity fallback.
				continue
			}
		}
	}
	// Map from SeverityNumber as fallback
	return severityToOutcome(attrs)
}

func severityToOutcome(attrs map[string]any) string {
	sevNum, ok := attrs["severity_number"]
	if !ok {
		return "unknown"
	}
	n, ok := numericSeverity(sevNum)
	if !ok {
		return "unknown"
	}
	switch n {
	case 9, 10, 11, 12:
		return "success"
	case 13, 14, 15, 16:
		return "partial"
	case 17, 18, 19, 20:
		return "error"
	case 21, 22, 23, 24:
		return "error"
	}
	return "unknown"
}

// numericSeverity normalizes a severity_number attribute to an integer. OTLP
// integer values decode to int64 while double values decode to float64; those
// representations never compare equal in a Go interface switch (int64(9) !=
// float64(9)), so both must be normalized before the outcome lookup.
func numericSeverity(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	case float64:
		if n != float64(int64(n)) {
			return 0, false
		}
		return int64(n), true
	default:
		return 0, false
	}
}

func errorsFromAttrs(attrs map[string]any) []any {
	if raw, ok := attrs["event.errors"]; ok {
		if arr, ok := raw.([]any); ok {
			return arr
		}
	}
	if raw, ok := attrs["errors"]; ok {
		if arr, ok := raw.([]any); ok {
			return arr
		}
	}
	return nil
}

func traceFlagsFromRecord(record *logsv1.LogRecord) string {
	flags := record.GetFlags()
	if flags&0xFF != 0 {
		return fmt.Sprintf("%02x", flags&0xFF)
	}
	return ""
}

func kvToMap(base map[string]any, attrs []*commonv1.KeyValue) map[string]any {
	out := make(map[string]any, len(base)+len(attrs))
	for k, v := range base {
		out[k] = v
	}
	for _, attr := range attrs {
		out[attr.GetKey()] = anyValue(attr.GetValue())
	}
	return out
}

func anyValue(v *commonv1.AnyValue) any {
	if v == nil {
		return ""
	}
	switch value := v.GetValue().(type) {
	case *commonv1.AnyValue_StringValue:
		return value.StringValue
	case *commonv1.AnyValue_BoolValue:
		return value.BoolValue
	case *commonv1.AnyValue_IntValue:
		return value.IntValue
	case *commonv1.AnyValue_DoubleValue:
		return value.DoubleValue
	case *commonv1.AnyValue_ArrayValue:
		values := value.ArrayValue.GetValues()
		out := make([]any, 0, len(values))
		for _, item := range values {
			out = append(out, anyValue(item))
		}
		return out
	case *commonv1.AnyValue_KvlistValue:
		values := value.KvlistValue.GetValues()
		m := make(map[string]any, len(values))
		for _, item := range values {
			m[item.GetKey()] = anyValue(item.GetValue())
		}
		return m
	case *commonv1.AnyValue_BytesValue:
		return string(value.BytesValue)
	default:
		return ""
	}
}

func timestampFromNano(primary uint64, fallback uint64) string {
	for _, value := range []uint64{primary, fallback} {
		if value == 0 {
			continue
		}
		return time.Unix(0, int64(value)).UTC().Format(time.RFC3339Nano)
	}
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func bodyToEventName(v *commonv1.AnyValue) string {
	return bodyValueToEventName(anyValue(v))
}

func bodyValueToEventName(value any) string {
	switch typed := value.(type) {
	case string:
		if strings.TrimSpace(typed) != "" {
			return typed
		}
	case int64:
		return strconv.FormatInt(typed, 10)
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	case bool:
		if typed {
			return "true"
		}
		return "false"
	}
	return "otlp.log"
}

func stringValue(v any) string {
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func fallbackString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

// formatHexID encodes non-zero OTLP ID bytes (trace_id, span_id, parent_span_id)
// as lowercase hex. All-zero or empty byte slices return "".
func formatHexID(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	nonZero := false
	for _, b := range raw {
		if b != 0 {
			nonZero = true
			break
		}
	}
	if !nonZero {
		return ""
	}
	return hex.EncodeToString(raw)
}

func extractResourceContext(resourceAttrs map[string]any) (service, environment, release string) {
	service = stringValue(resourceAttrs["service.name"])
	environment = fallbackString(
		stringValue(resourceAttrs["deployment.environment"]),
		stringValue(resourceAttrs["deployment.environment.name"]),
	)
	release = stringValue(resourceAttrs["service.version"])
	return service, environment, release
}

func normalizeLogLevel(severityText string, severityNumber logsv1.SeverityNumber) string {
	switch strings.ToLower(strings.TrimSpace(severityText)) {
	case "trace", "trace2", "trace3", "trace4", "debug", "debug2", "debug3", "debug4":
		return "debug"
	case "info", "info2", "info3", "info4":
		return "info"
	case "notice":
		return "notice"
	case "warn", "warn2", "warn3", "warn4", "warning":
		return "warn"
	case "error", "error2", "error3", "error4":
		return "error"
	case "fatal", "fatal2", "fatal3", "fatal4", "critical":
		return "fatal"
	}
	n := int32(severityNumber)
	switch {
	case n >= 1 && n <= 8:
		return "debug"
	case n >= 9 && n <= 12:
		return "info"
	case n >= 13 && n <= 16:
		return "warn"
	case n >= 17 && n <= 20:
		return "error"
	case n >= 21 && n <= 24:
		return "fatal"
	default:
		return ""
	}
}

// sanitizeJSONFloat converts non-finite float64 values (NaN, +Inf, -Inf) into
// string representations so json.Marshal never fails on OTLP numeric fields.
func sanitizeJSONFloat(v float64) any {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	default:
		return v
	}
}
