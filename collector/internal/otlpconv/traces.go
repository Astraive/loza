package otlpconv

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
)

// CountExportTraceRequest returns the exact number of events that
// ConvertExportTraceRequest will emit for req without allocating event slices.
func CountExportTraceRequest(req *collectortracev1.ExportTraceServiceRequest) int {
	if req == nil {
		return 0
	}
	return countResourceSpans(req.ResourceSpans)
}

func countResourceSpans(resourceSpans []*tracev1.ResourceSpans) int {
	total := 0
	for _, resourceSpan := range resourceSpans {
		for _, scopeSpans := range resourceSpan.GetScopeSpans() {
			total += len(scopeSpans.GetSpans())
		}
	}
	return total
}

// ConvertExportTraceRequest converts an OTLP ExportTraceServiceRequest into
// canonical Loza v1 event JSON payloads.
func ConvertExportTraceRequest(req *collectortracev1.ExportTraceServiceRequest, cfg Config) ([][]byte, error) {
	if req == nil {
		return nil, nil
	}
	return convertResourceSpans(req.ResourceSpans, cfg)
}

func convertResourceSpans(resourceSpans []*tracev1.ResourceSpans, cfg Config) ([][]byte, error) {
	total := countResourceSpans(resourceSpans)
	out := make([][]byte, 0, total)
	idOccurrences := make(map[string]int, total)
	schemaVersion := fallbackString(cfg.SchemaVersion, "v1")
	eventVersion := fallbackString(cfg.EventVersion, "v1")
	hasher := newCanonicalHasher()
	fragBuf := newCanonicalBuffer(512)

	for _, resourceSpan := range resourceSpans {
		resource := resourceSpan.GetResource()
		resourceAttrs := kvToMap(nil, resource.GetAttributes())
		service, environment, release := extractResourceContext(resourceAttrs)
		resourcePrefix, err := encodeResourceFingerprintPrefix(fragBuf, resourceAttrs, resource.GetDroppedAttributesCount())
		if err != nil {
			return nil, fmt.Errorf("encode OTLP resource identity: %w", err)
		}
		resourceSchemaURL := resourceSpan.GetSchemaUrl()

		for _, scopeSpans := range resourceSpan.GetScopeSpans() {
			scope := scopeSpans.GetScope()
			scopeAttrs := kvToMap(nil, scope.GetAttributes())
			scopeSuffix, err := encodeScopeFingerprintSuffix(fragBuf, resourcePrefix, resourceSchemaURL, scope, scopeAttrs, scopeSpans.GetSchemaUrl())
			if err != nil {
				return nil, fmt.Errorf("encode OTLP scope identity: %w", err)
			}
			for _, span := range scopeSpans.GetSpans() {
				attrs := kvToMap(resourceAttrs, span.GetAttributes())
				attrs["otlp.signal"] = "trace"
				if parentSpanID := formatHexID(span.GetParentSpanId()); parentSpanID != "" {
					attrs["parent_span_id"] = parentSpanID
				}
				attrs["span.kind"] = spanKindString(span.GetKind())
				if status := span.GetStatus(); status != nil {
					attrs["span.status_code"] = spanStatusCodeString(status.GetCode())
					if msg := strings.TrimSpace(status.GetMessage()); msg != "" {
						attrs["span.status_message"] = msg
					}
				} else {
					attrs["span.status_code"] = "unset"
				}
				if scope != nil {
					if name := strings.TrimSpace(scope.GetName()); name != "" {
						attrs["scope.name"] = name
					}
					if ver := strings.TrimSpace(scope.GetVersion()); ver != "" {
						attrs["scope.version"] = ver
					}
				}
				if spanEvents := convertSpanEvents(span.GetEvents()); len(spanEvents) > 0 {
					attrs["span.events"] = spanEvents
				}
				if spanLinks := convertSpanLinks(span.GetLinks()); len(spanLinks) > 0 {
					attrs["span.links"] = spanLinks
				}

				baseID, err := eventIDFromSpanStreaming(hasher, span, attrs, scopeSuffix)
				if err != nil {
					return nil, fmt.Errorf("encode OTLP span identity: %w", err)
				}
				occurrence := idOccurrences[baseID]
				idOccurrences[baseID] = occurrence + 1
				eventID := baseID
				if occurrence > 0 {
					eventID = baseID + "_" + strconv.Itoa(occurrence)
				}

				startNano := span.GetStartTimeUnixNano()
				endNano := span.GetEndTimeUnixNano()

				event := map[string]any{
					"schema_version": schemaVersion,
					"event_version":  eventVersion,
					"timestamp":      timestampFromNano(startNano, endNano),
					"event_id":       eventID,
					"service":        fallbackString(service, cfg.DefaultService, "otlp"),
					"event":          fallbackString(strings.TrimSpace(span.GetName()), "otlp.span"),
					"kind":           "event",
					"outcome":        outcomeFromSpan(span, attrs),
					"attrs":          attrs,
					"source": map[string]any{
						"sdk": "otlp",
					},
				}
				if startNano > 0 {
					event["started_at"] = timestampFromNano(startNano, 0)
				}
				if endNano > 0 {
					event["finished_at"] = timestampFromNano(endNano, 0)
				}
				if startNano > 0 && endNano >= startNano {
					event["duration_ms"] = int64((endNano - startNano) / 1_000_000)
				}
				if traceID := formatHexID(span.GetTraceId()); traceID != "" {
					event["trace_id"] = traceID
				}
				if spanID := formatHexID(span.GetSpanId()); spanID != "" {
					event["span_id"] = spanID
				}
				if flags := span.GetFlags(); flags&0xFF != 0 {
					event["trace_flags"] = fmt.Sprintf("%02x", flags&0xFF)
				}
				if release != "" {
					event["release"] = release
				}
				if environment != "" {
					event["deployment"] = map[string]any{"environment": environment}
				}
				if errs := errorsFromAttrs(attrs); len(errs) > 0 {
					event["errors"] = errs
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

func eventIDFromSpanStreaming(w *canonicalWriter, span *tracev1.Span, attrs map[string]any, scopeSuffix []byte) (string, error) {
	timestamp := span.GetStartTimeUnixNano()
	w.resetHash()
	w.writeRaw(`{"st":`)
	w.writeUint64(timestamp)
	w.writeRaw(`,"et":`)
	w.writeUint64(span.GetEndTimeUnixNano())
	w.writeRaw(`,"tr":`)
	w.writeBytes(span.GetTraceId())
	w.writeRaw(`,"sp":`)
	w.writeBytes(span.GetSpanId())
	w.writeRaw(`,"ps":`)
	w.writeBytes(span.GetParentSpanId())
	w.writeRaw(`,"n":`)
	w.writeString(span.GetName())
	w.writeRaw(`,"k":`)
	w.writeInt64(int64(span.GetKind()))
	w.writeRaw(`,"sc":`)
	w.writeInt64(int64(span.GetStatus().GetCode()))
	w.writeRaw(`,"sm":`)
	w.writeString(span.GetStatus().GetMessage())
	w.writeRaw(`,"f":`)
	w.writeUint64(uint64(span.GetFlags()))
	w.writeRaw(`,"a":`)
	if err := w.writeMap(attrs); err != nil {
		return "", err
	}
	w.writeRaw(`,"dc":`)
	w.writeUint64(uint64(span.GetDroppedAttributesCount()))
	w.writeRawBytes(scopeSuffix)
	return formatEventID("otlp_trace_", timestamp, w.sum256()), nil
}

func outcomeFromSpan(span *tracev1.Span, attrs map[string]any) string {
	switch span.GetStatus().GetCode() {
	case tracev1.Status_STATUS_CODE_OK:
		return "success"
	case tracev1.Status_STATUS_CODE_ERROR:
		return "error"
	default:
		return outcomeFromAttrs(attrs)
	}
}

func spanKindString(kind tracev1.Span_SpanKind) string {
	switch kind {
	case tracev1.Span_SPAN_KIND_INTERNAL:
		return "internal"
	case tracev1.Span_SPAN_KIND_SERVER:
		return "server"
	case tracev1.Span_SPAN_KIND_CLIENT:
		return "client"
	case tracev1.Span_SPAN_KIND_PRODUCER:
		return "producer"
	case tracev1.Span_SPAN_KIND_CONSUMER:
		return "consumer"
	default:
		return "unspecified"
	}
}

func spanStatusCodeString(code tracev1.Status_StatusCode) string {
	switch code {
	case tracev1.Status_STATUS_CODE_OK:
		return "ok"
	case tracev1.Status_STATUS_CODE_ERROR:
		return "error"
	default:
		return "unset"
	}
}

func convertSpanEvents(events []*tracev1.Span_Event) []map[string]any {
	if len(events) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(events))
	for _, ev := range events {
		if ev == nil {
			continue
		}
		item := map[string]any{
			"name":      ev.GetName(),
			"timestamp": timestampFromNano(ev.GetTimeUnixNano(), 0),
		}
		if len(ev.GetAttributes()) > 0 {
			item["attrs"] = kvToMap(nil, ev.GetAttributes())
		}
		out = append(out, item)
	}
	return out
}

func convertSpanLinks(links []*tracev1.Span_Link) []map[string]any {
	if len(links) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(links))
	for _, link := range links {
		if link == nil {
			continue
		}
		item := map[string]any{}
		if tid := formatHexID(link.GetTraceId()); tid != "" {
			item["trace_id"] = tid
		}
		if sid := formatHexID(link.GetSpanId()); sid != "" {
			item["span_id"] = sid
		}
		if state := strings.TrimSpace(link.GetTraceState()); state != "" {
			item["trace_state"] = state
		}
		if len(link.GetAttributes()) > 0 {
			item["attrs"] = kvToMap(nil, link.GetAttributes())
		}
		out = append(out, item)
	}
	return out
}
