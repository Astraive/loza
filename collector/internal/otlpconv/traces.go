package otlpconv

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// ConvertExportTraceRequest converts an OTLP ExportTraceServiceRequest into
// canonical Loza v1 event JSON payloads.
func ConvertExportTraceRequest(req *collectortracev1.ExportTraceServiceRequest, cfg Config) ([][]byte, error) {
	if req == nil {
		return nil, nil
	}
	return convertResourceSpans(req.ResourceSpans, cfg)
}

func convertResourceSpans(resourceSpans []*tracev1.ResourceSpans, cfg Config) ([][]byte, error) {
	out := make([][]byte, 0)
	idOccurrences := make(map[string]int)
	schemaVersion := fallbackString(cfg.SchemaVersion, "v1")
	eventVersion := fallbackString(cfg.EventVersion, "v1")

	for _, resourceSpan := range resourceSpans {
		resourceAttrs := kvToMap(nil, resourceSpan.GetResource().GetAttributes())
		service, environment, release := extractResourceContext(resourceAttrs)

		for _, scopeSpans := range resourceSpan.GetScopeSpans() {
			scope := scopeSpans.GetScope()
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

				baseID, err := eventIDFromSpan(span, attrs, resourceSpan.GetResource(), resourceSpan.GetSchemaUrl(), scope, scopeSpans.GetSchemaUrl())
				if err != nil {
					return nil, fmt.Errorf("encode OTLP span identity: %w", err)
				}
				occurrence := idOccurrences[baseID]
				idOccurrences[baseID] = occurrence + 1
				eventID := baseID
				if occurrence > 0 {
					eventID = fmt.Sprintf("%s_%d", baseID, occurrence)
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

func eventIDFromSpan(span *tracev1.Span, attrs map[string]any, resource *resourcev1.Resource, resourceSchemaURL string, scope *commonv1.InstrumentationScope, schemaURL string) (string, error) {
	timestamp := span.GetStartTimeUnixNano()
	fingerprint := struct {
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
		StartTimeUnixNano:              timestamp,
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
		ResourceAttributes:             kvToMap(nil, resource.GetAttributes()),
		ResourceDroppedAttributesCount: resource.GetDroppedAttributesCount(),
		ScopeName:                      scope.GetName(),
		ScopeVersion:                   scope.GetVersion(),
		ScopeAttributes:                kvToMap(nil, scope.GetAttributes()),
		ScopeDroppedAttributesCount:    scope.GetDroppedAttributesCount(),
		ResourceSchemaURL:              resourceSchemaURL,
		SchemaURL:                      schemaURL,
	}

	raw, err := json.Marshal(fingerprint)
	if err != nil {
		identity := &tracev1.ResourceSpans{
			Resource:  resource,
			SchemaUrl: resourceSchemaURL,
			ScopeSpans: []*tracev1.ScopeSpans{{
				Scope:     scope,
				SchemaUrl: schemaURL,
				Spans:     []*tracev1.Span{span},
			}},
		}
		identity = proto.Clone(identity).(*tracev1.ResourceSpans)
		canonicalizeSpanIdentityOrder(identity)
		raw, err = proto.MarshalOptions{Deterministic: true}.Marshal(identity)
		if err != nil {
			return "", fmt.Errorf("marshal deterministic OTLP span identity: %w", err)
		}
	}
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("otlp_trace_%d_%s", timestamp, hex.EncodeToString(sum[:16])), nil
}

func canonicalizeSpanIdentityOrder(rs *tracev1.ResourceSpans) {
	if rs == nil {
		return
	}
	if resource := rs.GetResource(); resource != nil {
		sortIdentityKeyValues(resource.GetAttributes())
	}
	for _, ss := range rs.GetScopeSpans() {
		if ss == nil {
			continue
		}
		if scope := ss.GetScope(); scope != nil {
			sortIdentityKeyValues(scope.GetAttributes())
		}
		for _, span := range ss.GetSpans() {
			if span == nil {
				continue
			}
			sortIdentityKeyValues(span.GetAttributes())
			for _, ev := range span.GetEvents() {
				if ev != nil {
					sortIdentityKeyValues(ev.GetAttributes())
				}
			}
			for _, link := range span.GetLinks() {
				if link != nil {
					sortIdentityKeyValues(link.GetAttributes())
				}
			}
		}
	}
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
