package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/otlpconv"
	"github.com/astraive/loza/collector/internal/processing"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const defaultOTLPMaxBodyBytes int64 = 10 * 1024 * 1024

// handleOTLPLogs converts an OTLP/HTTP logs request into collector events.
// Detailed errors are logged server-side; clients only receive stable error
// codes and messages so internal implementation and infrastructure details
// (for example "dedupe unavailable: ...") are never reflected back to them.
func (s *collectorState) handleOTLPLogs(w http.ResponseWriter, r *http.Request) {
	req := &collectorlogsv1.ExportLogsServiceRequest{}
	s.handleOTLPRequest(
		w, r, req,
		func(cfg otlpconv.Config) ([][]byte, error) {
			return otlpconv.ConvertExportLogsRequest(req, cfg)
		},
		func(rejected int64) proto.Message {
			resp := &collectorlogsv1.ExportLogsServiceResponse{}
			if rejected > 0 {
				resp.PartialSuccess = &collectorlogsv1.ExportLogsPartialSuccess{
					RejectedLogRecords: rejected,
					ErrorMessage:       "some log records failed validation",
				}
			}
			return resp
		},
	)
}

// handleOTLPTraces converts an OTLP/HTTP trace request into collector events.
func (s *collectorState) handleOTLPTraces(w http.ResponseWriter, r *http.Request) {
	req := &collectortracev1.ExportTraceServiceRequest{}
	s.handleOTLPRequest(
		w, r, req,
		func(cfg otlpconv.Config) ([][]byte, error) {
			return otlpconv.ConvertExportTraceRequest(req, cfg)
		},
		func(rejected int64) proto.Message {
			resp := &collectortracev1.ExportTraceServiceResponse{}
			if rejected > 0 {
				resp.PartialSuccess = &collectortracev1.ExportTracePartialSuccess{
					RejectedSpans: rejected,
					ErrorMessage:  "some spans failed validation",
				}
			}
			return resp
		},
	)
}

// handleOTLPMetrics converts an OTLP/HTTP metrics request into collector events.
func (s *collectorState) handleOTLPMetrics(w http.ResponseWriter, r *http.Request) {
	req := &collectormetricsv1.ExportMetricsServiceRequest{}
	s.handleOTLPRequest(
		w, r, req,
		func(cfg otlpconv.Config) ([][]byte, error) {
			return otlpconv.ConvertExportMetricsRequest(req, cfg)
		},
		func(rejected int64) proto.Message {
			resp := &collectormetricsv1.ExportMetricsServiceResponse{}
			if rejected > 0 {
				resp.PartialSuccess = &collectormetricsv1.ExportMetricsPartialSuccess{
					RejectedDataPoints: rejected,
					ErrorMessage:       "some metric data points failed validation",
				}
			}
			return resp
		},
	)
}

func (s *collectorState) handleOTLPRequest(
	w http.ResponseWriter,
	r *http.Request,
	req proto.Message,
	convert func(otlpconv.Config) ([][]byte, error),
	buildResponse func(rejected int64) proto.Message,
) {
	s.metrics.requestsTotal.Add(1)
	cfg := s.config()

	if cfg.rateLimitEnabled && s.rateLimiter != nil && !s.rateLimiter.Allow() {
		s.metrics.requestsLimited.Add(1)
		s.metrics.eventsRejected.Add(1)
		writeJSON(w, http.StatusTooManyRequests, map[string]any{"error": "rate_limited", "message": "collector rate limit exceeded"})
		return
	}

	if !s.isAuthorized(r) {
		s.metrics.requestsAuthErr.Add(1)
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}

	scope, scoped := canonicalCollectorScope(r)
	if isCanonicalCollectorRoute(r) && !scoped {
		s.metrics.eventsRejected.Add(1)
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_missing", "message": "authorized collector scope is required"})
		return
	}

	maxBodyBytes := cfg.maxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultOTLPMaxBodyBytes
	}

	body, statusCode, errCode, errMsg := readOTLPBody(r, maxBodyBytes)
	if errCode != "" {
		writeJSON(w, statusCode, map[string]any{"error": errCode, "message": errMsg})
		return
	}

	contentType := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	isProtobuf := strings.Contains(contentType, "application/x-protobuf") || strings.Contains(contentType, "application/protobuf")
	if isProtobuf {
		if err := proto.Unmarshal(body, req); err != nil {
			logJSON("warn", "collector_otlp_protobuf_decode_failed", map[string]any{"error": err.Error()})
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_otlp_protobuf", "message": "invalid OTLP protobuf payload"})
			return
		}
	} else {
		jsonBody := normalizeOTLPJSONHexIDs(body)
		if err := protojson.Unmarshal(jsonBody, req); err != nil {
			if enumErr := rejectUnknownEnumNames(jsonBody, req.ProtoReflect().Descriptor()); enumErr != nil {
				err = enumErr
			} else {
				proto.Reset(req)
				err = (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(jsonBody, req)
			}
			if err != nil {
				logJSON("warn", "collector_otlp_json_decode_failed", map[string]any{"error": err.Error()})
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_otlp_json", "message": "invalid OTLP JSON payload"})
				return
			}
		}
	}

	events, err := convert(otlpconv.Config{
		SchemaVersion:  cfg.schemaSchemaVersion,
		EventVersion:   cfg.schemaEventVersion,
		DefaultService: cfg.boundServiceName,
	})
	if err != nil {
		logJSON("error", "collector_otlp_conversion_failed", map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "otlp_conversion_failed", "message": "failed to convert OTLP payload"})
		return
	}
	if cfg.maxEventsPerRequest > 0 && len(events) > cfg.maxEventsPerRequest {
		s.metrics.eventsRejected.Add(int64(len(events)))
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "max_events_exceeded", "message": "max events per request exceeded"})
		return
	}

	if scoped {
		stampedEvents := make([][]byte, 0, len(events))
		for _, raw := range events {
			ev, parseErr := processing.ParseEventObject(raw)
			if parseErr != nil {
				s.metrics.eventsInvalid.Add(1)
				logJSON("warn", "collector_otlp_ownership_failed", map[string]any{"code": "invalid_json", "error": parseErr.Error()})
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_json", "message": "failed to stamp collector ownership"})
				return
			}
			if gerr := stampAuthorizedOwnership(ev, scope); gerr != nil {
				s.metrics.eventsInvalid.Add(1)
				logJSON("warn", "collector_otlp_ownership_failed", map[string]any{"code": gerr.Code, "error": gerr.Message})
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": gerr.Code, "message": "failed to stamp collector ownership"})
				return
			}
			stamped, marshalErr := ev.MarshalBytes()
			if marshalErr != nil {
				s.metrics.eventsInvalid.Add(1)
				logJSON("warn", "collector_otlp_ownership_failed", map[string]any{"code": "event_rewrite_failed", "error": marshalErr.Error()})
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "event_rewrite_failed", "message": "failed to stamp collector ownership"})
				return
			}
			stampedEvents = append(stampedEvents, stamped)
		}
		events = stampedEvents
	}

	if len(events) == 0 {
		writeOTLPResponse(w, isProtobuf, buildResponse(0))
		return
	}

	res, err := s.handleIngestBatch(r.Context(), events)
	if ingest.IsThrottledError(err) {
		logJSON("warn", "collector_otlp_ingest_throttled", map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":   "otlp_rate_limited",
			"message": "OTLP ingestion rate limit exceeded",
		})
		return
	}
	if err != nil || res.Rejected > 0 {
		fields := map[string]any{
			"accepted": res.Accepted,
			"rejected": res.Rejected,
		}
		if err != nil {
			fields["error"] = err.Error()
		} else if len(res.Errors) > 0 {
			fields["error"] = res.Errors[0].Message
		}
		logJSON("error", "collector_otlp_ingest_failed", fields)
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":   "otlp_ingest_failed",
			"message": "OTLP ingestion temporarily unavailable",
		})
		return
	}
	nonRetryable := res.Invalid + res.Quarantined
	if res.Accepted == 0 && nonRetryable > 0 {
		logJSON("warn", "collector_otlp_ingest_invalid", map[string]any{
			"invalid":     res.Invalid,
			"quarantined": res.Quarantined,
		})
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error":   "otlp_invalid_records",
			"message": "all OTLP records failed validation",
		})
		return
	}
	writeOTLPResponse(w, isProtobuf, buildResponse(int64(nonRetryable)))
}

func readOTLPBody(r *http.Request, maxBodyBytes int64) ([]byte, int, string, string) {
	reader := io.Reader(r.Body)
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	switch encoding {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			logJSON("warn", "collector_otlp_gzip_init_failed", map[string]any{"error": err.Error()})
			return nil, http.StatusBadRequest, "invalid_otlp_request", "invalid gzip OTLP request body"
		}
		defer gz.Close()
		reader = gz
	default:
		return nil, http.StatusUnsupportedMediaType, "unsupported_content_encoding", "unsupported Content-Encoding"
	}

	body, err := io.ReadAll(io.LimitReader(reader, maxBodyBytes+1))
	if err != nil {
		logJSON("warn", "collector_otlp_body_read_failed", map[string]any{"error": err.Error()})
		return nil, http.StatusBadRequest, "invalid_otlp_request", "failed to read OTLP request body"
	}
	if int64(len(body)) > maxBodyBytes {
		return nil, http.StatusRequestEntityTooLarge, "payload_too_large", "OTLP request body exceeds maximum size"
	}
	return body, 0, "", ""
}

func writeOTLPResponse(w http.ResponseWriter, isProtobuf bool, resp proto.Message) {
	if isProtobuf {
		raw, err := proto.Marshal(resp)
		if err != nil {
			logJSON("error", "collector_otlp_response_marshal_failed", map[string]any{"error": err.Error()})
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "otlp_response_failed", "message": "failed to encode OTLP response"})
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(raw)
		return
	}
	raw, err := protojson.Marshal(resp)
	if err != nil {
		logJSON("error", "collector_otlp_response_marshal_failed", map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "otlp_response_failed", "message": "failed to encode OTLP response"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

// normalizeOTLPJSONHexIDs converts OTLP/JSON hex-encoded traceId (32 hex chars)
// and spanId/parentSpanId (16 hex chars) into standard base64 strings so
// protojson.Unmarshal decodes the exact underlying 16-byte and 8-byte IDs.
// Existing base64 values and invalid JSON payloads are returned unchanged.
func normalizeOTLPJSONHexIDs(data []byte) []byte {
	var root any
	if err := json.Unmarshal(data, &root); err != nil {
		return data
	}
	if !rewriteOTLPHexIDs(root) {
		return data
	}
	encoded, err := json.Marshal(root)
	if err != nil {
		return data
	}
	return encoded
}

func rewriteOTLPHexIDs(node any) bool {
	changed := false
	switch typed := node.(type) {
	case map[string]any:
		for k, v := range typed {
			if str, ok := v.(string); ok {
				switch k {
				case "traceId", "trace_id":
					if len(str) == 32 {
						if raw, err := hex.DecodeString(str); err == nil {
							typed[k] = base64.StdEncoding.EncodeToString(raw)
							changed = true
						}
					}
				case "spanId", "span_id", "parentSpanId", "parent_span_id":
					if len(str) == 16 {
						if raw, err := hex.DecodeString(str); err == nil {
							typed[k] = base64.StdEncoding.EncodeToString(raw)
							changed = true
						}
					}
				}
				continue
			}
			if rewriteOTLPHexIDs(v) {
				changed = true
			}
		}
	case []any:
		for _, item := range typed {
			if rewriteOTLPHexIDs(item) {
				changed = true
			}
		}
	}
	return changed
}

// rejectUnknownEnumNames preserves known-field validation when protojson's
// DiscardUnknown option is needed for forward-compatible OTLP message fields.
// The OTLP ExportLogsServiceRequest message tree contains no google.protobuf.Any.
func rejectUnknownEnumNames(data []byte, desc protoreflect.MessageDescriptor) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != '{' {
		return nil // protojson reports an invalid top-level value
	}
	return validateMessageEnumNames(decoder, desc)
}

func validateMessageEnumNames(decoder *json.Decoder, desc protoreflect.MessageDescriptor) error {
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		name, ok := token.(string)
		if !ok {
			return nil
		}
		field := desc.Fields().ByJSONName(name)
		if field == nil {
			field = desc.Fields().ByName(protoreflect.Name(name))
		}
		if field == nil {
			if err := skipJSONValue(decoder); err != nil {
				return err
			}
			continue
		}
		if err := validateFieldEnumNames(decoder, field); err != nil {
			return err
		}
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	return nil
}

func validateFieldEnumNames(decoder *json.Decoder, field protoreflect.FieldDescriptor) error {
	if field.IsMap() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delimiter, ok := token.(json.Delim)
		if !ok || delimiter != '{' {
			return skipJSONValueAfterToken(decoder, token)
		}
		for decoder.More() {
			if _, err := decoder.Token(); err != nil {
				return err
			}
			if err := validateSingleEnumName(decoder, field.MapValue()); err != nil {
				return err
			}
		}
		if _, err := decoder.Token(); err != nil {
			return err
		}
		return nil
	}
	if field.IsList() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delimiter, ok := token.(json.Delim)
		if !ok || delimiter != '[' {
			return skipJSONValueAfterToken(decoder, token)
		}
		for decoder.More() {
			if err := validateSingleEnumName(decoder, field); err != nil {
				return err
			}
		}
		if _, err := decoder.Token(); err != nil {
			return err
		}
		return nil
	}
	return validateSingleEnumName(decoder, field)
}

func validateSingleEnumName(decoder *json.Decoder, field protoreflect.FieldDescriptor) error {
	switch field.Kind() {
	case protoreflect.EnumKind:
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if name, ok := token.(string); ok && field.Enum().Values().ByName(protoreflect.Name(name)) == nil {
			return fmt.Errorf("unknown enum value %q for %s", name, field.FullName())
		}
		return skipJSONValueAfterToken(decoder, token)
	case protoreflect.MessageKind, protoreflect.GroupKind:
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if delimiter, ok := token.(json.Delim); ok && delimiter == '{' {
			return validateMessageEnumNames(decoder, field.Message())
		}
		return skipJSONValueAfterToken(decoder, token)
	default:
		return skipJSONValue(decoder)
	}
}

func skipJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	return skipJSONValueAfterToken(decoder, token)
}

func skipJSONValueAfterToken(decoder *json.Decoder, token any) error {
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		for decoder.More() {
			if _, err := decoder.Token(); err != nil {
				return err
			}
			if err := skipJSONValue(decoder); err != nil {
				return err
			}
		}
	case '[':
		for decoder.More() {
			if err := skipJSONValue(decoder); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	_, err := decoder.Token()
	return err
}
