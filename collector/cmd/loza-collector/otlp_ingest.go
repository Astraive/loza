package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/otlpconv"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// handleOTLPLogs converts an OTLP/HTTP logs request into collector events.
// Detailed errors are logged server-side; clients only receive stable error
// codes and messages so internal implementation and infrastructure details
// (for example "dedupe unavailable: ...") are never reflected back to them.
func (s *collectorState) handleOTLPLogs(w http.ResponseWriter, r *http.Request) {
	s.metrics.requestsTotal.Add(1)
	if !s.isAuthorized(r) {
		s.metrics.requestsAuthErr.Add(1)
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	cfg := s.config()
	body, err := io.ReadAll(io.LimitReader(r.Body, cfg.maxBodyBytes))
	if err != nil {
		logJSON("warn", "collector_otlp_body_read_failed", map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_otlp_request", "message": "failed to read OTLP request body"})
		return
	}

	req := &collectorlogsv1.ExportLogsServiceRequest{}
	contentType := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	switch {
	case strings.Contains(contentType, "application/x-protobuf"), strings.Contains(contentType, "application/protobuf"):
		if err := proto.Unmarshal(body, req); err != nil {
			logJSON("warn", "collector_otlp_protobuf_decode_failed", map[string]any{"error": err.Error()})
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_otlp_protobuf", "message": "invalid OTLP protobuf payload"})
			return
		}
	default:
		if err := protojson.Unmarshal(body, req); err != nil {
			if enumErr := rejectUnknownEnumNames(body, req.ProtoReflect().Descriptor()); enumErr != nil {
				err = enumErr
			} else {
				proto.Reset(req)
				err = (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, req)
			}
			if err != nil {
				logJSON("warn", "collector_otlp_json_decode_failed", map[string]any{"error": err.Error()})
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_otlp_json", "message": "invalid OTLP JSON payload"})
				return
			}
		}
	}

	events, err := otlpconv.ConvertExportLogsRequest(req, otlpconv.Config{
		SchemaVersion:  cfg.schemaSchemaVersion,
		EventVersion:   cfg.schemaEventVersion,
		DefaultService: cfg.boundServiceName,
	})
	if err != nil {
		logJSON("error", "collector_otlp_conversion_failed", map[string]any{"error": err.Error()})
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "otlp_conversion_failed", "message": "failed to convert OTLP payload"})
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
			"message": "all OTLP log records failed validation",
		})
		return
	}
	if res.Accepted > 0 && nonRetryable > 0 {
		writeJSON(w, http.StatusAccepted, map[string]any{
			"partialSuccess": map[string]any{
				"rejectedLogRecords": nonRetryable,
				"errorMessage":       "some log records failed validation",
			},
			"accepted": res.Accepted,
		})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"partialSuccess": map[string]any{}, "accepted": res.Accepted})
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
