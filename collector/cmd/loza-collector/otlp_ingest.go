package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/otlpconv"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const defaultOTLPMaxBodyBytes int64 = 10 * 1024 * 1024

var otlpGzipReaderPool sync.Pool

// handleOTLPLogs converts an OTLP/HTTP logs request into collector events.
// Detailed errors are logged server-side; clients only receive stable error
// codes and messages so internal implementation and infrastructure details
// (for example "dedupe unavailable: ...") are never reflected back to them.
func (s *collectorState) handleOTLPLogs(w http.ResponseWriter, r *http.Request) {
	req := &collectorlogsv1.ExportLogsServiceRequest{}
	s.handleOTLPRequest(
		w, r, req,
		func() int {
			return otlpconv.CountExportLogsRequest(req)
		},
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
		func() int {
			return otlpconv.CountExportTraceRequest(req)
		},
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
		func() int {
			return otlpconv.CountExportMetricsRequest(req)
		},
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
	count func() int,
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

	_, scoped := canonicalCollectorScope(r)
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

	eventCount := count()
	if cfg.maxEventsPerRequest > 0 && eventCount > cfg.maxEventsPerRequest {
		s.metrics.eventsRejected.Add(int64(eventCount))
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "max_events_exceeded", "message": "max events per request exceeded"})
		return
	}
	if eventCount == 0 {
		writeOTLPResponse(w, isProtobuf, buildResponse(0))
		return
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

	if len(events) == 0 {
		writeOTLPResponse(w, isProtobuf, buildResponse(0))
		return
	}

	res, err := s.handleIngestBatch(r.Context(), events)
	if err != nil {
		var gerr *governanceError
		if errors.As(err, &gerr) && gerr.Code == "ownership_conflict" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": gerr.Code, "message": gerr.Message})
			return
		}
	}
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
		var gz *gzip.Reader
		if pooled := otlpGzipReaderPool.Get(); pooled != nil {
			gz = pooled.(*gzip.Reader)
			if err := gz.Reset(r.Body); err != nil {
				logJSON("warn", "collector_otlp_gzip_init_failed", map[string]any{"error": err.Error()})
				return nil, http.StatusBadRequest, "invalid_otlp_request", "invalid gzip OTLP request body"
			}
		} else {
			var err error
			gz, err = gzip.NewReader(r.Body)
			if err != nil {
				logJSON("warn", "collector_otlp_gzip_init_failed", map[string]any{"error": err.Error()})
				return nil, http.StatusBadRequest, "invalid_otlp_request", "invalid gzip OTLP request body"
			}
		}
		defer func() {
			_ = gz.Close()
			otlpGzipReaderPool.Put(gz)
		}()
		reader = gz
	default:
		return nil, http.StatusUnsupportedMediaType, "unsupported_content_encoding", "unsupported Content-Encoding"
	}

	limitReader := io.LimitReader(reader, maxBodyBytes+1)
	var (
		body []byte
		err  error
	)
	if r.ContentLength > 0 && r.ContentLength <= maxBodyBytes {
		initCap := int(r.ContentLength)
		if encoding == "gzip" && initCap <= int(maxBodyBytes)/2 {
			initCap *= 2
		}
		// Reserve +1 byte so a full maxBodyBytes body does not grow on the final EOF probe.
		buf := bytes.NewBuffer(make([]byte, 0, initCap+1))
		_, err = buf.ReadFrom(limitReader)
		body = buf.Bytes()
	} else {
		body, err = io.ReadAll(limitReader)
	}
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

const maxOTLPJSONScanDepth = 10000

// normalizeOTLPJSONHexIDs converts OTLP/JSON hex-encoded traceId (32 hex chars)
// and spanId/parentSpanId (16 hex chars) into standard base64 strings so
// protojson.Unmarshal decodes the exact underlying 16-byte and 8-byte IDs.
// Existing base64 values and invalid JSON payloads are returned unchanged with
// zero heap allocations.
func normalizeOTLPJSONHexIDs(data []byte) []byte {
	sc := otlpHexIDScanner{data: data}
	end, ok := sc.scanValue(0, 0)
	if !ok {
		return data
	}
	end = skipJSONWS(data, end)
	if end != len(data) {
		return data
	}
	if sc.out == nil {
		return data
	}
	sc.out = append(sc.out, data[sc.lastCopied:]...)
	return sc.out
}

type otlpHexIDScanner struct {
	data       []byte
	out        []byte
	lastCopied int
}

func (s *otlpHexIDScanner) scanValue(i, depth int) (int, bool) {
	if depth > maxOTLPJSONScanDepth {
		return 0, false
	}
	i = skipJSONWS(s.data, i)
	if i >= len(s.data) {
		return 0, false
	}
	switch s.data[i] {
	case '{':
		return s.scanObject(i, depth+1)
	case '[':
		return s.scanArray(i, depth+1)
	case '"':
		end, _, ok := scanJSONString(s.data, i)
		return end, ok
	case 't':
		if i+4 <= len(s.data) && s.data[i+1] == 'r' && s.data[i+2] == 'u' && s.data[i+3] == 'e' {
			return i + 4, true
		}
		return 0, false
	case 'f':
		if i+5 <= len(s.data) && s.data[i+1] == 'a' && s.data[i+2] == 'l' && s.data[i+3] == 's' && s.data[i+4] == 'e' {
			return i + 5, true
		}
		return 0, false
	case 'n':
		if i+4 <= len(s.data) && s.data[i+1] == 'u' && s.data[i+2] == 'l' && s.data[i+3] == 'l' {
			return i + 4, true
		}
		return 0, false
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return scanJSONNumber(s.data, i)
	default:
		return 0, false
	}
}

func (s *otlpHexIDScanner) scanObject(i, depth int) (int, bool) {
	i = skipJSONWS(s.data, i+1)
	if i >= len(s.data) {
		return 0, false
	}
	if s.data[i] == '}' {
		return i + 1, true
	}
	for {
		if i >= len(s.data) || s.data[i] != '"' {
			return 0, false
		}
		keyStart := i
		keyEnd, keyEsc, ok := scanJSONString(s.data, i)
		if !ok {
			return 0, false
		}
		wantHexLen := matchOTLPHexIDKey(s.data[keyStart:keyEnd], keyEsc)

		i = skipJSONWS(s.data, keyEnd)
		if i >= len(s.data) || s.data[i] != ':' {
			return 0, false
		}
		i = skipJSONWS(s.data, i+1)
		if i >= len(s.data) {
			return 0, false
		}

		if wantHexLen > 0 && s.data[i] == '"' {
			valStart := i
			valEnd, valEsc, ok := scanJSONString(s.data, i)
			if !ok {
				return 0, false
			}
			s.maybeRewriteHexString(valStart, valEnd, valEsc, wantHexLen)
			i = valEnd
		} else {
			var ok bool
			i, ok = s.scanValue(i, depth)
			if !ok {
				return 0, false
			}
		}

		i = skipJSONWS(s.data, i)
		if i >= len(s.data) {
			return 0, false
		}
		if s.data[i] == '}' {
			return i + 1, true
		}
		if s.data[i] != ',' {
			return 0, false
		}
		i = skipJSONWS(s.data, i+1)
	}
}

func (s *otlpHexIDScanner) scanArray(i, depth int) (int, bool) {
	i = skipJSONWS(s.data, i+1)
	if i >= len(s.data) {
		return 0, false
	}
	if s.data[i] == ']' {
		return i + 1, true
	}
	for {
		var ok bool
		i, ok = s.scanValue(i, depth)
		if !ok {
			return 0, false
		}
		i = skipJSONWS(s.data, i)
		if i >= len(s.data) {
			return 0, false
		}
		if s.data[i] == ']' {
			return i + 1, true
		}
		if s.data[i] != ',' {
			return 0, false
		}
		i = skipJSONWS(s.data, i+1)
	}
}

func (s *otlpHexIDScanner) maybeRewriteHexString(valStart, valEnd int, hasEscape bool, wantHexLen int) {
	var rawBuf [16]byte
	rawDst := rawBuf[:wantHexLen/2]
	if !hasEscape {
		inner := s.data[valStart+1 : valEnd-1]
		if len(inner) != wantHexLen {
			return
		}
		if _, err := hex.Decode(rawDst, inner); err != nil {
			return
		}
	} else {
		var unescaped string
		if err := json.Unmarshal(s.data[valStart:valEnd], &unescaped); err != nil || len(unescaped) != wantHexLen {
			return
		}
		if _, err := hex.Decode(rawDst, []byte(unescaped)); err != nil {
			return
		}
	}

	var b64Buf [24]byte
	b64Len := base64.StdEncoding.EncodedLen(len(rawDst))
	base64.StdEncoding.Encode(b64Buf[:b64Len], rawDst)

	if s.out == nil {
		s.out = make([]byte, 0, len(s.data))
	}
	// Copy up through the opening quote, write base64, and resume at the closing quote.
	s.out = append(s.out, s.data[s.lastCopied:valStart+1]...)
	s.out = append(s.out, b64Buf[:b64Len]...)
	s.lastCopied = valEnd - 1
}

func matchOTLPHexIDKey(quoted []byte, hasEscape bool) int {
	if !hasEscape {
		inner := quoted[1 : len(quoted)-1]
		switch len(inner) {
		case 6:
			if string(inner) == "spanId" {
				return 16
			}
		case 7:
			if string(inner) == "traceId" || string(inner) == "span_id" {
				return matchExactHexIDKey(string(inner))
			}
		case 8:
			if string(inner) == "trace_id" {
				return 32
			}
		case 12:
			if string(inner) == "parentSpanId" {
				return 16
			}
		case 14:
			if string(inner) == "parent_span_id" {
				return 16
			}
		}
		return 0
	}
	var key string
	if err := json.Unmarshal(quoted, &key); err != nil {
		return 0
	}
	return matchExactHexIDKey(key)
}

func matchExactHexIDKey(key string) int {
	switch key {
	case "traceId", "trace_id":
		return 32
	case "spanId", "span_id", "parentSpanId", "parent_span_id":
		return 16
	default:
		return 0
	}
}

func skipJSONWS(data []byte, i int) int {
	for i < len(data) {
		switch data[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

func scanJSONString(data []byte, i int) (int, bool, bool) {
	if i >= len(data) || data[i] != '"' {
		return 0, false, false
	}
	i++
	hasEscape := false
	for i < len(data) {
		c := data[i]
		if c == '"' {
			return i + 1, hasEscape, true
		}
		if c == '\\' {
			hasEscape = true
			i++
			if i >= len(data) {
				return 0, false, false
			}
			switch data[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i++
			case 'u':
				if i+4 >= len(data) {
					return 0, false, false
				}
				for k := 1; k <= 4; k++ {
					if !isJSONHexDigit(data[i+k]) {
						return 0, false, false
					}
				}
				i += 5
			default:
				return 0, false, false
			}
			continue
		}
		if c < 0x20 {
			return 0, false, false
		}
		i++
	}
	return 0, false, false
}

func isJSONHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func scanJSONNumber(data []byte, i int) (int, bool) {
	if i < len(data) && data[i] == '-' {
		i++
	}
	if i >= len(data) {
		return 0, false
	}
	if data[i] == '0' {
		i++
	} else if data[i] >= '1' && data[i] <= '9' {
		i++
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	} else {
		return 0, false
	}
	if i < len(data) && data[i] == '.' {
		i++
		if i >= len(data) || data[i] < '0' || data[i] > '9' {
			return 0, false
		}
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}
	if i < len(data) && (data[i] == 'e' || data[i] == 'E') {
		i++
		if i < len(data) && (data[i] == '+' || data[i] == '-') {
			i++
		}
		if i >= len(data) || data[i] < '0' || data[i] > '9' {
			return 0, false
		}
		for i < len(data) && data[i] >= '0' && data[i] <= '9' {
			i++
		}
	}
	return i, true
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
