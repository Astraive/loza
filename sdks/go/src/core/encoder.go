package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/astraive/loza/sdks/go/src/internal/jsonenc"
	"github.com/astraive/loza/sdks/go/src/internal/pool"
)

// TimeFormat controls how timestamps are serialised.
type TimeFormat int

const (
	TimeFormatRFC3339      TimeFormat = iota // "2006-01-02T15:04:05Z07:00"
	TimeFormatRFC3339Nano                    // nanosecond precision
	TimeFormatUnixMS                         // milliseconds since epoch as integer
	TimeFormatRFC3339Milli                   // "2006-01-02T15:04:05.000Z"
)

// Encoder converts an Event to its wire representation.
type Encoder interface {
	EncodeEvent(dst []byte, ev *Event) ([]byte, error)
}

// JSONEventEncoder is the default Encoder producing compact or pretty NDJSON.
type JSONEventEncoder struct {
	Pretty        bool
	ExpandDotKeys bool
	TimeFormat    TimeFormat
}

// EncodeEvent encodes ev into dst and returns the extended slice.
func (e *JSONEventEncoder) EncodeEvent(dst []byte, ev *Event) ([]byte, error) {
	ev.MuLock()
	defer ev.MuUnlock()

	var w *jsonenc.Writer
	if e.Pretty {
		w = jsonenc.New(pool.Get())
	} else {
		w = jsonenc.New(dst)
	}
	w.BeginObject()

	// 1. timestamp
	ts := ev.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	switch e.TimeFormat {
	case TimeFormatUnixMS:
		w.AppendInt64Field("timestamp", ts.UnixMilli())
	case TimeFormatRFC3339Nano:
		w.AppendTimeField("timestamp", ts.UTC(), time.RFC3339Nano)
	case TimeFormatRFC3339Milli:
		w.AppendTimeField("timestamp", ts.UTC(), "2006-01-02T15:04:05.000Z")
	default:
		w.AppendTimeField("timestamp", ts.UTC(), time.RFC3339)
	}
	w.AppendStringField("schema_version", firstNonEmpty(ev.SchemaVersion, LOZA_SPEC_VERSION))
	w.AppendStringField("event_version", firstNonEmpty(ev.EventVersion, LOZA_EVENT_VERSION))

	// 2. event_id
	if ev.EventID != "" {
		w.AppendStringField("event_id", ev.EventID)
	}
	// 3. request_id
	if ev.RequestID != "" {
		w.AppendStringField("request_id", ev.RequestID)
	}
	// 4-6. trace ids
	if ev.TraceID != "" {
		w.AppendStringField("trace_id", ev.TraceID)
	}
	if ev.SpanID != "" {
		w.AppendStringField("span_id", ev.SpanID)
	}
	if ev.TraceFlags != "" {
		w.AppendStringField("trace_flags", ev.TraceFlags)
	}
	if ev.ParentID != "" {
		w.AppendStringField("parent_span_id", ev.ParentID)
	}
	if ev.IncidentID != "" {
		w.AppendStringField("incident_id", ev.IncidentID)
	}

	// 7. level
	w.AppendStringField("level", ev.Level.String())

	// 8-10. event / message / outcome
	if ev.Event != "" {
		w.AppendStringField("event", ev.Event)
	}
	if ev.Kind != "" {
		w.AppendStringField("kind", ev.Kind)
	}
	if ev.Message != "" {
		w.AppendStringField("message", ev.Message)
	}
	if ev.Outcome != "" {
		w.AppendStringField("outcome", ev.Outcome)
	}
	if ev.state != "" {
		state := ev.state
		if state == EventStateEmitting && ev.Outcome != "" {
			state = EventStateFinished
		}
		w.AppendStringField("event_state", string(state))
	}

	// 11. duration_ms
	if !ev.FinishedAt.IsZero() || ev.Outcome != "" || ev.DurationMS > 0 {
		w.AppendInt64Field("duration_ms", ev.DurationMS)
	}

	// 12. service metadata
	if ev.Service != "" {
		w.AppendStringField("service", ev.Service)
	}
	if ev.Version != "" {
		w.AppendStringField("version", ev.Version)
	}
	if ev.Release != "" {
		w.AppendStringField("release", ev.Release)
	}
	if ev.Environment != "" {
		w.AppendStringField("environment", ev.Environment)
	}
	if ev.DeploymentID != "" {
		w.AppendStringField("deployment_id", ev.DeploymentID)
	}
	if ev.Region != "" {
		w.AppendStringField("region", ev.Region)
	}
	if ev.Host != "" {
		w.AppendStringField("host", ev.Host)
	}
	if ev.Runtime != "" {
		w.AppendStringField("runtime", ev.Runtime)
	}

	// 13. request metadata
	if ev.Method != "" {
		w.AppendStringField("method", ev.Method)
	}
	if ev.Path != "" {
		w.AppendStringField("path", ev.Path)
	}
	if ev.Route != "" {
		w.AppendStringField("route", ev.Route)
	}
	if ev.StatusCode != 0 {
		w.AppendInt64Field("status_code", int64(ev.StatusCode))
	}

	attrs := attrsToMap(ev.Attrs, e.ExpandDotKeys)
	if attrs != nil {
		httpGroup, userGroup, tenantGroup, resourceGroup, extraAttrs := partitionStructuredAttrs(attrs)
		if httpPayload := mergeHTTPPayload(httpGroup, ev.Method, ev.Path, ev.Route, ev.StatusCode); len(httpPayload) > 0 {
			e.appendMapField(w, "http", httpPayload)
		}
		if isNonEmptyMap(userGroup) {
			e.appendMapField(w, "user", userGroup)
		}
		if isNonEmptyMap(tenantGroup) {
			e.appendMapField(w, "tenant", tenantGroup)
		}
		if isNonEmptyMap(resourceGroup) {
			e.appendMapField(w, "resource", resourceGroup)
		}
		if isNonEmptyMap(extraAttrs) {
			e.appendMapField(w, "attrs", extraAttrs)
		}
	} else if ev.Method != "" || ev.Path != "" || ev.Route != "" || ev.StatusCode != 0 {
		if httpPayload := mergeHTTPPayload(nil, ev.Method, ev.Path, ev.Route, ev.StatusCode); len(httpPayload) > 0 {
			e.appendMapField(w, "http", httpPayload)
		}
	}

	// 15. error
	if ev.Error != nil {
		appendErrorInfo(w, ev.Error)
	}

	// 16. checkpoints
	if len(ev.Checkpoints) > 0 {
		w.AppendKey("checkpoints")
		w.BeginArray()
		for i := range ev.Checkpoints {
			cp := &ev.Checkpoints[i]
			w.Sep()
			w.BeginObject()
			w.AppendStringField("name", cp.Name)
			w.AppendInt64Field("at_ms", cp.AtMS)
			e.appendMapEntries(w, attrsToMap(cp.Attrs, e.ExpandDotKeys))
			w.EndObject()
		}
		w.EndArray()
	}

	// 17. processes
	if len(ev.Processes) > 0 {
		w.AppendKey("processes")
		w.BeginArray()
		for i := range ev.Processes {
			p := &ev.Processes[i]
			w.Sep()
			w.BeginObject()
			w.AppendInt64Field("step", int64(p.Step))
			w.AppendStringField("name", p.Name)
			if p.StatusCode != 0 {
				w.AppendInt64Field("status_code", int64(p.StatusCode))
			}
			if p.Outcome != "" {
				w.AppendStringField("outcome", p.Outcome)
			}
			w.AppendInt64Field("started_at_ms", p.StartedAtMS)
			w.AppendInt64Field("ended_at_ms", p.EndedAtMS)
			w.AppendInt64Field("duration_ms", p.DurationMS)
			if p.Error != nil {
				appendErrorInfo(w, p.Error)
			}
			if procAttrs := attrsToMap(p.Attrs, e.ExpandDotKeys); len(procAttrs) > 0 {
				e.appendMapField(w, "attrs", procAttrs)
			}
			w.EndObject()
		}
		w.EndArray()
	}

	// 18. groups
	if len(ev.Groups) > 0 {
		w.AppendKey("groups")
		w.BeginArray()
		for i := range ev.Groups {
			g := &ev.Groups[i]
			w.Sep()
			w.BeginObject()
			w.AppendStringField("name", g.Name)
			if g.StatusCode != 0 {
				w.AppendInt64Field("status_code", int64(g.StatusCode))
			}
			w.AppendInt64Field("started_at_ms", g.StartedAtMS)
			w.AppendInt64Field("ended_at_ms", g.EndedAtMS)
			w.AppendInt64Field("duration_ms", g.DurationMS)
			e.appendMapEntries(w, attrsToMap(g.Attrs, e.ExpandDotKeys))
			w.EndObject()
		}
		w.EndArray()
	}

	// 19. timers
	if len(ev.Timers) > 0 {
		w.AppendKey("timers")
		w.BeginArray()
		for i := range ev.Timers {
			t := &ev.Timers[i]
			w.Sep()
			w.BeginObject()
			w.AppendStringField("name", t.Name)
			w.AppendInt64Field("duration_ms", t.DurationMS)
			if t.StatusCode != 0 {
				w.AppendInt64Field("status_code", int64(t.StatusCode))
			}
			e.appendMapEntries(w, attrsToMap(t.Attrs, e.ExpandDotKeys))
			w.EndObject()
		}
		w.EndArray()
	}

	w.EndObject()

	if e.Pretty {
		raw := w.Bytes()
		dst = prettyAppend(dst, raw)
		dst = append(dst, '\n')
		pool.Put(raw)
		return dst, nil
	}
	w.Newline()
	return w.Bytes(), nil
}

// appendMapField preserves empty maps because they may be intentional attribute
// values. Optional top-level groups are filtered at their call sites.
func (e *JSONEventEncoder) appendMapField(w *jsonenc.Writer, key string, value map[string]any) {
	w.AppendKey(key)
	w.BeginObject()
	for k, v := range value {
		e.appendValueField(w, k, v)
	}
	w.EndObject()
}

// appendValueField writes a key:value pair using direct type assertions
// instead of json.Marshal reflection, which is 5-10x faster for simple types.
func (e *JSONEventEncoder) appendValueField(w *jsonenc.Writer, key string, val any) {
	switch v := val.(type) {
	case string:
		w.AppendStringField(key, v)
	case int:
		w.AppendInt64Field(key, int64(v))
	case int64:
		w.AppendInt64Field(key, v)
	case float64:
		w.AppendFloat64Field(key, v)
	case float32:
		w.AppendFloat64Field(key, float64(v))
	case bool:
		w.AppendBoolField(key, v)
	case map[string]any:
		if v == nil {
			w.AppendNullField(key)
			return
		}
		e.appendMapField(w, key, v)
	case nil:
		w.AppendNullField(key)
	default:
		// Fallback to json.Marshal for complex types, sanitizing non-finite floats to null.
		raw, err := json.Marshal(sanitizeJSONValue(v))
		if err != nil {
			w.AppendStringField(key, fmt.Sprintf("<marshal error: %v>", err))
			return
		}
		w.AppendKey(key)
		w.AppendRaw(raw)
	}
}

func appendErrorInfo(w *jsonenc.Writer, info *ErrorInfo) {
	w.AppendKey("error")
	w.BeginObject()
	w.AppendStringField("type", info.Type)
	if info.Code != "" {
		w.AppendStringField("code", info.Code)
	}
	w.AppendStringField("message", info.Message)
	if info.Retriable != nil {
		w.AppendBoolField("retriable", *info.Retriable)
	}
	if info.Cause != "" {
		w.AppendStringField("cause", info.Cause)
	}
	if info.Stack != "" {
		w.AppendStringField("stack", truncateErrorStack(info.Stack))
	}
	w.EndObject()
}

func (e *JSONEventEncoder) appendMapEntries(w *jsonenc.Writer, value map[string]any) {
	for key, field := range value {
		e.appendValueField(w, key, field)
	}
}

// JSONEncoder returns the default compact JSON encoder.
func JSONEncoder() *JSONEventEncoder {
	return &JSONEventEncoder{ExpandDotKeys: true, TimeFormat: TimeFormatRFC3339Milli}
}

// PrettyJSONEncoder returns a pretty-print JSON encoder.
func PrettyJSONEncoder() *JSONEventEncoder {
	return &JSONEventEncoder{Pretty: true, ExpandDotKeys: true, TimeFormat: TimeFormatRFC3339Milli}
}

func prettyAppend(dst, src []byte) []byte {
	var out bytes.Buffer
	if err := json.Indent(&out, src, "", "  "); err != nil {
		return append(dst, src...)
	}
	return append(dst, out.Bytes()...)
}
