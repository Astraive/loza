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

	var w jsonenc.Writer
	if e.Pretty {
		w = jsonenc.NewWriter(pool.Get())
	} else {
		w = jsonenc.NewWriter(dst)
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
		w.AppendStringField("parent_id", ev.ParentID)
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

	// 14. structured groups (http, user, tenant, resource) and remaining attrs
	var arena *attrArena
	hasCanonicalHTTP := ev.Method != "" || ev.Path != "" || ev.Route != "" || ev.StatusCode != 0
	if len(ev.Attrs) > 0 {
		arena = getAttrArena()
		root := arena.initRoot()
		arena.insertAttrs(root, ev.Attrs, e.ExpandDotKeys, 0)

		httpIdx, userIdx, tenantIdx, resourceIdx := int32(-1), int32(-1), int32(-1), int32(-1)
		hasExtra := false
		for idx := arena.nodes[root].firstChild; idx >= 0; idx = arena.nodes[idx].nextSib {
			switch arena.nodes[idx].key {
			case "http":
				httpIdx = idx
			case "user":
				userIdx = idx
			case "tenant":
				tenantIdx = idx
			case "resource":
				resourceIdx = idx
			default:
				hasExtra = true
			}
		}

		hasHTTPAttrs := arena.nodeIsNonEmptyObject(httpIdx)
		if hasCanonicalHTTP || hasHTTPAttrs {
			w.AppendKey("http")
			w.BeginObject()
			if hasHTTPAttrs {
				e.appendArenaHTTPChildren(&w, arena, httpIdx, ev.Method, ev.Path, ev.Route, ev.StatusCode)
			}
			appendCanonicalHTTPFields(&w, ev.Method, ev.Path, ev.Route, ev.StatusCode)
			w.EndObject()
		}
		if arena.nodeIsNonEmptyObject(userIdx) {
			e.appendArenaObjectField(&w, "user", arena, userIdx)
		}
		if arena.nodeIsNonEmptyObject(tenantIdx) {
			e.appendArenaObjectField(&w, "tenant", arena, tenantIdx)
		}
		if arena.nodeIsNonEmptyObject(resourceIdx) {
			e.appendArenaObjectField(&w, "resource", arena, resourceIdx)
		}
		if hasExtra {
			w.AppendKey("attrs")
			w.BeginObject()
			for idx := arena.nodes[root].firstChild; idx >= 0; idx = arena.nodes[idx].nextSib {
				if idx == httpIdx || idx == userIdx || idx == tenantIdx || idx == resourceIdx {
					continue
				}
				e.appendArenaNode(&w, arena, idx)
			}
			w.EndObject()
		}
	} else if hasCanonicalHTTP {
		w.AppendKey("http")
		w.BeginObject()
		appendCanonicalHTTPFields(&w, ev.Method, ev.Path, ev.Route, ev.StatusCode)
		w.EndObject()
	}

	// 15. error
	if ev.Error != nil {
		w.AppendKey("error")
		w.BeginObject()
		w.AppendStringField("type", ev.Error.Type)
		if ev.Error.Code != "" {
			w.AppendStringField("code", ev.Error.Code)
		}
		w.AppendStringField("message", ev.Error.Message)
		if ev.Error.Retriable {
			w.AppendBoolField("retriable", true)
		}
		if ev.Error.Cause != "" {
			w.AppendStringField("cause", ev.Error.Cause)
		}
		if ev.Error.Stack != "" {
			w.AppendStringField("stack", truncateErrorStack(ev.Error.Stack))
		}
		w.EndObject()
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
			arena = e.appendItemAttrs(&w, arena, cp.Attrs)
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
			w.AppendInt64Field("started_at_ms", p.StartedAtMS)
			w.AppendInt64Field("ended_at_ms", p.EndedAtMS)
			w.AppendInt64Field("duration_ms", p.DurationMS)
			arena = e.appendItemAttrs(&w, arena, p.Attrs)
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
			arena = e.appendItemAttrs(&w, arena, g.Attrs)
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
			arena = e.appendItemAttrs(&w, arena, t.Attrs)
			w.EndObject()
		}
		w.EndArray()
	}

	if arena != nil {
		putAttrArena(arena)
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

func appendCanonicalHTTPFields(w *jsonenc.Writer, method, path, route string, statusCode int) {
	if method != "" {
		w.AppendStringField("method", method)
	}
	if path != "" {
		w.AppendStringField("path", path)
	}
	if route != "" {
		w.AppendStringField("route", route)
	}
	if statusCode != 0 {
		w.AppendInt64Field("status_code", int64(statusCode))
	}
}

func isCanonicalHTTPFieldOverridden(key, method, path, route string, statusCode int) bool {
	switch key {
	case "method":
		return method != ""
	case "path":
		return path != ""
	case "route":
		return route != ""
	case "status_code":
		return statusCode != 0
	default:
		return false
	}
}

func (e *JSONEventEncoder) appendArenaHTTPChildren(w *jsonenc.Writer, a *attrArena, idx int32, method, path, route string, statusCode int) {
	n := &a.nodes[idx]
	if n.isObject {
		for child := n.firstChild; child >= 0; child = a.nodes[child].nextSib {
			if isCanonicalHTTPFieldOverridden(a.nodes[child].key, method, path, route, statusCode) {
				continue
			}
			e.appendArenaNode(w, a, child)
		}
		return
	}
	if m, ok := n.val.(map[string]any); ok {
		for k, v := range m {
			if isCanonicalHTTPFieldOverridden(k, method, path, route, statusCode) {
				continue
			}
			e.appendValueField(w, k, v)
		}
	}
}

func (e *JSONEventEncoder) appendArenaObjectField(w *jsonenc.Writer, key string, a *attrArena, idx int32) {
	n := &a.nodes[idx]
	if n.isObject {
		w.AppendKey(key)
		w.BeginObject()
		for child := n.firstChild; child >= 0; child = a.nodes[child].nextSib {
			e.appendArenaNode(w, a, child)
		}
		w.EndObject()
		return
	}
	if m, ok := n.val.(map[string]any); ok {
		e.appendMapField(w, key, m)
	}
}

func (e *JSONEventEncoder) appendArenaNode(w *jsonenc.Writer, a *attrArena, idx int32) {
	n := &a.nodes[idx]
	if n.isObject {
		w.AppendKey(n.key)
		w.BeginObject()
		for child := n.firstChild; child >= 0; child = a.nodes[child].nextSib {
			e.appendArenaNode(w, a, child)
		}
		w.EndObject()
		return
	}
	e.appendValueField(w, n.key, n.val)
}

func (e *JSONEventEncoder) appendItemAttrs(w *jsonenc.Writer, arena *attrArena, attrs []Attr) *attrArena {
	if len(attrs) == 0 {
		return arena
	}
	if arena == nil {
		arena = getAttrArena()
	} else {
		arena.reset()
	}
	root := arena.initRoot()
	arena.insertAttrs(root, attrs, e.ExpandDotKeys, 0)
	for child := arena.nodes[root].firstChild; child >= 0; child = arena.nodes[child].nextSib {
		e.appendArenaNode(w, arena, child)
	}
	return arena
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
	case uint64:
		w.AppendUint64Field(key, v)
	case float64:
		w.AppendFloat64Field(key, v)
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
		// Fallback to json.Marshal for complex types
		raw, err := json.Marshal(v)
		if err != nil {
			w.AppendStringField(key, fmt.Sprintf("<marshal error: %v>", err))
			return
		}
		w.AppendKey(key)
		w.AppendRaw(raw)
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
