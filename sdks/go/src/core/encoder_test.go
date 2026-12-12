package core

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

// TestEncodeEventRepeatedCompositeArrays guards the jsonenc.Sep migration at
// the call sites that previously hand-injected commas. Each of these arrays
// contains several composite elements and must remain valid JSON.
func TestEncodeEventRepeatedCompositeArrays(t *testing.T) {
	ev := &Event{
		Checkpoints: []EventCheckpoint{
			{Name: "one", AtMS: 1},
			{Name: "two", AtMS: 2},
			{Name: "three", AtMS: 3},
		},
		Processes: []EventProcess{
			{Step: 1, Name: "p1"},
			{Step: 2, Name: "p2"},
		},
		Groups: []EventGroup{
			{Name: "g1"},
			{Name: "g2"},
		},
		Timers: []EventTimer{
			{Name: "t1", DurationMS: 1},
			{Name: "t2", DurationMS: 2},
		},
	}

	enc := JSONEncoder()
	out, err := enc.EncodeEvent(nil, ev)
	if err != nil {
		t.Fatalf("EncodeEvent: %v", err)
	}

	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("encoded event is not valid JSON: %v\n%s", err, out)
	}
	for key, want := range map[string]int{
		"checkpoints": 3,
		"processes":   2,
		"groups":      2,
		"timers":      2,
	} {
		arr, ok := doc[key].([]any)
		if !ok {
			t.Fatalf("%s is not an array: %T", key, doc[key])
		}
		if len(arr) != want {
			t.Fatalf("%s has %d elements, want %d", key, len(arr), want)
		}
	}
}

func TestEncodeEventPreservesEmptyAttributeMaps(t *testing.T) {
	ev := &Event{
		Attrs: []Attr{
			Map("empty", map[string]any{}),
			Map("nil", nil),
			Map("nested", map[string]any{
				"empty":   map[string]any{},
				"deeper":  map[string]any{"empty": map[string]any{}},
				"present": "ok",
			}),
			Map("nonempty_control", map[string]any{"count": 1}),
			Group("http"),
			Group("user"),
			Group("tenant"),
			Group("resource"),
		},
	}

	out, err := JSONEncoder().EncodeEvent(nil, ev)
	if err != nil {
		t.Fatalf("EncodeEvent: %v", err)
	}

	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("encoded event is not valid JSON: %v\n%s", err, out)
	}

	attrs, ok := doc["attrs"].(map[string]any)
	if !ok {
		t.Fatalf("attrs is not an object: %T", doc["attrs"])
	}
	empty, ok := attrs["empty"].(map[string]any)
	if !ok || len(empty) != 0 {
		t.Fatalf("attrs.empty = %#v, want an empty object", attrs["empty"])
	}
	if nilMap, exists := attrs["nil"]; !exists || nilMap != nil {
		t.Fatalf("attrs.nil = %#v, want null", nilMap)
	}
	nested, ok := attrs["nested"].(map[string]any)
	if !ok {
		t.Fatalf("attrs.nested is not an object: %T", attrs["nested"])
	}
	nestedEmpty, ok := nested["empty"].(map[string]any)
	if !ok || len(nestedEmpty) != 0 {
		t.Fatalf("attrs.nested.empty = %#v, want an empty object", nested["empty"])
	}
	deeper, ok := nested["deeper"].(map[string]any)
	if !ok {
		t.Fatalf("attrs.nested.deeper is not an object: %T", nested["deeper"])
	}
	deepEmpty, ok := deeper["empty"].(map[string]any)
	if !ok || len(deepEmpty) != 0 {
		t.Fatalf("attrs.nested.deeper.empty = %#v, want an empty object", deeper["empty"])
	}
	if nested["present"] != "ok" {
		t.Fatalf("attrs.nested.present = %#v, want %q", nested["present"], "ok")
	}
	nonempty, ok := attrs["nonempty_control"].(map[string]any)
	if !ok || nonempty["count"] != float64(1) {
		t.Fatalf("attrs.nonempty_control = %#v, want an object containing count 1", attrs["nonempty_control"])
	}

	for _, key := range []string{"http", "user", "tenant", "resource"} {
		if _, ok := doc[key]; ok {
			t.Errorf("empty top-level %s group was emitted", key)
		}
	}
}

func TestEncodeEventPreservesPrefixBytes(t *testing.T) {
	ts := time.Date(2026, 6, 15, 12, 34, 56, 0, time.UTC)
	ev := &Event{
		Timestamp: ts,
		Event:     "prefix.test",
		Level:     LevelInfo,
		Attrs: []Attr{
			String("user.id", "u-1"),
			Int("http.status", 200),
		},
	}

	prefix := []byte("PREFIX:")
	for _, tc := range []struct {
		name string
		enc  *JSONEventEncoder
	}{
		{name: "compact", enc: JSONEncoder()},
		{name: "pretty", enc: PrettyJSONEncoder()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := append([]byte(nil), prefix...)
			out, err := tc.enc.EncodeEvent(dst, ev)
			if err != nil {
				t.Fatalf("EncodeEvent: %v", err)
			}
			if !bytes.HasPrefix(out, prefix) {
				t.Fatalf("output missing prefix %q: %q", prefix, out)
			}
			if out[len(out)-1] != '\n' {
				t.Fatalf("output missing trailing newline: %q", out)
			}
			payload := out[len(prefix) : len(out)-1]
			var doc map[string]any
			if err := json.Unmarshal(payload, &doc); err != nil {
				t.Fatalf("payload after prefix is not valid JSON: %v\n%s", err, payload)
			}
			if doc["event"] != "prefix.test" {
				t.Fatalf("event = %#v, want %q", doc["event"], "prefix.test")
			}
		})
	}
}

func TestEncodeEventMatchesCanonicalSchemaStructuredAttrs(t *testing.T) {
	ts := time.Date(2026, 6, 15, 12, 34, 56, 0, time.UTC)
	ev := &Event{
		Timestamp:     ts,
		SchemaVersion: LOZA_SPEC_VERSION,
		EventVersion:  LOZA_EVENT_VERSION,
		EventID:       "evt-1",
		RequestID:     "req-1",
		Level:         LevelInfo,
		Event:         "order.created",
		Kind:          "event",
		Outcome:       "success",
		Method:        "POST",
		Path:          "/api/orders",
		Route:         "/api/orders",
		StatusCode:    201,
		Attrs: []Attr{
			String("http.host", "api.example.com"),
			String("user.id", "u-42"),
			String("user.role", "admin"),
			String("tenant.id", "t-9"),
			String("resource.type", "order"),
			String("resource.id", "ord-123"),
			String("payment.provider", "stripe"),
			Float64("payment.amount", 49.5),
			String("plain", "value"),
		},
	}

	encBytes, err := JSONEncoder().EncodeEvent(nil, ev)
	if err != nil {
		t.Fatalf("JSONEncoder.EncodeEvent: %v", err)
	}
	schemaBytes, err := DefaultSchema().Encode(newEventView(ev))
	if err != nil {
		t.Fatalf("DefaultSchema.Encode: %v", err)
	}

	var encDoc, schemaDoc map[string]any
	if err := json.Unmarshal(encBytes, &encDoc); err != nil {
		t.Fatalf("unmarshal encoder output: %v", err)
	}
	if err := json.Unmarshal(schemaBytes, &schemaDoc); err != nil {
		t.Fatalf("unmarshal schema output: %v", err)
	}

	for _, key := range []string{"http", "user", "tenant", "resource", "attrs"} {
		if !reflect.DeepEqual(encDoc[key], schemaDoc[key]) {
			t.Errorf("field %q mismatch:\n  encoder: %#v\n  schema:  %#v", key, encDoc[key], schemaDoc[key])
		}
	}
}

func TestEncodeEventTimeFormats(t *testing.T) {
	ts := time.Date(2026, 6, 15, 12, 34, 56, 123456789, time.FixedZone("EST", -5*3600))
	ev := &Event{Timestamp: ts, Event: "time.test"}

	tests := []struct {
		name   string
		format TimeFormat
		want   any
	}{
		{name: "rfc3339", format: TimeFormatRFC3339, want: ts.UTC().Format(time.RFC3339)},
		{name: "rfc3339_nano", format: TimeFormatRFC3339Nano, want: ts.UTC().Format(time.RFC3339Nano)},
		{name: "unix_ms", format: TimeFormatUnixMS, want: float64(ts.UnixMilli())},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			enc := &JSONEventEncoder{ExpandDotKeys: true, TimeFormat: tc.format}
			out, err := enc.EncodeEvent(nil, ev)
			if err != nil {
				t.Fatalf("EncodeEvent: %v", err)
			}
			var doc map[string]any
			if err := json.Unmarshal(out, &doc); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if doc["timestamp"] != tc.want {
				t.Fatalf("timestamp = %#v, want %#v", doc["timestamp"], tc.want)
			}
		})
	}
}
