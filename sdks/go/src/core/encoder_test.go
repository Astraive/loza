package core

import (
	"encoding/json"
	"testing"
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
