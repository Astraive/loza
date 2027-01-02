package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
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

func TestEncodeEventArenaParityWithDefaultSchema(t *testing.T) {
	ts := time.Date(2026, 6, 15, 12, 34, 56, 0, time.UTC)

	cases := []struct {
		name string
		ev   *Event
	}{
		{
			name: "multi_level_dot_keys_and_duplicates",
			ev: &Event{
				Timestamp: ts,
				Event:     "dot.keys",
				Level:     LevelInfo,
				Attrs: []Attr{
					String("a.b.c.d", "first"),
					String("a.b.c.d", "second"),
					String("a.b.other", "kept"),
					String("scalar_to_obj", "scalar"),
					String("scalar_to_obj.nested", "now_obj"),
					String("obj_to_scalar.nested", "was_obj"),
					String("obj_to_scalar", "now_scalar"),
					Int("counts.int", 42),
					Int64("counts.int64", 99),
					Uint64("counts.uint64", 123),
					Float64("counts.float", 3.5),
					Bool("flags.ok", true),
					Null("flags.none"),
					Err(errors.New("boom")),
					{Key: "", Kind: KindString, Value: "ignored"},
				},
			},
		},
		{
			name: "kind_group_recursive_merges_and_empty_maps",
			ev: &Event{
				Timestamp: ts,
				Event:     "groups.merge",
				Level:     LevelInfo,
				Attrs: []Attr{
					Group("feature",
						String("a", "1"),
						Group("nested", String("x", "1"), String("dot.k", "v1")),
					),
					Group("feature",
						String("b", "2"),
						Group("nested", String("y", "2"), String("x", "override")),
					),
					Group("feature"), // empty group must not wipe existing keys
					Group("empty_group"),
					Map("empty_map", map[string]any{}),
					Map("nil_map", nil),
					Map("map_then_dot", map[string]any{"existing": "yes"}),
					String("map_then_dot.added", "also_yes"),
					Group("map_merge", String("sub.x", "1")),
					Group("map_merge", Map("sub", map[string]any{"y": "2"})),
				},
			},
		},
		{
			name: "canonical_http_override_and_structured_groups",
			ev: &Event{
				Timestamp:  ts,
				Event:      "http.override",
				Level:      LevelInfo,
				Method:     "POST",
				Path:       "/canonical/path",
				Route:      "/canonical/:id",
				StatusCode: 201,
				Attrs: []Attr{
					String("http.method", "GET"),
					String("http.path", "/attr/path"),
					String("http.route", "/attr/:id"),
					Int("http.status_code", 500),
					String("http.host", "api.example.com"),
					Int("http.status", 201),
					Group("user", String("id", "u-1"), String("tier", "pro")),
					Group("user", String("role", "owner")),
					Map("tenant", map[string]any{"id": "t-1"}),
					String("tenant.plan", "enterprise"),
					Group("resource"), // empty top-level structured group omitted
					String("custom.key", "val"),
				},
			},
		},
		{
			name: "canonical_http_without_attrs",
			ev: &Event{
				Timestamp:  ts,
				Event:      "http.only",
				Level:      LevelInfo,
				Method:     "GET",
				Path:       "/health",
				StatusCode: 200,
			},
		},
		{
			name: "non_object_structured_group_keys_dropped",
			ev: &Event{
				Timestamp: ts,
				Event:     "structured.scalar",
				Level:     LevelInfo,
				Attrs: []Attr{
					String("http", "not-an-object"),
					String("user", "not-an-object"),
					Map("tenant", nil),
					Int("resource", 123),
					String("extra", "ok"),
				},
			},
		},
		{
			name: "nested_checkpoints_processes_groups_timers",
			ev: &Event{
				Timestamp: ts,
				Event:     "nested.items",
				Level:     LevelInfo,
				Attrs:     []Attr{String("user.id", "u-7")},
				Checkpoints: []EventCheckpoint{
					{
						Name: "cp1",
						AtMS: 10,
						Attrs: []Attr{
							String("db.host", "pg-1"),
							Group("meta", String("a", "1")),
							Group("meta", String("b", "2")),
						},
					},
					{
						Name:  "cp2",
						AtMS:  20,
						Attrs: []Attr{Map("empty", map[string]any{})},
					},
				},
				Processes: []EventProcess{
					{
						Step:        1,
						Name:        "charge",
						StatusCode:  200,
						StartedAtMS: 1,
						EndedAtMS:   5,
						DurationMS:  4,
						Attrs: []Attr{
							String("payment.provider", "stripe"),
							String("payment.provider", "adyen"),
						},
					},
				},
				Groups: []EventGroup{
					{
						Name:        "checkout",
						StartedAtMS: 0,
						EndedAtMS:   25,
						DurationMS:  25,
						Attrs: []Attr{
							Group("details", String("k.sub", "v")),
						},
					},
				},
				Timers: []EventTimer{
					{
						Name:       "redis",
						DurationMS: 3,
						StatusCode: 200,
						Attrs: []Attr{
							String("cache.hit", "true"),
							Int("cache.keys", 5),
						},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encBytes, err := JSONEncoder().EncodeEvent(nil, tc.ev)
			if err != nil {
				t.Fatalf("JSONEncoder.EncodeEvent: %v", err)
			}
			schemaBytes, err := DefaultSchema().Encode(newEventView(tc.ev))
			if err != nil {
				t.Fatalf("DefaultSchema.Encode: %v", err)
			}

			var encDoc, schemaDoc map[string]any
			if err := json.Unmarshal(encBytes, &encDoc); err != nil {
				t.Fatalf("unmarshal encoder output: %v\n%s", err, encBytes)
			}
			if err := json.Unmarshal(schemaBytes, &schemaDoc); err != nil {
				t.Fatalf("unmarshal schema output: %v\n%s", err, schemaBytes)
			}

			for _, key := range []string{"http", "user", "tenant", "resource", "attrs", "checkpoints", "processes", "groups", "timers"} {
				if !reflect.DeepEqual(encDoc[key], schemaDoc[key]) {
					t.Errorf("field %q mismatch:\n  encoder: %#v\n  schema:  %#v", key, encDoc[key], schemaDoc[key])
				}
			}
		})
	}
}

func TestEncodeEventExpandDotKeysFalseParity(t *testing.T) {
	ts := time.Date(2026, 6, 15, 12, 34, 56, 0, time.UTC)
	ev := &Event{
		Timestamp: ts,
		Event:     "no.expand",
		Level:     LevelInfo,
		Method:    "POST",
		Attrs: []Attr{
			String("user.id", "u-1"),
			String("payment.amount", "10"),
			String("payment.amount", "20"),
			Group("http", String("host", "example.com"), String("method", "GET")),
			Group("nested", String("a.b", "expanded-inside-group")),
			Map("empty", map[string]any{}),
		},
		Checkpoints: []EventCheckpoint{
			{
				Name:  "cp",
				AtMS:  5,
				Attrs: []Attr{String("db.table", "orders")},
			},
		},
	}

	enc := &JSONEventEncoder{ExpandDotKeys: false, TimeFormat: TimeFormatRFC3339Milli}
	out, err := enc.EncodeEvent(nil, ev)
	if err != nil {
		t.Fatalf("EncodeEvent: %v", err)
	}

	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, out)
	}

	// Build expected using attrsToMap(..., false) + partitionStructuredAttrs + mergeHTTPPayload.
	rawAttrs := attrsToMap(ev.Attrs, false)
	httpGroup, userGroup, tenantGroup, resourceGroup, extraAttrs := partitionStructuredAttrs(rawAttrs)
	wantHTTP := mergeHTTPPayload(httpGroup, ev.Method, ev.Path, ev.Route, ev.StatusCode)

	assertJSONEqual := func(field string, got, want any) {
		t.Helper()
		wantBytes, err := json.Marshal(want)
		if err != nil {
			t.Fatalf("marshal want %s: %v", field, err)
		}
		var wantNorm any
		if err := json.Unmarshal(wantBytes, &wantNorm); err != nil {
			t.Fatalf("unmarshal want %s: %v", field, err)
		}
		if !reflect.DeepEqual(got, wantNorm) {
			t.Errorf("field %q mismatch:\n  got:  %#v\n  want: %#v", field, got, wantNorm)
		}
	}

	assertJSONEqual("http", doc["http"], wantHTTP)
	if isNonEmptyMap(userGroup) {
		assertJSONEqual("user", doc["user"], userGroup)
	} else if _, ok := doc["user"]; ok {
		t.Errorf("unexpected user group: %#v", doc["user"])
	}
	if isNonEmptyMap(tenantGroup) {
		assertJSONEqual("tenant", doc["tenant"], tenantGroup)
	}
	if isNonEmptyMap(resourceGroup) {
		assertJSONEqual("resource", doc["resource"], resourceGroup)
	}
	assertJSONEqual("attrs", doc["attrs"], extraAttrs)

	cps := doc["checkpoints"].([]any)
	cp0 := cps[0].(map[string]any)
	if cp0["db.table"] != "orders" {
		t.Fatalf("checkpoint db.table = %#v, want %q", cp0["db.table"], "orders")
	}
}

func TestAttrArenaOversizedDropAndClear(t *testing.T) {
	ev := &Event{
		Timestamp: time.Date(2026, 6, 15, 12, 34, 56, 0, time.UTC),
		Event:     "oversized.attrs",
		Level:     LevelInfo,
		Attrs:     make([]Attr, 0, attrArenaMaxCap+50),
	}
	for i := 0; i < attrArenaMaxCap+50; i++ {
		ev.Attrs = append(ev.Attrs, Int(fmt.Sprintf("k%d", i), i))
	}

	out, err := JSONEncoder().EncodeEvent(nil, ev)
	if err != nil {
		t.Fatalf("EncodeEvent: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	attrs, ok := doc["attrs"].(map[string]any)
	if !ok || len(attrs) != attrArenaMaxCap+50 {
		t.Fatalf("len(attrs) = %d, want %d", len(attrs), attrArenaMaxCap+50)
	}

	// Verify putAttrArena clears all nodes even when dropping an oversized arena.
	arena := &attrArena{nodes: make([]attrNode, 0, attrArenaMaxCap+10)}
	root := arena.initRoot()
	arena.setLeaf(root, "secret", "sensitive-value", 0)
	backing := arena.nodes[:cap(arena.nodes)]
	putAttrArena(arena)
	for i := 0; i < 2; i++ {
		if backing[i].key != "" || backing[i].val != nil {
			t.Fatalf("backing[%d] not cleared: %#v", i, backing[i])
		}
	}
}
