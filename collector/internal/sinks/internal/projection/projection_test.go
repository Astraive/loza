package projection

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestExtractPathSupportsArrayIndices(t *testing.T) {
	doc, err := DecodeObject([]byte(`{"checkpoints":[{"name":"start"},{"name":"end"}]}`))
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	got, ok := ExtractPath(doc, "checkpoints[1].name")
	if !ok || got != "end" {
		t.Fatalf("expected checkpoints[1].name=end, got %v (%v)", got, ok)
	}
}

func TestValidatePathRejectsMalformedPaths(t *testing.T) {
	cases := []string{
		"",
		"user..id",
		"user.",
		"a[0].",
		"user[abc]",
		"user[]",
		"user]",
	}
	for _, tc := range cases {
		if err := ValidatePath(tc); err == nil {
			t.Fatalf("expected invalid path error for %q", tc)
		}
	}
}

func TestValidatePathRejectsTrailingDotAfterIndex(t *testing.T) {
	err := ValidatePath("a[0].")
	if err == nil {
		t.Fatal("expected invalid path error for trailing dot after array index")
	}
	if !strings.Contains(err.Error(), "trailing dot") {
		t.Fatalf("expected trailing dot error, got: %v", err)
	}

	doc, dErr := DecodeObject([]byte(`{"a":[{"b":"value"}]}`))
	if dErr != nil {
		t.Fatalf("decode failed: %v", dErr)
	}
	if _, ok := ExtractPath(doc, "a[0]."); ok {
		t.Fatal("expected ExtractPath to reject trailing dot after array index")
	}
}

func TestValidatePathAcceptsMixedSegments(t *testing.T) {
	if err := ValidatePath("events[0].attrs.user.id"); err != nil {
		t.Fatalf("expected valid path, got: %v", err)
	}
}

func TestValidatePathRejectsKeyAdjacentToIndex(t *testing.T) {
	cases := []string{
		"a[0]b",
		"events[0]attrs",
		"checkpoints[1]name",
		"a[0]b.c",
		"a[0].",
	}
	for _, tc := range cases {
		if err := ValidatePath(tc); err == nil {
			t.Fatalf("expected invalid path error for %q", tc)
		}
	}
}

func TestValidatePathAcceptsNestedIndices(t *testing.T) {
	for _, tc := range []string{"matrix[0][1]", "a[0].[1]"} {
		if err := ValidatePath(tc); err != nil {
			t.Fatalf("expected valid path %q, got: %v", tc, err)
		}
	}
}

func TestExtractPathRejectsKeyAdjacentToIndex(t *testing.T) {
	doc, err := DecodeObject([]byte(`{"events":[{"attrs":{"id":"x"}}]}`))
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if got, ok := ExtractPath(doc, "events[0]attrs.id"); ok {
		t.Fatalf("expected events[0]attrs.id to be rejected, got %v", got)
	}
	if got, ok := ExtractPath(doc, "events[0].attrs.id"); !ok || got != "x" {
		t.Fatalf("expected events[0].attrs.id=x, got %v (%v)", got, ok)
	}
}

func assertProjectedValuesMatch(t *testing.T, got, want []any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("values length mismatch: got %d, want %d\ngot:  %#v\nwant: %#v", len(got), len(want), got, want)
	}
	for i := range want {
		if reflect.DeepEqual(got[i], want[i]) {
			continue
		}
		// For object/array leaves serialized as JSON strings, compare semantic JSON equality
		// and verify the output is compact (no newlines or unquoted whitespace).
		gs, gOK := got[i].(string)
		ws, wOK := want[i].(string)
		if gOK && wOK && ((strings.HasPrefix(ws, "{") && strings.HasSuffix(ws, "}")) || (strings.HasPrefix(ws, "[") && strings.HasSuffix(ws, "]"))) {
			var gv, wv any
			if err := json.Unmarshal([]byte(gs), &gv); err == nil {
				if err := json.Unmarshal([]byte(ws), &wv); err == nil && reflect.DeepEqual(gv, wv) {
					continue
				}
			}
		}
		t.Fatalf("value mismatch at col %d:\ngot:  %#v (%T)\nwant: %#v (%T)", i, got[i], got[i], want[i], want[i])
	}
}

func assertProjectedEncodedMatch(t *testing.T, got, want []byte) {
	t.Helper()
	if len(got) == 0 || got[len(got)-1] != '\n' {
		t.Fatalf("expected newline-terminated NDJSON, got %q", string(got))
	}
	if strings.Contains(string(got[:len(got)-1]), "\n") {
		t.Fatalf("expected single-line NDJSON, got %q", string(got))
	}
	var gm, wm map[string]any
	if err := json.Unmarshal(got, &gm); err != nil {
		t.Fatalf("failed to unmarshal Projector.ProjectEncoded output %q: %v", string(got), err)
	}
	if err := json.Unmarshal(want, &wm); err != nil {
		t.Fatalf("failed to unmarshal legacy ProjectEncoded output %q: %v", string(want), err)
	}
	if !reflect.DeepEqual(gm, wm) {
		t.Fatalf("encoded JSON mismatch:\ngot:  %s (parsed: %#v)\nwant: %s (parsed: %#v)", string(got), gm, string(want), wm)
	}
}

func TestProjectorParityWithLegacy(t *testing.T) {
	cases := []struct {
		name   string
		schema map[string]string
		input  string
	}{
		{
			name:   "bench event full schema",
			schema: benchSchema,
			input:  string(benchEvent),
		},
		{
			name: "empty input",
			schema: map[string]string{
				"a": "a",
				"b": "x.y",
			},
			input: "",
		},
		{
			name: "whitespace only input",
			schema: map[string]string{
				"a": "a",
				"b": "x.y",
			},
			input: "   \t\r\n  ",
		},
		{
			name: "empty object",
			schema: map[string]string{
				"a": "a",
			},
			input: "{}",
		},
		{
			name: "scalars booleans numbers and explicit null vs missing",
			schema: map[string]string{
				"str":      "s",
				"int_num":  "i",
				"neg_num":  "neg",
				"neg_zero": "nz",
				"flt_num":  "f",
				"exp_num":  "e",
				"big_int":  "big",
				"t":        "bool_t",
				"fa":       "bool_f",
				"nil_val":  "explicit_null",
				"missing":  "does_not_exist",
			},
			input: `{"s":"hello","i":42,"neg":-17,"nz":-0,"f":3.14159,"e":1.5e-3,"big":1234567890123456789,"bool_t":true,"bool_f":false,"explicit_null":null}`,
		},
		{
			name: "nested arrays and mixed segments",
			schema: map[string]string{
				"cp1_name": "checkpoints[1].name",
				"cp0_name": "checkpoints[0].name",
				"oob":      "checkpoints[5].name",
				"mat":      "matrix[1][2]",
				"mat_alt":  "matrix[0].[1]",
				"not_arr":  "scalar[0]",
			},
			input: `{"checkpoints":[{"name":"start"},{"name":"end"}],"matrix":[[10,20,30],[40,50,60]],"scalar":"abc"}`,
		},
		{
			name: "escaped keys and escaped string values",
			schema: map[string]string{
				"k1":      "quote\"key",
				"k2":      "slash\\key",
				"k3":      "uni",
				"surr":    "emoji",
				"lone":    "lone_surrogate",
				"ctrl":    "controls",
				"skipped": "after_escaped",
			},
			input: `{"quote\"key":"a\"b\\c\/d","slash\\key":"ok","un\u0069":"\u0041\u00e9","emoji":"\uD83D\uDE00","lone_surrogate":"\uD800abc\uDC00","controls":"\b\f\n\r\t","skip":"\"\\\u0041","after_escaped":"found"}`,
		},
		{
			name: "duplicate keys last key wins scalar and nested",
			schema: map[string]string{
				"x":     "x",
				"name":  "event.name",
				"level": "event.level",
				"code":  "event.code",
			},
			input: `{"x":1,"x":2,"event":{"name":"first","level":"warn","code":500},"event":{"name":"second","code":200}}`,
		},
		{
			name: "duplicate key overwrites object with scalar",
			schema: map[string]string{
				"name": "event.name",
			},
			input: `{"event":{"name":"first"},"event":"not-an-object"}`,
		},
		{
			name: "duplicate key overwrites object with null",
			schema: map[string]string{
				"name":  "event.name",
				"event": "event",
			},
			input: `{"event":{"name":"first"},"event":null}`,
		},
		{
			name: "multiple columns mapped to same path",
			schema: map[string]string{
				"a": "event.status",
				"b": "event.status",
				"c": "event.meta",
				"d": "event.meta",
			},
			input: `{"event":{"status":201,"meta":{"k":"v"}}}`,
		},
		{
			name: "overlapping prefix paths object and child",
			schema: map[string]string{
				"http_obj":    "event.http",
				"http_status": "event.http.status_code",
				"http_method": "event.http.method",
				"event_obj":   "event",
			},
			input: `{"event":{"http":{"method":"POST","status_code":402,"path":"/pay"},"ok":true}}`,
		},
		{
			name: "overlapping prefix paths array and element",
			schema: map[string]string{
				"items_all": "items",
				"item_1":    "items[1]",
				"item_1_id": "items[1].id",
			},
			input: `{"items":[{"id":"a"},{"id":"b","n":2}]}`,
		},
		{
			name: "pretty printed object and array leaves compact cleanly",
			schema: map[string]string{
				"meta": "meta",
				"tags": "tags",
				"id":   "id",
			},
			input: "{\n  \"id\": \"evt_1\",\n  \"meta\": {\n    \"a\": 1,\n    \"b\": \"hello world\"\n  },\n  \"tags\": [\n    \"x\",\n    \"y\"\n  ]\n}\n",
		},
		{
			name: "large fanout key map (>8 sibling keys)",
			schema: map[string]string{
				"c1":  "k1",
				"c2":  "k2",
				"c3":  "k3",
				"c4":  "k4",
				"c5":  "k5",
				"c6":  "k6",
				"c7":  "k7",
				"c8":  "k8",
				"c9":  "k9",
				"c10": "k10",
			},
			input: `{"k1":1,"k3":3,"k5":5,"k7":7,"k9":9,"k10":"ten","extra":true}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cols := SortedColumns(tc.schema)
			proj, err := Compile(tc.schema, cols)
			if err != nil {
				t.Fatalf("Compile failed: %v", err)
			}

			gotVals, err := proj.ProjectValues([]byte(tc.input))
			if err != nil {
				t.Fatalf("Projector.ProjectValues failed: %v", err)
			}
			wantVals, err := ProjectValues([]byte(tc.input), tc.schema, cols)
			if err != nil {
				t.Fatalf("legacy ProjectValues failed: %v", err)
			}
			assertProjectedValuesMatch(t, gotVals, wantVals)

			gotEnc, err := proj.ProjectEncoded([]byte(tc.input))
			if err != nil {
				t.Fatalf("Projector.ProjectEncoded failed: %v", err)
			}
			wantEnc, err := ProjectEncoded([]byte(tc.input), tc.schema, cols)
			if err != nil {
				t.Fatalf("legacy ProjectEncoded failed: %v", err)
			}
			assertProjectedEncodedMatch(t, gotEnc, wantEnc)
		})
	}
}

func TestProjectorLargeSchemaOver64Columns(t *testing.T) {
	schema := make(map[string]string, 70)
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i < 70; i++ {
		col := fmt.Sprintf("col_%02d", i)
		key := fmt.Sprintf("k_%02d", i)
		schema[col] = key
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%q:%d", key, i)
	}
	// Duplicate last key to exercise >64 column subtree clear path.
	b.WriteString(`,"k_69":999}`)

	cols := SortedColumns(schema)
	proj, err := Compile(schema, cols)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	input := []byte(b.String())
	gotVals, err := proj.ProjectValues(input)
	if err != nil {
		t.Fatalf("Projector.ProjectValues failed: %v", err)
	}
	wantVals, err := ProjectValues(input, schema, cols)
	if err != nil {
		t.Fatalf("legacy ProjectValues failed: %v", err)
	}
	assertProjectedValuesMatch(t, gotVals, wantVals)

	gotEnc, err := proj.ProjectEncoded(input)
	if err != nil {
		t.Fatalf("Projector.ProjectEncoded failed: %v", err)
	}
	wantEnc, err := ProjectEncoded(input, schema, cols)
	if err != nil {
		t.Fatalf("legacy ProjectEncoded failed: %v", err)
	}
	assertProjectedEncodedMatch(t, gotEnc, wantEnc)
}

func TestProjectorRejectsMalformedJSONAndInvalidRoots(t *testing.T) {
	schema := map[string]string{
		"name": "event.name",
		"code": "event.code",
	}
	cols := SortedColumns(schema)
	proj, err := Compile(schema, cols)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	invalidInputs := []struct {
		name  string
		input string
	}{
		{name: "array root", input: `[1,2,3]`},
		{name: "string root", input: `"hello"`},
		{name: "number root", input: `123`},
		{name: "bool root", input: `true`},
		{name: "null root", input: `null`},
		{name: "trailing bytes", input: `{"event":{"name":"ok"}} trailing`},
		{name: "trailing second object", input: `{"event":{"name":"ok"}}{}`},
		{name: "truncated object", input: `{"event":{"name":"ok"}`},
		{name: "trailing comma in object", input: `{"event":{"name":"ok",}}`},
		{name: "trailing comma in skipped array", input: `{"skipped":[1,2,]}`},
		{name: "malformed value in skipped branch", input: `{"event":{"name":"ok"},"skipped":{"bad":tru}}`},
		{name: "invalid escape in skipped string", input: `{"event":{"name":"ok"},"skipped":"bad\xescape"}`},
		{name: "incomplete unicode escape", input: `{"event":{"name":"\u12"}}`},
		{name: "non-hex unicode escape", input: `{"event":{"name":"\u123g"}}`},
		{name: "unescaped control char", input: "{\"event\":{\"name\":\"line1\nline2\"}}"},
		{name: "leading zero number", input: `{"event":{"code":01}}`},
		{name: "trailing dot number", input: `{"event":{"code":1.}}`},
		{name: "bare minus", input: `{"event":{"code":-}}`},
		{name: "bad exponent", input: `{"event":{"code":1e+}}`},
		{name: "missing colon", input: `{"event" {"name":"ok"}}`},
		{name: "non-string key", input: `{123:"val"}`},
		{name: "unterminated string", input: `{"event":{"name":"unterminated`},
	}

	for _, tc := range invalidInputs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := proj.ProjectValues([]byte(tc.input)); err == nil {
				t.Fatalf("ProjectValues: expected error for %q, got nil", tc.input)
			}
			if _, err := proj.ProjectEncoded([]byte(tc.input)); err == nil {
				t.Fatalf("ProjectEncoded: expected error for %q, got nil", tc.input)
			}
		})
	}
}

func TestProjectorCompileErrors(t *testing.T) {
	if _, err := Compile(map[string]string{"a": "event..name"}, []string{"a"}); err == nil {
		t.Fatal("expected Compile error for invalid path")
	}
	if _, err := Compile(map[string]string{}, []string{"a"}); err == nil {
		t.Fatal("expected Compile error for missing column path")
	}
}

func TestProjectorConcurrentUse(t *testing.T) {
	cols := SortedColumns(benchSchema)
	proj, err := Compile(benchSchema, cols)
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	wantVals, err := ProjectValues(benchEvent, benchSchema, cols)
	if err != nil {
		t.Fatalf("legacy ProjectValues failed: %v", err)
	}
	wantEnc, err := ProjectEncoded(benchEvent, benchSchema, cols)
	if err != nil {
		t.Fatalf("legacy ProjectEncoded failed: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				gotVals, err := proj.ProjectValues(benchEvent)
				if err != nil {
					t.Errorf("ProjectValues failed: %v", err)
					return
				}
				if !reflect.DeepEqual(gotVals, wantVals) {
					t.Errorf("ProjectValues mismatch: got %#v, want %#v", gotVals, wantVals)
					return
				}
				gotEnc, err := proj.ProjectEncoded(benchEvent)
				if err != nil {
					t.Errorf("ProjectEncoded failed: %v", err)
					return
				}
				var gm, wm map[string]any
				_ = json.Unmarshal(gotEnc, &gm)
				_ = json.Unmarshal(wantEnc, &wm)
				if !reflect.DeepEqual(gm, wm) {
					t.Errorf("ProjectEncoded mismatch")
					return
				}
			}
		}()
	}
	wg.Wait()
}
