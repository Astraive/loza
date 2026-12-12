package projection

import (
	"bytes"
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

// legacyProjectValues preserves the original DecodeObject + ExtractPath behavior for differential testing.
func legacyProjectValues(encoded []byte, schema map[string]string, columns []string) ([]any, error) {
	doc, err := DecodeObject(encoded)
	if err != nil {
		return nil, err
	}
	out := make([]any, 0, len(columns))
	for _, col := range columns {
		path := schema[col]
		v, ok := ExtractPath(doc, path)
		if !ok {
			out = append(out, nil)
			continue
		}
		out = append(out, normalizeValue(v))
	}
	return out, nil
}

// legacyProjectEncoded preserves the original DecodeObject + ExtractPath + json.Marshal behavior.
func legacyProjectEncoded(encoded []byte, schema map[string]string, columns []string) ([]byte, error) {
	doc, err := DecodeObject(encoded)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(columns))
	for _, col := range columns {
		path := schema[col]
		v, ok := ExtractPath(doc, path)
		if !ok {
			continue
		}
		out[col] = v
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 || b[len(b)-1] != '\n' {
		b = append(b, '\n')
	}
	return b, nil
}

func TestProjectorDifferentialAgainstLegacy(t *testing.T) {
	cases := []struct {
		name    string
		schema  map[string]string
		payload string
	}{
		{
			name:    "benchEvent",
			schema:  benchSchema,
			payload: string(benchEvent),
		},
		{
			name: "nested_objects_and_arrays",
			schema: map[string]string{
				"first":    "items[0].name",
				"second":   "items[2].val",
				"oob":      "items[9].name",
				"mat01":    "matrix[0][1]",
				"mat10":    "matrix[1].[0]",
				"deep":     "a.b.c.d",
				"missing":  "no.such.path",
				"compound": "items[1]",
				"obj":      "meta",
			},
			payload: `{"items":[{"name":"a"},{"z":1,"a":2,"z":3},{"val":42}],"matrix":[[10,20],[30,40]],"a":{"b":{"c":{"d":true}}},"meta":{"b":"two","a":"one"},"extra":{"nested":[1,2,3]}}`,
		},
		{
			name: "escaped_strings_surrogates_and_html",
			schema: map[string]string{
				"esc":       "esc",
				"surrogate": "surrogate",
				"lone":      "lone",
				"html":      "html",
				"sep":       "sep",
				"unicode":   "unicode",
				"esckey":    "ab",
			},
			payload: `{"esc":"line1\n\t\"\\\/\b\f\r\u0041","surrogate":"\uD83D\uDE00","lone":"\uD800","html":"<script>&</script>","sep":"\u2028\u2029","unicode":"héllo 世界","a\u0062":"matched_escaped_key"}`,
		},
		{
			name: "numbers_booleans_and_nulls",
			schema: map[string]string{
				"zero":      "zero",
				"negzero":   "negzero",
				"int":       "int",
				"negint":    "negint",
				"bigint":    "bigint",
				"float":     "float",
				"dotzero":   "dotzero",
				"sci":       "sci",
				"small":     "small",
				"verysmall": "verysmall",
				"huge":      "huge",
				"t":         "t",
				"f":         "f",
				"n":         "n",
				"miss":      "miss",
			},
			payload: `{"zero":0,"negzero":-0,"int":402,"negint":-999,"bigint":1234567890123456789,"float":1.50,"dotzero":1.0,"sci":1e2,"small":1e-7,"verysmall":1e-12,"huge":1e22,"t":true,"f":false,"n":null}`,
		},
		{
			name: "duplicate_keys_last_write_wins",
			schema: map[string]string{
				"top":  "a",
				"nx":   "nested.x",
				"ny":   "nested.y",
				"nz":   "nested.z",
				"sub":  "replaced.k",
				"repl": "replaced",
			},
			payload: `{"a":1,"a":2,"nested":{"x":10,"y":20},"nested":{"x":30,"z":40},"replaced":{"k":"old"},"replaced":null}`,
		},
		{
			name: "overlapping_parent_and_child_and_aliased_columns",
			schema: map[string]string{
				"parent": "a",
				"child":  "a.x",
				"alias1": "a.x",
				"alias2": "a.x",
			},
			payload: `{"a":{"y":2,"x":"hello"}}`,
		},
		{
			name:    "empty_payload",
			schema:  benchSchema,
			payload: "",
		},
		{
			name:    "whitespace_only_payload",
			schema:  benchSchema,
			payload: "  \t\r\n  ",
		},
		{
			name:    "top_level_null",
			schema:  benchSchema,
			payload: "null",
		},
		{
			name:    "top_level_null_with_whitespace",
			schema:  benchSchema,
			payload: " \n null \t ",
		},
		{
			name:    "empty_object",
			schema:  benchSchema,
			payload: "{}",
		},
		{
			name: "pretty_printed_whitespace",
			schema: map[string]string{
				"a": "a.b",
				"c": "arr[1]",
			},
			payload: "{\n  \"a\" : {\n    \"b\" : \"ok\"\n  } ,\n  \"arr\" : [ 1 , 2 , 3 ]\n}\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cols := SortedColumns(tc.schema)
			proj, err := NewProjector(tc.schema)
			if err != nil {
				t.Fatalf("NewProjector failed: %v", err)
			}

			wantVals, err := legacyProjectValues([]byte(tc.payload), tc.schema, cols)
			if err != nil {
				t.Fatalf("legacyProjectValues failed: %v", err)
			}
			gotVals, err := proj.ProjectValues([]byte(tc.payload))
			if err != nil {
				t.Fatalf("Projector.ProjectValues failed: %v", err)
			}
			if !reflect.DeepEqual(gotVals, wantVals) {
				t.Fatalf("Projector.ProjectValues mismatch:\n got: %#v\nwant: %#v", gotVals, wantVals)
			}

			gotPkgVals, err := ProjectValues([]byte(tc.payload), tc.schema, cols)
			if err != nil {
				t.Fatalf("ProjectValues failed: %v", err)
			}
			if !reflect.DeepEqual(gotPkgVals, wantVals) {
				t.Fatalf("ProjectValues mismatch:\n got: %#v\nwant: %#v", gotPkgVals, wantVals)
			}

			wantEnc, err := legacyProjectEncoded([]byte(tc.payload), tc.schema, cols)
			if err != nil {
				t.Fatalf("legacyProjectEncoded failed: %v", err)
			}
			gotEnc, err := proj.ProjectEncoded([]byte(tc.payload))
			if err != nil {
				t.Fatalf("Projector.ProjectEncoded failed: %v", err)
			}
			if !bytes.Equal(gotEnc, wantEnc) {
				t.Fatalf("Projector.ProjectEncoded mismatch:\n got: %q\nwant: %q", string(gotEnc), string(wantEnc))
			}

			gotPkgEnc, err := ProjectEncoded([]byte(tc.payload), tc.schema, cols)
			if err != nil {
				t.Fatalf("ProjectEncoded failed: %v", err)
			}
			if !bytes.Equal(gotPkgEnc, wantEnc) {
				t.Fatalf("ProjectEncoded mismatch:\n got: %q\nwant: %q", string(gotPkgEnc), string(wantEnc))
			}
		})
	}
}

func TestProjectorLargeSchemaExceedsStackSlots(t *testing.T) {
	schema := make(map[string]string, 24)
	var b strings.Builder
	b.WriteByte('{')
	for i := 0; i < 24; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		col := fmt.Sprintf("col_%02d", i)
		key := fmt.Sprintf("k_%02d", i)
		schema[col] = key
		fmt.Fprintf(&b, "%q:%q", key, fmt.Sprintf("val_%02d", i))
	}
	b.WriteByte('}')
	payload := []byte(b.String())

	cols := SortedColumns(schema)
	proj, err := NewProjector(schema)
	if err != nil {
		t.Fatalf("NewProjector failed: %v", err)
	}
	wantVals, _ := legacyProjectValues(payload, schema, cols)
	gotVals, err := proj.ProjectValues(payload)
	if err != nil {
		t.Fatalf("ProjectValues failed: %v", err)
	}
	if !reflect.DeepEqual(gotVals, wantVals) {
		t.Fatalf("mismatch:\n got: %#v\nwant: %#v", gotVals, wantVals)
	}

	wantEnc, _ := legacyProjectEncoded(payload, schema, cols)
	gotEnc, err := proj.ProjectEncoded(payload)
	if err != nil {
		t.Fatalf("ProjectEncoded failed: %v", err)
	}
	if !bytes.Equal(gotEnc, wantEnc) {
		t.Fatalf("encoded mismatch:\n got: %q\nwant: %q", gotEnc, wantEnc)
	}
}

func TestProjectorRejectsMalformedJSON(t *testing.T) {
	proj, err := NewProjector(map[string]string{"a": "a", "b": "nested.b"})
	if err != nil {
		t.Fatalf("NewProjector failed: %v", err)
	}

	malformed := []string{
		`[]`,
		`[1,2,3]`,
		`"string"`,
		`123`,
		`true`,
		`false`,
		`{} {}`,
		`null true`,
		`{"a":1} trailing`,
		`{"a":1,}`,
		`{"a":1`,
		`{"a":}`,
		`{1:"a"}`,
		`{"a" 1}`,
		`{"a":1 "b":2}`,
		`{"unprojected": [1, 2,]}`,
		`{"unprojected": tru}`,
		`{"unprojected": fals}`,
		`{"unprojected": nul}`,
		`{"unprojected": 01}`,
		`{"unprojected": 1.}`,
		`{"unprojected": 1e}`,
		`{"unprojected": 1e+}`,
		`{"unprojected": -}`,
		`{"unprojected": "unterminated`,
		`{"unprojected": "\x"}`,
		`{"unprojected": "\u123g"}`,
		"{\"unprojected\": \"ctrl\x01char\"}",
		`{"a": 1e999}`,
	}

	for _, payload := range malformed {
		if _, err := proj.ProjectValues([]byte(payload)); err == nil {
			t.Errorf("ProjectValues expected error for malformed payload %q, got nil", payload)
		}
		if _, err := proj.ProjectEncoded([]byte(payload)); err == nil {
			t.Errorf("ProjectEncoded expected error for malformed payload %q, got nil", payload)
		}
	}
}

func TestNewProjectorRejectsInvalidPath(t *testing.T) {
	if _, err := NewProjector(map[string]string{"bad": "a..b"}); err == nil {
		t.Fatal("expected NewProjector to reject invalid path")
	}
}

func TestPackageProjectValuesRespectsSchemaMutation(t *testing.T) {
	schema := map[string]string{"x": "a"}
	cols := []string{"x"}
	payload := []byte(`{"a":"first","b":"second"}`)

	got1, err := ProjectValues(payload, schema, cols)
	if err != nil || len(got1) != 1 || got1[0] != "first" {
		t.Fatalf("unexpected first result: %v, %v", got1, err)
	}
	schema["x"] = "b"
	got2, err := ProjectValues(payload, schema, cols)
	if err != nil || len(got2) != 1 || got2[0] != "second" {
		t.Fatalf("unexpected second result after schema mutation: %v, %v", got2, err)
	}
}

func TestProjectorConcurrentSafety(t *testing.T) {
	proj, err := NewProjector(benchSchema)
	if err != nil {
		t.Fatalf("NewProjector failed: %v", err)
	}
	wantVals, _ := legacyProjectValues(benchEvent, benchSchema, SortedColumns(benchSchema))
	wantEnc, _ := legacyProjectEncoded(benchEvent, benchSchema, SortedColumns(benchSchema))

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				vals, err := proj.ProjectValues(benchEvent)
				if err != nil {
					t.Errorf("ProjectValues error: %v", err)
					return
				}
				if !reflect.DeepEqual(vals, wantVals) {
					t.Errorf("ProjectValues mismatch")
					return
				}
				enc, err := proj.ProjectEncoded(benchEvent)
				if err != nil {
					t.Errorf("ProjectEncoded error: %v", err)
					return
				}
				if !bytes.Equal(enc, wantEnc) {
					t.Errorf("ProjectEncoded mismatch")
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestProjectorAllocationRegression(t *testing.T) {
	proj, err := NewProjector(benchSchema)
	if err != nil {
		t.Fatalf("NewProjector failed: %v", err)
	}

	valAllocs := testing.AllocsPerRun(100, func() {
		vals, err := proj.ProjectValues(benchEvent)
		if err != nil || len(vals) != len(benchSchema) {
			t.Fatalf("unexpected ProjectValues result: %v, %v", vals, err)
		}
	})
	if valAllocs >= 15 {
		t.Fatalf("Projector.ProjectValues allocated %.1f allocs/op, want < 15", valAllocs)
	}

	encAllocs := testing.AllocsPerRun(100, func() {
		enc, err := proj.ProjectEncoded(benchEvent)
		if err != nil || len(enc) == 0 {
			t.Fatalf("unexpected ProjectEncoded result: %q, %v", enc, err)
		}
	})
	if encAllocs > 3 {
		t.Fatalf("Projector.ProjectEncoded allocated %.1f allocs/op, want <= 3", encAllocs)
	}
}
