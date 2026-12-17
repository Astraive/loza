package validation

import "testing"

func TestDecodeJSONObject(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		wantOK bool
	}{
		{name: "simple object", raw: `{"event_id":"e1"}`, wantOK: true},
		{name: "empty object", raw: `{}`, wantOK: true},
		{name: "padded object", raw: "  \n\t{\"a\":1}\n ", wantOK: true},
		{name: "null", raw: `null`, wantOK: false},
		{name: "array", raw: `[1,2]`, wantOK: false},
		{name: "number", raw: `42`, wantOK: false},
		{name: "string", raw: `"hello"`, wantOK: false},
		{name: "truncated object", raw: `{"a":`, wantOK: false},
		{name: "trailing token", raw: `{"a":1}{"b":2}`, wantOK: false},
		{name: "empty input", raw: ``, wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := DecodeJSONObject([]byte(tc.raw))
			if ok != tc.wantOK {
				t.Fatalf("DecodeJSONObject(%q) ok = %v, want %v", tc.raw, ok, tc.wantOK)
			}
			if tc.wantOK && got == nil {
				t.Fatalf("DecodeJSONObject(%q) returned nil map with ok=true", tc.raw)
			}
		})
	}
}

func TestExtractStringPathFromMap(t *testing.T) {
	payload := map[string]any{
		"event_id": "evt-1",
		"count":    42,
		"meta": map[string]any{
			"trace": map[string]any{
				"id": "trace-9",
			},
		},
	}

	if v, ok := ExtractStringPathFromMap(payload, "event_id"); !ok || v != "evt-1" {
		t.Fatalf("got (%q, %v), want (evt-1, true)", v, ok)
	}
	if v, ok := ExtractStringPathFromMap(payload, "meta.trace.id"); !ok || v != "trace-9" {
		t.Fatalf("got (%q, %v), want (trace-9, true)", v, ok)
	}
	if _, ok := ExtractStringPathFromMap(payload, "count"); ok {
		t.Fatalf("expected non-string field to return ok=false")
	}
	if _, ok := ExtractStringPathFromMap(payload, "meta.missing.id"); ok {
		t.Fatalf("expected missing path to return ok=false")
	}
	if _, ok := ExtractStringPathFromMap(nil, "event_id"); ok {
		t.Fatalf("expected nil map to return ok=false")
	}
	if v, ok := ExtractStringPath([]byte(`{"meta":{"id":"x"}}`), "meta.id"); !ok || v != "x" {
		t.Fatalf("ExtractStringPath got (%q, %v), want (x, true)", v, ok)
	}
}
