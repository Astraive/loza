package conformance_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	loza "github.com/astraive/loza/sdks/go"
)

type redactionContractFixture struct {
	RedactedValue string   `json:"redacted_value"`
	DefaultKeys   []string `json:"default_keys"`
	KeyMatching   struct {
		DefaultRedactorPositive []string `json:"default_redactor_positive"`
		DefaultRedactorNegative []string `json:"default_redactor_negative"`
		CustomKeyCases          []struct {
			Wanted  []string `json:"wanted"`
			Match   []string `json:"match"`
			NoMatch []string `json:"no_match"`
		} `json:"custom_key_cases"`
	} `json:"key_matching"`
	KeyPatterns struct {
		Patterns        []string       `json:"patterns"`
		Input           map[string]any `json:"input"`
		Expected        map[string]any `json:"expected"`
		InvalidPatterns []string       `json:"invalid_patterns"`
	} `json:"key_patterns"`
	ValuePatterns struct {
		Patterns        []string       `json:"patterns"`
		Input           map[string]any `json:"input"`
		Expected        map[string]any `json:"expected"`
		InvalidPatterns []string       `json:"invalid_patterns"`
	} `json:"value_patterns"`
	Hashing struct {
		EnvVar             string `json:"env_var"`
		Secret             string `json:"secret"`
		Key                string `json:"key"`
		Value              string `json:"value"`
		ExpectedHMACSHA256 string `json:"expected_hmac_sha256"`
		BareSHA256         string `json:"bare_sha256"`
	} `json:"hashing"`
}

func loadRedactionFixture(t *testing.T) redactionContractFixture {
	t.Helper()
	fixturePath := filepath.Join("..", "..", "..", "..", "spec", "fixtures", "redaction", "redaction-contract.json")
	data, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatalf("read redaction fixture %s: %v", fixturePath, err)
	}
	var fixture redactionContractFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("parse redaction fixture: %v", err)
	}
	return fixture
}

func applyRedactorToMap(r loza.Redactor, input map[string]any) map[string]any {
	out := make(map[string]any, len(input))
	for k, v := range input {
		newVal, keep := r.Redact(k, v)
		if !keep {
			continue
		}
		if s, ok := newVal.(string); ok {
			out[k] = s
			continue
		}
		// Unchanged sentinel (noRedactionMarker) leaves original value intact.
		if reflect.TypeOf(newVal) != nil && reflect.TypeOf(newVal).Kind() == reflect.Pointer {
			out[k] = v
		} else {
			out[k] = newVal
		}
	}
	return out
}

func TestRedactionConformanceFixtures(t *testing.T) {
	fixture := loadRedactionFixture(t)

	t.Run("key_matching", func(t *testing.T) {
		r := loza.DefaultRedactor()
		for _, key := range fixture.KeyMatching.DefaultRedactorPositive {
			val, keep := r.Redact(key, "sensitive")
			if !keep || val != fixture.RedactedValue {
				t.Errorf("DefaultRedactor(%q) = (%v, %v), want (%q, true)", key, val, keep, fixture.RedactedValue)
			}
		}
		for _, key := range fixture.KeyMatching.DefaultRedactorNegative {
			val, keep := r.Redact(key, "safe")
			if !keep || val == fixture.RedactedValue {
				t.Errorf("DefaultRedactor(%q) unexpectedly redacted: (%v, %v)", key, val, keep)
			}
		}
		for _, tc := range fixture.KeyMatching.CustomKeyCases {
			cr := loza.RedactKeys(tc.Wanted...)
			for _, key := range tc.Match {
				val, keep := cr.Redact(key, "v")
				if !keep || val != fixture.RedactedValue {
					t.Errorf("RedactKeys(%v)(%q) = (%v, %v), want (%q, true)", tc.Wanted, key, val, keep, fixture.RedactedValue)
				}
			}
			for _, key := range tc.NoMatch {
				val, keep := cr.Redact(key, "v")
				if !keep || val == fixture.RedactedValue {
					t.Errorf("RedactKeys(%v)(%q) unexpectedly matched", tc.Wanted, key)
				}
			}
		}
	})

	t.Run("key_patterns", func(t *testing.T) {
		r, err := loza.TryRedactKeyPatterns(fixture.KeyPatterns.Patterns...)
		if err != nil {
			t.Fatalf("TryRedactKeyPatterns unexpected error: %v", err)
		}
		got := applyRedactorToMap(r, fixture.KeyPatterns.Input)
		if !reflect.DeepEqual(got, fixture.KeyPatterns.Expected) {
			t.Errorf("RedactKeyPatterns mismatch:\ngot:  %#v\nwant: %#v", got, fixture.KeyPatterns.Expected)
		}
		for _, invalid := range fixture.KeyPatterns.InvalidPatterns {
			if _, err := loza.TryRedactKeyPatterns(invalid); err == nil {
				t.Errorf("TryRedactKeyPatterns(%q) expected error, got nil", invalid)
			}
		}
	})

	t.Run("value_patterns", func(t *testing.T) {
		r, err := loza.TryRedactValuePatterns(fixture.ValuePatterns.Patterns...)
		if err != nil {
			t.Fatalf("TryRedactValuePatterns unexpected error: %v", err)
		}
		got := applyRedactorToMap(r, fixture.ValuePatterns.Input)
		if !reflect.DeepEqual(got, fixture.ValuePatterns.Expected) {
			t.Errorf("RedactValuePatterns mismatch:\ngot:  %#v\nwant: %#v", got, fixture.ValuePatterns.Expected)
		}
		for _, invalid := range fixture.ValuePatterns.InvalidPatterns {
			if _, err := loza.TryRedactValuePatterns(invalid); err == nil {
				t.Errorf("TryRedactValuePatterns(%q) expected error, got nil", invalid)
			}
		}
	})

	t.Run("hashing_with_env_secret", func(t *testing.T) {
		t.Setenv(fixture.Hashing.EnvVar, fixture.Hashing.Secret)
		r := loza.HashKeys(fixture.Hashing.Key)
		val, keep := r.Redact(fixture.Hashing.Key, fixture.Hashing.Value)
		if !keep {
			t.Fatal("expected hashed field to be kept")
		}
		got, ok := val.(string)
		if !ok {
			t.Fatalf("expected string digest, got %T", val)
		}
		if got != fixture.Hashing.ExpectedHMACSHA256 {
			t.Errorf("HashKeys digest = %q, want %q", got, fixture.Hashing.ExpectedHMACSHA256)
		}
		if got == fixture.Hashing.BareSHA256 {
			t.Error("HashKeys fell back to bare SHA-256")
		}
		if len(got) != 64 {
			t.Errorf("digest length = %d, want 64", len(got))
		}
	})
}
