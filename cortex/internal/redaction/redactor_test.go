package redaction

import (
	"strings"
	"testing"
)

// TestRedactMapFailsClosedForEmptyAndUnknownModes reproduces MASS-0354: a
// zero-value/unknown mode must never disable redaction.
func TestRedactMapFailsClosedForEmptyAndUnknownModes(t *testing.T) {
	cases := []struct {
		name string
		r    *Redactor
	}{
		{"New with empty mode", New("")},
		{"NewStrict with empty mode", NewStrict("")},
		{"NewWithConfig with zero-value config", NewWithConfig(Config{})},
		{"NewWithConfig with unknown mode", NewWithConfig(Config{Mode: Mode("bogus")})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := map[string]interface{}{
				"message":  "contact alice@example.com today",
				"password": "hunter2",
			}

			output := tc.r.RedactMap(input)

			if got, _ := output["message"].(string); strings.Contains(got, "alice@example.com") {
				t.Errorf("email was left unredacted: %q", got)
			}
			if got, _ := output["password"].(string); got != "[REDACTED]" {
				t.Errorf("sensitive field was left unredacted: %q", got)
			}
		})
	}
}

// TestNewWithConfigUnknownModeUsesEnforcePatterns verifies an unknown mode gets
// the full enforce pattern set, including IPs, rather than degrading to
// pass-through.
func TestNewWithConfigUnknownModeUsesEnforcePatterns(t *testing.T) {
	r := NewWithConfig(Config{Mode: Mode("not-a-mode")})

	output := r.RedactMap(map[string]interface{}{"message": "request came from 10.0.0.1"})

	if got, _ := output["message"].(string); strings.Contains(got, "10.0.0.1") {
		t.Errorf("IP was left unredacted: %q", got)
	}
}

// TestConstructorsNormalizeMode pins the fail-closed normalization at
// construction time so callers cannot obtain a bypassing redactor.
func TestConstructorsNormalizeMode(t *testing.T) {
	cases := []struct {
		name string
		r    *Redactor
		want Mode
	}{
		{"New empty", New(""), ModeEnforce},
		{"NewStrict unknown", NewStrict("bogus"), ModeEnforce},
		{"NewWithConfig zero", NewWithConfig(Config{}), ModeEnforce},
		{"NewWithConfig log", NewWithConfig(Config{Mode: ModeLog}), ModeLog},
		{"NewWithConfig disabled", NewWithConfig(Config{Mode: ModeDisabled}), ModeDisabled},
		{"New disabled", New(ModeDisabled), ModeDisabled},
		{"NewStrict disabled", NewStrict(ModeDisabled), ModeDisabled},
		{"New enforce", New(ModeEnforce), ModeEnforce},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.r.mode != tc.want {
				t.Errorf("mode = %q, want %q", tc.r.mode, tc.want)
			}
		})
	}
}

// TestModeLogRemainsObserveOnly ensures the explicit log mode keeps its
// documented detect-and-log (no mutation) behavior.
func TestModeLogRemainsObserveOnly(t *testing.T) {
	r := NewWithConfig(Config{Mode: ModeLog})
	input := map[string]interface{}{"message": "contact bob@example.com"}

	output := r.RedactMap(input)

	if got, _ := output["message"].(string); got != "contact bob@example.com" {
		t.Errorf("log mode should not mutate values, got %q", got)
	}
}

// TestRedactMapZeroValueAndNilReceiver checks defensive behavior for a
// manually constructed zero-value Redactor and a nil receiver.
func TestRedactMapZeroValueAndNilReceiver(t *testing.T) {
	input := map[string]interface{}{"password": "hunter2"}

	if got, _ := (&Redactor{}).RedactMap(input)["password"].(string); got != "[REDACTED]" {
		t.Errorf("zero-value redactor left sensitive field unredacted: %q", got)
	}

	var nilRedactor *Redactor
	if got := nilRedactor.RedactMap(input); got == nil {
		t.Error("nil receiver should return the input map")
	}
}

// Regression: blocklist entries containing uppercase characters must still
// match the lowercased key in redactString. Previously entries were appended
// verbatim, so "ApiKey"/"CreditCard" could never match and the field was never
// detected or redacted.
func TestNewWithConfigNormalizesBlocklist(t *testing.T) {
	r := NewWithConfig(Config{
		Mode:      ModeEnforce,
		Blocklist: []string{"ApiKey", "CreditCard"},
	})

	tests := []struct {
		name  string
		key   string
		value string
		want  string
	}{
		{"mixed-case blocklist entry matches lowercased key", "X-ApiKey", "topsecret", "[REDACTED]"},
		{"uppercase blocklist entry matches lowercased key", "CreditCard", "carddata", "[REDACTED]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := r.redactString(tt.key, tt.value); got != tt.want {
				t.Fatalf("redactString(%q, %q) = %q, want %q", tt.key, tt.value, got, tt.want)
			}
		})
	}
}

func TestNewWithConfigNormalizesBlocklistViaRedactMap(t *testing.T) {
	r := NewWithConfig(Config{
		Mode:      ModeEnforce,
		Blocklist: []string{"ApiKey"},
	})

	data := map[string]interface{}{
		"X-ApiKey": "topsecret",
		"name":     "harmless",
	}
	got := r.RedactMap(data)

	if got["X-ApiKey"] != "[REDACTED]" {
		t.Fatalf("blocklisted key not redacted: got %q", got["X-ApiKey"])
	}
	if got["name"] != "harmless" {
		t.Fatalf("unrelated key was modified: got %q", got["name"])
	}
}

// Normalization must not mutate the caller's Config slice.
func TestNewWithConfigDoesNotMutateBlocklist(t *testing.T) {
	blocklist := []string{"ApiKey"}
	NewWithConfig(Config{Mode: ModeEnforce, Blocklist: blocklist})

	if blocklist[0] != "ApiKey" {
		t.Fatalf("caller blocklist was mutated: got %q, want %q", blocklist[0], "ApiKey")
	}
}

func TestRedactMultiPatternString(t *testing.T) {
	r := NewWithConfig(Config{Mode: ModeEnforce})
	input := "user alice@example.com from 10.20.30.40 ssn 123-45-6789 card 4111-2222-3333-4444 phone:555-123-4567"

	got := r.RedactString("message", input)

	for _, leaked := range []string{"alice@example.com", "10.20.30.40", "123-45-6789", "4111-2222-3333-4444", "555-123-4567"} {
		if strings.Contains(got, leaked) {
			t.Errorf("expected %q to be redacted in %q", leaked, got)
		}
	}
	want := "user [REDACTED] from [REDACTED] ssn [REDACTED] card [REDACTED] phone:[REDACTED]"
	if got != want {
		t.Errorf("RedactString() = %q, want %q", got, want)
	}

	mapped := r.RedactMap(map[string]interface{}{"message": input})
	if mapped["message"] != want {
		t.Errorf("RedactMap()[\"message\"] = %q, want %q", mapped["message"], want)
	}
}

func TestModeDisabledPassThrough(t *testing.T) {
	cases := []struct {
		name string
		r    *Redactor
	}{
		{"New disabled", New(ModeDisabled)},
		{"NewStrict disabled", NewStrict(ModeDisabled)},
		{"NewWithConfig disabled", NewWithConfig(Config{Mode: ModeDisabled, Blocklist: []string{"custom_secret"}})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := map[string]interface{}{
				"email":         "alice@example.com",
				"password":      "hunter2",
				"custom_secret": "top-secret",
				"message":       "contact alice@example.com from 10.0.0.1",
			}

			out := tc.r.RedactMap(input)
			for k, want := range input {
				if out[k] != want {
					t.Errorf("RedactMap()[%q] = %q, want %q", k, out[k], want)
				}
			}

			if got := tc.r.RedactString("password", "hunter2"); got != "hunter2" {
				t.Errorf("RedactString sensitive key = %q, want %q", got, "hunter2")
			}
			if got := tc.r.RedactString("message", "alice@example.com 10.0.0.1"); got != "alice@example.com 10.0.0.1" {
				t.Errorf("RedactString pattern = %q, want unchanged", got)
			}
		})
	}
}

func TestRedactStringEdgeCases(t *testing.T) {
	var nilRedactor *Redactor
	if got := nilRedactor.RedactString("password", "hunter2"); got != "hunter2" {
		t.Errorf("nil receiver RedactString = %q, want %q", got, "hunter2")
	}

	if got := (&Redactor{}).RedactString("password", "hunter2"); got != "[REDACTED]" {
		t.Errorf("zero-value receiver RedactString = %q, want [REDACTED]", got)
	}

	logRedactor := NewWithConfig(Config{Mode: ModeLog})
	msg := "contact bob@example.com ssn 123-45-6789"
	if got := logRedactor.RedactString("message", msg); got != msg {
		t.Errorf("ModeLog RedactString = %q, want %q", got, msg)
	}
	if got := logRedactor.RedactString("password", "hunter2"); got != "hunter2" {
		t.Errorf("ModeLog RedactString sensitive key = %q, want %q", got, "hunter2")
	}
}

func TestRedactMapPreservesNilMap(t *testing.T) {
	r := NewWithConfig(Config{Mode: ModeEnforce})
	if got := r.RedactMap(nil); got != nil {
		t.Errorf("RedactMap(nil) = %#v, want nil", got)
	}
}

func TestAllowlistTakesPrecedenceOverBlocklistAndSensitiveKeys(t *testing.T) {
	r := NewWithConfig(Config{
		Mode:      ModeEnforce,
		Allowlist: []string{"User_Email", "Custom_Token"},
		Blocklist: []string{"custom_token"},
	})

	if got := r.RedactString("user_email", "alice@example.com"); got != "alice@example.com" {
		t.Errorf("allowlisted sensitive key was redacted: got %q", got)
	}
	if got := r.RedactString("custom_token", "tok_12345"); got != "tok_12345" {
		t.Errorf("allowlisted blocklist key was redacted: got %q", got)
	}
	if got := r.RedactString("other_token", "tok_12345"); got != "[REDACTED]" {
		t.Errorf("non-allowlisted sensitive key was not redacted: got %q", got)
	}
}

func TestRedactStringPatternBoundaries(t *testing.T) {
	r := NewStrict(ModeEnforce)

	tests := []struct {
		name  string
		value string
		want  string
	}{
		{"clean lowercase", "checkout-service", "checkout-service"},
		{"empty value", "", ""},
		{"minimal IPv4", "host 1.1.1.1 ok", "host [REDACTED] ok"},
		{"email without digits", "a@b.co", "[REDACTED]"},
		{"ssn", "123-45-6789", "[REDACTED]"},
		{"compact 10-digit phone", "5551234567", "[REDACTED]"},
		{"compact 16-digit card", "4111222233334444", "[REDACTED]"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := r.RedactString("message", tc.value); got != tc.want {
				t.Errorf("RedactString(%q) = %q, want %q", tc.value, got, tc.want)
			}
		})
	}
}

func TestRedactStringZeroAllocationsForCleanInput(t *testing.T) {
	r := NewWithConfig(Config{
		Mode:      ModeEnforce,
		Blocklist: []string{"custom_secret", "session_id"},
	})
	allocs := testing.AllocsPerRun(1000, func() {
		_ = r.redactString("service", "checkout-api")
	})
	if allocs != 0 {
		t.Fatalf("redactString allocated %.2f times/call for clean input, want 0", allocs)
	}
}

func BenchmarkRedactStringClean(b *testing.B) {
	r := NewWithConfig(Config{
		Mode:      ModeEnforce,
		Blocklist: []string{"custom_secret", "session_id"},
	})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = r.redactString("service", "checkout-api")
	}
}

func BenchmarkRedactStringWithPII(b *testing.B) {
	r := NewWithConfig(Config{Mode: ModeEnforce})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = r.redactString("message", "contact alice@example.com from 10.0.0.1")
	}
}
