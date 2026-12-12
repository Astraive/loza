package main

import "testing"

func TestRedactObjectRedactsSecretValuesInArrays(t *testing.T) {
	blocked := map[string]struct{}{}
	payload := map[string]any{
		"tokens": []any{
			"sk-abcdefghijklmnop",
			"not-a-secret",
			map[string]any{"nested": "sk-1111111111111111"},
			[]any{"sk-2222222222222222"},
		},
	}

	if !redactObject(payload, blocked, true) {
		t.Fatal("expected redactObject to report a modification")
	}

	tokens := payload["tokens"].([]any)
	if tokens[0] != "[REDACTED]" {
		t.Fatalf("expected top-level secret in array to be redacted, got %#v", tokens[0])
	}
	if tokens[1] != "not-a-secret" {
		t.Fatalf("expected non-secret array element to remain unchanged, got %#v", tokens[1])
	}
	nested := tokens[2].(map[string]any)
	if nested["nested"] != "[REDACTED]" {
		t.Fatalf("expected secret in map nested in array to be redacted, got %#v", nested["nested"])
	}
	nestedArr := tokens[3].([]any)
	if nestedArr[0] != "[REDACTED]" {
		t.Fatalf("expected secret in nested array to be redacted, got %#v", nestedArr[0])
	}
}

func TestRedactObjectRedactsSecretValuesInMaps(t *testing.T) {
	blocked := map[string]struct{}{}
	payload := map[string]any{
		"api_key": "sk-abcdefghijklmnop",
		"message": "hello world",
	}

	if !redactObject(payload, blocked, true) {
		t.Fatal("expected redactObject to report a modification")
	}
	if payload["api_key"] != "[REDACTED]" {
		t.Fatalf("expected secret map value to be redacted, got %#v", payload["api_key"])
	}
	if payload["message"] != "hello world" {
		t.Fatalf("expected non-secret map value to remain unchanged, got %#v", payload["message"])
	}
}

func TestRedactObjectLeavesSecretsWhenScanDisabled(t *testing.T) {
	blocked := map[string]struct{}{}
	payload := map[string]any{
		"tokens": []any{"sk-abcdefghijklmnop"},
	}

	if redactObject(payload, blocked, false) {
		t.Fatal("expected no modification when secret scanning is disabled")
	}
	tokens := payload["tokens"].([]any)
	if tokens[0] != "sk-abcdefghijklmnop" {
		t.Fatalf("expected secret to remain when scanning disabled, got %#v", tokens[0])
	}
}

func TestEnforcePayloadLimitsFusedTraversal(t *testing.T) {
	t.Run("attr count takes precedence over depth and string length", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.maxAttrCount = 2
		cfg.maxAttrDepth = 2
		cfg.maxStringLength = 3
		state := &collectorState{cfg: cfg}

		payload := map[string]any{
			"a": map[string]any{"b": map[string]any{"c": "toolong"}},
		}
		err := state.enforcePayloadLimits(payload)
		if err == nil || err.Code != "attr_count_exceeded" {
			t.Fatalf("expected attr_count_exceeded, got %+v", err)
		}
	})

	t.Run("depth takes precedence over string length", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.maxAttrCount = 100
		cfg.maxAttrDepth = 2
		cfg.maxStringLength = 3
		state := &collectorState{cfg: cfg}

		payload := map[string]any{
			"a": map[string]any{"b": "toolong"},
		}
		err := state.enforcePayloadLimits(payload)
		if err == nil || err.Code != "attr_depth_exceeded" {
			t.Fatalf("expected attr_depth_exceeded, got %+v", err)
		}
	})

	t.Run("string length reports nested array and map path", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.maxAttrCount = 100
		cfg.maxAttrDepth = 10
		cfg.maxStringLength = 5
		state := &collectorState{cfg: cfg}

		payload := map[string]any{
			"items": []any{
				map[string]any{"desc": "123456"},
			},
		}
		err := state.enforcePayloadLimits(payload)
		if err == nil || err.Code != "string_too_long" {
			t.Fatalf("expected string_too_long, got %+v", err)
		}
		want := "field items[0].desc exceeds max_string_length (6 > 5)"
		if err.Message != want {
			t.Fatalf("message = %q, want %q", err.Message, want)
		}
	})

	t.Run("valid payload allocates zero bytes in inspectPayloadLimits", func(t *testing.T) {
		payload := map[string]any{
			"event_id": "evt_1",
			"user":     map[string]any{"id": "usr_1", "email": "a@b.com"},
			"tags":     []any{"a", "b", map[string]any{"k": "v"}},
		}
		allocs := testing.AllocsPerRun(100, func() {
			stats := inspectPayloadLimits(payload, 1024)
			if stats.hasLongString || stats.fields != 6 || stats.depth != 4 {
				t.Fatalf("unexpected stats: %+v", stats)
			}
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs/op for valid payload in inspectPayloadLimits, got %v", allocs)
		}
	})
}

func TestSetConfigPrecomputesPrivacyBlocklistSet(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.privacyBlocklist = []string{"API-Key", " user.Token "}
	cfg.privacyBlocklistSet = nil

	state := &collectorState{}
	state.setConfig(cfg)

	got := state.config().privacyBlocklistSet
	if _, ok := got["api_key"]; !ok {
		t.Fatalf("expected normalized api_key in precomputed blocklist set, got %#v", got)
	}
	if _, ok := got["user_token"]; !ok {
		t.Fatalf("expected normalized user_token in precomputed blocklist set, got %#v", got)
	}
}
