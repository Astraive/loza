package core

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

type customPrefixRedactor struct {
	prefix string
}

func (r customPrefixRedactor) Redact(key string, value any) (any, bool) {
	if strings.HasPrefix(key, r.prefix) {
		return "custom-redacted", true
	}
	return value, true
}

func TestEmitWithRedactionAndSecurityNeverMutatesCallerEvent(t *testing.T) {
	sink := &captureSink{}
	cfg := Test()
	cfg.Sinks = []Sink{sink}
	cfg.Redactor = DefaultRedactor()
	cfg.Security = SecurityConfig{
		RedactByDefault: true,
		AllowPII:        false,
		MaxFieldBytes:   12,
		MaxAttrCount:    10,
	}

	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	t.Run("matching event leaves caller event untouched", func(t *testing.T) {
		ev := &Event{
			Event: "cow.mutated",
			Level: LevelInfo,
			Attrs: []Attr{
				String("password", "hunter2"),
				MarkSensitive(String("token", "tok-123")),
				String("long_note", "0123456789abcdef"),
				Group("nested",
					String("secret", "nested-secret"),
					String("long_child", "abcdefghijklmnop"),
					String("clean", "ok"),
				),
				String("visible", "public"),
			},
		}
		before := cloneAttrs(ev.Attrs)

		if err := l.EmitEventWithContext(context.Background(), ev); err != nil {
			t.Fatalf("EmitEventWithContext: %v", err)
		}

		if !reflect.DeepEqual(ev.Attrs, before) {
			t.Fatalf("caller event attrs were mutated:\n  before: %#v\n  after:  %#v", before, ev.Attrs)
		}

		payload := decodePayload(t, sink.last)
		attrs := payload["attrs"].(map[string]any)
		if attrs["password"] != redactedValue {
			t.Fatalf("password = %#v, want %q", attrs["password"], redactedValue)
		}
		if attrs["long_note"] != "0123456789ab" {
			t.Fatalf("long_note = %#v, want %q", attrs["long_note"], "0123456789ab")
		}
		sensitive := attrs["sensitive"].(map[string]any)
		if sensitive["token"] != redactedValue {
			t.Fatalf("sensitive.token = %#v, want %q", sensitive["token"], redactedValue)
		}
		nested := attrs["nested"].(map[string]any)
		if nested["secret"] != redactedValue {
			t.Fatalf("nested.secret = %#v, want %q", nested["secret"], redactedValue)
		}
		if nested["long_child"] != "abcdefghijkl" {
			t.Fatalf("nested.long_child = %#v, want %q", nested["long_child"], "abcdefghijkl")
		}
		if nested["clean"] != "ok" {
			t.Fatalf("nested.clean = %#v, want %q", nested["clean"], "ok")
		}
	})

	t.Run("clean event leaves caller event untouched and emits identically", func(t *testing.T) {
		ev := &Event{
			Event: "cow.clean",
			Level: LevelInfo,
			Attrs: []Attr{
				String("user.id", "u-1"),
				Group("meta", String("env", "prod")),
			},
		}
		before := cloneAttrs(ev.Attrs)

		if err := l.EmitEventWithContext(context.Background(), ev); err != nil {
			t.Fatalf("EmitEventWithContext: %v", err)
		}

		if !reflect.DeepEqual(ev.Attrs, before) {
			t.Fatalf("caller event attrs were mutated:\n  before: %#v\n  after:  %#v", before, ev.Attrs)
		}

		payload := decodePayload(t, sink.last)
		user := payload["user"].(map[string]any)
		if user["id"] != "u-1" {
			t.Fatalf("user.id = %#v, want %q", user["id"], "u-1")
		}
		attrs := payload["attrs"].(map[string]any)
		meta := attrs["meta"].(map[string]any)
		if meta["env"] != "prod" {
			t.Fatalf("meta.env = %#v, want %q", meta["env"], "prod")
		}
	})
}

func TestEmitWithAllRedactorImplementations(t *testing.T) {
	tests := []struct {
		name     string
		redactor Redactor
		attrs    []Attr
		check    func(t *testing.T, attrs map[string]any)
	}{
		{
			name:     "DropKeys matching and clean",
			redactor: DropKeys("drop_me"),
			attrs:    []Attr{String("drop_me", "gone"), String("keep_me", "here")},
			check: func(t *testing.T, attrs map[string]any) {
				if _, exists := attrs["drop_me"]; exists {
					t.Fatalf("expected drop_me to be dropped")
				}
				if attrs["keep_me"] != "here" {
					t.Fatalf("keep_me = %#v, want %q", attrs["keep_me"], "here")
				}
			},
		},
		{
			name:     "HashKeys matching and clean",
			redactor: HashKeys("email"),
			attrs:    []Attr{String("email", "a@b.com"), String("role", "admin")},
			check: func(t *testing.T, attrs map[string]any) {
				if attrs["email"] == "a@b.com" || attrs["email"] == "" {
					t.Fatalf("expected email to be hashed, got %#v", attrs["email"])
				}
				if attrs["role"] != "admin" {
					t.Fatalf("role = %#v, want %q", attrs["role"], "admin")
				}
			},
		},
		{
			name:     "MaskKeys matching and clean",
			redactor: MaskKeys("card"),
			attrs:    []Attr{String("card", "4111111111111111"), String("currency", "USD")},
			check: func(t *testing.T, attrs map[string]any) {
				if attrs["card"] != "41************11" {
					t.Fatalf("card = %#v, want %q", attrs["card"], "41************11")
				}
				if attrs["currency"] != "USD" {
					t.Fatalf("currency = %#v, want %q", attrs["currency"], "USD")
				}
			},
		},
		{
			name:     "RedactPatterns matching and clean",
			redactor: RedactPatterns(`^priv_`),
			attrs:    []Attr{String("priv_key", "abc"), String("pub_key", "xyz")},
			check: func(t *testing.T, attrs map[string]any) {
				if attrs["priv_key"] != redactedValue {
					t.Fatalf("priv_key = %#v, want %q", attrs["priv_key"], redactedValue)
				}
				if attrs["pub_key"] != "xyz" {
					t.Fatalf("pub_key = %#v, want %q", attrs["pub_key"], "xyz")
				}
			},
		},
		{
			name:     "ComposeRedactors matching and clean",
			redactor: ComposeRedactors(DropKeys("drop_me"), MaskKeys("card"), RedactKeys("secret")),
			attrs:    []Attr{String("drop_me", "x"), String("card", "12345678"), String("secret", "s"), String("ok", "v")},
			check: func(t *testing.T, attrs map[string]any) {
				if _, exists := attrs["drop_me"]; exists {
					t.Fatalf("expected drop_me to be dropped")
				}
				if attrs["card"] != "12****78" {
					t.Fatalf("card = %#v, want %q", attrs["card"], "12****78")
				}
				if attrs["secret"] != redactedValue {
					t.Fatalf("secret = %#v, want %q", attrs["secret"], redactedValue)
				}
				if attrs["ok"] != "v" {
					t.Fatalf("ok = %#v, want %q", attrs["ok"], "v")
				}
			},
		},
		{
			name:     "custom Redactor matching and clean",
			redactor: customPrefixRedactor{prefix: "custom_"},
			attrs:    []Attr{String("custom_secret", "abc"), String("normal", "xyz")},
			check: func(t *testing.T, attrs map[string]any) {
				if attrs["custom_secret"] != "custom-redacted" {
					t.Fatalf("custom_secret = %#v, want %q", attrs["custom_secret"], "custom-redacted")
				}
				if attrs["normal"] != "xyz" {
					t.Fatalf("normal = %#v, want %q", attrs["normal"], "xyz")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sink := &captureSink{}
			cfg := Test()
			cfg.Sinks = []Sink{sink}
			cfg.Redactor = tc.redactor
			l, err := New(cfg)
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}

			ev := &Event{Event: "redactor.test", Level: LevelInfo, Attrs: cloneAttrs(tc.attrs)}
			before := cloneAttrs(ev.Attrs)
			if err := l.EmitEventWithContext(context.Background(), ev); err != nil {
				t.Fatalf("emit: %v", err)
			}
			if !reflect.DeepEqual(ev.Attrs, before) {
				t.Fatalf("caller event mutated")
			}
			payload := decodePayload(t, sink.last)
			tc.check(t, payload["attrs"].(map[string]any))

			// Also verify clean event with no matches produces zero mutations and intact output.
			cleanEv := &Event{Event: "redactor.clean", Level: LevelInfo, Attrs: []Attr{String("safe", "value")}}
			if err := l.EmitEventWithContext(context.Background(), cleanEv); err != nil {
				t.Fatalf("emit clean: %v", err)
			}
			cleanPayload := decodePayload(t, sink.last)
			cleanAttrs := cleanPayload["attrs"].(map[string]any)
			if cleanAttrs["safe"] != "value" {
				t.Fatalf("safe = %#v, want %q", cleanAttrs["safe"], "value")
			}
		})
	}
}

func TestCOWSanitizationCleanEventZeroAllocs(t *testing.T) {
	redactor := DefaultRedactor()
	secCfg := SecurityConfig{
		RedactByDefault: true,
		AllowPII:        false,
		MaxFieldBytes:   4096,
		MaxAttrCount:    512,
	}
	attrs := []Attr{
		String("http.method", "POST"),
		String("http.path", "/api/payments"),
		Int("http.status", 200),
		Float64("payment.amount", 99.99),
		Bool("payment.success", true),
	}

	out, mutated := applyRedactorCOW(attrs, redactor)
	if mutated {
		t.Fatal("expected clean attrs not to mutate under redactor")
	}
	out, secMutated := applySecurityCOW(out, secCfg, mutated)
	if secMutated {
		t.Fatal("expected clean attrs not to mutate under security")
	}
	if &out[0] != &attrs[0] {
		t.Fatal("expected clean attrs slice to be reused without copying")
	}
}

func TestCOWSanitizationSingleCopyWhenBothRulesTrigger(t *testing.T) {
	redactor := DefaultRedactor()
	secCfg := SecurityConfig{
		RedactByDefault: true,
		AllowPII:        false,
		MaxFieldBytes:   12,
		MaxAttrCount:    512,
	}
	attrs := []Attr{
		String("password", "hunter2"),
		String("note", "0123456789abcdef"),
	}
	before := cloneAttrs(attrs)

	afterRedact, mutated := applyRedactorCOW(attrs, redactor)
	if !mutated {
		t.Fatal("expected redactor to mutate password")
	}
	afterSec, secMutated := applySecurityCOW(afterRedact, secCfg, mutated)
	if !secMutated {
		t.Fatal("expected security to truncate note")
	}
	if &afterSec[0] != &afterRedact[0] {
		t.Fatal("expected applySecurityCOW to reuse the slice already allocated by applyRedactorCOW")
	}
	if !reflect.DeepEqual(attrs, before) {
		t.Fatal("original attrs slice was mutated")
	}
	if afterSec[0].Value != redactedValue || afterSec[1].Value != "0123456789ab" {
		t.Fatalf("unexpected sanitized attrs: %#v", afterSec)
	}
}
