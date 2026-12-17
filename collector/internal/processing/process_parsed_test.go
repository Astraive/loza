package processing

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestProcessParsedSkipsMarshalForUnmodifiedEvent(t *testing.T) {
	sink := &capturingSink{}
	p, err := New(Config{
		ValidateJSONObjects: true,
		Schema: SchemaConfig{
			Mode:          "off",
			SchemaVersion: "v1",
			EventVersion:  "v1",
		},
		Privacy: PrivacyConfig{
			Mode:      "warn",
			Blocklist: []string{"password", "secret"},
		},
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	// Deliberately non-canonical whitespace & key order: if json.Marshal ran,
	// the delivered bytes would be re-sorted and compact.
	raw := []byte(`{ "z_field" : "keep", "schema_version": "v1", "event_version": "v1", "event_id": "evt-1" }`)
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	res := p.ProcessParsed(context.Background(), &ParsedEvent{Raw: raw, Data: payload})
	if !res.Accepted || res.Err != nil {
		t.Fatalf("expected accepted result, got %+v", res)
	}
	delivered := sink.Delivered()
	if len(delivered) != 1 {
		t.Fatalf("expected 1 delivered event, got %d", len(delivered))
	}
	if string(delivered[0]) != string(raw) {
		t.Fatalf("expected unmodified event to bypass json.Marshal:\ngot:  %q\nwant: %q", delivered[0], raw)
	}
}

func TestProcessParsedSchemaWarnModeDefaultsAndRegistryWarnings(t *testing.T) {
	sink := &capturingSink{}
	var warnings []string
	p, err := New(Config{
		ValidateJSONObjects: true,
		Schema: SchemaConfig{
			Mode:          "warn",
			SchemaVersion: "v1",
			EventVersion:  "v1",
			Registry: []SchemaRegistryEntry{
				{
					SchemaVersion:  "v1",
					EventVersion:   "v1",
					RequiredFields: []string{"service"},
				},
			},
		},
		OnSchemaWarn: func(err error) {
			warnings = append(warnings, err.Error())
		},
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	raw := []byte(`{"event_id":"evt-2","event":"order.created"}`)
	res := p.Process(context.Background(), raw)
	if !res.Accepted || res.Err != nil {
		t.Fatalf("expected accepted result, got %+v", res)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], `missing required field "service"`) {
		t.Fatalf("expected registry warning in warn mode, got %v", warnings)
	}
	delivered := sink.Delivered()
	if len(delivered) != 1 {
		t.Fatalf("expected 1 delivered event, got %d", len(delivered))
	}
	var decoded map[string]any
	if err := json.Unmarshal(delivered[0], &decoded); err != nil {
		t.Fatalf("unmarshal delivered: %v", err)
	}
	if decoded["schema_version"] != "v1" || decoded["event_version"] != "v1" {
		t.Fatalf("expected defaulted versions, got %#v", decoded)
	}
}

func TestProcessParsedInPlaceRedactionAllowlistAndAuditLogs(t *testing.T) {
	sink := &capturingSink{}
	var redactedFields []string
	p, err := New(Config{
		ValidateJSONObjects: true,
		Privacy: PrivacyConfig{
			Mode:      "enforce",
			Allowlist: []string{"event_id", "user.email"},
		},
		LogFunc: func(level, message string, fields map[string]any) {
			if message == "pii_redacted" {
				if field, ok := fields["field"].(string); ok {
					redactedFields = append(redactedFields, field)
				}
			}
		},
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	raw := []byte(`{"event_id":"evt-3","user":{"email":"a@b.com","ssn":"123-45-6789"}}`)
	res := p.Process(context.Background(), raw)
	if !res.Accepted || res.Err != nil {
		t.Fatalf("expected accepted result, got %+v", res)
	}
	delivered := sink.Delivered()
	if len(delivered) != 1 {
		t.Fatalf("expected 1 delivered event, got %d", len(delivered))
	}
	var decoded map[string]any
	if err := json.Unmarshal(delivered[0], &decoded); err != nil {
		t.Fatalf("unmarshal delivered: %v", err)
	}
	user, ok := decoded["user"].(map[string]any)
	if !ok {
		t.Fatalf("expected user object to remain a container, got %#v", decoded["user"])
	}
	if user["email"] != "a@b.com" {
		t.Fatalf("expected allowlisted user.email to survive, got %#v", user["email"])
	}
	if user["ssn"] != "[REDACTED]" {
		t.Fatalf("expected user.ssn to be redacted, got %#v", user["ssn"])
	}
	if len(redactedFields) != 1 || redactedFields[0] != "user.ssn" {
		t.Fatalf("expected pii_redacted audit log for user.ssn, got %v", redactedFields)
	}
}
