package core

import (
	"strings"
	"testing"
)

// ingestEnvelopeWithEvents builds a shape-valid envelope whose events array is
// populated with the supplied raw JSON objects.
func ingestEnvelopeWithEvents(events ...string) []byte {
	var b strings.Builder
	b.WriteString(`{"api_version":"v1","source":{"sdk":"loza-go","version":"0.2.0","service":"checkout"},"events":[`)
	for i, event := range events {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(event)
	}
	b.WriteString("]}")
	return []byte(b.String())
}

func TestValidateIngestEnvelopeBytesStrictRejectsEventWithoutName(t *testing.T) {
	envelope := ingestEnvelopeWithEvents(`{"service":"checkout"}`, `{"event":"checkout.request","service":"checkout"}`)

	if err := ValidateIngestEnvelopeBytes(envelope, false); err != nil {
		t.Fatalf("non-strict validation should accept shape-valid envelope: %v", err)
	}
	if err := ValidateIngestEnvelopeBytes(envelope, true); err == nil {
		t.Fatal("strict validation must reject an event with no 'event' field")
	}
}

func TestValidateIngestEnvelopeBytesStrictRejectsEmptyEventName(t *testing.T) {
	for _, event := range []string{
		`{"event":"","service":"checkout"}`,
		`{"event":"   ","service":"checkout"}`,
	} {
		envelope := ingestEnvelopeWithEvents(event)
		if err := ValidateIngestEnvelopeBytes(envelope, true); err == nil {
			t.Fatalf("strict validation must reject an event with a blank 'event' field: %s", event)
		}
	}
}

func TestValidateIngestEnvelopeBytesStrictAcceptsNamedEvents(t *testing.T) {
	envelope := ingestEnvelopeWithEvents(
		`{"schema_version":"v1","event_version":"v1","event_id":"0194f3a8-7d6c-7b5a-8c4d-3e2f1a0b9c8d","timestamp":"2026-01-01T00:00:00.000Z","service":"checkout","event":"checkout.request","kind":"http","level":"info"}`,
		`{"schema_version":"v1","event_version":"v1","event_id":"0194f3a8-7d6c-7b5a-8c4d-3e2f1a0b9c8e","timestamp":"2026-01-01T00:00:00.001Z","service":"checkout","event":"checkout.completed","kind":"event","level":"notice"}`,
	)
	if err := ValidateIngestEnvelopeBytes(envelope, true); err != nil {
		t.Fatalf("strict validation should accept valid canonical events: %v", err)
	}
}

func TestValidateEventBytesStrictRejectsSchemaViolations(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "invalid kind",
			raw:  `{"schema_version":"v1","event_version":"v1","event_id":"0194f3a8-7d6c-7b5a-8c4d-3e2f1a0b9c8d","timestamp":"2026-01-01T00:00:00.000Z","service":"checkout","event":"checkout.request","kind":"bogus_kind"}`,
		},
		{
			name: "invalid level",
			raw:  `{"schema_version":"v1","event_version":"v1","event_id":"0194f3a8-7d6c-7b5a-8c4d-3e2f1a0b9c8d","timestamp":"2026-01-01T00:00:00.000Z","service":"checkout","event":"checkout.request","kind":"event","level":"trace"}`,
		},
		{
			name: "wrong schema_version",
			raw:  `{"schema_version":"v99","event_version":"v1","event_id":"0194f3a8-7d6c-7b5a-8c4d-3e2f1a0b9c8d","timestamp":"2026-01-01T00:00:00.000Z","service":"checkout","event":"checkout.request","kind":"event"}`,
		},
		{
			name: "unknown top-level field",
			raw:  `{"schema_version":"v1","event_version":"v1","event_id":"0194f3a8-7d6c-7b5a-8c4d-3e2f1a0b9c8d","timestamp":"2026-01-01T00:00:00.000Z","service":"checkout","event":"checkout.request","kind":"event","unexpected_root_field":123}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateEventBytes([]byte(tc.raw), true); err == nil {
				t.Fatalf("strict ValidateEventBytes must reject %s", tc.name)
			}
		})
	}
}
