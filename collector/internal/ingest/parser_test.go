package ingest

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseEventsEmptyEnvelopeYieldsZeroEvents(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{"empty events list", `{"events":[]}`},
		{"api version only", `{"api_version":"v1"}`},
		{"envelope metadata without events", `{"api_version":"v1","source":{"sdk":"loza-go","version":"1.0.0","service":"checkout"}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(tt.body))
			events, err := ParseEvents(req, 1024)
			if err != nil {
				t.Fatalf("parse failed: %v", err)
			}
			if len(events) != 0 {
				t.Fatalf("expected 0 events, got %d: %q", len(events), events)
			}
		})
	}
}

func TestParseEventsEnvelopeWithEventsUnwraps(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"api_version":"v1","events":[{"event":"a"},{"event":"b"}]}`))
	events, err := ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if string(events[0]) != `{"event":"a"}` || string(events[1]) != `{"event":"b"}` {
		t.Fatalf("unexpected events: %q", events)
	}
}

func TestParseEventsPlainObjectStillSingleEvent(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	events, err := ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 1 || string(events[0]) != `{"event":"a"}` {
		t.Fatalf("expected one plain object event, got %q", events)
	}
}

func TestParseEventsOversizedPayloadReturnsSentinel(t *testing.T) {
	req := httptest.NewRequest("POST", "/ingest", strings.NewReader(strings.Repeat("x", 64)))

	events, err := ParseEvents(req, 8)
	if events != nil {
		t.Fatalf("expected no events for oversized payload, got %d", len(events))
	}
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}
}

func TestParseEventsNormalPayloadDoesNotReturnSentinel(t *testing.T) {
	req := httptest.NewRequest("POST", "/ingest", strings.NewReader(`{"event":"small"}`))

	events, err := ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if errors.Is(err, ErrPayloadTooLarge) {
		t.Fatal("unexpected ErrPayloadTooLarge for a small payload")
	}
}

// errReader emits data once, then fails with err on the next Read.
type errReader struct {
	data []byte
	err  error
	sent bool
}

func (r *errReader) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		return copy(p, r.data), nil
	}
	return 0, r.err
}

func TestParseNDJSON(t *testing.T) {
	events, err := ParseNDJSON([]byte("  {\"id\":\"1\"}  \n\n{\"id\":\"2\"}\n"))
	require.NoError(t, err)
	assert.Equal(t, [][]byte{
		[]byte(`{"id":"1"}`),
		[]byte(`{"id":"2"}`),
	}, events)
}

// TestParseNDJSONReaderPropagatesScanError reproduces the reported behavior:
// when Scan stops because of a read error (rather than a clean EOF), the
// scanner error must be returned instead of silently accepting partial lines.
func TestParseNDJSONReaderPropagatesScanError(t *testing.T) {
	wantErr := errors.New("simulated read failure")
	r := &errReader{
		data: []byte("{\"id\":\"1\"}\n"),
		err:  wantErr,
	}

	events, err := parseNDJSONReader(r)
	require.ErrorIs(t, err, wantErr)
	assert.Empty(t, events, "partial results must not be returned on a scan error")
}

func TestParseEventsEnvelopeEdgeCases(t *testing.T) {
	t.Run("null events list yields zero events", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"api_version":"v1","events":null}`))
		events, err := ParseEvents(req, 1024)
		require.NoError(t, err)
		assert.Empty(t, events)
	})

	t.Run("non-array events field falls back to single event object", func(t *testing.T) {
		body := `{"events":"not-an-array","event":"custom"}`
		req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
		events, err := ParseEvents(req, 1024)
		require.NoError(t, err)
		require.Len(t, events, 1)
		assert.Equal(t, body, string(events[0]))
	})

	t.Run("ndjson objects fall back cleanly", func(t *testing.T) {
		body := "{\"event\":\"a\"}\n{\"event\":\"b\"}\n"
		req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
		events, err := ParseEvents(req, 1024)
		require.NoError(t, err)
		assert.Equal(t, [][]byte{[]byte(`{"event":"a"}`), []byte(`{"event":"b"}`)}, events)
	})

	t.Run("invalid json object returns error", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":`))
		_, err := ParseEvents(req, 1024)
		require.Error(t, err)
	})
}

func TestParseEventsNDJSONContentTypeFastPath(t *testing.T) {
	for _, ct := range []string{"application/x-ndjson", "application/ndjson", "application/x-ndjson; charset=utf-8"} {
		t.Run(ct, func(t *testing.T) {
			body := "{\"event\":\"a\"}\n{\"event\":\"b\"}\n"
			req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
			req.Header.Set("Content-Type", ct)
			events, err := ParseEvents(req, 1024)
			require.NoError(t, err)
			require.Len(t, events, 2)
			assert.Equal(t, `{"event":"a"}`, string(events[0]))
			assert.Equal(t, `{"event":"b"}`, string(events[1]))
		})
	}
}

func TestParseEventsNDJSONWithoutContentTypeHeader(t *testing.T) {
	body := "{\"event\":\"a\"}\n{\"event\":\"b\"}\n{\"event\":\"c\"}"
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	events, err := ParseEvents(req, 1024)
	require.NoError(t, err)
	require.Len(t, events, 3)
	assert.Equal(t, `{"event":"a"}`, string(events[0]))
	assert.Equal(t, `{"event":"b"}`, string(events[1]))
	assert.Equal(t, `{"event":"c"}`, string(events[2]))
}

func TestParseEventsPrettyPrintedSingleObjectNotMisclassifiedAsNDJSON(t *testing.T) {
	body := "{\n  \"event\": \"a\",\n  \"nested\": {\n    \"ok\": true\n  }\n}"
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	events, err := ParseEvents(req, 1024)
	require.NoError(t, err)
	require.Len(t, events, 1)
	assert.Equal(t, body, string(events[0]))
}

func TestParseEventsNonArrayEventsFieldFallsBackToSingleEvent(t *testing.T) {
	body := `{"events":"not-an-array","event":"a"}`
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
	events, err := ParseEvents(req, 1024)
	require.NoError(t, err)
	require.Len(t, events, 1)
	assert.Equal(t, body, string(events[0]))
}
