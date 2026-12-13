package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// TestHandleReplayRejectsUnsupportedFilter guards against the replay endpoint
// accepting unknown or malformed filter fields and silently discarding them.
func TestHandleReplayRejectsUnsupportedFilter(t *testing.T) {
	state := newTestCollectorState()

	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "unknown string field", body: `{"events":[{"service":"checkout"}],"filter":"unknown_field=checkout"}`},
		{name: "malformed expression", body: `{"events":[{"service":"checkout"}],"filter":"service"}`},
		{name: "unknown object field", body: `{"events":[{"service":"checkout"}],"filter":{"bogus":"1"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader([]byte(tc.body)))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			state.handleReplay(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for unsupported filter, got %d: %s", rec.Code, rec.Body.String())
			}

			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp["error"] != "unsupported_filter" {
				t.Fatalf("error = %v, want %q", resp["error"], "unsupported_filter")
			}
		})
	}
}

func TestHandleReplayStructuredFilter(t *testing.T) {
	sink := &fakeSink{}
	state := newTestCollectorState()
	state.ingestSink = sink

	body := []byte(`{"events":[{"event_id":"e1","service":"checkout","event":"order.created"},{"event_id":"e2","service":"billing","event":"invoice.paid"}],"filter":"service=checkout"}`)
	req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	state.handleReplay(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["accepted"] != float64(1) || resp["matched"] != float64(1) {
		t.Fatalf("unexpected replay response: %#v", resp)
	}
	if len(sink.events) != 1 || !bytes.Contains(sink.events[0], []byte(`"e1"`)) {
		t.Fatalf("expected only checkout event e1 to be replayed, got %d events", len(sink.events))
	}
}

// TestHandleReplayAllowsEmptyFilter confirms requests without a meaningful
// filter are not rejected by the new validation and still reach event checks.
func TestHandleReplayAllowsEmptyFilter(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "absent filter", body: `{"events":[]}`},
		{name: "explicit empty filter", body: `{"events":[],"filter":""}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := newTestCollectorState()
			req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader([]byte(tt.body)))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			state.handleReplay(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
			}
			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp["error"] != "empty_events" {
				t.Fatalf("error = %v, want %q (filter validation must not reject)", resp["error"], "empty_events")
			}
		})
	}
}

func makeReplayRequestBody(t *testing.T, rawEvents ...string) []byte {
	t.Helper()
	events := make([][]byte, len(rawEvents))
	for i, s := range rawEvents {
		events[i] = []byte(s)
	}
	b, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		t.Fatalf("marshal replay body: %v", err)
	}
	return b
}

func TestHandleReplayStructuredOutcomes(t *testing.T) {
	validEvent := `{"event_id":"evt-1","timestamp":"2026-08-24T00:00:00Z","service":"checkout","event":"order.created"}`
	validEvent2 := `{"event_id":"evt-2","timestamp":"2026-08-24T00:00:01Z","service":"checkout","event":"order.paid"}`
	invalidEvent := `not-json`

	t.Run("sink failure returns 503 with rejected count", func(t *testing.T) {
		state := newTestCollectorState()
		state.ingestSink = errSink{err: errors.New("sink down")}

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, validEvent)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(0) || resp["rejected"] != float64(1) || resp["invalid"] != float64(0) || resp["replayed"] != float64(1) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("spool failure returns 503 with rejected count", func(t *testing.T) {
		state := newTestCollectorState()
		state.cfg.reliabilityMode = "spool"
		state.spoolFile = nil

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, validEvent)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(0) || resp["rejected"] != float64(1) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("processor init failure returns 503", func(t *testing.T) {
		state := newTestCollectorState()
		state.cfg.reliabilityMode = "direct"
		state.ingestSink = nil

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, validEvent)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("all invalid returns 400", func(t *testing.T) {
		state := newTestCollectorState()
		state.ingestSink = &fakeSink{}

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, invalidEvent)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(0) || resp["invalid"] != float64(1) || resp["rejected"] != float64(0) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("partial valid and invalid returns 207", func(t *testing.T) {
		state := newTestCollectorState()
		state.ingestSink = &fakeSink{}

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, validEvent, invalidEvent)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(1) || resp["invalid"] != float64(1) || resp["rejected"] != float64(0) || resp["replayed"] != float64(2) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("partial accepted and sink failure returns 207", func(t *testing.T) {
		state := newTestCollectorState()
		state.ingestSink = &failAfterNSink{succeedCount: 1, err: errors.New("sink error")}

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, validEvent, validEvent2)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(1) || resp["rejected"] != float64(1) || resp["invalid"] != float64(0) || resp["replayed"] != float64(2) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("full success returns 202", func(t *testing.T) {
		state := newTestCollectorState()
		state.ingestSink = &fakeSink{}

		req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(makeReplayRequestBody(t, validEvent)))
		rec := httptest.NewRecorder()
		state.handleReplay(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(1) || resp["rejected"] != float64(0) || resp["invalid"] != float64(0) || resp["replayed"] != float64(1) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})
}

func TestHandleDLQReplayStructuredOutcomes(t *testing.T) {
	validEvent := `{"event_id":"evt-dlq-1","timestamp":"2026-08-24T00:00:00Z","service":"checkout","event":"order.created"}`

	writeDLQ := func(t *testing.T, lines ...string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "dlq.ndjson")
		content := ""
		for _, line := range lines {
			content += line + "\n"
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("write dlq: %v", err)
		}
		return path
	}

	t.Run("handleDLQReplay sink failure returns 503", func(t *testing.T) {
		recLine, _ := json.Marshal(map[string]any{"dlq_id": "dlq_1", "raw_event": validEvent})
		state := newTestCollectorState()
		state.cfg.dlqPath = writeDLQ(t, string(recLine))
		state.ingestSink = &fakeSink{fail: true}

		req := httptest.NewRequest(http.MethodPost, "/dlq/dlq_1/replay", nil)
		req.SetPathValue("id", "dlq_1")
		rec := httptest.NewRecorder()
		state.handleDLQReplay(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(0) || resp["rejected"] != float64(1) || resp["replayed"] != float64(1) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("handleDLQReplayAll sink failure returns 503", func(t *testing.T) {
		rec1, _ := json.Marshal(map[string]any{"dlq_id": "dlq_1", "raw_event": validEvent})
		rec2, _ := json.Marshal(map[string]any{"dlq_id": "dlq_2", "raw_event": validEvent})
		state := newTestCollectorState()
		state.cfg.dlqPath = writeDLQ(t, string(rec1), string(rec2))
		state.ingestSink = &fakeSink{fail: true}

		req := httptest.NewRequest(http.MethodPost, "/dlq/replay-all", nil)
		rec := httptest.NewRecorder()
		state.handleDLQReplayAll(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(0) || resp["rejected"] != float64(2) || resp["invalid"] != float64(0) || resp["replayed"] != float64(2) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})

	t.Run("handleDLQReplayAll partial valid and invalid returns 207", func(t *testing.T) {
		rec1, _ := json.Marshal(map[string]any{"dlq_id": "dlq_1", "raw_event": validEvent})
		rec2, _ := json.Marshal(map[string]any{"dlq_id": "dlq_2", "raw_event": "not-json"})
		state := newTestCollectorState()
		state.cfg.dlqPath = writeDLQ(t, string(rec1), string(rec2))
		state.ingestSink = &fakeSink{}

		req := httptest.NewRequest(http.MethodPost, "/dlq/replay-all", nil)
		rec := httptest.NewRecorder()
		state.handleDLQReplayAll(rec, req)

		if rec.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d body=%s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["accepted"] != float64(1) || resp["invalid"] != float64(1) || resp["rejected"] != float64(0) || resp["replayed"] != float64(2) {
			t.Fatalf("unexpected response counts: %v", resp)
		}
	})
}

func TestHandleStatusIncludesNestedFieldsAndSinkCounters(t *testing.T) {
	state := newTestCollectorState()
	state.ingestSink = &fakeSink{}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	state.metrics.eventsAccepted.Store(42)
	state.metrics.eventsRejected.Store(3)
	state.metrics.eventsInvalid.Store(1)
	state.metrics.eventsDeduped.Store(2)
	state.metrics.sinkWriteErrors.Store(5)

	rec := httptest.NewRecorder()
	state.handleStatus(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode status: %v", err)
	}

	ingestObj, ok := payload["ingest"].(map[string]any)
	if !ok || ingestObj["accepted"] != float64(42) || ingestObj["rejected"] != float64(3) {
		t.Fatalf("unexpected ingest object: %#v", payload["ingest"])
	}
	if _, ok := payload["queue"].(map[string]any); !ok {
		t.Fatalf("missing queue object: %#v", payload)
	}
	if _, ok := payload["inflight"].(map[string]any); !ok {
		t.Fatalf("missing inflight object: %#v", payload)
	}
	if _, ok := payload["limits"].(map[string]any); !ok {
		t.Fatalf("missing limits object: %#v", payload)
	}

	sinks, ok := payload["sinks"].([]any)
	if !ok || len(sinks) != 1 {
		t.Fatalf("expected 1 sink in /status, got %#v", payload["sinks"])
	}
	sink, ok := sinks[0].(map[string]any)
	if !ok {
		t.Fatalf("unexpected sink entry: %#v", sinks[0])
	}
	if sink["name"] != "primary" {
		t.Fatalf("sink name = %v, want primary", sink["name"])
	}
	if sink["events_written"] != float64(42) {
		t.Fatalf("sink events_written = %v, want 42", sink["events_written"])
	}
	if sink["errors"] != float64(5) {
		t.Fatalf("sink errors = %v, want 5", sink["errors"])
	}
}

func TestHandleSinksIncludesNumericCounters(t *testing.T) {
	state := newTestCollectorState()
	state.ingestSink = &fakeSink{}
	state.sinkHealthy.Store(true)
	state.metrics.eventsAccepted.Store(19)
	state.metrics.sinkWriteErrors.Store(1)

	rec := httptest.NewRecorder()
	state.handleSinks(rec, httptest.NewRequest(http.MethodGet, "/sinks", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var payload struct {
		Sinks []map[string]any `json:"sinks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode sinks: %v", err)
	}
	if len(payload.Sinks) != 1 {
		t.Fatalf("expected 1 sink, got %d", len(payload.Sinks))
	}
	if payload.Sinks[0]["events_written"] != float64(19) {
		t.Fatalf("events_written = %v, want 19", payload.Sinks[0]["events_written"])
	}
	if payload.Sinks[0]["errors"] != float64(1) {
		t.Fatalf("errors = %v, want 1", payload.Sinks[0]["errors"])
	}
}
