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
// accepting a "filter" field and silently discarding it. Since replay has no
// filter semantics, any non-empty filter must be rejected instead of ignored.
func TestHandleReplayRejectsUnsupportedFilter(t *testing.T) {
	state := newTestCollectorState()

	body := []byte(`{"events":[[123]],"filter":"service=checkout"}`)
	req := httptest.NewRequest(http.MethodPost, "/replay", bytes.NewReader(body))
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
