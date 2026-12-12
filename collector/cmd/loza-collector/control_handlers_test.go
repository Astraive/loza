package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
