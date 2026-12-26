package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/processing"
)

// TestDLQHandlersReturnErrorOnReadFailure verifies that DLQ control endpoints
// do not mask a genuine filesystem read failure (e.g., an unreadable directory
// path) as a successful (HTTP 200) response.
func TestDLQHandlersReturnErrorOnReadFailure(t *testing.T) {
	unreadableDLQPath := t.TempDir()

	tests := []struct {
		name    string
		handler func(*collectorState, http.ResponseWriter, *http.Request)
	}{
		{
			name:    "handleDLQList",
			handler: (*collectorState).handleDLQList,
		},
		{
			name:    "handleDLQReplayAll",
			handler: (*collectorState).handleDLQReplayAll,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := &collectorState{
				cfg: collectorConfig{
					authEnabled: false,
					dlqEnabled:  true,
					dlqPath:     unreadableDLQPath,
				},
			}

			req := httptest.NewRequest(http.MethodGet, "/control/dlq", nil)
			rec := httptest.NewRecorder()

			tt.handler(state, rec, req)

			if rec.Code == http.StatusOK {
				t.Fatalf("expected an error status on DLQ read failure, got 200: %s", rec.Body.String())
			}
			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("expected 500 on DLQ read failure, got %d: %s", rec.Code, rec.Body.String())
			}

			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if _, ok := resp["error"]; !ok {
				t.Fatalf("expected an error field in response: %s", rec.Body.String())
			}
		})
	}
}

func TestHandleDLQListEmptyAndEnabledStates(t *testing.T) {
	t.Run("disabled DLQ returns 200 with enabled false even when file is missing", func(t *testing.T) {
		state := &collectorState{
			cfg: collectorConfig{
				authEnabled: false,
				dlqEnabled:  false,
				dlqPath:     filepath.Join(t.TempDir(), "loza-dlq.ndjson"),
			},
		}

		req := httptest.NewRequest(http.MethodGet, "/dlq", nil)
		rec := httptest.NewRecorder()
		state.handleDLQList(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		events, ok := resp["events"].([]any)
		if !ok || len(events) != 0 {
			t.Fatalf("events = %#v, want empty slice", resp["events"])
		}
		if resp["count"] != float64(0) {
			t.Fatalf("count = %#v, want 0", resp["count"])
		}
		if resp["enabled"] != false {
			t.Fatalf("enabled = %#v, want false", resp["enabled"])
		}
	})

	t.Run("enabled DLQ with missing file returns 200 with enabled true", func(t *testing.T) {
		state := &collectorState{
			cfg: collectorConfig{
				authEnabled: false,
				dlqEnabled:  true,
				dlqPath:     filepath.Join(t.TempDir(), "loza-dlq.ndjson"),
			},
		}

		req := httptest.NewRequest(http.MethodGet, "/dlq", nil)
		rec := httptest.NewRecorder()
		state.handleDLQList(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		events, ok := resp["events"].([]any)
		if !ok || len(events) != 0 {
			t.Fatalf("events = %#v, want empty slice", resp["events"])
		}
		if resp["count"] != float64(0) {
			t.Fatalf("count = %#v, want 0", resp["count"])
		}
		if resp["enabled"] != true {
			t.Fatalf("enabled = %#v, want true", resp["enabled"])
		}
	})

	t.Run("enabled DLQ with records returns 200 with events count and enabled true", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "loza-dlq.ndjson")
		if err := os.WriteFile(dlqPath, []byte(`{"dlq_id":"dlq_0","raw":"{\"event_id\":\"e1\"}"}`+"\n"), 0o600); err != nil {
			t.Fatalf("write dlq: %v", err)
		}
		state := &collectorState{
			cfg: collectorConfig{
				authEnabled: false,
				dlqEnabled:  true,
				dlqPath:     dlqPath,
			},
		}

		req := httptest.NewRequest(http.MethodGet, "/dlq", nil)
		rec := httptest.NewRecorder()
		state.handleDLQList(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		events, ok := resp["events"].([]any)
		if !ok || len(events) != 1 {
			t.Fatalf("events = %#v, want 1 event", resp["events"])
		}
		if resp["count"] != float64(1) {
			t.Fatalf("count = %#v, want 1", resp["count"])
		}
		if resp["enabled"] != true {
			t.Fatalf("enabled = %#v, want true", resp["enabled"])
		}
	})
}

type dlqDeleteFailingSink struct{}

func (dlqDeleteFailingSink) Name() string { return "failing" }
func (dlqDeleteFailingSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	return errors.New("sink failed")
}
func (dlqDeleteFailingSink) Flush(context.Context) error { return nil }
func (dlqDeleteFailingSink) Close(context.Context) error { return nil }

func TestDLQDeleteCoordinatesProcessorAppend(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")
	processor, err := processing.New(processing.Config{
		DeliveryPolicy:   "require_primary",
		DLQEnabled:       true,
		DLQPath:          dlqPath,
		DLQOnPrimaryFail: true,
	}, dlqDeleteFailingSink{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer processor.Close()

	state := &collectorState{
		cfg:       collectorConfig{authEnabled: false, dlqPath: dlqPath},
		processor: processor,
	}
	processor.Process(context.Background(), []byte(`{"event_id":"before-delete"}`))

	req := httptest.NewRequest(http.MethodDelete, "/control/dlq/dlq_0", nil)
	req.SetPathValue("id", "dlq_0")
	rec := httptest.NewRecorder()
	state.handleDLQDelete(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	processor.Process(context.Background(), []byte(`{"event_id":"after-delete"}`))
	content, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read rewritten DLQ: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(content)), "\n")
	if len(lines) != 1 {
		t.Fatalf("visible DLQ records = %d, want 1: %s", len(lines), content)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("decode remaining DLQ record: %v", err)
	}
	if record["raw"] != `{"event_id":"after-delete"}` {
		t.Fatalf("remaining raw event = %v, want post-delete event", record["raw"])
	}
}
