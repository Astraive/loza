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
// do not mask an internal read failure as a successful (HTTP 200) response.
func TestDLQHandlersReturnErrorOnReadFailure(t *testing.T) {
	missingDLQPath := filepath.Join(t.TempDir(), "missing-dlq.ndjson")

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
					dlqPath:     missingDLQPath,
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
