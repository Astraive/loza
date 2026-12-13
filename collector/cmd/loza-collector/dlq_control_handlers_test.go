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

type selectiveFailingSink struct {
	failOnSubstring string
	events          [][]byte
}

func (s *selectiveFailingSink) Name() string { return "selective" }
func (s *selectiveFailingSink) WriteEvent(_ context.Context, raw []byte, _ *collectorevent.Event) error {
	if s.failOnSubstring != "" && strings.Contains(string(raw), s.failOnSubstring) {
		return errors.New("still failing")
	}
	s.events = append(s.events, append([]byte(nil), raw...))
	return nil
}
func (s *selectiveFailingSink) Flush(context.Context) error { return nil }
func (s *selectiveFailingSink) Close(context.Context) error { return nil }

func TestDLQReplayPartialFailureAndNoDuplicateDLQEntries(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")
	writeTestDLQ(t, dlqPath,
		`{"dlq_id":"dlq_ok","event_id":"evt-ok","service":"checkout","timestamp":"2026-12-12T10:00:00Z","error":"outage","raw":"{\"event_id\":\"evt-ok\",\"service\":\"checkout\"}"}`,
		`{"dlq_id":"dlq_bad","event_id":"evt-bad","service":"checkout","timestamp":"2026-12-12T10:01:00Z","error":"outage","raw":"{\"event_id\":\"evt-bad\",\"service\":\"checkout\"}"}`,
	)

	sink := &selectiveFailingSink{failOnSubstring: "evt-bad"}
	processor, err := processing.New(processing.Config{
		DeliveryPolicy:   "require_primary",
		DLQEnabled:       true,
		DLQPath:          dlqPath,
		DLQOnPrimaryFail: true,
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer processor.Close()

	cfg := testCollectorConfig()
	cfg.dlqPath = dlqPath
	cfg.dlqEnabled = true
	state := &collectorState{
		cfg:        cfg,
		ingestSink: sink,
		processor:  processor,
	}

	req := httptest.NewRequest(http.MethodPost, "/dlq/replay", nil)
	rec := httptest.NewRecorder()
	state.handleDLQReplayAll(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("replay-all status = %d, want 207: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["accepted"] != float64(1) || resp["failed"] != float64(1) || resp["removed"] != float64(1) || resp["remaining"] != float64(1) {
		t.Fatalf("unexpected partial replay response: %#v", resp)
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 delivered event, got %d", len(sink.events))
	}

	// Failed record must remain exactly once (no duplicate DLQ append).
	remainingIDs := readTestDLQIDs(t, dlqPath)
	if len(remainingIDs) != 1 || remainingIDs[0] != "dlq_bad" {
		t.Fatalf("expected only dlq_bad remaining once, got %v", remainingIDs)
	}
}

func TestDLQReplayDryRunKeepAndDedupeRemoval(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")
	writeTestDLQ(t, dlqPath,
		`{"dlq_id":"dlq_1","event_id":"evt-1","service":"checkout","timestamp":"2026-12-12T10:00:00Z","error":"timeout","raw":"{\"event_id\":\"evt-1\",\"service\":\"checkout\"}"}`,
		`{"dlq_id":"dlq_2","event_id":"evt-2","service":"billing","timestamp":"2026-12-12T10:01:00Z","error":"timeout","raw":"{\"event_id\":\"evt-2\",\"service\":\"billing\"}"}`,
	)

	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.dlqPath = dlqPath
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	state := &collectorState{cfg: cfg, ingestSink: sink}

	// Dry-run must not ingest or modify DLQ.
	dryReq := httptest.NewRequest(http.MethodPost, "/dlq/replay?service=checkout&dry_run=true", nil)
	dryRec := httptest.NewRecorder()
	state.handleDLQReplayAll(dryRec, dryReq)
	if dryRec.Code != http.StatusOK {
		t.Fatalf("dry-run status = %d, want 200: %s", dryRec.Code, dryRec.Body.String())
	}
	if len(sink.events) != 0 {
		t.Fatalf("dry-run must not ingest events, got %d", len(sink.events))
	}
	if ids := readTestDLQIDs(t, dlqPath); len(ids) != 2 {
		t.Fatalf("dry-run modified DLQ: %v", ids)
	}

	// Keep=true ingests evt-1 but retains dlq_1 in DLQ.
	keepReq := httptest.NewRequest(http.MethodPost, "/dlq/dlq_1/replay?keep=true", nil)
	keepReq.SetPathValue("id", "dlq_1")
	keepRec := httptest.NewRecorder()
	state.handleDLQReplay(keepRec, keepReq)
	if keepRec.Code != http.StatusAccepted {
		t.Fatalf("keep replay status = %d, want 202: %s", keepRec.Code, keepRec.Body.String())
	}
	if len(sink.events) != 1 {
		t.Fatalf("keep replay should ingest 1 event, got %d", len(sink.events))
	}
	if ids := readTestDLQIDs(t, dlqPath); len(ids) != 2 {
		t.Fatalf("keep=true should retain dlq_1, got %v", ids)
	}

	// Replaying dlq_1 again without keep=true hits dedupe and removes dlq_1 without duplicate delivery.
	dedupeReq := httptest.NewRequest(http.MethodPost, "/dlq/dlq_1/replay", nil)
	dedupeReq.SetPathValue("id", "dlq_1")
	dedupeRec := httptest.NewRecorder()
	state.handleDLQReplay(dedupeRec, dedupeReq)
	if dedupeRec.Code != http.StatusAccepted {
		t.Fatalf("dedupe replay status = %d, want 202: %s", dedupeRec.Code, dedupeRec.Body.String())
	}
	var dedupeResp map[string]any
	if err := json.Unmarshal(dedupeRec.Body.Bytes(), &dedupeResp); err != nil {
		t.Fatalf("decode dedupe response: %v", err)
	}
	if dedupeResp["deduped"] != float64(1) || dedupeResp["removed"] != float64(1) {
		t.Fatalf("expected deduped=1 removed=1, got %#v", dedupeResp)
	}
	if len(sink.events) != 1 {
		t.Fatalf("deduped replay must not produce duplicate sink delivery, got %d", len(sink.events))
	}
	if ids := readTestDLQIDs(t, dlqPath); len(ids) != 1 || ids[0] != "dlq_2" {
		t.Fatalf("expected only dlq_2 remaining after deduped removal, got %v", ids)
	}
}

func TestDLQListPaginationAndFilters(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")
	writeTestDLQ(t, dlqPath,
		`{"dlq_id":"dlq_1","event_id":"e1","service":"checkout","timestamp":"2026-12-12T10:00:00Z","error":"sink timeout","raw":"{\"event_id\":\"e1\",\"service\":\"checkout\"}"}`,
		`{"dlq_id":"dlq_2","event_id":"e2","service":"billing","timestamp":"2026-12-12T10:05:00Z","error":"sink timeout","raw":"{\"event_id\":\"e2\",\"service\":\"billing\"}"}`,
		`{"dlq_id":"dlq_3","event_id":"e3","service":"checkout","timestamp":"2026-12-12T10:10:00Z","error":"disk full","raw":"{\"event_id\":\"e3\",\"service\":\"checkout\"}"}`,
		`{"dlq_id":"dlq_4","event_id":"e4","service":"checkout","timestamp":"2026-12-12T10:15:00Z","error":"sink timeout","raw":"{\"event_id\":\"e4\",\"service\":\"checkout\"}"}`,
	)

	cfg := testCollectorConfig()
	cfg.dlqPath = dlqPath
	state := &collectorState{cfg: cfg}

	// Page 1: service=checkout&limit=2 -> dlq_1, dlq_3 + next_cursor
	rec1 := httptest.NewRecorder()
	state.handleDLQList(rec1, httptest.NewRequest(http.MethodGet, "/dlq?service=checkout&limit=2", nil))
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d: %s", rec1.Code, rec1.Body.String())
	}
	var page1 map[string]any
	if err := json.Unmarshal(rec1.Body.Bytes(), &page1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if page1["count"] != float64(2) || page1["has_more"] != true {
		t.Fatalf("unexpected page 1 metadata: %#v", page1)
	}
	cursor, _ := page1["next_cursor"].(string)
	if cursor == "" {
		t.Fatalf("expected next_cursor on page 1: %#v", page1)
	}

	// Page 2 using cursor -> dlq_4, has_more=false
	rec2 := httptest.NewRecorder()
	state.handleDLQList(rec2, httptest.NewRequest(http.MethodGet, "/dlq?service=checkout&limit=2&cursor="+cursor, nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("page 2 status = %d: %s", rec2.Code, rec2.Body.String())
	}
	var page2 map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &page2); err != nil {
		t.Fatalf("decode page 2: %v", err)
	}
	if page2["count"] != float64(1) || page2["has_more"] != false {
		t.Fatalf("unexpected page 2 metadata: %#v", page2)
	}

	// Filter by error + since + until -> only dlq_4
	rec3 := httptest.NewRecorder()
	state.handleDLQList(rec3, httptest.NewRequest(http.MethodGet, "/dlq?service=checkout&error=timeout&since=2026-12-12T10:05:00Z&until=2026-12-12T10:20:00Z", nil))
	if rec3.Code != http.StatusOK {
		t.Fatalf("filtered list status = %d: %s", rec3.Code, rec3.Body.String())
	}
	if !strings.Contains(rec3.Body.String(), "dlq_4") || strings.Contains(rec3.Body.String(), "dlq_1") || strings.Contains(rec3.Body.String(), "dlq_3") {
		t.Fatalf("expected only dlq_4, got %s", rec3.Body.String())
	}
}
