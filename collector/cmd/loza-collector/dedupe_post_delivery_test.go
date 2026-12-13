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
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
	"golang.org/x/time/rate"
)

type toggleFailSink struct {
	fail   bool
	err    error
	writes int
}

func (s *toggleFailSink) Name() string { return "toggle-fail" }

func (s *toggleFailSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	if s.fail {
		if s.err != nil {
			return s.err
		}
		return errors.New("sink unavailable")
	}
	s.writes++
	return nil
}

func (s *toggleFailSink) Flush(context.Context) error { return nil }
func (s *toggleFailSink) Close(context.Context) error { return nil }

func newSpoolTestState(t *testing.T, mode string, hybridSink collectorevent.Sink) (*collectorState, func()) {
	t.Helper()
	dir := t.TempDir()
	cfg := testCollectorConfig()
	cfg.reliabilityMode = mode
	cfg.spoolDir = dir
	cfg.spoolFile = filepath.Join(dir, "events.spool")
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute

	spoolFile, err := os.OpenFile(cfg.spoolFile, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open spool file: %v", err)
	}

	state := &collectorState{
		cfg:             cfg,
		ingestSink:      &fakeSink{},
		hybridQueueSink: hybridSink,
		rateLimiter:     rate.NewLimiter(rate.Limit(1000), 1000),
		spoolFile:       spoolFile,
		deliveryQueue:   make(chan spoolDelivery, 16),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	cleanup := func() {
		if state.spoolFile != nil {
			_ = state.spoolFile.Close()
		}
	}
	return state, cleanup
}

func postIngestJSON(t *testing.T, state *collectorState, payload string) (int, ingest.Response) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	state.handleIngest(rec, req)
	var resp ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode ingest response: %v (body=%s)", err, rec.Body.String())
	}
	return rec.Code, resp
}

func TestHandleIngestSpoolWriteFailureDoesNotMarkDuplicate(t *testing.T) {
	state, cleanup := newSpoolTestState(t, "spool", nil)
	defer cleanup()

	// Force spool write failure by closing the spool file before the first attempt.
	spoolPath := state.cfg.spoolFile
	_ = state.spoolFile.Close()

	payload := `{"event_id":"evt-spool-retry-1","event":"checkout","service":"api"}`
	status, resp := postIngestJSON(t, state, payload)
	if status != http.StatusServiceUnavailable || resp.Rejected != 1 {
		t.Fatalf("expected 503 rejected on spool failure, got status=%d resp=%+v", status, resp)
	}

	// Recover the spool file and retry the same event_id.
	reopened, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("reopen spool file: %v", err)
	}
	state.spoolMu.Lock()
	state.spoolFile = reopened
	state.spoolMu.Unlock()

	status, resp = postIngestJSON(t, state, payload)
	if status != http.StatusAccepted || resp.Accepted != 1 || resp.Duplicates != 0 {
		t.Fatalf("expected retry after spool failure to be accepted (not deduped), got status=%d resp=%+v", status, resp)
	}

	// A subsequent attempt must now be deduplicated.
	status, resp = postIngestJSON(t, state, payload)
	if status != http.StatusAccepted || resp.Duplicates != 1 {
		t.Fatalf("expected third attempt to be deduplicated, got status=%d resp=%+v", status, resp)
	}
}

func TestHandleIngestHybridQueueFailureDoesNotMarkDuplicate(t *testing.T) {
	hybridSink := &toggleFailSink{fail: true, err: errors.New("kafka unavailable")}
	state, cleanup := newSpoolTestState(t, "hybrid", hybridSink)
	defer cleanup()

	payload := `{"event_id":"evt-hybrid-retry-1","event":"checkout","service":"api"}`
	status, resp := postIngestJSON(t, state, payload)
	if status != http.StatusServiceUnavailable || resp.Rejected != 1 {
		t.Fatalf("expected 503 rejected on hybrid queue failure, got status=%d resp=%+v", status, resp)
	}

	// Recover the hybrid queue sink and retry.
	hybridSink.fail = false
	status, resp = postIngestJSON(t, state, payload)
	if status != http.StatusAccepted || resp.Accepted != 1 || resp.Duplicates != 0 {
		t.Fatalf("expected retry after hybrid queue failure to succeed without dedupe, got status=%d resp=%+v", status, resp)
	}
	if hybridSink.writes != 1 {
		t.Fatalf("hybrid queue writes = %d, want 1", hybridSink.writes)
	}

	// Subsequent attempt must deduplicate.
	status, resp = postIngestJSON(t, state, payload)
	if status != http.StatusAccepted || resp.Duplicates != 1 {
		t.Fatalf("expected third attempt to deduplicate, got status=%d resp=%+v", status, resp)
	}
}

func TestHandleIngestBatchWriteFailureDoesNotMarkDuplicate(t *testing.T) {
	t.Run("spool failure", func(t *testing.T) {
		state, cleanup := newSpoolTestState(t, "spool", nil)
		defer cleanup()

		spoolPath := state.cfg.spoolFile
		_ = state.spoolFile.Close()

		event := []byte(`{"event_id":"evt-batch-spool-1","event":"checkout"}`)
		resp, err := state.handleIngestBatch(context.Background(), [][]byte{event})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.Accepted != 0 || resp.Rejected != 1 {
			t.Fatalf("expected 0 accepted and 1 rejected on spool write failure, got %+v", resp)
		}

		reopened, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
		if err != nil {
			t.Fatalf("reopen spool: %v", err)
		}
		state.spoolMu.Lock()
		state.spoolFile = reopened
		state.spoolMu.Unlock()

		resp, err = state.handleIngestBatch(context.Background(), [][]byte{event})
		if err != nil {
			t.Fatalf("retry error: %v", err)
		}
		if resp.Accepted != 1 || resp.Duplicates != 0 || state.metrics.eventsDeduped.Load() != 0 {
			t.Fatalf("expected retry to accept without dedupe, resp=%+v deduped=%d", resp, state.metrics.eventsDeduped.Load())
		}
	})

	t.Run("hybrid queue failure", func(t *testing.T) {
		hybridSink := &toggleFailSink{fail: true, err: errors.New("queue down")}
		state, cleanup := newSpoolTestState(t, "hybrid", hybridSink)
		defer cleanup()

		event := []byte(`{"event_id":"evt-batch-hybrid-1","event":"checkout"}`)
		resp, err := state.handleIngestBatch(context.Background(), [][]byte{event})
		if err != nil || resp.Accepted != 0 || resp.Rejected != 1 {
			t.Fatalf("expected 0 accepted and 1 rejected on hybrid queue failure, got resp=%+v err=%v", resp, err)
		}

		hybridSink.fail = false
		resp, err = state.handleIngestBatch(context.Background(), [][]byte{event})
		if err != nil || resp.Accepted != 1 || resp.Duplicates != 0 || state.metrics.eventsDeduped.Load() != 0 {
			t.Fatalf("expected retry to succeed without dedupe, resp=%+v deduped=%d err=%v", resp, state.metrics.eventsDeduped.Load(), err)
		}
	})

	t.Run("direct sink failure", func(t *testing.T) {
		sink := &toggleFailSink{fail: true, err: errors.New("duckdb busy")}
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "direct"
		cfg.dedupeEnabled = true
		cfg.dedupeKey = "event_id"
		cfg.dedupeWindow = time.Minute
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)
		state.sinkHealthy.Store(true)
		state.diskHealthy.Store(true)

		event := []byte(`{"event_id":"evt-batch-direct-1","event":"checkout"}`)
		resp, err := state.handleIngestBatch(context.Background(), [][]byte{event})
		if err != nil || resp.Accepted != 0 || resp.Rejected != 1 {
			t.Fatalf("expected 0 accepted and 1 rejected on direct sink failure, got resp=%+v err=%v", resp, err)
		}

		sink.fail = false
		resp, err = state.handleIngestBatch(context.Background(), [][]byte{event})
		if err != nil || resp.Accepted != 1 || resp.Duplicates != 0 || state.metrics.eventsDeduped.Load() != 0 || sink.writes != 1 {
			t.Fatalf("expected retry to persist without dedupe, resp=%+v deduped=%d writes=%d err=%v",
				resp, state.metrics.eventsDeduped.Load(), sink.writes, err)
		}
	})
}

func TestCollectorDedupeDoesNotCollideAcrossTenants(t *testing.T) {
	t.Run("direct ingest", func(t *testing.T) {
		sink := &toggleFailSink{}
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "direct"
		cfg.dedupeEnabled = true
		cfg.dedupeKey = "event_id"
		cfg.dedupeWindow = time.Minute
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		}
		state.ready.Store(true)
		state.sinkHealthy.Store(true)
		state.diskHealthy.Store(true)

		statusA, respA := postIngestJSON(t, state, `{"event_id":"evt-shared","tenant_id":"tenant-a","event":"click"}`)
		statusB, respB := postIngestJSON(t, state, `{"event_id":"evt-shared","tenant_id":"tenant-b","event":"click"}`)
		if statusA != http.StatusAccepted || respA.Duplicates != 0 {
			t.Fatalf("tenant-a expected accepted without dedupe, got status=%d resp=%+v", statusA, respA)
		}
		if statusB != http.StatusAccepted || respB.Duplicates != 0 {
			t.Fatalf("tenant-b expected accepted without dedupe, got status=%d resp=%+v", statusB, respB)
		}
		if sink.writes != 2 {
			t.Fatalf("writes = %d, want 2 (one per tenant)", sink.writes)
		}

		// Re-sending tenant-a's event must deduplicate.
		_, respADup := postIngestJSON(t, state, `{"event_id":"evt-shared","tenant_id":"tenant-a","event":"click"}`)
		if respADup.Duplicates != 1 {
			t.Fatalf("expected duplicate for same tenant + event_id, got %+v", respADup)
		}
	})

	t.Run("spool ingest", func(t *testing.T) {
		state, cleanup := newSpoolTestState(t, "spool", nil)
		defer cleanup()

		statusA, respA := postIngestJSON(t, state, `{"event_id":"evt-shared","tenant_id":"tenant-a","collector":"orders","environment":"prod","event":"click"}`)
		statusB, respB := postIngestJSON(t, state, `{"event_id":"evt-shared","tenant_id":"tenant-b","collector":"orders","environment":"prod","event":"click"}`)
		if statusA != http.StatusAccepted || respA.Duplicates != 0 {
			t.Fatalf("tenant-a expected accepted without dedupe, got status=%d resp=%+v", statusA, respA)
		}
		if statusB != http.StatusAccepted || respB.Duplicates != 0 {
			t.Fatalf("tenant-b expected accepted without dedupe, got status=%d resp=%+v", statusB, respB)
		}
	})
}
