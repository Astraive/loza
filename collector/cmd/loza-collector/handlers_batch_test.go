package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
)

type spyBatchSink struct {
	mu          sync.Mutex
	eventCalls  int
	batchCalls  int
	batches     [][][]byte
	batchErr    error
	totalEvents int
}

func (s *spyBatchSink) Name() string { return "spy-batch" }

func (s *spyBatchSink) WriteEvent(_ context.Context, _ []byte, _ *collectorevent.Event) error {
	s.mu.Lock()
	s.eventCalls++
	s.mu.Unlock()
	return nil
}

func (s *spyBatchSink) WriteBatch(_ context.Context, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batchCalls++
	cp := make([][]byte, len(events))
	for i, e := range events {
		cp[i] = append([]byte(nil), e...)
	}
	s.batches = append(s.batches, cp)
	s.totalEvents += len(events)
	return s.batchErr
}

func (s *spyBatchSink) Flush(context.Context) error { return nil }
func (s *spyBatchSink) Close(context.Context) error { return nil }

func (s *spyBatchSink) snapshot() (eventCalls, batchCalls, totalEvents int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.eventCalls, s.batchCalls, s.totalEvents
}

func TestHandleIngestDirectModeUsesBatchDeliveryAndPreservesIndices(t *testing.T) {
	sink := &spyBatchSink{}
	state := &collectorState{
		cfg: collectorConfig{
			reliabilityMode:     "direct",
			maxBodyBytes:        1024 * 1024,
			maxEventsPerRequest: 100,
			dedupeEnabled:       true,
			dedupeKey:           "event_id",
			dedupeWindow:        time.Minute,
			processorRegistry:   []string{"dedupe"},
		},
		ingestSink: sink,
	}
	t.Cleanup(state.closeReliability)

	body := bytes.NewBufferString(
		`{"event_id":"evt-1","event":"a"}` + "\n" +
			`123` + "\n" +
			`{"event_id":"evt-1","event":"a"}` + "\n" +
			`{"event_id":"evt-2","event":"b"}` + "\n",
	)
	req := httptest.NewRequest(http.MethodPost, "/v1/events", body)
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	state.handleIngest(rec, req)

	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusMultiStatus, rec.Body.String())
	}
	var resp ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Accepted != 3 || resp.Duplicates != 1 || resp.Invalid != 1 || resp.Rejected != 0 {
		t.Fatalf("unexpected counts: %+v", resp)
	}
	if len(resp.Acks) != 4 {
		t.Fatalf("len(Acks) = %d, want 4", len(resp.Acks))
	}
	for i, ack := range resp.Acks {
		if ack.Index != i {
			t.Fatalf("Acks[%d].Index = %d, want %d", i, ack.Index, i)
		}
	}
	if len(resp.Errors) != 1 || resp.Errors[0].Index != 1 {
		t.Fatalf("unexpected Errors: %+v", resp.Errors)
	}

	evCalls, batchCalls, total := sink.snapshot()
	if evCalls != 0 {
		t.Fatalf("expected 0 WriteEvent calls on BatchSink, got %d", evCalls)
	}
	if batchCalls != 1 {
		t.Fatalf("expected 1 WriteBatch call for HTTP batch, got %d", batchCalls)
	}
	if total != 2 {
		t.Fatalf("expected 2 non-duplicate valid events delivered, got %d", total)
	}
}

func TestHandleIngestHybridModeUsesHybridQueueBatchSink(t *testing.T) {
	primary := &spyBatchSink{}
	hybridQueue := &spyBatchSink{}
	state := &collectorState{
		cfg: collectorConfig{
			reliabilityMode:     "hybrid",
			spoolDir:            t.TempDir(),
			spoolFile:           "events.spool",
			deliveryQueueSize:   64,
			maxBodyBytes:        1024 * 1024,
			maxEventsPerRequest: 100,
		},
		ingestSink:      primary,
		hybridQueueSink: hybridQueue,
	}
	if err := state.initReliability(); err != nil {
		t.Fatalf("initReliability: %v", err)
	}
	t.Cleanup(state.closeReliability)

	body := bytes.NewBufferString(
		`{"event_id":"h-1","event":"a"}` + "\n" +
			`{"event_id":"h-2","event":"b"}` + "\n" +
			`{"event_id":"h-3","event":"c"}` + "\n",
	)
	req := httptest.NewRequest(http.MethodPost, "/v1/events", body)
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	state.handleIngest(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusAccepted, rec.Body.String())
	}
	evCalls, batchCalls, total := hybridQueue.snapshot()
	if evCalls != 0 || batchCalls != 1 || total != 3 {
		t.Fatalf("hybridQueue calls = (event=%d, batch=%d, total=%d), want (0, 1, 3)", evCalls, batchCalls, total)
	}

	// Close reliability to drain deliveryWorker and verify spool delivery also used WriteBatch.
	state.closeReliability()
	pEvCalls, pBatchCalls, pTotal := primary.snapshot()
	if pEvCalls != 0 {
		t.Fatalf("primary spool delivery used WriteEvent %d times, want 0", pEvCalls)
	}
	if pBatchCalls == 0 || pTotal != 3 {
		t.Fatalf("primary spool delivery = (batch=%d, total=%d), want (>=1, 3)", pBatchCalls, pTotal)
	}
}

func TestDeliveryWorkerDrainsQueuedSpoolItemsInBatch(t *testing.T) {
	primary := &spyBatchSink{}
	state := &collectorState{
		cfg: collectorConfig{
			reliabilityMode:   "spool",
			deliveryQueueSize: 32,
		},
		ingestSink:    primary,
		deliveryQueue: make(chan spoolDelivery, 32),
		deliverySlots: make(chan struct{}, 32),
		deliverySpace: make(chan struct{}, 1),
	}
	// Pre-fill 10 items before starting deliveryWorker so it drains them in one batch.
	for i := 0; i < 10; i++ {
		raw := []byte(`{"event_id":"spool-evt"}`)
		state.deliverySlots <- struct{}{}
		state.metrics.queueBytes.Add(int64(len(raw)))
		state.deliveryQueue <- spoolDelivery{payload: raw}
	}
	close(state.deliveryQueue)

	state.deliveryWG.Add(1)
	go state.deliveryWorker()
	state.deliveryWG.Wait()

	evCalls, batchCalls, total := primary.snapshot()
	if evCalls != 0 {
		t.Fatalf("expected 0 WriteEvent calls, got %d", evCalls)
	}
	if batchCalls != 1 {
		t.Fatalf("expected 1 WriteBatch call for 10 queued spool items, got %d", batchCalls)
	}
	if total != 10 {
		t.Fatalf("expected 10 delivered spool events, got %d", total)
	}
}
