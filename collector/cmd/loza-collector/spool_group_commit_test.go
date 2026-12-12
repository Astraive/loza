package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"golang.org/x/time/rate"
)

type slowSpoolSink struct {
	delay     time.Duration
	delivered atomic.Int64
}

func (s *slowSpoolSink) Name() string { return "slow-spool" }

func (s *slowSpoolSink) WriteEvent(ctx context.Context, _ []byte, _ *collectorevent.Event) error {
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.delivered.Add(1)
	return nil
}

func (s *slowSpoolSink) Flush(_ context.Context) error { return nil }
func (s *slowSpoolSink) Close(_ context.Context) error { return nil }

type scriptedSpoolSink struct {
	mu       sync.Mutex
	events   [][]byte
	failFrom int
	blockAt  int
	blocked  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (s *scriptedSpoolSink) Name() string { return "scripted-spool" }

func (s *scriptedSpoolSink) WriteEvent(ctx context.Context, encoded []byte, _ *collectorevent.Event) error {
	s.mu.Lock()
	idx := len(s.events)
	shouldBlock := s.blockAt > 0 && idx == s.blockAt
	shouldFail := s.failFrom > 0 && idx >= s.failFrom
	s.mu.Unlock()

	if shouldBlock {
		s.once.Do(func() { close(s.blocked) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return errors.New("simulated crash before delivery")
	}
	if shouldFail {
		return errors.New("simulated sink failure")
	}

	cp := append([]byte(nil), encoded...)
	s.mu.Lock()
	s.events = append(s.events, cp)
	s.mu.Unlock()
	return nil
}

func (s *scriptedSpoolSink) Flush(_ context.Context) error { return nil }
func (s *scriptedSpoolSink) Close(_ context.Context) error { return nil }

func (s *scriptedSpoolSink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func newTestSpoolState(cfg collectorConfig, sink collectorevent.Sink) *collectorState {
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Inf, 0),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	return state
}

// TestSpoolConcurrentStressSlowSinkNoDeadlock verifies that saturating
// deliveryQueue (size 1) with a slow sink and multiple concurrent ingest
// goroutines never deadlocks ingest, delivery, or closeReliability.
func TestSpoolConcurrentStressSlowSinkNoDeadlock(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.schemaMode = "off"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 64 * 1024 * 1024
	cfg.deliveryQueueSize = 1
	cfg.spoolFsync = true
	cfg.rateLimitEnabled = false
	cfg.shutdownTimeout = 3 * time.Second

	sink := &slowSpoolSink{delay: 5 * time.Millisecond}
	state := newTestSpoolState(cfg, sink)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	const workers = 6
	const batchesPerWorker = 4
	const eventsPerBatch = 3

	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for b := 0; b < batchesPerWorker; b++ {
				if workerID%2 == 0 {
					var payload bytes.Buffer
					for e := 0; e < eventsPerBatch; e++ {
						fmt.Fprintf(&payload, "{\"event_id\":\"stress-%d-%d-%d\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"event\":\"ok\"}\n", workerID, b, e)
					}
					rec := httptest.NewRecorder()
					req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(payload.Bytes()))
					req.Header.Set("Content-Type", "application/x-ndjson")
					state.handleIngest(rec, req)
				} else {
					batch := make([][]byte, 0, eventsPerBatch)
					for e := 0; e < eventsPerBatch; e++ {
						batch = append(batch, []byte(fmt.Sprintf(`{"event_id":"stress-%d-%d-%d","timestamp":"2026-01-01T00:00:00Z","event":"ok"}`, workerID, b, e)))
					}
					_, _ = state.handleIngestBatch(context.Background(), batch)
				}
			}
		}(w)
	}

	close(start)

	// Wait until deliveryWorker has made clear progress under saturation.
	progressDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(progressDeadline) {
		if sink.delivered.Load() >= 10 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := sink.delivered.Load(); got < 10 {
		t.Fatalf("delivery worker stalled under queue saturation: delivered=%d", got)
	}

	// Trigger closeReliability while ingest goroutines may still be blocked on backpressure.
	closeDone := make(chan struct{})
	go func() {
		state.closeReliability()
		close(closeDone)
	}()

	select {
	case <-closeDone:
	case <-time.After(cfg.shutdownTimeout):
		t.Fatal("closeReliability deadlocked or exceeded shutdown timeout")
	}

	ingestsDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(ingestsDone)
	}()
	select {
	case <-ingestsDone:
	case <-time.After(cfg.shutdownTimeout):
		t.Fatal("ingest goroutines remained blocked after closeReliability")
	}

	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected out-of-order spool checkpoint gap:\n%s", logs.String())
	}
}

// TestSpoolCrashBeforePeriodicCheckpointReplaysUnpersistedOnly verifies that
// killing delivery before a periodic checkpoint flush replays only events after
// the last persisted spoolProcessedPos without data loss.
func TestSpoolCrashBeforePeriodicCheckpointReplaysUnpersistedOnly(t *testing.T) {
	spoolDir := t.TempDir()
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.schemaMode = "off"
	cfg.spoolDir = spoolDir
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.rateLimitEnabled = false
	cfg.retryEnabled = false

	sink1 := &scriptedSpoolSink{
		blockAt: 5, // deliver events 0..4, then pause before delivering event 5
		blocked: make(chan struct{}),
		release: make(chan struct{}),
	}
	state1 := newTestSpoolState(cfg, sink1)
	state1.spoolCheckpointBatchSize = 3
	state1.spoolCheckpointInterval = 10 * time.Second
	if err := state1.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	batch := make([][]byte, 6)
	for i := 0; i < 6; i++ {
		batch[i] = []byte(fmt.Sprintf(`{"event_id":"crash-%d","timestamp":"2026-01-01T00:00:00Z","event":"ok","seq":%d}`, i, i))
	}
	accepted, err := state1.handleIngestBatch(context.Background(), batch)
	if err != nil {
		t.Fatalf("handleIngestBatch: %v", err)
	}
	if accepted != 6 {
		t.Fatalf("accepted = %d, want 6", accepted)
	}

	// Wait until event 5 is blocked in sink1 (meaning events 0..4 were delivered
	// and checkpoint was persisted after event 2, while events 3..4 are unpersisted).
	select {
	case <-sink1.blocked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for sink1 to reach event 5")
	}

	if got := state1.spoolPosPersisted.Load(); got <= 0 {
		t.Fatalf("expected persisted checkpoint after batch of 3, got %d", got)
	}

	// Snapshot spool files to simulate an abrupt process crash before closeReliability
	// can flush the unpersisted checkpoint for events 3..4.
	crashDir := t.TempDir()
	spoolName := cfg.spoolFile
	for _, name := range []string{spoolName, spoolName + ".pos"} {
		data, readErr := os.ReadFile(filepath.Join(spoolDir, name))
		if readErr != nil {
			t.Fatalf("read %s for crash snapshot: %v", name, readErr)
		}
		if writeErr := os.WriteFile(filepath.Join(crashDir, name), data, 0o600); writeErr != nil {
			t.Fatalf("write %s to crash snapshot: %v", name, writeErr)
		}
	}

	// Cleanly shut down state1 in background now that the crash snapshot is captured.
	close(sink1.release)
	state1.closeReliability()

	// Restart a new collector on the crashed spool directory.
	cfg2 := cfg
	cfg2.spoolDir = crashDir
	sink2 := &capturedSink{}
	state2 := newTestSpoolState(cfg2, sink2)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability on restart: %v", err)
	}
	defer state2.closeReliability()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink2.Len() >= 3 && state2.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	sink2.mu.Lock()
	replayed := append([][]byte(nil), sink2.events...)
	sink2.mu.Unlock()

	if len(replayed) != 3 {
		t.Fatalf("replayed events = %d, want 3 (crash-3, crash-4, crash-5)", len(replayed))
	}
	wantIDs := []string{"crash-3", "crash-4", "crash-5"}
	for i, wantID := range wantIDs {
		var payload map[string]any
		if err := json.Unmarshal(replayed[i], &payload); err != nil {
			t.Fatalf("unmarshal replayed[%d]: %v", i, err)
		}
		if gotID, _ := payload["event_id"].(string); gotID != wantID {
			t.Fatalf("replayed[%d].event_id = %q, want %q", i, gotID, wantID)
		}
	}
}

// TestCloseReliabilityFlushesLatestCheckpoint verifies that closeReliability
// flushes the latest spoolProcessedPos to disk even when below the periodic
// batch threshold and before the checkpoint interval elapses.
func TestCloseReliabilityFlushesLatestCheckpoint(t *testing.T) {
	spoolDir := t.TempDir()
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.schemaMode = "off"
	cfg.spoolDir = spoolDir
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.rateLimitEnabled = false
	cfg.retryEnabled = false

	// Succeed for events 0..2, fail for event 3 so spool is NOT truncated.
	sink1 := &scriptedSpoolSink{failFrom: 3}
	state1 := newTestSpoolState(cfg, sink1)
	state1.spoolCheckpointBatchSize = 100
	state1.spoolCheckpointInterval = 10 * time.Second
	if err := state1.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	batch := make([][]byte, 4)
	for i := 0; i < 4; i++ {
		batch[i] = []byte(fmt.Sprintf(`{"event_id":"teardown-%d","timestamp":"2026-01-01T00:00:00Z","event":"ok"}`, i))
	}
	if accepted, err := state1.handleIngestBatch(context.Background(), batch); err != nil || accepted != 4 {
		t.Fatalf("handleIngestBatch = (%d, %v), want (4, nil)", accepted, err)
	}

	// Wait until events 0..2 succeeded and event 3 failed.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink1.Len() == 3 && state1.metrics.sinkWriteErrors.Load() >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sink1.Len() != 3 {
		t.Fatalf("delivered = %d, want 3", sink1.Len())
	}

	// Before closeReliability, checkpoint should still be unpersisted (below batch size & interval).
	if got := state1.spoolPosPersisted.Load(); got != 0 {
		t.Fatalf("expected unpersisted checkpoint before teardown, got %d", got)
	}

	state1.spoolMu.Lock()
	expectedPos := state1.spoolProcessedPos
	state1.spoolMu.Unlock()
	if expectedPos <= 0 {
		t.Fatalf("expected in-memory spoolProcessedPos > 0, got %d", expectedPos)
	}

	state1.closeReliability()

	// Verify .pos file on disk now holds the exact latest spoolProcessedPos.
	posData, err := os.ReadFile(filepath.Join(spoolDir, cfg.spoolFile+".pos"))
	if err != nil {
		t.Fatalf("read persisted .pos file after closeReliability: %v", err)
	}
	var pos struct {
		ProcessedPos int64 `json:"processed_pos"`
	}
	if err := json.Unmarshal(posData, &pos); err != nil {
		t.Fatalf("unmarshal .pos file: %v", err)
	}
	if pos.ProcessedPos != expectedPos {
		t.Fatalf("persisted processed_pos = %d, want %d", pos.ProcessedPos, expectedPos)
	}

	// Restart and confirm only event 3 is replayed.
	sink2 := &capturedSink{}
	state2 := newTestSpoolState(cfg, sink2)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability on restart: %v", err)
	}
	defer state2.closeReliability()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink2.Len() == 1 && state2.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sink2.Len() != 1 {
		t.Fatalf("replayed = %d, want 1", sink2.Len())
	}
	if !strings.Contains(string(sink2.events[0]), `"teardown-3"`) {
		t.Fatalf("replayed event = %s, want teardown-3", sink2.events[0])
	}
}

// TestSpoolGroupCommitCoalescesAndPreservesOrder verifies that concurrent batch
// appends coalesce fsyncs and preserve strict offset-ordered delivery without gaps.
func TestSpoolGroupCommitCoalescesAndPreservesOrder(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.schemaMode = "off"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 64 * 1024 * 1024
	cfg.deliveryQueueSize = 1024
	cfg.spoolFsync = true
	cfg.rateLimitEnabled = false

	sink := &capturedSink{}
	state := newTestSpoolState(cfg, sink)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	const goroutines = 16
	const batchLen = 20
	const totalEvents = goroutines * batchLen

	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			batch := make([][]byte, batchLen)
			for i := 0; i < batchLen; i++ {
				batch[i] = []byte(fmt.Sprintf(`{"event_id":"gc-%d-%d","timestamp":"2026-01-01T00:00:00Z","event":"ok"}`, id, i))
			}
			<-start
			accepted, err := state.handleIngestBatch(context.Background(), batch)
			if err != nil {
				t.Errorf("goroutine %d handleIngestBatch error: %v", id, err)
			}
			if accepted != batchLen {
				t.Errorf("goroutine %d accepted = %d, want %d", id, accepted, batchLen)
			}
		}(g)
	}
	close(start)
	wg.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == totalEvents && state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sink.Len() != totalEvents {
		t.Fatalf("delivered = %d, want %d", sink.Len(), totalEvents)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d, want 0 after drain", got)
	}
	fsyncs := state.spoolFsyncs.Load()
	if fsyncs <= 0 || fsyncs > goroutines {
		t.Fatalf("spoolFsyncs = %d, expected between 1 and %d (far below %d events)", fsyncs, goroutines, totalEvents)
	}
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap in logs:\n%s", logs.String())
	}
}
