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

type slowCapturedSink struct {
	delay  time.Duration
	mu     sync.Mutex
	events [][]byte
}

func (s *slowCapturedSink) Name() string { return "slow-captured" }

func (s *slowCapturedSink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	cp := make([]byte, len(encoded))
	copy(cp, encoded)
	s.mu.Lock()
	s.events = append(s.events, cp)
	s.mu.Unlock()
	return nil
}

func (s *slowCapturedSink) Flush(_ context.Context) error { return nil }
func (s *slowCapturedSink) Close(_ context.Context) error { return nil }

func (s *slowCapturedSink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func newTestSpoolState(t testing.TB, cfg collectorConfig, sink collectorevent.Sink) *collectorState {
	t.Helper()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Inf, 100000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("initReliability: %v", err)
	}
	return state
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestSpoolGroupCommitCoalescesBatchAndConcurrentFsync(t *testing.T) {
	t.Run("http_ingest_multi_event_single_fsync", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 10 * 1024 * 1024
		cfg.spoolFsync = true

		sink := &capturedSink{}
		state := newTestSpoolState(t, cfg, sink)
		defer state.closeReliability()

		const eventCount = 20
		var body strings.Builder
		for i := 0; i < eventCount; i++ {
			fmt.Fprintf(&body, "{\"event_id\":\"http-batch-%d\",\"event\":\"test\"}\n", i)
		}

		req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body.String()))
		req.Header.Set("Content-Type", "application/x-ndjson")
		rec := httptest.NewRecorder()
		state.handleIngest(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body=%s)", rec.Code, rec.Body.String())
		}

		if got := state.spoolFileSyncs.Load(); got != 1 {
			t.Fatalf("spoolFileSyncs = %d, want 1 for single %d-event HTTP batch", got, eventCount)
		}

		waitForCondition(t, 2*time.Second, "all HTTP batch events delivered", func() bool {
			return sink.Len() == eventCount
		})
	})

	t.Run("handleIngestBatch_single_fsync", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 10 * 1024 * 1024
		cfg.spoolFsync = true

		sink := &capturedSink{}
		state := newTestSpoolState(t, cfg, sink)
		defer state.closeReliability()

		const eventCount = 25
		events := make([][]byte, eventCount)
		for i := 0; i < eventCount; i++ {
			events[i] = []byte(fmt.Sprintf(`{"event_id":"batch-%d","event":"test"}`, i))
		}

		resp, err := state.handleIngestBatch(context.Background(), events)
		if err != nil {
			t.Fatalf("handleIngestBatch: %v", err)
		}
		if resp.Accepted != eventCount {
			t.Fatalf("accepted = %d, want %d", resp.Accepted, eventCount)
		}
		if got := state.spoolFileSyncs.Load(); got != 1 {
			t.Fatalf("spoolFileSyncs = %d, want 1 for %d-event handleIngestBatch", got, eventCount)
		}

		waitForCondition(t, 2*time.Second, "all batch events delivered", func() bool {
			return sink.Len() == eventCount
		})
	})

	t.Run("concurrent_callers_coalesce_fsyncs", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 10 * 1024 * 1024
		cfg.spoolFsync = true

		sink := &capturedSink{}
		state := newTestSpoolState(t, cfg, sink)
		defer state.closeReliability()

		// Add a tiny fsync latency so concurrent goroutines overlap during the first commit.
		state.spoolSyncHook = func(f *os.File) error {
			time.Sleep(3 * time.Millisecond)
			return f.Sync()
		}

		const workers = 16
		const eventsPerWorker = 4
		const totalEvents = workers * eventsPerWorker

		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				events := make([][]byte, eventsPerWorker)
				for i := 0; i < eventsPerWorker; i++ {
					events[i] = []byte(fmt.Sprintf(`{"event_id":"conc-%d-%d","event":"ok"}`, workerID, i))
				}
				<-start
				resp, err := state.handleIngestBatch(context.Background(), events)
				if err != nil {
					errCh <- err
					return
				}
				if resp.Accepted != eventsPerWorker {
					errCh <- fmt.Errorf("worker %d accepted %d, want %d", workerID, resp.Accepted, eventsPerWorker)
				}
			}(w)
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		syncs := state.spoolFileSyncs.Load()
		if syncs >= workers {
			t.Fatalf("expected group commit coalescing across %d concurrent callers, got %d syncs", workers, syncs)
		}
		if syncs < 1 {
			t.Fatalf("expected at least 1 sync, got %d", syncs)
		}

		waitForCondition(t, 3*time.Second, "all concurrent events delivered", func() bool {
			return sink.Len() == totalEvents && state.metrics.spoolBytes.Load() == 0
		})
	})
}

func TestSpoolBackpressureNoDeadlockUnderRace(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 10 * 1024 * 1024
	cfg.spoolFsync = false
	// Very tight queue depth and byte budget to force heavy backpressure on both deliveryQueue and maxQueueBytes.
	cfg.deliveryQueueSize = 2
	cfg.maxQueueBytes = 128

	sink := &slowCapturedSink{delay: 1 * time.Millisecond}
	state := newTestSpoolState(t, cfg, sink)
	defer state.closeReliability()

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	const workers = 10
	const batchesPerWorker = 4
	const eventsPerBatch = 3
	const totalEvents = workers * batchesPerWorker * eventsPerBatch

	start := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, workers*batchesPerWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for b := 0; b < batchesPerWorker; b++ {
				events := make([][]byte, eventsPerBatch)
				for i := 0; i < eventsPerBatch; i++ {
					events[i] = []byte(fmt.Sprintf(`{"event_id":"bp-%d-%d-%d","event":"x","timestamp":"2026-12-11T00:00:00Z"}`, workerID, b, i))
				}
				errs := state.appendAndEnqueueSpoolBatch(context.Background(), events)
				for i, err := range errs {
					if err != nil {
						errCh <- fmt.Errorf("worker %d batch %d event %d: %w", workerID, b, i, err)
						return
					}
				}
			}
		}(w)
	}

	go func() {
		wg.Wait()
		close(done)
	}()

	close(start)
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("deadlock detected under delivery queue and maxQueueBytes backpressure")
	}

	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, "all backpressured events delivered and spool compacted", func() bool {
		return sink.Len() == totalEvents && state.metrics.spoolBytes.Load() == 0 && state.metrics.queueBytes.Load() == 0
	})

	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected out-of-order checkpoint gap under concurrent backpressure: %s", logs.String())
	}
}

func TestSpoolCheckpointingFsyncAwareAndBatched(t *testing.T) {
	t.Run("fsync_false_skips_pos_sync", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.spoolFsync = false

		sink := &capturedSink{}
		state := newTestSpoolState(t, cfg, sink)
		state.spoolCheckpointBatchSize = 2

		events := make([][]byte, 10)
		for i := 0; i < 10; i++ {
			events[i] = []byte(fmt.Sprintf(`{"event_id":"nosync-%d","event":"a"}`, i))
		}
		if _, err := state.handleIngestBatch(context.Background(), events); err != nil {
			t.Fatalf("handleIngestBatch: %v", err)
		}

		waitForCondition(t, 2*time.Second, "all events delivered", func() bool {
			return sink.Len() == 10 && state.metrics.spoolBytes.Load() == 0
		})
		state.closeReliability()

		if got := state.spoolPosSyncs.Load(); got != 0 {
			t.Fatalf("spoolPosSyncs = %d, want 0 when reliability.fsync is false", got)
		}
		if got := state.spoolPosSaves.Load(); got == 0 {
			t.Fatal("expected at least one .pos save on compaction/shutdown")
		}
	})

	t.Run("fsync_true_coalesces_pos_writes_and_flushes_on_truncation_and_shutdown", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.spoolFsync = true

		spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
		spoolFile, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("open spool: %v", err)
		}

		state := &collectorState{
			cfg:                      cfg,
			spoolFile:                spoolFile,
			spoolPosFile:             spoolPath + ".pos",
			spoolCheckpointBatchSize: 5,
			spoolCheckpointInterval:  time.Hour,
		}

		const total = 12
		items := make([]spoolDelivery, total)
		for i := 0; i < total; i++ {
			item, err := state.appendSpool([]byte(fmt.Sprintf(`{"event_id":"batched-%d","event":"a"}`, i)))
			if err != nil {
				t.Fatalf("appendSpool %d: %v", i, err)
			}
			items[i] = item
		}

		// Deliver first 11 items (below total so no truncation yet).
		// With batch size 5, saves happen at item 5 and item 10 => 2 saves, NOT 11.
		for i := 0; i < total-1; i++ {
			state.markSpoolDelivered(items[i])
		}
		if got := state.spoolPosSaves.Load(); got != 2 {
			t.Fatalf("spoolPosSaves after 11 deliveries (batch=5) = %d, want 2", got)
		}
		if got := state.spoolPosSyncs.Load(); got != 2 {
			t.Fatalf("spoolPosSyncs after 11 deliveries (batch=5) = %d, want 2", got)
		}

		// Verify shutdown flushes dirty .pos before closing.
		state.closeReliability()
		if got := state.spoolPosSaves.Load(); got != 3 {
			t.Fatalf("spoolPosSaves after closeReliability = %d, want 3", got)
		}
		rawPos, err := os.ReadFile(state.spoolPosFile)
		if err != nil {
			t.Fatalf("read .pos after shutdown: %v", err)
		}
		var pos struct {
			ProcessedPos int64 `json:"processed_pos"`
		}
		if err := json.Unmarshal(rawPos, &pos); err != nil {
			t.Fatalf("unmarshal .pos: %v", err)
		}
		if pos.ProcessedPos != items[total-2].endOffset {
			t.Fatalf("persisted processed_pos = %d, want %d", pos.ProcessedPos, items[total-2].endOffset)
		}
	})
}

func TestSpoolCrashRecoveryBetweenBatchedCheckpoints(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	spoolFile, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open spool: %v", err)
	}

	// Simulate collector 1 writing 5 events and delivering 3 of them with batch size 2:
	// - Events 0 and 1 flush .pos to items[1].endOffset
	// - Event 2 advances spoolProcessedPos in memory only (dirty, not flushed yet)
	// - Collector "crashes" without calling closeReliability()
	state1 := &collectorState{
		cfg:                      cfg,
		spoolFile:                spoolFile,
		spoolPosFile:             spoolPath + ".pos",
		spoolCheckpointBatchSize: 2,
		spoolCheckpointInterval:  time.Hour,
	}
	items := make([]spoolDelivery, 5)
	for i := 0; i < 5; i++ {
		item, err := state1.appendSpool([]byte(fmt.Sprintf(`{"event_id":"crash-%d","event":"payload"}`, i)))
		if err != nil {
			t.Fatalf("appendSpool %d: %v", i, err)
		}
		items[i] = item
	}
	state1.markSpoolDelivered(items[0])
	state1.markSpoolDelivered(items[1]) // flushes .pos to items[1].endOffset
	state1.markSpoolDelivered(items[2]) // in-memory only; crash before flush
	_ = spoolFile.Close()

	// Restart collector 2 on the same spoolDir.
	sink2 := &capturedSink{}
	state2 := newTestSpoolState(t, cfg, sink2)
	defer state2.closeReliability()

	// Replay should start at items[1].endOffset and deliver events 2, 3, 4 (3 events total),
	// without replaying already-checkpointed events 0 and 1.
	waitForCondition(t, 2*time.Second, "crash recovery replay delivered events 2..4", func() bool {
		return sink2.Len() == 3 && state2.metrics.spoolBytes.Load() == 0
	})

	sink2.mu.Lock()
	defer sink2.mu.Unlock()
	for i, ev := range sink2.events {
		wantID := fmt.Sprintf(`"crash-%d"`, i+2)
		if !strings.Contains(string(ev), wantID) {
			t.Fatalf("replayed event[%d] = %s, want event_id %s", i, string(ev), wantID)
		}
	}
}

type delayedErrSink struct {
	delay       time.Duration
	err         error
	startedOnce sync.Once
	started     chan struct{}
	gate        <-chan struct{}
}

func (s *delayedErrSink) Name() string { return "delayed-err" }

func (s *delayedErrSink) WriteEvent(ctx context.Context, _ []byte, _ *collectorevent.Event) error {
	if s.started != nil {
		s.startedOnce.Do(func() { close(s.started) })
	}
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.err
}

func (s *delayedErrSink) Flush(_ context.Context) error { return nil }
func (s *delayedErrSink) Close(_ context.Context) error { return nil }

func assertNoBadSpoolRecords(t *testing.T, spoolPath string) {
	t.Helper()
	badPath := spoolPath + ".bad.ndjson"
	st, err := os.Stat(badPath)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		t.Fatalf("stat %s: %v", badPath, err)
	}
	if st.Size() != 0 {
		raw, _ := os.ReadFile(badPath)
		t.Fatalf("expected 0 bytes in %s, got %d bytes: %s", badPath, st.Size(), string(raw))
	}
}

func extractTestEventIDs(t *testing.T, events [][]byte) []string {
	t.Helper()
	ids := make([]string, len(events))
	for i, raw := range events {
		var env struct {
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("unmarshal event[%d] %q: %v", i, string(raw), err)
		}
		ids[i] = env.EventID
	}
	return ids
}

func TestSpoolRestartAppendsAtEOF(t *testing.T) {
	t.Run("pos_zero", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.spoolFsync = true

		spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)

		// Phase 1: ingest events with failing sink so they remain pending with .pos == 0.
		state1 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
		resp, err := state1.handleIngestBatch(context.Background(), [][]byte{
			[]byte(`{"event_id":"pre-0","event":"before-restart"}`),
			[]byte(`{"event_id":"pre-1","event":"before-restart"}`),
			[]byte(`{"event_id":"pre-2","event":"before-restart"}`),
		})
		if err != nil || resp.Accepted != 3 {
			t.Fatalf("phase 1 handleIngestBatch = (%d, %v), want (3, nil)", resp.Accepted, err)
		}
		state1.closeReliability()

		preBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 1: %v", err)
		}
		if len(preBytes) == 0 {
			t.Fatal("expected non-empty spool after phase 1")
		}

		// Phase 2: restart with failing sink (no truncation) and ingest new events.
		state2 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
		resp2, err := state2.handleIngestBatch(context.Background(), [][]byte{
			[]byte(`{"event_id":"post-0","event":"after-restart"}`),
			[]byte(`{"event_id":"post-1","event":"after-restart"}`),
		})
		if err != nil || resp2.Accepted != 2 {
			t.Fatalf("phase 2 handleIngestBatch = (%d, %v), want (2, nil)", resp2.Accepted, err)
		}
		state2.closeReliability()

		postBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 2: %v", err)
		}
		if !bytes.HasPrefix(postBytes, preBytes) {
			t.Fatalf("phase 2 overwrote pre-restart spool bytes:\npre:  %q\npost: %q", string(preBytes), string(postBytes))
		}
		if len(postBytes) <= len(preBytes) {
			t.Fatalf("expected spool to grow past %d bytes, got %d", len(preBytes), len(postBytes))
		}
		assertNoBadSpoolRecords(t, spoolPath)

		// Phase 3: second restart with working sink must deliver all 5 events cleanly.
		sink3 := &capturedSink{}
		state3 := newTestSpoolState(t, cfg, sink3)
		defer state3.closeReliability()

		waitForCondition(t, 2*time.Second, "all 5 events delivered after second restart", func() bool {
			return sink3.Len() == 5 && state3.metrics.spoolBytes.Load() == 0
		})
		assertNoBadSpoolRecords(t, spoolPath)

		sink3.mu.Lock()
		gotIDs := extractTestEventIDs(t, sink3.events)
		sink3.mu.Unlock()
		wantIDs := []string{"pre-0", "pre-1", "pre-2", "post-0", "post-1"}
		if strings.Join(gotIDs, ",") != strings.Join(wantIDs, ",") {
			t.Fatalf("delivered IDs = %v, want %v", gotIDs, wantIDs)
		}
	})

	t.Run("pos_nonzero", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.spoolFsync = true

		spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
		spoolFile, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("open spool: %v", err)
		}

		// Phase 1: write 4 events and checkpoint first 2 so .pos > 0 while 2 remain pending.
		state1 := &collectorState{
			cfg:                      cfg,
			spoolFile:                spoolFile,
			spoolPosFile:             spoolPath + ".pos",
			spoolCheckpointBatchSize: 2,
			spoolCheckpointInterval:  time.Hour,
		}
		items := make([]spoolDelivery, 4)
		for i := 0; i < 4; i++ {
			item, err := state1.appendSpool([]byte(fmt.Sprintf(`{"event_id":"pos-%d","event":"checkpointed-prefix-payload"}`, i)))
			if err != nil {
				t.Fatalf("appendSpool %d: %v", i, err)
			}
			items[i] = item
		}
		state1.markSpoolDelivered(items[0])
		state1.markSpoolDelivered(items[1]) // persists .pos = items[1].endOffset > 0
		if err := spoolFile.Close(); err != nil {
			t.Fatalf("close spool: %v", err)
		}

		preBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 1: %v", err)
		}

		// Phase 2: restart with failing sink and ingest a short event smaller than .pos
		// (would have been silently dropped if written at offset 0) plus a second event.
		state2 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
		shortEvent := []byte(`{"event_id":"short-1","event":"s"}`)
		if int64(len(shortEvent)+1) >= items[1].endOffset {
			t.Fatalf("test setup error: shortEvent (%d) must be smaller than .pos (%d)", len(shortEvent)+1, items[1].endOffset)
		}
		resp2, err := state2.handleIngestBatch(context.Background(), [][]byte{
			shortEvent,
			[]byte(`{"event_id":"after-pos-2","event":"after-restart"}`),
		})
		if err != nil || resp2.Accepted != 2 {
			t.Fatalf("phase 2 handleIngestBatch = (%d, %v), want (2, nil)", resp2.Accepted, err)
		}
		state2.closeReliability()

		postBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 2: %v", err)
		}
		if !bytes.HasPrefix(postBytes, preBytes) {
			t.Fatalf("phase 2 overwrote pre-restart spool bytes:\npre:  %q\npost: %q", string(preBytes), string(postBytes))
		}
		assertNoBadSpoolRecords(t, spoolPath)

		// Phase 3: second restart with working sink must deliver pending pos-2, pos-3 and both new events.
		sink3 := &capturedSink{}
		state3 := newTestSpoolState(t, cfg, sink3)
		defer state3.closeReliability()

		waitForCondition(t, 2*time.Second, "all 4 remaining events delivered after second restart", func() bool {
			return sink3.Len() == 4 && state3.metrics.spoolBytes.Load() == 0
		})
		assertNoBadSpoolRecords(t, spoolPath)

		sink3.mu.Lock()
		gotIDs := extractTestEventIDs(t, sink3.events)
		sink3.mu.Unlock()
		wantIDs := []string{"pos-2", "pos-3", "short-1", "after-pos-2"}
		if strings.Join(gotIDs, ",") != strings.Join(wantIDs, ",") {
			t.Fatalf("delivered IDs = %v, want %v", gotIDs, wantIDs)
		}
	})

	t.Run("direct_appendSpool_after_restart", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.spoolFsync = true

		spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)

		// Phase 1: seed pending spool events.
		state1 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
		resp, err := state1.handleIngestBatch(context.Background(), [][]byte{
			[]byte(`{"event_id":"dir-pre-0","event":"before"}`),
			[]byte(`{"event_id":"dir-pre-1","event":"before"}`),
		})
		if err != nil || resp.Accepted != 2 {
			t.Fatalf("phase 1 handleIngestBatch = (%d, %v), want (2, nil)", resp.Accepted, err)
		}
		state1.closeReliability()

		preBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 1: %v", err)
		}

		// Phase 2: restart with failing sink and call appendSpool directly.
		state2 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
		item, err := state2.appendSpool([]byte(`{"event_id":"dir-post-0","event":"direct-after-restart"}`))
		if err != nil {
			t.Fatalf("direct appendSpool after restart: %v", err)
		}
		if item.startOffset != int64(len(preBytes)) {
			t.Fatalf("direct appendSpool startOffset = %d, want %d (EOF)", item.startOffset, len(preBytes))
		}
		state2.closeReliability()

		postBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 2: %v", err)
		}
		if !bytes.HasPrefix(postBytes, preBytes) {
			t.Fatalf("direct appendSpool overwrote pre-restart spool bytes:\npre:  %q\npost: %q", string(preBytes), string(postBytes))
		}
		assertNoBadSpoolRecords(t, spoolPath)

		// Phase 3: second restart with working sink delivers all 3 events.
		sink3 := &capturedSink{}
		state3 := newTestSpoolState(t, cfg, sink3)
		defer state3.closeReliability()

		waitForCondition(t, 2*time.Second, "all 3 events delivered after second restart", func() bool {
			return sink3.Len() == 3 && state3.metrics.spoolBytes.Load() == 0
		})
		assertNoBadSpoolRecords(t, spoolPath)

		sink3.mu.Lock()
		gotIDs := extractTestEventIDs(t, sink3.events)
		sink3.mu.Unlock()
		wantIDs := []string{"dir-pre-0", "dir-pre-1", "dir-post-0"}
		if strings.Join(gotIDs, ",") != strings.Join(wantIDs, ",") {
			t.Fatalf("delivered IDs = %v, want %v", gotIDs, wantIDs)
		}
	})

	t.Run("concurrent_ingest_during_replay", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.spoolFsync = true
		cfg.deliveryQueueSize = 4

		spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)

		const replayCount = 12
		state1 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
		seedEvents := make([][]byte, replayCount)
		for i := 0; i < replayCount; i++ {
			seedEvents[i] = []byte(fmt.Sprintf(`{"event_id":"replay-%d","event":"seeded"}`, i))
		}
		resp, err := state1.handleIngestBatch(context.Background(), seedEvents)
		if err != nil || resp.Accepted != replayCount {
			t.Fatalf("phase 1 handleIngestBatch = (%d, %v), want (%d, nil)", resp.Accepted, err, replayCount)
		}
		state1.closeReliability()

		preBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 1: %v", err)
		}

		// Phase 2: restart with a gated, delayed failing sink so replaySpool is actively
		// scanning and enqueuing while concurrent ingest goroutines write to the spool.
		started := make(chan struct{})
		gate := make(chan struct{})
		sink2 := &delayedErrSink{
			delay:   2 * time.Millisecond,
			err:     context.DeadlineExceeded,
			started: started,
			gate:    gate,
		}
		state2 := &collectorState{
			cfg:         cfg,
			ingestSink:  sink2,
			rateLimiter: rate.NewLimiter(rate.Inf, 100000),
			rng:         randSourceForTests(),
		}
		state2.ready.Store(true)
		state2.sinkHealthy.Store(true)
		state2.spoolHealthy.Store(true)
		state2.diskHealthy.Store(true)

		initErrCh := make(chan error, 1)
		go func() {
			initErrCh <- state2.initReliability()
		}()

		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for replay delivery to start")
		}

		const workers = 3
		const eventsPerWorker = 3
		const liveCount = workers * eventsPerWorker
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				batch := make([][]byte, eventsPerWorker)
				for i := 0; i < eventsPerWorker; i++ {
					batch[i] = []byte(fmt.Sprintf(`{"event_id":"live-%d-%d","event":"during-replay"}`, workerID, i))
				}
				r, err := state2.handleIngestBatch(context.Background(), batch)
				if err != nil {
					errCh <- fmt.Errorf("worker %d handleIngestBatch: %w", workerID, err)
					return
				}
				if r.Accepted != eventsPerWorker {
					errCh <- fmt.Errorf("worker %d accepted = %d, want %d", workerID, r.Accepted, eventsPerWorker)
				}
			}(w)
		}

		// Release deliveryWorker so replaySpool and concurrent ingesters progress together.
		close(gate)

		if err := <-initErrCh; err != nil {
			t.Fatalf("phase 2 initReliability: %v", err)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		state2.closeReliability()

		postBytes, err := os.ReadFile(spoolPath)
		if err != nil {
			t.Fatalf("read spool after phase 2: %v", err)
		}
		if !bytes.HasPrefix(postBytes, preBytes) {
			t.Fatalf("concurrent ingest during replay overwrote pre-restart spool bytes")
		}
		assertNoBadSpoolRecords(t, spoolPath)

		// Phase 3: second restart with working sink must deliver all replay + live events.
		const totalEvents = replayCount + liveCount
		sink3 := &capturedSink{}
		state3 := newTestSpoolState(t, cfg, sink3)
		defer state3.closeReliability()

		waitForCondition(t, 3*time.Second, "all replayed and live events delivered after second restart", func() bool {
			return sink3.Len() == totalEvents && state3.metrics.spoolBytes.Load() == 0
		})
		assertNoBadSpoolRecords(t, spoolPath)

		sink3.mu.Lock()
		gotIDs := extractTestEventIDs(t, sink3.events)
		sink3.mu.Unlock()

		seen := make(map[string]int, len(gotIDs))
		for _, id := range gotIDs {
			seen[id]++
		}
		if len(seen) != totalEvents {
			t.Fatalf("delivered %d unique events (total %d), want %d: %v", len(seen), len(gotIDs), totalEvents, gotIDs)
		}
		for i := 0; i < replayCount; i++ {
			id := fmt.Sprintf("replay-%d", i)
			if seen[id] != 1 {
				t.Fatalf("expected event %q exactly once, got %d", id, seen[id])
			}
		}
		for w := 0; w < workers; w++ {
			for i := 0; i < eventsPerWorker; i++ {
				id := fmt.Sprintf("live-%d-%d", w, i)
				if seen[id] != 1 {
					t.Fatalf("expected event %q exactly once, got %d", id, seen[id])
				}
			}
		}
	})
}

func TestSpoolGroupCommitRollbackOnSyncFailure(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true

	sink := &capturedSink{}
	state := newTestSpoolState(t, cfg, sink)
	defer state.closeReliability()

	// First commit a valid event so groupStartOffset > 0.
	// Pause delivery by using a failing sync hook after capturing baseline offset.
	// Use appendSpool directly to keep baseline record in file without truncating.
	baseItem, err := state.appendSpool([]byte(`{"event_id":"base-1","event":"ok"}`))
	if err != nil {
		t.Fatalf("append base event: %v", err)
	}
	baseOffset := baseItem.endOffset

	var failNext atomic.Bool
	failNext.Store(true)
	state.spoolSyncHook = func(f *os.File) error {
		if failNext.CompareAndSwap(true, false) {
			return errors.New("injected sync failure")
		}
		return f.Sync()
	}

	errs := state.appendAndEnqueueSpoolBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"fail-1","event":"bad"}`),
		[]byte(`{"event_id":"fail-2","event":"bad"}`),
	})
	if len(errs) != 2 || errs[0] == nil || errs[1] == nil {
		t.Fatalf("expected both events to fail on sync error, got %v", errs)
	}

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	st, err := os.Stat(spoolPath)
	if err != nil {
		t.Fatalf("stat spool: %v", err)
	}
	if st.Size() != baseOffset {
		t.Fatalf("spool file size after rollback = %d, want %d", st.Size(), baseOffset)
	}

	state.spoolMu.Lock()
	gotOffset := state.spoolWriteOffset
	state.spoolMu.Unlock()
	if gotOffset != baseOffset {
		t.Fatalf("spoolWriteOffset after rollback = %d, want %d", gotOffset, baseOffset)
	}

	// Subsequent write after transient sync error succeeds cleanly.
	errs2 := state.appendAndEnqueueSpoolBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"recover-1","event":"good"}`),
	})
	if len(errs2) != 1 || errs2[0] != nil {
		t.Fatalf("expected recovery write to succeed, got %v", errs2)
	}
}

func TestSpoolEncryptedGroupCommitAndCrashReplay(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.storageEncryptionKey = "group-commit-secret-key"

	// Phase 1: ingest batch with failing sink so events stay in encrypted spool.
	state1 := newTestSpoolState(t, cfg, errSink{err: context.DeadlineExceeded})
	events := [][]byte{
		[]byte(`{"event_id":"enc-1","event":"secret-1"}`),
		[]byte(`{"event_id":"enc-2","event":"secret-2"}`),
		[]byte(`{"event_id":"enc-3","event":"secret-3"}`),
	}
	resp, err := state1.handleIngestBatch(context.Background(), events)
	if err != nil || resp.Accepted != 3 {
		t.Fatalf("handleIngestBatch = (%d, %v), want (3, nil)", resp.Accepted, err)
	}
	if got := state1.spoolFileSyncs.Load(); got != 1 {
		t.Fatalf("expected 1 fsync for 3-event encrypted batch, got %d", got)
	}
	state1.closeReliability()

	// Verify on-disk spool contains encrypted blobs (not plaintext).
	rawSpool, err := os.ReadFile(filepath.Join(cfg.spoolDir, cfg.spoolFile))
	if err != nil {
		t.Fatalf("read spool: %v", err)
	}
	if strings.Contains(string(rawSpool), "secret-1") {
		t.Fatal("encrypted spool leaked plaintext")
	}

	// Phase 2: restart with working sink and verify all 3 encrypted events replay and decrypt.
	sink2 := &capturedSink{}
	state2 := newTestSpoolState(t, cfg, sink2)
	defer state2.closeReliability()

	waitForCondition(t, 2*time.Second, "encrypted replay delivered all 3 events", func() bool {
		return sink2.Len() == 3 && state2.metrics.spoolBytes.Load() == 0
	})
}

func BenchmarkSpoolGroupCommitFsync(b *testing.B) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = b.TempDir()
	cfg.maxSpoolBytes = 256 * 1024 * 1024
	cfg.deliveryQueueSize = 8192
	cfg.spoolFsync = true

	sink := &capturedSink{}
	state := newTestSpoolState(b, cfg, sink)
	defer state.closeReliability()

	batch := [][]byte{
		[]byte(`{"event_id":"bench-1","event":"click","ts":1}`),
		[]byte(`{"event_id":"bench-2","event":"click","ts":2}`),
		[]byte(`{"event_id":"bench-3","event":"click","ts":3}`),
		[]byte(`{"event_id":"bench-4","event":"click","ts":4}`),
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			errs := state.appendAndEnqueueSpoolBatch(context.Background(), batch)
			for _, err := range errs {
				if err != nil {
					b.Errorf("appendAndEnqueueSpoolBatch: %v", err)
					return
				}
			}
		}
	})
	b.StopTimer()

	totalEvents := float64(b.N * len(batch))
	syncs := float64(state.spoolFileSyncs.Load())
	if totalEvents > 0 {
		b.ReportMetric(syncs/totalEvents, "fsyncs/event")
	}
}
