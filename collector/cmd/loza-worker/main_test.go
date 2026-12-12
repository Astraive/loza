package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	processing "github.com/astraive/loza/collector/internal/processing"
)

func TestLoadWorkerConfigFromArgsExplicitMissingConfigFileFails(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
	_, err := loadWorkerConfigFromArgs([]string{"-c", missing})
	if err == nil {
		t.Fatal("expected an explicit -c pointing at a missing file to fail")
	}
	if !strings.Contains(err.Error(), "config file") || !strings.Contains(err.Error(), missing) {
		t.Fatalf("expected an error identifying the missing config file, got: %v", err)
	}
}

type testSink struct {
	mu     sync.Mutex
	writes int
	err    error
}

func (s *testSink) Name() string { return "test" }

func (s *testSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	return s.err
}

func (s *testSink) Flush(context.Context) error { return nil }
func (s *testSink) Close(context.Context) error { return nil }

func TestWatchSignalsExitsWhenContextCanceledElsewhere(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, exited := watchSignals(ctx, cancel, syscall.SIGINT)
	defer stop()

	// Simulate shutdown triggered by a path other than a delivered signal.
	cancel()
	select {
	case <-exited:
	case <-time.After(2 * time.Second):
		t.Fatal("signal watcher leaked after context was canceled without a signal")
	}
}

func TestWatchSignalsStopReleasesWatcher(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop, exited := watchSignals(ctx, cancel, syscall.SIGINT)

	// The context is intentionally left uncanceled: only the done channel can
	// release the watcher here. Without it stop() blocks forever.
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("stop() did not release the signal watcher")
	}
	select {
	case <-exited:
	default:
		t.Fatal("watcher goroutine did not exit")
	}
}

func TestHandleRecordDoesNotCommitWhenProcessingFails(t *testing.T) {
	sink := &testSink{err: errors.New("primary failed")}
	processor, err := processing.New(processing.Config{
		DeliveryPolicy:      "require_primary",
		RetryEnabled:        true,
		RetryMaxAttempts:    1,
		RetryInitialBackoff: time.Millisecond,
		RetryMaxBackoff:     time.Millisecond,
		ValidateJSONObjects: true,
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()

	state := &workerState{
		processor: processor,
		sinks:     []processing.NamedSink{{Name: "primary", Sink: sink}},
	}
	committed := 0
	nacked := 0
	state.handleRecord(context.Background(), queueRecord{
		value: []byte(`{"event":"a"}`),
		commit: func(context.Context) error {
			committed++
			return nil
		},
		nack: func(context.Context, error) error {
			nacked++
			return nil
		},
	})
	if committed != 0 {
		t.Fatalf("expected zero commits on retryable failure, got %d", committed)
	}
	if nacked != 1 {
		t.Fatalf("expected nack on retryable failure, got %d", nacked)
	}
}

func TestHandleRecordCommitsInvalidEvent(t *testing.T) {
	processor, err := processing.New(processing.Config{
		ValidateJSONObjects: true,
	}, &testSink{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()

	state := &workerState{processor: processor}
	committed := 0
	state.handleRecord(context.Background(), queueRecord{
		value: []byte(`123`),
		commit: func(context.Context) error {
			committed++
			return nil
		},
	})
	if committed != 1 {
		t.Fatalf("expected commit for invalid record, got %d", committed)
	}
}

type closeCountingReader struct {
	mu      sync.Mutex
	closes  int
	closeFn func() error
}

func (r *closeCountingReader) Poll(context.Context, time.Duration) ([]queueRecord, error) {
	return nil, nil
}

func (r *closeCountingReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closes++
	if r.closeFn != nil {
		return r.closeFn()
	}
	return nil
}

func (r *closeCountingReader) closeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closes
}

// Reproduces the shutdown path in runWorker: a deferred Close plus an explicit
// Close. The underlying reader must be closed exactly once even though Close is
// invoked twice (kgo.Client.Close is not idempotent).
func TestCloseOnceReaderClosesUnderlyingReaderOnce(t *testing.T) {
	base := &closeCountingReader{}
	reader := &closeOnceReader{queueReader: base}

	// Simulate the explicit shutdown call followed by the deferred cleanup.
	if err := reader.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if got := base.closeCount(); got != 1 {
		t.Fatalf("underlying reader closed %d times, want 1", got)
	}
}

func TestCloseOnceReaderPropagatesFirstErrorWithoutReclosing(t *testing.T) {
	wantErr := errors.New("close failed")
	base := &closeCountingReader{closeFn: func() error { return wantErr }}
	reader := &closeOnceReader{queueReader: base}

	if err := reader.Close(); !errors.Is(err, wantErr) {
		t.Fatalf("first close error = %v, want %v", err, wantErr)
	}
	if err := reader.Close(); !errors.Is(err, wantErr) {
		t.Fatalf("second close error = %v, want %v", err, wantErr)
	}
	if got := base.closeCount(); got != 1 {
		t.Fatalf("underlying reader closed %d times, want 1", got)
	}
}

type stubQueueReader struct {
	calls int
	poll  func(call int) ([]queueRecord, error)
}

func (r *stubQueueReader) Poll(context.Context, time.Duration) ([]queueRecord, error) {
	r.calls++
	if r.poll == nil {
		return nil, nil
	}
	return r.poll(r.calls)
}

func (r *stubQueueReader) Close() error { return nil }

// TestRunThrottlesPersistentPollErrors reproduces the reported behavior: with
// the old code a permanent Poll error spun thousands of times in this window.
func TestRunThrottlesPersistentPollErrors(t *testing.T) {
	originalSleep := sleepWithContext
	sleepWithContext = sleepWithContextReal
	defer func() { sleepWithContext = originalSleep }()

	reader := &stubQueueReader{poll: func(int) ([]queueRecord, error) {
		return nil, errors.New("broker unavailable")
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	err := (&workerState{}).run(ctx, reader)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run error = %v, want context.DeadlineExceeded", err)
	}
	if reader.calls == 0 {
		t.Fatal("Poll was never called")
	}
	if reader.calls > 10 {
		t.Fatalf("Poll called %d times in 150ms; expected bounded backoff", reader.calls)
	}
}

// TestRunPollErrorBackoffIsBounded checks that consecutive failures back off
// exponentially, capped at workerPollErrorMaxBackoff.
func TestRunPollErrorBackoffIsBounded(t *testing.T) {
	originalSleep := sleepWithContext
	defer func() { sleepWithContext = originalSleep }()

	var waits []time.Duration
	sleepWithContext = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		if len(waits) == 8 {
			return context.Canceled // simulate shutdown during backoff
		}
		return nil
	}
	reader := &stubQueueReader{poll: func(int) ([]queueRecord, error) {
		return nil, errors.New("persistent failure")
	}}

	err := (&workerState{}).run(context.Background(), reader)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("run error = %v, want context.Canceled", err)
	}
	// Build the expectation explicitly: double each time, capped at the max.
	want := make([]time.Duration, 0, 8)
	current := workerPollErrorBackoff
	for i := 0; i < 8; i++ {
		want = append(want, current)
		current *= 2
		if current > workerPollErrorMaxBackoff {
			current = workerPollErrorMaxBackoff
		}
	}
	if len(waits) != len(want) {
		t.Fatalf("backoff waits = %v, want %v", waits, want)
	}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("backoff waits = %v, want %v", waits, want)
		}
	}
	if reader.calls != len(want) {
		t.Fatalf("Poll called %d times, want %d", reader.calls, len(want))
	}
}

// TestRunPollErrorBackoffResetsOnSuccess checks that a successful poll clears
// the consecutive-failure streak so a later isolated error is retried quickly.
func TestRunPollErrorBackoffResetsOnSuccess(t *testing.T) {
	originalSleep := sleepWithContext
	defer func() { sleepWithContext = originalSleep }()

	var waits []time.Duration
	sleepWithContext = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		if len(waits) == 4 {
			return context.Canceled
		}
		return nil
	}
	reader := &stubQueueReader{poll: func(call int) ([]queueRecord, error) {
		if call == 3 {
			return nil, nil // successful (empty) poll
		}
		return nil, errors.New("transient failure")
	}}

	err := (&workerState{}).run(context.Background(), reader)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("run error = %v, want context.Canceled", err)
	}
	want := []time.Duration{
		workerPollErrorBackoff,
		2 * workerPollErrorBackoff,
		workerPollErrorBackoff,
		2 * workerPollErrorBackoff,
	}
	if len(waits) != len(want) {
		t.Fatalf("backoff waits = %v, want %v", waits, want)
	}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("backoff waits = %v, want %v", waits, want)
		}
	}
}

func TestLoadWorkerConfigFromArgsQueueOverrides(t *testing.T) {
	t.Setenv("COLLECTOR_KAFKA_BROKERS", "k1:9092,k2:9092")
	t.Setenv("COLLECTOR_KAFKA_TOPIC", "topic-a")
	t.Setenv("LOZA_WORKER_CONSUMER_GROUP", "group-a")
	t.Setenv("LOZA_WORKER_POLL_TIMEOUT", "4s")

	cfg, err := loadWorkerConfigFromArgs(nil)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if len(cfg.kafkaBrokers) != 2 || cfg.kafkaBrokers[0] != "k1:9092" {
		t.Fatalf("unexpected brokers: %#v", cfg.kafkaBrokers)
	}
	if cfg.kafkaTopic != "topic-a" {
		t.Fatalf("unexpected topic: %q", cfg.kafkaTopic)
	}
	if cfg.workerConsumerGroup != "group-a" {
		t.Fatalf("unexpected consumer group: %q", cfg.workerConsumerGroup)
	}
	if cfg.workerPollTimeout != 4*time.Second {
		t.Fatalf("unexpected poll timeout: %s", cfg.workerPollTimeout)
	}
}

type orderedTestSink struct {
	mu       sync.Mutex
	writeFn  func(context.Context, []byte) error
	flushFn  func(context.Context) error
	writes   int
	flushes  int
	timeline *[]string
}

func (s *orderedTestSink) Name() string { return "ordered-test" }

func (s *orderedTestSink) WriteEvent(ctx context.Context, raw []byte, _ *collectorevent.Event) error {
	s.mu.Lock()
	s.writes++
	if s.timeline != nil {
		*s.timeline = append(*s.timeline, "write")
	}
	fn := s.writeFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, raw)
	}
	return nil
}

func (s *orderedTestSink) Flush(ctx context.Context) error {
	s.mu.Lock()
	s.flushes++
	if s.timeline != nil {
		*s.timeline = append(*s.timeline, "flush")
	}
	fn := s.flushFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

func (s *orderedTestSink) Close(context.Context) error { return nil }

func TestWorkerRunStopsOnContextCancellationAndCommitsOnlyProcessed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var timeline []string
	sink := &orderedTestSink{
		timeline: &timeline,
		writeFn: func(_ context.Context, _ []byte) error {
			// Cancel context immediately after the first record finishes writing,
			// simulating SIGTERM arriving mid-batch.
			cancel()
			return nil
		},
	}
	processor, err := processing.New(processing.Config{
		ValidateJSONObjects: true,
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()

	committed := make([]int, 0, 3)
	records := []queueRecord{
		{
			value: []byte(`{"event_id":"e1","event":"a"}`),
			commit: func(context.Context) error {
				committed = append(committed, 0)
				return nil
			},
		},
		{
			value: []byte(`{"event_id":"e2","event":"b"}`),
			commit: func(context.Context) error {
				committed = append(committed, 1)
				return nil
			},
		},
		{
			value: []byte(`{"event_id":"e3","event":"c"}`),
			commit: func(context.Context) error {
				committed = append(committed, 2)
				return nil
			},
		},
	}

	reader := &stubQueueReader{
		poll: func(call int) ([]queueRecord, error) {
			if call == 1 {
				return records, nil
			}
			return nil, context.Canceled
		},
	}

	state := &workerState{
		processor: processor,
		sinks:     []processing.NamedSink{{Name: "primary", Sink: sink}},
	}
	runErr := state.run(ctx, reader)
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("run err = %v, want context.Canceled", runErr)
	}
	if sink.writes != 1 {
		t.Fatalf("writes = %d, want 1 (loop must stop on cancellation)", sink.writes)
	}
	if len(committed) != 0 {
		t.Fatalf("committed = %v, want zero commits when ctx canceled during record processing", committed)
	}
}

func TestWorkerRunMidBatchCancelFlushesAndCommitsPreviouslyProcessedRecords(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var timeline []string
	writeCount := 0
	sink := &orderedTestSink{
		writeFn: func(_ context.Context, _ []byte) error {
			mu.Lock()
			writeCount++
			n := writeCount
			timeline = append(timeline, "write")
			mu.Unlock()
			if n == 1 {
				// Record 0 completes with ctx still active; cancel before record 1 starts.
				return nil
			}
			return nil
		},
		flushFn: func(flushCtx context.Context) error {
			if flushCtx.Err() != nil {
				return flushCtx.Err()
			}
			mu.Lock()
			timeline = append(timeline, "flush")
			mu.Unlock()
			return nil
		},
	}
	// Trigger cancellation after record 0 is processed via a custom sink hook on
	// record 1 or by canceling from a pre-record hook? Instead, verify with 2
	// records where record 0 is processed while ctx is live, and record 1 fails
	// because ctx is canceled during record 1.
	sink.writeFn = func(_ context.Context, raw []byte) error {
		mu.Lock()
		timeline = append(timeline, "write")
		mu.Unlock()
		if strings.Contains(string(raw), "e2") {
			cancel()
			return context.Canceled
		}
		return nil
	}

	processor, err := processing.New(processing.Config{
		ValidateJSONObjects: true,
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()

	var committed []int
	records := []queueRecord{
		{
			value: []byte(`{"event_id":"e1","event":"a"}`),
			commit: func(context.Context) error {
				mu.Lock()
				timeline = append(timeline, "commit-0")
				mu.Unlock()
				committed = append(committed, 0)
				return nil
			},
		},
		{
			value: []byte(`{"event_id":"e2","event":"b"}`),
			commit: func(context.Context) error {
				committed = append(committed, 1)
				return nil
			},
		},
		{
			value: []byte(`{"event_id":"e3","event":"c"}`),
			commit: func(context.Context) error {
				committed = append(committed, 2)
				return nil
			},
		},
	}

	reader := &stubQueueReader{
		poll: func(call int) ([]queueRecord, error) {
			if call == 1 {
				return records, nil
			}
			return nil, context.Canceled
		},
	}

	state := &workerState{
		processor: processor,
		sinks:     []processing.NamedSink{{Name: "primary", Sink: sink}},
	}
	runErr := state.run(ctx, reader)
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("run err = %v, want context.Canceled", runErr)
	}
	if len(committed) != 1 || committed[0] != 0 {
		t.Fatalf("committed = %v, want only [0]", committed)
	}
	wantTimeline := []string{"write", "write", "flush", "commit-0"}
	if strings.Join(timeline, ",") != strings.Join(wantTimeline, ",") {
		t.Fatalf("timeline = %v, want %v", timeline, wantTimeline)
	}
}

func TestWorkerRunFlushesBeforeCommitAndAbortsCommitOnFlushError(t *testing.T) {
	t.Run("flush runs before commit", func(t *testing.T) {
		var mu sync.Mutex
		var timeline []string
		sink := &orderedTestSink{
			timeline: &timeline,
		}
		processor, err := processing.New(processing.Config{
			ValidateJSONObjects: true,
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = processor.Close() }()

		records := []queueRecord{
			{
				value: []byte(`{"event_id":"e1","event":"a"}`),
				commit: func(context.Context) error {
					mu.Lock()
					timeline = append(timeline, "commit-0")
					mu.Unlock()
					return nil
				},
			},
			{
				value: []byte(`{"event_id":"e2","event":"b"}`),
				commit: func(context.Context) error {
					mu.Lock()
					timeline = append(timeline, "commit-1")
					mu.Unlock()
					return nil
				},
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		reader := &stubQueueReader{
			poll: func(call int) ([]queueRecord, error) {
				if call == 1 {
					return records, nil
				}
				cancel()
				return nil, context.Canceled
			},
		}

		state := &workerState{
			processor: processor,
			sinks:     []processing.NamedSink{{Name: "primary", Sink: sink}},
		}
		if err := state.run(ctx, reader); !errors.Is(err, context.Canceled) {
			t.Fatalf("run err = %v, want context.Canceled", err)
		}
		want := []string{"write", "write", "flush", "commit-0", "commit-1"}
		if strings.Join(timeline, ",") != strings.Join(want, ",") {
			t.Fatalf("timeline = %v, want %v", timeline, want)
		}
	})

	t.Run("flush error prevents offset commits", func(t *testing.T) {
		flushErr := errors.New("duckdb disk flush failed")
		sink := &orderedTestSink{
			flushFn: func(context.Context) error {
				return flushErr
			},
		}
		processor, err := processing.New(processing.Config{
			ValidateJSONObjects: true,
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = processor.Close() }()

		commits := 0
		nacks := 0
		records := []queueRecord{
			{
				value:  []byte(`{"event_id":"e1","event":"a"}`),
				commit: func(context.Context) error { commits++; return nil },
				nack:   func(context.Context, error) error { nacks++; return nil },
			},
			{
				value:  []byte(`{"event_id":"e2","event":"b"}`),
				commit: func(context.Context) error { commits++; return nil },
				nack:   func(context.Context, error) error { nacks++; return nil },
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		reader := &stubQueueReader{
			poll: func(call int) ([]queueRecord, error) {
				if call == 1 {
					return records, nil
				}
				cancel()
				return nil, context.Canceled
			},
		}

		state := &workerState{
			processor: processor,
			sinks:     []processing.NamedSink{{Name: "primary", Sink: sink}},
		}
		if err := state.run(ctx, reader); !errors.Is(err, context.Canceled) {
			t.Fatalf("run err = %v, want context.Canceled", err)
		}
		if sink.flushes != 1 {
			t.Fatalf("flushes = %d, want 1", sink.flushes)
		}
		if commits != 0 {
			t.Fatalf("commits = %d, want 0 when Flush fails", commits)
		}
		if nacks != 2 {
			t.Fatalf("nacks = %d, want 2 when Flush fails", nacks)
		}
	})
}

func TestWorkerBatchCommitsInvalidQuarantinedAndDedupedRecords(t *testing.T) {
	quarantinePath := filepath.Join(t.TempDir(), "quarantine.ndjson")
	sink := &orderedTestSink{}
	processor, err := processing.New(processing.Config{
		ValidateJSONObjects: true,
		DedupeEnabled:       true,
		DedupeKey:           "event_id",
		DedupeWindow:        time.Minute,
		Schema: processing.SchemaConfig{
			Mode:           "quarantine",
			SchemaVersion:  "v1",
			EventVersion:   "v1",
			QuarantinePath: quarantinePath,
			Registry: []processing.SchemaRegistryEntry{{
				SchemaVersion:  "v1",
				EventVersion:   "v1",
				RequiredFields: []string{"event_id", "event"},
			}},
		},
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()

	committed := make([]int, 0, 4)
	records := []queueRecord{
		{
			value:  []byte(`{"event_id":"e1","event":"ok"}`),
			commit: func(context.Context) error { committed = append(committed, 0); return nil },
		},
		{
			// Invalid non-JSON object
			value:  []byte(`123`),
			commit: func(context.Context) error { committed = append(committed, 1); return nil },
		},
		{
			// Quarantined (missing required field "event")
			value:  []byte(`{"event_id":"e-bad"}`),
			commit: func(context.Context) error { committed = append(committed, 2); return nil },
		},
		{
			// Duplicate of e1
			value:  []byte(`{"event_id":"e1","event":"ok"}`),
			commit: func(context.Context) error { committed = append(committed, 3); return nil },
		},
	}

	state := &workerState{
		processor: processor,
		sinks:     []processing.NamedSink{{Name: "primary", Sink: sink}},
	}
	state.processBatch(context.Background(), records)

	if sink.flushes != 1 {
		t.Fatalf("flushes = %d, want 1", sink.flushes)
	}
	if len(committed) != 4 {
		t.Fatalf("committed = %v, want all 4 records committed", committed)
	}
}
