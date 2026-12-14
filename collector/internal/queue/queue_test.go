package queue

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// sizeLimitedSink is an in-memory Sink used to exercise queue backpressure
// without any filesystem or network dependency.
type sizeLimitedSink struct {
	mu      sync.Mutex
	batches [][]byte
}

func (s *sizeLimitedSink) WriteEvent(ctx context.Context, data []byte, key []byte) error {
	return s.WriteBatch(ctx, [][]byte{data})
}

func (s *sizeLimitedSink) WriteBatch(ctx context.Context, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, events...)
	return nil
}

func (s *sizeLimitedSink) Flush(ctx context.Context) error { return nil }

func (s *sizeLimitedSink) Close(ctx context.Context) error { return nil }

// newSizeLimitedQueue builds a queue whose only limit is a byte cap: MaxEvents
// is left at 0 (unbounded) so the byte cap is the sole backpressure mechanism.
// The flush loop is effectively disabled so buffered sizes stay deterministic.
func newSizeLimitedQueue(t *testing.T, maxSizeBytes int64) (*Queue, *sizeLimitedSink) {
	t.Helper()
	sink := &sizeLimitedSink{}
	q, err := NewQueue(QueueConfig{
		Directory:     filepath.Join(t.TempDir(), "queue"),
		Sink:          sink,
		MaxEvents:     0,
		MaxSizeBytes:  maxSizeBytes,
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	// Signal shutdown without Queue.Close(): the flush loop may be parked in
	// cond.Wait() and Close does not broadcast after closing stopCh.
	t.Cleanup(func() {
		close(q.stopCh)
		q.cond.Broadcast()
	})
	return q, sink
}

func bufferedState(q *Queue) (int, int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.events), q.queueBytes
}

func TestMaxSizeBytesBackpressureEnqueue(t *testing.T) {
	q, _ := newSizeLimitedQueue(t, 10)

	// Four-byte payloads: the 10-byte cap admits exactly two events.
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("abcd")}); err != nil {
		t.Fatalf("enqueue 0: unexpected error: %v", err)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("efgh")}); err != nil {
		t.Fatalf("enqueue 1: unexpected error: %v", err)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("ijkl")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("enqueue 2: expected ErrQueueFull, got %v", err)
	}

	n, bytes := bufferedState(q)
	if n != 2 || bytes != 8 {
		t.Fatalf("buffered = (%d events, %d bytes), want (2, 8)", n, bytes)
	}
	if got := q.State().Backpressured; got != 1 {
		t.Fatalf("backpressured = %d, want 1", got)
	}
}

func TestMaxSizeBytesBackpressureEnqueueBatch(t *testing.T) {
	q, _ := newSizeLimitedQueue(t, 10)

	errs := q.EnqueueBatch(context.Background(), []Event{
		{Payload: []byte("abcd")},
		{Payload: []byte("efgh")},
		{Payload: []byte("ijkl")}, // would push the total to 12 bytes
	})
	if len(errs) != 3 {
		t.Fatalf("got %d errors, want 3", len(errs))
	}
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("first two events should be enqueued, got %v", errs[:2])
	}
	if !errors.Is(errs[2], ErrQueueFull) {
		t.Fatalf("third event: expected ErrQueueFull, got %v", errs[2])
	}

	n, bytes := bufferedState(q)
	if n != 2 || bytes != 8 {
		t.Fatalf("buffered = (%d events, %d bytes), want (2, 8)", n, bytes)
	}
	if got := q.State().Backpressured; got != 1 {
		t.Fatalf("backpressured = %d, want 1", got)
	}
}

func TestMaxSizeBytesBackpressureReleasedOnFlush(t *testing.T) {
	q, _ := newSizeLimitedQueue(t, 4)

	// A single event larger than the whole cap is rejected even when empty.
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("too-large")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("oversized event: expected ErrQueueFull, got %v", err)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("abcd")}); err != nil {
		t.Fatalf("enqueue within limit: %v", err)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("efgh")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("second event: expected ErrQueueFull, got %v", err)
	}

	// Flushing drains the buffer and must release the accounted bytes.
	if err := q.doFlush(); err != nil {
		t.Fatalf("doFlush: %v", err)
	}
	if n, bytes := bufferedState(q); n != 0 || bytes != 0 {
		t.Fatalf("after flush buffered = (%d events, %d bytes), want (0, 0)", n, bytes)
	}

	if err := q.Enqueue(context.Background(), Event{Payload: []byte("wxyz")}); err != nil {
		t.Fatalf("enqueue after flush: %v", err)
	}
	if n, bytes := bufferedState(q); n != 1 || bytes != 4 {
		t.Fatalf("after re-enqueue buffered = (%d events, %d bytes), want (1, 4)", n, bytes)
	}
}

func TestMaxSizeBytesReservedDuringRetryableFlush(t *testing.T) {
	sink := &blockedFailureSink{started: make(chan struct{}), release: make(chan struct{})}
	q, err := NewQueue(QueueConfig{
		Directory:           filepath.Join(t.TempDir(), "queue"),
		Sink:                sink,
		MaxSizeBytes:        4,
		BatchSize:           100,
		BatchTimeout:        time.Hour,
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: time.Hour,
		RetryMaxBackoff:     time.Hour,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	t.Cleanup(func() { _ = q.Close() })
	if err := q.Enqueue(context.Background(), Event{ID: "first", Payload: []byte("abcd")}); err != nil {
		t.Fatalf("enqueue first: %v", err)
	}

	flushDone := make(chan error, 1)
	go func() { flushDone <- q.doFlush() }()
	<-sink.started
	if err := q.Enqueue(context.Background(), Event{ID: "second", Payload: []byte("efgh")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("enqueue while first write is in flight: expected ErrQueueFull, got %v", err)
	}
	close(sink.release)
	if err := <-flushDone; err == nil {
		t.Fatal("expected transient write failure")
	}

	q.mu.Lock()
	n, bytes := len(q.events), q.queueBytes
	q.mu.Unlock()
	if n != 1 || bytes != 4 {
		t.Fatalf("after retry requeue = (%d events, %d bytes), want (1, 4)", n, bytes)
	}
	if err := q.Enqueue(context.Background(), Event{ID: "third", Payload: []byte("wxyz")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("enqueue while retry is buffered: expected ErrQueueFull, got %v", err)
	}
}

type blockedFailureSink struct {
	started chan struct{}
	release chan struct{}
}

func (s *blockedFailureSink) WriteEvent(context.Context, []byte, []byte) error { return nil }
func (s *blockedFailureSink) WriteBatch(context.Context, [][]byte) error {
	close(s.started)
	<-s.release
	return errors.New("transient failure")
}
func (*blockedFailureSink) Flush(context.Context) error { return nil }
func (*blockedFailureSink) Close(context.Context) error { return nil }

func TestDiskSinkEncryptsPayloadAtRest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.ndjson")
	sink, err := NewDiskSink(DiskSinkConfig{
		Path:       path,
		EncryptKey: "queue-secret",
	})
	if err != nil {
		t.Fatalf("new disk sink: %v", err)
	}
	defer func() {
		_ = sink.Close(context.Background())
	}()

	payload := []byte(`{"event_id":"evt-1","message":"secret"}`)
	if err := sink.WriteEvent(context.Background(), payload, nil); err != nil {
		t.Fatalf("write event: %v", err)
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read sink file: %v", err)
	}
	if string(raw) == "" {
		t.Fatal("expected persisted queue payload")
	}
	if strings.Contains(string(raw), `"message":"secret"`) || strings.Contains(string(raw), `"event_id":"evt-1"`) {
		t.Fatalf("expected encrypted payload, got plaintext %q", string(raw))
	}
}

func TestDiskSinkRotationRetainsMaxFilesBackups(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "queue.ndjson")
	const maxFiles = 3
	sink, err := NewDiskSink(DiskSinkConfig{
		Path:        path,
		MaxFileSize: 1, // force a rotation on every write after the first
		MaxFiles:    maxFiles,
	})
	if err != nil {
		t.Fatalf("new disk sink: %v", err)
	}
	defer func() {
		_ = sink.Close(context.Background())
	}()

	ctx := context.Background()
	for _, marker := range []string{"gen-a", "gen-b", "gen-c", "gen-d", "gen-e"} {
		if err := sink.WriteEvent(ctx, []byte(marker), nil); err != nil {
			t.Fatalf("write event %s: %v", marker, err)
		}
	}

	// After the final write the active file holds "gen-e". The retained
	// backups are .0 (gen-d), .1 (gen-c) and .2 (gen-b); the oldest event,
	// "gen-a", is discarded once more than MaxFiles generations exist.
	want := map[string]string{
		".0": "gen-d",
		".1": "gen-c",
		".2": "gen-b",
	}
	for suffix, marker := range want {
		backup := filepath.Join(dir, "queue"+suffix+".ndjson")
		raw, err := os.ReadFile(backup)
		if err != nil {
			t.Fatalf("read backup %s: %v", backup, err)
		}
		encoded := base64.StdEncoding.EncodeToString([]byte(marker))
		if !strings.Contains(string(raw), encoded) {
			t.Fatalf("backup %s = %q, want it to contain payload %q", backup, raw, encoded)
		}
	}

	// No backup beyond MaxFiles should ever be created.
	extra := filepath.Join(dir, "queue.3.ndjson")
	if _, err := os.Stat(extra); !os.IsNotExist(err) {
		t.Fatalf("unexpected backup beyond MaxFiles: %s (err=%v)", extra, err)
	}

	// The active file still holds the newest event.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read active file: %v", err)
	}
	if encoded := base64.StdEncoding.EncodeToString([]byte("gen-e")); !strings.Contains(string(raw), encoded) {
		t.Fatalf("active file = %q, want it to contain payload %q", raw, encoded)
	}
}

// countingSink records every WriteBatch invocation so tests can assert when
// delivery attempts happen.
type countingSink struct {
	mu    sync.Mutex
	calls []time.Time
	fail  bool
}

func (s *countingSink) WriteEvent(ctx context.Context, data []byte, key []byte) error {
	return s.WriteBatch(ctx, [][]byte{data})
}

func (s *countingSink) WriteBatch(ctx context.Context, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, time.Now())
	if s.fail {
		return errors.New("sink unavailable")
	}
	return nil
}

type recordingSink struct {
	mu      sync.Mutex
	fail    bool
	writes  chan [][]byte
	batches int
}

func newTestQueue(t *testing.T, cfg QueueConfig) (*Queue, *recordingSink) {
	t.Helper()
	sink := &recordingSink{writes: make(chan [][]byte, 8)}
	cfg.Directory = t.TempDir()
	cfg.Sink = sink
	q, err := NewQueue(cfg)
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	t.Cleanup(func() { _ = q.Close() })
	return q, sink
}

func (s *recordingSink) setFail(fail bool) {
	s.mu.Lock()
	s.fail = fail
	s.mu.Unlock()
}

func (s *recordingSink) WriteEvent(ctx context.Context, data []byte, key []byte) error {
	return s.WriteBatch(ctx, [][]byte{data})
}

func (s *recordingSink) WriteBatch(ctx context.Context, events [][]byte) error {
	s.mu.Lock()
	s.batches++
	fail := s.fail
	s.mu.Unlock()
	cp := make([][]byte, len(events))
	copy(cp, events)
	select {
	case s.writes <- cp:
	default:
	}
	if fail {
		return errors.New("sink unavailable")
	}
	return nil
}

func (s *countingSink) Flush(ctx context.Context) error { return nil }
func (s *countingSink) Close(ctx context.Context) error { return nil }

func (s *countingSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *countingSink) callTimes() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Time, len(s.calls))
	copy(out, s.calls)
	return out
}

func waitForSinkCalls(t *testing.T, s *countingSink, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s.callCount() >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d sink calls; got %d", want, s.callCount())
}

func TestRetryBackoffExponentialCapAndJitter(t *testing.T) {
	q := &Queue{
		cfg: QueueConfig{
			RetryInitialBackoff: 100 * time.Millisecond,
			RetryMaxBackoff:     350 * time.Millisecond,
		},
		rng: rand.New(rand.NewSource(1)),
	}

	for _, tc := range []struct {
		attempt int
		want    time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 350 * time.Millisecond}, // capped by RetryMaxBackoff
		{4, 350 * time.Millisecond},
	} {
		if got := q.retryBackoff(tc.attempt); got != tc.want {
			t.Errorf("attempt %d: got backoff %v, want %v", tc.attempt, got, tc.want)
		}
	}

	jq := &Queue{
		cfg: QueueConfig{
			RetryInitialBackoff: time.Second,
			RetryMaxBackoff:     time.Second,
			RetryJitter:         true,
		},
		rng: rand.New(rand.NewSource(2)),
	}
	for i := 0; i < 100; i++ {
		got := jq.retryBackoff(1)
		if got < 800*time.Millisecond || got >= 1200*time.Millisecond {
			t.Fatalf("jittered backoff %v outside [800ms, 1200ms)", got)
		}
	}
}

// TestFailedFlushDefersRetryUntilBackoff drives doFlush directly to verify
// that a failed event is not re-enqueued for immediate delivery: it carries a
// future deadline, is skipped by the next flush, and is retried only after its
// configured backoff has elapsed.
func TestFailedFlushDefersRetryUntilBackoff(t *testing.T) {
	sink := &countingSink{fail: true}
	q := &Queue{
		cfg: QueueConfig{
			Sink:                sink,
			BatchSize:           100,
			RetryEnabled:        true,
			RetryMaxAttempts:    3,
			RetryInitialBackoff: 120 * time.Millisecond,
			RetryMaxBackoff:     time.Second,
		},
		events:     []Event{{ID: "evt-1", Payload: []byte("payload")}},
		queueBytes: int64(len("payload")),
		inflight:   map[string]Event{"evt-1": {ID: "evt-1"}},
		stopCh:     make(chan struct{}),
		rng:        rand.New(rand.NewSource(3)),
	}
	q.cond = sync.NewCond(&q.mu)

	if err := q.doFlush(); err == nil {
		t.Fatal("expected write failure from doFlush")
	}
	if got := sink.callCount(); got != 1 {
		t.Fatalf("expected 1 delivery attempt, got %d", got)
	}

	q.mu.Lock()
	if len(q.events) != 1 {
		t.Fatalf("expected 1 requeued retry event, got %d", len(q.events))
	}
	deadline := q.events[0].nextAttempt
	q.mu.Unlock()
	if deadline.IsZero() || !deadline.After(time.Now()) {
		t.Fatalf("retry event missing future backoff deadline: %v", deadline)
	}

	// A flush before the deadline must not attempt delivery again.
	if err := q.doFlush(); err != nil {
		t.Fatalf("unexpected flush error while deferred: %v", err)
	}
	if got := sink.callCount(); got != 1 {
		t.Fatalf("premature retry: expected 1 delivery attempt, got %d", got)
	}

	// Once the backoff has elapsed the retry becomes eligible.
	time.Sleep(time.Until(deadline) + 15*time.Millisecond)
	if err := q.doFlush(); err == nil {
		t.Fatal("expected retry attempt to fail again")
	}
	if got := sink.callCount(); got != 2 {
		t.Fatalf("expected retry after backoff (2 attempts), got %d", got)
	}
}

// TestQueueHonorsBackoffBeforeAutomaticRetry exercises the full flush loop:
// with a failing sink the second delivery attempt must wait out the
// configured backoff rather than firing immediately after the first failure.
func TestQueueHonorsBackoffBeforeAutomaticRetry(t *testing.T) {
	const backoff = 300 * time.Millisecond
	sink := &countingSink{fail: true}
	q, err := NewQueue(QueueConfig{
		Directory:           t.TempDir(),
		Sink:                sink,
		BatchSize:           1, // flush the first event immediately on enqueue
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    5,
		RetryInitialBackoff: backoff,
		RetryMaxBackoff:     time.Second,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	defer close(q.stopCh) // stop the background loop at test end without blocking in cond.Wait

	if err := q.Enqueue(context.Background(), Event{ID: "evt-1", Payload: []byte("payload")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	waitForSinkCalls(t, sink, 1, 3*time.Second)

	// Well before the backoff expires there must be no second attempt.
	time.Sleep(120 * time.Millisecond)
	if got := sink.callCount(); got != 1 {
		t.Fatalf("retry occurred before configured backoff: got %d attempts", got)
	}

	waitForSinkCalls(t, sink, 2, 3*time.Second)
	calls := sink.callTimes()
	if gap := calls[1].Sub(calls[0]); gap < 200*time.Millisecond {
		t.Fatalf("retry gap %v shorter than configured backoff %v", gap, backoff)
	}
}

func (s *recordingSink) Flush(context.Context) error { return nil }
func (s *recordingSink) Close(context.Context) error { return nil }

func awaitBatch(t *testing.T, sink *recordingSink) [][]byte {
	t.Helper()
	select {
	case batch := <-sink.writes:
		return batch
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a sink batch")
		return nil
	}
}

func waitForCircuit(t *testing.T, q *Queue, want bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for q.State().CircuitOpen != want && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if q.State().CircuitOpen != want {
		t.Fatalf("expected circuit open=%t, got %t", want, q.State().CircuitOpen)
	}
}

// Regression: BatchTimeout was declared and defaulted but never read. A
// partial batch must be flushed once its oldest event has waited that long,
// without waiting for FlushInterval or a full BatchSize.
func TestBatchTimeoutFlushesPartialBatch(t *testing.T) {
	q, sink := newTestQueue(t, QueueConfig{
		BatchSize:     100,
		BatchTimeout:  40 * time.Millisecond,
		FlushInterval: time.Hour,
	})
	if err := q.Enqueue(context.Background(), Event{ID: "evt-timeout", Payload: []byte("hello")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	batch := awaitBatch(t, sink)
	if len(batch) != 1 || string(batch[0]) != "hello" {
		t.Fatalf("unexpected batch: %q", batch)
	}
	if st := q.State(); st.Flushed != 1 {
		t.Fatalf("expected 1 flushed event, got %d", st.Flushed)
	}
}

func TestBatchSizeFlushStillWorks(t *testing.T) {
	q, sink := newTestQueue(t, QueueConfig{
		BatchSize:     3,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	for i := 0; i < 3; i++ {
		if err := q.Enqueue(context.Background(), Event{Payload: []byte("x")}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if batch := awaitBatch(t, sink); len(batch) != 3 {
		t.Fatalf("expected a batch of 3, got %d", len(batch))
	}
}

func TestFlushIntervalFlushStillWorks(t *testing.T) {
	q, sink := newTestQueue(t, QueueConfig{
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: 40 * time.Millisecond,
	})
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("interval")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if batch := awaitBatch(t, sink); len(batch) != 1 || string(batch[0]) != "interval" {
		t.Fatalf("unexpected batch: %q", batch)
	}
}

// Regression: CircuitBreakerHalfOpen was declared but never read. After the
// cooldown, a single trial request must be admitted; its outcome closes or
// reopens the circuit.
func TestCircuitBreakerHalfOpenClosesOnSuccess(t *testing.T) {
	q, _ := newTestQueue(t, QueueConfig{
		CircuitBreakerThreshold: 1,
		CircuitBreakerTimeout:   time.Hour,
		CircuitBreakerHalfOpen:  true,
	})
	q.recordFailure()
	if !q.isCircuitOpen() {
		t.Fatal("expected circuit to be open after failure")
	}
	q.circuitMu.Lock()
	q.circuitOpenTime = time.Now().Add(-2 * time.Hour)
	q.circuitMu.Unlock()

	if q.isCircuitOpen() {
		t.Fatal("expected one trial request to be admitted in half-open state")
	}
	if !q.halfOpenTrial {
		t.Fatal("expected a half-open trial to be in flight")
	}
	if !q.isCircuitOpen() {
		t.Fatal("expected further requests to be rejected while the trial is in flight")
	}

	q.recordSuccess()
	if q.isCircuitOpen() {
		t.Fatal("expected circuit to close after a successful trial")
	}
	if q.halfOpenTrial || q.State().CircuitOpen {
		t.Fatal("expected half-open trial cleared and circuit state closed")
	}
}

func TestCircuitBreakerHalfOpenReopensOnFailure(t *testing.T) {
	q, _ := newTestQueue(t, QueueConfig{
		CircuitBreakerThreshold: 1,
		CircuitBreakerTimeout:   time.Hour,
		CircuitBreakerHalfOpen:  true,
	})
	q.recordFailure()
	q.circuitMu.Lock()
	q.circuitOpenTime = time.Now().Add(-2 * time.Hour)
	q.circuitMu.Unlock()

	if q.isCircuitOpen() {
		t.Fatal("expected one trial request to be admitted in half-open state")
	}
	q.recordFailure()
	if !q.isCircuitOpen() {
		t.Fatal("expected circuit to reopen after a failed trial")
	}
	if q.halfOpenTrial || !q.State().CircuitOpen {
		t.Fatal("expected half-open trial cleared and circuit state open")
	}
}

func TestCircuitBreakerWithoutHalfOpenStillAutoCloses(t *testing.T) {
	q, _ := newTestQueue(t, QueueConfig{
		CircuitBreakerThreshold: 1,
		CircuitBreakerTimeout:   time.Hour,
		CircuitBreakerHalfOpen:  false,
	})
	q.recordFailure()
	if !q.isCircuitOpen() {
		t.Fatal("expected circuit to be open after failure")
	}
	q.circuitMu.Lock()
	q.circuitOpenTime = time.Now().Add(-2 * time.Hour)
	q.circuitMu.Unlock()

	if q.isCircuitOpen() {
		t.Fatal("expected circuit to auto-close after timeout when half-open is disabled")
	}
	if q.halfOpenTrial || q.State().CircuitOpen {
		t.Fatal("expected no trial and a closed circuit state")
	}
}

// End-to-end check that both config fields are honored through the public
// Enqueue path: a failed batch opens the circuit, the cooldown admits exactly
// one half-open trial, and a successful trial closes the circuit again.
func TestCircuitBreakerHalfOpenEndToEnd(t *testing.T) {
	q, sink := newTestQueue(t, QueueConfig{
		BatchSize:               100,
		BatchTimeout:            60 * time.Millisecond,
		FlushInterval:           time.Hour,
		CircuitBreakerThreshold: 1,
		CircuitBreakerTimeout:   10 * time.Millisecond,
		CircuitBreakerHalfOpen:  true,
	})

	sink.setFail(true)
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("failing")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	awaitBatch(t, sink) // failing WriteBatch opens the circuit
	waitForCircuit(t, q, true)

	time.Sleep(30 * time.Millisecond) // let the cooldown elapse
	sink.setFail(false)

	if err := q.Enqueue(context.Background(), Event{Payload: []byte("trial")}); err != nil {
		t.Fatalf("half-open trial enqueue was rejected: %v", err)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("blocked")}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected second enqueue to be rejected while trial in flight, got %v", err)
	}

	awaitBatch(t, sink) // successful trial closes the circuit
	waitForCircuit(t, q, false)
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("recovered")}); err != nil {
		t.Fatalf("enqueue after recovery was rejected: %v", err)
	}
}

func newHalfOpenAdmissionQueue(t *testing.T) *Queue {
	t.Helper()
	q, _ := newTestQueue(t, QueueConfig{
		MaxSizeBytes:            4,
		BatchSize:               100,
		BatchTimeout:            time.Hour,
		FlushInterval:           time.Hour,
		CircuitBreakerThreshold: 1,
		CircuitBreakerTimeout:   time.Hour,
		CircuitBreakerHalfOpen:  true,
	})
	q.recordFailure()
	q.circuitMu.Lock()
	q.circuitOpenTime = time.Now().Add(-2 * q.cfg.CircuitBreakerTimeout)
	q.circuitMu.Unlock()
	return q
}

func TestRejectedHalfOpenEnqueueReleasesTrial(t *testing.T) {
	q := newHalfOpenAdmissionQueue(t)
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("12345")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("oversized enqueue error = %v, want ErrQueueFull", err)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("a")}); err != nil {
		t.Fatalf("valid enqueue after capacity rejection = %v, want the half-open trial", err)
	}
}

func TestRejectedHalfOpenBatchReleasesTrial(t *testing.T) {
	q := newHalfOpenAdmissionQueue(t)
	errs := q.EnqueueBatch(context.Background(), []Event{{Payload: []byte("12345")}})
	if len(errs) != 1 || !errors.Is(errs[0], ErrQueueFull) {
		t.Fatalf("oversized batch errors = %v, want one ErrQueueFull", errs)
	}
	if err := q.Enqueue(context.Background(), Event{Payload: []byte("a")}); err != nil {
		t.Fatalf("valid enqueue after rejected batch = %v, want the half-open trial", err)
	}
}

type stubSink struct {
	closeErr error
}

func (*stubSink) WriteEvent(context.Context, []byte, []byte) error { return nil }
func (*stubSink) WriteBatch(context.Context, [][]byte) error       { return nil }
func (*stubSink) Flush(context.Context) error                      { return nil }
func (s *stubSink) Close(context.Context) error                    { return s.closeErr }

type failingCloseSink struct {
	writeErr   error
	closeCalls int
}

func (*failingCloseSink) WriteEvent(context.Context, []byte, []byte) error { return nil }
func (s *failingCloseSink) WriteBatch(context.Context, [][]byte) error     { return s.writeErr }
func (*failingCloseSink) Flush(context.Context) error                      { return nil }
func (s *failingCloseSink) Close(context.Context) error {
	s.closeCalls++
	return nil
}

func newQueueWithRetryableEvent(sink *failingCloseSink) *Queue {
	event := Event{ID: "evt-1", Payload: []byte("payload")}
	q := &Queue{
		cfg: QueueConfig{
			Sink:                sink,
			RetryEnabled:        true,
			RetryMaxAttempts:    3,
			RetryInitialBackoff: time.Hour,
			RetryMaxBackoff:     time.Hour,
		},
		events:     []Event{event},
		queueBytes: int64(len(event.Payload)),
		inflight:   map[string]Event{event.ID: event},
		state:      State{InFlight: 1},
		stopCh:     make(chan struct{}),
		rng:        rand.New(rand.NewSource(1)),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func TestQueueCloseReportsDeferredRetry(t *testing.T) {
	sink := &failingCloseSink{writeErr: errors.New("write failed")}
	q := newQueueWithRetryableEvent(sink)

	if err := q.doFlush(); err == nil {
		t.Fatal("expected initial write failure")
	}
	err := q.Close()
	if err == nil || !strings.Contains(err.Error(), "incomplete queue close: 1 pending events (7 bytes)") {
		t.Fatalf("Close() error = %v, want incomplete-drain error", err)
	}
	q.mu.Lock()
	pending, pendingBytes := len(q.events), q.queueBytes
	q.mu.Unlock()
	if pending != 1 || pendingBytes != 7 {
		t.Fatalf("pending queue = %d events / %d bytes, want 1 / 7", pending, pendingBytes)
	}
	if got := q.State().InFlight; got != 1 {
		t.Fatalf("InFlight = %d, want 1", got)
	}
	if sink.closeCalls != 1 {
		t.Fatalf("sink.Close called %d times, want 1", sink.closeCalls)
	}
}

func TestQueueCloseReportsFinalFlushRetry(t *testing.T) {
	writeErr := errors.New("write failed")
	sink := &failingCloseSink{writeErr: writeErr}
	q := newQueueWithRetryableEvent(sink)

	err := q.Close()
	if err == nil || !strings.Contains(err.Error(), "incomplete queue close: 1 pending events (7 bytes)") {
		t.Fatalf("Close() error = %v, want incomplete-drain error", err)
	}
	if !errors.Is(err, writeErr) {
		t.Fatalf("Close() error = %v, want to preserve final write error", err)
	}
	q.mu.Lock()
	pending, pendingBytes := len(q.events), q.queueBytes
	q.mu.Unlock()
	if pending != 1 || pendingBytes != 7 {
		t.Fatalf("pending queue = %d events / %d bytes, want 1 / 7", pending, pendingBytes)
	}
	if got := q.State().InFlight; got != 1 {
		t.Fatalf("InFlight = %d, want 1", got)
	}
	if sink.closeCalls != 1 {
		t.Fatalf("sink.Close called %d times, want 1", sink.closeCalls)
	}
}

func newQueueWithSink(t *testing.T, sink Sink) *Queue {
	t.Helper()
	q, err := NewQueue(QueueConfig{Directory: t.TempDir(), Sink: sink})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	return q
}

// TestQueueCloseIsIdempotent reproduces the reported defect: a second Close()
// used to panic with "close of closed channel". It also exercises the case
// where the flush loop is parked in cond.Wait() when shutdown starts.
func TestQueueCloseIsIdempotent(t *testing.T) {
	q := newQueueWithSink(t, &stubSink{})
	for i := 0; i < 3; i++ {
		if err := q.Enqueue(context.Background(), Event{Payload: []byte("event")}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
	// Give flushLoop time to park in cond.Wait() before shutdown begins.
	time.Sleep(5 * time.Millisecond)

	if err := q.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	if err := q.Enqueue(context.Background(), Event{Payload: []byte("late")}); err != ErrQueueClosed {
		t.Fatalf("enqueue after close: got %v, want ErrQueueClosed", err)
	}
}

// TestQueueCloseConcurrentReturnsStoredError verifies that concurrent Close()
// calls neither panic nor race, and that every caller receives the same stored
// error from the single shutdown performed by sync.Once.
func TestQueueCloseConcurrentReturnsStoredError(t *testing.T) {
	wantErr := errors.New("sink close failed")
	q := newQueueWithSink(t, &stubSink{closeErr: wantErr})
	for i := 0; i < 3; i++ {
		if err := q.Enqueue(context.Background(), Event{Payload: []byte("event")}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
	time.Sleep(5 * time.Millisecond)

	const callers = 8
	start := make(chan struct{})
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = q.Close()
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if !errors.Is(err, wantErr) {
			t.Errorf("caller %d: got %v, want %v", i, err, wantErr)
		}
	}
}

// TestQueueCloseFlushesRemainingEvents guards against regressing the final
// flush performed during shutdown.
func TestQueueCloseFlushesRemainingEvents(t *testing.T) {
	q := newQueueWithSink(t, &stubSink{})
	const events = 3
	for i := 0; i < events; i++ {
		if err := q.Enqueue(context.Background(), Event{Payload: []byte("event")}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
	if err := q.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := q.State().Flushed; got != events {
		t.Fatalf("flushed %d events, want %d", got, events)
	}
}

type flushFailureSink struct {
	mu         sync.Mutex
	writeErr   error
	flushErr   error
	writeCalls int
	flushCalls int
	batches    [][]byte
}

func (s *flushFailureSink) WriteEvent(ctx context.Context, data []byte, key []byte) error {
	return s.WriteBatch(ctx, [][]byte{data})
}

func (s *flushFailureSink) WriteBatch(ctx context.Context, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writeCalls++
	if s.writeErr != nil {
		return s.writeErr
	}
	for _, e := range events {
		cp := make([]byte, len(e))
		copy(cp, e)
		s.batches = append(s.batches, cp)
	}
	return nil
}

func (s *flushFailureSink) Flush(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushCalls++
	return s.flushErr
}

func (s *flushFailureSink) Close(ctx context.Context) error { return nil }

func (s *flushFailureSink) setFlushErr(err error) {
	s.mu.Lock()
	s.flushErr = err
	s.mu.Unlock()
}

func inflightCount(q *Queue) int {
	q.inflightMu.Lock()
	defer q.inflightMu.Unlock()
	return len(q.inflight)
}

func TestSinkFlushFailureTriggersRetryCircuitAndRetainsBytes(t *testing.T) {
	flushErr := errors.New("fsync failed")
	sink := &flushFailureSink{flushErr: flushErr}
	q, err := NewQueue(QueueConfig{
		Directory:               t.TempDir(),
		Sink:                    sink,
		MaxSizeBytes:            10,
		BatchSize:               100,
		BatchTimeout:            time.Hour,
		FlushInterval:           time.Hour,
		RetryEnabled:            true,
		RetryMaxAttempts:        3,
		RetryInitialBackoff:     30 * time.Millisecond,
		RetryMaxBackoff:         100 * time.Millisecond,
		CircuitBreakerThreshold: 1,
		CircuitBreakerTimeout:   time.Hour,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	defer func() { _ = q.Close() }()

	if err := q.Enqueue(context.Background(), Event{ID: "evt-1", Payload: []byte("123456")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	if err := q.doFlush(); !errors.Is(err, flushErr) {
		t.Fatalf("doFlush error = %v, want %v", err, flushErr)
	}

	st := q.State()
	if st.Flushed != 0 {
		t.Fatalf("Flushed = %d, want 0 after failed Sink.Flush", st.Flushed)
	}
	if st.Retried != 1 {
		t.Fatalf("Retried = %d, want 1", st.Retried)
	}
	if st.InFlight != 1 {
		t.Fatalf("InFlight = %d, want 1", st.InFlight)
	}
	if got := inflightCount(q); got != int(st.InFlight) {
		t.Fatalf("len(inflight) = %d, want %d (InFlight)", got, st.InFlight)
	}
	if !st.CircuitOpen {
		t.Fatal("expected circuit breaker to open after Sink.Flush failure")
	}

	n, bytes := bufferedState(q)
	if n != 1 || bytes != 6 {
		t.Fatalf("buffered = (%d events, %d bytes), want (1, 6)", n, bytes)
	}

	// Wait out backoff, clear Flush error, and verify retry succeeds.
	time.Sleep(50 * time.Millisecond)
	sink.setFlushErr(nil)
	if err := q.doFlush(); err != nil {
		t.Fatalf("retry doFlush failed: %v", err)
	}
	st = q.State()
	if st.Flushed != 1 || st.InFlight != 0 {
		t.Fatalf("after retry: Flushed=%d InFlight=%d, want 1 and 0", st.Flushed, st.InFlight)
	}
	if got := inflightCount(q); got != 0 {
		t.Fatalf("len(inflight) = %d, want 0", got)
	}
	if n, bytes := bufferedState(q); n != 0 || bytes != 0 {
		t.Fatalf("after retry buffered = (%d, %d), want (0, 0)", n, bytes)
	}
}

func TestNoRetryCleansUpInflightOnWriteAndFlushFailures(t *testing.T) {
	cases := []struct {
		name     string
		writeErr error
		flushErr error
	}{
		{name: "WriteBatchFailure", writeErr: errors.New("write failed")},
		{name: "FlushFailure", flushErr: errors.New("flush failed")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sink := &flushFailureSink{writeErr: tc.writeErr, flushErr: tc.flushErr}
			q, err := NewQueue(QueueConfig{
				Directory:     t.TempDir(),
				Sink:          sink,
				BatchSize:     100,
				BatchTimeout:  time.Hour,
				FlushInterval: time.Hour,
				RetryEnabled:  false,
			})
			if err != nil {
				t.Fatalf("new queue: %v", err)
			}
			defer func() { _ = q.Close() }()

			for _, id := range []string{"e1", "e2"} {
				if err := q.Enqueue(context.Background(), Event{ID: id, Payload: []byte("data")}); err != nil {
					t.Fatalf("enqueue %s: %v", id, err)
				}
			}

			if err := q.doFlush(); err == nil {
				t.Fatal("expected doFlush to return error")
			}

			st := q.State()
			if st.InFlight != 0 {
				t.Fatalf("InFlight = %d, want 0", st.InFlight)
			}
			if got := inflightCount(q); got != 0 {
				t.Fatalf("len(inflight) = %d, want 0", got)
			}
			if st.Failed != 2 || st.Flushed != 0 {
				t.Fatalf("Failed=%d Flushed=%d, want 2 and 0", st.Failed, st.Flushed)
			}
			if n, bytes := bufferedState(q); n != 0 || bytes != 0 {
				t.Fatalf("buffered = (%d, %d), want (0, 0)", n, bytes)
			}
		})
	}
}

func TestInflightMatchesStateAcrossRetryExhaustion(t *testing.T) {
	sink := &flushFailureSink{flushErr: errors.New("persistent flush failure")}
	q, err := NewQueue(QueueConfig{
		Directory:           t.TempDir(),
		Sink:                sink,
		BatchSize:           100,
		BatchTimeout:        time.Hour,
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    2,
		RetryInitialBackoff: time.Millisecond,
		RetryMaxBackoff:     time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	defer func() { _ = q.Close() }()

	if err := q.Enqueue(context.Background(), Event{ID: "evt-1", Payload: []byte("abc")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// Attempt 1 fails -> retried, stays in inflight.
	if err := q.doFlush(); err == nil {
		t.Fatal("expected first attempt to fail")
	}
	if st := q.State(); st.InFlight != 1 || inflightCount(q) != 1 {
		t.Fatalf("after attempt 1: InFlight=%d len(inflight)=%d, want 1/1", st.InFlight, inflightCount(q))
	}

	time.Sleep(5 * time.Millisecond)

	// Attempt 2 exhausts RetryMaxAttempts -> dropped and removed from inflight.
	if err := q.doFlush(); err == nil {
		t.Fatal("expected second attempt to fail")
	}
	if st := q.State(); st.InFlight != 0 || inflightCount(q) != 0 || st.Failed != 1 {
		t.Fatalf("after exhaustion: InFlight=%d len(inflight)=%d Failed=%d, want 0/0/1", st.InFlight, inflightCount(q), st.Failed)
	}
}

func TestWALCrashRecoveryBufferedAndDeferredEvents(t *testing.T) {
	dir := t.TempDir()

	// Phase 1: Enqueue buffered events and a deferred retry event, then simulate crash.
	failSink := &flushFailureSink{flushErr: errors.New("sink down")}
	q1, err := NewQueue(QueueConfig{
		Directory:           dir,
		Sink:                failSink,
		MaxSizeBytes:        100,
		MaxEvents:           10,
		BatchSize:           100,
		BatchTimeout:        time.Hour,
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: time.Hour,
		RetryMaxBackoff:     time.Hour,
	})
	if err != nil {
		t.Fatalf("new q1: %v", err)
	}

	if err := q1.Enqueue(context.Background(), Event{ID: "evt-1", Payload: []byte("first")}); err != nil {
		t.Fatalf("enqueue evt-1: %v", err)
	}
	// Trigger a failed flush so evt-1 becomes a deferred retry event.
	if err := q1.doFlush(); err == nil {
		t.Fatal("expected q1 flush failure")
	}
	// Enqueue two more buffered events via EnqueueBatch.
	errs := q1.EnqueueBatch(context.Background(), []Event{
		{ID: "evt-2", Payload: []byte("second")},
		{ID: "evt-3", Payload: []byte("third")},
	})
	for i, e := range errs {
		if e != nil {
			t.Fatalf("enqueue batch[%d]: %v", i, e)
		}
	}

	// Simulate an ungraceful stop (kill flushLoop without draining).
	close(q1.stopCh)
	q1.wg.Wait()
	_ = q1.wal.Close()

	// Phase 2: Reopen queue on the same directory with MaxSizeBytes enforcing limits
	// across replayed + newly enqueued events.
	okSink := &flushFailureSink{}
	q2, err := NewQueue(QueueConfig{
		Directory:     dir,
		Sink:          okSink,
		MaxSizeBytes:  20, // replayed payloads are 5 + 6 + 5 = 16 bytes
		MaxEvents:     10,
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new q2: %v", err)
	}

	n, bytes := bufferedState(q2)
	if n != 3 || bytes != 16 {
		t.Fatalf("replayed buffered = (%d, %d), want (3, 16)", n, bytes)
	}
	if st := q2.State(); st.InFlight != 3 || inflightCount(q2) != 3 {
		t.Fatalf("replayed inflight = %d / %d, want 3 / 3", st.InFlight, inflightCount(q2))
	}

	// Replayed bytes count against MaxSizeBytes (16 + 5 = 21 > 20).
	if err := q2.Enqueue(context.Background(), Event{ID: "evt-over", Payload: []byte("12345")}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("enqueue exceeding MaxSizeBytes after replay = %v, want ErrQueueFull", err)
	}

	if err := q2.doFlush(); err != nil {
		t.Fatalf("q2 doFlush: %v", err)
	}
	if err := q2.Close(); err != nil {
		t.Fatalf("q2 close: %v", err)
	}

	gotPayloads := make([]string, len(okSink.batches))
	for i, b := range okSink.batches {
		gotPayloads[i] = string(b)
	}
	wantPayloads := []string{"first", "second", "third"}
	if strings.Join(gotPayloads, ",") != strings.Join(wantPayloads, ",") {
		t.Fatalf("replayed order = %v, want %v", gotPayloads, wantPayloads)
	}

	// Phase 3: Reopening after acknowledgment must replay 0 events.
	sink3 := &flushFailureSink{}
	q3, err := NewQueue(QueueConfig{
		Directory:     dir,
		Sink:          sink3,
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new q3: %v", err)
	}
	defer func() { _ = q3.Close() }()
	if n, bytes := bufferedState(q3); n != 0 || bytes != 0 {
		t.Fatalf("post-ack replay = (%d, %d), want (0, 0)", n, bytes)
	}
}

func TestWALTornTrailingRecordTruncatedSafely(t *testing.T) {
	dir := t.TempDir()
	sink := &flushFailureSink{}

	q1, err := NewQueue(QueueConfig{
		Directory:     dir,
		Sink:          sink,
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new q1: %v", err)
	}

	if err := q1.Enqueue(context.Background(), Event{ID: "evt-1", Payload: []byte("alpha")}); err != nil {
		t.Fatalf("enqueue evt-1: %v", err)
	}
	if err := q1.Enqueue(context.Background(), Event{ID: "evt-2", Payload: []byte("beta")}); err != nil {
		t.Fatalf("enqueue evt-2: %v", err)
	}
	segPath := q1.wal.segmentPath(q1.wal.activeSeq)
	validSize := q1.wal.activeSize

	close(q1.stopCh)
	q1.wg.Wait()
	_ = q1.wal.Close()

	// Append a torn trailing record (valid header claiming 100 bytes, only 7 bytes written).
	f, err := os.OpenFile(segPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open wal segment: %v", err)
	}
	torn := encodeWALRecord(walRecordEnqueue, []byte(`{"id":"torn","payload":"YWJj"}`))
	if _, err := f.Write(torn[:len(torn)-10]); err != nil {
		_ = f.Close()
		t.Fatalf("write torn tail: %v", err)
	}
	_ = f.Close()

	// Reopen queue: torn tail must be truncated and earlier records preserved.
	q2, err := NewQueue(QueueConfig{
		Directory:     dir,
		Sink:          sink,
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new q2: %v", err)
	}

	st, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat truncated segment: %v", err)
	}
	if st.Size() != validSize {
		t.Fatalf("segment size after torn-tail truncation = %d, want %d", st.Size(), validSize)
	}

	// Ensure appending new events after truncation works cleanly.
	if err := q2.Enqueue(context.Background(), Event{ID: "evt-3", Payload: []byte("gamma")}); err != nil {
		t.Fatalf("enqueue evt-3 after recovery: %v", err)
	}
	if err := q2.Close(); err != nil {
		t.Fatalf("close q2: %v", err)
	}

	got := make([]string, len(sink.batches))
	for i, b := range sink.batches {
		got[i] = string(b)
	}
	want := []string{"alpha", "beta", "gamma"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("flushed payloads = %v, want %v", got, want)
	}
}

func TestWALCompactionDeletesAcknowledgedSegments(t *testing.T) {
	dir := t.TempDir()
	sink := &flushFailureSink{}

	q, err := NewQueue(QueueConfig{
		Directory:     dir,
		Sink:          sink,
		BatchSize:     100,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	defer func() { _ = q.Close() }()

	// Force small WAL segments so multiple segment files are created.
	q.wal.mu.Lock()
	q.wal.maxSegmentBytes = 128
	q.wal.mu.Unlock()

	for i := 0; i < 6; i++ {
		if err := q.Enqueue(context.Background(), Event{Payload: []byte(strings.Repeat("x", 64))}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	seqsBefore, err := listWALSegments(dir)
	if err != nil {
		t.Fatalf("listWALSegments before flush: %v", err)
	}
	if len(seqsBefore) < 2 {
		t.Fatalf("expected multiple WAL segments before flush, got %v", seqsBefore)
	}

	if err := q.doFlush(); err != nil {
		t.Fatalf("doFlush: %v", err)
	}

	seqsAfter, err := listWALSegments(dir)
	if err != nil {
		t.Fatalf("listWALSegments after flush: %v", err)
	}
	if len(seqsAfter) != 1 {
		t.Fatalf("expected fully acknowledged segments to be deleted, got %v", seqsAfter)
	}
}

func TestDiskSinkTruncatesPartialWriteToValidNDJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.ndjson")
	sink, err := NewDiskSink(DiskSinkConfig{Path: path})
	if err != nil {
		t.Fatalf("new disk sink: %v", err)
	}
	defer func() { _ = sink.Close(context.Background()) }()

	ctx := context.Background()
	if err := sink.WriteBatch(ctx, [][]byte{[]byte("first-event")}); err != nil {
		t.Fatalf("write first: %v", err)
	}
	posAfterFirst := sink.pos

	// Simulate a short write with an error.
	sink.writeFn = func(p []byte) (int, error) {
		half := len(p) / 2
		n, _ := sink.file.Write(p[:half])
		return n, io.ErrShortWrite
	}
	if err := sink.WriteBatch(ctx, [][]byte{[]byte("torn-event-1")}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write with err = %v, want ErrShortWrite", err)
	}
	if sink.pos != posAfterFirst {
		t.Fatalf("pos after failed write = %d, want %d", sink.pos, posAfterFirst)
	}

	// Simulate a short write returning nil error.
	sink.writeFn = func(p []byte) (int, error) {
		half := len(p) / 2
		n, _ := sink.file.Write(p[:half])
		return n, nil
	}
	if err := sink.WriteBatch(ctx, [][]byte{[]byte("torn-event-2")}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write without err = %v, want ErrShortWrite", err)
	}
	if sink.pos != posAfterFirst {
		t.Fatalf("pos after short write = %d, want %d", sink.pos, posAfterFirst)
	}

	// Clear hook and write a second valid event.
	sink.writeFn = nil
	if err := sink.WriteBatch(ctx, [][]byte{[]byte("second-event")}); err != nil {
		t.Fatalf("write second: %v", err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read ndjson: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d NDJSON lines, want 2: %q", len(lines), string(raw))
	}
	var got []string
	for i, line := range lines {
		var evt Event
		if err := json.Unmarshal([]byte(line), &evt); err != nil {
			t.Fatalf("line %d invalid JSON %q: %v", i, line, err)
		}
		got = append(got, string(evt.Payload))
	}
	if got[0] != "first-event" || got[1] != "second-event" {
		t.Fatalf("ndjson payloads = %v, want [first-event second-event]", got)
	}
}

func TestDiskSinkRecoversFromRotationRenameAndReopenErrors(t *testing.T) {
	t.Run("RenameFailsReopenSucceedsRestoresPos", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "queue.ndjson")
		sink, err := NewDiskSink(DiskSinkConfig{
			Path:        path,
			MaxFileSize: 1,
			MaxFiles:    3,
		})
		if err != nil {
			t.Fatalf("new disk sink: %v", err)
		}
		defer func() { _ = sink.Close(context.Background()) }()

		ctx := context.Background()
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-1")}); err != nil {
			t.Fatalf("write gen-1: %v", err)
		}
		origPos := sink.pos

		renameErr := errors.New("transient rename error")
		sink.renameFn = func(oldpath, newpath string) error {
			if oldpath == path {
				return renameErr
			}
			return os.Rename(oldpath, newpath)
		}
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-2")}); !errors.Is(err, renameErr) {
			t.Fatalf("expected rename error, got %v", err)
		}
		if sink.pos != origPos {
			t.Fatalf("pos after failed rename = %d, want %d (restored from Stat)", sink.pos, origPos)
		}

		// Clear injected error and verify next write rotates and succeeds.
		sink.renameFn = nil
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-2")}); err != nil {
			t.Fatalf("recovery write failed: %v", err)
		}
		if err := sink.Flush(ctx); err != nil {
			t.Fatalf("recovery flush failed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "queue.0.ndjson")); err != nil {
			t.Fatalf("expected backup queue.0.ndjson after recovery: %v", err)
		}
	})

	t.Run("RenameFailsAndReopenFailsLazilyRecovers", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "queue.ndjson")
		sink, err := NewDiskSink(DiskSinkConfig{
			Path:        path,
			MaxFileSize: 1,
			MaxFiles:    3,
		})
		if err != nil {
			t.Fatalf("new disk sink: %v", err)
		}
		defer func() { _ = sink.Close(context.Background()) }()

		ctx := context.Background()
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-1")}); err != nil {
			t.Fatalf("write gen-1: %v", err)
		}

		renameErr := errors.New("transient rename error")
		sink.renameFn = func(oldpath, newpath string) error {
			if oldpath == path {
				return renameErr
			}
			return os.Rename(oldpath, newpath)
		}
		sink.openFn = func(string, int, os.FileMode) (*os.File, error) {
			return nil, errors.New("too many open files")
		}
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-2")}); !errors.Is(err, renameErr) {
			t.Fatalf("expected rename error, got %v", err)
		}
		if sink.file != nil {
			t.Fatal("expected s.file to be nil after failed close+reopen")
		}

		// Clear injected errors: Flush and WriteBatch must lazily reopen without os.ErrClosed.
		sink.renameFn = nil
		sink.openFn = nil
		if err := sink.Flush(ctx); err != nil {
			t.Fatalf("flush after nil s.file failed: %v", err)
		}
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-2")}); err != nil {
			t.Fatalf("write after nil s.file failed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "queue.0.ndjson")); err != nil {
			t.Fatalf("expected backup queue.0.ndjson after lazy recovery: %v", err)
		}
	})

	t.Run("RenameSucceedsNewOpenFailsLazilyRecovers", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "queue.ndjson")
		sink, err := NewDiskSink(DiskSinkConfig{
			Path:        path,
			MaxFileSize: 1,
			MaxFiles:    3,
		})
		if err != nil {
			t.Fatalf("new disk sink: %v", err)
		}
		defer func() { _ = sink.Close(context.Background()) }()

		ctx := context.Background()
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-1")}); err != nil {
			t.Fatalf("write gen-1: %v", err)
		}

		openErr := errors.New("transient open error")
		sink.openFn = func(string, int, os.FileMode) (*os.File, error) { return nil, openErr }
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-2")}); !errors.Is(err, openErr) {
			t.Fatalf("expected open error, got %v", err)
		}
		if sink.file != nil {
			t.Fatal("expected s.file to be nil after failed post-rename open")
		}

		sink.openFn = nil
		if err := sink.WriteBatch(ctx, [][]byte{[]byte("gen-2")}); err != nil {
			t.Fatalf("write after post-rename open failure failed: %v", err)
		}
		if err := sink.Flush(ctx); err != nil {
			t.Fatalf("flush after recovery failed: %v", err)
		}

		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read active file: %v", err)
		}
		var evt Event
		if err := json.Unmarshal([]byte(strings.TrimSpace(string(raw))), &evt); err != nil {
			t.Fatalf("unmarshal active file: %v", err)
		}
		if string(evt.Payload) != "gen-2" {
			t.Fatalf("active payload = %q, want gen-2", string(evt.Payload))
		}
	})
}

func TestWALSyncErrorTruncatesUncommittedBytes(t *testing.T) {
	dir := t.TempDir()
	w, replayed, err := openWAL(dir)
	if err != nil {
		t.Fatalf("openWAL: %v", err)
	}
	if len(replayed) != 0 {
		t.Fatalf("expected 0 initial replayed events, got %d", len(replayed))
	}

	if err := w.AppendEnqueue(Event{ID: "evt-1", Payload: []byte("committed")}); err != nil {
		t.Fatalf("append evt-1: %v", err)
	}
	segPath := w.segmentPath(w.activeSeq)
	startPos := w.activeSize

	syncErr := errors.New("disk sync failed")
	w.syncFileFn = func(*os.File) error { return syncErr }
	if err := w.AppendEnqueue(Event{ID: "evt-uncommitted", Payload: []byte("phantom")}); !errors.Is(err, syncErr) {
		t.Fatalf("append with sync error = %v, want %v", err, syncErr)
	}

	st, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment: %v", err)
	}
	if st.Size() != startPos {
		t.Fatalf("segment size on disk = %d, want %d after sync rollback", st.Size(), startPos)
	}
	if w.activeSize != startPos {
		t.Fatalf("activeSize = %d, want %d after sync rollback", w.activeSize, startPos)
	}

	// Clear sync error and append another committed record.
	w.syncFileFn = nil
	if err := w.AppendEnqueue(Event{ID: "evt-2", Payload: []byte("after-recovery")}); err != nil {
		t.Fatalf("append evt-2: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close wal: %v", err)
	}

	w2, replayed2, err := openWAL(dir)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer func() { _ = w2.Close() }()

	if len(replayed2) != 2 {
		t.Fatalf("replayed %d events, want 2: %+v", len(replayed2), replayed2)
	}
	if replayed2[0].ID != "evt-1" || replayed2[1].ID != "evt-2" {
		t.Fatalf("replayed IDs = [%s, %s], want [evt-1, evt-2]", replayed2[0].ID, replayed2[1].ID)
	}
}

func TestWALSyncAndTruncateErrorUpdatesActiveSizeFromStat(t *testing.T) {
	dir := t.TempDir()
	w, _, err := openWAL(dir)
	if err != nil {
		t.Fatalf("openWAL: %v", err)
	}
	defer func() { _ = w.Close() }()

	if err := w.AppendEnqueue(Event{ID: "evt-1", Payload: []byte("committed")}); err != nil {
		t.Fatalf("append evt-1: %v", err)
	}
	segPath := w.segmentPath(w.activeSeq)
	startPos := w.activeSize

	syncErr := errors.New("sync failed")
	truncErr := errors.New("truncate failed")
	w.syncFileFn = func(*os.File) error { return syncErr }
	w.truncateFileFn = func(*os.File, int64) error { return truncErr }

	err = w.AppendEnqueue(Event{ID: "evt-2", Payload: []byte("untruncated")})
	if !errors.Is(err, syncErr) || !errors.Is(err, truncErr) {
		t.Fatalf("expected joined sync+truncate error, got %v", err)
	}

	st, statErr := os.Stat(segPath)
	if statErr != nil {
		t.Fatalf("stat segment: %v", statErr)
	}
	if st.Size() <= startPos {
		t.Fatalf("expected disk size > %d when truncate failed, got %d", startPos, st.Size())
	}
	if w.activeSize != st.Size() {
		t.Fatalf("activeSize = %d, want disk size %d so activeSize never trails disk", w.activeSize, st.Size())
	}
	w.syncFileFn = nil
	w.truncateFileFn = nil
}

func TestWALRotationErrorPreservesActiveSegment(t *testing.T) {
	cases := []struct {
		name      string
		injectErr func(w *wal, err error)
		clearErr  func(w *wal)
	}{
		{
			name: "OpenSegmentError",
			injectErr: func(w *wal, err error) {
				w.openSegmentFn = func(string, int, os.FileMode) (*os.File, error) { return nil, err }
			},
			clearErr: func(w *wal) { w.openSegmentFn = nil },
		},
		{
			name: "SyncDirError",
			injectErr: func(w *wal, err error) {
				w.syncDirFn = func(string) error { return err }
			},
			clearErr: func(w *wal) { w.syncDirFn = nil },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			w, _, err := openWAL(dir)
			if err != nil {
				t.Fatalf("openWAL: %v", err)
			}
			w.maxSegmentBytes = 64

			if err := w.AppendEnqueue(Event{ID: "evt-1", Payload: []byte(strings.Repeat("a", 48))}); err != nil {
				t.Fatalf("append evt-1: %v", err)
			}
			origSeq := w.activeSeq

			injected := errors.New("transient rotation error")
			tc.injectErr(w, injected)

			// This append triggers rotation because activeSize + incoming > maxSegmentBytes.
			if err := w.AppendEnqueue(Event{ID: "evt-2", Payload: []byte(strings.Repeat("b", 48))}); !errors.Is(err, injected) {
				t.Fatalf("append during rotation failure = %v, want %v", err, injected)
			}
			if w.activeFile == nil {
				t.Fatal("activeFile became nil after rotation failure")
			}
			if w.closed {
				t.Fatal("wal marked closed after rotation failure")
			}
			if w.activeSeq != origSeq {
				t.Fatalf("activeSeq = %d, want %d after rotation failure", w.activeSeq, origSeq)
			}

			// Clear error and verify subsequent append rotates and succeeds.
			tc.clearErr(w)
			if err := w.AppendEnqueue(Event{ID: "evt-2", Payload: []byte(strings.Repeat("b", 48))}); err != nil {
				t.Fatalf("append after clearing rotation error: %v", err)
			}
			if w.activeSeq != origSeq+1 {
				t.Fatalf("activeSeq = %d, want %d after successful rotation", w.activeSeq, origSeq+1)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close wal: %v", err)
			}
			// Explicit closed state rejects further writes and makes Close idempotent.
			if err := w.AppendEnqueue(Event{ID: "evt-3", Payload: []byte("c")}); err == nil || !strings.Contains(err.Error(), "wal is closed") {
				t.Fatalf("append after Close = %v, want wal is closed", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("second Close = %v, want nil", err)
			}

			w2, replayed, err := openWAL(dir)
			if err != nil {
				t.Fatalf("reopen wal: %v", err)
			}
			defer func() { _ = w2.Close() }()
			if len(replayed) != 2 || replayed[0].ID != "evt-1" || replayed[1].ID != "evt-2" {
				t.Fatalf("replayed = %+v, want [evt-1, evt-2]", replayed)
			}
		})
	}
}

func TestFlushLoopWaitsUntilRetryDeadlineWithoutSpinning(t *testing.T) {
	sink := &countingSink{fail: true}
	q, err := NewQueue(QueueConfig{
		Directory:           t.TempDir(),
		Sink:                sink,
		BatchSize:           1,
		BatchTimeout:        5 * time.Millisecond,
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: 150 * time.Millisecond,
		RetryMaxBackoff:     300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	defer func() { _ = q.Close() }()

	if err := q.Enqueue(context.Background(), Event{ID: "evt-spin", Payload: []byte("payload")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	waitForSinkCalls(t, sink, 2, 3*time.Second)

	wakeups := q.flushTimerWakeups.Load()
	if wakeups > 2 {
		t.Fatalf("flushLoop timer fired %d times during single retry backoff (BatchTimeout=5ms, Backoff=150ms); expected <= 2", wakeups)
	}
}

func TestFlushLoopReadyEventFlushesWhileDeferredEventWaits(t *testing.T) {
	q, sink := newTestQueue(t, QueueConfig{
		BatchSize:           100,
		BatchTimeout:        30 * time.Millisecond,
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: time.Hour,
		RetryMaxBackoff:     time.Hour,
	})

	sink.setFail(true)
	if err := q.Enqueue(context.Background(), Event{ID: "deferred", Payload: []byte("first")}); err != nil {
		t.Fatalf("enqueue deferred: %v", err)
	}
	awaitBatch(t, sink)

	// Clear sink failure and enqueue a fresh ready event; it must flush after
	// BatchTimeout even though the deferred event has a 1-hour retry deadline.
	sink.setFail(false)
	if err := q.Enqueue(context.Background(), Event{ID: "ready", Payload: []byte("second")}); err != nil {
		t.Fatalf("enqueue ready: %v", err)
	}
	batch := awaitBatch(t, sink)
	if len(batch) != 1 || string(batch[0]) != "second" {
		t.Fatalf("got batch %q, want [second]", batch)
	}
}

type blockingCloseTrackingSink struct {
	started    chan struct{}
	release    chan struct{}
	mu         sync.Mutex
	closeCalls int
	closeErr   error
}

func (s *blockingCloseTrackingSink) WriteEvent(ctx context.Context, data []byte, key []byte) error {
	return s.WriteBatch(ctx, [][]byte{data})
}

func (s *blockingCloseTrackingSink) WriteBatch(ctx context.Context, events [][]byte) error {
	select {
	case <-s.started:
	default:
		close(s.started)
	}
	<-s.release
	return nil
}

func (s *blockingCloseTrackingSink) Flush(context.Context) error { return nil }

func (s *blockingCloseTrackingSink) Close(context.Context) error {
	s.mu.Lock()
	s.closeCalls++
	err := s.closeErr
	s.mu.Unlock()
	return err
}

func TestQueueCloseRejectsConcurrentEnqueuesImmediately(t *testing.T) {
	sink := &blockingCloseTrackingSink{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	q, err := NewQueue(QueueConfig{
		Directory:     t.TempDir(),
		Sink:          sink,
		BatchSize:     1,
		BatchTimeout:  time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}

	if err := q.Enqueue(context.Background(), Event{ID: "in-flight", Payload: []byte("first")}); err != nil {
		t.Fatalf("enqueue first: %v", err)
	}
	// Wait until flushLoop is actively blocked inside Sink.WriteBatch.
	<-sink.started

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- q.Close()
	}()

	// Wait until Close has set q.closed = true while flushLoop is still blocked.
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := q.Enqueue(context.Background(), Event{ID: "late-single", Payload: []byte("late")})
		if errors.Is(err, ErrQueueClosed) {
			break
		}
		if time.Now().After(deadline) {
			close(sink.release)
			t.Fatalf("Enqueue did not return ErrQueueClosed while Close was waiting on flushLoop; last err=%v", err)
		}
		time.Sleep(time.Millisecond)
	}

	errs := q.EnqueueBatch(context.Background(), []Event{{ID: "late-batch", Payload: []byte("late")}})
	if len(errs) != 1 || !errors.Is(errs[0], ErrQueueClosed) {
		close(sink.release)
		t.Fatalf("EnqueueBatch while closing = %v, want [ErrQueueClosed]", errs)
	}

	// Unblock flushLoop and confirm Close completes cleanly and closes the sink.
	close(sink.release)
	if err := <-closeDone; err != nil {
		t.Fatalf("Close() error = %v, want nil", err)
	}
	sink.mu.Lock()
	calls := sink.closeCalls
	sink.mu.Unlock()
	if calls != 1 {
		t.Fatalf("sink.Close called %d times, want 1", calls)
	}
}

type failingWriteAndCloseSink struct {
	writeErr   error
	closeErr   error
	closeCalls int
}

func (*failingWriteAndCloseSink) WriteEvent(context.Context, []byte, []byte) error { return nil }
func (s *failingWriteAndCloseSink) WriteBatch(context.Context, [][]byte) error     { return s.writeErr }
func (*failingWriteAndCloseSink) Flush(context.Context) error                      { return nil }
func (s *failingWriteAndCloseSink) Close(context.Context) error {
	s.closeCalls++
	return s.closeErr
}

func TestQueueCloseJoinsDrainFlushAndSinkErrors(t *testing.T) {
	writeErr := errors.New("write failed")
	closeErr := errors.New("sink close failed")
	sink := &failingWriteAndCloseSink{writeErr: writeErr, closeErr: closeErr}

	q, err := NewQueue(QueueConfig{
		Directory:           t.TempDir(),
		Sink:                sink,
		BatchSize:           100,
		BatchTimeout:        time.Hour,
		FlushInterval:       time.Hour,
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: time.Hour,
		RetryMaxBackoff:     time.Hour,
	})
	if err != nil {
		t.Fatalf("new queue: %v", err)
	}
	if err := q.Enqueue(context.Background(), Event{ID: "evt-1", Payload: []byte("payload")}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	err = q.Close()
	if err == nil {
		t.Fatal("expected joined close error, got nil")
	}
	if !strings.Contains(err.Error(), "incomplete queue close: 1 pending events (7 bytes)") {
		t.Fatalf("Close() error = %v, want incomplete-drain message", err)
	}
	if !errors.Is(err, writeErr) {
		t.Fatalf("Close() error = %v, want to preserve writeErr", err)
	}
	if !errors.Is(err, closeErr) {
		t.Fatalf("Close() error = %v, want to preserve sink closeErr", err)
	}
	if sink.closeCalls != 1 {
		t.Fatalf("sink.Close called %d times, want 1", sink.closeCalls)
	}
}

func TestDiskSinkRejectsWriteAndFlushAfterClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.ndjson")
	sink, err := NewDiskSink(DiskSinkConfig{Path: path})
	if err != nil {
		t.Fatalf("new disk sink: %v", err)
	}

	ctx := context.Background()
	if err := sink.WriteEvent(ctx, []byte("before-close"), nil); err != nil {
		t.Fatalf("write before close: %v", err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatalf("flush before close: %v", err)
	}
	if err := sink.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	// Closing a second time must remain idempotent.
	if err := sink.Close(ctx); err != nil {
		t.Fatalf("second close: %v", err)
	}

	// Remove the file so we can also assert post-close calls do not recreate it.
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove closed sink file: %v", err)
	}

	if err := sink.WriteBatch(ctx, [][]byte{[]byte("after-close")}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("WriteBatch after Close = %v, want os.ErrClosed", err)
	}
	if err := sink.WriteEvent(ctx, []byte("after-close"), nil); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("WriteEvent after Close = %v, want os.ErrClosed", err)
	}
	if err := sink.Flush(ctx); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Flush after Close = %v, want os.ErrClosed", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected post-close calls not to recreate %s, stat err=%v", path, err)
	}
}
