package processing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/redis/go-redis/v9"
)

type fakeSink struct {
	mu     sync.Mutex
	writes int
	errs   []error
}

func (s *fakeSink) Name() string { return "fake" }

func (s *fakeSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := s.writes
	s.writes++
	if idx < len(s.errs) {
		return s.errs[idx]
	}
	return nil
}

func (s *fakeSink) Flush(context.Context) error { return nil }
func (s *fakeSink) Close(context.Context) error { return nil }

func (s *fakeSink) Writes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

func TestProcessorInvalidEventWritesDLQ(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")
	p, err := New(Config{
		DLQEnabled:          true,
		DLQPath:             dlqPath,
		ValidateJSONObjects: true,
	}, &fakeSink{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	res := p.Process(context.Background(), []byte("123"))
	if !res.Invalid {
		t.Fatalf("expected invalid result")
	}
	if !errors.Is(res.Err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent, got %v", res.Err)
	}

	raw, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected one dlq entry, got %d", len(lines))
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil {
		t.Fatalf("decode dlq entry: %v", err)
	}
	if !strings.Contains(entry["error"].(string), "invalid event payload") {
		t.Fatalf("unexpected dlq error: %v", entry["error"])
	}
}

func TestProcessorRetryAndDLQOnPrimaryFailure(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")
	primary := &fakeSink{errs: []error{errors.New("primary failed"), errors.New("primary failed")}}
	p, err := New(Config{
		DeliveryPolicy:      "require_primary",
		RetryEnabled:        true,
		RetryMaxAttempts:    2,
		RetryInitialBackoff: time.Millisecond,
		RetryMaxBackoff:     time.Millisecond,
		DLQEnabled:          true,
		DLQPath:             dlqPath,
		DLQOnPrimaryFail:    true,
		ValidateJSONObjects: true,
	}, primary, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	res := p.Process(context.Background(), []byte(`{"event_id":"evt-1","event":"a"}`))
	if res.Err == nil {
		t.Fatalf("expected processing error")
	}
	if got := primary.Writes(); got != 2 {
		t.Fatalf("expected 2 retries, got %d", got)
	}

	raw, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	if !strings.Contains(string(raw), "primary failed") {
		t.Fatalf("expected dlq to contain primary failure, got %s", string(raw))
	}
}

func TestProcessorDedupeSkipsSecondWrite(t *testing.T) {
	primary := &fakeSink{}
	p, err := New(Config{
		DedupeEnabled:       true,
		DedupeKey:           "event_id",
		DedupeWindow:        time.Minute,
		ValidateJSONObjects: true,
	}, primary, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	first := p.Process(context.Background(), []byte(`{"event_id":"evt-1","event":"a"}`))
	second := p.Process(context.Background(), []byte(`{"event_id":"evt-1","event":"a"}`))
	if !first.Accepted || first.Deduped {
		t.Fatalf("unexpected first result: %+v", first)
	}
	if !second.Accepted || !second.Deduped {
		t.Fatalf("expected second event to dedupe, got %+v", second)
	}
	if got := primary.Writes(); got != 1 {
		t.Fatalf("expected single sink write, got %d", got)
	}
}

func TestProcessorDedupeReleasesReservationOnFailedDeliveryWithoutDLQ(t *testing.T) {
	t.Run("Process releases dedupe reservation on failure and dedupes after recovery", func(t *testing.T) {
		primary := &fakeSink{errs: []error{errors.New("transient primary failure")}}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-retry-1","event":"a"}`)
		first := p.Process(context.Background(), raw)
		if first.Err == nil || first.Accepted || first.Deduped || first.DLQWritten {
			t.Fatalf("expected failed first attempt without DLQ, got %+v", first)
		}

		retry := p.Process(context.Background(), raw)
		if retry.Err != nil || !retry.Accepted || retry.Deduped {
			t.Fatalf("expected retry to deliver instead of deduping, got %+v", retry)
		}
		if got := primary.Writes(); got != 2 {
			t.Fatalf("expected 2 sink write attempts (1 failed + 1 succeeded), got %d", got)
		}

		dup := p.Process(context.Background(), raw)
		if dup.Err != nil || !dup.Accepted || !dup.Deduped {
			t.Fatalf("expected post-delivery duplicate to be deduped, got %+v", dup)
		}
		if got := primary.Writes(); got != 2 {
			t.Fatalf("expected duplicate to skip sink write, got %d", got)
		}
	})

	t.Run("ProcessBatch releases dedupe reservation on failure without DLQ", func(t *testing.T) {
		primary := &fakeSink{errs: []error{errors.New("transient batch failure")}}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-batch-retry-1","event":"a"}`)
		res1 := p.ProcessBatch(context.Background(), [][]byte{raw})
		if len(res1) != 1 || res1[0].Err == nil || res1[0].Deduped || res1[0].DLQWritten {
			t.Fatalf("expected failed batch attempt without DLQ, got %+v", res1)
		}

		retry := p.Process(context.Background(), raw)
		if retry.Err != nil || !retry.Accepted || retry.Deduped {
			t.Fatalf("expected retry after failed batch to deliver, got %+v", retry)
		}
	})

	t.Run("Process keeps dedupe reservation when failure is durably written to DLQ", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		primary := &fakeSink{errs: []error{errors.New("primary failure")}}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DLQEnabled:          true,
			DLQPath:             dlqPath,
			DLQOnPrimaryFail:    true,
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-dlq-1","event":"a"}`)
		first := p.Process(context.Background(), raw)
		if first.Err == nil || !first.DLQWritten {
			t.Fatalf("expected failed attempt with DLQWritten=true, got %+v", first)
		}
		second := p.Process(context.Background(), raw)
		if second.Err != nil || !second.Accepted || !second.Deduped {
			t.Fatalf("expected second attempt after durable DLQ to dedupe, got %+v", second)
		}
	})

	t.Run("Process distinguishes in-flight reservation from committed delivery", func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		primary := &blockingTestSink{
			entered: entered,
			release: release,
		}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-inflight-1","event":"a"}`)
		firstDone := make(chan Result, 1)
		go func() {
			firstDone <- p.Process(context.Background(), raw)
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first delivery did not enter sink")
		}

		// While attempt 1 is still in-flight, attempt 2 must NOT report Accepted+Deduped.
		second := p.Process(context.Background(), raw)
		if !errors.Is(second.Err, ErrDedupeInFlight) || second.Accepted || second.Deduped {
			t.Fatalf("expected ErrDedupeInFlight while attempt 1 is in-flight, got %+v", second)
		}

		// Allow attempt 1 to succeed and commit.
		close(release)
		first := <-firstDone
		if first.Err != nil || !first.Accepted || first.Deduped {
			t.Fatalf("expected first attempt to succeed, got %+v", first)
		}

		// After commit, attempt 3 must be deduped as committed.
		third := p.Process(context.Background(), raw)
		if third.Err != nil || !third.Accepted || !third.Deduped {
			t.Fatalf("expected post-commit duplicate to be deduped, got %+v", third)
		}
	})

	t.Run("ProcessBatch links same-batch duplicates to leader outcome", func(t *testing.T) {
		primary := &fakeSink{errs: []error{errors.New("transient batch failure")}}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-same-batch-1","event":"a"}`)
		resFail := p.ProcessBatch(context.Background(), [][]byte{raw, raw})
		if len(resFail) != 2 {
			t.Fatalf("expected 2 results, got %d", len(resFail))
		}
		if resFail[0].Err == nil || resFail[0].Accepted || resFail[1].Err == nil || resFail[1].Accepted || resFail[1].Deduped {
			t.Fatalf("expected both copies to fail when leader fails without DLQ, got %+v", resFail)
		}

		// Retry batch now succeeds: leader delivers and second copy is deduped.
		resOK := p.ProcessBatch(context.Background(), [][]byte{raw, raw})
		if resOK[0].Err != nil || !resOK[0].Accepted || resOK[0].Deduped {
			t.Fatalf("expected leader to deliver on retry, got %+v", resOK[0])
		}
		if resOK[1].Err != nil || !resOK[1].Accepted || !resOK[1].Deduped {
			t.Fatalf("expected second copy to dedupe after leader committed, got %+v", resOK[1])
		}
	})

	t.Run("Redis dedupe distinguishes pending, released, and committed with token-checked CAS", func(t *testing.T) {
		mr := miniredis.RunT(t)
		primary := &fakeSink{errs: []error{errors.New("transient redis-backed failure")}}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "dedupe:",
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		// 1. Pre-existing pending reservation (simulating another in-flight or crashed worker)
		// must return ErrDedupeInFlight rather than Accepted+Deduped.
		if err := mr.Set("dedupe:evt-redis-1", "pending:other-worker:1"); err != nil {
			t.Fatalf("seed pending redis key: %v", err)
		}
		raw := []byte(`{"event_id":"evt-redis-1","event":"a"}`)
		inFlight := p.Process(context.Background(), raw)
		if !errors.Is(inFlight.Err, ErrDedupeInFlight) || inFlight.Accepted || inFlight.Deduped {
			t.Fatalf("expected ErrDedupeInFlight for pending redis key, got %+v", inFlight)
		}

		// 2. Stale release with wrong token must NOT delete the other worker's pending key.
		p.releaseDedupe(context.Background(), dedupeReservation{
			key:        "evt-redis-1",
			redisToken: "pending:stale-worker:99",
		})
		if !mr.Exists("dedupe:evt-redis-1") {
			t.Fatal("stale release must not delete another worker's pending key")
		}

		// 3. Clear the foreign pending key; attempt 1 fails -> releases its own key.
		mr.Del("dedupe:evt-redis-1")
		failed := p.Process(context.Background(), raw)
		if failed.Err == nil || failed.Accepted {
			t.Fatalf("expected first delivery failure, got %+v", failed)
		}
		if mr.Exists("dedupe:evt-redis-1") {
			t.Fatal("failed delivery without DLQ must release its own pending redis key")
		}

		// 4. Retry succeeds -> commits key as "committed".
		okRes := p.Process(context.Background(), raw)
		if okRes.Err != nil || !okRes.Accepted || okRes.Deduped {
			t.Fatalf("expected retry to succeed, got %+v", okRes)
		}
		val, err := mr.Get("dedupe:evt-redis-1")
		if err != nil || val != redisDedupeCommittedValue {
			t.Fatalf("expected committed marker in redis, got val=%q err=%v", val, err)
		}

		// 5. Stale release must NOT delete a committed key.
		p.releaseDedupe(context.Background(), dedupeReservation{
			key:        "evt-redis-1",
			redisToken: "pending:stale-worker:100",
		})
		if val, err := mr.Get("dedupe:evt-redis-1"); err != nil || val != redisDedupeCommittedValue {
			t.Fatalf("committed marker must survive stale release, got val=%q err=%v", val, err)
		}

		// 6. Subsequent duplicate hits committed marker and dedupes cleanly.
		dup := p.Process(context.Background(), raw)
		if dup.Err != nil || !dup.Accepted || !dup.Deduped {
			t.Fatalf("expected post-commit duplicate to dedupe, got %+v", dup)
		}
	})
}

type blockingTestSink struct {
	entered chan struct{}
	release chan struct{}
}

func (s *blockingTestSink) Name() string { return "blocking" }
func (s *blockingTestSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return nil
}
func (s *blockingTestSink) Flush(context.Context) error { return nil }
func (s *blockingTestSink) Close(context.Context) error { return nil }

func TestProcessorBestEffortUsesSecondarySuccess(t *testing.T) {
	primary := &fakeSink{errs: []error{errors.New("primary failed")}}
	secondary := &fakeSink{}
	p, err := New(Config{
		DeliveryPolicy:      "best_effort",
		ValidateJSONObjects: true,
	}, primary, []NamedSink{{Name: "secondary", Sink: secondary}}, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	res := p.Process(context.Background(), []byte(`{"event":"a"}`))
	if res.Err != nil {
		t.Fatalf("expected best effort to succeed, got %v", res.Err)
	}
	if !res.Accepted {
		t.Fatalf("expected accepted result")
	}
	if res.Outcome.FailureCount() != 1 {
		t.Fatalf("expected one tracked failure, got %d", res.Outcome.FailureCount())
	}
}

// TestNewRedisDedupeClientHonorsContextTimeouts verifies that the Redis client
// built in New is configured to respect the deadlines of the contexts passed
// to its commands (go-redis disables this by default).
func TestNewRedisDedupeClientHonorsContextTimeouts(t *testing.T) {
	mr := miniredis.RunT(t)
	p, err := New(Config{
		DedupeBackend:   "redis",
		DedupeRedisAddr: mr.Addr(),
	}, &fakeSink{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	if p.redisClient == nil {
		t.Fatal("expected a redis dedupe client")
	}
	if !p.redisClient.Options().ContextTimeoutEnabled {
		t.Fatal("redis dedupe client does not honor context timeouts")
	}
}

// TestProcessorRedisDedupeHonorsCanceledContext verifies that the Redis
// dedupe SetNX call is derived from the caller's context. A canceled caller
// must abort the dedupe check instead of silently using context.Background()
// and writing the key anyway.
func TestProcessorRedisDedupeHonorsCanceledContext(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = client.Close() }()

	p := &Processor{
		cfg: Config{
			DedupeEnabled: true,
			DedupeKey:     "event_id",
			DedupeWindow:  time.Minute,
		},
		primarySink: &fakeSink{},
		redisClient: client,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	dup, err := p.isDuplicate(ctx, "evt-canceled")
	if err == nil {
		t.Fatalf("expected dedupe error for canceled context, got duplicate=%v err=%v", dup, err)
	}
	if dup {
		t.Fatal("expected duplicate=false when the dedupe check fails")
	}
	if mr.Exists("evt-canceled") {
		t.Fatal("dedupe key was written despite a canceled caller context")
	}
}

// TestProcessorRedisDedupeUsesCallerDeadline verifies that a caller deadline
// bounds a Redis dedupe operation against a hung Redis server. Without the
// derived timeout, Process would block until Redis's own (long) read timeout.
func TestProcessorRedisDedupeUsesCallerDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	// Accept connections but never reply, simulating a hung Redis server.
	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()

	client := redis.NewClient(&redis.Options{
		Addr:                  ln.Addr().String(),
		DialTimeout:           time.Second,
		ReadTimeout:           30 * time.Second,
		WriteTimeout:          time.Second,
		MaxRetries:            -1,
		ContextTimeoutEnabled: true,
	})
	defer func() { _ = client.Close() }()

	p := &Processor{
		cfg: Config{
			DedupeEnabled: true,
			DedupeKey:     "event_id",
			DedupeWindow:  time.Minute,
		},
		primarySink: &fakeSink{},
		redisClient: client,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	res := p.Process(ctx, []byte(`{"event_id":"evt-timeout"}`))
	elapsed := time.Since(start)

	if !errors.Is(res.Err, ErrDedupeUnavailable) {
		t.Fatalf("expected ErrDedupeUnavailable, got %+v", res)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Process blocked for %v despite a 200ms caller deadline", elapsed)
	}
}

// alwaysFailSink returns an error on every write so that all retry attempts
// (and therefore retry jitter) are exercised on every Process call.
type alwaysFailSink struct {
	err error
}

func (s *alwaysFailSink) Name() string { return "always-fail" }

func (s *alwaysFailSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	return s.err
}
func (s *alwaysFailSink) Flush(context.Context) error { return nil }
func (s *alwaysFailSink) Close(context.Context) error { return nil }

// TestProcessorConcurrentRetryJitter exercises retry jitter from many
// goroutines against a single Processor sharing one *rand.Rand. Under
// `go test -race` this detects the data race on math/rand.Rand's internal
// state that occurs when Process is called concurrently by request handlers.
func TestProcessorConcurrentRetryJitter(t *testing.T) {
	primary := &alwaysFailSink{err: errors.New("primary failed")}
	p, err := New(Config{
		DeliveryPolicy:      "require_primary",
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: time.Microsecond,
		RetryMaxBackoff:     time.Millisecond,
		RetryJitter:         true,
		ValidateJSONObjects: true,
	}, primary, nil, nil, rand.New(rand.NewSource(1)))
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	const (
		goroutines = 64
		iterations = 32
	)
	raw := []byte(`{"event_id":"evt-jitter","event":"a"}`)

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				res := p.Process(context.Background(), raw)
				if res.Err == nil {
					errCh <- errors.New("expected processing error from always-failing sink")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

type barrierSink struct {
	name    string
	entered chan struct{}
	release <-chan struct{}
	mu      sync.Mutex
	writes  int
}

func (s *barrierSink) Name() string { return s.name }

func (s *barrierSink) WriteEvent(ctx context.Context, _ []byte, _ *collectorevent.Event) error {
	s.mu.Lock()
	s.writes++
	s.mu.Unlock()
	select {
	case s.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *barrierSink) Flush(context.Context) error { return nil }
func (s *barrierSink) Close(context.Context) error { return nil }

func TestProcessorRunsPrimaryAndSecondaryFanoutConcurrently(t *testing.T) {
	entered := make(chan struct{}, 3)
	release := make(chan struct{})

	primary := &barrierSink{name: "primary", entered: entered, release: release}
	sec1 := &barrierSink{name: "sec1", entered: entered, release: release}
	sec2 := &barrierSink{name: "sec2", entered: entered, release: release}

	p, err := New(Config{
		DeliveryPolicy:      "require_all",
		ConcurrentFanout:    true,
		ValidateJSONObjects: true,
	}, primary, []NamedSink{
		{Name: "sec1", Sink: sec1},
		{Name: "sec2", Sink: sec2},
	}, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	done := make(chan Result, 1)
	go func() {
		done <- p.Process(context.Background(), []byte(`{"event_id":"e1"}`))
	}()

	// All 3 sinks must enter WriteEvent concurrently before any is released.
	// Sequential execution would block on primary and time out here.
	for i := 0; i < 3; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatalf("only %d of 3 sinks started concurrently; fanout is not parallel", i)
		}
	}
	close(release)

	res := <-done
	if !res.Accepted || res.Err != nil {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.Outcome.SecondarySuccess != 2 {
		t.Fatalf("SecondarySuccess = %d, want 2", res.Outcome.SecondarySuccess)
	}
}

func TestProcessBatchFanoutConcurrently(t *testing.T) {
	entered := make(chan struct{}, 3)
	release := make(chan struct{})

	primary := &barrierSink{name: "primary", entered: entered, release: release}
	sec1 := &barrierSink{name: "sec1", entered: entered, release: release}
	sec2 := &barrierSink{name: "sec2", entered: entered, release: release}

	p, err := New(Config{
		DeliveryPolicy:      "require_all",
		ValidateJSONObjects: true,
	}, primary, []NamedSink{
		{Name: "sec1", Sink: sec1},
		{Name: "sec2", Sink: sec2},
	}, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	done := make(chan []Result, 1)
	go func() {
		done <- p.ProcessBatch(context.Background(), [][]byte{[]byte(`{"event_id":"e1"}`)})
	}()

	for i := 0; i < 3; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatalf("only %d of 3 sinks started concurrently; ProcessBatch fanout is not parallel", i)
		}
	}
	close(release)

	results := <-done
	if len(results) != 1 || !results[0].Accepted || results[0].Err != nil {
		t.Fatalf("unexpected results: %+v", results)
	}
	if results[0].Outcome.SecondarySuccess != 2 {
		t.Fatalf("SecondarySuccess = %d, want 2", results[0].Outcome.SecondarySuccess)
	}
}

func TestProcessorRequireAllRetryDoesNotDuplicateSucceededSinks(t *testing.T) {
	primary := &fakeSink{}
	secOK := &fakeSink{}
	secFlaky := &fakeSink{errs: []error{errors.New("transient kafka error"), nil}}
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")

	p, err := New(Config{
		DeliveryPolicy:      "require_all",
		RetryEnabled:        true,
		RetryMaxAttempts:    3,
		RetryInitialBackoff: time.Millisecond,
		RetryMaxBackoff:     time.Millisecond,
		DLQEnabled:          true,
		DLQPath:             dlqPath,
		DLQOnPolicyFail:     true,
		ValidateJSONObjects: true,
	}, primary, []NamedSink{
		{Name: "sec-ok", Sink: secOK},
		{Name: "sec-flaky", Sink: secFlaky},
	}, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	res := p.Process(context.Background(), []byte(`{"event_id":"evt-1"}`))
	if !res.Accepted || res.Err != nil {
		t.Fatalf("expected require_all retry to succeed, got %+v", res)
	}
	if got := primary.Writes(); got != 1 {
		t.Fatalf("primary writes = %d, want 1 (no duplicate writes on retry)", got)
	}
	if got := secOK.Writes(); got != 1 {
		t.Fatalf("secOK writes = %d, want 1 (no duplicate writes on retry)", got)
	}
	if got := secFlaky.Writes(); got != 2 {
		t.Fatalf("secFlaky writes = %d, want 2 (1 failed + 1 succeeded)", got)
	}
	raw, _ := os.ReadFile(dlqPath)
	if len(strings.TrimSpace(string(raw))) != 0 {
		t.Fatalf("expected empty DLQ on successful retry, got %q", string(raw))
	}
}

type fakeBatchSink struct {
	mu          sync.Mutex
	batchCalls  int
	batches     [][][]byte
	eventWrites int
	errs        []error
}

func (s *fakeBatchSink) Name() string { return "fake-batch" }

func (s *fakeBatchSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.eventWrites++
	return nil
}

func (s *fakeBatchSink) WriteBatch(_ context.Context, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	idx := s.batchCalls
	s.batchCalls++
	cp := make([][]byte, len(events))
	for i, e := range events {
		cp[i] = append([]byte(nil), e...)
	}
	s.batches = append(s.batches, cp)
	if idx < len(s.errs) {
		return s.errs[idx]
	}
	return nil
}

func (s *fakeBatchSink) Flush(context.Context) error { return nil }
func (s *fakeBatchSink) Close(context.Context) error { return nil }

func TestProcessBatchFiltersEventsAndUsesBatchSink(t *testing.T) {
	primary := &fakeBatchSink{}
	secondary := &fakeSink{} // non-BatchSink fallback
	fallback := &fakeBatchSink{}
	quarantinePath := filepath.Join(t.TempDir(), "quarantine.ndjson")
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")

	p, err := New(Config{
		DeliveryPolicy:      "require_primary",
		ValidateJSONObjects: true,
		DedupeEnabled:       true,
		DedupeKey:           "event_id",
		DedupeWindow:        time.Minute,
		DLQEnabled:          true,
		DLQPath:             dlqPath,
		DLQOnPrimaryFail:    true,
		Schema: SchemaConfig{
			Mode:           "quarantine",
			SchemaVersion:  "1.0",
			EventVersion:   "1.0",
			QuarantinePath: quarantinePath,
			Registry: []SchemaRegistryEntry{
				{SchemaVersion: "1.0", EventVersion: "1.0", RequiredFields: []string{"event_id"}},
			},
		},
		Privacy: PrivacyConfig{
			Mode:      "enforce",
			Blocklist: []string{"secret"},
		},
	}, primary, []NamedSink{{Name: "sec", Sink: secondary}}, &NamedSink{Name: "fb", Sink: fallback}, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	events := [][]byte{
		[]byte(`not-json`),                               // 0: invalid JSON
		[]byte(`{"no_event_id":true}`),                   // 1: quarantined (missing event_id)
		[]byte(`{"event_id":"e1","secret":"topsecret"}`), // 2: valid (redacted)
		[]byte(`{"event_id":"e1","secret":"topsecret"}`), // 3: duplicate
		[]byte(`{"event_id":"e2","msg":"ok"}`),           // 4: valid
	}

	results := p.ProcessBatch(context.Background(), events)
	if len(results) != len(events) {
		t.Fatalf("results len = %d, want %d", len(results), len(events))
	}
	if !results[0].Invalid {
		t.Fatalf("event 0 should be invalid: %+v", results[0])
	}
	if !results[1].Quarantined || !results[1].Accepted {
		t.Fatalf("event 1 should be quarantined: %+v", results[1])
	}
	if !results[2].Accepted || results[2].Err != nil {
		t.Fatalf("event 2 should be accepted: %+v", results[2])
	}
	if !results[3].Deduped || !results[3].Accepted {
		t.Fatalf("event 3 should be deduped: %+v", results[3])
	}
	if !results[4].Accepted || results[4].Err != nil {
		t.Fatalf("event 4 should be accepted: %+v", results[4])
	}

	// Primary BatchSink must receive exactly 1 WriteBatch call with the 2 surviving events.
	if primary.batchCalls != 1 || primary.eventWrites != 0 {
		t.Fatalf("primary batchCalls=%d eventWrites=%d, want 1 and 0", primary.batchCalls, primary.eventWrites)
	}
	if len(primary.batches[0]) != 2 {
		t.Fatalf("primary batch len = %d, want 2", len(primary.batches[0]))
	}
	if strings.Contains(string(primary.batches[0][0]), "topsecret") {
		t.Fatalf("expected secret to be redacted before sink delivery, got %s", string(primary.batches[0][0]))
	}
	// Non-BatchSink secondary falls back to WriteEvent for the 2 surviving events.
	if secondary.Writes() != 2 {
		t.Fatalf("secondary writes = %d, want 2", secondary.Writes())
	}
}

func TestProcessBatchFallbackAndDLQOnPrimaryFailure(t *testing.T) {
	primary := &fakeBatchSink{errs: []error{errors.New("primary down")}}
	fallback := &fakeBatchSink{}
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")

	p, err := New(Config{
		DeliveryPolicy:        "require_primary",
		FallbackEnabled:       true,
		FallbackOnPrimaryFail: true,
		DLQEnabled:            true,
		DLQPath:               dlqPath,
		DLQOnPrimaryFail:      true,
		ValidateJSONObjects:   true,
	}, primary, nil, &NamedSink{Name: "fallback", Sink: fallback}, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	results := p.ProcessBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"e1"}`),
		[]byte(`{"event_id":"e2"}`),
	})
	for i, res := range results {
		if res.Accepted || res.Err == nil || !res.Outcome.FallbackAttempted {
			t.Fatalf("result[%d] unexpected: %+v", i, res)
		}
	}
	if fallback.batchCalls != 1 || len(fallback.batches[0]) != 2 {
		t.Fatalf("expected fallback WriteBatch with 2 events, got calls=%d", fallback.batchCalls)
	}
	raw, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 DLQ entries, got %d", len(lines))
	}
}

func TestValidateSchemaModeOffSkipsDecodeAndMarshal(t *testing.T) {
	p := &Processor{
		cfg: Config{
			Schema: SchemaConfig{
				Mode:          "off",
				SchemaVersion: "v1",
				EventVersion:  "v1",
			},
		},
	}
	raw := []byte(`{"event":"a","service":"checkout"}`)
	got, err := p.validateSchema(raw)
	if err != nil {
		t.Fatalf("validateSchema failed: %v", err)
	}
	if string(got) != string(raw) {
		t.Fatalf("mode=off mutated payload: got %q, want %q", got, raw)
	}
}

func TestRedactPIISkipsMarshalWhenUnmodified(t *testing.T) {
	p := &Processor{
		cfg: Config{
			Privacy: PrivacyConfig{
				Mode:      "warn",
				Blocklist: []string{"password", "secret", "token"},
			},
		},
	}
	// Distinct key order / whitespace ensures we detect any re-marshaling.
	raw := []byte(`{ "z": 1, "a": "ok" }`)
	got, err := p.redactPII(raw)
	if err != nil {
		t.Fatalf("redactPII failed: %v", err)
	}
	if string(got) != string(raw) {
		t.Fatalf("expected unchanged payload bytes to be returned verbatim, got %q, want %q", got, raw)
	}
}

func TestProcessParsedPreservesRawWhenCleanAndEnforcesMaxEventBytesWhenDirty(t *testing.T) {
	sink := &capturingSink{}
	p, err := New(Config{
		Schema: SchemaConfig{Mode: "off", SchemaVersion: "v1", EventVersion: "v1"},
		Privacy: PrivacyConfig{
			Mode:      "warn",
			Blocklist: []string{"password"},
		},
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	// Clean event: original raw bytes delivered verbatim (no json.Marshal).
	rawClean := []byte(`{ "z": 1, "a": "hello" }`)
	evClean, err := ParseEventObject(rawClean)
	if err != nil {
		t.Fatalf("parse clean: %v", err)
	}
	res := p.ProcessParsed(context.Background(), evClean)
	if !res.Accepted || res.Err != nil {
		t.Fatalf("expected clean event accepted, got %+v", res)
	}
	if got := string(sink.Delivered()[0]); got != string(rawClean) {
		t.Fatalf("clean event was re-marshaled: got %q, want %q", got, rawClean)
	}

	// Dirty event exceeding MaxEventBytes is rejected before sink delivery.
	rawDirty := []byte(`{"password":"x"}`)
	evDirty, err := ParseEventObject(rawDirty)
	if err != nil {
		t.Fatalf("parse dirty: %v", err)
	}
	evDirty.MaxEventBytes = int64(len(rawDirty))
	res = p.ProcessParsed(context.Background(), evDirty)
	if !res.Invalid || !errors.Is(res.Err, ErrEventTooLargeAfterGovernance) {
		t.Fatalf("expected ErrEventTooLargeAfterGovernance, got %+v", res)
	}
	if len(sink.Delivered()) != 1 {
		t.Fatalf("oversized dirty event should not have been delivered; got %d deliveries", len(sink.Delivered()))
	}
}

type failingAppendWriter struct {
	err error
}

func (w *failingAppendWriter) Write([]byte) (int, error) { return 0, w.err }
func (w *failingAppendWriter) Close() error              { return nil }

func TestProcessSetsDLQWrittenOnSuccessAndFailure(t *testing.T) {
	t.Run("dlq write succeeds", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DLQEnabled:          true,
			DLQPath:             dlqPath,
			DLQOnPrimaryFail:    true,
			ValidateJSONObjects: true,
		}, &alwaysFailSink{err: errors.New("primary failed")}, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		res := p.Process(context.Background(), []byte(`{"event":"a"}`))
		if res.Err == nil {
			t.Fatal("expected processing error")
		}
		if !res.DLQWritten {
			t.Fatal("expected Result.DLQWritten to be true when DLQ append succeeds")
		}
	})

	t.Run("dlq disabled", func(t *testing.T) {
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DLQEnabled:          false,
			ValidateJSONObjects: true,
		}, &alwaysFailSink{err: errors.New("primary failed")}, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		res := p.Process(context.Background(), []byte(`{"event":"a"}`))
		if res.Err == nil {
			t.Fatal("expected processing error")
		}
		if res.DLQWritten {
			t.Fatal("expected Result.DLQWritten to be false when DLQ is disabled")
		}
	})

	t.Run("dlq append fails", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DLQEnabled:          true,
			DLQPath:             dlqPath,
			DLQOnPrimaryFail:    true,
			ValidateJSONObjects: true,
		}, &alwaysFailSink{err: errors.New("primary failed")}, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		p.dlqMu.Lock()
		_ = p.dlqFile.Close()
		p.dlqFile = &failingAppendWriter{err: errors.New("disk full")}
		p.dlqMu.Unlock()

		res := p.Process(context.Background(), []byte(`{"event":"a"}`))
		if res.Err == nil {
			t.Fatal("expected processing error")
		}
		if res.DLQWritten {
			t.Fatal("expected Result.DLQWritten to be false when DLQ append fails")
		}
	})
}

type syncTrackingAppendWriter struct {
	mu      sync.Mutex
	writes  int
	syncs   int
	data    []byte
	syncErr error
}

func (w *syncTrackingAppendWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	w.data = append(w.data, p...)
	return len(p), nil
}

func (w *syncTrackingAppendWriter) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.syncs++
	return w.syncErr
}

func (w *syncTrackingAppendWriter) Close() error { return nil }

func TestWriteDLQSyncsBeforeReportingDurable(t *testing.T) {
	t.Run("sync succeeds", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		var okCount, failCount int64
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DLQEnabled:          true,
			DLQPath:             dlqPath,
			DLQOnPrimaryFail:    true,
			ValidateJSONObjects: true,
			OnDLQWrite:          func(n int64) { okCount += n },
			OnDLQWriteFail:      func(n int64) { failCount += n },
		}, &alwaysFailSink{err: errors.New("primary failed")}, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		w := &syncTrackingAppendWriter{}
		p.dlqMu.Lock()
		_ = p.dlqFile.Close()
		p.dlqFile = w
		p.dlqMu.Unlock()

		res := p.Process(context.Background(), []byte(`{"event":"sync-ok"}`))
		if res.Err == nil {
			t.Fatal("expected processing error")
		}
		if !res.DLQWritten {
			t.Fatal("expected Result.DLQWritten=true after write and sync succeed")
		}
		if w.writes != 1 || w.syncs != 1 {
			t.Fatalf("writes=%d syncs=%d, want 1 and 1", w.writes, w.syncs)
		}
		if okCount != 1 || failCount != 0 {
			t.Fatalf("callbacks ok=%d fail=%d, want 1 and 0", okCount, failCount)
		}
	})

	t.Run("sync fails reports not written and releases dedupe", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		var okCount, failCount int64
		sink := &fakeSink{errs: []error{errors.New("primary failed"), nil}}
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DLQEnabled:          true,
			DLQPath:             dlqPath,
			DLQOnPrimaryFail:    true,
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			ValidateJSONObjects: true,
			OnDLQWrite:          func(n int64) { okCount += n },
			OnDLQWriteFail:      func(n int64) { failCount += n },
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		w := &syncTrackingAppendWriter{syncErr: errors.New("fsync I/O error")}
		p.dlqMu.Lock()
		_ = p.dlqFile.Close()
		p.dlqFile = w
		p.dlqMu.Unlock()

		raw := []byte(`{"event_id":"sync-fail-1","event":"retry-me"}`)
		res := p.Process(context.Background(), raw)
		if res.Err == nil {
			t.Fatal("expected processing error")
		}
		if res.DLQWritten {
			t.Fatal("expected Result.DLQWritten=false when DLQ fsync fails")
		}
		if w.writes != 1 || w.syncs != 1 {
			t.Fatalf("writes=%d syncs=%d, want 1 and 1", w.writes, w.syncs)
		}
		if okCount != 0 || failCount != 1 {
			t.Fatalf("callbacks ok=%d fail=%d, want 0 and 1", okCount, failCount)
		}

		// Because DLQ sync failed, dedupe must have been released so a retry
		// delivers once the sink recovers.
		retryRes := p.Process(context.Background(), raw)
		if retryRes.Err != nil || !retryRes.Accepted || retryRes.Deduped {
			t.Fatalf("expected retry to deliver after failed DLQ sync, got %+v", retryRes)
		}
	})
}

type hookSink struct {
	onWrite func(ctx context.Context, raw []byte) error
}

func (s *hookSink) Name() string { return "hook" }
func (s *hookSink) WriteEvent(ctx context.Context, raw []byte, _ *collectorevent.Event) error {
	return s.onWrite(ctx, raw)
}
func (s *hookSink) Flush(context.Context) error { return nil }
func (s *hookSink) Close(context.Context) error { return nil }

func TestProcessBatchRedisRetryCleanupHasBoundedBatchBudget(t *testing.T) {
	t.Run("mixed batch commits successes and releases failures in one pipeline", func(t *testing.T) {
		mr := miniredis.RunT(t)
		sink := &fakeSink{errs: []error{nil, errors.New("sink rejected item 2"), nil}}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "batch:",
			ValidateJSONObjects: true,
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raws := [][]byte{
			[]byte(`{"event_id":"b-1","event":"ok"}`),
			[]byte(`{"event_id":"b-2","event":"fail"}`),
			[]byte(`{"event_id":"b-3","event":"ok"}`),
		}
		results := p.ProcessBatch(context.Background(), raws)
		if results[0].Err != nil || !results[0].Accepted {
			t.Fatalf("expected item 0 accepted, got %+v", results[0])
		}
		if results[1].Err == nil || results[1].Accepted {
			t.Fatalf("expected item 1 failed, got %+v", results[1])
		}
		if results[2].Err != nil || !results[2].Accepted {
			t.Fatalf("expected item 2 accepted, got %+v", results[2])
		}

		for _, id := range []string{"b-1", "b-3"} {
			if val, err := mr.Get("batch:" + id); err != nil || val != redisDedupeCommittedValue {
				t.Fatalf("expected %s committed, got val=%q err=%v", id, val, err)
			}
			if mr.Exists("batch:" + id + redisDedupePendingSuffix) {
				t.Fatalf("expected pending key for %s deleted after commit", id)
			}
		}
		if mr.Exists("batch:b-2") || mr.Exists("batch:b-2"+redisDedupePendingSuffix) {
			t.Fatal("expected failed item b-2 to have neither committed nor pending key")
		}
	})

	t.Run("stalled redis during batch failure cleanup obeys single batch timeout budget", func(t *testing.T) {
		mr := miniredis.RunT(t)

		// Blackhole TCP server: accepts connections and never responds.
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen blackhole: %v", err)
		}
		stopBlackhole := make(chan struct{})
		defer func() {
			close(stopBlackhole)
			_ = ln.Close()
		}()
		go func() {
			for {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					defer func() { _ = c.Close() }()
					<-stopBlackhole
				}(conn)
			}
		}()

		const batchSize = 20
		const budget = 100 * time.Millisecond

		blackholeClient := redis.NewClient(&redis.Options{
			Addr:                  ln.Addr().String(),
			MaxRetries:            0,
			DialTimeout:           budget,
			ReadTimeout:           budget * 10,
			WriteTimeout:          budget * 10,
			ContextTimeoutEnabled: true,
		})
		defer func() { _ = blackholeClient.Close() }()

		var proc *Processor
		var swapOnce sync.Once
		sink := &hookSink{
			onWrite: func(context.Context, []byte) error {
				// After all batch items have reserved their dedupe keys in
				// miniredis, swap the Redis client to the blackhole before
				// delivery fails and batch retry cleanup runs.
				swapOnce.Do(func() {
					proc.redisClient = blackholeClient
				})
				return errors.New("sink outage")
			},
		}

		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "budget:",
			ValidateJSONObjects: true,
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		origClient := p.redisClient
		defer func() {
			p.redisClient = origClient
			_ = p.Close()
		}()
		p.dedupeTimeout = budget
		proc = p

		raws := make([][]byte, batchSize)
		for i := 0; i < batchSize; i++ {
			raws[i] = []byte(fmt.Sprintf(`{"event_id":"budget-%d","event":"x"}`, i))
		}

		start := time.Now()
		results := p.ProcessBatch(context.Background(), raws)
		elapsed := time.Since(start)

		for i, res := range results {
			if res.Err == nil || res.Accepted {
				t.Fatalf("results[%d] = %+v, want failure", i, res)
			}
		}
		// Unbounded per-item cleanup would take >= batchSize * budget (2s).
		// Bounded batch cleanup must complete well under 1s.
		maxAllowed := budget * 6
		if elapsed >= maxAllowed {
			t.Fatalf("batch retry cleanup took %v for %d items (budget=%v, maxAllowed=%v); expected single bounded batch budget", elapsed, batchSize, budget, maxAllowed)
		}
	})
}

func TestRedisDedupeMixedVersionWorkersAgreeOnPendingVsConfirmed(t *testing.T) {
	mr := miniredis.RunT(t)
	legacyClient := redis.NewClient(&redis.Options{
		Addr:                  mr.Addr(),
		ContextTimeoutEnabled: true,
	})
	defer func() { _ = legacyClient.Close() }()

	// Simulate legacy main-branch worker dedupe check: SETNX <prefix><key> "1".
	legacyWorkerSeenBefore := func(eventID string) bool {
		ok, err := legacyClient.SetNX(context.Background(), "mix:"+eventID, "1", time.Minute).Result()
		if err != nil {
			t.Fatalf("legacy SetNX(%s): %v", eventID, err)
		}
		return !ok
	}

	t.Run("legacy worker confirmed marker (1) is treated as confirmed by new worker", func(t *testing.T) {
		if legacyWorkerSeenBefore("evt-legacy-confirmed") {
			t.Fatal("expected legacy worker to acquire fresh key")
		}
		sink := &fakeSink{}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "mix:",
			ValidateJSONObjects: true,
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		res := p.Process(context.Background(), []byte(`{"event_id":"evt-legacy-confirmed","event":"a"}`))
		if res.Err != nil || !res.Accepted || !res.Deduped {
			t.Fatalf("expected new worker to treat legacy '1' marker as confirmed dedupe, got %+v", res)
		}
		if sink.writes != 0 {
			t.Fatalf("sink writes = %d, want 0", sink.writes)
		}
	})

	t.Run("new worker committed marker is treated as confirmed by legacy worker", func(t *testing.T) {
		sink := &fakeSink{}
		p, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "mix:",
			ValidateJSONObjects: true,
		}, sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		res := p.Process(context.Background(), []byte(`{"event_id":"evt-new-confirmed","event":"a"}`))
		if res.Err != nil || !res.Accepted || res.Deduped {
			t.Fatalf("expected new worker delivery to succeed, got %+v", res)
		}
		if mr.Exists("mix:evt-new-confirmed" + redisDedupePendingSuffix) {
			t.Fatal("expected pending key deleted after commit")
		}
		if !legacyWorkerSeenBefore("evt-new-confirmed") {
			t.Fatal("expected legacy worker to recognize new worker's committed key as confirmed")
		}
	})

	t.Run("new worker pending marker is in-flight to new workers and not mistaken as confirmed by legacy worker", func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		failingBlockingSink := &hookSink{
			onWrite: func(context.Context, []byte) error {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
				return errors.New("new worker sink failed")
			},
		}
		p1, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "mix:",
			ValidateJSONObjects: true,
		}, failingBlockingSink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor 1: %v", err)
		}
		defer func() { _ = p1.Close() }()

		p2Sink := &fakeSink{}
		p2, err := New(Config{
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "mix:",
			ValidateJSONObjects: true,
		}, p2Sink, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor 2: %v", err)
		}
		defer func() { _ = p2.Close() }()

		raw := []byte(`{"event_id":"evt-pending-mixed","event":"a"}`)
		p1Done := make(chan Result, 1)
		go func() {
			p1Done <- p1.Process(context.Background(), raw)
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("p1 did not reach sink")
		}

		// While p1 is in-flight, another new worker must see ErrDedupeInFlight.
		p2Res := p2.Process(context.Background(), raw)
		if !errors.Is(p2Res.Err, ErrDedupeInFlight) || p2Res.Accepted || p2Res.Deduped {
			t.Fatalf("expected p2 to see ErrDedupeInFlight while p1 is pending, got %+v", p2Res)
		}
		if p2Sink.writes != 0 {
			t.Fatalf("p2 sink writes = %d, want 0", p2Sink.writes)
		}

		// Meanwhile, an older legacy worker does NOT falsely mistake p1's
		// pending reservation for confirmed delivery; it delivers and confirms.
		if legacyWorkerSeenBefore("evt-pending-mixed") {
			t.Fatal("legacy worker must not mistake new worker's pending reservation for confirmed delivery")
		}

		// Now p1 fails and releases its pending reservation. That release must
		// NOT delete the legacy worker's confirmed key.
		close(release)
		p1Res := <-p1Done
		if p1Res.Err == nil || p1Res.Accepted {
			t.Fatalf("expected p1 delivery failure, got %+v", p1Res)
		}
		if mr.Exists("mix:evt-pending-mixed" + redisDedupePendingSuffix) {
			t.Fatal("expected p1 pending key to be released after failure")
		}
		if val, err := mr.Get("mix:evt-pending-mixed"); err != nil || val != "1" {
			t.Fatalf("expected legacy confirmed key '1' to survive p1 release, got val=%q err=%v", val, err)
		}

		// Subsequent retry by new worker p2 sees the legacy worker's confirmed
		// marker and dedupes cleanly without redelivering.
		p2After := p2.Process(context.Background(), raw)
		if p2After.Err != nil || !p2After.Accepted || !p2After.Deduped {
			t.Fatalf("expected p2 to see confirmed dedupe after legacy worker confirmed, got %+v", p2After)
		}
		if p2Sink.writes != 0 {
			t.Fatalf("p2 sink writes after legacy confirm = %d, want 0", p2Sink.writes)
		}
	})
}
