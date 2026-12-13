package processing

import (
	"context"
	"encoding/json"
	"errors"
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

func TestProcessorDeliveryFailureDoesNotMarkDedupeKeyAndRetrySucceeds(t *testing.T) {
	t.Run("memory backend", func(t *testing.T) {
		primary := &fakeSink{errs: []error{errors.New("transient sink error")}}
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-retry-mem","event":"checkout"}`)
		first := p.Process(context.Background(), raw)
		if first.Err == nil || first.Accepted {
			t.Fatalf("expected first attempt to fail, got %+v", first)
		}

		retry := p.Process(context.Background(), raw)
		if retry.Err != nil || !retry.Accepted || retry.Deduped {
			t.Fatalf("expected retry after failure to succeed without dedupe, got %+v", retry)
		}

		dup := p.Process(context.Background(), raw)
		if dup.Err != nil || !dup.Accepted || !dup.Deduped {
			t.Fatalf("expected third attempt after success to dedupe, got %+v", dup)
		}
		if got := primary.Writes(); got != 2 {
			t.Fatalf("sink writes = %d, want 2 (1 failed + 1 succeeded)", got)
		}
	})

	t.Run("redis backend", func(t *testing.T) {
		mr := miniredis.RunT(t)
		primary := &fakeSink{errs: []error{errors.New("transient sink error")}}
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DedupeBackend:       "redis",
			DedupeRedisAddr:     mr.Addr(),
			DedupeRedisPrefix:   "proc:dedupe:",
			ValidateJSONObjects: true,
		}, primary, nil, nil, nil)
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raw := []byte(`{"event_id":"evt-retry-redis","event":"checkout"}`)
		first := p.Process(context.Background(), raw)
		if first.Err == nil || first.Accepted {
			t.Fatalf("expected first attempt to fail, got %+v", first)
		}
		if mr.Exists("proc:dedupe:evt-retry-redis") {
			t.Fatal("dedupe key was written to Redis despite delivery failure")
		}

		retry := p.Process(context.Background(), raw)
		if retry.Err != nil || !retry.Accepted || retry.Deduped {
			t.Fatalf("expected retry after failure to succeed without dedupe, got %+v", retry)
		}
		if !mr.Exists("proc:dedupe:evt-retry-redis") {
			t.Fatal("dedupe key was not written to Redis after successful delivery")
		}

		dup := p.Process(context.Background(), raw)
		if dup.Err != nil || !dup.Accepted || !dup.Deduped {
			t.Fatalf("expected third attempt to dedupe, got %+v", dup)
		}
	})
}

func TestProcessorDedupeScopesByTenantCollectorAndEnvironment(t *testing.T) {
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

	events := [][]byte{
		[]byte(`{"event_id":"shared-1","tenant_id":"tenant-a","collector":"orders","environment":"prod"}`),
		[]byte(`{"event_id":"shared-1","tenant_id":"tenant-b","collector":"orders","environment":"prod"}`),
		[]byte(`{"event_id":"shared-1","tenant_id":"tenant-a","collector":"billing","environment":"prod"}`),
		[]byte(`{"event_id":"shared-1","tenant_id":"tenant-a","collector":"orders","environment":"staging"}`),
	}
	for i, raw := range events {
		res := p.Process(context.Background(), raw)
		if res.Err != nil || !res.Accepted || res.Deduped {
			t.Fatalf("event %d should be accepted as unique, got %+v", i, res)
		}
	}
	if got := primary.Writes(); got != len(events) {
		t.Fatalf("writes = %d, want %d", got, len(events))
	}

	dup := p.Process(context.Background(), events[0])
	if !dup.Accepted || !dup.Deduped {
		t.Fatalf("expected identical scoped event to dedupe, got %+v", dup)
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

func TestExtractScopedDedupeKey(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		keyPath string
		wantKey string
		wantOK  bool
	}{
		{
			name:    "event_id without scope attributes",
			raw:     `{"event_id":"evt-1","service":"api"}`,
			keyPath: "event_id",
			wantKey: "evt-1",
			wantOK:  true,
		},
		{
			name:    "event_id with tenant_id collector and environment",
			raw:     `{"event_id":"evt-1","tenant_id":"t1","collector":"c1","environment":"prod"}`,
			keyPath: "event_id",
			wantKey: "scope:t=2:t1,c=2:c1,e=4:prod,v=evt-1",
			wantOK:  true,
		},
		{
			name:    "event_id with nested tenant.id",
			raw:     `{"event_id":"evt-1","tenant":{"id":"nested-t"}}`,
			keyPath: "event_id",
			wantKey: "scope:t=8:nested-t,c=0:,e=0:,v=evt-1",
			wantOK:  true,
		},
		{
			name:    "event_id ignores non-string scope attributes",
			raw:     `{"event_id":"evt-1","tenant":123,"collector":["a"],"environment":true}`,
			keyPath: "event_id",
			wantKey: "evt-1",
			wantOK:  true,
		},
		{
			name:    "custom nested keyPath with scope attributes",
			raw:     `{"meta":{"id":"req-9"},"tenant":{"id":"t2"},"environment":"staging"}`,
			keyPath: "meta.id",
			wantKey: "scope:t=2:t2,c=0:,e=7:staging,v=req-9",
			wantOK:  true,
		},
		{
			name:    "missing key returns false",
			raw:     `{"service":"api"}`,
			keyPath: "event_id",
			wantKey: "",
			wantOK:  false,
		},
		{
			name:    "invalid json returns false",
			raw:     `{not-json`,
			keyPath: "event_id",
			wantKey: "",
			wantOK:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotKey, gotOK := ExtractScopedDedupeKey([]byte(tc.raw), tc.keyPath)
			if gotOK != tc.wantOK || gotKey != tc.wantKey {
				t.Fatalf("ExtractScopedDedupeKey(%s, %q) = (%q, %v), want (%q, %v)",
					tc.raw, tc.keyPath, gotKey, gotOK, tc.wantKey, tc.wantOK)
			}
		})
	}
}
