package processing

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/redis/go-redis/v9"
)

func TestEffectiveDedupeLeaseTTL(t *testing.T) {
	if got := EffectiveDedupeLeaseTTL(time.Hour, 0); got != DefaultDedupeLeaseTTL {
		t.Fatalf("expected default lease %v, got %v", DefaultDedupeLeaseTTL, got)
	}
	if got := EffectiveDedupeLeaseTTL(10*time.Second, 30*time.Second); got != 5*time.Second {
		t.Fatalf("expected lease shorter than window (5s), got %v", got)
	}
	if got := EffectiveDedupeLeaseTTL(time.Hour, 5*time.Second); got != 5*time.Second {
		t.Fatalf("expected explicit lease 5s, got %v", got)
	}
	if got := EffectiveDedupeLeaseTTL(10*time.Second, 10*time.Second); got != 5*time.Second {
		t.Fatalf("expected equal lease clamped below window (5s), got %v", got)
	}
}

func TestDedupeCacheReserveCommitReleaseLifecycle(t *testing.T) {
	cache := NewDedupeCache(10)
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	window := time.Minute
	lease := 10 * time.Second

	// Blank keys bypass state.
	if got := cache.ReserveAt("  ", "tok-blank", window, lease, base); got != DedupeReserved {
		t.Fatalf("expected blank key to return DedupeReserved, got %v", got)
	}
	if cache.Len() != 0 {
		t.Fatalf("expected len 0 after blank key, got %d", cache.Len())
	}

	// First reserve acquires lease.
	if got := cache.ReserveAt("evt-1", "tok-1", window, lease, base); got != DedupeReserved {
		t.Fatalf("expected DedupeReserved, got %v", got)
	}

	// Concurrent reserve during active lease returns DedupeInFlight.
	if got := cache.ReserveAt("evt-1", "tok-2", window, lease, base.Add(5*time.Second)); got != DedupeInFlight {
		t.Fatalf("expected DedupeInFlight, got %v", got)
	}

	// Wrong token cannot release or commit.
	if cache.ReleaseKey("evt-1", "tok-wrong") {
		t.Fatal("expected ReleaseKey with wrong token to return false")
	}
	if cache.CommitAt("evt-1", "tok-wrong", window, base.Add(6*time.Second)) {
		t.Fatal("expected CommitAt with wrong token to return false")
	}

	// Matching token releases reservation in O(1).
	if !cache.ReleaseKey("evt-1", "tok-1") {
		t.Fatal("expected ReleaseKey with matching token to return true")
	}
	if cache.Len() != 0 {
		t.Fatalf("expected len 0 after release, got %d", cache.Len())
	}

	// Retry acquires a new reservation, then commits.
	if got := cache.ReserveAt("evt-1", "tok-2", window, lease, base.Add(7*time.Second)); got != DedupeReserved {
		t.Fatalf("expected DedupeReserved after release, got %v", got)
	}
	if !cache.CommitAt("evt-1", "tok-2", window, base.Add(8*time.Second)) {
		t.Fatal("expected CommitAt with matching token to return true")
	}

	// Committed key returns DedupeDuplicate within window and cannot be released.
	if got := cache.ReserveAt("evt-1", "tok-3", window, lease, base.Add(30*time.Second)); got != DedupeDuplicate {
		t.Fatalf("expected DedupeDuplicate within window, got %v", got)
	}
	if cache.ReleaseKey("evt-1", "tok-2") {
		t.Fatal("expected ReleaseKey on committed entry to return false")
	}

	// After window expires (fixed from commit time base+8s), key can be reserved again.
	if got := cache.ReserveAt("evt-1", "tok-4", window, lease, base.Add(8*time.Second+window+time.Nanosecond)); got != DedupeReserved {
		t.Fatalf("expected DedupeReserved after window expiry, got %v", got)
	}
}

func TestDedupeCacheLeaseExpiryAndStaleTokenProtection(t *testing.T) {
	cache := NewDedupeCache(10)
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	window := time.Minute
	lease := 5 * time.Second

	if got := cache.ReserveAt("evt-crash", "tok-1", window, lease, base); got != DedupeReserved {
		t.Fatalf("expected DedupeReserved, got %v", got)
	}
	// Just before lease expiry: still in flight.
	if got := cache.ReserveAt("evt-crash", "tok-2", window, lease, base.Add(lease-time.Millisecond)); got != DedupeInFlight {
		t.Fatalf("expected DedupeInFlight before lease expiry, got %v", got)
	}
	// At lease expiry: new attempt takes over.
	if got := cache.ReserveAt("evt-crash", "tok-2", window, lease, base.Add(lease)); got != DedupeReserved {
		t.Fatalf("expected DedupeReserved at lease expiry, got %v", got)
	}

	// Stale attempt 1 cannot release or commit attempt 2's reservation.
	if cache.ReleaseKey("evt-crash", "tok-1") {
		t.Fatal("stale token must not release newer reservation")
	}
	if cache.CommitAt("evt-crash", "tok-1", window, base.Add(lease+time.Second)) {
		t.Fatal("stale token must not commit newer reservation")
	}

	// Attempt 2 still owns and commits the reservation.
	if !cache.CommitAt("evt-crash", "tok-2", window, base.Add(lease+2*time.Second)) {
		t.Fatal("expected attempt 2 to commit")
	}
	if got := cache.ReserveAt("evt-crash", "tok-3", window, lease, base.Add(lease+3*time.Second)); got != DedupeDuplicate {
		t.Fatalf("expected DedupeDuplicate after attempt 2 commit, got %v", got)
	}
}

func TestRedisDedupeStoreReserveCommitReleaseAndLeaseExpiry(t *testing.T) {
	mr := miniredis.RunT(t)
	store, err := NewRedisDedupeStore(RedisDedupeOptions{
		Addr:   mr.Addr(),
		Prefix: "loza:dedupe:",
	})
	if err != nil {
		t.Fatalf("NewRedisDedupeStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	if !store.Client().Options().ContextTimeoutEnabled {
		t.Fatal("expected ContextTimeoutEnabled=true on RedisDedupeStore client")
	}

	ctx := context.Background()
	window := time.Minute
	lease := 2 * time.Second

	// Reserve -> sets hashed key with inflight value and short lease TTL.
	status, err := store.Reserve(ctx, "evt-redis-1", "tok-1", window, lease)
	if err != nil || status != DedupeReserved {
		t.Fatalf("Reserve(1) = (%v, %v), want (DedupeReserved, nil)", status, err)
	}
	redisKey := RedisDedupeKey("loza:dedupe:", "evt-redis-1")
	val, err := mr.Get(redisKey)
	if err != nil || val != "inflight:tok-1" {
		t.Fatalf("expected redis value inflight:tok-1, got (%q, %v)", val, err)
	}
	if ttl := mr.TTL(redisKey); ttl <= 0 || ttl > lease {
		t.Fatalf("expected lease TTL in (0, %v], got %v", lease, ttl)
	}

	// Concurrent reserve returns DedupeInFlight.
	status, err = store.Reserve(ctx, "evt-redis-1", "tok-2", window, lease)
	if err != nil || status != DedupeInFlight {
		t.Fatalf("Reserve(concurrent) = (%v, %v), want (DedupeInFlight, nil)", status, err)
	}

	// Wrong token cannot release or commit.
	if err := store.Release(ctx, "evt-redis-1", "tok-wrong"); err != nil {
		t.Fatalf("Release(wrong): %v", err)
	}
	if !mr.Exists(redisKey) {
		t.Fatal("Release with wrong token must not delete key")
	}
	if err := store.Commit(ctx, "evt-redis-1", "tok-wrong", window); err != nil {
		t.Fatalf("Commit(wrong): %v", err)
	}
	if val, _ := mr.Get(redisKey); val != "inflight:tok-1" {
		t.Fatalf("Commit with wrong token modified value to %q", val)
	}

	// Matching token releases even if caller context was canceled.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Release(canceledCtx, "evt-redis-1", "tok-1"); err != nil {
		t.Fatalf("Release(matching): %v", err)
	}
	if mr.Exists(redisKey) {
		t.Fatal("expected key deleted after matching Release")
	}

	// Crash simulation: reserve, do not release, fast-forward past lease TTL.
	status, err = store.Reserve(ctx, "evt-redis-1", "tok-crash", window, lease)
	if err != nil || status != DedupeReserved {
		t.Fatalf("Reserve(crash) = (%v, %v), want (DedupeReserved, nil)", status, err)
	}
	mr.FastForward(lease + 500*time.Millisecond)

	// Retry after lease expiry succeeds and commits.
	status, err = store.Reserve(ctx, "evt-redis-1", "tok-retry", window, lease)
	if err != nil || status != DedupeReserved {
		t.Fatalf("Reserve(after lease expiry) = (%v, %v), want (DedupeReserved, nil)", status, err)
	}
	if err := store.Commit(ctx, "evt-redis-1", "tok-retry", window); err != nil {
		t.Fatalf("Commit(retry): %v", err)
	}
	if val, _ := mr.Get(redisKey); val != "committed" {
		t.Fatalf("expected committed value, got %q", val)
	}

	// Committed key returns DedupeDuplicate.
	status, err = store.Reserve(ctx, "evt-redis-1", "tok-dup", window, lease)
	if err != nil || status != DedupeDuplicate {
		t.Fatalf("Reserve(after commit) = (%v, %v), want (DedupeDuplicate, nil)", status, err)
	}

	// Legacy "1" value is treated as committed duplicate during rolling upgrades.
	legacyKey := RedisDedupeKey("loza:dedupe:", "evt-legacy")
	_ = mr.Set(legacyKey, "1")
	status, err = store.Reserve(ctx, "evt-legacy", "tok-legacy", window, lease)
	if err != nil || status != DedupeDuplicate {
		t.Fatalf("Reserve(legacy) = (%v, %v), want (DedupeDuplicate, nil)", status, err)
	}
}

func TestRedisDedupeStoreHungServerRespectsDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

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

	store := NewRedisDedupeStoreWithClient(client, "loza:")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = store.Reserve(ctx, "evt-hung", "tok-1", time.Minute, 5*time.Second)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected timeout error from hung Redis server")
	}
	if elapsed > time.Second {
		t.Fatalf("Reserve blocked for %v despite 150ms deadline", elapsed)
	}
}

type blockingControllableSink struct {
	mu          sync.Mutex
	failNext    bool
	block       chan struct{}
	entered     chan struct{}
	writes      atomic.Int64
	enteredOnce sync.Once
}

func (s *blockingControllableSink) Name() string { return "controllable" }

func (s *blockingControllableSink) WriteEvent(_ context.Context, _ []byte, _ *collectorevent.Event) error {
	if s.entered != nil {
		s.enteredOnce.Do(func() { close(s.entered) })
	}
	if s.block != nil {
		<-s.block
	}
	s.mu.Lock()
	shouldFail := s.failNext
	s.mu.Unlock()
	if shouldFail {
		return errors.New("sink temporarily down")
	}
	s.writes.Add(1)
	return nil
}

func (s *blockingControllableSink) Flush(context.Context) error { return nil }
func (s *blockingControllableSink) Close(context.Context) error { return nil }

type closeTrackingStore struct {
	DedupeStore
	closed atomic.Bool
}

func (s *closeTrackingStore) Close() error {
	s.closed.Store(true)
	return s.DedupeStore.Close()
}

func TestProcessorReserveCommitReleaseAndInFlight(t *testing.T) {
	backends := []struct {
		name  string
		setup func(t *testing.T) DedupeStore
	}{
		{
			name: "memory",
			setup: func(t *testing.T) DedupeStore {
				return NewDedupeCache(100)
			},
		},
		{
			name: "redis",
			setup: func(t *testing.T) DedupeStore {
				mr := miniredis.RunT(t)
				s, err := NewRedisDedupeStore(RedisDedupeOptions{
					Addr:   mr.Addr(),
					Prefix: "test:",
				})
				if err != nil {
					t.Fatalf("NewRedisDedupeStore: %v", err)
				}
				t.Cleanup(func() { _ = s.Close() })
				return s
			},
		},
	}

	for _, tc := range backends {
		t.Run(tc.name, func(t *testing.T) {
			rawStore := tc.setup(t)
			tracked := &closeTrackingStore{DedupeStore: rawStore}
			sink := &blockingControllableSink{failNext: true}

			p, err := New(Config{
				DedupeEnabled:  true,
				DedupeKey:      "event_id",
				DedupeWindow:   time.Minute,
				DedupeLeaseTTL: 5 * time.Second,
				DedupeStore:    tracked,
			}, sink, nil, nil, nil)
			if err != nil {
				t.Fatalf("New processor: %v", err)
			}

			payload := []byte(`{"event_id":"evt-proc-1","event":"test"}`)

			// 1. First attempt fails delivery -> reservation must be released.
			res := p.Process(context.Background(), payload)
			if res.Accepted || res.Deduped || res.Err == nil {
				t.Fatalf("expected failed delivery result, got %+v", res)
			}

			// 2. Sink recovers, but blocks so we can verify concurrent in-flight behavior.
			sink.mu.Lock()
			sink.failNext = false
			sink.mu.Unlock()
			sink.entered = make(chan struct{})
			sink.block = make(chan struct{})

			firstDone := make(chan Result, 1)
			go func() {
				firstDone <- p.Process(context.Background(), payload)
			}()
			<-sink.entered

			// Concurrent duplicate while first is in-flight must get ErrDedupeInFlight.
			concurrentRes := p.Process(context.Background(), payload)
			if !errors.Is(concurrentRes.Err, ErrDedupeInFlight) || concurrentRes.Accepted || concurrentRes.Deduped {
				t.Fatalf("expected ErrDedupeInFlight for concurrent request, got %+v", concurrentRes)
			}

			// Unblock first attempt -> commits key and succeeds.
			close(sink.block)
			firstRes := <-firstDone
			if !firstRes.Accepted || firstRes.Deduped || firstRes.Err != nil {
				t.Fatalf("expected retry to succeed and commit, got %+v", firstRes)
			}
			if sink.writes.Load() != 1 {
				t.Fatalf("expected 1 sink write, got %d", sink.writes.Load())
			}

			// 3. Subsequent retry after commit is deduplicated.
			dupRes := p.Process(context.Background(), payload)
			if !dupRes.Accepted || !dupRes.Deduped || dupRes.Err != nil {
				t.Fatalf("expected confirmed duplicate, got %+v", dupRes)
			}
			if sink.writes.Load() != 1 {
				t.Fatalf("expected sink writes to stay 1, got %d", sink.writes.Load())
			}

			// 4. WithSkipDedupe bypasses dedupe for already-spooled events.
			skipRes := p.Process(WithSkipDedupe(context.Background()), payload)
			if !skipRes.Accepted || skipRes.Deduped || skipRes.Err != nil {
				t.Fatalf("expected WithSkipDedupe to deliver event, got %+v", skipRes)
			}
			if sink.writes.Load() != 2 {
				t.Fatalf("expected 2 sink writes after WithSkipDedupe, got %d", sink.writes.Load())
			}

			// 5. Closing Processor must NOT close an injected shared DedupeStore.
			if err := p.Close(); err != nil {
				t.Fatalf("Processor.Close: %v", err)
			}
			if tracked.closed.Load() {
				t.Fatal("Processor.Close must not close externally owned DedupeStore")
			}
		})
	}
}

func TestMemoryDedupeCacheLocalFastPathAndSpill(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	cache := newMemoryDedupeCache(16, 1, func() time.Time { return now })
	window := time.Minute
	lease := 5 * time.Second

	// Single-slot reservation and wrong-token protection.
	if st := cache.reserveLocal("k1", 101, window, lease); st != DedupeReserved {
		t.Fatalf("reserveLocal k1: got %v, want DedupeReserved", st)
	}
	if st := cache.reserveLocal("k1", 102, window, lease); st != DedupeInFlight {
		t.Fatalf("concurrent reserveLocal k1: got %v, want DedupeInFlight", st)
	}
	if cache.commitLocal("k1", 999, window) {
		t.Fatal("commitLocal with wrong token must return false")
	}
	if cache.releaseLocal("k1", 999) {
		t.Fatal("releaseLocal with wrong token must return false")
	}

	// Second concurrent key on the same shard spills into inFlightSeq map.
	if st := cache.reserveLocal("k2", 201, window, lease); st != DedupeReserved {
		t.Fatalf("reserveLocal k2: got %v, want DedupeReserved", st)
	}
	if cache.commitLocal("k2", 999, window) {
		t.Fatal("commitLocal k2 with wrong token must return false")
	}
	if !cache.releaseLocal("k2", 201) {
		t.Fatal("releaseLocal k2 with matching token must return true")
	}
	if st := cache.reserveLocal("k2", 202, window, lease); st != DedupeReserved {
		t.Fatalf("re-reserveLocal k2 after release: got %v, want DedupeReserved", st)
	}
	if !cache.commitLocal("k2", 202, window) {
		t.Fatal("commitLocal k2 with matching token must return true")
	}
	if st := cache.reserveLocal("k2", 203, window, lease); st != DedupeDuplicate {
		t.Fatalf("reserveLocal k2 after commit: got %v, want DedupeDuplicate", st)
	}

	// Lease expiry on k1 allows string-token ReserveAt takeover and prevents stale local commit.
	now = now.Add(lease + time.Second)
	if st := cache.ReserveAt("k1", "str-tok-1", window, lease, now); st != DedupeReserved {
		t.Fatalf("ReserveAt k1 after lease expiry: got %v, want DedupeReserved", st)
	}
	if cache.commitLocal("k1", 101, window) {
		t.Fatal("stale local commitLocal after ReserveAt takeover must return false")
	}
	if !cache.CommitAt("k1", "str-tok-1", window, now) {
		t.Fatal("CommitAt k1 with matching string token must return true")
	}
	if st := cache.reserveLocal("k1", 103, window, lease); st != DedupeDuplicate {
		t.Fatalf("reserveLocal k1 after CommitAt: got %v, want DedupeDuplicate", st)
	}
}

func TestMemoryDedupeCacheLocalEntryHandles(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	cache := newMemoryDedupeCache(2, 1, func() time.Time { return now })
	window := time.Minute
	lease := 5 * time.Second

	// Reserve via direct entry handle, verify duplicate/in-flight and wrong-token checks.
	st, seq1, shard1, entry1 := cache.reserveLocalEntry("e1", window, lease)
	if st != DedupeReserved || seq1 == 0 || shard1 == nil || entry1 == nil {
		t.Fatalf("reserveLocalEntry e1: st=%v seq=%d shard=%v entry=%v", st, seq1, shard1, entry1)
	}
	if st2, _, _, _ := cache.reserveLocalEntry("e1", window, lease); st2 != DedupeInFlight {
		t.Fatalf("concurrent reserveLocalEntry e1: got %v, want DedupeInFlight", st2)
	}
	if cache.commitLocalEntry(shard1, entry1, "e1", seq1+99) {
		t.Fatal("commitLocalEntry with wrong token must return false")
	}
	if cache.releaseLocalEntry(shard1, entry1, "e1", seq1+99) {
		t.Fatal("releaseLocalEntry with wrong token must return false")
	}

	// Evict e1 while still in-flight by filling capacity (maxEntries=2) with e2 and e3.
	st, seq2, shard2, entry2 := cache.reserveLocalEntry("e2", window, lease)
	if st != DedupeReserved {
		t.Fatalf("reserveLocalEntry e2: got %v, want DedupeReserved", st)
	}
	st, seq3, shard3, entry3 := cache.reserveLocalEntry("e3", window, lease)
	if st != DedupeReserved {
		t.Fatalf("reserveLocalEntry e3: got %v, want DedupeReserved", st)
	}
	if cache.commitLocalEntry(shard1, entry1, "e1", seq1) {
		t.Fatal("commitLocalEntry on evicted entry must return false")
	}
	if cache.releaseLocalEntry(shard1, entry1, "e1", seq1) {
		t.Fatal("releaseLocalEntry on evicted entry must return false")
	}

	// Release e2 and commit e3 via direct handles.
	if !cache.releaseLocalEntry(shard2, entry2, "e2", seq2) {
		t.Fatal("releaseLocalEntry e2 with matching token must return true")
	}
	if !cache.commitLocalEntry(shard3, entry3, "e3", seq3) {
		t.Fatal("commitLocalEntry e3 with matching token must return true")
	}
	if st3, _, _, _ := cache.reserveLocalEntry("e3", window, lease); st3 != DedupeDuplicate {
		t.Fatalf("reserveLocalEntry e3 after commit: got %v, want DedupeDuplicate", st3)
	}

	// Lease expiry takeover via ReserveAt invalidates stale direct-handle commit.
	st, seq4, shard4, entry4 := cache.reserveLocalEntry("e4", window, lease)
	if st != DedupeReserved {
		t.Fatalf("reserveLocalEntry e4: got %v, want DedupeReserved", st)
	}
	now = now.Add(lease + time.Second)
	if st := cache.ReserveAt("e4", "str-tok-4", window, lease, now); st != DedupeReserved {
		t.Fatalf("ReserveAt e4 after lease expiry: got %v, want DedupeReserved", st)
	}
	if cache.commitLocalEntry(shard4, entry4, "e4", seq4) {
		t.Fatal("stale commitLocalEntry after ReserveAt takeover must return false")
	}
}
