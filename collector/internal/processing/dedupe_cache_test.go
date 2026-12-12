package processing

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestDedupeCacheSemantics(t *testing.T) {
	cache := NewDedupeCache(10)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := 10 * time.Second

	// Empty and whitespace-only keys bypass cache without mutating state.
	for _, blank := range []string{"", " ", "\t\n  "} {
		if cache.SeenOrAddAt(blank, window, base) {
			t.Fatalf("expected blank key %q to return false", blank)
		}
	}
	if got := cache.Len(); got != 0 {
		t.Fatalf("expected cache length 0 after blank keys, got %d", got)
	}

	// First insert is not a duplicate.
	if cache.SeenOrAddAt("k1", window, base) {
		t.Fatal("expected first insert of k1 to return false")
	}

	// Duplicate within window returns true and does NOT slide the window.
	if !cache.SeenOrAddAt("k1", window, base.Add(6*time.Second)) {
		t.Fatal("expected k1 at t+6s to be duplicate")
	}
	// Exact boundary (now.Sub(ts) == window) is still a duplicate.
	if !cache.SeenOrAddAt("k1", window, base.Add(10*time.Second)) {
		t.Fatal("expected k1 at t+10s (exact window boundary) to be duplicate")
	}

	// Because the window did NOT slide at t+6s or t+10s, t+10s+1ns is expired.
	if cache.SeenOrAddAt("k1", window, base.Add(10*time.Second+time.Nanosecond)) {
		t.Fatal("expected k1 at t+10s+1ns to expire (fixed non-sliding window)")
	}

	// Re-insertion at t+10s+1ns refreshed timestamp, so t+15s is a duplicate.
	if !cache.SeenOrAddAt("k1", window, base.Add(15*time.Second)) {
		t.Fatal("expected refreshed k1 at t+15s to be duplicate")
	}
}

func TestDedupeCacheStrictFIFOEviction(t *testing.T) {
	cache := NewDedupeCache(3)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := time.Hour

	// Insert k1, k2, k3 -> order: [k1 (head), k2, k3 (tail)].
	for i, k := range []string{"k1", "k2", "k3"} {
		if cache.SeenOrAddAt(k, window, base.Add(time.Duration(i)*time.Second)) {
			t.Fatalf("expected initial insert of %s to return false", k)
		}
	}
	if cache.Len() != 3 {
		t.Fatalf("expected length 3, got %d", cache.Len())
	}

	// Checking duplicate k1 must NOT move k1 to tail (fixed FIFO order).
	if !cache.SeenOrAddAt("k1", window, base.Add(10*time.Second)) {
		t.Fatal("expected k1 to be duplicate")
	}

	// Inserting k4 at capacity evicts the oldest entry (k1), leaving [k2, k3, k4].
	if cache.SeenOrAddAt("k4", window, base.Add(11*time.Second)) {
		t.Fatal("expected initial insert of k4 to return false")
	}
	if cache.Len() != 3 {
		t.Fatalf("expected length 3 after eviction, got %d", cache.Len())
	}

	// k2, k3, k4 must still be duplicates.
	for _, k := range []string{"k2", "k3", "k4"} {
		if !cache.SeenOrAddAt(k, window, base.Add(12*time.Second)) {
			t.Fatalf("expected %s to remain in cache", k)
		}
	}

	// k1 was evicted, so inserting k1 again returns false and evicts k2.
	if cache.SeenOrAddAt("k1", window, base.Add(13*time.Second)) {
		t.Fatal("expected evicted k1 to return false")
	}
	// k2 should now be evicted.
	if cache.SeenOrAddAt("k2", window, base.Add(14*time.Second)) {
		t.Fatal("expected evicted k2 to return false")
	}
}

func TestDedupeCacheExpiredRefreshMovesToTail(t *testing.T) {
	cache := NewDedupeCache(3)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := 10 * time.Second

	// Insert k1 at t=0, k2 at t=5, k3 at t=6.
	_ = cache.SeenOrAddAt("k1", window, base)
	_ = cache.SeenOrAddAt("k2", window, base.Add(5*time.Second))
	_ = cache.SeenOrAddAt("k3", window, base.Add(6*time.Second))

	// At t=11s: k1 is expired (11s > 10s), k2 (6s) and k3 (5s) are still live.
	// Re-inserting k1 expires it and moves it to the tail -> [k2, k3, k1].
	if cache.SeenOrAddAt("k1", window, base.Add(11*time.Second)) {
		t.Fatal("expected expired k1 to return false")
	}
	if cache.Len() != 3 {
		t.Fatalf("expected length 3, got %d", cache.Len())
	}

	// At t=12s: inserting k4 at capacity evicts head (k2), keeping k3 and k1.
	if cache.SeenOrAddAt("k4", window, base.Add(12*time.Second)) {
		t.Fatal("expected k4 to return false")
	}
	if !cache.SeenOrAddAt("k1", window, base.Add(13*time.Second)) {
		t.Fatal("expected refreshed k1 to remain in cache after k4 insert")
	}
	if !cache.SeenOrAddAt("k3", window, base.Add(13*time.Second)) {
		t.Fatal("expected k3 to remain in cache after k4 insert")
	}
}

func TestDedupeCacheLazyPruneBudget(t *testing.T) {
	cache := NewDedupeCache(500)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := 10 * time.Second

	// Insert 200 keys at t=0.
	for i := 0; i < 200; i++ {
		_ = cache.SeenOrAddAt("k-"+strconv.Itoa(i), window, base)
	}
	if cache.Len() != 200 {
		t.Fatalf("expected 200 entries, got %d", cache.Len())
	}

	// After window expires, one call prunes at most defaultExpiredPruneBudget (64)
	// expired head entries plus inserts 1 new key -> 200 - 64 + 1 = 137.
	if cache.SeenOrAddAt("fresh-1", window, base.Add(20*time.Second)) {
		t.Fatal("expected fresh-1 to return false")
	}
	want := 200 - defaultExpiredPruneBudget + 1
	if got := cache.Len(); got != want {
		t.Fatalf("expected %d entries after bounded lazy prune, got %d", want, got)
	}

	// Looking up an expired key beyond the first 64 still evaluates expiry accurately.
	if cache.SeenOrAddAt("k-199", window, base.Add(20*time.Second)) {
		t.Fatal("expected expired k-199 to return false even when not yet head-pruned")
	}
}

func TestProcessorIsDuplicateAndBoundedMemory(t *testing.T) {
	p, err := New(Config{
		DedupeEnabled: true,
		DedupeKey:     "event_id",
		DedupeWindow:  time.Hour,
	}, &fakeSink{}, nil, nil, nil)
	if err != nil {
		t.Fatalf("New processor: %v", err)
	}

	ctx := context.Background()

	// Empty / whitespace keys bypass dedupe.
	for _, blank := range []string{"", "   ", "\t"} {
		dup, err := p.isDuplicate(ctx, blank)
		if err != nil || dup {
			t.Fatalf("expected (false, nil) for blank key %q, got (%v, %v)", blank, dup, err)
		}
		if err := p.recordDuplicate(ctx, blank); err != nil {
			t.Fatalf("recordDuplicate(%q): %v", blank, err)
		}
	}

	// Insert maxDedupeEntries + 250 unique keys and confirm strict FIFO eviction
	// and bounded memory at maxDedupeEntries (100,000).
	const overflow = 250
	total := maxDedupeEntries + overflow
	for i := 0; i < total; i++ {
		key := "evt-" + strconv.Itoa(i)
		dup, err := p.isDuplicate(ctx, key)
		if err != nil {
			t.Fatalf("isDuplicate(%d): %v", i, err)
		}
		if dup {
			t.Fatalf("expected unique key %d to return false", i)
		}
		if err := p.recordDuplicate(ctx, key); err != nil {
			t.Fatalf("recordDuplicate(%d): %v", i, err)
		}
	}

	if got := p.memoryDedupeCache().Len(); got != maxDedupeEntries {
		t.Fatalf("expected cache len capped at %d, got %d", maxDedupeEntries, got)
	}

	// The oldest overflow keys [0..overflow-1] were evicted in FIFO order.
	// Key `overflow` is the oldest surviving key and must still be a duplicate.
	dup, err := p.isDuplicate(ctx, "evt-"+strconv.Itoa(overflow))
	if err != nil || !dup {
		t.Fatalf("expected surviving key evt-%d to be duplicate, got (%v, %v)", overflow, dup, err)
	}

	// The newest key must still be a duplicate.
	dup, err = p.isDuplicate(ctx, "evt-"+strconv.Itoa(total-1))
	if err != nil || !dup {
		t.Fatalf("expected newest key evt-%d to be duplicate, got (%v, %v)", total-1, dup, err)
	}

	// Key 0 was evicted first, so re-checking it returns false and recording it evicts head.
	dup, err = p.isDuplicate(ctx, "evt-0")
	if err != nil || dup {
		t.Fatalf("expected evicted key evt-0 to return false, got (%v, %v)", dup, err)
	}
	if err := p.recordDuplicate(ctx, "evt-0"); err != nil {
		t.Fatalf("recordDuplicate(evt-0): %v", err)
	}
	if got := p.memoryDedupeCache().Len(); got != maxDedupeEntries {
		t.Fatalf("expected cache len to remain capped at %d, got %d", maxDedupeEntries, got)
	}
}

func TestProcessorIsDuplicateConcurrent(t *testing.T) {
	// Zero-value Processor literal with nil dedupeCache exercises lazy init under -race.
	p := &Processor{
		cfg: Config{
			DedupeEnabled: true,
			DedupeWindow:  time.Minute,
		},
	}

	ctx := context.Background()
	const workers = 16
	const perWorker = 500

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("w%d-k%d", id, i%100)
				if _, err := p.isDuplicate(ctx, key); err != nil {
					t.Errorf("isDuplicate(%s): %v", key, err)
				}
				if err := p.recordDuplicate(ctx, key); err != nil {
					t.Errorf("recordDuplicate(%s): %v", key, err)
				}
			}
		}(w)
	}
	wg.Wait()

	if got := p.memoryDedupeCache().Len(); got != workers*100 {
		t.Fatalf("expected %d unique keys, got %d", workers*100, got)
	}
}

func BenchmarkProcessorIsDuplicate(b *testing.B) {
	sizes := []int{1000, 10000, 50000, 99999, 100000}
	for _, m := range sizes {
		b.Run(fmt.Sprintf("M=%d", m), func(b *testing.B) {
			p, err := New(Config{
				DedupeEnabled: true,
				DedupeKey:     "event_id",
				DedupeWindow:  24 * time.Hour,
			}, &fakeSink{}, nil, nil, nil)
			if err != nil {
				b.Fatalf("New processor: %v", err)
			}
			ctx := context.Background()
			for i := 0; i < m; i++ {
				_ = p.recordDuplicate(ctx, "seed-"+strconv.Itoa(i))
			}

			// Pre-build probe keys to avoid formatting overhead in the timed loop.
			const probeCount = 1 << 16
			probes := make([]string, probeCount)
			for i := 0; i < probeCount; i++ {
				probes[i] = "probe-" + strconv.Itoa(i)
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = p.isDuplicate(ctx, probes[i&(probeCount-1)])
			}
		})
	}
}
