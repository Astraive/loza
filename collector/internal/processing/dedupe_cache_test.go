package processing

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestMemoryDedupeCacheExactTTLExpiry(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	cache := newMemoryDedupeCache(100, 64, clock.Now)
	window := 10 * time.Second

	if cache.SeenBefore("evt-1", window) {
		t.Fatal("first call must return false")
	}

	// Exact boundary: now.Sub(seenAt) == window is still within TTL.
	clock.Advance(window)
	if !cache.SeenBefore("evt-1", window) {
		t.Fatal("call at exact TTL boundary must return true")
	}

	// One nanosecond past window: expired, returns false and re-inserts.
	clock.Advance(time.Nanosecond)
	if cache.SeenBefore("evt-1", window) {
		t.Fatal("call past TTL boundary must return false")
	}

	// Re-inserted key is now active again.
	if !cache.SeenBefore("evt-1", window) {
		t.Fatal("re-inserted key must return true within new window")
	}
}

func TestMemoryDedupeCacheDuplicateHitDoesNotExtendTTL(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	cache := newMemoryDedupeCache(100, 64, clock.Now)
	window := 10 * time.Second

	if cache.SeenBefore("evt-dup", window) {
		t.Fatal("first call must return false")
	}

	// Hit at t+6s must return true without extending seenAt.
	clock.Advance(6 * time.Second)
	if !cache.SeenBefore("evt-dup", window) {
		t.Fatal("duplicate hit within window must return true")
	}

	// At t+10s+1ns (only 4s+1ns after the duplicate hit), the original TTL expired.
	clock.Advance(4*time.Second + time.Nanosecond)
	if cache.SeenBefore("evt-dup", window) {
		t.Fatal("duplicate hit must not extend TTL")
	}
}

func TestMemoryDedupeCacheOldestFirstEvictionAtCapacity(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	// Use 1 shard for deterministic FIFO eviction order verification.
	cache := newMemoryDedupeCache(3, 1, clock.Now)
	window := time.Hour

	for _, k := range []string{"k1", "k2", "k3"} {
		if cache.SeenBefore(k, window) {
			t.Fatalf("first insert of %s must return false", k)
		}
		clock.Advance(time.Second)
	}
	if got := cache.Len(); got != 3 {
		t.Fatalf("expected len 3, got %d", got)
	}

	// Duplicate hit on k1 must not refresh its position in insertion order.
	if !cache.SeenBefore("k1", window) {
		t.Fatal("expected k1 to still be present")
	}

	// Inserting k4 must evict k1 (the oldest), keeping k2, k3, k4.
	if cache.SeenBefore("k4", window) {
		t.Fatal("first insert of k4 must return false")
	}
	if got := cache.Len(); got != 3 {
		t.Fatalf("expected len capped at 3, got %d", got)
	}

	if !cache.SeenBefore("k2", window) {
		t.Fatal("k2 must still be present")
	}
	if !cache.SeenBefore("k3", window) {
		t.Fatal("k3 must still be present")
	}
	if !cache.SeenBefore("k4", window) {
		t.Fatal("k4 must still be present")
	}

	// k1 was evicted, so it must be treated as unseen (and will evict k2).
	if cache.SeenBefore("k1", window) {
		t.Fatal("k1 should have been evicted as the oldest entry")
	}
}

func TestMemoryDedupeCacheShardedCapacityBound(t *testing.T) {
	const maxEntries = 1024
	cache := NewMemoryDedupeCache(maxEntries)
	window := time.Hour

	for i := 0; i < maxEntries*4; i++ {
		cache.SeenBefore("key-"+strconv.Itoa(i), window)
	}
	if got := cache.Len(); got > maxEntries {
		t.Fatalf("cache length %d exceeded maxEntries %d", got, maxEntries)
	}
}

func TestMemoryDedupeCacheDynamicWindowChanges(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	cache := newMemoryDedupeCache(100, 64, clock.Now)

	// Insert under a 10m window.
	if cache.SeenBefore("evt-dyn", 10*time.Minute) {
		t.Fatal("first insert must return false")
	}

	// Advance 2m: still duplicate under 10m window, expired if SIGHUP shrinks window to 1m.
	clock.Advance(2 * time.Minute)
	if !cache.SeenBefore("evt-dyn", 10*time.Minute) {
		t.Fatal("must be duplicate under 10m window")
	}
	if cache.SeenBefore("evt-dyn", 1*time.Minute) {
		t.Fatal("must expire immediately when dynamic window shrinks to 1m")
	}

	// Re-inserted at t+2m; advance 30s -> duplicate under 1m window and under expanded 5m window.
	clock.Advance(30 * time.Second)
	if !cache.SeenBefore("evt-dyn", 1*time.Minute) {
		t.Fatal("must be duplicate under 1m window")
	}
	clock.Advance(2 * time.Minute) // now 2m30s since re-insert
	if !cache.SeenBefore("evt-dyn", 5*time.Minute) {
		t.Fatal("must be duplicate when dynamic window expands to 5m")
	}
}

func TestMemoryDedupeCacheEdgeCases(t *testing.T) {
	t.Run("nil receiver does not panic", func(t *testing.T) {
		var c *MemoryDedupeCache
		if c.SeenBefore("evt-1", time.Minute) {
			t.Fatal("nil cache must return false")
		}
		if c.Len() != 0 {
			t.Fatal("nil cache Len must be 0")
		}
	})

	t.Run("zero value struct initializes lazily", func(t *testing.T) {
		var c MemoryDedupeCache
		if c.SeenBefore("evt-1", time.Minute) {
			t.Fatal("first call must return false")
		}
		if !c.SeenBefore("evt-1", time.Minute) {
			t.Fatal("second call must return true")
		}
	})

	t.Run("empty and whitespace keys", func(t *testing.T) {
		c := NewMemoryDedupeCache(100)
		for _, k := range []string{"", " ", "\t\n"} {
			if c.SeenBefore(k, time.Minute) {
				t.Fatalf("empty/whitespace key %q must return false", k)
			}
		}
		if c.Len() != 0 {
			t.Fatalf("empty/whitespace keys must not be stored, got len %d", c.Len())
		}
	})

	t.Run("zero and negative window", func(t *testing.T) {
		c := NewMemoryDedupeCache(100)
		for _, w := range []time.Duration{0, -time.Second, -time.Hour} {
			if c.SeenBefore("evt-1", w) {
				t.Fatalf("window %v must return false", w)
			}
			if c.SeenBefore("evt-1", w) {
				t.Fatalf("repeated call with window %v must return false", w)
			}
		}
		if c.Len() != 0 {
			t.Fatalf("non-positive windows must not store entries, got len %d", c.Len())
		}
	})

	t.Run("uninitialized Processor struct literal does not panic", func(t *testing.T) {
		p := &Processor{
			cfg: Config{
				DedupeEnabled: true,
				DedupeKey:     "event_id",
				DedupeWindow:  time.Minute,
			},
			primarySink: &fakeSink{},
		}
		dup, err := p.isDuplicate(context.Background(), "evt-lit")
		if err != nil || dup {
			t.Fatalf("first call expected false, nil; got %v, %v", dup, err)
		}
		dup, err = p.isDuplicate(context.Background(), "evt-lit")
		if err != nil || !dup {
			t.Fatalf("second call expected true, nil; got %v, %v", dup, err)
		}
	})

	t.Run("reserve commit and release distinguish failed, in-flight, and committed states", func(t *testing.T) {
		var nilCache *MemoryDedupeCache
		if tok, status := nilCache.Reserve("evt-nil", time.Minute); tok != 0 || status != DedupeReserved {
			t.Fatalf("nil cache Reserve = (%d, %v), want (0, DedupeReserved)", tok, status)
		}
		if nilCache.Commit("evt-nil", 1) {
			t.Fatal("nil cache Commit must return false")
		}
		if nilCache.Release("evt-nil", 1) {
			t.Fatal("nil cache Release must return false")
		}

		c := NewMemoryDedupeCache(100)
		if c.Release("", 1) || c.Release("   ", 1) || c.Release("evt-missing", 1) || c.Release("evt-missing", 0) {
			t.Fatal("Release with empty/missing key or zero token must return false")
		}
		if c.Commit("", 1) || c.Commit("evt-missing", 1) || c.Commit("evt-missing", 0) {
			t.Fatal("Commit with empty/missing key or zero token must return false")
		}

		// 1. Reserve enters pending (in-flight) state.
		tok1, status := c.Reserve("evt-state", time.Minute)
		if status != DedupeReserved || tok1 == 0 {
			t.Fatalf("first Reserve = (%d, %v), want (non-zero, DedupeReserved)", tok1, status)
		}
		if c.Len() != 1 {
			t.Fatalf("expected len 1, got %d", c.Len())
		}

		// 2. Concurrent reserve while pending reports DedupeInFlight (not DedupeCommitted).
		if tokDup, stDup := c.Reserve("evt-state", time.Minute); tokDup != 0 || stDup != DedupeInFlight {
			t.Fatalf("concurrent Reserve while pending = (%d, %v), want (0, DedupeInFlight)", tokDup, stDup)
		}

		// 3. Wrong token cannot commit or release an active in-flight reservation.
		if c.Commit("evt-state", tok1+1) {
			t.Fatal("Commit with wrong token must return false")
		}
		if c.Release("evt-state", tok1+1) {
			t.Fatal("Release with wrong token must return false")
		}
		if _, stStill := c.Reserve("evt-state", time.Minute); stStill != DedupeInFlight {
			t.Fatalf("entry must remain DedupeInFlight after wrong-token Release, got %v", stStill)
		}

		// 4. Matching token releases a failed pending reservation so retry can reserve again.
		if !c.Release("evt-state", tok1) {
			t.Fatal("Release with matching token must return true")
		}
		if c.Len() != 0 {
			t.Fatalf("expected len 0 after Release, got %d", c.Len())
		}

		// 5. Re-reserve and commit transitions to DedupeCommitted.
		tok2, status := c.Reserve("evt-state", time.Minute)
		if status != DedupeReserved || tok2 == 0 || tok2 == tok1 {
			t.Fatalf("re-Reserve = (%d, %v), want (new non-zero token, DedupeReserved)", tok2, status)
		}
		if !c.Commit("evt-state", tok2) {
			t.Fatal("Commit with matching token must return true")
		}
		if tokAfter, stAfter := c.Reserve("evt-state", time.Minute); tokAfter != 0 || stAfter != DedupeCommitted {
			t.Fatalf("Reserve after Commit = (%d, %v), want (0, DedupeCommitted)", tokAfter, stAfter)
		}

		// 6. Release must NEVER delete a committed entry (even with the original token).
		if c.Release("evt-state", tok1) || c.Release("evt-state", tok2) {
			t.Fatal("Release must not remove a committed entry")
		}
		if _, stFinal := c.Reserve("evt-state", time.Minute); stFinal != DedupeCommitted {
			t.Fatalf("committed entry must remain DedupeCommitted, got %v", stFinal)
		}
	})
}

func TestMemoryDedupeCacheConcurrentRaceSafety(t *testing.T) {
	cache := NewMemoryDedupeCache(4096)
	const goroutines = 16
	const iterations = 2000

	var wg sync.WaitGroup
	var duplicateCount atomic.Int64

	// Exercise overlapping keys across goroutines to verify exactly one winner
	// per fresh key when not evicted.
	sharedKeys := make([]string, 256)
	for i := range sharedKeys {
		sharedKeys[i] = fmt.Sprintf("shared-%d", i)
	}

	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for _, k := range sharedKeys {
				if cache.SeenBefore(k, time.Minute) {
					duplicateCount.Add(1)
				}
			}
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("worker-%d-evt-%d", id, i)
				window := time.Minute
				if i%100 == 0 {
					window = time.Millisecond
				}
				cache.SeenBefore(key, window)
			}
		}(g)
	}
	wg.Wait()

	// Each of the 256 shared keys was checked by 16 goroutines, so at least
	// 256*(16-1) duplicates should be observed (unless evicted later).
	if duplicateCount.Load() == 0 {
		t.Fatal("expected concurrent duplicate detections")
	}
	if got := cache.Len(); got > 4096 {
		t.Fatalf("cache length %d exceeded capacity 4096", got)
	}
}

func BenchmarkMemoryDedupeCache100KUnique(b *testing.B) {
	cache := NewMemoryDedupeCache(DefaultMaxDedupeEntries)
	window := 24 * time.Hour

	// Pre-populate to 100,000 active entries.
	for i := 0; i < DefaultMaxDedupeEntries; i++ {
		cache.SeenBefore("seed-"+strconv.Itoa(i), window)
	}

	keys := make([]string, 65536)
	for i := range keys {
		keys[i] = "bench-new-" + strconv.Itoa(i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cache.SeenBefore(keys[i&(len(keys)-1)], window)
	}
}

func BenchmarkMemoryDedupeCache100KParallel(b *testing.B) {
	cache := NewMemoryDedupeCache(DefaultMaxDedupeEntries)
	window := 24 * time.Hour

	// Pre-populate to 100,000 active entries.
	for i := 0; i < DefaultMaxDedupeEntries; i++ {
		cache.SeenBefore("seed-"+strconv.Itoa(i), window)
	}

	keys := make([]string, 65536)
	for i := range keys {
		keys[i] = "seed-" + strconv.Itoa(i)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			cache.SeenBefore(keys[i&(len(keys)-1)], window)
			i++
		}
	})
}

func BenchmarkMemoryDedupeCache100KParallelWriteHeavy(b *testing.B) {
	cache := NewMemoryDedupeCache(DefaultMaxDedupeEntries)
	window := 24 * time.Hour

	for i := 0; i < DefaultMaxDedupeEntries; i++ {
		cache.SeenBefore("seed-"+strconv.Itoa(i), window)
	}

	var counter atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := counter.Add(1)
			cache.SeenBefore("evt-"+strconv.FormatUint(id, 10), window)
		}
	})
}
