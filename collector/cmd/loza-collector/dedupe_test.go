package main

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	processing "github.com/astraive/loza/collector/internal/processing"
)

func TestCollectorStateIsDuplicateSemanticsAndLazyInit(t *testing.T) {
	// Construct a collectorState literal without initializing dedupeCache to
	// verify lazy initialization.
	cfg := testCollectorConfig()
	cfg.dedupeWindow = 40 * time.Millisecond
	state := &collectorState{cfg: cfg}
	ctx := context.Background()

	// Empty and whitespace keys return (false, nil) without mutating cache.
	for _, blank := range []string{"", " ", "\n\t"} {
		dup, err := state.isDuplicate(ctx, blank)
		if err != nil || dup {
			t.Fatalf("expected (false, nil) for blank key %q, got (%v, %v)", blank, dup, err)
		}
		if err := state.recordDuplicate(ctx, blank); err != nil {
			t.Fatalf("recordDuplicate(%q): %v", blank, err)
		}
	}

	// First check returns false and does not record until recordDuplicate is called.
	dup, err := state.isDuplicate(ctx, "evt-1")
	if err != nil || dup {
		t.Fatalf("expected first evt-1 to return (false, nil), got (%v, %v)", dup, err)
	}
	if state.dedupeCache == nil {
		t.Fatal("expected dedupeCache to be lazily initialized")
	}
	if err := state.recordDuplicate(ctx, "evt-1"); err != nil {
		t.Fatalf("recordDuplicate(evt-1): %v", err)
	}

	// Duplicate within window returns true without sliding the window.
	time.Sleep(20 * time.Millisecond)
	dup, err = state.isDuplicate(ctx, "evt-1")
	if err != nil || !dup {
		t.Fatalf("expected duplicate evt-1 within window, got (%v, %v)", dup, err)
	}

	// Wait past the original 40ms window (not 40ms from the duplicate check)
	// to verify fixed non-sliding window semantics.
	time.Sleep(30 * time.Millisecond)
	dup, err = state.isDuplicate(ctx, "evt-1")
	if err != nil || dup {
		t.Fatalf("expected evt-1 to expire after fixed window, got (%v, %v)", dup, err)
	}
}

func TestCollectorStateIsDuplicateLiveConfigReload(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.dedupeWindow = time.Hour
	state := &collectorState{cfg: cfg}
	ctx := context.Background()

	if dup, err := state.isDuplicate(ctx, "evt-reload"); err != nil || dup {
		t.Fatalf("expected first check false, got (%v, %v)", dup, err)
	}
	if err := state.recordDuplicate(ctx, "evt-reload"); err != nil {
		t.Fatalf("recordDuplicate(evt-reload): %v", err)
	}
	if dup, err := state.isDuplicate(ctx, "evt-reload"); err != nil || !dup {
		t.Fatalf("expected duplicate within 1h window, got (%v, %v)", dup, err)
	}

	// Wait briefly, then reduce dedupeWindow via SIGHUP setConfig.
	time.Sleep(15 * time.Millisecond)
	updated := state.config()
	updated.dedupeWindow = 5 * time.Millisecond
	state.setConfig(updated)

	// Updated window takes effect immediately without scanning the whole cache.
	if dup, err := state.isDuplicate(ctx, "evt-reload"); err != nil || dup {
		t.Fatalf("expected evt-reload to expire immediately after window shrink, got (%v, %v)", dup, err)
	}
}

func TestCollectorStateIsDuplicateBoundedMemoryAndFIFO(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.dedupeWindow = time.Hour
	state := &collectorState{cfg: cfg}
	ctx := context.Background()

	// Insert 2x DefaultMaxDedupeEntries so every shard exceeds its per-shard cap
	// and evicts its oldest entries.
	total := processing.DefaultMaxDedupeEntries * 2
	for i := 0; i < total; i++ {
		key := "evt-" + strconv.Itoa(i)
		dup, err := state.isDuplicate(ctx, key)
		if err != nil {
			t.Fatalf("isDuplicate(%d): %v", i, err)
		}
		if dup {
			t.Fatalf("expected unique key %d to return false", i)
		}
		if err := state.recordDuplicate(ctx, key); err != nil {
			t.Fatalf("recordDuplicate(%d): %v", i, err)
		}
	}

	if got := state.getDedupeCache().Len(); got != processing.DefaultMaxDedupeEntries {
		t.Fatalf("expected cache length capped at %d, got %d", processing.DefaultMaxDedupeEntries, got)
	}

	// Newest key is still present.
	if dup, err := state.isDuplicate(ctx, "evt-"+strconv.Itoa(total-1)); err != nil || !dup {
		t.Fatalf("expected newest key evt-%d to be duplicate, got (%v, %v)", total-1, dup, err)
	}

	// Oldest evicted key (index == 0) is no longer present.
	if dup, err := state.isDuplicate(ctx, "evt-0"); err != nil || dup {
		t.Fatalf("expected evicted key evt-0 to return false, got (%v, %v)", dup, err)
	}
	if err := state.recordDuplicate(ctx, "evt-0"); err != nil {
		t.Fatalf("recordDuplicate(evt-0): %v", err)
	}
	if got := state.getDedupeCache().Len(); got != processing.DefaultMaxDedupeEntries {
		t.Fatalf("expected cache length to remain capped at %d, got %d", processing.DefaultMaxDedupeEntries, got)
	}
}

func TestCollectorStateIsDuplicateConstantWorkRegardlessOfSize(t *testing.T) {
	// Verify that collectorState.isDuplicate performs constant allocations
	// regardless of cache size (confirming no per-entry scan or per-entry
	// s.config() copy inside a loop).
	cfg := testCollectorConfig()
	cfg.dedupeWindow = 24 * time.Hour
	ctx := context.Background()

	measureAllocs := func(seedCount int) float64 {
		state := &collectorState{cfg: cfg}
		for i := 0; i < seedCount; i++ {
			_ = state.recordDuplicate(ctx, "seed-"+strconv.Itoa(i))
		}
		return testing.AllocsPerRun(200, func() {
			_, _ = state.isDuplicate(ctx, "seed-0")
		})
	}

	allocsSmall := measureAllocs(100)
	allocsLarge := measureAllocs(50000)
	if allocsSmall != 0 || allocsLarge != 0 {
		t.Fatalf("expected 0 allocs on duplicate hit regardless of cache size, got small=%v large=%v", allocsSmall, allocsLarge)
	}
}

func TestCollectorStateIsDuplicateConcurrentLazyInit(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.dedupeWindow = time.Minute
	state := &collectorState{cfg: cfg}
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
				if _, err := state.isDuplicate(ctx, key); err != nil {
					t.Errorf("isDuplicate(%s): %v", key, err)
				}
				if err := state.recordDuplicate(ctx, key); err != nil {
					t.Errorf("recordDuplicate(%s): %v", key, err)
				}
			}
		}(w)
	}
	wg.Wait()

	if got := state.getDedupeCache().Len(); got != workers*100 {
		t.Fatalf("expected %d unique keys, got %d", workers*100, got)
	}
}

func BenchmarkCollectorStateIsDuplicate(b *testing.B) {
	sizes := []int{1000, 10000, 50000, 99999, 100000}
	ctx := context.Background()
	for _, m := range sizes {
		b.Run(fmt.Sprintf("M=%d", m), func(b *testing.B) {
			cfg := testCollectorConfig()
			cfg.dedupeWindow = 24 * time.Hour
			state := &collectorState{cfg: cfg}
			for i := 0; i < m; i++ {
				_ = state.recordDuplicate(ctx, "seed-"+strconv.Itoa(i))
			}

			const probeCount = 1 << 16
			probes := make([]string, probeCount)
			for i := 0; i < probeCount; i++ {
				probes[i] = "probe-" + strconv.Itoa(i)
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _ = state.isDuplicate(ctx, probes[i&(probeCount-1)])
			}
		})
	}
}
