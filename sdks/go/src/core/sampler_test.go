package core

import (
	"math"
	"testing"
	"time"
)

func TestSampleRateLimited(t *testing.T) {
	s := SampleRateLimited(1, 40*time.Millisecond)
	if !s.ShouldSample(nil) {
		t.Fatalf("expected first event to be sampled")
	}
	if s.ShouldSample(nil) {
		t.Fatalf("expected second immediate event to be rate-limited")
	}
	time.Sleep(50 * time.Millisecond)
	if !s.ShouldSample(nil) {
		t.Fatalf("expected sampling budget to refill after window")
	}
}

func TestSampleSlowRequestsNumericThresholds(t *testing.T) {
	slow := &Event{DurationMS: 150}
	fast := &Event{DurationMS: 50}

	// All numeric threshold types keep a slow event and drop a fast one.
	thresholds := []any{
		100, // int (the previously unsupported float64 literal is covered below)
		int8(100), int16(100), int32(100), int64(100),
		uint(100), uint8(100), uint16(100), uint32(100), uint64(100),
		float32(100), float64(100.0),
		100 * time.Millisecond, // time.Duration
	}
	for _, threshold := range thresholds {
		s := SampleSlowRequests(threshold)
		if !s.ShouldSample(slow) {
			t.Errorf("SampleSlowRequests(%T(%v)) should keep a 150ms event", threshold, threshold)
		}
		if s.ShouldSample(fast) {
			t.Errorf("SampleSlowRequests(%T(%v)) should drop a 50ms event", threshold, threshold)
		}
	}

	// Non-numeric and non-finite thresholds stay invalid and drop every event.
	for _, threshold := range []any{"invalid", math.NaN(), math.Inf(1), math.Inf(-1)} {
		if SampleSlowRequests(threshold).ShouldSample(slow) {
			t.Errorf("SampleSlowRequests(%T(%v)) should drop every event", threshold, threshold)
		}
	}
}

func TestSampleSlowRequestsMaxUintThreshold(t *testing.T) {
	maxUint := ^uint(0)
	want := int64(maxUint)
	if uint64(maxUint) > math.MaxInt64 {
		want = math.MaxInt64
	}
	got, ok := numericThresholdMS(maxUint)
	if !ok || got != want {
		t.Fatalf("numericThresholdMS(MaxUint) = (%d, %t), want (%d, true)", got, ok, want)
	}

	if SampleSlowRequests(maxUint).ShouldSample(&Event{DurationMS: 150}) {
		t.Fatal("MaxUint threshold should not sample an ordinary-duration event")
	}
}

// TestSampleRateLimitedInitialBurst verifies that a freshly constructed limiter
// does not start with a full bucket. Before this fix, SampleRateLimited(2, ...)
// initialized tokens to 2 and accepted two events immediately (plus two more
// after refill within the same window). A fresh limiter must only be able to
// emit one event until tokens accrue over the window.
func TestSampleRateLimitedInitialBurst(t *testing.T) {
	// Use a long window so refill is negligible and the assertion is deterministic.
	s := SampleRateLimited(2, time.Hour)
	accepted := 0
	for i := 0; i < 10; i++ {
		if s.ShouldSample(nil) {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("fresh limiter accepted %d events before refill, want 1", accepted)
	}
}

func TestSampleRandomNaNRate(t *testing.T) {
	// A NaN rate compares false against every bound, so an unguarded switch
	// falls through to rand.Float64() < NaN (always false) and silently drops
	// all events. It must be handled explicitly and deterministically.
	s := SampleRandom(math.NaN())
	for i := 0; i < 1000; i++ {
		if s.ShouldSample(nil) {
			t.Fatalf("NaN rate should drop every event, but event %d was sampled", i)
		}
	}

	// NaN is treated like a non-positive rate; other rates keep their behavior.
	for _, rate := range []float64{0, -1, math.Inf(-1)} {
		if SampleRandom(rate).ShouldSample(nil) {
			t.Fatalf("SampleRandom(%v) should drop events", rate)
		}
	}
	for _, rate := range []float64{1, math.Inf(1)} {
		if !SampleRandom(rate).ShouldSample(nil) {
			t.Fatalf("SampleRandom(%v) should keep events", rate)
		}
	}
}

func TestSampleByHeader(t *testing.T) {
	ev := &Event{
		Attrs: []Attr{
			String("http.header.x-debug-logging", "true"),
		},
	}

	if !SampleByHeader("X-Debug-Logging", "true").ShouldSample(ev) {
		t.Fatalf("expected matching header sampler to keep event")
	}
	if SampleByHeader("X-Debug-Logging", "false").ShouldSample(ev) {
		t.Fatalf("expected non-matching header sampler to drop event")
	}
}

func TestAllSamplerNilSemantics(t *testing.T) {
	ev := &Event{}

	// A nil-only (or empty) sampler set must drop, matching AnySampler(nil)
	// and NotSampler(nil), so a misconfigured pipeline fails closed.
	if AllSampler(nil).ShouldSample(ev) {
		t.Fatal("AllSampler(nil) should drop, not keep every event")
	}
	if AllSampler(nil, nil).ShouldSample(ev) {
		t.Fatal("AllSampler(nil, nil) should drop")
	}
	if AllSampler().ShouldSample(ev) {
		t.Fatal("AllSampler() with no samplers should drop")
	}

	// Nils are ignored when at least one non-nil sampler is present.
	if !AllSampler(SampleAll(), nil).ShouldSample(ev) {
		t.Fatal("AllSampler should ignore nil samplers when a non-nil sampler exists")
	}
	if !AllSampler(nil, SampleAll()).ShouldSample(ev) {
		t.Fatal("AllSampler should ignore leading nil samplers")
	}
	if AllSampler(nil, SampleNone()).ShouldSample(ev) {
		t.Fatal("AllSampler should still honor non-nil samplers around nils")
	}

	// The three combinators stay consistent on nil.
	if AnySampler(nil).ShouldSample(ev) || NotSampler(nil).ShouldSample(ev) || AllSampler(nil).ShouldSample(ev) {
		t.Fatal("all combinators should drop on a nil sampler")
	}
}
