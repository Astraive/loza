package core

import (
	"math"
	"testing"
	"time"
)

// TestSampleRateLimitedRejectsInvalidRate verifies that non-finite rates do not
// create a token bucket whose NaN/+Inf tokens make every event pass through.
// A rate-limited sampler configured with an invalid rate must behave like
// SampleNone (drop everything) rather than silently keeping all events.
func TestSampleRateLimitedRejectsInvalidRate(t *testing.T) {
	const window = time.Second

	invalidRates := map[string]float64{
		"NaN":          math.NaN(),
		"positive inf": math.Inf(1),
		"negative inf": math.Inf(-1),
	}

	for name, rate := range invalidRates {
		t.Run(name, func(t *testing.T) {
			s := SampleRateLimited(rate, window)
			if s == nil {
				t.Fatal("expected a non-nil sampler")
			}
			for i := 0; i < 5; i++ {
				if s.ShouldSample(nil) {
					t.Fatalf("event %d was sampled with %s rate; want all events dropped", i, name)
				}
			}
		})
	}
}

// TestSampleRateLimitedValidRateStillWorks verifies a valid rate permits the
// initial token, rejects an immediate extra event, and admits one after refill.
func TestSampleRateLimitedValidRateStillWorks(t *testing.T) {
	const window = time.Minute
	limiter := SampleRateLimited(2, window).(*rateLimitedSampler)
	if !limiter.ShouldSample(nil) {
		t.Fatal("expected first event to be sampled")
	}
	if limiter.ShouldSample(nil) {
		t.Fatal("expected second immediate event to be rate-limited")
	}

	limiter.mu.Lock()
	limiter.last = time.Now().Add(-window / 2)
	limiter.mu.Unlock()
	if !limiter.ShouldSample(nil) {
		t.Fatal("expected event to be sampled after one token refilled")
	}
	if limiter.ShouldSample(nil) {
		t.Fatal("expected next immediate event to be rate-limited")
	}
}
