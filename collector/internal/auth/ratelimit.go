package auth

import (
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

// rateLimitEntry pairs a token-bucket limiter with the configured per-minute
// limit it was built for and an atomically updated last-access timestamp so
// steady-state AllowRequest/AllowEvents calls never take a global write lock.
type rateLimitEntry struct {
	limiter          *rate.Limiter
	limit            int
	lastSeenUnixNano atomic.Int64
}

// KeyRateLimiter provides per-key rate limiting using token bucket algorithm.
// It supports both request-level (requests/min) and event-level (events/min) limits.
type KeyRateLimiter struct {
	requestEntries map[string]*rateLimitEntry
	eventEntries   map[string]*rateLimitEntry
	mu             sync.RWMutex
	stopCh         chan struct{}
	stopOnce       sync.Once
}

// NewKeyRateLimiter creates a new per-key rate limiter.
func NewKeyRateLimiter() *KeyRateLimiter {
	rl := &KeyRateLimiter{
		requestEntries: make(map[string]*rateLimitEntry),
		eventEntries:   make(map[string]*rateLimitEntry),
		stopCh:         make(chan struct{}),
	}
	go rl.cleanupLoop()
	return rl
}

// Close stops the background cleanup goroutine.
func (rl *KeyRateLimiter) Close() {
	rl.stopOnce.Do(func() {
		close(rl.stopCh)
	})
}

// cleanupLoop evicts entries not seen in the last 30 minutes.
func (rl *KeyRateLimiter) cleanupLoop() {
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			rl.cleanupIdle(time.Now().Add(-30 * time.Minute))
		case <-rl.stopCh:
			return
		}
	}
}

func (rl *KeyRateLimiter) cleanupIdle(cutoff time.Time) {
	cutoffNano := cutoff.UnixNano()
	rl.mu.Lock()
	for k, entry := range rl.requestEntries {
		if entry.lastSeenUnixNano.Load() < cutoffNano {
			delete(rl.requestEntries, k)
		}
	}
	for k, entry := range rl.eventEntries {
		if entry.lastSeenUnixNano.Load() < cutoffNano {
			delete(rl.eventEntries, k)
		}
	}
	rl.mu.Unlock()
}

// AllowRequest checks if a request is allowed for the given key.
// rpm is the max requests per minute.
func (rl *KeyRateLimiter) AllowRequest(keyID string, rpm int) bool {
	if rpm <= 0 {
		return true // no limit
	}

	limiter := rl.getOrCreateRequestLimiter(keyID, rpm)
	return limiter.Allow()
}

// AllowEvents checks if the given number of events is allowed for the key.
// epm is the max events per minute. count is the number of events in this request.
// Uses ReserveN for atomic batch check — no partial token consumption on rejection.
func (rl *KeyRateLimiter) AllowEvents(keyID string, epm int, count int) bool {
	if epm <= 0 {
		return true // no limit
	}
	if count <= 0 {
		count = 1
	}

	limiter := rl.getOrCreateEventLimiter(keyID, epm)

	// Atomic reservation: either all tokens are available or none are consumed.
	r := limiter.ReserveN(time.Now(), count)
	if !r.OK() {
		return false
	}
	if d := r.Delay(); d > 0 {
		r.Cancel() // Cancel the reservation since we're rejecting
		return false
	}
	return true
}

func (rl *KeyRateLimiter) getOrCreateRequestLimiter(keyID string, rpm int) *rate.Limiter {
	nowNano := time.Now().UnixNano()
	rl.mu.RLock()
	entry, ok := rl.requestEntries[keyID]
	if ok && entry.limit == rpm {
		entry.lastSeenUnixNano.Store(nowNano)
		limiter := entry.limiter
		rl.mu.RUnlock()
		return limiter
	}
	rl.mu.RUnlock()

	rl.mu.Lock()
	defer rl.mu.Unlock()

	// Double-check after acquiring write lock. Reuse the limiter only when the
	// configured rpm still matches; otherwise rebuild it so the new limit
	// takes effect even for a key that is actively being used.
	if entry, ok := rl.requestEntries[keyID]; ok && entry.limit == rpm {
		entry.lastSeenUnixNano.Store(nowNano)
		return entry.limiter
	}

	// Convert rpm to rate per second
	rps := rate.Limit(float64(rpm) / 60.0)
	limiter := rate.NewLimiter(rps, rpm/10+1) // burst = 10% of rpm + 1
	entry = &rateLimitEntry{
		limiter: limiter,
		limit:   rpm,
	}
	entry.lastSeenUnixNano.Store(nowNano)
	rl.requestEntries[keyID] = entry
	return limiter
}

func (rl *KeyRateLimiter) getOrCreateEventLimiter(keyID string, epm int) *rate.Limiter {
	nowNano := time.Now().UnixNano()
	rl.mu.RLock()
	entry, ok := rl.eventEntries[keyID]
	if ok && entry.limit == epm {
		entry.lastSeenUnixNano.Store(nowNano)
		limiter := entry.limiter
		rl.mu.RUnlock()
		return limiter
	}
	rl.mu.RUnlock()

	rl.mu.Lock()
	defer rl.mu.Unlock()

	if entry, ok := rl.eventEntries[keyID]; ok && entry.limit == epm {
		entry.lastSeenUnixNano.Store(nowNano)
		return entry.limiter
	}

	eps := rate.Limit(float64(epm) / 60.0)
	// A single ingest request may carry up to a full minute's worth of events
	// (subject to collector.max_events_per_request), so the bucket must be able
	// to hold an entire legitimate batch. With a burst of epm/10+1, ReserveN
	// rejects any count larger than the burst outright, which permanently
	// blocks large batches even when the key is far under its per-minute quota.
	// Sizing the burst to epm keeps the same per-minute budget while allowing
	// any batch that fits within it; batches larger than epm are still rejected.
	limiter := rate.NewLimiter(eps, epm)
	entry = &rateLimitEntry{
		limiter: limiter,
		limit:   epm,
	}
	entry.lastSeenUnixNano.Store(nowNano)
	rl.eventEntries[keyID] = entry
	return limiter
}
