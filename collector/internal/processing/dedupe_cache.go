package processing

import (
	"context"
	"strings"
	"sync"
	"time"
)

// DefaultMaxDedupeEntries is the default maximum number of entries retained by
// an in-memory DedupeCache.
const DefaultMaxDedupeEntries = maxDedupeEntries

// defaultExpiredPruneBudget bounds the number of expired head entries pruned
// lazily per call so worst-case latency stays O(1) even after long idle
// periods or dynamic window reductions.
const defaultExpiredPruneBudget = 64

type dedupeEntryState uint8

const (
	dedupeEntryCommitted dedupeEntryState = iota
	dedupeEntryInFlight
)

type dedupeEntry struct {
	key          string
	state        dedupeEntryState
	token        string
	seenAt       time.Time
	leaseExpires time.Time
	prev         *dedupeEntry
	next         *dedupeEntry
}

// DedupeCache is a thread-safe, bounded, FIFO-ordered in-memory deduplication
// cache supporting both single-phase SeenOrAdd and two-phase
// Reserve/Commit/Release lifecycles. Lookups, insertions, state transitions,
// expired-entry refreshes, releases, and oldest-entry evictions all run in
// O(1) time.
type DedupeCache struct {
	mu         sync.Mutex
	maxEntries int
	entries    map[string]*dedupeEntry
	head       *dedupeEntry // oldest entry
	tail       *dedupeEntry // newest entry
}

// NewDedupeCache creates a bounded in-memory deduplication cache. If
// maxEntries <= 0, DefaultMaxDedupeEntries is used.
func NewDedupeCache(maxEntries int) *DedupeCache {
	if maxEntries <= 0 {
		maxEntries = DefaultMaxDedupeEntries
	}
	return &DedupeCache{
		maxEntries: maxEntries,
		entries:    make(map[string]*dedupeEntry),
	}
}

func (c *DedupeCache) ensureInitLocked() {
	if c.entries == nil {
		c.entries = make(map[string]*dedupeEntry)
	}
	if c.maxEntries <= 0 {
		c.maxEntries = DefaultMaxDedupeEntries
	}
}

func isEntryExpired(e *dedupeEntry, window time.Duration, now time.Time) bool {
	if e.state == dedupeEntryInFlight {
		return !now.Before(e.leaseExpires)
	}
	return now.Sub(e.seenAt) > window
}

func (c *DedupeCache) pruneExpiredHeadLocked(window time.Duration, now time.Time) {
	// Lazily prune expired entries from the oldest head with a fixed per-call
	// budget so worst-case work per call remains O(1).
	for pruned := 0; pruned < defaultExpiredPruneBudget && c.head != nil; pruned++ {
		if !isEntryExpired(c.head, window, now) {
			break
		}
		c.evictEntry(c.head)
	}
}

// Reserve implements DedupeStore.Reserve using the current wall clock.
func (c *DedupeCache) Reserve(_ context.Context, key, token string, window, leaseTTL time.Duration) (DedupeStatus, error) {
	return c.ReserveAt(key, token, window, leaseTTL, time.Now()), nil
}

// ReserveAt attempts to acquire an in-flight reservation for key at timestamp now.
//
// Semantics:
//   - Empty or whitespace-only keys return DedupeReserved without mutating state.
//   - A committed entry within window returns DedupeDuplicate and retains its
//     original seenAt timestamp and FIFO position (fixed, non-sliding window).
//   - An active in-flight entry (now < leaseExpires) returns DedupeInFlight.
//   - An expired committed or expired in-flight entry is taken over in-flight
//     with the caller's token and new lease expiration, and moved to tail.
//   - A new key is inserted in-flight at tail, evicting the oldest head entry
//     if the cache is at capacity.
func (c *DedupeCache) ReserveAt(key, token string, window, leaseTTL time.Duration, now time.Time) DedupeStatus {
	if strings.TrimSpace(key) == "" {
		return DedupeReserved
	}

	effectiveLease := EffectiveDedupeLeaseTTL(window, leaseTTL)

	c.mu.Lock()
	defer c.mu.Unlock()

	c.ensureInitLocked()
	c.pruneExpiredHeadLocked(window, now)

	if entry, ok := c.entries[key]; ok {
		if entry.state == dedupeEntryCommitted {
			if now.Sub(entry.seenAt) <= window {
				return DedupeDuplicate
			}
		} else if now.Before(entry.leaseExpires) {
			return DedupeInFlight
		}
		entry.state = dedupeEntryInFlight
		entry.token = token
		entry.seenAt = now
		entry.leaseExpires = now.Add(effectiveLease)
		c.moveToBack(entry)
		return DedupeReserved
	}

	if len(c.entries) >= c.maxEntries && c.head != nil {
		c.evictEntry(c.head)
	}

	entry := &dedupeEntry{
		key:          key,
		state:        dedupeEntryInFlight,
		token:        token,
		seenAt:       now,
		leaseExpires: now.Add(effectiveLease),
	}
	c.pushBack(entry)
	c.entries[key] = entry
	return DedupeReserved
}

// Commit implements DedupeStore.Commit using the current wall clock.
func (c *DedupeCache) Commit(_ context.Context, key, token string, window time.Duration) error {
	c.CommitAt(key, token, window, time.Now())
	return nil
}

// CommitAt transitions an in-flight reservation to committed at timestamp now
// if and only if the entry exists, is still in-flight, and matches token.
// Returns true when the entry was committed.
func (c *DedupeCache) CommitAt(key, token string, _ time.Duration, now time.Time) bool {
	if strings.TrimSpace(key) == "" {
		return true
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[key]
	if !ok || entry.state != dedupeEntryInFlight || entry.token != token {
		return false
	}
	entry.state = dedupeEntryCommitted
	entry.token = ""
	entry.seenAt = now
	entry.leaseExpires = time.Time{}
	c.moveToBack(entry)
	return true
}

// Release implements DedupeStore.Release.
func (c *DedupeCache) Release(_ context.Context, key, token string) error {
	c.ReleaseKey(key, token)
	return nil
}

// ReleaseKey removes an in-flight reservation in O(1) time if and only if the
// entry exists, is in-flight, and matches token. Returns true when removed.
func (c *DedupeCache) ReleaseKey(key, token string) bool {
	if strings.TrimSpace(key) == "" {
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[key]
	if !ok || entry.state != dedupeEntryInFlight || entry.token != token {
		return false
	}
	c.evictEntry(entry)
	return true
}

// Close implements DedupeStore.Close (no-op for in-memory cache).
func (c *DedupeCache) Close() error {
	return nil
}

// SeenOrAdd reports whether key has already been seen within window.
//
// Semantics:
//   - Empty or whitespace-only keys return false without modifying state.
//   - A key present with now.Sub(seenAt) <= window returns true and retains
//     its original seenAt timestamp (fixed, non-sliding window).
//   - A key present with now.Sub(seenAt) > window returns false, updates its
//     timestamp to now, and moves it to the newest tail position.
//   - A new key returns false and is inserted at the newest tail position.
//     If the cache is at capacity, the single oldest entry at head is evicted.
func (c *DedupeCache) SeenOrAdd(key string, window time.Duration) bool {
	if strings.TrimSpace(key) == "" {
		return false
	}
	return c.SeenOrAddAt(key, window, time.Now())
}

// SeenOrAddAt is identical to SeenOrAdd using an explicit timestamp now.
func (c *DedupeCache) SeenOrAddAt(key string, window time.Duration, now time.Time) bool {
	if strings.TrimSpace(key) == "" {
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.ensureInitLocked()
	c.pruneExpiredHeadLocked(window, now)

	if entry, ok := c.entries[key]; ok {
		if !isEntryExpired(entry, window, now) {
			return true
		}
		entry.state = dedupeEntryCommitted
		entry.token = ""
		entry.seenAt = now
		entry.leaseExpires = time.Time{}
		c.moveToBack(entry)
		return false
	}

	if len(c.entries) >= c.maxEntries && c.head != nil {
		c.evictEntry(c.head)
	}

	entry := &dedupeEntry{
		key:    key,
		state:  dedupeEntryCommitted,
		seenAt: now,
	}
	c.pushBack(entry)
	c.entries[key] = entry
	return false
}

// Len returns the number of entries currently stored in the cache.
func (c *DedupeCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *DedupeCache) evictEntry(e *dedupeEntry) {
	c.remove(e)
	delete(c.entries, e.key)
}

func (c *DedupeCache) pushBack(e *dedupeEntry) {
	e.prev = c.tail
	e.next = nil
	if c.tail != nil {
		c.tail.next = e
	} else {
		c.head = e
	}
	c.tail = e
}

func (c *DedupeCache) remove(e *dedupeEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *DedupeCache) moveToBack(e *dedupeEntry) {
	if e == c.tail {
		return
	}
	c.remove(e)
	c.pushBack(e)
}
