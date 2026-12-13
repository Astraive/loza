package processing

import (
	"context"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultMaxDedupeEntries caps the in-memory dedupe cache to prevent unbounded growth.
	DefaultMaxDedupeEntries = 100_000

	dedupeShardCount      = 64
	dedupeExpireScanLimit = 16
)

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

func isEntryExpired(e *dedupeEntry, window time.Duration, now time.Time) bool {
	if e.state == dedupeEntryInFlight {
		return !now.Before(e.leaseExpires)
	}
	return now.Sub(e.seenAt) > window
}

type dedupeShard struct {
	mu         sync.Mutex
	entries    map[string]*dedupeEntry
	head       *dedupeEntry // oldest
	tail       *dedupeEntry // newest
	maxEntries int
}

func (s *dedupeShard) pushBackLocked(e *dedupeEntry) {
	e.prev = s.tail
	e.next = nil
	if s.tail != nil {
		s.tail.next = e
	} else {
		s.head = e
	}
	s.tail = e
}

func (s *dedupeShard) unlinkLocked(e *dedupeEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (s *dedupeShard) moveToBackLocked(e *dedupeEntry) {
	if s.tail == e {
		return
	}
	s.unlinkLocked(e)
	s.pushBackLocked(e)
}

func (s *dedupeShard) removeLocked(e *dedupeEntry) {
	s.unlinkLocked(e)
	delete(s.entries, e.key)
}

func (s *dedupeShard) pruneExpiredHeadLocked(window time.Duration, now time.Time) {
	// Pop expired entries from the front (oldest) up to a bounded step limit.
	for steps := 0; steps < dedupeExpireScanLimit && s.head != nil; steps++ {
		if !isEntryExpired(s.head, window, now) {
			break
		}
		s.removeLocked(s.head)
	}
}

// MemoryDedupeCache is a thread-safe, sharded, bounded in-memory deduplication
// cache with insertion-ordered oldest-first eviction, exact TTL checks, and
// two-phase Reserve/Commit/Release lifecycle support.
type MemoryDedupeCache struct {
	initOnce sync.Once
	shards   []dedupeShard
	now      func() time.Time
}

// DedupeCache is an alias for MemoryDedupeCache.
type DedupeCache = MemoryDedupeCache

// NewDedupeCache constructs a sharded bounded in-memory dedupe cache.
// If maxEntries <= 0, DefaultMaxDedupeEntries is used.
func NewDedupeCache(maxEntries int) *DedupeCache {
	return NewMemoryDedupeCache(maxEntries)
}

// NewMemoryDedupeCache constructs a sharded bounded in-memory dedupe cache.
// If maxEntries <= 0, DefaultMaxDedupeEntries is used.
func NewMemoryDedupeCache(maxEntries int) *MemoryDedupeCache {
	return newMemoryDedupeCache(maxEntries, dedupeShardCount, time.Now)
}

func newMemoryDedupeCache(maxEntries, shardCount int, nowFn func() time.Time) *MemoryDedupeCache {
	if maxEntries <= 0 {
		maxEntries = DefaultMaxDedupeEntries
	}
	if shardCount <= 0 {
		shardCount = dedupeShardCount
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	c := &MemoryDedupeCache{}
	c.initOnce.Do(func() {
		c.initLocked(maxEntries, shardCount, nowFn)
	})
	return c
}

func (c *MemoryDedupeCache) initLocked(maxEntries, shardCount int, nowFn func() time.Time) {
	shards := make([]dedupeShard, shardCount)
	base := maxEntries / shardCount
	rem := maxEntries % shardCount
	for i := range shards {
		capForShard := base
		if i < rem {
			capForShard++
		}
		if capForShard < 1 {
			capForShard = 1
		}
		shards[i].maxEntries = capForShard
	}
	c.shards = shards
	c.now = nowFn
}

func (c *MemoryDedupeCache) ensureInit() {
	c.initOnce.Do(func() {
		if len(c.shards) == 0 {
			c.initLocked(DefaultMaxDedupeEntries, dedupeShardCount, time.Now)
		}
	})
}

func (c *MemoryDedupeCache) shardFor(key string) *dedupeShard {
	shardIdx := fnv1a64(key) % uint64(len(c.shards))
	return &c.shards[shardIdx]
}

// Reserve implements DedupeStore.Reserve using the cache clock.
func (c *MemoryDedupeCache) Reserve(_ context.Context, key, token string, window, leaseTTL time.Duration) (DedupeStatus, error) {
	if c == nil {
		return DedupeReserved, nil
	}
	c.ensureInit()
	return c.ReserveAt(key, token, window, leaseTTL, c.now()), nil
}

// ReserveAt attempts to acquire an in-flight reservation for key at timestamp now.
//
// Semantics:
//   - Empty or whitespace-only keys (or non-positive windows) return
//     DedupeReserved without mutating state.
//   - A committed entry within window returns DedupeDuplicate and retains its
//     original seenAt timestamp and FIFO position (fixed, non-sliding window).
//   - An active in-flight entry (now < leaseExpires) returns DedupeInFlight.
//   - An expired committed or expired in-flight entry is taken over in-flight
//     with the caller's token and new lease expiration, and moved to tail.
//   - A new key is inserted in-flight at tail, evicting the oldest head entry
//     in the shard if at capacity.
func (c *MemoryDedupeCache) ReserveAt(key, token string, window, leaseTTL time.Duration, now time.Time) DedupeStatus {
	if c == nil || strings.TrimSpace(key) == "" || window <= 0 {
		return DedupeReserved
	}
	c.ensureInit()

	effectiveLease := EffectiveDedupeLeaseTTL(window, leaseTTL)
	shard := c.shardFor(key)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	shard.pruneExpiredHeadLocked(window, now)

	if shard.entries != nil {
		if entry, ok := shard.entries[key]; ok {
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
			shard.moveToBackLocked(entry)
			return DedupeReserved
		}
	} else {
		shard.entries = make(map[string]*dedupeEntry)
	}

	for len(shard.entries) >= shard.maxEntries && shard.head != nil {
		shard.removeLocked(shard.head)
	}

	entry := &dedupeEntry{
		key:          key,
		state:        dedupeEntryInFlight,
		token:        token,
		seenAt:       now,
		leaseExpires: now.Add(effectiveLease),
	}
	shard.pushBackLocked(entry)
	shard.entries[key] = entry
	return DedupeReserved
}

// Commit implements DedupeStore.Commit using the cache clock.
func (c *MemoryDedupeCache) Commit(_ context.Context, key, token string, window time.Duration) error {
	if c == nil {
		return nil
	}
	c.ensureInit()
	c.CommitAt(key, token, window, c.now())
	return nil
}

// CommitAt transitions an in-flight reservation to committed at timestamp now
// if and only if the entry exists, is still in-flight, and matches token.
// Returns true when the entry was committed.
func (c *MemoryDedupeCache) CommitAt(key, token string, _ time.Duration, now time.Time) bool {
	if c == nil || strings.TrimSpace(key) == "" {
		return true
	}
	c.ensureInit()

	shard := c.shardFor(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.entries[key]
	if !ok || entry.state != dedupeEntryInFlight || entry.token != token {
		return false
	}
	entry.state = dedupeEntryCommitted
	entry.token = ""
	entry.seenAt = now
	entry.leaseExpires = time.Time{}
	shard.moveToBackLocked(entry)
	return true
}

// Release implements DedupeStore.Release.
func (c *MemoryDedupeCache) Release(_ context.Context, key, token string) error {
	if c == nil {
		return nil
	}
	c.ReleaseKey(key, token)
	return nil
}

// ReleaseKey removes an in-flight reservation in O(1) time if and only if the
// entry exists, is in-flight, and matches token. Returns true when removed.
func (c *MemoryDedupeCache) ReleaseKey(key, token string) bool {
	if c == nil || strings.TrimSpace(key) == "" {
		return false
	}
	c.ensureInit()

	shard := c.shardFor(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.entries[key]
	if !ok || entry.state != dedupeEntryInFlight || entry.token != token {
		return false
	}
	shard.removeLocked(entry)
	return true
}

// Close implements DedupeStore.Close (no-op for in-memory cache).
func (c *MemoryDedupeCache) Close() error {
	return nil
}

// SeenBefore returns true if value was previously recorded within window.
// Duplicate hits do not extend the entry's TTL. If value has not been seen (or
// its previous entry expired), SeenBefore records value with the current
// timestamp, evicting the oldest entry in the shard if at capacity, and returns
// false.
func (c *MemoryDedupeCache) SeenBefore(value string, window time.Duration) bool {
	if c == nil || strings.TrimSpace(value) == "" || window <= 0 {
		return false
	}
	c.ensureInit()

	shard := c.shardFor(value)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	now := c.now()
	shard.pruneExpiredHeadLocked(window, now)

	if shard.entries != nil {
		if entry, ok := shard.entries[value]; ok {
			if !isEntryExpired(entry, window, now) {
				return true
			}
			shard.removeLocked(entry)
		}
	} else {
		shard.entries = make(map[string]*dedupeEntry)
	}

	for len(shard.entries) >= shard.maxEntries && shard.head != nil {
		shard.removeLocked(shard.head)
	}

	entry := &dedupeEntry{
		key:    value,
		state:  dedupeEntryCommitted,
		seenAt: now,
	}
	shard.pushBackLocked(entry)
	shard.entries[value] = entry
	return false
}

// Len returns the total number of entries currently stored across all shards.
func (c *MemoryDedupeCache) Len() int {
	if c == nil {
		return 0
	}
	c.ensureInit()
	total := 0
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		total += len(shard.entries)
		shard.mu.Unlock()
	}
	return total
}

func fnv1a64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}
