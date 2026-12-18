package processing

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxDedupeEntries caps the in-memory dedupe cache to prevent unbounded growth.
	DefaultMaxDedupeEntries = 100_000

	dedupeShardCount      = 64
	dedupeExpireScanLimit = 16
)

// DedupeReserveStatus describes the outcome of attempting to reserve a dedupe key.
type DedupeReserveStatus uint8

const (
	// DedupeReserved indicates the caller acquired a new in-flight reservation.
	DedupeReserved DedupeReserveStatus = iota
	// DedupeCommitted indicates the key was already durably committed within the window.
	DedupeCommitted
	// DedupeInFlight indicates another delivery attempt holds an uncommitted reservation.
	DedupeInFlight
)

type dedupeEntryState uint8

const (
	dedupeStatePending dedupeEntryState = iota + 1
	dedupeStateCommitted
)

type dedupeEntry struct {
	key    string
	seenAt time.Time
	state  dedupeEntryState
	token  uint64
	prev   *dedupeEntry
	next   *dedupeEntry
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

func (s *dedupeShard) removeLocked(e *dedupeEntry) {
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
	delete(s.entries, e.key)
}

// MemoryDedupeCache is a thread-safe, sharded, bounded in-memory deduplication
// cache with insertion-ordered oldest-first eviction and exact TTL checks.
type MemoryDedupeCache struct {
	initOnce  sync.Once
	shards    []dedupeShard
	now       func() time.Time
	nextToken atomic.Uint64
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

	shardIdx := fnv1a64(value) % uint64(len(c.shards))
	shard := &c.shards[shardIdx]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	now := c.now()

	// Pop expired entries from the front (oldest) up to a bounded step limit.
	for steps := 0; steps < dedupeExpireScanLimit && shard.head != nil; steps++ {
		if now.Sub(shard.head.seenAt) <= window {
			break
		}
		shard.removeLocked(shard.head)
	}

	if shard.entries != nil {
		if entry, ok := shard.entries[value]; ok {
			if now.Sub(entry.seenAt) <= window {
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
		seenAt: now,
		state:  dedupeStateCommitted,
	}
	shard.pushBackLocked(entry)
	shard.entries[value] = entry
	return false
}

// Reserve attempts to acquire an in-flight dedupe reservation for value within
// window. It returns:
//   - (token, DedupeReserved) when the caller acquired a fresh pending reservation,
//   - (0, DedupeCommitted) when value was already durably committed within window,
//   - (0, DedupeInFlight) when another attempt holds an uncommitted reservation.
func (c *MemoryDedupeCache) Reserve(value string, window time.Duration) (uint64, DedupeReserveStatus) {
	if c == nil || strings.TrimSpace(value) == "" || window <= 0 {
		return 0, DedupeReserved
	}
	c.ensureInit()

	shardIdx := fnv1a64(value) % uint64(len(c.shards))
	shard := &c.shards[shardIdx]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	now := c.now()

	for steps := 0; steps < dedupeExpireScanLimit && shard.head != nil; steps++ {
		if now.Sub(shard.head.seenAt) <= window {
			break
		}
		shard.removeLocked(shard.head)
	}

	if shard.entries != nil {
		if entry, ok := shard.entries[value]; ok {
			if now.Sub(entry.seenAt) <= window {
				if entry.state == dedupeStatePending {
					return 0, DedupeInFlight
				}
				return 0, DedupeCommitted
			}
			shard.removeLocked(entry)
		}
	} else {
		shard.entries = make(map[string]*dedupeEntry)
	}

	for len(shard.entries) >= shard.maxEntries && shard.head != nil {
		shard.removeLocked(shard.head)
	}

	token := c.nextToken.Add(1)
	entry := &dedupeEntry{
		key:    value,
		seenAt: now,
		state:  dedupeStatePending,
		token:  token,
	}
	shard.pushBackLocked(entry)
	shard.entries[value] = entry
	return token, DedupeReserved
}

// Commit marks the in-flight reservation identified by (value, token) as
// durably committed. It returns false without modifying the cache if the entry
// is missing or owned by a different token.
func (c *MemoryDedupeCache) Commit(value string, token uint64) bool {
	if c == nil || strings.TrimSpace(value) == "" || token == 0 {
		return false
	}
	c.ensureInit()

	shardIdx := fnv1a64(value) % uint64(len(c.shards))
	shard := &c.shards[shardIdx]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	if shard.entries == nil {
		return false
	}
	entry, ok := shard.entries[value]
	if !ok || entry.token != token {
		return false
	}
	entry.state = dedupeStateCommitted
	return true
}

// Release removes the in-flight reservation identified by (value, token) if
// and only if it is still pending and owned by token. Committed entries and
// reservations owned by other callers are never removed.
func (c *MemoryDedupeCache) Release(value string, token uint64) bool {
	if c == nil || strings.TrimSpace(value) == "" || token == 0 {
		return false
	}
	c.ensureInit()

	shardIdx := fnv1a64(value) % uint64(len(c.shards))
	shard := &c.shards[shardIdx]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	if shard.entries == nil {
		return false
	}
	entry, ok := shard.entries[value]
	if !ok || entry.token != token || entry.state != dedupeStatePending {
		return false
	}
	shard.removeLocked(entry)
	return true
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
