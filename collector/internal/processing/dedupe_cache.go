package processing

import (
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

type dedupeEntry struct {
	key    string
	seenAt time.Time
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
	initOnce sync.Once
	shards   []dedupeShard
	now      func() time.Time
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

// Seen reports whether value is currently present and unexpired within window
// without recording value if absent.
func (c *MemoryDedupeCache) Seen(value string, window time.Duration) bool {
	if c == nil || strings.TrimSpace(value) == "" || window <= 0 {
		return false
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

	if shard.entries == nil {
		return false
	}
	entry, ok := shard.entries[value]
	if !ok {
		return false
	}
	if now.Sub(entry.seenAt) <= window {
		return true
	}
	shard.removeLocked(entry)
	return false
}

// Add records value with the current timestamp if absent or expired, evicting
// expired head entries and the oldest entry in the shard if at capacity.
// Duplicate hits within window do not extend the entry's TTL.
func (c *MemoryDedupeCache) Add(value string, window time.Duration) {
	if c == nil || strings.TrimSpace(value) == "" || window <= 0 {
		return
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
				return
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
	}
	shard.pushBackLocked(entry)
	shard.entries[value] = entry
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
