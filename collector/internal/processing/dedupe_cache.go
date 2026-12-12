package processing

import (
	"strings"
	"sync"
	"time"
)

// DefaultMaxDedupeEntries is the default maximum number of entries retained by
// an in-memory DedupeCache.
const DefaultMaxDedupeEntries = maxDedupeEntries

// defaultExpiredPruneBudget bounds the number of expired head entries pruned
// lazily per SeenOrAdd call so worst-case latency stays O(1) even after long
// idle periods or dynamic window reductions.
const defaultExpiredPruneBudget = 64

type dedupeEntry struct {
	key    string
	seenAt time.Time
	prev   *dedupeEntry
	next   *dedupeEntry
}

// DedupeCache is a thread-safe, bounded, FIFO-ordered in-memory deduplication
// cache. Lookups, insertions, expired-entry refreshes, and oldest-entry
// evictions all run in O(1) time.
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

// Seen reports whether key is currently present and unexpired within window
// without recording key if absent.
func (c *DedupeCache) Seen(key string, window time.Duration) bool {
	if strings.TrimSpace(key) == "" {
		return false
	}
	return c.SeenAt(key, window, time.Now())
}

// SeenAt is identical to Seen using an explicit timestamp now.
func (c *DedupeCache) SeenAt(key string, window time.Duration, now time.Time) bool {
	if strings.TrimSpace(key) == "" {
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.entries == nil {
		return false
	}

	for pruned := 0; pruned < defaultExpiredPruneBudget && c.head != nil; pruned++ {
		if now.Sub(c.head.seenAt) <= window {
			break
		}
		c.evictEntry(c.head)
	}

	entry, ok := c.entries[key]
	if !ok {
		return false
	}
	if now.Sub(entry.seenAt) <= window {
		return true
	}
	c.evictEntry(entry)
	return false
}

// Add records key as seen at the current time, evicting expired head entries
// (bounded by budget) and the oldest entry if the cache is at capacity.
func (c *DedupeCache) Add(key string, window time.Duration) {
	if strings.TrimSpace(key) == "" {
		return
	}
	c.AddAt(key, window, time.Now())
}

// AddAt is identical to Add using an explicit timestamp now.
func (c *DedupeCache) AddAt(key string, window time.Duration, now time.Time) {
	if strings.TrimSpace(key) == "" {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.entries == nil {
		c.entries = make(map[string]*dedupeEntry)
	}
	if c.maxEntries <= 0 {
		c.maxEntries = DefaultMaxDedupeEntries
	}

	for pruned := 0; pruned < defaultExpiredPruneBudget && c.head != nil; pruned++ {
		if now.Sub(c.head.seenAt) <= window {
			break
		}
		c.evictEntry(c.head)
	}

	if entry, ok := c.entries[key]; ok {
		if now.Sub(entry.seenAt) <= window {
			return
		}
		entry.seenAt = now
		c.moveToBack(entry)
		return
	}

	if len(c.entries) >= c.maxEntries && c.head != nil {
		c.evictEntry(c.head)
	}

	entry := &dedupeEntry{
		key:    key,
		seenAt: now,
	}
	c.pushBack(entry)
	c.entries[key] = entry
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

	if c.entries == nil {
		c.entries = make(map[string]*dedupeEntry)
	}
	if c.maxEntries <= 0 {
		c.maxEntries = DefaultMaxDedupeEntries
	}

	// Lazily prune expired entries from the oldest head with a fixed per-call
	// budget so worst-case work per call remains O(1).
	for pruned := 0; pruned < defaultExpiredPruneBudget && c.head != nil; pruned++ {
		if now.Sub(c.head.seenAt) <= window {
			break
		}
		c.evictEntry(c.head)
	}

	if entry, ok := c.entries[key]; ok {
		if now.Sub(entry.seenAt) <= window {
			return true
		}
		entry.seenAt = now
		c.moveToBack(entry)
		return false
	}

	if len(c.entries) >= c.maxEntries && c.head != nil {
		c.evictEntry(c.head)
	}

	entry := &dedupeEntry{
		key:    key,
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
