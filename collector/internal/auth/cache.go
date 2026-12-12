package auth

import (
	"sync"
	"sync/atomic"
	"time"
)

// defaultMaxCacheEntries caps the number of entries held by a MemoryKeyCache.
// It bounds memory use even when callers cache a miss for every distinct key ID
// submitted by unauthenticated clients.
const defaultMaxCacheEntries = 10000

// Fallback TTLs used when a non-positive value is supplied to NewMemoryKeyCache.
// They mirror the collector's configured defaults (5m cache / 30s negative).
const (
	defaultCacheTTL    = 5 * time.Minute
	defaultNegativeTTL = 30 * time.Second
)

type cacheEntry struct {
	record     *KeyRecord
	expires    time.Time
	negative   bool          // cache miss entry (short TTL)
	lastAccess atomic.Uint64 // monotonic recency sequence updated atomically on read/write
}

// MemoryKeyCache is a bounded, TTL-based in-memory cache for API key lookups.
// When the entry cap is reached, the least recently used entry is evicted on
// insert, so the cache cannot grow without limit from a flood of unknown keys.
type MemoryKeyCache struct {
	entries         map[string]*cacheEntry
	seq             atomic.Uint64
	mu              sync.RWMutex
	defaultTTL      time.Duration
	negativeTTL     time.Duration
	cleanupInterval time.Duration
	maxEntries      int
	stopCleanup     chan struct{}
	closeOnce       sync.Once
	cleanupWG       sync.WaitGroup
}

// NewMemoryKeyCache creates a new cache with the given TTLs and the default
// maximum entry count.
// Positive entries: defaultTTL. Negative entries (misses): negativeTTL.
func NewMemoryKeyCache(defaultTTL, negativeTTL time.Duration) *MemoryKeyCache {
	return NewMemoryKeyCacheWithMaxEntries(defaultTTL, negativeTTL, defaultMaxCacheEntries)
}

// NewMemoryKeyCacheWithMaxEntries creates a new cache with the given TTLs and a
// cap on the number of entries. Inserts beyond maxEntries evict the least
// recently used entry. A maxEntries <= 0 selects the default cap.
// Non-positive TTLs are clamped to safe defaults; in particular this keeps the
// cleanup interval positive so time.NewTicker cannot panic in the cleanup goroutine.
func NewMemoryKeyCacheWithMaxEntries(defaultTTL, negativeTTL time.Duration, maxEntries int) *MemoryKeyCache {
	if maxEntries <= 0 {
		maxEntries = defaultMaxCacheEntries
	}
	if defaultTTL <= 0 {
		defaultTTL = defaultCacheTTL
	}
	if negativeTTL <= 0 {
		negativeTTL = defaultNegativeTTL
	}

	c := &MemoryKeyCache{
		entries:         make(map[string]*cacheEntry),
		defaultTTL:      defaultTTL,
		negativeTTL:     negativeTTL,
		cleanupInterval: defaultTTL,
		maxEntries:      maxEntries,
		stopCleanup:     make(chan struct{}),
	}
	c.cleanupWG.Add(1)
	go c.cleanupLoop()
	return c
}

// Get retrieves a key record from the cache.
// Returns (record, true) on positive hit, (nil, false) on miss or negative cache hit.
func (c *MemoryKeyCache) Get(keyID string) (*KeyRecord, bool) {
	c.mu.RLock()
	entry, ok := c.entries[keyID]
	if !ok || time.Now().After(entry.expires) {
		c.mu.RUnlock()
		return nil, false
	}
	entry.lastAccess.Store(c.seq.Add(1))
	if entry.negative {
		c.mu.RUnlock()
		return nil, false // negative cache hit
	}
	record := entry.record
	c.mu.RUnlock()
	return record, true
}

// Set stores a key record in the cache.
func (c *MemoryKeyCache) Set(keyID string, record *KeyRecord, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if ttl <= 0 {
		ttl = c.defaultTTL
	}
	c.store(keyID, &cacheEntry{
		record:  record,
		expires: time.Now().Add(ttl),
	})
}

// SetNegative stores a negative cache entry (key not found).
func (c *MemoryKeyCache) SetNegative(keyID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.store(keyID, &cacheEntry{
		expires:  time.Now().Add(c.negativeTTL),
		negative: true,
	})
}

// store inserts or replaces an entry and enforces the entry cap. It must be
// called with c.mu held.
func (c *MemoryKeyCache) store(keyID string, entry *cacheEntry) {
	seq := c.seq.Add(1)
	if existing, ok := c.entries[keyID]; ok {
		existing.record = entry.record
		existing.expires = entry.expires
		existing.negative = entry.negative
		existing.lastAccess.Store(seq)
		return
	}

	entry.lastAccess.Store(seq)
	c.entries[keyID] = entry

	for len(c.entries) > c.maxEntries {
		var (
			oldestKey string
			oldestSeq uint64
			found     bool
		)
		for k, e := range c.entries {
			accessSeq := e.lastAccess.Load()
			if !found || accessSeq < oldestSeq {
				oldestKey = k
				oldestSeq = accessSeq
				found = true
			}
		}
		if !found {
			break
		}
		delete(c.entries, oldestKey)
	}
}

// Invalidate removes a key from the cache.
func (c *MemoryKeyCache) Invalidate(keyID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.entries, keyID)
}

// Close stops the background cleanup goroutine and waits for it to exit.
// It is safe to call Close multiple times and from multiple goroutines.
func (c *MemoryKeyCache) Close() {
	c.closeOnce.Do(func() {
		close(c.stopCleanup)
	})
	c.cleanupWG.Wait()
}

func (c *MemoryKeyCache) cleanupLoop() {
	defer c.cleanupWG.Done()
	ticker := time.NewTicker(c.cleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.evictExpired()
		case <-c.stopCleanup:
			return
		}
	}
}

func (c *MemoryKeyCache) evictExpired() {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	for k, v := range c.entries {
		if now.After(v.expires) {
			delete(c.entries, k)
		}
	}
}
