package middleware

import (
	"container/list"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	defaultMaxEntries = 10000
	clientEntryTTL    = 10 * time.Minute
)

type clientLimiter struct {
	key      string
	limiter  *rate.Limiter
	lastSeen time.Time
	elem     *list.Element
}

type RateLimiter struct {
	perAPIKeyRPM   int
	perIPRPM       int
	maxEntries     int
	apiKeys        map[string]*clientLimiter
	apiKeyOrder    *list.List
	ips            map[string]*clientLimiter
	ipOrder        *list.List
	mu             sync.Mutex
	cleanupTick    *time.Ticker
	trustedProxies []*net.IPNet
	stopCh         chan struct{}
	stopOnce       sync.Once
	done           chan struct{}
}

// RateLimiterOption configures the RateLimiter.
type RateLimiterOption func(*RateLimiter)

// WithTrustedProxies sets the list of trusted proxy CIDRs for the rate limiter.
// When set, X-Forwarded-For is trusted from these IPs to determine the real client IP.
func WithTrustedProxies(proxies []*net.IPNet) RateLimiterOption {
	return func(rl *RateLimiter) { rl.trustedProxies = proxies }
}

// WithMaxEntries sets the maximum number of entries retained in each rate-limit
// map (per-API-key and per-IP). Non-positive values are ignored so the default
// cap (10,000 entries) remains in effect.
func WithMaxEntries(maxEntries int) RateLimiterOption {
	return func(rl *RateLimiter) {
		if maxEntries > 0 {
			rl.maxEntries = maxEntries
		}
	}
}

func NewRateLimiter(perAPIKeyRPM, perIPRPM int, opts ...RateLimiterOption) *RateLimiter {
	rl := &RateLimiter{
		perAPIKeyRPM: perAPIKeyRPM,
		perIPRPM:     perIPRPM,
		maxEntries:   defaultMaxEntries,
		apiKeys:      make(map[string]*clientLimiter),
		apiKeyOrder:  list.New(),
		ips:          make(map[string]*clientLimiter),
		ipOrder:      list.New(),
		cleanupTick:  time.NewTicker(5 * time.Minute),
		stopCh:       make(chan struct{}),
		done:         make(chan struct{}),
	}
	for _, o := range opts {
		o(rl)
	}
	go rl.cleanup()
	return rl
}

// Stop stops the background cleanup goroutine and its ticker. It is safe to
// call Stop multiple times and from multiple goroutines; every limiter that
// was created should be stopped when it is no longer needed so its goroutine
// and ticker are released.
func (rl *RateLimiter) Stop() {
	rl.stopOnce.Do(func() {
		rl.cleanupTick.Stop()
		close(rl.stopCh)
	})
}

func (rl *RateLimiter) getAPIKeyLimiter(key string) *rate.Limiter {
	return rl.getOrCreateLimiter(&rl.apiKeys, &rl.apiKeyOrder, key, rl.perAPIKeyRPM)
}

func (rl *RateLimiter) getIPLimiter(ip string) *rate.Limiter {
	return rl.getOrCreateLimiter(&rl.ips, &rl.ipOrder, ip, rl.perIPRPM)
}

func (rl *RateLimiter) getOrCreateLimiter(m *map[string]*clientLimiter, order **list.List, key string, rpm int) *rate.Limiter {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	if *m == nil {
		*m = make(map[string]*clientLimiter)
	}
	if *order == nil {
		*order = list.New()
	}

	now := time.Now()
	if cl, exists := (*m)[key]; exists {
		cl.lastSeen = now
		(*order).MoveToFront(cl.elem)
		return cl.limiter
	}

	maxEntries := rl.maxEntries
	if maxEntries <= 0 {
		maxEntries = defaultMaxEntries
	}

	// Evict expired entries from the tail first, then evict the oldest-seen
	// entry when the map is at capacity.
	cutoff := now.Add(-clientEntryTTL)
	for elem := (*order).Back(); elem != nil; {
		cl := elem.Value.(*clientLimiter)
		if !cl.lastSeen.Before(cutoff) && len(*m) < maxEntries {
			break
		}
		prev := elem.Prev()
		(*order).Remove(elem)
		delete(*m, cl.key)
		elem = prev
	}

	rps := rate.Limit(float64(rpm) / 60.0)
	cl := &clientLimiter{
		key:      key,
		limiter:  rate.NewLimiter(rps, rpm/10+1),
		lastSeen: now,
	}
	cl.elem = (*order).PushFront(cl)
	(*m)[key] = cl
	return cl.limiter
}

func (rl *RateLimiter) evictExpiredLocked(m map[string]*clientLimiter, order *list.List, cutoff time.Time) {
	if order == nil {
		return
	}
	for elem := order.Back(); elem != nil; {
		cl := elem.Value.(*clientLimiter)
		if !cl.lastSeen.Before(cutoff) {
			break
		}
		prev := elem.Prev()
		order.Remove(elem)
		delete(m, cl.key)
		elem = prev
	}
}

func (rl *RateLimiter) cleanup() {
	defer close(rl.done)
	for {
		select {
		case <-rl.cleanupTick.C:
			rl.mu.Lock()
			cutoff := time.Now().Add(-clientEntryTTL)
			rl.evictExpiredLocked(rl.apiKeys, rl.apiKeyOrder, cutoff)
			rl.evictExpiredLocked(rl.ips, rl.ipOrder, cutoff)
			rl.mu.Unlock()
		case <-rl.stopCh:
			return
		}
	}
}

// Allow reports whether a request identified by apiKey and client IP is
// within both the per-API-key and per-IP limits. The HTTP middleware and the
// gRPC interceptors share this method so both transports rate-limit equally.
func (rl *RateLimiter) Allow(apiKey, ip string) bool {
	if apiKey != "" {
		if !rl.getAPIKeyLimiter(apiKey).Allow() {
			return false
		}
	}
	if !rl.getIPLimiter(ip).Allow() {
		return false
	}
	return true
}

// ClientIdentity extracts the canonical authenticated API key name from the
// request context and the real client IP from an HTTP request, matching the
// identity rules used by Middleware. When no authenticated AuthResult is
// present in context, apiKey is empty so unauthenticated callers cannot inject
// arbitrary map keys.
func (rl *RateLimiter) ClientIdentity(r *http.Request) (apiKey, clientIP string) {
	if result := GetAuthResult(r.Context()); result != nil && result.Authorized && result.KeyName != "" {
		apiKey = result.KeyName
	}
	return apiKey, rl.extractClientIP(r)
}

// ExtractClientIP determines the real client IP for r, respecting trusted proxies.
func (rl *RateLimiter) ExtractClientIP(r *http.Request) string {
	return rl.extractClientIP(r)
}

func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiKey, clientIP := rl.ClientIdentity(r)

		// Rate limit by API key and IP — use trusted proxy headers when applicable
		if !rl.Allow(apiKey, clientIP) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, `{"error":"rate limit exceeded","retry_after":1}`, http.StatusTooManyRequests)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// extractClientIP determines the real client IP, respecting trusted proxies.
func (rl *RateLimiter) extractClientIP(r *http.Request) string {
	ipStr, _, _ := net.SplitHostPort(r.RemoteAddr)
	if ipStr == "" {
		ipStr = r.RemoteAddr
	}

	remoteIP := net.ParseIP(ipStr)
	if remoteIP == nil {
		return ipStr
	}

	// Only trust X-Forwarded-For if RemoteAddr is a trusted proxy
	if len(rl.trustedProxies) > 0 && isTrustedProxyIP(remoteIP, rl.trustedProxies) {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			// Proxies append hops to X-Forwarded-For, so the leftmost entries
			// are client-controlled and can be spoofed. Walk right-to-left and
			// use the closest untrusted hop that the trusted proxy actually
			// observed, skipping any intermediate trusted proxy hops.
			parts := strings.Split(xff, ",")
			for i := len(parts) - 1; i >= 0; i-- {
				candidate := net.ParseIP(strings.TrimSpace(parts[i]))
				if candidate == nil || isTrustedProxyIP(candidate, rl.trustedProxies) {
					continue
				}
				return candidate.String()
			}
		}
		if xri := r.Header.Get("X-Real-IP"); xri != "" {
			if ip := net.ParseIP(strings.TrimSpace(xri)); ip != nil {
				return ip.String()
			}
		}
	}

	return ipStr
}

func isTrustedProxyIP(ip net.IP, trusted []*net.IPNet) bool {
	for _, cidr := range trusted {
		if cidr.Contains(ip) {
			return true
		}
	}
	return false
}
