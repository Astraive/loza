package middleware

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type clientLimiter struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

type RateLimiter struct {
	perAPIKeyRPM   int
	perIPRPM       int
	apiKeys        map[string]*clientLimiter
	ips            map[string]*clientLimiter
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

func NewRateLimiter(perAPIKeyRPM, perIPRPM int, opts ...RateLimiterOption) *RateLimiter {
	rl := &RateLimiter{
		perAPIKeyRPM: perAPIKeyRPM,
		perIPRPM:     perIPRPM,
		apiKeys:      make(map[string]*clientLimiter),
		ips:          make(map[string]*clientLimiter),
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
	rl.mu.Lock()
	defer rl.mu.Unlock()

	cl, exists := rl.apiKeys[key]
	if !exists {
		rps := rate.Limit(float64(rl.perAPIKeyRPM) / 60.0)
		cl = &clientLimiter{
			limiter:  rate.NewLimiter(rps, rl.perAPIKeyRPM/10+1),
			lastSeen: time.Now(),
		}
		rl.apiKeys[key] = cl
	}
	cl.lastSeen = time.Now()
	return cl.limiter
}

func (rl *RateLimiter) getIPLimiter(ip string) *rate.Limiter {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	cl, exists := rl.ips[ip]
	if !exists {
		rps := rate.Limit(float64(rl.perIPRPM) / 60.0)
		cl = &clientLimiter{
			limiter:  rate.NewLimiter(rps, rl.perIPRPM/10+1),
			lastSeen: time.Now(),
		}
		rl.ips[ip] = cl
	}
	cl.lastSeen = time.Now()
	return cl.limiter
}

func (rl *RateLimiter) cleanup() {
	defer close(rl.done)
	for {
		select {
		case <-rl.cleanupTick.C:
			rl.mu.Lock()
			cutoff := time.Now().Add(-10 * time.Minute)
			for key, cl := range rl.apiKeys {
				if cl.lastSeen.Before(cutoff) {
					delete(rl.apiKeys, key)
				}
			}
			for ip, cl := range rl.ips {
				if cl.lastSeen.Before(cutoff) {
					delete(rl.ips, ip)
				}
			}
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

// ClientIdentity extracts the rate-limiting API key and real client IP from an
// HTTP request, matching the identity rules used by Middleware.
func (rl *RateLimiter) ClientIdentity(r *http.Request) (apiKey, clientIP string) {
	apiKey = r.Header.Get("X-API-Key")
	if apiKey == "" {
		apiKey = r.Header.Get("Authorization")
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
