package middleware

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
)

func mustCIDR(t *testing.T, s string) *net.IPNet {
	t.Helper()
	_, cidr, err := net.ParseCIDR(s)
	if err != nil {
		t.Fatalf("ParseCIDR(%q): %v", s, err)
	}
	return cidr
}

func TestExtractClientIPUsesRightmostUntrustedForwardedHop(t *testing.T) {
	trusted := []*net.IPNet{mustCIDR(t, "10.0.0.0/8")}
	rl := NewRateLimiter(100, 100, WithTrustedProxies(trusted))

	tests := []struct {
		name       string
		remoteAddr string
		xff        string
		realIP     string
		want       string
	}{
		{
			name:       "spoofed leftmost entry is ignored",
			remoteAddr: "10.0.0.5:1234",
			xff:        "1.2.3.4, 198.51.100.20",
			want:       "198.51.100.20",
		},
		{
			name:       "rightmost trusted proxy hop is skipped",
			remoteAddr: "10.0.0.5:1234",
			xff:        "1.2.3.4, 198.51.100.20, 10.1.2.3",
			want:       "198.51.100.20",
		},
		{
			name:       "invalid rightmost entry is skipped",
			remoteAddr: "10.0.0.5:1234",
			xff:        "198.51.100.20, not-an-ip",
			want:       "198.51.100.20",
		},
		{
			name:       "real client ip header is canonicalized",
			remoteAddr: "10.0.0.5:1234",
			xff:        "1.2.3.4, 2001:0db8::1",
			want:       "2001:db8::1",
		},
		{
			name:       "only trusted hops falls back to x-real-ip",
			remoteAddr: "10.0.0.5:1234",
			xff:        "10.1.1.1, 10.2.2.2",
			realIP:     " 203.0.113.7 ",
			want:       "203.0.113.7",
		},
		{
			name:       "only trusted hops falls back to remote address",
			remoteAddr: "10.0.0.5:1234",
			xff:        "10.1.1.1, 10.2.2.2",
			want:       "10.0.0.5",
		},
		{
			name:       "xff ignored from untrusted peer",
			remoteAddr: "203.0.113.9:5555",
			xff:        "1.2.3.4, 198.51.100.20",
			want:       "203.0.113.9",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = tt.remoteAddr
			if tt.xff != "" {
				req.Header.Set("X-Forwarded-For", tt.xff)
			}
			if tt.realIP != "" {
				req.Header.Set("X-Real-IP", tt.realIP)
			}
			if got := rl.extractClientIP(req); got != tt.want {
				t.Fatalf("extractClientIP() = %q, want %q", got, tt.want)
			}
		})
	}

	noProxies := NewRateLimiter(100, 100)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "10.0.0.5:1234"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")
	if got := noProxies.extractClientIP(req); got != "10.0.0.5" {
		t.Fatalf("xff must be ignored when no trusted proxies are configured, got %q", got)
	}
}

func TestRateLimiterMiddlewareIgnoresSpoofedXFFForPerIPLimit(t *testing.T) {
	trusted := []*net.IPNet{mustCIDR(t, "10.0.0.0/8")}
	rl := NewRateLimiter(60, 60, WithTrustedProxies(trusted))
	handler := rl.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Every request comes from the same real client as observed by the trusted
	// proxy (the rightmost XFF hop), but the attacker rotates a fake leftmost
	// entry to try to obtain a fresh per-IP bucket each time.
	const requests = 20
	for i := 0; i < requests; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = "10.0.0.5:1234"
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("192.0.2.%d, 198.51.100.20", i+1))
		handler.ServeHTTP(rec, req)
	}

	rl.mu.Lock()
	buckets := len(rl.ips)
	_, hasRealClient := rl.ips["198.51.100.20"]
	rl.mu.Unlock()
	if buckets != 1 || !hasRealClient {
		t.Fatalf("expected one per-IP bucket keyed by 198.51.100.20, got %d buckets (real client present: %t)", buckets, hasRealClient)
	}

	// The shared bucket is now exhausted: a further request from the same real
	// client is rejected even when it carries another spoofed leftmost entry.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "10.0.0.5:1234"
	req.Header.Set("X-Forwarded-For", "192.0.2.99, 198.51.100.20")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected rate limit rejection for shared client bucket, got %d", rec.Code)
	}
}

func TestRateLimiterStopStopsCleanup(t *testing.T) {
	rl := NewRateLimiter(60, 60)

	rl.Stop()

	select {
	case <-rl.done:
		// Background cleanup goroutine exited.
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup goroutine did not exit after Stop")
	}
}

func TestRateLimiterStopIsIdempotent(t *testing.T) {
	rl := NewRateLimiter(60, 60)

	// Repeated and concurrent Stop calls must not panic or block.
	done := make(chan struct{})
	go func() {
		rl.Stop()
		rl.Stop()
		rl.Stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop blocked when called repeatedly")
	}

	select {
	case <-rl.done:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup goroutine did not exit after Stop")
	}
}

func TestClientIdentityUsesAuthenticatedKeyNameOnly(t *testing.T) {
	rl := NewRateLimiter(60, 60)
	defer rl.Stop()

	t.Run("authenticated context returns canonical KeyName", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/incidents", nil)
		req.RemoteAddr = "198.51.100.10:1234"
		req.Header.Set("X-API-Key", "raw-secret-value")
		req.Header.Set("Authorization", "Bearer raw-secret-value")
		req = req.WithContext(WithAuthResult(req.Context(), &AuthResult{
			Authorized: true,
			KeyName:    "reader-key",
			Role:       "reader",
		}))

		key, ip := rl.ClientIdentity(req)
		if key != "reader-key" {
			t.Fatalf("ClientIdentity() key = %q, want %q", key, "reader-key")
		}
		if ip != "198.51.100.10" {
			t.Fatalf("ClientIdentity() ip = %q, want %q", ip, "198.51.100.10")
		}
	})

	t.Run("unauthenticated request ignores raw headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/incidents", nil)
		req.RemoteAddr = "198.51.100.10:1234"
		req.Header.Set("X-API-Key", "forged-key")
		req.Header.Set("Authorization", "Bearer forged-token")

		key, _ := rl.ClientIdentity(req)
		if key != "" {
			t.Fatalf("ClientIdentity() key = %q, want empty string", key)
		}
	})

	t.Run("unauthorized AuthResult returns empty key", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/incidents", nil)
		req.RemoteAddr = "198.51.100.10:1234"
		req.Header.Set("X-API-Key", "forged-key")
		req = req.WithContext(WithAuthResult(req.Context(), &AuthResult{
			Authorized: false,
			KeyName:    "reader-key",
		}))

		key, _ := rl.ClientIdentity(req)
		if key != "" {
			t.Fatalf("ClientIdentity() key = %q, want empty string", key)
		}
	})
}

func TestRateLimiterCanonicalizesAuthHeaderVariants(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{
			{Name: "reader-key", Key: "test-reader-key-1234", Role: "reader"},
		},
	})
	rl := NewRateLimiter(1, 1000)
	defer rl.Stop()

	handler := auth.Middleware(rl.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	variants := []struct {
		name       string
		headerName string
		headerVal  string
		wantCode   int
	}{
		{name: "standard bearer first request", headerName: "Authorization", headerVal: "Bearer test-reader-key-1234", wantCode: http.StatusOK},
		{name: "standard bearer second request", headerName: "Authorization", headerVal: "Bearer test-reader-key-1234", wantCode: http.StatusTooManyRequests},
		{name: "lowercase bearer double space", headerName: "Authorization", headerVal: "bearer  test-reader-key-1234", wantCode: http.StatusTooManyRequests},
		{name: "mixed bearer triple space", headerName: "Authorization", headerVal: "Bearer   test-reader-key-1234", wantCode: http.StatusTooManyRequests},
		{name: "uppercase bearer quad space", headerName: "Authorization", headerVal: "BEARER    test-reader-key-1234", wantCode: http.StatusTooManyRequests},
		{name: "x-api-key header", headerName: "X-API-Key", headerVal: "test-reader-key-1234", wantCode: http.StatusTooManyRequests},
	}

	for _, tc := range variants {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/incidents", nil)
			req.RemoteAddr = "198.51.100.20:54321"
			req.Header.Set(tc.headerName, tc.headerVal)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantCode)
			}
		})
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()
	if len(rl.apiKeys) != 1 {
		t.Fatalf("expected 1 canonical API key bucket, got %d", len(rl.apiKeys))
	}
	if _, ok := rl.apiKeys["reader-key"]; !ok {
		t.Fatalf("expected bucket keyed by canonical KeyName %q", "reader-key")
	}
	if _, hasRaw := rl.apiKeys["test-reader-key-1234"]; hasRaw {
		t.Fatal("raw API key secret must not be stored in rl.apiKeys")
	}
}

func TestRateLimiterUnauthenticatedIgnoresRawAuthHeaders(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{Enabled: false})
	rl := NewRateLimiter(1, 1000)
	defer rl.Stop()

	handler := auth.Middleware(rl.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))

	for i := range 5 {
		req := httptest.NewRequest(http.MethodGet, "/incidents", nil)
		req.RemoteAddr = "198.51.100.30:40000"
		req.Header.Set("X-API-Key", fmt.Sprintf("arbitrary-key-%d", i))
		req.Header.Set("Authorization", fmt.Sprintf("Bearer arbitrary-token-%d", i))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want %d", i, rec.Code, http.StatusOK)
		}
	}

	rl.mu.Lock()
	apiKeyCount := len(rl.apiKeys)
	ipCount := len(rl.ips)
	rl.mu.Unlock()
	if apiKeyCount != 0 {
		t.Fatalf("expected rl.apiKeys to remain empty when auth is disabled, got %d entries", apiKeyCount)
	}
	if ipCount != 1 {
		t.Fatalf("expected 1 per-IP entry, got %d", ipCount)
	}
}

func TestRateLimiterBoundsMapSizesAndEvictsOldest(t *testing.T) {
	rl := NewRateLimiter(1000, 1000, WithMaxEntries(3))
	defer rl.Stop()

	for i := range 10 {
		key := fmt.Sprintf("key-%d", i)
		ip := fmt.Sprintf("198.51.100.%d", i+1)
		if !rl.Allow(key, ip) {
			t.Fatalf("Allow(%q, %q) unexpectedly rejected", key, ip)
		}
		rl.mu.Lock()
		apiKeyLen := len(rl.apiKeys)
		ipLen := len(rl.ips)
		rl.mu.Unlock()
		if apiKeyLen > 3 {
			t.Fatalf("len(rl.apiKeys) = %d, exceeds cap 3", apiKeyLen)
		}
		if ipLen > 3 {
			t.Fatalf("len(rl.ips) = %d, exceeds cap 3", ipLen)
		}
	}

	// Verify LRU eviction order: populate a, b, c; touch a; insert d -> b is evicted.
	lruRL := NewRateLimiter(1000, 1000, WithMaxEntries(3))
	defer lruRL.Stop()
	lruRL.Allow("key-a", "10.0.0.1")
	lruRL.Allow("key-b", "10.0.0.2")
	lruRL.Allow("key-c", "10.0.0.3")
	lruRL.Allow("key-a", "10.0.0.1") // refresh key-a and 10.0.0.1
	lruRL.Allow("key-d", "10.0.0.4")

	lruRL.mu.Lock()
	_, hasA := lruRL.apiKeys["key-a"]
	_, hasB := lruRL.apiKeys["key-b"]
	_, hasC := lruRL.apiKeys["key-c"]
	_, hasD := lruRL.apiKeys["key-d"]
	_, hasIP1 := lruRL.ips["10.0.0.1"]
	_, hasIP2 := lruRL.ips["10.0.0.2"]
	lruRL.mu.Unlock()
	if !hasA || hasB || !hasC || !hasD {
		t.Fatalf("unexpected apiKeys LRU state: a=%t b=%t c=%t d=%t (want a,c,d)", hasA, hasB, hasC, hasD)
	}
	if !hasIP1 || hasIP2 {
		t.Fatalf("unexpected ips LRU state: 10.0.0.1=%t 10.0.0.2=%t", hasIP1, hasIP2)
	}

	// Verify expired entries are evicted on insert even when below capacity.
	lruRL.mu.Lock()
	lruRL.apiKeys["key-c"].lastSeen = time.Now().Add(-20 * time.Minute)
	lruRL.mu.Unlock()
	lruRL.Allow("key-e", "10.0.0.5")

	lruRL.mu.Lock()
	_, hasC = lruRL.apiKeys["key-c"]
	_, hasE := lruRL.apiKeys["key-e"]
	apiLen := len(lruRL.apiKeys)
	lruRL.mu.Unlock()
	if hasC || !hasE || apiLen > 3 {
		t.Fatalf("expected expired key-c evicted and key-e inserted within cap: hasC=%t hasE=%t len=%d", hasC, hasE, apiLen)
	}

	// Non-positive WithMaxEntries values fall back to defaultMaxEntries.
	defRL := NewRateLimiter(60, 60, WithMaxEntries(0), WithMaxEntries(-5))
	defer defRL.Stop()
	if defRL.maxEntries != defaultMaxEntries {
		t.Fatalf("maxEntries = %d, want default %d", defRL.maxEntries, defaultMaxEntries)
	}
}
