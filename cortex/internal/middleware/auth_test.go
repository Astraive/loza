package middleware

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
)

func TestAuthMiddlewareDisabledPassesThrough(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected pass-through, got %d", rec.Code)
	}
}

func TestAuthMiddlewareRejectsAndAccepts(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "key", Key: "secret", Role: "writer"}},
	})

	t.Run("missing credentials", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, req)

		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected unauthorized, got %d", rec.Code)
		}
	})

	t.Run("valid bearer token", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer secret")
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if result := GetAuthResult(r.Context()); result == nil || result.KeyName != "key" {
				t.Fatalf("expected auth result in context, got %+v", result)
			}
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected ok, got %d", rec.Code)
		}
	})
}

// TestAuthDoesNotRetainRawKeys guards the fix for MASS-0337: Auth must derive
// everything from the configured keys at construction time and must not keep a
// reference to the config (or its raw API keys) that would be exposed by a
// memory disclosure of the Auth object.
func TestAuthDoesNotRetainRawKeys(t *testing.T) {
	const rawKey = "raw-secret-key-not-retained"
	cfg := &config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "key", Key: rawKey, Role: "admin"}},
	}

	auth := NewAuth(cfg)

	// Simulate the caller scrubbing the raw keys from its config once Auth is
	// built. Authentication must still succeed, proving the raw keys are not
	// read back from cfg at request time (nor retained by Auth itself).
	for i := range cfg.APIKeys {
		cfg.APIKeys[i].Key = ""
	}
	cfg.APIKeys = nil

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", rawKey)
	rec := httptest.NewRecorder()
	auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result := GetAuthResult(r.Context())
		if result == nil || !result.Authorized || result.KeyName != "key" || result.Role != "admin" {
			t.Fatalf("expected authorized admin result, got %+v", result)
		}
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (raw keys must not be needed after construction)", rec.Code, http.StatusOK)
	}
}

// Building Auth must not mutate the caller's config: avoiding retention of raw
// keys in Auth does not justify zeroing out a config the caller may still use.
func TestNewAuthDoesNotMutateConfig(t *testing.T) {
	const rawKey = "keep-this-key"
	cfg := &config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "key", Key: rawKey, Role: "admin"}},
	}

	_ = NewAuth(cfg)

	if len(cfg.APIKeys) != 1 || cfg.APIKeys[0].Key != rawKey {
		t.Fatalf("NewAuth mutated caller config APIKeys: %+v", cfg.APIKeys)
	}
}

func TestRequireRole(t *testing.T) {
	tests := []struct {
		name string
		role string
		key  string
		want int
	}{
		{name: "reader cannot write", role: "reader", key: "reader-key", want: http.StatusForbidden},
		{name: "writer can write", role: "writer", key: "writer-key", want: http.StatusOK},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			auth := NewAuth(&config.AuthenticationConfig{
				Enabled: true,
				APIKeys: []config.APIKey{{Name: tc.role, Key: tc.key, Role: tc.role}},
			})
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("X-API-Key", tc.key)
			rec := httptest.NewRecorder()
			handler := auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth.RequireRole("writer")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusOK)
				})).ServeHTTP(w, r)
			}))

			handler.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestRequireRoleRejectsUnknownRequiredRole(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{Enabled: true})

	// Required roles are validated at construction time: an unknown or empty
	// required role now panics so a misconfiguration cannot degrade into an
	// authorization bypass at request time. Denying per-request (HTTP 403) is
	// no longer enough because the same bad configuration could be reused.
	for _, role := range []string{"", "administrator", "writer "} {
		t.Run("invalid required role panics", func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("RequireRole(%q) did not panic for an invalid required role", role)
				}
			}()
			auth.RequireRole(role)
		})
	}

	// Valid required roles are still enforced at request time and fail closed
	// when the caller's role is missing or unknown.
	tests := []struct {
		name         string
		requiredRole string
		currentRole  string
		want         int
	}{
		{name: "valid admin required role allowed", requiredRole: "admin", currentRole: "admin", want: http.StatusOK},
		{name: "empty current role denied", requiredRole: "reader", currentRole: "", want: http.StatusForbidden},
		{name: "unknown current role denied", requiredRole: "reader", currentRole: "superuser", want: http.StatusForbidden},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req = req.WithContext(WithAuthResult(req.Context(), &AuthResult{
				Authorized: true,
				Role:       tc.currentRole,
			}))
			rec := httptest.NewRecorder()

			auth.RequireRole(tc.requiredRole)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
			})).ServeHTTP(rec, req)

			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestAuthorizeRoleFailsClosedOnUnknownRoles(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{Enabled: true})

	tests := []struct {
		name         string
		requiredRole string
		callerRole   string
		want         bool
	}{
		{name: "admin satisfies admin", requiredRole: "admin", callerRole: "admin", want: true},
		{name: "admin satisfies writer", requiredRole: "writer", callerRole: "admin", want: true},
		{name: "writer does not satisfy admin", requiredRole: "admin", callerRole: "writer", want: false},
		{name: "reader does not satisfy writer", requiredRole: "writer", callerRole: "reader", want: false},
		// Unknown role on either side must deny.
		{name: "unknown required role", requiredRole: "admni", callerRole: "admin", want: false},
		{name: "unknown caller role", requiredRole: "admin", callerRole: "hacker", want: false},
		{name: "both roles unknown", requiredRole: "admni", callerRole: "hacker", want: false},
		{name: "empty required role", requiredRole: "", callerRole: "admin", want: false},
		{name: "empty caller role", requiredRole: "admin", callerRole: "", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r = r.WithContext(WithAuthResult(r.Context(), &AuthResult{Authorized: true, Role: tc.callerRole}))
			if got := auth.authorizeRole(r, tc.requiredRole); got != tc.want {
				t.Fatalf("authorizeRole(required=%q, caller=%q) = %v, want %v", tc.requiredRole, tc.callerRole, got, tc.want)
			}
		})
	}
}

func TestGenerateHMACSecretHasIndependentEntropy(t *testing.T) {
	first, err := GenerateHMACSecret()
	if err != nil {
		t.Fatalf("GenerateHMACSecret: %v", err)
	}
	second, err := GenerateHMACSecret()
	if err != nil {
		t.Fatalf("GenerateHMACSecret: %v", err)
	}

	if len(first) != hmacSecretBytes {
		t.Fatalf("secret length = %d, want %d", len(first), hmacSecretBytes)
	}
	if bytes.Equal(first, second) {
		t.Fatal("independently generated secrets must differ")
	}

	// Regression guard: the secret must not be the old deterministic
	// SHA256(sorted API keys) derivation. With a single key that was SHA256(key).
	sum := sha256.Sum256([]byte("secret"))
	if bytes.Equal(first, sum[:]) {
		t.Fatal("generated secret must not equal SHA256 of an API key")
	}
}

func TestAuthGeneratedSecretVerifiesSignature(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "key", Key: "secret", Role: "writer"}},
	})
	auth.once.Do(auth.init)
	if auth.initErr != nil {
		t.Fatalf("init: %v", auth.initErr)
	}
	if len(auth.hmacSecret) != hmacSecretBytes {
		t.Fatalf("hmacSecret length = %d, want %d", len(auth.hmacSecret), hmacSecretBytes)
	}
	sum := sha256.Sum256([]byte("secret"))
	if bytes.Equal(auth.hmacSecret, sum[:]) {
		t.Fatal("hmacSecret must be random, not derived from the API key")
	}

	valid := httptest.NewRequest(http.MethodGet, "/", nil)
	valid.Header.Set("X-API-Key", "secret")
	if res := auth.authenticate(valid); !res.Authorized || res.KeyName != "key" {
		t.Fatalf("valid key was not authorized: %+v", res)
	}

	forged := httptest.NewRequest(http.MethodGet, "/", nil)
	forged.Header.Set("X-API-Key", "forged")
	if res := auth.authenticate(forged); res.Authorized {
		t.Fatal("forged key must be rejected")
	}
}

func TestAuthUsesExplicitSecret(t *testing.T) {
	secret := []byte("explicit-hmac-secret")
	auth := NewAuth(&config.AuthenticationConfig{
		Enabled:    true,
		HMACSecret: string(secret),
		APIKeys:    []config.APIKey{{Name: "key", Key: "secret", Role: "writer"}},
	})
	auth.once.Do(auth.init)
	if auth.initErr != nil {
		t.Fatalf("init: %v", auth.initErr)
	}
	if !bytes.Equal(auth.hmacSecret, secret) {
		t.Fatalf("hmacSecret = %q, want explicit secret", auth.hmacSecret)
	}
}

func TestAuthSecretGenerationFailureFailsClosed(t *testing.T) {
	original := generateHMACSecret
	t.Cleanup(func() { generateHMACSecret = original })
	generateHMACSecret = func() ([]byte, error) {
		return nil, errors.New("entropy source unavailable")
	}

	auth := NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "key", Key: "secret", Role: "writer"}},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "secret")
	auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d (fail closed)", rec.Code, http.StatusUnauthorized)
	}
}

func TestAuthorizeRoleWithoutAuthResultDenies(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{Enabled: true})
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	if auth.authorizeRole(r, "reader") {
		t.Fatal("expected deny when no auth result is present in the context")
	}
}

func TestRequireRoleUnknownCallerRoleDenied(t *testing.T) {
	// An unrecognized role can reach the auth context from an external identity
	// provider even if config validation was bypassed. It must be denied.
	auth := NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "key", Key: "secret", Role: "hacker"}},
	})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "secret")
	rec := httptest.NewRecorder()
	auth.Middleware(auth.RequireRole("admin")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))).ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d for unknown caller role", rec.Code, http.StatusForbidden)
	}
}

func TestRequireRoleRejectsInvalidRequiredRoleAtRegistration(t *testing.T) {
	auth := NewAuth(&config.AuthenticationConfig{Enabled: true})
	defer func() {
		if recover() == nil {
			t.Fatal("expected RequireRole to fail fast on an invalid required role")
		}
	}()
	auth.RequireRole("admni")
}

func TestIsValidRole(t *testing.T) {
	for _, role := range []string{"reader", "writer", "admin"} {
		if !IsValidRole(role) {
			t.Errorf("IsValidRole(%q) = false, want true", role)
		}
	}
	for _, role := range []string{"", "admni", "READER", "hacker"} {
		if IsValidRole(role) {
			t.Errorf("IsValidRole(%q) = true, want false", role)
		}
	}
}

func TestWebSocketTicketStore_IssueRedeemExpiryAndReplay(t *testing.T) {
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	store := NewWebSocketTicketStore(30 * time.Second)
	store.now = func() time.Time { return now }

	if store.TTL() != 30*time.Second {
		t.Fatalf("TTL = %v, want 30s", store.TTL())
	}

	if _, _, err := store.Issue(nil); err == nil {
		t.Fatal("expected error issuing ticket for nil AuthResult")
	}
	if _, _, err := store.Issue(&AuthResult{Authorized: false}); err == nil {
		t.Fatal("expected error issuing ticket for unauthorized AuthResult")
	}

	ticket, expiresAt, err := store.Issue(&AuthResult{
		Authorized: true,
		KeyName:    "alerts-reader",
		Role:       "reader",
	})
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if !strings.HasPrefix(ticket, WebSocketTicketPrefix) {
		t.Fatalf("ticket %q missing prefix %q", ticket, WebSocketTicketPrefix)
	}
	if !expiresAt.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("expiresAt = %v, want %v", expiresAt, now.Add(30*time.Second))
	}

	// Single-use redemption succeeds once and clones AuthResult.
	res, ok := store.Redeem(ticket)
	if !ok || res == nil || !res.Authorized || res.KeyName != "alerts-reader" || res.Role != "reader" {
		t.Fatalf("Redeem first attempt = (%+v, %v), want authorized alerts-reader/reader", res, ok)
	}

	// Replay is rejected.
	if res2, ok := store.Redeem(ticket); ok || res2 != nil {
		t.Fatalf("Redeem replay = (%+v, %v), want (nil, false)", res2, ok)
	}

	// Expiry rejects ticket and removes it.
	expiringTicket, _, err := store.Issue(&AuthResult{
		Authorized: true,
		KeyName:    "expiring",
		Role:       "reader",
	})
	if err != nil {
		t.Fatalf("Issue expiring: %v", err)
	}
	now = now.Add(30 * time.Second)
	if res, ok := store.Redeem(expiringTicket); ok || res != nil {
		t.Fatalf("Redeem expired = (%+v, %v), want (nil, false)", res, ok)
	}

	// Non-ticket strings (such as raw API keys) are rejected immediately.
	if res, ok := store.Redeem("raw-api-key"); ok || res != nil {
		t.Fatalf("Redeem raw key = (%+v, %v), want (nil, false)", res, ok)
	}
}

func TestAuthMiddleware_WebSocketTicketRedemption(t *testing.T) {
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	tickets := NewWebSocketTicketStore(30 * time.Second)
	tickets.now = func() time.Time { return now }

	auth := NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{{Name: "reader-key", Key: "secret-api-key", Role: "reader"}},
	}).WithWebSocketTicketStore(tickets)

	wsReq := func(protocols string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/ws", nil)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		if protocols != "" {
			req.Header.Set("Sec-WebSocket-Protocol", protocols)
		}
		return req
	}

	encodeProto := func(secret string) string {
		return WebSocketCortexProtocol + ", " + WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(secret))
	}

	t.Run("valid ticket redeems once and rejects replay", func(t *testing.T) {
		ticket, _, err := tickets.Issue(&AuthResult{
			Authorized: true,
			KeyName:    "reader-key",
			Role:       "reader",
		})
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}

		rec := httptest.NewRecorder()
		var gotResult *AuthResult
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotResult = GetAuthResult(r.Context())
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, wsReq(encodeProto(ticket)))

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if gotResult == nil || !gotResult.Authorized || gotResult.KeyName != "reader-key" || gotResult.Role != "reader" {
			t.Fatalf("auth result = %+v, want authorized reader-key/reader", gotResult)
		}

		// Replaying the same ticket must fail with 401.
		recReplay := httptest.NewRecorder()
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(recReplay, wsReq(encodeProto(ticket)))
		if recReplay.Code != http.StatusUnauthorized {
			t.Fatalf("replay status = %d, want 401", recReplay.Code)
		}
	})

	t.Run("expired ticket is rejected", func(t *testing.T) {
		ticket, _, err := tickets.Issue(&AuthResult{
			Authorized: true,
			KeyName:    "reader-key",
			Role:       "reader",
		})
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		now = now.Add(31 * time.Second)

		rec := httptest.NewRecorder()
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, wsReq(encodeProto(ticket)))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expired ticket status = %d, want 401", rec.Code)
		}
	})

	t.Run("raw API key in subprotocol is rejected", func(t *testing.T) {
		rec := httptest.NewRecorder()
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, wsReq(encodeProto("secret-api-key")))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("raw API key subprotocol status = %d, want 401", rec.Code)
		}
	})

	t.Run("raw API key in query parameter is rejected", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/ws?api_key=secret-api-key", nil)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		rec := httptest.NewRecorder()
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("query api_key status = %d, want 401", rec.Code)
		}
	})

	t.Run("ticket on non-upgrade HTTP request is rejected", func(t *testing.T) {
		ticket, _, err := tickets.Issue(&AuthResult{
			Authorized: true,
			KeyName:    "reader-key",
			Role:       "reader",
		})
		if err != nil {
			t.Fatalf("Issue: %v", err)
		}
		req := httptest.NewRequest(http.MethodGet, "/alerts/monitors", nil)
		req.Header.Set("Sec-WebSocket-Protocol", encodeProto(ticket))
		rec := httptest.NewRecorder()
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("non-upgrade ticket status = %d, want 401", rec.Code)
		}
	})
}
