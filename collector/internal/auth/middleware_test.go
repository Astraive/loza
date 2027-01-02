package auth

import (
	"context"
	"encoding/base64"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

// testKeyStore implements KeyStore for testing.
type testKeyStore struct {
	keys map[string]*KeyRecord
}

func (s *testKeyStore) FindByKeyID(_ context.Context, keyID string) (*KeyRecord, error) {
	return s.keys[keyID], nil
}

func newTestStore(serverSecret []byte) *testKeyStore {
	secHash := HashSecret("testsecret", serverSecret)
	pubHash := HashSecret("pubsecret", serverSecret)
	return &testKeyStore{
		keys: map[string]*KeyRecord{
			"ksec1": {
				ID:                   "id_sec1",
				OrgID:                "org_1",
				ProjectID:            "proj_1",
				KeyID:                "ksec1",
				SecretHash:           secHash,
				Kind:                 KeyKindSecret,
				Roles:                []Role{RoleIngestServer},
				AllowedEnvs:          []string{"prod", "staging"},
				AllowedServices:      []string{"checkout-api"},
				MaxPayloadBytes:      262144,
				MaxRequestsPerMinute: 1000,
			},
			"kpub1": {
				ID:                   "id_pub1",
				OrgID:                "org_1",
				ProjectID:            "proj_1",
				KeyID:                "kpub1",
				SecretHash:           pubHash,
				Kind:                 KeyKindPublic,
				Roles:                []Role{RoleIngestPublic},
				AllowedEnvs:          []string{"prod"},
				AllowedOrigins:       []string{"https://app.example.com"},
				MaxPayloadBytes:      65536,
				MaxRequestsPerMinute: 100,
			},
			"krevoked": {
				ID:         "id_revoked",
				KeyID:      "krevoked",
				SecretHash: secHash,
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleIngestServer},
				RevokedAt:  timePtr(time.Now().Add(-1 * time.Hour)),
			},
			"kexpired": {
				ID:         "id_expired",
				KeyID:      "kexpired",
				SecretHash: secHash,
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleIngestServer},
				ExpiresAt:  timePtr(time.Now().Add(-1 * time.Hour)),
			},
		},
	}
}

func timePtr(t time.Time) *time.Time { return &t }

func TestMiddleware_ValidSecretKey(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ac := GetAuthContext(r.Context())
		if ac == nil {
			t.Fatal("expected auth context")
		}
		if ac.OrgID != "org_1" {
			t.Errorf("orgID = %q, want %q", ac.OrgID, "org_1")
		}
		if !ac.HasPermission(PermEventsWrite) {
			t.Error("expected events:write permission")
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_sec_live_ksec1_testsecret")
	req.Header.Set("X-Loza-Env", "prod")
	req.Header.Set("X-Loza-Service", "checkout-api")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestMiddleware_WebSocketSubprotocolTicketAndScope(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	now := time.Now()
	tickets := NewWebSocketTicketStore(30 * time.Second)
	tickets.now = func() time.Time { return now }

	ac := &AuthContext{
		APIKeyID:        "ksec1",
		KeyKind:         KeyKindSecret,
		Roles:           []Role{RoleProjectAdmin},
		Permissions:     ExpandRoles([]Role{RoleProjectAdmin}),
		AllowedEnvs:     []string{"prod"},
		AllowedServices: []string{"checkout-api"},
	}

	handler := Middleware(store, cache, serverSecret,
		WithWebSocketTicketStore(tickets, "default"),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Loza-Env"); got != "prod" {
			t.Errorf("X-Loza-Env = %q, want prod", got)
		}
		if got := r.Header.Get("X-Loza-Service"); got != "checkout-api" {
			t.Errorf("X-Loza-Service = %q, want checkout-api", got)
		}
		gotAC := GetAuthContext(r.Context())
		if gotAC == nil || gotAC.APIKeyID != "ksec1" {
			t.Errorf("unexpected auth context: %+v", gotAC)
		} else {
			if len(gotAC.Roles) != 0 {
				t.Errorf("redeemed Roles = %v, want empty", gotAC.Roles)
			}
			if !gotAC.HasPermission(PermEventsRead) {
				t.Errorf("redeemed context missing %q", PermEventsRead)
			}
			if gotAC.HasPermission(PermProjectAdmin) || gotAC.HasPermission(PermEventsDelete) {
				t.Errorf("redeemed context retained elevated permissions: %v", gotAC.Permissions)
			}
		}
		w.WriteHeader(http.StatusOK)
	}))

	newWSReq := func(target, collector, subproto string) *http.Request {
		req := httptest.NewRequest("GET", target, nil)
		if collector != "" {
			req.SetPathValue("collector", collector)
		}
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Sec-WebSocket-Protocol", "loza.tail.v1, "+subproto)
		return req
	}

	// 1. Long-lived raw API key in Sec-WebSocket-Protocol must be rejected.
	rawKeyProto := WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte("lz_sec_live_ksec1_testsecret"))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, newWSReq("/collectors/orders/ws/tail?environment=prod&service=checkout-api", "orders", rawKeyProto))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("raw API key in subprotocol status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}

	// 2. Valid short-lived ticket succeeds once.
	ticket, _, err := tickets.Issue(ac, "orders", "prod")
	if err != nil {
		t.Fatalf("issue ticket: %v", err)
	}
	ticketProto := WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(ticket))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, newWSReq("/collectors/orders/ws/tail?environment=prod&service=checkout-api", "orders", ticketProto))
	if rec.Code != http.StatusOK {
		t.Fatalf("valid ticket status = %d, want %d", rec.Code, http.StatusOK)
	}

	// 3. Reusing the same ticket is rejected with 401.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, newWSReq("/collectors/orders/ws/tail?environment=prod&service=checkout-api", "orders", ticketProto))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("reused ticket status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}

	// 4. Ticket bound to a different collector is rejected with 401.
	otherCollectorTicket, _, err := tickets.Issue(ac, "payments", "prod")
	if err != nil {
		t.Fatalf("issue other collector ticket: %v", err)
	}
	otherProto := WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(otherCollectorTicket))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, newWSReq("/collectors/orders/ws/tail?environment=prod&service=checkout-api", "orders", otherProto))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("cross-collector ticket status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}

	// 5. Expired ticket is rejected with 401.
	expiringTicket, _, err := tickets.Issue(ac, "orders", "prod")
	if err != nil {
		t.Fatalf("issue expiring ticket: %v", err)
	}
	now = now.Add(31 * time.Second)
	expiringProto := WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(expiringTicket))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, newWSReq("/collectors/orders/ws/tail?environment=prod&service=checkout-api", "orders", expiringProto))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired ticket status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestMiddleware_WebSocketTicketRouteAndMethodRestrictions(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	tickets := NewWebSocketTicketStore(30 * time.Second)
	adminAC := &AuthContext{
		APIKeyID:    "kadmin1",
		KeyKind:     KeyKindSecret,
		Roles:       []Role{RoleProjectAdmin},
		Permissions: ExpandRoles([]Role{RoleProjectAdmin}),
	}

	called := false
	handler := Middleware(store, cache, serverSecret,
		WithWebSocketTicketStore(tickets, "default"),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	disallowed := []struct {
		name   string
		method string
		target string
	}{
		{name: "POST /keys", method: http.MethodPost, target: "/keys"},
		{name: "DELETE /events/evt-1", method: http.MethodDelete, target: "/events/evt-1"},
		{name: "POST /lql/query", method: http.MethodPost, target: "/lql/query"},
		{name: "GET /status", method: http.MethodGet, target: "/status"},
		{name: "GET /tail (SSE)", method: http.MethodGet, target: "/tail"},
		{name: "GET /collectors/orders/status", method: http.MethodGet, target: "/collectors/orders/status"},
		{name: "POST /ws/tail", method: http.MethodPost, target: "/ws/tail"},
		{name: "DELETE /ws/tail", method: http.MethodDelete, target: "/ws/tail"},
		{name: "POST /collectors/orders/ws/tail", method: http.MethodPost, target: "/collectors/orders/ws/tail"},
		{name: "GET /ws/tail/ trailing slash", method: http.MethodGet, target: "/ws/tail/"},
		{name: "GET /collectors//ws/tail empty collector", method: http.MethodGet, target: "/collectors//ws/tail"},
		{name: "GET /collectors/../ws/tail traversal", method: http.MethodGet, target: "/collectors/../ws/tail"},
		{name: "GET /collectors/a/b/ws/tail nested", method: http.MethodGet, target: "/collectors/a/b/ws/tail"},
	}

	for _, tc := range disallowed {
		t.Run(tc.name, func(t *testing.T) {
			called = false
			ticket, _, err := tickets.Issue(adminAC, "default", "")
			if err != nil {
				t.Fatalf("issue ticket: %v", err)
			}
			proto := WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(ticket))
			req := httptest.NewRequest(tc.method, tc.target, nil)
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Sec-WebSocket-Protocol", WebSocketTailProtocol+", "+proto)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("%s %s status = %d, want %d", tc.method, tc.target, rec.Code, http.StatusUnauthorized)
			}
			if called {
				t.Fatalf("%s %s invoked next handler", tc.method, tc.target)
			}
		})
	}
}

func TestMiddleware_ValidBasicAuth(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ac := GetAuthContext(r.Context())
		if ac == nil {
			t.Fatal("expected auth context")
		}
		if ac.APIKeyID != "ksec1" {
			t.Errorf("APIKeyID = %q, want %q", ac.APIKeyID, "ksec1")
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.SetBasicAuth("ksec1", "testsecret")
	req.Header.Set("X-Loza-Env", "prod")
	req.Header.Set("X-Loza-Service", "checkout-api")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestMiddleware_BasicAuthWrongPassword(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.SetBasicAuth("ksec1", "wrong-password")
	req.Header.Set("X-Loza-Env", "prod")
	req.Header.Set("X-Loza-Service", "checkout-api")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestMiddleware_BasicAuthUnknownUsername(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.SetBasicAuth("unknown-user", "testsecret")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestMiddleware_ValidPublicKey(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ac := GetAuthContext(r.Context())
		if ac == nil {
			t.Fatal("expected auth context")
		}
		if ac.KeyKind != KeyKindPublic {
			t.Errorf("keyKind = %q, want %q", ac.KeyKind, KeyKindPublic)
		}
		if !ac.HasPermission(PermEventsWrite) {
			t.Error("expected events:write permission for public key")
		}
		if ac.HasPermission(PermLogsWrite) {
			t.Error("public key should NOT have logs:write")
		}
		if ac.AllowPII {
			t.Error("public key should NOT allow PII")
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_pub_live_kpub1_pubsecret")
	req.Header.Set("X-Loza-Env", "prod")
	req.Header.Set("Origin", "https://app.example.com") // must match AllowedOrigins in test store
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestMiddleware_MissingHeader(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if rec.Header().Get("X-Auth-Failure-Code") != "unauthorized" || rec.Header().Get("X-Auth-Failure-Reason") != "authentication required" {
		t.Errorf("unexpected generic auth failure headers: %#v", rec.Header())
	}
	if got := rec.Body.String(); got != "{\"error\":\"unauthorized\"}\n" {
		t.Errorf("body = %q, want unauthorized JSON", got)
	}
}

func TestMiddleware_InvalidKey(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_sec_live_k_nonexistent_secret")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestMiddleware_RevokedKey(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_sec_live_krevoked_testsecret")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	// X-Auth-Failure-Code is no longer sent to clients (logged server-side only).
}

func TestMiddleware_ExpiredKey(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_sec_live_kexpired_testsecret")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	// X-Auth-Failure-Code is no longer sent to clients (logged server-side only).
}

func TestMiddleware_WrongEnv(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_sec_live_ksec1_testsecret")
	req.Header.Set("X-Loza-Env", "dev") // not in allowed_envs
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	// X-Auth-Failure-Code is no longer sent to clients (logged server-side only).
}

func TestMiddleware_WrongService(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := newTestStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	mw := Middleware(store, cache, serverSecret)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}))

	req := httptest.NewRequest("POST", "/events", nil)
	req.Header.Set("Authorization", "Bearer lz_sec_live_ksec1_testsecret")
	req.Header.Set("X-Loza-Env", "prod")
	req.Header.Set("X-Loza-Service", "wrong-service") // not in allowed_services
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	// X-Auth-Failure-Code is no longer sent to clients (logged server-side only).
}

func TestRequirePermission_Allowed(t *testing.T) {
	handler := RequirePermission(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), PermEventsWrite)

	req := httptest.NewRequest("POST", "/events", nil)
	ac := &AuthContext{
		Permissions: map[Permission]bool{PermEventsWrite: true},
	}
	req = req.WithContext(WithAuthContext(req.Context(), ac))
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestRequirePermission_Denied(t *testing.T) {
	handler := RequirePermission(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}), PermEventsWrite)

	req := httptest.NewRequest("POST", "/events", nil)
	ac := &AuthContext{
		Permissions: map[Permission]bool{PermLogsWrite: true}, // no events:write
	}
	req = req.WithContext(WithAuthContext(req.Context(), ac))
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
}

func TestRequirePermission_NoAuthContext(t *testing.T) {
	handler := RequirePermission(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("handler should not be called")
	}), PermEventsWrite)

	req := httptest.NewRequest("POST", "/events", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusForbidden)
	}
}

func TestMiddleware_PrivateTokenCarriesRBACPermissions(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	token := "lxt_opaque_private_token_for_admin"
	tokenID := TokenLookupID(token, serverSecret)
	store := &testKeyStore{keys: map[string]*KeyRecord{
		tokenID: {
			ID:         tokenID,
			KeyID:      tokenID,
			SecretHash: HashSecret(token, serverSecret),
			Kind:       KeyKindToken,
			Mode:       ModePrivate,
			Roles:      []Role{RoleAdmin},
		},
	}}
	cache := NewMemoryKeyCache(time.Minute, time.Second)
	defer cache.Close()

	handler := Middleware(store, cache, serverSecret)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !GetAuthContext(r.Context()).HasPermission(PermLogsDelete) {
			t.Fatal("admin token must carry logs:delete")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	request := httptest.NewRequest(http.MethodDelete, "/logs/1", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
}

func mustParseCIDR(t *testing.T, s string) *net.IPNet {
	t.Helper()
	_, cidr, err := net.ParseCIDR(s)
	if err != nil {
		t.Fatalf("ParseCIDR(%q): %v", s, err)
	}
	return cidr
}

// TestExtractIP_XRealIPValidatedAndCanonicalized is a regression test for the
// X-Real-IP allowlist bypass: the header must never be returned verbatim. Only
// a valid IP is accepted, in canonical form; malformed values fall back to the
// trusted proxy's own address so the request fails closed.
func TestExtractIP_XRealIPValidatedAndCanonicalized(t *testing.T) {
	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}

	tests := []struct {
		name       string
		remoteAddr string
		xri        string
		want       string
	}{
		{
			name:       "valid X-Real-IP is returned",
			remoteAddr: "10.0.0.1:1234",
			xri:        "203.0.113.5",
			want:       "203.0.113.5",
		},
		{
			name:       "valid X-Real-IP is canonicalized",
			remoteAddr: "10.0.0.1:1234",
			xri:        "2001:0db8:0000:0000:0000:0000:0000:0001",
			want:       "2001:db8::1",
		},
		{
			name:       "whitespace-padded valid IP is trimmed and parsed",
			remoteAddr: "10.0.0.1:1234",
			xri:        "  203.0.113.5  ",
			want:       "203.0.113.5",
		},
		{
			name:       "malformed X-Real-IP falls back to trusted proxy host",
			remoteAddr: "10.0.0.1:1234",
			xri:        "not-an-ip",
			want:       "10.0.0.1",
		},
		{
			name:       "allowed-looking but non-IP X-Real-IP is rejected",
			remoteAddr: "10.0.0.1:1234",
			xri:        "203.0.113.5evil",
			want:       "10.0.0.1",
		},
		{
			name:       "X-Real-IP ignored when peer is not a trusted proxy",
			remoteAddr: "192.0.2.10:1234",
			xri:        "203.0.113.5",
			want:       "192.0.2.10",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.RemoteAddr = tt.remoteAddr
			r.Header.Set("X-Real-IP", tt.xri)

			if got := extractIP(r, trusted); got != tt.want {
				t.Errorf("extractIP() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestKeyRecordClone_DeepCopiesAllFields(t *testing.T) {
	var nilRecord *KeyRecord
	if nilRecord.Clone() != nil {
		t.Fatal("Clone of nil KeyRecord should return nil")
	}

	revokedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	expiresAt := time.Date(2027, 6, 7, 8, 9, 10, 0, time.UTC)
	orig := &KeyRecord{
		ID:         "id-1",
		OrgID:      "org-1",
		ProjectID:  "proj-1",
		KeyID:      "k-1",
		SecretHash: []byte{1, 2, 3, 4},
		Kind:       KeyKindSecret,
		Mode:       ModePrivate,
		Roles:      []Role{RoleIngestServer},
		CollectorGrants: []CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"live"},
			Permissions:  map[Permission]bool{PermEventsWrite: true},
		}},
		AllowedEnvs:          []string{"live"},
		AllowedServices:      []string{"checkout"},
		AllowedOrigins:       []string{"https://app.example"},
		AllowedIPs:           []string{"127.0.0.1/32"},
		MaxPayloadBytes:      1024,
		MaxRequestsPerMinute: 60,
		MaxEventsPerMinute:   600,
		SamplingRate:         0.25,
		AllowPII:             true,
		AllowAttachments:     true,
		RevokedAt:            &revokedAt,
		ExpiresAt:            &expiresAt,
	}

	cloned := orig.Clone()
	if !reflect.DeepEqual(cloned, orig) {
		t.Fatalf("Clone() = %#v, want %#v", cloned, orig)
	}
	if cloned.RevokedAt == orig.RevokedAt {
		t.Fatal("RevokedAt pointer must be deep-copied")
	}
	if cloned.ExpiresAt == orig.ExpiresAt {
		t.Fatal("ExpiresAt pointer must be deep-copied")
	}

	// Mutate every mutable field on orig and confirm cloned is unaffected.
	wantRevokedAt := revokedAt
	wantExpiresAt := expiresAt
	orig.SecretHash[0] = 99
	orig.Roles[0] = RoleAdmin
	orig.CollectorGrants[0].Collector = "collector-b"
	orig.CollectorGrants[0].Environments[0] = "dev"
	orig.CollectorGrants[0].Permissions[PermEventsWrite] = false
	orig.AllowedEnvs[0] = "dev"
	orig.AllowedServices[0] = "other"
	orig.AllowedOrigins[0] = "https://other.example"
	orig.AllowedIPs[0] = "10.0.0.1/32"
	*orig.RevokedAt = wantRevokedAt.Add(time.Hour)
	*orig.ExpiresAt = wantExpiresAt.Add(time.Hour)

	if cloned.SecretHash[0] != 1 {
		t.Fatalf("SecretHash was mutated via original: %v", cloned.SecretHash)
	}
	if cloned.Roles[0] != RoleIngestServer {
		t.Fatalf("Roles was mutated via original: %v", cloned.Roles)
	}
	if cloned.CollectorGrants[0].Collector != "collector-a" ||
		cloned.CollectorGrants[0].Environments[0] != "live" ||
		!cloned.CollectorGrants[0].Permissions[PermEventsWrite] {
		t.Fatalf("CollectorGrants was mutated via original: %#v", cloned.CollectorGrants)
	}
	if cloned.AllowedEnvs[0] != "live" ||
		cloned.AllowedServices[0] != "checkout" ||
		cloned.AllowedOrigins[0] != "https://app.example" ||
		cloned.AllowedIPs[0] != "127.0.0.1/32" {
		t.Fatalf("allowlist slices were mutated via original: %#v", cloned)
	}
	if !cloned.RevokedAt.Equal(wantRevokedAt) {
		t.Fatalf("RevokedAt was mutated via original: got %v, want %v", cloned.RevokedAt, wantRevokedAt)
	}
	if !cloned.ExpiresAt.Equal(wantExpiresAt) {
		t.Fatalf("ExpiresAt was mutated via original: got %v, want %v", cloned.ExpiresAt, wantExpiresAt)
	}
}
