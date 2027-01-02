package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCORSFailClosedByDefault(t *testing.T) {
	handler := CORS([]string{"https://lozana.example.com", "http://localhost:5173", "*"}, false)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	allowed := []string{
		"https://lozana.example.com",
		"http://localhost:5173", // Explicitly listed loopback origin must still work.
	}
	for _, origin := range allowed {
		t.Run("allow "+origin, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/incidents", nil)
			req.Header.Set("Origin", origin)
			req.Header.Set("Access-Control-Request-Method", http.MethodGet)
			req.Header.Set("Access-Control-Request-Headers", "Authorization, Content-Type, X-Request-Id")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("preflight status = %d, want 200", rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != origin {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, origin)
			}
		})
	}

	denied := []string{
		"http://localhost",
		"http://localhost:9999",
		"http://127.0.0.1:4173",
		"http://[::1]:3000",
		"https://evil.example.com",
		"*",
	}
	for _, origin := range denied {
		t.Run("reject "+origin, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/incidents", nil)
			req.Header.Set("Origin", origin)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("origin %q status = %d, want 403", origin, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("origin %q: expected no Access-Control-Allow-Origin header, got %q", origin, got)
			}
		})
	}
}

func TestCORSAllowedAndLoopbackOrigins(t *testing.T) {
	handler := CORS([]string{"https://lozana.example.com", "*"}, true)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	allowed := []string{
		"https://lozana.example.com",
		"http://localhost:5173",
		"http://127.0.0.1:4173",
		"http://[::1]:3000",
	}
	for _, origin := range allowed {
		t.Run("preflight "+origin, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/incidents", nil)
			req.Header.Set("Origin", origin)
			req.Header.Set("Access-Control-Request-Method", http.MethodGet)
			req.Header.Set("Access-Control-Request-Headers", "Authorization, Content-Type, X-Request-Id")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("preflight status = %d, want 200", rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != origin {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, origin)
			}
			if got := rec.Header().Get("Access-Control-Allow-Methods"); got != corsAllowedMethods {
				t.Fatalf("Access-Control-Allow-Methods = %q, want %q", got, corsAllowedMethods)
			}
			if got := rec.Header().Get("Access-Control-Allow-Headers"); got != corsAllowedHeaders {
				t.Fatalf("Access-Control-Allow-Headers = %q, want %q", got, corsAllowedHeaders)
			}
		})
	}

	untrusted := []string{
		"https://evil.example.com",
		"http://localhost:80@evil.com",
		"http://localhost:evil.com",
		"https://localhost:5173",
	}
	for _, origin := range untrusted {
		t.Run("reject "+origin, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/incidents", nil)
			req.Header.Set("Origin", origin)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("untrusted origin status = %d, want 403", rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("expected no Access-Control-Allow-Origin header, got %q", got)
			}
		})
	}
}

func TestCORSNoOriginPassesThrough(t *testing.T) {
	called := false
	handler := CORS(nil, false)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/incidents", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if !called || rec.Code != http.StatusOK {
		t.Fatalf("expected non-browser request to pass through, called=%v status=%d", called, rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected no Access-Control-Allow-Origin header, got %q", got)
	}
}

func TestCORSPreflightMutationMethodsAndHeaders(t *testing.T) {
	handler := CORS([]string{"https://lozana.example.com"}, true)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	for _, method := range []string{
		http.MethodGet,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions,
	} {
		t.Run("allowed origin "+method, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/alerts/monitors/mon-1", nil)
			req.Header.Set("Origin", "http://localhost:3000")
			req.Header.Set("Access-Control-Request-Method", method)
			req.Header.Set("Access-Control-Request-Headers", "Authorization, Content-Type, X-Request-Id, X-API-Key")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("method %s preflight status = %d, want 200", method, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
				t.Fatalf("Access-Control-Allow-Origin = %q, want http://localhost:3000", got)
			}
			if got := rec.Header().Get("Access-Control-Allow-Methods"); got != "GET, POST, PUT, PATCH, DELETE, OPTIONS" {
				t.Fatalf("Access-Control-Allow-Methods = %q, want GET, POST, PUT, PATCH, DELETE, OPTIONS", got)
			}
			if got := rec.Header().Get("Access-Control-Allow-Headers"); got != "Authorization, Content-Type, X-Request-Id, X-API-Key" {
				t.Fatalf("Access-Control-Allow-Headers = %q, want Authorization, Content-Type, X-Request-Id, X-API-Key", got)
			}
		})

		t.Run("unlisted origin "+method, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/alerts/monitors/mon-1", nil)
			req.Header.Set("Origin", "https://untrusted.example.com")
			req.Header.Set("Access-Control-Request-Method", method)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("unlisted origin %s preflight status = %d, want 403", method, rec.Code)
			}
		})
	}

	for _, method := range []string{http.MethodTrace, http.MethodConnect} {
		t.Run("unsupported method "+method, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "/alerts/monitors/mon-1", nil)
			req.Header.Set("Origin", "https://lozana.example.com")
			req.Header.Set("Access-Control-Request-Method", method)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("unsupported method %s preflight status = %d, want 405", method, rec.Code)
			}
		})
	}
}
