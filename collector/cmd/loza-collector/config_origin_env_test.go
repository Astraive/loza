package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

func TestApplyEnvOverridesOriginSettings(t *testing.T) {
	t.Run("COLLECTOR_ALLOWED_ORIGINS parses CSV and preserves auth enabled", func(t *testing.T) {
		t.Setenv("COLLECTOR_ALLOWED_ORIGINS", "http://127.0.0.1:3000, https://lozana.example.com")
		t.Setenv("COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS", "")

		fc, err := defaultFileConfig()
		if err != nil {
			t.Fatal(err)
		}
		if err := applyEnvOverrides(&fc); err != nil {
			t.Fatalf("applyEnvOverrides: %v", err)
		}
		want := []string{"http://127.0.0.1:3000", "https://lozana.example.com"}
		if !slices.Equal(fc.Identity.AllowedOrigins, want) {
			t.Fatalf("Identity.AllowedOrigins = %#v, want %#v", fc.Identity.AllowedOrigins, want)
		}
		if fc.Collector.Server.HTTP.DevAllowLocalhostOrigins {
			t.Fatal("DevAllowLocalhostOrigins should remain false by default")
		}
		if !fc.Auth.Enabled {
			t.Fatal("Auth.Enabled must remain true when COLLECTOR_ALLOWED_ORIGINS is set")
		}

		cfg := runtimeConfigFromFile(fc)
		if !slices.Equal(cfg.serverConfig.HTTP.AllowedOrigins, want) {
			t.Fatalf("HTTP.AllowedOrigins = %#v, want %#v", cfg.serverConfig.HTTP.AllowedOrigins, want)
		}
		if !cfg.authEnabled {
			t.Fatal("runtime authEnabled must remain true")
		}

		handler := withCORS(cfg.serverConfig.HTTP, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		req := httptest.NewRequest(http.MethodOptions, "/status", nil)
		req.Header.Set("Origin", "http://127.0.0.1:3000")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("OPTIONS /status code = %d, want 204", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://127.0.0.1:3000" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, "http://127.0.0.1:3000")
		}
	})

	t.Run("COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS enables loopback CORS without disabling auth", func(t *testing.T) {
		t.Setenv("COLLECTOR_ALLOWED_ORIGINS", "")
		t.Setenv("COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS", "true")

		fc, err := defaultFileConfig()
		if err != nil {
			t.Fatal(err)
		}
		if err := applyEnvOverrides(&fc); err != nil {
			t.Fatalf("applyEnvOverrides: %v", err)
		}
		if !fc.Collector.Server.HTTP.DevAllowLocalhostOrigins {
			t.Fatal("DevAllowLocalhostOrigins = false, want true")
		}
		if !fc.Auth.Enabled {
			t.Fatal("Auth.Enabled must remain true when COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS=true")
		}

		cfg := runtimeConfigFromFile(fc)
		if !cfg.serverConfig.HTTP.DevAllowLocalhostOrigins {
			t.Fatal("HTTP.DevAllowLocalhostOrigins = false, want true")
		}
		if !cfg.authEnabled {
			t.Fatal("runtime authEnabled must remain true")
		}

		handler := withCORS(cfg.serverConfig.HTTP, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		req := httptest.NewRequest(http.MethodOptions, "/status", nil)
		req.Header.Set("Origin", "http://127.0.0.1:3000")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("OPTIONS /status code = %d, want 204", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://127.0.0.1:3000" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, "http://127.0.0.1:3000")
		}

		// Cross-origin non-loopback requests must still be rejected.
		evilReq := httptest.NewRequest(http.MethodOptions, "/status", nil)
		evilReq.Header.Set("Origin", "https://evil.example")
		evilRec := httptest.NewRecorder()
		handler.ServeHTTP(evilRec, evilReq)
		if evilRec.Code != http.StatusForbidden {
			t.Fatalf("OPTIONS /status from untrusted origin code = %d, want 403", evilRec.Code)
		}
		if got := evilRec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("untrusted origin Access-Control-Allow-Origin = %q, want empty", got)
		}
	})

	t.Run("invalid COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS returns error", func(t *testing.T) {
		t.Setenv("COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS", "not-a-bool")
		fc, err := defaultFileConfig()
		if err != nil {
			t.Fatal(err)
		}
		if err := applyEnvOverrides(&fc); err == nil {
			t.Fatal("expected error for invalid COLLECTOR_DEV_ALLOW_LOCALHOST_ORIGINS")
		}
	})
}
