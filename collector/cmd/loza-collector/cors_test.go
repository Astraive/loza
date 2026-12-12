package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	serverruntime "github.com/astraive/loza/collector/internal/server"
)

func TestWithCORSPreflightAndSimpleRequests(t *testing.T) {
	const allowedOrigin = "https://console.example.test"

	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	tests := []struct {
		name            string
		cfg             serverruntime.HTTPConfig
		method          string
		origin          string
		wantStatus      int
		wantAllowOrigin string
		wantPreflight   bool
		wantVaryOrigin  bool
	}{
		{
			name:            "preflight allowed explicit origin returns 204 with CORS headers",
			cfg:             serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:          http.MethodOptions,
			origin:          allowedOrigin,
			wantStatus:      http.StatusNoContent,
			wantAllowOrigin: allowedOrigin,
			wantPreflight:   true,
			wantVaryOrigin:  true,
		},
		{
			name:            "simple GET allowed explicit origin echoes origin",
			cfg:             serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:          http.MethodGet,
			origin:          allowedOrigin,
			wantStatus:      http.StatusOK,
			wantAllowOrigin: allowedOrigin,
			wantVaryOrigin:  true,
		},
		{
			name:            "preflight loopback origin allowed in dev mode",
			cfg:             serverruntime.HTTPConfig{DevAllowLocalhostOrigins: true},
			method:          http.MethodOptions,
			origin:          "http://localhost:3000",
			wantStatus:      http.StatusNoContent,
			wantAllowOrigin: "http://localhost:3000",
			wantPreflight:   true,
			wantVaryOrigin:  true,
		},
		{
			name:            "simple GET loopback 127.0.0.1 allowed in dev mode",
			cfg:             serverruntime.HTTPConfig{DevAllowLocalhostOrigins: true},
			method:          http.MethodGet,
			origin:          "http://127.0.0.1:8080",
			wantStatus:      http.StatusOK,
			wantAllowOrigin: "http://127.0.0.1:8080",
			wantVaryOrigin:  true,
		},
		{
			name:           "preflight loopback origin rejected when dev_allow_localhost_origins is false",
			cfg:            serverruntime.HTTPConfig{DevAllowLocalhostOrigins: false},
			method:         http.MethodOptions,
			origin:         "http://localhost:3000",
			wantStatus:     http.StatusForbidden,
			wantVaryOrigin: true,
		},
		{
			name:           "preflight unlisted origin rejected with 403 and no allow-origin",
			cfg:            serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:         http.MethodOptions,
			origin:         "https://evil.example",
			wantStatus:     http.StatusForbidden,
			wantVaryOrigin: true,
		},
		{
			name:           "simple GET unlisted origin omits allow-origin",
			cfg:            serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:         http.MethodGet,
			origin:         "https://evil.example",
			wantStatus:     http.StatusOK,
			wantVaryOrigin: true,
		},
		{
			name:           "wildcard entry in AllowedOrigins is ignored and never emitted",
			cfg:            serverruntime.HTTPConfig{AllowedOrigins: []string{"*"}},
			method:         http.MethodOptions,
			origin:         "https://any.example",
			wantStatus:     http.StatusForbidden,
			wantVaryOrigin: true,
		},
		{
			name:       "request without Origin passes through unchanged",
			cfg:        serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:     http.MethodGet,
			origin:     "",
			wantStatus: http.StatusOK,
		},
	}

	requiredHeaders := []string{
		"Authorization",
		"Content-Type",
		"X-API-Key",
		"X-Request-Id",
		"X-Loza-Env",
		"X-Loza-Collector",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := withSecurityHeaders(withCORS(tt.cfg, withResponseCompression(mux)))
			req := httptest.NewRequest(tt.method, "/status", nil)
			if tt.origin != "" {
				req.Header.Set("Origin", tt.origin)
			}
			if tt.method == http.MethodOptions {
				req.Header.Set("Access-Control-Request-Method", http.MethodGet)
				req.Header.Set("Access-Control-Request-Headers", "Authorization, X-Request-Id")
			}

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rr.Code, tt.wantStatus)
			}

			gotOrigin := rr.Header().Get("Access-Control-Allow-Origin")
			if gotOrigin == "*" {
				t.Fatal("Access-Control-Allow-Origin must never be *")
			}
			if gotOrigin != tt.wantAllowOrigin {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", gotOrigin, tt.wantAllowOrigin)
			}

			hasVaryOrigin := false
			for _, v := range rr.Header().Values("Vary") {
				for _, part := range strings.Split(v, ",") {
					if strings.EqualFold(strings.TrimSpace(part), "Origin") {
						hasVaryOrigin = true
					}
				}
			}
			if hasVaryOrigin != tt.wantVaryOrigin {
				t.Fatalf("Vary contains Origin = %v (headers: %v), want %v", hasVaryOrigin, rr.Header().Values("Vary"), tt.wantVaryOrigin)
			}

			if tt.wantPreflight {
				allowMethods := rr.Header().Get("Access-Control-Allow-Methods")
				if allowMethods == "" || !strings.Contains(allowMethods, "GET") || !strings.Contains(allowMethods, "POST") || !strings.Contains(allowMethods, "OPTIONS") {
					t.Fatalf("Access-Control-Allow-Methods = %q, want methods including GET, POST, OPTIONS", allowMethods)
				}
				allowHeaders := rr.Header().Get("Access-Control-Allow-Headers")
				for _, h := range requiredHeaders {
					if !strings.Contains(allowHeaders, h) {
						t.Fatalf("Access-Control-Allow-Headers = %q, missing %q", allowHeaders, h)
					}
				}
			} else if rr.Header().Get("Access-Control-Allow-Headers") != "" {
				t.Fatalf("unexpected Access-Control-Allow-Headers on non-preflight/rejected response: %q", rr.Header().Get("Access-Control-Allow-Headers"))
			}
		})
	}
}
