package main

import (
	"net/http"
	"net/url"
	"strings"
)

const (
	corsAllowedMethods = "GET, POST, PUT, PATCH, DELETE, OPTIONS"
	corsAllowedHeaders = "Authorization, X-Loza-Env, X-Loza-Service, Content-Type, X-Request-Id, X-API-Key"
	corsMaxAgeSeconds  = "600"
)

// withCORS enforces cross-origin access policy using the configured
// AllowedOrigins and DevAllowLocalhostOrigins settings. Requests without an
// Origin header are passed through unchanged. Cross-origin requests from
// unlisted origins are rejected with 403 Forbidden. Allowed OPTIONS preflight
// requests are answered with 204 No Content before reaching authentication.
func withCORS(next http.Handler, allowedOrigins []string, allowLocalhost bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Add("Vary", "Origin")
		if !isAllowedCORSOrigin(origin, allowedOrigins, allowLocalhost) {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "origin_not_allowed"})
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", corsAllowedMethods)
		w.Header().Set("Access-Control-Allow-Headers", corsAllowedHeaders)

		if r.Method == http.MethodOptions {
			w.Header().Add("Vary", "Access-Control-Request-Method")
			w.Header().Add("Vary", "Access-Control-Request-Headers")
			w.Header().Set("Access-Control-Max-Age", corsMaxAgeSeconds)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func isAllowedCORSOrigin(origin string, allowedOrigins []string, allowLocalhost bool) bool {
	for _, allowed := range allowedOrigins {
		if origin == allowed {
			return true
		}
	}
	if !allowLocalhost {
		return false
	}
	return isLocalhostCORSOrigin(origin)
}

func isLocalhostCORSOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || !strings.EqualFold(u.Scheme, "http") || u.User != nil {
		return false
	}
	switch u.Hostname() {
	case "localhost", "127.0.0.1", "::1":
		return true
	default:
		return false
	}
}
