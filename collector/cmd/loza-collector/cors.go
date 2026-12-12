package main

import (
	"net/http"
	"net/url"
	"strings"

	serverruntime "github.com/astraive/loza/collector/internal/server"
)

const (
	corsAllowedMethods = "GET, POST, PUT, PATCH, DELETE, OPTIONS"
	corsAllowedHeaders = "Authorization, Content-Type, X-API-Key, X-Request-Id, X-Loza-Env, X-Loza-Collector, X-Loza-Service"
)

func isAllowedCORSOrigin(origin string, allowedOrigins []string, allowLocalhost bool) bool {
	if origin == "" {
		return false
	}
	for _, allowed := range allowedOrigins {
		if origin == allowed {
			return true
		}
	}
	if !allowLocalhost {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil || (!strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https")) || u.User != nil {
		return false
	}
	switch u.Hostname() {
	case "localhost", "127.0.0.1", "::1":
		return true
	default:
		return false
	}
}

// withCORS handles browser CORS headers and OPTIONS preflight requests using
// the collector's configured origin allowlist and localhost development flag.
func withCORS(cfg serverruntime.HTTPConfig, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		allowed := isAllowedCORSOrigin(origin, cfg.AllowedOrigins, cfg.DevAllowLocalhostOrigins)
		if allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", corsAllowedMethods)
			w.Header().Set("Access-Control-Allow-Headers", corsAllowedHeaders)
			w.Header().Set("Access-Control-Max-Age", "600")
		}
		if r.Method == http.MethodOptions {
			if !allowed {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
