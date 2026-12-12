package main

import (
	"net/http"
	"strings"

	serverruntime "github.com/astraive/loza/collector/internal/server"
)

const (
	corsAllowedMethods = "GET, POST, PUT, PATCH, DELETE, OPTIONS"
	corsAllowedHeaders = "Authorization, Content-Type, X-API-Key, X-Request-Id, X-Loza-Env, X-Loza-Collector, X-Loza-Service"
)

// withCORS enforces allowlisted CORS headers and handles OPTIONS preflight
// requests before http.ServeMux method dispatch. It never emits
// Access-Control-Allow-Origin: *.
func withCORS(cfg serverruntime.HTTPConfig, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Add("Vary", "Origin")

		if !serverruntime.IsOriginAllowed(origin, cfg.AllowedOrigins, cfg.DevAllowLocalhostOrigins) {
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", origin)
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods", corsAllowedMethods)
			w.Header().Set("Access-Control-Allow-Headers", corsAllowedHeaders)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		next.ServeHTTP(w, r)
	})
}
