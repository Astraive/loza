package middleware

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	corsAllowedMethods = "GET, POST, PUT, PATCH, DELETE, OPTIONS"
	corsAllowedHeaders = "Authorization, Content-Type, X-Request-Id, X-API-Key"
)

// IsDevelopmentLoopbackOrigin reports whether origin is a plain http Origin for
// a loopback host, optionally followed by a numeric port. The origin is parsed
// instead of prefix-matched so that crafted values such as
// "http://localhost:80@evil.com" (userinfo) or "http://localhost:evil.com"
// (non-numeric port) cannot bypass the allowlist.
func IsDevelopmentLoopbackOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || !strings.EqualFold(u.Scheme, "http") || u.User != nil ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}

	host := strings.ToLower(u.Hostname())
	if host != "localhost" && host != "127.0.0.1" && host != "::1" {
		return false
	}

	if port := u.Port(); port != "" {
		if _, err := strconv.Atoi(port); err != nil {
			return false
		}
	}
	return true
}

// IsAllowedOrigin reports whether origin is explicitly listed in allowedOrigins
// (ignoring wildcard "*") or, when allowLocalhost is true, is a validated
// development loopback origin.
func IsAllowedOrigin(origin string, allowedOrigins []string, allowLocalhost bool) bool {
	if origin == "" || origin == "*" {
		return false
	}
	for _, allowed := range allowedOrigins {
		allowed = strings.TrimSpace(allowed)
		if allowed == "" || allowed == "*" {
			continue
		}
		if origin == allowed {
			return true
		}
	}
	if !allowLocalhost {
		return false
	}
	return IsDevelopmentLoopbackOrigin(origin)
}

func isAllowedCORSRequestMethod(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case "", http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return true
	default:
		return false
	}
}

// CORS returns HTTP middleware enforcing an explicit origin allowlist and, when
// allowLocalhost is true, validated development loopback origins. Untrusted
// cross-origin requests are rejected with 403 Forbidden and wildcard origins
// are never echoed.
func CORS(allowedOrigins []string, allowLocalhost bool) func(http.Handler) http.Handler {
	origins := make([]string, len(allowedOrigins))
	copy(origins, allowedOrigins)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("Vary", "Origin")

			origin := r.Header.Get("Origin")
			if origin == "" {
				next.ServeHTTP(w, r)
				return
			}

			if !IsAllowedOrigin(origin, origins, allowLocalhost) {
				http.Error(w, "origin not allowed", http.StatusForbidden)
				return
			}

			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Methods", corsAllowedMethods)
			w.Header().Set("Access-Control-Allow-Headers", corsAllowedHeaders)

			if r.Method == http.MethodOptions {
				w.Header().Add("Vary", "Access-Control-Request-Method")
				w.Header().Add("Vary", "Access-Control-Request-Headers")
				if !isAllowedCORSRequestMethod(r.Header.Get("Access-Control-Request-Method")) {
					http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
					return
				}
				w.WriteHeader(http.StatusOK)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
