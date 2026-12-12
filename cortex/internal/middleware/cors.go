package middleware

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	corsAllowedMethods = "GET, POST, OPTIONS"
	corsAllowedHeaders = "Authorization, Content-Type, X-Request-Id"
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

// IsAllowedOrigin reports whether origin is explicitly permitted by
// allowedOrigins or is a validated loopback development origin. Wildcard "*"
// entries are ignored so credentials and bearer tokens are never exposed to
// arbitrary origins.
func IsAllowedOrigin(origin string, allowedOrigins []string) bool {
	if origin == "" {
		return false
	}
	for _, allowed := range allowedOrigins {
		if allowed == "" || allowed == "*" {
			continue
		}
		if origin == allowed {
			return true
		}
	}
	return IsDevelopmentLoopbackOrigin(origin)
}

func isAllowedCORSRequestMethod(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case "", http.MethodGet, http.MethodPost, http.MethodOptions:
		return true
	default:
		return false
	}
}

// CORS enforces origin allowlisting and handles browser preflight requests.
// Requests without an Origin header (non-browser or same-origin callers) pass
// through unchanged. Untrusted cross-origin requests are rejected with 403
// Forbidden and no Access-Control-Allow-Origin header.
func CORS(allowedOrigins []string) func(http.Handler) http.Handler {
	origins := make([]string, len(allowedOrigins))
	copy(origins, allowedOrigins)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin == "" {
				next.ServeHTTP(w, r)
				return
			}

			w.Header().Add("Vary", "Origin")
			if !IsAllowedOrigin(origin, origins) {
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
