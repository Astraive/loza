package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/gorilla/websocket"
)

type TailFilters struct {
	Since        time.Time
	AfterEventID string
	Service      string
	Kind         string
	Level        string
	TraceID      string
	IncidentID   string
	Collector    string
	Environment  string
	Limit        int
}

type TailState interface {
	TailHistory(context.Context, TailFilters) ([][]byte, error)
	TailMatches(context.Context, []byte, TailFilters) bool
	AddTailSubscriber(chan []byte)
	RemoveTailSubscriber(chan []byte)
}

// IsOriginAllowed reports whether a non-empty browser Origin header is
// permitted by allowedOrigins or, when allowLocalhost is true, is an http://
// loopback origin. Wildcard "*" entries are ignored so callers never emit
// Access-Control-Allow-Origin: *.
func IsOriginAllowed(origin string, allowedOrigins []string, allowLocalhost bool) bool {
	if origin == "" || origin == "*" {
		return false
	}
	// Explicitly configured origins are always allowed, including a
	// localhost origin when it is intentionally listed.
	for _, allowed := range allowedOrigins {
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
	return isLocalhostOrigin(origin)
}

// NewWebSocketUpgrader creates a websocket upgrader with origin allowlist checking.
// Same-origin upgrades (where the Origin host matches the request Host header)
// and origins in allowedOrigins are accepted. Localhost/loopback cross-origin
// upgrades and requests with no Origin header are development-only affordances:
// they are accepted only when allowLocalhost is true and are rejected in production.
func NewWebSocketUpgrader(allowedOrigins []string, allowLocalhost bool) websocket.Upgrader {
	return websocket.Upgrader{
		ReadBufferSize:  16 * 1024,
		WriteBufferSize: 16 * 1024,
		Subprotocols:    []string{auth.WebSocketTailProtocol},
		CheckOrigin: func(r *http.Request) bool {
			origin := r.Header.Get("Origin")
			if origin == "" {
				// Development: allow Origin-less non-browser clients; production: reject.
				return allowLocalhost
			}
			if isSameOrigin(origin, r.Host) {
				return true
			}
			return IsOriginAllowed(origin, allowedOrigins, allowLocalhost)
		},
	}
}

// isSameOrigin reports whether origin is a valid http:// or https:// browser
// origin whose host (including port, when present) matches requestHost.
func isSameOrigin(origin, requestHost string) bool {
	requestHost = strings.TrimSpace(requestHost)
	if origin == "" || requestHost == "" {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil || u.User != nil || u.Host == "" {
		return false
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	if u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	return strings.EqualFold(u.Host, requestHost)
}

// isLocalhostOrigin reports whether origin is an http:// loopback origin with
// an exact host match (and an optional numeric port). Lookalike hosts such as
// http://localhost.evil.example are not accepted.
func isLocalhostOrigin(origin string) bool {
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

func ParseTailFilters(r *http.Request) (TailFilters, error) {
	filters := TailFilters{Limit: 1000}
	q := r.URL.Query()
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		ts, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return TailFilters{}, fmt.Errorf("invalid since: %w", err)
		}
		filters.Since = ts.UTC()
	}
	filters.AfterEventID = strings.TrimSpace(q.Get("after_event_id"))
	filters.Collector = strings.TrimSpace(q.Get("collector"))
	filters.Environment = strings.TrimSpace(q.Get("environment"))
	filters.Service = strings.TrimSpace(q.Get("service"))
	filters.Kind = strings.TrimSpace(q.Get("kind"))
	filters.Level = strings.TrimSpace(q.Get("level"))
	filters.TraceID = strings.TrimSpace(q.Get("trace_id"))
	filters.IncidentID = strings.TrimSpace(q.Get("incident_id"))
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return TailFilters{}, fmt.Errorf("invalid limit %q", raw)
		}
		if n > 10000 {
			n = 10000
		}
		filters.Limit = n
	}
	return filters, nil
}

func NewTailWebSocketHandler(cfg HTTPConfig, state TailState) http.Handler {
	upgrader := NewWebSocketUpgrader(cfg.AllowedOrigins, cfg.DevAllowLocalhostOrigins)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.PrepareWebSocketRequest(r)
		if cfg.AuthEnabled && auth.GetAuthContext(r.Context()) == nil {
			provided := strings.TrimSpace(r.Header.Get(cfg.AuthHeader))
			if credential := auth.WebSocketCredential(r); credential != "" {
				provided = credential
			}
			if !authorizedCredential(cfg, provided) {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
		}
		filters, err := ParseTailFilters(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// Exempt long-lived WebSocket connections from the server's HTTP
		// WriteTimeout so streams stay open past 30 seconds.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Time{})
		_ = conn.SetWriteDeadline(time.Time{})
		conn.SetReadLimit(1 * 1024 * 1024) // 1MB max frame
		clientClosed := make(chan struct{})
		go func() {
			defer close(clientClosed)
			for {
				if _, _, err := conn.NextReader(); err != nil {
					return
				}
			}
		}()

		history, err := state.TailHistory(r.Context(), filters)
		if err != nil {
			_ = conn.WriteJSON(map[string]any{"error": err.Error()})
			return
		}
		for _, raw := range history {
			if !state.TailMatches(r.Context(), raw, filters) {
				continue
			}
			if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
				return
			}
		}

		ch := make(chan []byte, 128)
		state.AddTailSubscriber(ch)
		defer state.RemoveTailSubscriber(ch)
		for {
			select {
			case <-r.Context().Done():
				return
			case <-clientClosed:
				return
			case raw, ok := <-ch:
				if !ok {
					return
				}
				if !state.TailMatches(r.Context(), raw, filters) {
					continue
				}
				if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
					return
				}
			}
		}
	})
}

func RawMatchesTailFilters(raw []byte, filters TailFilters) bool {
	if filters.Collector == "" && filters.Environment == "" && filters.Service == "" &&
		filters.Kind == "" && filters.Level == "" && filters.TraceID == "" && filters.IncidentID == "" {
		return true
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return false
	}
	if filters.Collector != "" && stringValue(payload["collector"]) != filters.Collector {
		return false
	}
	if filters.Environment != "" && stringValue(payload["environment"]) != filters.Environment {
		return false
	}
	if filters.Service != "" && stringValue(payload["service"]) != filters.Service {
		return false
	}
	if filters.Kind != "" && stringValue(payload["kind"]) != filters.Kind {
		return false
	}
	if filters.Level != "" && !strings.EqualFold(stringValue(payload["level"]), filters.Level) {
		return false
	}
	if filters.TraceID != "" && stringValue(payload["trace_id"]) != filters.TraceID {
		return false
	}
	if filters.IncidentID != "" && stringValue(payload["incident_id"]) != filters.IncidentID {
		return false
	}
	return true
}

func stringValue(v any) string {
	s, _ := v.(string)
	return s
}
