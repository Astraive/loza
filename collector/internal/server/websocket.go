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
// Origins in allowedOrigins are always accepted. Localhost/loopback origins and
// requests with no Origin header are development-only affordances: they are
// accepted only when allowLocalhost is true and are rejected in production.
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
			return IsOriginAllowed(origin, allowedOrigins, allowLocalhost)
		},
	}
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

const (
	defaultWSWriteTimeout = 10 * time.Second
	defaultWSPingInterval = 25 * time.Second
	defaultWSPongWait     = 60 * time.Second
)

type tailEventIDEnvelope struct {
	EventID string `json:"event_id"`
	ID      string `json:"id"`
}

func tailEventDedupeKey(raw []byte) string {
	var env tailEventIDEnvelope
	if err := json.Unmarshal(raw, &env); err == nil {
		if env.EventID != "" {
			return "id:" + env.EventID
		}
		if env.ID != "" {
			return "id:" + env.ID
		}
	}
	return "raw:" + string(raw)
}

func NewTailWebSocketHandler(cfg HTTPConfig, state TailState) http.Handler {
	return newTailWebSocketHandlerWithTimings(cfg, state, defaultWSWriteTimeout, defaultWSPingInterval, defaultWSPongWait)
}

func newTailWebSocketHandlerWithTimings(
	cfg HTTPConfig,
	state TailState,
	writeTimeout time.Duration,
	pingInterval time.Duration,
	pongWait time.Duration,
) http.Handler {
	if writeTimeout <= 0 {
		writeTimeout = defaultWSWriteTimeout
	}
	if pongWait <= 0 {
		pongWait = defaultWSPongWait
	}
	if pingInterval <= 0 || pingInterval >= pongWait {
		pingInterval = max(pongWait/2, time.Millisecond)
	}
	closeWriteTimeout := min(writeTimeout, time.Second)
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

		conn.SetReadLimit(1 * 1024 * 1024) // 1MB max frame
		_ = conn.SetReadDeadline(time.Now().Add(pongWait))
		conn.SetPongHandler(func(string) error {
			return conn.SetReadDeadline(time.Now().Add(pongWait))
		})

		clientClosed := make(chan struct{})
		go func() {
			defer close(clientClosed)
			for {
				if _, _, err := conn.NextReader(); err != nil {
					return
				}
			}
		}()
		defer func() {
			_ = conn.Close()
			<-clientClosed
		}()

		writeMessage := func(messageType int, data []byte) error {
			if err := conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
				return err
			}
			return conn.WriteMessage(messageType, data)
		}
		writeClose := func(code int, text string) {
			_ = conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(code, text),
				time.Now().Add(closeWriteTimeout),
			)
		}

		// Subscribe before reading history so events ingested during replay are
		// buffered in ch instead of dropped, then deduplicate any overlap.
		ch := make(chan []byte, 128)
		state.AddTailSubscriber(ch)
		defer state.RemoveTailSubscriber(ch)

		history, err := state.TailHistory(r.Context(), filters)
		if err != nil {
			if r.Context().Err() != nil {
				writeClose(websocket.CloseGoingAway, "server shutting down")
				return
			}
			if err := conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err == nil {
				_ = conn.WriteJSON(map[string]any{"error": err.Error()})
			}
			return
		}

		var seenHistory map[string]struct{}
		if len(history) > 0 {
			seenHistory = make(map[string]struct{}, len(history))
		}
		for _, raw := range history {
			if !state.TailMatches(r.Context(), raw, filters) {
				continue
			}
			seenHistory[tailEventDedupeKey(raw)] = struct{}{}
			if err := writeMessage(websocket.TextMessage, raw); err != nil {
				return
			}
		}

		pingTicker := time.NewTicker(pingInterval)
		defer pingTicker.Stop()

		for {
			select {
			case <-r.Context().Done():
				writeClose(websocket.CloseGoingAway, "server shutting down")
				return
			case <-clientClosed:
				return
			case <-pingTicker.C:
				if err := writeMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			case raw, ok := <-ch:
				if !ok {
					writeClose(websocket.CloseGoingAway, "server shutting down")
					return
				}
				if len(seenHistory) > 0 {
					key := tailEventDedupeKey(raw)
					if _, dup := seenHistory[key]; dup {
						delete(seenHistory, key)
						continue
					}
				}
				if !state.TailMatches(r.Context(), raw, filters) {
					continue
				}
				if err := writeMessage(websocket.TextMessage, raw); err != nil {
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
