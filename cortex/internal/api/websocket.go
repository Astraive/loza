package api

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/astraive/loza/cortex/internal/eventconv"
	"github.com/astraive/loza/cortex/internal/middleware"
	transportcontracts "github.com/astraive/loza/spec/transport/contracts"
	"github.com/gorilla/websocket"
)

type wsAlertSubscriber struct {
	conn *websocket.Conn
	mu   *sync.Mutex
}

type wsAlertHub struct {
	mu          sync.RWMutex
	subscribers map[*wsAlertSubscriber]struct{}
}

func newWSAlertHub() *wsAlertHub {
	return &wsAlertHub{
		subscribers: make(map[*wsAlertSubscriber]struct{}),
	}
}

func (h *wsAlertHub) subscribe(sub *wsAlertSubscriber) {
	if h == nil || sub == nil {
		return
	}
	h.mu.Lock()
	h.subscribers[sub] = struct{}{}
	h.mu.Unlock()
}

func (h *wsAlertHub) unsubscribe(sub *wsAlertSubscriber) {
	if h == nil || sub == nil {
		return
	}
	h.mu.Lock()
	delete(h.subscribers, sub)
	h.mu.Unlock()
}

func (h *wsAlertHub) broadcast(payload map[string]any) {
	if h == nil {
		return
	}
	h.mu.RLock()
	subs := make([]*wsAlertSubscriber, 0, len(h.subscribers))
	for sub := range h.subscribers {
		subs = append(subs, sub)
	}
	h.mu.RUnlock()

	msg := transportcontracts.WebSocketResponse{
		Type: "alert_update",
		Data: payload,
	}
	for _, sub := range subs {
		sub.mu.Lock()
		err := sub.conn.WriteJSON(msg)
		sub.mu.Unlock()
		if err != nil {
			h.unsubscribe(sub)
		}
	}
}

func (s *Server) broadcastAlertEvent(payload map[string]any) {
	if s.alertHub != nil {
		s.alertHub.broadcast(payload)
	}
}

// IssueWebSocketTicket mints a short-lived, single-use WebSocket ticket bound
// to the caller's authenticated identity.
func (s *Server) IssueWebSocketTicket(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if s.config == nil || !s.config.Authentication.Enabled {
		writeJSON(w, http.StatusOK, map[string]any{
			"ticket":             "",
			"expires_in_seconds": 0,
		})
		return
	}
	result := middleware.GetAuthResult(r.Context())
	if result == nil || !result.Authorized {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
		return
	}
	if s.wsTickets == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "websocket_ticket_store_unavailable"})
		return
	}
	ticket, expiresAt, err := s.wsTickets.Issue(result)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "ticket_issue_failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ticket":             ticket,
		"expires_at":         expiresAt.Format(time.RFC3339Nano),
		"expires_in_seconds": int(s.wsTickets.TTL().Seconds()),
	})
}

// newCortexWSUpgrader creates a websocket upgrader with origin allowlist and
// negotiates only the canonical Cortex subprotocol so auth subprotocols are
// never echoed back to the client.
func newCortexWSUpgrader(allowedOrigins []string, allowLocalhost bool) websocket.Upgrader {
	return websocket.Upgrader{
		ReadBufferSize:  16 * 1024,
		WriteBufferSize: 16 * 1024,
		Subprotocols:    []string{middleware.WebSocketCortexProtocol},
		CheckOrigin: func(r *http.Request) bool {
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true // Non-browser clients (curl, SDKs)
			}
			return middleware.IsAllowedOrigin(origin, allowedOrigins, allowLocalhost)
		},
	}
}

func (s *Server) WebSocketHandler() http.Handler {
	var allowedOrigins []string
	var allowLocalhost bool
	if s.config != nil {
		allowedOrigins = s.config.Server.AllowedOrigins
		allowLocalhost = s.config.Server.DevAllowLocalhostOrigins
	}
	upgrader := newCortexWSUpgrader(allowedOrigins, allowLocalhost)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		var writeMu sync.Mutex
		sub := &wsAlertSubscriber{conn: conn, mu: &writeMu}
		defer func() {
			if s.alertHub != nil {
				s.alertHub.unsubscribe(sub)
			}
		}()

		writeJSONMsg := func(msg transportcontracts.WebSocketResponse) {
			writeMu.Lock()
			defer writeMu.Unlock()
			_ = conn.WriteJSON(msg)
		}

		// Limit maximum frame size to prevent memory exhaustion
		conn.SetReadLimit(1 * 1024 * 1024) // 1MB max frame

		var apiKey, clientIP string
		if s.rateLimit != nil {
			apiKey, clientIP = s.rateLimit.ClientIdentity(r)
		}

		for {
			var req transportcontracts.WebSocketRequest
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			if s.rateLimit != nil && !s.rateLimit.Allow(apiKey, clientIP) {
				writeJSONMsg(transportcontracts.WebSocketResponse{Type: "error", Error: "rate limit exceeded"})
				continue
			}
			if req.Action == "subscribe_alerts" {
				if s.alertHub != nil {
					s.alertHub.subscribe(sub)
				}
				writeJSONMsg(transportcontracts.WebSocketResponse{Type: "result", Data: map[string]any{"subscribed": true}})
				continue
			}
			resp, err := s.executeWebSocketAction(r.Context(), req)
			if err != nil {
				writeJSONMsg(transportcontracts.WebSocketResponse{Type: "error", Error: err.Error()})
				continue
			}
			writeJSONMsg(transportcontracts.WebSocketResponse{Type: "result", Data: resp})
		}
	})
}

func (s *Server) executeWebSocketAction(ctx context.Context, req transportcontracts.WebSocketRequest) (any, error) {
	// Write operations require writer role (defense-in-depth; HTTP middleware is primary gate).
	// Batch ingestion is served by the HTTP endpoint, not by this WebSocket dispatcher.
	if req.Action == "ingest_event" {
		if !hasWriterRole(ctx) {
			return nil, fmt.Errorf("writer role required for ingest operations")
		}
	}

	switch req.Action {
	case "healthz":
		return map[string]any{"status": "OK", "ready": s.ready}, nil
	case "ingest_event":
		event, err := eventconv.FromRawMap(req.Event, "loza")
		if err != nil {
			return nil, err
		}
		if err := s.processor.ProcessEvent(ctx, event); err != nil {
			return nil, err
		}
		return map[string]any{"status": "accepted", "id": event.ID}, nil
	case "reconstruct":
		if req.Mode == "deep" {
			return s.recon.ReconstructDeep(ctx, req.IncidentID)
		}
		return s.recon.ReconstructFast(ctx, req.IncidentID)
	case "service_graph":
		return s.graph.GetServiceGraph(ctx, req.Service, clampedGraphDepth(depthTransportWebSocket, req.Depth))
	case "incident_graph":
		return s.graph.GetIncidentGraph(ctx, req.IncidentID, clampedGraphDepth(depthTransportWebSocket, req.Depth))
	case "graphql":
		query := req.Query
		vars := req.Variables
		if query == "" && vars != nil {
			if candidate, ok := vars["query"].(string); ok {
				query = candidate
			}
		}
		// Route GraphQL-over-WebSocket through the shared AST complexity and
		// depth validation and label over-limit traversals with its own transport.
		return s.graphql.executeQuery(withDepthTransport(ctx, depthTransportGraphQLWebSocket), query, vars, req.OperationName), nil
	default:
		return nil, fmt.Errorf("unknown websocket action %q", req.Action)
	}
}

// hasWriterRole checks the auth context for writer-level permission.
func hasWriterRole(ctx context.Context) bool {
	result := middleware.GetAuthResult(ctx)
	if result == nil {
		// No auth context means auth is disabled; allow (matches HTTP middleware behavior)
		return true
	}
	// Fail closed: an unrecognized role on either side denies access.
	currentLevel, currentOK := middleware.RoleLevel(result.Role)
	requiredLevel, requiredOK := middleware.RoleLevel("writer")
	if !currentOK || !requiredOK {
		return false
	}
	return currentLevel >= requiredLevel
}
