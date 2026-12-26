package middleware

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultWebSocketTicketTTL is the default lifetime for a single-use
	// WebSocket authentication ticket.
	DefaultWebSocketTicketTTL = 30 * time.Second

	// WebSocketTicketPrefix identifies short-lived WebSocket tickets so they are
	// visually distinct from long-lived API keys.
	WebSocketTicketPrefix = "lz_wst_"

	// WebSocketCortexProtocol is the negotiated WebSocket subprotocol for Cortex
	// alert and query streams.
	WebSocketCortexProtocol = "loza.cortex.v1"

	// WebSocketAuthProtocolPrefix is the subprotocol prefix carrying a
	// base64url-encoded single-use WebSocket ticket.
	WebSocketAuthProtocolPrefix = "loza.auth.v1."

	maxStoredWebSocketTickets   = 10000
	maxWebSocketCredentialBytes = 8 * 1024
)

type webSocketTicketEntry struct {
	authResult *AuthResult
	expiresAt  time.Time
}

// WebSocketTicketStore issues and redeems short-lived, single-use WebSocket
// authentication tickets bound to an authenticated AuthResult.
type WebSocketTicketStore struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	tickets map[[32]byte]webSocketTicketEntry
}

// NewWebSocketTicketStore creates an in-memory single-use ticket store.
// When ttl <= 0, DefaultWebSocketTicketTTL is used.
func NewWebSocketTicketStore(ttl time.Duration) *WebSocketTicketStore {
	if ttl <= 0 {
		ttl = DefaultWebSocketTicketTTL
	}
	return &WebSocketTicketStore{
		ttl:     ttl,
		now:     time.Now,
		tickets: make(map[[32]byte]webSocketTicketEntry),
	}
}

// TTL returns the configured lifetime for issued tickets.
func (s *WebSocketTicketStore) TTL() time.Duration {
	if s == nil || s.ttl <= 0 {
		return DefaultWebSocketTicketTTL
	}
	return s.ttl
}

// Issue mints a single-use ticket bound to the given authenticated result.
func (s *WebSocketTicketStore) Issue(result *AuthResult) (string, time.Time, error) {
	if s == nil {
		return "", time.Time{}, fmt.Errorf("websocket ticket store is not configured")
	}
	if result == nil || !result.Authorized {
		return "", time.Time{}, fmt.Errorf("authenticated result is required")
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", time.Time{}, fmt.Errorf("generate websocket ticket: %w", err)
	}
	token := WebSocketTicketPrefix + base64.RawURLEncoding.EncodeToString(raw[:])
	digest := sha256.Sum256([]byte(token))

	now := s.now()
	expiresAt := now.Add(s.ttl).UTC()

	s.mu.Lock()
	defer s.mu.Unlock()

	for k, entry := range s.tickets {
		if !now.Before(entry.expiresAt) {
			delete(s.tickets, k)
		}
	}
	if len(s.tickets) >= maxStoredWebSocketTickets {
		return "", time.Time{}, fmt.Errorf("websocket ticket store capacity exceeded")
	}

	s.tickets[digest] = webSocketTicketEntry{
		authResult: cloneAuthResult(result),
		expiresAt:  expiresAt,
	}
	return token, expiresAt, nil
}

// Redeem consumes a single-use ticket and returns its bound AuthResult if the
// ticket exists and has not expired. Any lookup removes the ticket so it can
// never be replayed.
func (s *WebSocketTicketStore) Redeem(token string) (*AuthResult, bool) {
	if s == nil {
		return nil, false
	}
	token = strings.TrimSpace(token)
	if !strings.HasPrefix(token, WebSocketTicketPrefix) {
		return nil, false
	}
	digest := sha256.Sum256([]byte(token))

	s.mu.Lock()
	entry, ok := s.tickets[digest]
	if ok {
		delete(s.tickets, digest)
	}
	s.mu.Unlock()

	if !ok {
		return nil, false
	}
	if !s.now().Before(entry.expiresAt) {
		return nil, false
	}
	return cloneAuthResult(entry.authResult), true
}

func cloneAuthResult(result *AuthResult) *AuthResult {
	if result == nil {
		return nil
	}
	cloned := *result
	return &cloned
}

// WebSocketCredential decodes the credential-bearing subprotocol on a WebSocket
// upgrade request. The server negotiates only WebSocketCortexProtocol, so the
// credential is never echoed.
func WebSocketCredential(r *http.Request) string {
	if !isWebSocketUpgrade(r) {
		return ""
	}
	for _, header := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, protocol := range strings.Split(header, ",") {
			protocol = strings.TrimSpace(protocol)
			if !strings.HasPrefix(protocol, WebSocketAuthProtocolPrefix) {
				continue
			}
			encoded := strings.TrimPrefix(protocol, WebSocketAuthProtocolPrefix)
			if encoded == "" || len(encoded) > maxWebSocketCredentialBytes {
				return ""
			}
			decoded, err := base64.RawURLEncoding.DecodeString(encoded)
			if err != nil || len(decoded) == 0 {
				return ""
			}
			return string(decoded)
		}
	}
	return ""
}

func isWebSocketUpgrade(r *http.Request) bool {
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") &&
		strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade")
}
