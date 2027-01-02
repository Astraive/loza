package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ErrWebSocketTicketForbidden is returned when a caller attempts to mint a
// WebSocket tail ticket without events:read authorization for the target
// collector and environment.
var ErrWebSocketTicketForbidden = errors.New("caller lacks events:read permission for target collector and environment")

const (
	// DefaultWebSocketTicketTTL is the default lifetime for a single-use
	// WebSocket authentication ticket.
	DefaultWebSocketTicketTTL = 30 * time.Second

	// WebSocketTicketPrefix identifies short-lived WebSocket tickets so they are
	// visually distinct from long-lived API keys.
	WebSocketTicketPrefix = "lz_wst_"

	maxStoredWebSocketTickets = 10000
)

type webSocketTicketEntry struct {
	authContext *AuthContext
	collector   string
	environment string
	expiresAt   time.Time
}

// WebSocketTicketStore issues and redeems short-lived, single-use WebSocket
// authentication tickets bound to an authenticated principal, collector, and
// environment.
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

// Issue mints a single-use ticket bound to the given principal, collector, and
// environment. The caller must be authorized for PermEventsRead on the target
// collector and environment, and the stored AuthContext is narrowed to
// PermEventsRead only with all roles and non-tail permissions stripped.
func (s *WebSocketTicketStore) Issue(ac *AuthContext, collector, environment string) (string, time.Time, error) {
	if s == nil {
		return "", time.Time{}, fmt.Errorf("websocket ticket store is not configured")
	}
	if ac == nil {
		return "", time.Time{}, fmt.Errorf("authenticated context is required")
	}
	collector = strings.TrimSpace(collector)
	environment = strings.TrimSpace(environment)
	if !canIssueWebSocketTicket(ac, collector, environment) {
		return "", time.Time{}, ErrWebSocketTicketForbidden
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
		authContext: narrowWebSocketAuthContext(ac, collector, environment),
		collector:   collector,
		environment: environment,
		expiresAt:   expiresAt,
	}
	return token, expiresAt, nil
}

func canIssueWebSocketTicket(ac *AuthContext, collector, environment string) bool {
	if ac == nil {
		return false
	}
	if len(ac.AllowedEnvs) > 0 && !contains(ac.AllowedEnvs, environment) {
		return false
	}
	if len(ac.CollectorGrants) > 0 {
		return ac.AuthorizesCollector(collector, environment, PermEventsRead)
	}
	return ac.HasPermission(PermEventsRead)
}

func narrowWebSocketAuthContext(ac *AuthContext, collector, environment string) *AuthContext {
	narrowed := cloneAuthContext(ac)
	narrowed.Roles = nil
	narrowed.Permissions = map[Permission]bool{PermEventsRead: true}
	if len(ac.CollectorGrants) > 0 {
		narrowed.CollectorGrants = []CollectorGrant{{
			Collector:    collector,
			Environments: []string{environment},
			Permissions:  map[Permission]bool{PermEventsRead: true},
		}}
	} else {
		narrowed.CollectorGrants = nil
	}
	return narrowed
}

// Redeem consumes a single-use ticket and returns its bound AuthContext if the
// ticket exists, has not expired, and matches the requested collector and
// environment. Any lookup removes the ticket so it can never be replayed.
func (s *WebSocketTicketStore) Redeem(token, collector, environment string) (*AuthContext, bool) {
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
	if entry.collector != strings.TrimSpace(collector) {
		return nil, false
	}
	if entry.environment != strings.TrimSpace(environment) {
		return nil, false
	}
	return cloneAuthContext(entry.authContext), true
}

func cloneAuthContext(ac *AuthContext) *AuthContext {
	if ac == nil {
		return nil
	}
	cloned := *ac
	if len(ac.Roles) > 0 {
		cloned.Roles = append([]Role(nil), ac.Roles...)
	}
	if len(ac.Permissions) > 0 {
		cloned.Permissions = make(map[Permission]bool, len(ac.Permissions))
		for k, v := range ac.Permissions {
			cloned.Permissions[k] = v
		}
	}
	cloned.CollectorGrants = cloneCollectorGrants(ac.CollectorGrants)
	if len(ac.AllowedEnvs) > 0 {
		cloned.AllowedEnvs = append([]string(nil), ac.AllowedEnvs...)
	}
	if len(ac.AllowedServices) > 0 {
		cloned.AllowedServices = append([]string(nil), ac.AllowedServices...)
	}
	if len(ac.AllowedOrigins) > 0 {
		cloned.AllowedOrigins = append([]string(nil), ac.AllowedOrigins...)
	}
	if len(ac.AllowedIPs) > 0 {
		cloned.AllowedIPs = append([]string(nil), ac.AllowedIPs...)
	}
	return &cloned
}
