package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type wsTestKeyStore struct {
	keys map[string]*auth.KeyRecord
}

func (s *wsTestKeyStore) FindByKeyID(_ context.Context, keyID string) (*auth.KeyRecord, error) {
	return s.keys[keyID], nil
}

// TestTailWebSocketHandlerOriginAllowlist verifies the handler uses the
// allowlist-configured upgrader (the single source of truth) rather than a dead
// upgrader with a weaker origin policy.
func TestTailWebSocketHandlerOriginAllowlist(t *testing.T) {
	const allowedOrigin = "https://console.example.test"

	newHandler := func() (http.Handler, *websocketTailState) {
		state := &websocketTailState{
			filters:    make(chan TailFilters, 1),
			subscriber: make(chan chan []byte, 1),
			removed:    make(chan struct{}),
		}
		return NewTailWebSocketHandler(HTTPConfig{AllowedOrigins: []string{allowedOrigin}}, state), state
	}
	dialURL := func(srv *httptest.Server) string {
		return "ws" + strings.TrimPrefix(srv.URL, "http")
	}

	t.Run("configured origin accepted", func(t *testing.T) {
		handler, state := newHandler()
		srv := httptest.NewServer(handler)
		defer srv.Close()

		header := http.Header{}
		header.Set("Origin", allowedOrigin)
		conn, _, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
			Dial(dialURL(srv), header)
		require.NoError(t, err)
		_ = conn.Close()

		select {
		case <-state.removed:
		case <-time.After(2 * time.Second):
			t.Fatal("tail subscriber was not removed after disconnect")
		}
	})

	t.Run("unconfigured origin rejected", func(t *testing.T) {
		handler, _ := newHandler()
		srv := httptest.NewServer(handler)
		defer srv.Close()

		header := http.Header{}
		header.Set("Origin", "https://evil.example.com")
		_, resp, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
			Dial(dialURL(srv), header)
		require.Error(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	})
}

func TestTailWebSocketHandlerAuthKeysMiddleware(t *testing.T) {
	serverSecret := []byte("test-ws-server-secret")
	adminSecret := "admin-secret-value"
	store := &wsTestKeyStore{
		keys: map[string]*auth.KeyRecord{
			"kadmin": {
				ID:         "id_admin",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kadmin",
				SecretHash: auth.HashSecret(adminSecret, serverSecret),
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectAdmin},
			},
		},
	}
	cache := auth.NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	newProtectedHandler := func() (http.Handler, *websocketTailState) {
		state := &websocketTailState{
			filters:    make(chan TailFilters, 1),
			subscriber: make(chan chan []byte, 1),
			removed:    make(chan struct{}),
		}
		// Mirror default auth.keys config: AuthEnabled is true, legacy AuthValue is empty.
		wsHandler := NewTailWebSocketHandler(HTTPConfig{
			AuthEnabled:              true,
			AuthHeader:               "X-API-Key",
			AuthValue:                "",
			DevAllowLocalhostOrigins: true,
		}, state)
		mw := auth.Middleware(store, cache, serverSecret)
		return mw(auth.RequirePermission(wsHandler, auth.Permission("events:read"))), state
	}

	dialURL := func(srv *httptest.Server) string {
		return "ws" + strings.TrimPrefix(srv.URL, "http")
	}

	t.Run("valid auth.keys admin credential passes without legacy AuthValue", func(t *testing.T) {
		handler, state := newProtectedHandler()
		srv := httptest.NewServer(handler)
		defer srv.Close()

		header := http.Header{}
		header.Set("Authorization", "Bearer lz_sec_live_kadmin_"+adminSecret)
		conn, resp, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
			Dial(dialURL(srv), header)
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
		_ = conn.Close()

		select {
		case <-state.removed:
		case <-time.After(2 * time.Second):
			t.Fatal("tail subscriber was not removed after disconnect")
		}
	})

	t.Run("unauthenticated request returns 401", func(t *testing.T) {
		handler, _ := newProtectedHandler()
		srv := httptest.NewServer(handler)
		defer srv.Close()

		_, resp, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
			Dial(dialURL(srv), nil)
		require.Error(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	})

	t.Run("direct handler without AuthContext still rejects when AuthEnabled and AuthValue empty", func(t *testing.T) {
		state := &websocketTailState{
			filters:    make(chan TailFilters, 1),
			subscriber: make(chan chan []byte, 1),
			removed:    make(chan struct{}),
		}
		handler := NewTailWebSocketHandler(HTTPConfig{
			AuthEnabled:              true,
			AuthHeader:               "X-API-Key",
			AuthValue:                "",
			DevAllowLocalhostOrigins: true,
		}, state)
		srv := httptest.NewServer(handler)
		defer srv.Close()

		_, resp, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
			Dial(dialURL(srv), nil)
		require.Error(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	})
}
