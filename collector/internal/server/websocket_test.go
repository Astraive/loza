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

type blockingHistoryTailState struct {
	historyStarted chan struct{}
	releaseHistory chan struct{}
	history        [][]byte
	subscriber     chan chan []byte
	removed        chan struct{}
}

func (s *blockingHistoryTailState) TailHistory(_ context.Context, _ TailFilters) ([][]byte, error) {
	close(s.historyStarted)
	<-s.releaseHistory
	return s.history, nil
}

func (*blockingHistoryTailState) TailMatches(_ context.Context, raw []byte, filters TailFilters) bool {
	return RawMatchesTailFilters(raw, filters)
}

func (s *blockingHistoryTailState) AddTailSubscriber(ch chan []byte) {
	s.subscriber <- ch
}

func (s *blockingHistoryTailState) RemoveTailSubscriber(_ chan []byte) {
	close(s.removed)
}

func TestTailWebSocketSubscribesBeforeHistoryAndDeduplicatesOverlap(t *testing.T) {
	histOnly := []byte(`{"event_id":"evt-hist-1","service":"checkout"}`)
	overlap := []byte(`{"event_id":"evt-overlap","service":"checkout"}`)
	duringReplay := []byte(`{"event_id":"evt-during-replay","service":"checkout"}`)
	afterReplay := []byte(`{"event_id":"evt-after","service":"checkout"}`)

	state := &blockingHistoryTailState{
		historyStarted: make(chan struct{}),
		releaseHistory: make(chan struct{}),
		history:        [][]byte{histOnly, overlap},
		subscriber:     make(chan chan []byte, 1),
		removed:        make(chan struct{}),
	}

	handler := NewTailWebSocketHandler(HTTPConfig{DevAllowLocalhostOrigins: true}, state)
	srv := httptest.NewServer(handler)
	defer srv.Close()

	conn, _, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
		Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"?service=checkout", nil)
	require.NoError(t, err)
	defer conn.Close()

	// Subscriber must be registered before TailHistory starts.
	var subCh chan []byte
	select {
	case subCh = <-state.subscriber:
	case <-time.After(time.Second):
		t.Fatal("AddTailSubscriber was not called before TailHistory completed")
	}

	select {
	case <-state.historyStarted:
	case <-time.After(time.Second):
		t.Fatal("TailHistory did not start")
	}

	// Simulate two events ingested while TailHistory is executing:
	// 1. overlap (also returned in history) -> must be deduplicated
	// 2. duringReplay (not in history) -> must be delivered once without being dropped
	subCh <- overlap
	subCh <- duringReplay
	close(state.releaseHistory)

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	readFrame := func() string {
		t.Helper()
		_, msg, err := conn.ReadMessage()
		require.NoError(t, err)
		return string(msg)
	}

	assert.Equal(t, string(histOnly), readFrame())
	assert.Equal(t, string(overlap), readFrame())
	assert.Equal(t, string(duringReplay), readFrame())

	subCh <- afterReplay
	assert.Equal(t, string(afterReplay), readFrame())
}

func TestTailWebSocketReapsStalledClientOnPongTimeout(t *testing.T) {
	state := &websocketTailState{
		filters:    make(chan TailFilters, 1),
		subscriber: make(chan chan []byte, 1),
		removed:    make(chan struct{}),
	}

	handlerDone := make(chan struct{})
	inner := newTailWebSocketHandlerWithTimings(
		HTTPConfig{DevAllowLocalhostOrigins: true},
		state,
		80*time.Millisecond,
		30*time.Millisecond,
		90*time.Millisecond,
	)
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		inner.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(wrapped)
	defer srv.Close()

	// Dial and never read from the connection so server pings receive no pongs.
	conn, _, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
		Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()

	select {
	case <-state.removed:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled WebSocket subscriber was not reaped after pong timeout")
	}

	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled WebSocket handler and NextReader goroutines did not exit")
	}
}

func TestTailWebSocketReapsStalledClientOnWriteTimeout(t *testing.T) {
	state := &websocketTailState{
		filters:    make(chan TailFilters, 1),
		subscriber: make(chan chan []byte, 1),
		removed:    make(chan struct{}),
	}

	handlerDone := make(chan struct{})
	inner := newTailWebSocketHandlerWithTimings(
		HTTPConfig{DevAllowLocalhostOrigins: true},
		state,
		50*time.Millisecond,
		2*time.Second,
		4*time.Second,
	)
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		inner.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(wrapped)
	defer srv.Close()

	// Dial and never read TCP frames so the kernel send buffer fills and hits writeTimeout.
	conn, _, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
		Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()

	subCh := <-state.subscriber
	payload := []byte(`{"event_id":"evt-big","pad":"` + strings.Repeat("x", 64*1024) + `"}`)

	stopPumping := make(chan struct{})
	defer close(stopPumping)
	go func() {
		for {
			select {
			case <-stopPumping:
				return
			case <-state.removed:
				return
			case subCh <- payload:
			}
		}
	}()

	select {
	case <-state.removed:
	case <-time.After(3 * time.Second):
		t.Fatal("stalled WebSocket subscriber was not reaped after write timeout")
	}

	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled WebSocket handler and NextReader goroutines did not exit")
	}
}

func TestTailWebSocketSendsCloseFrameOnSubscriberClose(t *testing.T) {
	state := &websocketTailState{
		filters:    make(chan TailFilters, 1),
		subscriber: make(chan chan []byte, 1),
		removed:    make(chan struct{}),
	}
	handler := NewTailWebSocketHandler(HTTPConfig{DevAllowLocalhostOrigins: true}, state)
	srv := httptest.NewServer(handler)
	defer srv.Close()

	conn, _, err := (&websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol}}).
		Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()

	subCh := <-state.subscriber
	<-state.filters
	close(subCh)

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, _, readErr := conn.ReadMessage()
	require.Error(t, readErr)
	assert.True(t, websocket.IsCloseError(readErr, websocket.CloseGoingAway), "expected CloseGoingAway, got %v", readErr)

	select {
	case <-state.removed:
	case <-time.After(2 * time.Second):
		t.Fatal("tail subscriber was not removed after shutdown close")
	}
}
