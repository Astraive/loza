package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/middleware"
	transportcontracts "github.com/astraive/loza/spec/transport/contracts"
	"github.com/gorilla/websocket"
)

// fataler is the subset of testing.TB used by sendFrameOrFail. It exists so the
// write-error escalation can be exercised with a stub in a unit test.
type fataler interface {
	Helper()
	Fatalf(format string, args ...any)
}

// sendFrameOrFail writes a WebSocket frame and hard-fails the test if the write
// fails. Use it where a successful write is required for the test to be
// meaningful; tests that deliberately provoke an early server close must
// tolerate the interrupted write and verify the outcome from the read side.
func sendFrameOrFail(t fataler, write func(int, []byte) error, messageType int, data []byte) {
	t.Helper()
	if err := write(messageType, data); err != nil {
		t.Fatalf("write websocket frame: %v", err)
	}
}

// readerRoleContext returns an authenticated context whose role is below writer.
func readerRoleContext() context.Context {
	return middleware.WithAuthResult(context.Background(), &middleware.AuthResult{
		Authorized: true,
		Role:       "reader",
	})
}

// ingest_batch is an HTTP route action (POST /events/batch), never a WebSocket
// action. It must not pass through the WebSocket write-role gate: doing so made
// the authorization branch dead code and reported a misleading error to clients.
func TestExecuteWebSocketAction_IngestBatchIsNotRoleGated(t *testing.T) {
	srv := &Server{}

	_, err := srv.executeWebSocketAction(readerRoleContext(), transportcontracts.WebSocketRequest{Action: "ingest_batch"})
	if err == nil {
		t.Fatal("expected ingest_batch to be rejected as an unknown websocket action")
	}
	if !strings.Contains(err.Error(), `unknown websocket action "ingest_batch"`) {
		t.Fatalf("expected unknown-action error, got %v", err)
	}
}

func TestWebSocket_CheckOriginAllowlist(t *testing.T) {
	t.Run("fail-closed when allowLocalhost is false", func(t *testing.T) {
		upgrader := newCortexWSUpgrader([]string{"https://app.example.com", "http://localhost:5173"}, false)

		check := func(origin string) bool {
			req := httptest.NewRequest(http.MethodGet, "/ws", nil)
			if origin != "" {
				req.Header.Set("Origin", origin)
			}
			return upgrader.CheckOrigin(req)
		}

		allowed := []string{
			"", // Non-browser clients without an Origin header.
			"https://app.example.com",
			"http://localhost:5173", // Explicitly listed loopback origin.
		}
		for _, origin := range allowed {
			if !check(origin) {
				t.Errorf("CheckOrigin(%q) = false, want true", origin)
			}
		}

		denied := []string{
			"http://localhost",
			"http://localhost:8080",
			"http://localhost:9999",
			"http://127.0.0.1",
			"http://127.0.0.1:9000",
			"http://[::1]",
			"http://[::1]:3000",
			"http://evil.com",
			"https://app.example.com.evil.com",
		}
		for _, origin := range denied {
			if check(origin) {
				t.Errorf("CheckOrigin(%q) = true, want false", origin)
			}
		}
	})

	t.Run("development loopback allowed when allowLocalhost is true", func(t *testing.T) {
		upgrader := newCortexWSUpgrader([]string{"https://app.example.com"}, true)

		check := func(origin string) bool {
			req := httptest.NewRequest(http.MethodGet, "/ws", nil)
			if origin != "" {
				req.Header.Set("Origin", origin)
			}
			return upgrader.CheckOrigin(req)
		}

		allowed := []string{
			"", // Non-browser clients without an Origin header.
			"https://app.example.com",
			"http://localhost",
			"http://localhost:8080",
			"http://127.0.0.1",
			"http://127.0.0.1:9000",
			"http://[::1]",
			"http://[::1]:3000",
		}
		for _, origin := range allowed {
			if !check(origin) {
				t.Errorf("CheckOrigin(%q) = false, want true", origin)
			}
		}

		// Crafted origins that a HasPrefix check would wrongly accept, plus
		// origins that differ in scheme, host, userinfo, path or port.
		denied := []string{
			"http://localhost:80@evil.com",
			"http://localhost:8080@evil.com",
			"http://localhost.evil.com",
			"http://localhost:evil.com",
			"http://127.0.0.1.evil.com",
			"http://127.0.0.1.evil.com:8080",
			"http://[::1].evil.com",
			"http://evil.com",
			"https://localhost:8080",
			"http://user@localhost",
			"http://localhost/path",
			"https://app.example.com.evil.com",
		}
		for _, origin := range denied {
			if check(origin) {
				t.Errorf("CheckOrigin(%q) = true, want false", origin)
			}
		}
	})
}

// Removing the dead ingest_batch gate must not weaken the gate on the real
// WebSocket write action.
func TestExecuteWebSocketAction_IngestEventStillRequiresWriterRole(t *testing.T) {
	srv := &Server{}

	_, err := srv.executeWebSocketAction(readerRoleContext(), transportcontracts.WebSocketRequest{Action: "ingest_event"})
	if err == nil {
		t.Fatal("expected ingest_event from a reader role to be rejected")
	}
	if !strings.Contains(err.Error(), "writer role required for ingest operations") {
		t.Fatalf("expected writer-role error, got %v", err)
	}
}

// isReadLimitCloseError reports whether err is the CloseMessageTooBig close
// error the server sends when a frame exceeds its configured read limit.
func isReadLimitCloseError(err error) bool {
	return websocket.IsCloseError(err, websocket.CloseMessageTooBig)
}

func TestWebSocket_ReadLimitRejectsLargeFrames(t *testing.T) {
	srv := &Server{config: &config.Config{Server: config.ServerConfig{}}}
	handler := srv.WebSocketHandler()

	ts := httptest.NewServer(handler)
	defer ts.Close()

	// Connect via WebSocket. Use a write buffer larger than the 1MB read limit
	// so the oversized payload is sent as a single frame; with the default 4KB
	// buffer the message is fragmented and the read limit is never exercised.
	dialer := *websocket.DefaultDialer
	dialer.WriteBufferSize = 2 << 20
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send a well-formed message exceeding the 1MB read limit (1MB + 1 byte).
	// Keeping the JSON valid means that without the read limit the server would
	// accept the request and reply normally, so a rejection can only come from
	// the read limit. The server rejects as soon as it sees the oversized frame
	// header: it sends a 1009 close and tears down the socket immediately, so
	// the client may still be mid-write when the connection is reset. A write
	// error here is expected, not a failure; the 1009 close read below is the
	// authoritative proof that the oversized frame reached the server.
	bigPayload := strings.Repeat("x", 1<<20+1)
	if err := conn.WriteMessage(websocket.TextMessage,
		[]byte(`{"action":"healthz","event":"`+bigPayload+`"}`)); err != nil {
		t.Logf("oversized frame write interrupted by server close: %v", err)
	}

	// Bound the read so a missing rejection fails fast instead of hanging.
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}

	// The server closes the connection with 1009 (message too big) when the
	// oversized frame exceeds its read limit. Require that specific close code
	// so an unrelated error (timeout, reset, protocol error) cannot pass.
	_, _, err = conn.ReadMessage()
	if !isReadLimitCloseError(err) {
		t.Fatalf("expected CloseMessageTooBig close error from read limit violation, got: %v", err)
	}
}

func TestIsReadLimitCloseError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"no error", nil, false},
		{"message too big", &websocket.CloseError{Code: websocket.CloseMessageTooBig}, true},
		{"normal closure", &websocket.CloseError{Code: websocket.CloseNormalClosure}, false},
		{"abnormal closure", &websocket.CloseError{Code: websocket.CloseAbnormalClosure}, false},
		{"unrelated error", errors.New("connection reset by peer"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isReadLimitCloseError(tt.err); got != tt.want {
				t.Fatalf("isReadLimitCloseError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestWebSocket_ReadLimitAllowsSmallFrames(t *testing.T) {
	srv := &Server{config: &config.Config{Server: config.ServerConfig{}}}
	handler := srv.WebSocketHandler()

	ts := httptest.NewServer(handler)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send a small message — should succeed
	sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, []byte(`{"action":"healthz"}`))

	_, msg, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if len(msg) == 0 {
		t.Fatal("expected non-empty response")
	}
}

type recordingFataler struct {
	fatals []string
}

func (r *recordingFataler) Helper() {}

func (r *recordingFataler) Fatalf(format string, args ...any) {
	r.fatals = append(r.fatals, fmt.Sprintf(format, args...))
}

// TestSendFrameOrFail_WriteErrorIsFatal verifies that a failed frame write
// escalates as a hard failure. With a log-and-return helper no failure would be
// recorded, letting a test pass without its payload actually being sent.
func TestSendFrameOrFail_WriteErrorIsFatal(t *testing.T) {
	sentinel := errors.New("send buffer too small")

	t.Run("write error is reported as fatal", func(t *testing.T) {
		stub := &recordingFataler{}
		writeCalled := false
		sendFrameOrFail(stub, func(int, []byte) error {
			writeCalled = true
			return sentinel
		}, websocket.TextMessage, []byte("payload"))

		if !writeCalled {
			t.Fatal("expected the frame write to be attempted")
		}
		if len(stub.fatals) != 1 {
			t.Fatalf("expected exactly one fatal on write error, got %d", len(stub.fatals))
		}
		if !strings.Contains(stub.fatals[0], sentinel.Error()) {
			t.Fatalf("fatal %q does not mention the write error", stub.fatals[0])
		}
	})

	t.Run("successful write is not fatal", func(t *testing.T) {
		stub := &recordingFataler{}
		sendFrameOrFail(stub, func(int, []byte) error {
			return nil
		}, websocket.TextMessage, []byte("payload"))

		if len(stub.fatals) != 0 {
			t.Fatalf("expected no fatal on successful write, got %v", stub.fatals)
		}
	})
}

func TestWebSocket_GraphQLRejectsAliasFanOutAndNestedFragments(t *testing.T) {
	store := &countingIncidentStore{}
	gqlSrv := &GraphQLServer{incidents: store}
	if err := gqlSrv.initSchema(); err != nil {
		t.Fatalf("init schema: %v", err)
	}

	srv := &Server{
		config:  &config.Config{Server: config.ServerConfig{}},
		graphql: gqlSrv,
	}
	ts := httptest.NewServer(srv.WebSocketHandler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	sendAndRead := func(t *testing.T, query string) string {
		t.Helper()
		payload, err := json.Marshal(transportcontracts.WebSocketRequest{
			Action: "graphql",
			Query:  query,
		})
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, payload)
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatalf("set read deadline: %v", err)
		}
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		return string(msg)
	}

	t.Run("rejects 55-alias fan-out without executing resolvers", func(t *testing.T) {
		body := sendAndRead(t, buildAliasFanOutQuery(55))
		if !strings.Contains(body, "query exceeds maximum complexity") {
			t.Fatalf("response = %s, want error containing %q", body, "query exceeds maximum complexity")
		}
		if got := store.gets.Load(); got != 0 {
			t.Fatalf("incident resolver called %d times, want 0", got)
		}
	})

	t.Run("rejects nested fragment spreads exceeding max depth", func(t *testing.T) {
		body := sendAndRead(t, buildNestedFragmentDepthQuery(11))
		if !strings.Contains(body, "query exceeds maximum depth") {
			t.Fatalf("response = %s, want error containing %q", body, "query exceeds maximum depth")
		}
	})

	t.Run("allows valid query within depth and complexity limits", func(t *testing.T) {
		body := sendAndRead(t, `{ incident(id: "missing") { id status severity } }`)
		if strings.Contains(body, "query exceeds maximum") {
			t.Fatalf("valid query unexpectedly rejected: %s", body)
		}
		if got := store.gets.Load(); got != 1 {
			t.Fatalf("incident resolver called %d times, want 1", got)
		}
	})
}

func TestWebSocket_PerFrameRateLimit(t *testing.T) {
	// Per-IP RPM = 10 -> burst = 10/10 + 1 = 2 frames.
	rl := middleware.NewRateLimiter(1000, 10)
	defer rl.Stop()

	srv := &Server{
		config:    &config.Config{Server: config.ServerConfig{}},
		rateLimit: rl,
		ready:     true,
	}
	ts := httptest.NewServer(srv.WebSocketHandler())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	for i := range 2 {
		sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, []byte(`{"action":"healthz"}`))
		var resp transportcontracts.WebSocketResponse
		if err := conn.ReadJSON(&resp); err != nil {
			t.Fatalf("frame %d read response: %v", i+1, err)
		}
		if resp.Type != "result" {
			t.Fatalf("frame %d type = %q (error=%q), want result", i+1, resp.Type, resp.Error)
		}
	}

	// 3rd frame exceeds the per-IP burst and must be rejected.
	sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, []byte(`{"action":"healthz"}`))
	var limited transportcontracts.WebSocketResponse
	if err := conn.ReadJSON(&limited); err != nil {
		t.Fatalf("rate-limited frame read response: %v", err)
	}
	if limited.Type != "error" || limited.Error != "rate limit exceeded" {
		t.Fatalf("rate-limited response = %+v, want {Type:error Error:rate limit exceeded}", limited)
	}
}

func TestWebSocket_PerFrameRateLimitEnforcesAPIKeyLimit(t *testing.T) {
	// Per-API-key RPM = 10 -> burst = 2; per-IP RPM = 1000 -> burst = 101.
	// This verifies that the canonical AuthResult.KeyName from Auth.Middleware
	// is applied per frame and shared across X-API-Key and Authorization variants.
	rl := middleware.NewRateLimiter(10, 1000)
	defer rl.Stop()

	auth := middleware.NewAuth(&config.AuthenticationConfig{
		Enabled: true,
		APIKeys: []config.APIKey{
			{Name: "ws-reader", Key: "ws-test-key", Role: "reader"},
		},
	})

	srv := &Server{
		config:    &config.Config{Server: config.ServerConfig{}},
		rateLimit: rl,
		ready:     true,
	}
	ts := httptest.NewServer(auth.Middleware(srv.WebSocketHandler()))
	defer ts.Close()

	headers := http.Header{}
	headers.Set("X-API-Key", "ws-test-key")
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, headers)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	for i := range 2 {
		sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, []byte(`{"action":"healthz"}`))
		var resp transportcontracts.WebSocketResponse
		if err := conn.ReadJSON(&resp); err != nil {
			t.Fatalf("frame %d read response: %v", i+1, err)
		}
		if resp.Type != "result" {
			t.Fatalf("frame %d type = %q (error=%q), want result", i+1, resp.Type, resp.Error)
		}
	}

	sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, []byte(`{"action":"healthz"}`))
	var limited transportcontracts.WebSocketResponse
	if err := conn.ReadJSON(&limited); err != nil {
		t.Fatalf("rate-limited frame read response: %v", err)
	}
	if limited.Type != "error" || limited.Error != "rate limit exceeded" {
		t.Fatalf("rate-limited response = %+v, want {Type:error Error:rate limit exceeded}", limited)
	}

	// Reconnecting with a differently formatted Authorization header for the same
	// key must share the exhausted canonical key bucket.
	bearerHeaders := http.Header{}
	bearerHeaders.Set("Authorization", "bearer   ws-test-key")
	conn2, _, err := websocket.DefaultDialer.Dial(wsURL, bearerHeaders)
	if err != nil {
		t.Fatalf("dial bearer: %v", err)
	}
	defer conn2.Close()

	sendFrameOrFail(t, conn2.WriteMessage, websocket.TextMessage, []byte(`{"action":"healthz"}`))
	var limited2 transportcontracts.WebSocketResponse
	if err := conn2.ReadJSON(&limited2); err != nil {
		t.Fatalf("bearer rate-limited frame read response: %v", err)
	}
	if limited2.Type != "error" || limited2.Error != "rate limit exceeded" {
		t.Fatalf("bearer rate-limited response = %+v, want {Type:error Error:rate limit exceeded}", limited2)
	}
}

func TestWebSocket_TicketMintRedeemReplayAndSubprotocolNegotiation(t *testing.T) {
	srv, _ := newTestAlertsServer(t, true)
	ts := httptest.NewServer(srv.Router())
	defer ts.Close()

	// Unauthenticated POST /ws/ticket must fail with 401.
	unauthResp, err := http.Post(ts.URL+"/ws/ticket", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("unauthenticated POST /ws/ticket: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /ws/ticket status = %d, want 401", unauthResp.StatusCode)
	}

	// Authenticated POST /ws/ticket mints a single-use ticket with Cache-Control: no-store.
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/ws/ticket", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer sk-reader-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /ws/ticket: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /ws/ticket status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}

	var minted struct {
		Ticket           string `json:"ticket"`
		ExpiresAt        string `json:"expires_at"`
		ExpiresInSeconds int    `json:"expires_in_seconds"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&minted); err != nil {
		t.Fatalf("decode ticket response: %v", err)
	}
	if !strings.HasPrefix(minted.Ticket, middleware.WebSocketTicketPrefix) {
		t.Fatalf("minted ticket = %q, want prefix %q", minted.Ticket, middleware.WebSocketTicketPrefix)
	}
	if minted.ExpiresInSeconds != int(middleware.DefaultWebSocketTicketTTL.Seconds()) {
		t.Fatalf("expires_in_seconds = %d, want %d", minted.ExpiresInSeconds, int(middleware.DefaultWebSocketTicketTTL.Seconds()))
	}
	if _, err := time.Parse(time.RFC3339Nano, minted.ExpiresAt); err != nil {
		t.Fatalf("invalid expires_at %q: %v", minted.ExpiresAt, err)
	}

	// Connect to /ws using Sec-WebSocket-Protocol with loza.cortex.v1 and loza.auth.v1.<base64url(ticket)>.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	authSubprotocol := middleware.WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(minted.Ticket))
	dialer := websocket.Dialer{
		Subprotocols: []string{middleware.WebSocketCortexProtocol, authSubprotocol},
	}
	conn, upgradeResp, err := dialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial /ws with ticket: %v", err)
	}
	defer conn.Close()

	// Server must negotiate loza.cortex.v1 and never echo loza.auth.v1.*.
	if got := conn.Subprotocol(); got != middleware.WebSocketCortexProtocol {
		t.Fatalf("negotiated subprotocol = %q, want %q", got, middleware.WebSocketCortexProtocol)
	}
	if echoed := upgradeResp.Header.Get("Sec-WebSocket-Protocol"); echoed != middleware.WebSocketCortexProtocol {
		t.Fatalf("response Sec-WebSocket-Protocol = %q, want %q", echoed, middleware.WebSocketCortexProtocol)
	}

	// Verify subscribe_alerts works over the ticket-authenticated connection.
	sendFrameOrFail(t, conn.WriteMessage, websocket.TextMessage, []byte(`{"action":"subscribe_alerts"}`))
	var subResp transportcontracts.WebSocketResponse
	if err := conn.ReadJSON(&subResp); err != nil {
		t.Fatalf("read subscribe_alerts response: %v", err)
	}
	if subResp.Type != "result" {
		t.Fatalf("subscribe_alerts response = %+v, want result", subResp)
	}

	// Replaying the same ticket must fail with 401.
	_, replayResp, err := dialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected replayed ticket dial to fail")
	}
	if replayResp == nil || replayResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("replay status = %v, want 401", replayResp)
	}

	// Passing a raw API key in ?api_key= or Sec-WebSocket-Protocol must fail with 401.
	_, queryResp, err := websocket.DefaultDialer.Dial(wsURL+"?api_key=sk-reader-test", nil)
	if err == nil {
		t.Fatal("expected ?api_key= dial to fail")
	}
	if queryResp == nil || queryResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("query api_key status = %v, want 401", queryResp)
	}

	rawKeyDialer := websocket.Dialer{
		Subprotocols: []string{
			middleware.WebSocketCortexProtocol,
			middleware.WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte("sk-reader-test")),
		},
	}
	_, rawKeyResp, err := rawKeyDialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("expected raw API key subprotocol dial to fail")
	}
	if rawKeyResp == nil || rawKeyResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("raw key subprotocol status = %v, want 401", rawKeyResp)
	}
}

func TestWebSocket_TicketEndpointWhenAuthDisabled(t *testing.T) {
	srv, _ := newTestAlertsServer(t, false)
	ts := httptest.NewServer(srv.Router())
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/ws/ticket", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST /ws/ticket: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /ws/ticket status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}

	var payload struct {
		Ticket           string `json:"ticket"`
		ExpiresInSeconds int    `json:"expires_in_seconds"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Ticket != "" || payload.ExpiresInSeconds != 0 {
		t.Fatalf("auth-disabled ticket payload = %+v, want empty ticket and 0 TTL", payload)
	}
}
