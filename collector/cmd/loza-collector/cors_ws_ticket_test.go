package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	serverruntime "github.com/astraive/loza/collector/internal/server"
	"github.com/gorilla/websocket"
	_ "github.com/marcboeker/go-duckdb"
)

func TestCORSMiddlewarePolicy(t *testing.T) {
	const allowedOrigin = "https://lozana.example.test"
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"ok": "true"})
	})

	t.Run("production allows listed origin preflight and GET/POST, rejects unlisted", func(t *testing.T) {
		handler := withCORS(serverruntime.HTTPConfig{
			AllowedOrigins:           []string{allowedOrigin},
			DevAllowLocalhostOrigins: false,
		}, inner)

		// Allowed OPTIONS preflight
		req := httptest.NewRequest(http.MethodOptions, "/collectors/orders/status", nil)
		req.Header.Set("Origin", allowedOrigin)
		req.Header.Set("Access-Control-Request-Method", "GET")
		req.Header.Set("Access-Control-Request-Headers", "Authorization, X-Loza-Env, Content-Type, X-Request-Id")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("preflight status = %d, want 204", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != allowedOrigin {
			t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, allowedOrigin)
		}
		allowHeaders := rec.Header().Get("Access-Control-Allow-Headers")
		for _, h := range []string{"Authorization", "X-Loza-Env", "X-Loza-Service", "Content-Type", "X-Request-Id"} {
			if !strings.Contains(allowHeaders, h) {
				t.Fatalf("Access-Control-Allow-Headers = %q, missing %q", allowHeaders, h)
			}
		}

		// Allowed GET
		req = httptest.NewRequest(http.MethodGet, "/health", nil)
		req.Header.Set("Origin", allowedOrigin)
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("allowed GET status = %d, want 200", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != allowedOrigin {
			t.Fatalf("Access-Control-Allow-Origin = %q, want %q", got, allowedOrigin)
		}

		// Unlisted origin preflight rejected with 403 and no allow-origin
		req = httptest.NewRequest(http.MethodOptions, "/collectors/orders/lql/query", nil)
		req.Header.Set("Origin", "https://evil.example.test")
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("unlisted OPTIONS status = %d, want 403", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("unlisted OPTIONS leaked Access-Control-Allow-Origin = %q", got)
		}

		// Unlisted origin non-preflight omits allow-origin
		req = httptest.NewRequest(http.MethodPost, "/collectors/orders/lql/query", nil)
		req.Header.Set("Origin", "https://evil.example.test")
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("unlisted POST leaked Access-Control-Allow-Origin = %q", got)
		}

		// Localhost rejected when DevAllowLocalhostOrigins is false
		req = httptest.NewRequest(http.MethodOptions, "/health", nil)
		req.Header.Set("Origin", "http://localhost:3000")
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("localhost preflight in prod status = %d, want 403", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("localhost in prod leaked Access-Control-Allow-Origin = %q", got)
		}

		// Non-browser request with no Origin passes through
		req = httptest.NewRequest(http.MethodGet, "/health", nil)
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("no-origin GET status = %d, want 200", rec.Code)
		}
	})

	t.Run("development allows localhost origins but still rejects remote unlisted origins", func(t *testing.T) {
		handler := withCORS(serverruntime.HTTPConfig{
			AllowedOrigins:           []string{allowedOrigin},
			DevAllowLocalhostOrigins: true,
		}, inner)

		req := httptest.NewRequest(http.MethodOptions, "/ws/ticket", nil)
		req.Header.Set("Origin", "http://localhost:3000")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("dev localhost preflight status = %d, want 204", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3000" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want http://localhost:3000", got)
		}

		req = httptest.NewRequest(http.MethodOptions, "/health", nil)
		req.Header.Set("Origin", "https://evil.example.test")
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("dev remote unlisted preflight status = %d, want 403", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("dev remote unlisted leaked Access-Control-Allow-Origin = %q", got)
		}
	})
}

func newMultiKeyTestState(t *testing.T) (*collectorState, string) {
	t.Helper()
	apiKey := "lz_sec_live_kmulti1_supersecretvalue"
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-server-secret-value"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authDefaultCollector = "orders"
	cfg.apiKey = "" // AuthValue intentionally empty to verify multi-key WS auth
	cfg.serverConfig.HTTP.AuthEnabled = true
	cfg.serverConfig.HTTP.AuthValue = ""
	cfg.serverConfig.HTTP.AllowedOrigins = []string{"https://lozana.example.test"}
	cfg.serverConfig.HTTP.DevAllowLocalhostOrigins = true
	cfg.authKeys = []collectorAuthKey{{
		name:        "reader",
		keyID:       "kmulti1",
		secret:      "supersecretvalue",
		kind:        auth.KeyKindSecret,
		mode:        auth.ModePrivate,
		roles:       []auth.Role{auth.RoleProjectAdmin},
		collector:   "orders",
		permissions: []auth.Permission{auth.PermEventsRead, auth.PermEventsWrite},
		allowedEnvs: []string{"production"},
	}}

	state := &collectorState{cfg: cfg}
	if err := initializeAuthState(state); err != nil {
		t.Fatalf("initializeAuthState: %v", err)
	}
	return state, apiKey
}

func TestWebSocketTicketEndToEndMultiKeyAuth(t *testing.T) {
	state, apiKey := newMultiKeyTestState(t)
	mux := buildMux(state)
	srv := httptest.NewServer(withCORS(state.cfg.serverConfig.HTTP, mux))
	defer srv.Close()

	issueTicket := func(t *testing.T, path, env string) string {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+apiKey)
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("issue ticket %s: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("issue ticket %s status = %d, want 200", path, resp.StatusCode)
		}
		var body struct {
			Ticket string `json:"ticket"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode ticket response: %v", err)
		}
		if !strings.HasPrefix(body.Ticket, auth.WebSocketTicketPrefix) {
			t.Fatalf("unexpected ticket format: %q", body.Ticket)
		}
		return body.Ticket
	}

	wsBase := "ws" + strings.TrimPrefix(srv.URL, "http")

	t.Run("canonical /collectors/{collector}/ws/tail with single-use ticket and empty AuthValue", func(t *testing.T) {
		ticket := issueTicket(t, "/collectors/orders/ws/ticket", "production")
		authProto := auth.WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(ticket))

		dialer := websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol, authProto}}
		header := http.Header{"Origin": []string{"https://lozana.example.test"}}
		conn, resp, err := dialer.Dial(wsBase+"/collectors/orders/ws/tail?environment=production&level=error", header)
		if err != nil {
			if resp != nil {
				t.Fatalf("dial canonical ws/tail failed with HTTP %d: %v", resp.StatusCode, err)
			}
			t.Fatalf("dial canonical ws/tail: %v", err)
		}

		// Wait for subscriber registration
		deadline := time.Now().Add(2 * time.Second)
		for {
			state.tailMu.Lock()
			n := len(state.tailSubscribers)
			state.tailMu.Unlock()
			if n > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("tail subscriber was not registered")
			}
			time.Sleep(2 * time.Millisecond)
		}

		// Broadcast non-matching info event, cross-collector event, and matching error event.
		state.broadcastTail([]byte(`{"event_id":"evt-info","collector":"orders","environment":"production","level":"info"}`))
		state.broadcastTail([]byte(`{"event_id":"evt-other","collector":"payments","environment":"production","level":"error"}`))
		state.broadcastTail([]byte(`{"event_id":"evt-match","collector":"orders","environment":"production","level":"error"}`))

		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read ws message: %v", err)
		}
		if !strings.Contains(string(msg), `"evt-match"`) {
			t.Fatalf("received unexpected event %s, want evt-match", string(msg))
		}
		_ = conn.Close()

		// Reusing the same ticket must fail with 401 Unauthorized.
		_, reuseResp, reuseErr := dialer.Dial(wsBase+"/collectors/orders/ws/tail?environment=production", header)
		if reuseErr == nil {
			t.Fatal("expected reused ticket to fail")
		}
		if reuseResp == nil || reuseResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("reused ticket status = %v, want 401", reuseResp)
		}
	})

	t.Run("legacy /ws/tail with single-use ticket and empty AuthValue", func(t *testing.T) {
		ticket := issueTicket(t, "/ws/ticket", "production")
		authProto := auth.WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(ticket))

		dialer := websocket.Dialer{Subprotocols: []string{auth.WebSocketTailProtocol, authProto}}
		header := http.Header{"Origin": []string{"https://lozana.example.test"}}
		conn, resp, err := dialer.Dial(wsBase+"/ws/tail?environment=production", header)
		if err != nil {
			if resp != nil {
				t.Fatalf("dial legacy ws/tail failed with HTTP %d: %v", resp.StatusCode, err)
			}
			t.Fatalf("dial legacy ws/tail: %v", err)
		}
		_ = conn.Close()
	})

	t.Run("rejects tail ticket on non-tail HTTP routes even with websocket upgrade headers", func(t *testing.T) {
		cases := []struct {
			method string
			path   string
		}{
			{method: http.MethodPost, path: "/keys"},
			{method: http.MethodDelete, path: "/events/evt-123"},
			{method: http.MethodPost, path: "/lql/query"},
			{method: http.MethodPost, path: "/collectors/orders/keys"},
			{method: http.MethodDelete, path: "/collectors/orders/events/evt-123"},
			{method: http.MethodPost, path: "/collectors/orders/lql/query"},
		}
		for _, tc := range cases {
			ticket := issueTicket(t, "/collectors/orders/ws/ticket", "production")
			authProto := auth.WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(ticket))

			req, err := http.NewRequest(tc.method, srv.URL+tc.path, nil)
			if err != nil {
				t.Fatalf("new request %s %s: %v", tc.method, tc.path, err)
			}
			req.Header.Set("Origin", "https://lozana.example.test")
			req.Header.Set("X-Loza-Env", "production")
			req.Header.Set("Upgrade", "websocket")
			req.Header.Set("Connection", "upgrade")
			req.Header.Set("Sec-WebSocket-Protocol", auth.WebSocketTailProtocol+", "+authProto)

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do %s %s: %v", tc.method, tc.path, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
				t.Fatalf("%s %s with ws ticket status = %d, want 401 or 403", tc.method, tc.path, resp.StatusCode)
			}
		}
	})
}

func TestCanonicalTailLevelFilterAndWriteTimeoutExemption(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events ("timestamp" TIMESTAMP, raw VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	rows := []struct {
		ts  string
		raw string
	}{
		{"2026-12-11T00:00:01Z", `{"event_id":"h-info","timestamp":"2026-12-11T00:00:01Z","collector":"orders","environment":"production","level":"info"}`},
		{"2026-12-11T00:00:02Z", `{"event_id":"h-err","timestamp":"2026-12-11T00:00:02Z","collector":"orders","environment":"production","level":"error"}`},
		{"2026-12-11T00:00:03Z", `{"event_id":"h-other","timestamp":"2026-12-11T00:00:03Z","collector":"payments","environment":"production","level":"error"}`},
	}
	for _, r := range rows {
		if _, err := db.Exec(`INSERT INTO events VALUES (CAST(? AS TIMESTAMP), ?)`, r.ts, r.raw); err != nil {
			t.Fatalf("insert row: %v", err)
		}
	}

	state, apiKey := newMultiKeyTestState(t)
	state.queryDB = db
	state.cfg.duckDBTable = "events"
	state.cfg.duckDBRawColumn = "raw"

	mux := buildMux(state)
	handler := withSecurityHeaders(withCORS(state.cfg.serverConfig.HTTP, withResponseCompression(mux)))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &http.Server{
		Handler:      handler,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+ln.Addr().String()+"/collectors/orders/tail?level=error", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("X-Loza-Env", "production")
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET canonical tail: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("canonical tail status = %d, want 200", resp.StatusCode)
	}

	var bodyReader io.Reader = resp.Body
	if resp.Header.Get("Content-Encoding") == "gzip" {
		gr, err := gzip.NewReader(resp.Body)
		if err != nil {
			t.Fatalf("gzip reader: %v", err)
		}
		defer gr.Close()
		bodyReader = gr
	}

	scanner := bufio.NewScanner(bodyReader)
	if !scanner.Scan() {
		t.Fatalf("expected historical error event, err=%v", scanner.Err())
	}
	if !strings.Contains(scanner.Text(), `"h-err"`) {
		t.Fatalf("first event = %s, want h-err", scanner.Text())
	}

	// Wait longer than the server's 50ms WriteTimeout to prove streaming responses
	// are exempt from WriteTimeout even through compressedResponseWriter.
	time.Sleep(150 * time.Millisecond)

	state.broadcastTail([]byte(`{"event_id":"live-info","collector":"orders","environment":"production","level":"info"}`))
	state.broadcastTail([]byte(`{"event_id":"live-err","collector":"orders","environment":"production","level":"error"}`))

	if !scanner.Scan() {
		t.Fatalf("expected live error event after WriteTimeout, err=%v", scanner.Err())
	}
	if !strings.Contains(scanner.Text(), `"live-err"`) {
		t.Fatalf("second event = %s, want live-err", scanner.Text())
	}
}

func TestParseAndMatchTailLevelFilter(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/tail?level=error", nil)
	filters, err := serverruntime.ParseTailFilters(req)
	if err != nil {
		t.Fatalf("ParseTailFilters: %v", err)
	}
	if filters.Level != "error" {
		t.Fatalf("filters.Level = %q, want error", filters.Level)
	}
	if !serverruntime.RawMatchesTailFilters([]byte(`{"level":"ERROR"}`), filters) {
		t.Fatal("expected case-insensitive level match")
	}
	if serverruntime.RawMatchesTailFilters([]byte(`{"level":"info"}`), filters) {
		t.Fatal("expected info not to match level=error")
	}
}
