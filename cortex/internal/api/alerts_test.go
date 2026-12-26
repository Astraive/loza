package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
	transportcontracts "github.com/astraive/loza/spec/transport/contracts"
	"github.com/gorilla/websocket"
)

type apiStubQueryExecutor struct {
	rows []map[string]any
}

func (a *apiStubQueryExecutor) QueryLQL(_ context.Context, _ string, _ int) ([]map[string]any, error) {
	return a.rows, nil
}

func newTestAlertsServer(t *testing.T, authEnabled bool) (*Server, *storage.DuckDBStorage) {
	t.Helper()
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("config.Default: %v", err)
	}
	cfg.Storage.Backend = "duckdb"
	cfg.Storage.DuckDB.Path = ":memory:"
	cfg.RateLimit.Enabled = false
	cfg.Alerts.AllowPrivateWebhooks = false
	cfg.Authentication.Enabled = authEnabled
	if authEnabled {
		cfg.Authentication.APIKeys = []config.APIKey{
			{Name: "reader-key", Key: "sk-reader-test", Role: "reader"},
			{Name: "writer-key", Key: "sk-writer-test", Role: "writer"},
		}
	}

	stor, err := storage.NewDuckDBStorage(":memory:")
	if err != nil {
		t.Fatalf("NewDuckDBStorage: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(context.Background()); err != nil {
		t.Fatalf("stor.Init: %v", err)
	}

	srv := NewServer(cfg, stor)
	srv.SetAlertQueryExecutor(&apiStubQueryExecutor{rows: []map[string]any{{"count": 142}}})
	t.Cleanup(srv.Stop)
	return srv, stor
}

func TestAlertsAPI_RBACEnforcement(t *testing.T) {
	srv, _ := newTestAlertsServer(t, true)
	router := srv.Router()

	doReq := func(method, path, key string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		return rr
	}

	// Unauthenticated -> 401
	if rr := doReq(http.MethodGet, "/alerts/monitors", "", nil); rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET /alerts/monitors = %d, want 401", rr.Code)
	}

	// Reader can list monitors, history, channels -> 200
	for _, path := range []string{"/alerts/monitors", "/alerts/history", "/alerts/channels"} {
		if rr := doReq(http.MethodGet, path, "sk-reader-test", nil); rr.Code != http.StatusOK {
			t.Fatalf("reader GET %s = %d, want 200", path, rr.Code)
		}
	}

	// Reader cannot create monitor or channel -> 403
	monPayload := map[string]any{
		"name":             "High Error Rate",
		"query":            `from events | where level = "error" | summarize count()`,
		"operator":         ">",
		"threshold":        100,
		"window":           "1m",
		"interval_seconds": 60,
		"severity":         "critical",
		"enabled":          true,
	}
	if rr := doReq(http.MethodPost, "/alerts/monitors", "sk-reader-test", monPayload); rr.Code != http.StatusForbidden {
		t.Fatalf("reader POST /alerts/monitors = %d, want 403", rr.Code)
	}

	// Writer can create monitor -> 201
	createRR := doReq(http.MethodPost, "/alerts/monitors", "sk-writer-test", monPayload)
	if createRR.Code != http.StatusCreated {
		t.Fatalf("writer POST /alerts/monitors = %d body=%s", createRR.Code, createRR.Body.String())
	}
	var created models.AlertMonitor
	_ = json.NewDecoder(createRR.Body).Decode(&created)
	if created.ID == "" {
		t.Fatal("expected created monitor ID")
	}

	// Reader cannot silence or delete -> 403
	if rr := doReq(http.MethodPost, "/alerts/monitors/"+created.ID+"/silence", "sk-reader-test", map[string]any{"duration_minutes": 30}); rr.Code != http.StatusForbidden {
		t.Fatalf("reader POST silence = %d, want 403", rr.Code)
	}
	if rr := doReq(http.MethodDelete, "/alerts/monitors/"+created.ID, "sk-reader-test", nil); rr.Code != http.StatusForbidden {
		t.Fatalf("reader DELETE monitor = %d, want 403", rr.Code)
	}

	// Writer can test, silence, unsilence, and delete
	if rr := doReq(http.MethodPost, "/alerts/monitors/"+created.ID+"/test?record=true", "sk-writer-test", nil); rr.Code != http.StatusOK {
		t.Fatalf("writer POST test = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := doReq(http.MethodPost, "/alerts/monitors/"+created.ID+"/silence", "sk-writer-test", map[string]any{"duration_minutes": 30, "reason": "deploy"}); rr.Code != http.StatusCreated {
		t.Fatalf("writer POST silence = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := doReq(http.MethodGet, "/alerts/monitors/"+created.ID+"/history", "sk-reader-test", nil); rr.Code != http.StatusOK {
		t.Fatalf("reader GET history = %d", rr.Code)
	}
	if rr := doReq(http.MethodDelete, "/alerts/monitors/"+created.ID+"/silence", "sk-writer-test", nil); rr.Code != http.StatusOK {
		t.Fatalf("writer DELETE silence = %d", rr.Code)
	}
	if rr := doReq(http.MethodDelete, "/alerts/monitors/"+created.ID, "sk-writer-test", nil); rr.Code != http.StatusOK {
		t.Fatalf("writer DELETE monitor = %d", rr.Code)
	}
}

func TestAlertsAPI_ChannelSecretMaskingAndSSRF(t *testing.T) {
	srv, stor := newTestAlertsServer(t, false)
	router := srv.Router()

	// Private webhook URL blocked by default -> 400
	badBody := `{"name":"Internal","type":"webhook","enabled":true,"config":{"url":"http://127.0.0.1:8080/hook"}}`
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(badBody)))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for loopback webhook URL, got %d (%s)", rr.Code, rr.Body.String())
	}

	// Create valid PagerDuty channel with write-only routing_key
	pdBody := `{"name":"PagerDuty On-Call","type":"pagerduty","enabled":true,"config":{"urgency":"high"},"secrets":{"routing_key":"pd-secret-key-123"}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(pdBody)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d (%s)", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "pd-secret-key-123") {
		t.Fatalf("response leaked plaintext routing_key: %s", rr.Body.String())
	}
	var created models.NotificationChannel
	_ = json.NewDecoder(rr.Body).Decode(&created)
	if !created.HasSecret || created.Config["routing_key"] != models.MaskedSecretPlaceholder {
		t.Fatalf("expected masked secret indicator, got %+v", created)
	}

	// Update channel without re-sending secret -> preserves existing secret in storage
	updBody := `{"name":"PagerDuty Primary","type":"pagerduty","enabled":true,"config":{"urgency":"high","routing_key":"••••••••"}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPut, "/alerts/channels/"+created.ID, strings.NewReader(updBody)))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 on update, got %d (%s)", rr.Code, rr.Body.String())
	}
	stored, err := stor.Alerts().GetChannel(context.Background(), created.ID)
	if err != nil || stored.Secrets["routing_key"] != "pd-secret-key-123" {
		t.Fatalf("expected stored routing_key preserved, got %+v err=%v", stored, err)
	}
}

func TestWebSocket_AlertUpdateBroadcast(t *testing.T) {
	srv, _ := newTestAlertsServer(t, false)
	ts := httptest.NewServer(srv.Router())
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial ws: %v", err)
	}
	defer conn.Close()

	// Subscribe to alert updates
	if err := conn.WriteJSON(transportcontracts.WebSocketRequest{Action: "subscribe_alerts"}); err != nil {
		t.Fatalf("write subscribe_alerts: %v", err)
	}
	var subAck transportcontracts.WebSocketResponse
	if err := conn.ReadJSON(&subAck); err != nil || subAck.Type != "result" {
		t.Fatalf("expected subscribe_alerts ack, got %+v err=%v", subAck, err)
	}

	// Create a monitor via HTTP -> should push alert_update frame over WS
	body := `{"name":"WS Test Monitor","query":"from events | summarize count()","operator":">","threshold":5,"window":"1m","interval_seconds":60,"severity":"warning","enabled":true}`
	resp, err := http.Post(ts.URL+"/alerts/monitors", "application/json", strings.NewReader(body))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /alerts/monitors: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	var update transportcontracts.WebSocketResponse
	if err := conn.ReadJSON(&update); err != nil {
		t.Fatalf("read alert_update: %v", err)
	}
	if update.Type != "alert_update" {
		t.Fatalf("expected type=alert_update, got %+v", update)
	}
}

func TestAlertsAPI_EmailChannelValidationAndSanitizedTestErrors(t *testing.T) {
	srv, stor := newTestAlertsServer(t, false)
	router := srv.Router()

	// Invalid/unsafe email configs must be rejected with 400 on POST /alerts/channels
	badCreatePayloads := []struct {
		name string
		body string
	}{
		{
			name: "private loopback smtp_host",
			body: `{"name":"Local SMTP","type":"email","enabled":true,"config":{"smtp_host":"127.0.0.1","smtp_port":25,"to":"ops@example.com"}}`,
		},
		{
			name: "link-local metadata smtp_host",
			body: `{"name":"Metadata SMTP","type":"email","enabled":true,"config":{"smtp_host":"169.254.169.254","smtp_port":80,"to":"ops@example.com"}}`,
		},
		{
			name: "invalid smtp_port out of range",
			body: `{"name":"Bad Port","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":70000,"to":"ops@example.com"}}`,
		},
		{
			name: "CRLF injection in to address",
			body: `{"name":"Injected To","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":587,"to":"ops@example.com\r\nBcc: evil@example.com"}}`,
		},
		{
			name: "CRLF injection in from address",
			body: `{"name":"Injected From","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":587,"from":"alerts@example.com\r\n","to":"ops@example.com"}}`,
		},
	}

	for _, tc := range badCreatePayloads {
		t.Run("create/"+tc.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(tc.body)))
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for %s, got %d (%s)", tc.name, rr.Code, rr.Body.String())
			}
		})
	}

	// Valid email channel with numeric smtp_port succeeds -> 201
	goodBody := `{"name":"Ops Email","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":587,"from":"alerts@example.com","recipients":["ops@example.com"]}}`
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(goodBody)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201 for valid email channel, got %d (%s)", rr.Code, rr.Body.String())
	}
	var created models.NotificationChannel
	if err := json.NewDecoder(rr.Body).Decode(&created); err != nil {
		t.Fatalf("decode created channel: %v", err)
	}

	// PUT /alerts/channels/{channel_id} with private smtp_host or invalid port -> 400
	badUpdatePayloads := []string{
		`{"name":"Ops Email","type":"email","enabled":true,"config":{"smtp_host":"127.0.0.1","smtp_port":25,"to":"ops@example.com"}}`,
		`{"name":"Ops Email","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":0,"to":"ops@example.com"}}`,
		`{"name":"Ops Email","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":587,"recipients":["ops@example.com\nX-Evil: 1"]}}`,
	}
	for i, body := range badUpdatePayloads {
		rr = httptest.NewRecorder()
		router.ServeHTTP(rr, httptest.NewRequest(http.MethodPut, "/alerts/channels/"+created.ID, strings.NewReader(body)))
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("update case %d: expected 400, got %d (%s)", i, rr.Code, rr.Body.String())
		}
	}

	// Test send-time SSRF redaction via POST /alerts/channels/{id}/test
	// Save a pre-existing channel pointing to loopback directly in storage to simulate legacy/DB-level data.
	ssrfCh := &models.NotificationChannel{
		ID:      "ch-legacy-ssrf",
		Name:    "Legacy Internal SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": "127.0.0.1",
			"smtp_port": float64(25),
			"to":        "ops@example.com",
		},
	}
	if err := stor.Alerts().SaveChannel(context.Background(), ssrfCh); err != nil {
		t.Fatalf("SaveChannel: %v", err)
	}
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels/"+ssrfCh.ID+"/test", nil))
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 for blocked email test, got %d (%s)", rr.Code, rr.Body.String())
	}
	var ssrfResp struct {
		Delivery models.NotificationDelivery `json:"delivery"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&ssrfResp); err != nil {
		t.Fatalf("decode test response: %v", err)
	}
	if ssrfResp.Delivery.Error != "destination blocked by network policy" {
		t.Fatalf("expected sanitized blocked error, got %q", ssrfResp.Delivery.Error)
	}
	if strings.Contains(ssrfResp.Delivery.Error, "127.0.0.1") {
		t.Fatalf("test error leaked IP: %q", ssrfResp.Delivery.Error)
	}

	// Test SMTP banner / dial error redaction with AllowPrivateWebhooks=true
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_, _ = conn.Write([]byte("550 5.7.1 secret-banner.internal rejected connection\r\n"))
			_ = conn.Close()
		}
	}()
	host, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	cfgPriv, err := config.Default()
	if err != nil {
		t.Fatalf("config.Default: %v", err)
	}
	cfgPriv.Storage.Backend = "duckdb"
	cfgPriv.Storage.DuckDB.Path = ":memory:"
	cfgPriv.RateLimit.Enabled = false
	cfgPriv.Alerts.AllowPrivateWebhooks = true
	cfgPriv.Alerts.MaxRetries = 1
	cfgPriv.Authentication.Enabled = false

	storPriv, err := storage.NewDuckDBStorage(":memory:")
	if err != nil {
		t.Fatalf("NewDuckDBStorage: %v", err)
	}
	t.Cleanup(func() { _ = storPriv.Close() })
	if err := storPriv.Init(context.Background()); err != nil {
		t.Fatalf("storPriv.Init: %v", err)
	}
	srvPriv := NewServer(cfgPriv, storPriv)
	t.Cleanup(srvPriv.Stop)

	bannerCh := &models.NotificationChannel{
		ID:      "ch-banner-test",
		Name:    "Private SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": host,
			"smtp_port": port,
			"to":        "ops@example.com",
		},
	}
	if err := storPriv.Alerts().SaveChannel(context.Background(), bannerCh); err != nil {
		t.Fatalf("SaveChannel: %v", err)
	}

	rr = httptest.NewRecorder()
	srvPriv.Router().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels/"+bannerCh.ID+"/test", nil))
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 for failed SMTP test, got %d (%s)", rr.Code, rr.Body.String())
	}
	var bannerResp struct {
		Delivery models.NotificationDelivery `json:"delivery"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&bannerResp); err != nil {
		t.Fatalf("decode banner test response: %v", err)
	}
	if bannerResp.Delivery.Error != "email delivery failed" {
		t.Fatalf("expected sanitized email error, got %q", bannerResp.Delivery.Error)
	}
	for _, leaked := range []string{"550", "secret-banner.internal", "dial tcp", "127.0.0.1"} {
		if strings.Contains(bannerResp.Delivery.Error, leaked) {
			t.Fatalf("test response leaked %q: %q", leaked, bannerResp.Delivery.Error)
		}
	}
}
