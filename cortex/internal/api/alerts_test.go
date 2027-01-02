package api

import (
	"bytes"
	"context"
	"encoding/json"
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

func TestAlertsAPI_EmailAndWebhookCanonicalAndLegacyContracts(t *testing.T) {
	srv, stor := newTestAlertsServer(t, false)
	router := srv.Router()

	// 1. Canonical Email channel -> 201, smtp_password masked, preserved on update
	canonicalEmail := `{"name":"Canonical Email","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":"2525","smtp_user":"alerts@example.com","from":"alerts@example.com","recipients":["oncall@example.com","sre@example.com"]},"secrets":{"smtp_password":"smtp-secret-canonical"}}`
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(canonicalEmail)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201 for canonical email channel, got %d (%s)", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "smtp-secret-canonical") {
		t.Fatalf("response leaked plaintext smtp_password: %s", rr.Body.String())
	}
	var createdCanonical models.NotificationChannel
	_ = json.NewDecoder(rr.Body).Decode(&createdCanonical)
	if !createdCanonical.HasSecret || createdCanonical.Config["smtp_password"] != models.MaskedSecretPlaceholder {
		t.Fatalf("expected masked smtp_password, got %+v", createdCanonical)
	}

	// Update canonical email without re-entering secrets -> preserves smtp_password
	updCanonical := `{"name":"Canonical Email Updated","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":"2525","smtp_user":"alerts@example.com","recipients":["oncall@example.com"]}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPut, "/alerts/channels/"+createdCanonical.ID, strings.NewReader(updCanonical)))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 updating canonical email, got %d (%s)", rr.Code, rr.Body.String())
	}
	storedEmail, err := stor.Alerts().GetChannel(context.Background(), createdCanonical.ID)
	if err != nil || storedEmail.Secrets["smtp_password"] != "smtp-secret-canonical" {
		t.Fatalf("expected smtp_password preserved, got %+v err=%v", storedEmail, err)
	}

	// 2. Legacy Email payload (array config.to, numeric smtp_port, config.username, secrets.password) -> 201
	legacyEmail := `{"name":"Legacy Email","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":2525,"username":"legacy-user","to":["oncall@example.com","sre@example.com"]},"secrets":{"password":"smtp-secret-legacy"}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(legacyEmail)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201 for legacy email channel, got %d (%s)", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "smtp-secret-legacy") {
		t.Fatalf("response leaked plaintext legacy password: %s", rr.Body.String())
	}

	// 3. Invalid smtp_port -> 400
	badPortEmail := `{"name":"Bad Port Email","type":"email","enabled":true,"config":{"smtp_host":"smtp.example.com","smtp_port":"99999","recipients":["oncall@example.com"]}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(badPortEmail)))
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for out-of-range smtp_port, got %d (%s)", rr.Code, rr.Body.String())
	}

	// 4. Legacy Webhook with bearer_token (in secrets and in config) -> 201, masked, never leaked, preserved on update
	legacyWebhook := `{"name":"Legacy Webhook","type":"webhook","enabled":true,"config":{"bearer_token":"wh-legacy-bearer-secret"},"secrets":{"url":"https://api.example.com/webhooks/alerts"}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/alerts/channels", strings.NewReader(legacyWebhook)))
	if rr.Code != http.StatusCreated {
		t.Fatalf("expected 201 for legacy webhook channel, got %d (%s)", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "wh-legacy-bearer-secret") {
		t.Fatalf("response leaked plaintext bearer_token: %s", rr.Body.String())
	}
	var createdWebhook models.NotificationChannel
	_ = json.NewDecoder(rr.Body).Decode(&createdWebhook)
	if !createdWebhook.HasSecret || createdWebhook.Config["bearer_token"] != models.MaskedSecretPlaceholder {
		t.Fatalf("expected masked bearer_token indicator, got %+v", createdWebhook)
	}

	updWebhook := `{"name":"Legacy Webhook Updated","type":"webhook","enabled":true,"config":{}}`
	rr = httptest.NewRecorder()
	router.ServeHTTP(rr, httptest.NewRequest(http.MethodPut, "/alerts/channels/"+createdWebhook.ID, strings.NewReader(updWebhook)))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 updating legacy webhook, got %d (%s)", rr.Code, rr.Body.String())
	}
	storedWebhook, err := stor.Alerts().GetChannel(context.Background(), createdWebhook.ID)
	if err != nil || storedWebhook.Secrets["bearer_token"] != "wh-legacy-bearer-secret" {
		t.Fatalf("expected bearer_token preserved, got %+v err=%v", storedWebhook, err)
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
