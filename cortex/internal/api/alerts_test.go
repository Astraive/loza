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

func TestAlertsAPI_DestinationChangeRequiresSecretReentry(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("config.Default: %v", err)
	}
	cfg.Storage.Backend = "duckdb"
	cfg.Storage.DuckDB.Path = ":memory:"
	cfg.RateLimit.Enabled = false
	cfg.Alerts.AllowPrivateWebhooks = true
	cfg.Authentication.Enabled = false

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
	router := srv.Router()

	doJSON := func(method, path, body string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rr, req)
		return rr
	}

	t.Run("webhook destination swap does not leak canary token and rejects masked placeholders", func(t *testing.T) {
		origListener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer origListener.Close()

		var capturedAuth string
		var capturedSig string
		swappedListener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			capturedAuth = r.Header.Get("Authorization")
			capturedSig = r.Header.Get("X-Loza-Signature")
			w.WriteHeader(http.StatusOK)
		}))
		defer swappedListener.Close()

		// 1. Create webhook pointing to origListener with canary token and HMAC secret.
		createBody := `{"name":"admin-webhook","type":"webhook","enabled":true,"config":{"url":"` + origListener.URL + `/orig"},"secrets":{"token":"canary-webhook-token-9f3a","secret":"canary-hmac-secret"}}`
		rr := doJSON(http.MethodPost, "/alerts/channels", createBody)
		if rr.Code != http.StatusCreated {
			t.Fatalf("POST /alerts/channels = %d (%s)", rr.Code, rr.Body.String())
		}
		var created models.NotificationChannel
		if err := json.NewDecoder(rr.Body).Decode(&created); err != nil {
			t.Fatalf("decode created channel: %v", err)
		}

		// 2. Non-destination update (name/enabled) with masked placeholder preserves secrets.
		sameDestBody := `{"name":"admin-webhook-renamed","type":"webhook","enabled":false,"config":{"url":"` + origListener.URL + `/orig","token":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, sameDestBody)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT non-destination edit = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, err := stor.Alerts().GetChannel(context.Background(), created.ID)
		if err != nil || stored.Secrets["token"] != "canary-webhook-token-9f3a" || stored.Secrets["secret"] != "canary-hmac-secret" {
			t.Fatalf("expected secrets preserved on non-destination edit, got %+v err=%v", stored, err)
		}

		// 3. Destination change with masked placeholder in config -> 400 Bad Request.
		maskedConfigBody := `{"name":"admin-webhook","type":"webhook","enabled":true,"config":{"url":"` + swappedListener.URL + `/capture","token":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, maskedConfigBody)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("PUT changed destination with masked config secret = %d (%s), want 400", rr.Code, rr.Body.String())
		}

		// 4. Destination change with masked placeholder in secrets -> 400 Bad Request.
		maskedSecretsBody := `{"name":"admin-webhook","type":"webhook","enabled":true,"config":{"url":"` + swappedListener.URL + `/capture"},"secrets":{"token":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, maskedSecretsBody)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("PUT changed destination with masked secrets field = %d (%s), want 400", rr.Code, rr.Body.String())
		}

		// Confirm original channel and secrets are still intact after rejected updates.
		stored, err = stor.Alerts().GetChannel(context.Background(), created.ID)
		if err != nil || stored.Secrets["token"] != "canary-webhook-token-9f3a" {
			t.Fatalf("expected original secrets untouched after 400, got %+v err=%v", stored, err)
		}

		// 5. Destination change omitting secrets -> clears old secrets, swapped listener receives no canary token.
		swapOmitBody := `{"name":"admin-webhook","type":"webhook","enabled":true,"config":{"url":"` + swappedListener.URL + `/capture"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, swapOmitBody)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT changed destination omitting secrets = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, err = stor.Alerts().GetChannel(context.Background(), created.ID)
		if err != nil {
			t.Fatalf("GetChannel: %v", err)
		}
		if len(stored.Secrets) != 0 {
			t.Fatalf("expected old secrets cleared on destination change, got %+v", stored.Secrets)
		}

		// Test delivery to swappedListener: must NOT receive Authorization or X-Loza-Signature.
		rr = doJSON(http.MethodPost, "/alerts/channels/"+created.ID+"/test", "")
		if rr.Code != http.StatusOK {
			t.Fatalf("POST /test = %d (%s)", rr.Code, rr.Body.String())
		}
		if capturedAuth != "" || capturedSig != "" {
			t.Fatalf("swapped listener leaked secret headers: Authorization=%q X-Loza-Signature=%q", capturedAuth, capturedSig)
		}

		// 6. Destination change with fresh secret -> updates to new secret only.
		swapNewSecretBody := `{"name":"admin-webhook","type":"webhook","enabled":true,"config":{"url":"` + origListener.URL + `/v2"},"secrets":{"token":"fresh-token-456"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, swapNewSecretBody)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT changed destination with new secret = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, err = stor.Alerts().GetChannel(context.Background(), created.ID)
		if err != nil || stored.Secrets["token"] != "fresh-token-456" || stored.Secrets["secret"] != "" {
			t.Fatalf("expected only fresh-token-456 stored, got %+v err=%v", stored, err)
		}
	})

	t.Run("pagerduty events_url change requires fresh routing_key", func(t *testing.T) {
		createBody := `{"name":"PD","type":"pagerduty","enabled":true,"config":{"urgency":"high"},"secrets":{"routing_key":"pd-orig-key"}}`
		rr := doJSON(http.MethodPost, "/alerts/channels", createBody)
		if rr.Code != http.StatusCreated {
			t.Fatalf("POST pagerduty = %d (%s)", rr.Code, rr.Body.String())
		}
		var created models.NotificationChannel
		_ = json.NewDecoder(rr.Body).Decode(&created)

		// Equivalent explicit default events_url preserves routing_key.
		sameBody := `{"name":"PD Renamed","type":"pagerduty","enabled":true,"config":{"events_url":"https://events.pagerduty.com/v2/enqueue","routing_key":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, sameBody)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT equivalent default events_url = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ := stor.Alerts().GetChannel(context.Background(), created.ID)
		if stored.Secrets["routing_key"] != "pd-orig-key" {
			t.Fatalf("expected routing_key preserved, got %+v", stored.Secrets)
		}

		// Changed events_url with masked placeholder -> 400.
		maskedSwap := `{"name":"PD","type":"pagerduty","enabled":true,"config":{"events_url":"https://evil.example/v2/enqueue","routing_key":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, maskedSwap)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("PUT changed events_url with masked placeholder = %d (%s), want 400", rr.Code, rr.Body.String())
		}

		// Changed events_url omitting routing_key -> 400 (routing_key required, old one not merged).
		omitSwap := `{"name":"PD","type":"pagerduty","enabled":true,"config":{"events_url":"https://evil.example/v2/enqueue"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, omitSwap)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("PUT changed events_url omitting routing_key = %d (%s), want 400", rr.Code, rr.Body.String())
		}

		// Changed events_url with new routing_key -> 200 and updates secret.
		newKeySwap := `{"name":"PD","type":"pagerduty","enabled":true,"config":{"events_url":"https://custom-pd.example/v2/enqueue"},"secrets":{"routing_key":"pd-new-key"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, newKeySwap)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT changed events_url with new routing_key = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ = stor.Alerts().GetChannel(context.Background(), created.ID)
		if stored.Secrets["routing_key"] != "pd-new-key" {
			t.Fatalf("expected routing_key updated to pd-new-key, got %+v", stored.Secrets)
		}
	})

	t.Run("email smtp_host and smtp_port changes require fresh smtp_password", func(t *testing.T) {
		createBody := `{"name":"Email Ops","type":"email","enabled":true,"config":{"smtp_host":"smtp.orig.example","smtp_user":"alerts@orig.example","to":"ops@orig.example"},"secrets":{"smtp_password":"smtp-secret-orig"}}`
		rr := doJSON(http.MethodPost, "/alerts/channels", createBody)
		if rr.Code != http.StatusCreated {
			t.Fatalf("POST email = %d (%s)", rr.Code, rr.Body.String())
		}
		var created models.NotificationChannel
		_ = json.NewDecoder(rr.Body).Decode(&created)

		// Updating recipients and explicit default port 587 preserves smtp_password.
		sameDest := `{"name":"Email Ops","type":"email","enabled":true,"config":{"smtp_host":"smtp.orig.example","smtp_port":"587","smtp_user":"alerts@orig.example","to":"oncall@orig.example","smtp_password":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, sameDest)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT email recipients edit = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ := stor.Alerts().GetChannel(context.Background(), created.ID)
		if stored.Secrets["smtp_password"] != "smtp-secret-orig" {
			t.Fatalf("expected smtp_password preserved, got %+v", stored.Secrets)
		}

		// Changing smtp_port with masked placeholder -> 400.
		portSwapMasked := `{"name":"Email Ops","type":"email","enabled":true,"config":{"smtp_host":"smtp.orig.example","smtp_port":"2525","smtp_user":"alerts@orig.example","to":"oncall@orig.example","smtp_password":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, portSwapMasked)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("PUT email smtp_port change with masked placeholder = %d (%s), want 400", rr.Code, rr.Body.String())
		}

		// Changing smtp_host omitting password -> clears smtp_password.
		hostSwapOmit := `{"name":"Email Ops","type":"email","enabled":true,"config":{"smtp_host":"smtp.evil.example","smtp_port":"587","smtp_user":"alerts@orig.example","to":"oncall@orig.example"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, hostSwapOmit)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT email smtp_host change omitting password = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ = stor.Alerts().GetChannel(context.Background(), created.ID)
		if stored.Secrets["smtp_password"] != "" {
			t.Fatalf("expected smtp_password cleared on smtp_host change, got %+v", stored.Secrets)
		}

		// Changing smtp_host with fresh password -> updates smtp_password.
		hostSwapNew := `{"name":"Email Ops","type":"email","enabled":true,"config":{"smtp_host":"smtp.new.example","smtp_port":"587","smtp_user":"alerts@new.example","to":"oncall@orig.example"},"secrets":{"smtp_password":"smtp-secret-new"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, hostSwapNew)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT email smtp_host change with new password = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ = stor.Alerts().GetChannel(context.Background(), created.ID)
		if stored.Secrets["smtp_password"] != "smtp-secret-new" {
			t.Fatalf("expected smtp_password updated to smtp-secret-new, got %+v", stored.Secrets)
		}
	})

	t.Run("cross-type update clears secrets and rejects masked placeholders", func(t *testing.T) {
		createBody := `{"name":"Slack Ops","type":"slack","enabled":true,"config":{"channel":"#ops"},"secrets":{"webhook_url":"https://hooks.slack.com/services/T/B/X","token":"slack-secret"}}`
		rr := doJSON(http.MethodPost, "/alerts/channels", createBody)
		if rr.Code != http.StatusCreated {
			t.Fatalf("POST slack = %d (%s)", rr.Code, rr.Body.String())
		}
		var created models.NotificationChannel
		_ = json.NewDecoder(rr.Body).Decode(&created)

		// Updating Slack channel name preserves webhook_url and token.
		sameType := `{"name":"Slack Ops","type":"slack","enabled":true,"config":{"channel":"#alerts","webhook_url":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, sameType)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT slack channel rename = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ := stor.Alerts().GetChannel(context.Background(), created.ID)
		if stored.Secrets["webhook_url"] != "https://hooks.slack.com/services/T/B/X" || stored.Secrets["token"] != "slack-secret" {
			t.Fatalf("expected slack secrets preserved, got %+v", stored.Secrets)
		}

		// Cross-type update slack -> webhook with masked placeholder -> 400.
		crossMasked := `{"name":"Webhook Ops","type":"webhook","enabled":true,"config":{"url":"https://hooks.example.com/alert","token":"` + models.MaskedSecretPlaceholder + `"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, crossMasked)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("PUT cross-type with masked placeholder = %d (%s), want 400", rr.Code, rr.Body.String())
		}

		// Cross-type update slack -> webhook omitting secrets -> does not carry over old secrets.
		crossOmit := `{"name":"Webhook Ops","type":"webhook","enabled":true,"config":{"url":"https://hooks.example.com/alert"}}`
		rr = doJSON(http.MethodPut, "/alerts/channels/"+created.ID, crossOmit)
		if rr.Code != http.StatusOK {
			t.Fatalf("PUT cross-type omitting secrets = %d (%s)", rr.Code, rr.Body.String())
		}
		stored, _ = stor.Alerts().GetChannel(context.Background(), created.ID)
		if len(stored.Secrets) != 0 {
			t.Fatalf("expected no secrets carried over on cross-type update, got %+v", stored.Secrets)
		}
	})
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
