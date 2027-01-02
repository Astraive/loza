package alerts

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

type stubQueryExecutor struct {
	fn func(ctx context.Context, query string, limit int) ([]map[string]any, error)
}

func (s *stubQueryExecutor) QueryLQL(ctx context.Context, query string, limit int) ([]map[string]any, error) {
	return s.fn(ctx, query, limit)
}

func TestInjectRollingWindow(t *testing.T) {
	tests := []struct {
		name   string
		query  string
		window string
		want   string
	}{
		{
			name:   "injects after from stage with pipeline",
			query:  `from events | where level = "error" | summarize count()`,
			window: "1m",
			want:   `from events | where timestamp >= ago(1m) | where level = "error" | summarize count()`,
		},
		{
			name:   "injects after bare from stage",
			query:  `from events`,
			window: "10m",
			want:   `from events | where timestamp >= ago(10m)`,
		},
		{
			name:   "skips when window is none",
			query:  `from events | where level = "error" | summarize count()`,
			window: "none",
			want:   `from events | where level = "error" | summarize count()`,
		},
		{
			name:   "skips when query already has timestamp filter",
			query:  `from events | where timestamp >= ago(30m) | summarize count()`,
			window: "1m",
			want:   `from events | where timestamp >= ago(30m) | summarize count()`,
		},
		{
			name:   "skips when query already has explicit timestamp comparison",
			query:  `from events | where timestamp > "2026-01-01T00:00:00Z" | summarize count()`,
			window: "5m",
			want:   `from events | where timestamp > "2026-01-01T00:00:00Z" | summarize count()`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := InjectRollingWindow(tc.query, tc.window)
			if got != tc.want {
				t.Fatalf("InjectRollingWindow(%q, %q) = %q, want %q", tc.query, tc.window, got, tc.want)
			}
		})
	}
}

func TestValidateDestinationURL_BlocksPrivateByDefault(t *testing.T) {
	blocked := []string{
		"http://127.0.0.1:8080/hook",
		"http://localhost:9000/hook",
		"http://[::1]:8080/hook",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.5/hook",
		"http://192.168.1.10/hook",
		"http://172.16.0.1/hook",
		"ftp://example.com/hook",
	}
	for _, u := range blocked {
		if err := ValidateDestinationURL(u, false); err == nil {
			t.Errorf("expected ValidateDestinationURL(%q, false) to fail", u)
		}
	}

	if err := ValidateDestinationURL("https://hooks.slack.com/services/T/B/X", false); err != nil {
		t.Errorf("expected public https URL to pass, got %v", err)
	}
	if err := ValidateDestinationURL("http://127.0.0.1:8080/hook", true); err != nil {
		t.Errorf("expected loopback URL to pass when allowPrivate=true, got %v", err)
	}
}

func TestEvaluator_StateMachineHysteresisIncidentsNotificationsAndSilence(t *testing.T) {
	stor, err := storage.NewDuckDBStorage(":memory:")
	if err != nil {
		t.Fatalf("NewDuckDBStorage: %v", err)
	}
	defer stor.Close()
	ctx := context.Background()
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	var receivedPayloads []map[string]any
	var webhookCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := webhookCalls.Add(1)
		if n == 1 {
			// Force one retry on first attempt
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		receivedPayloads = append(receivedPayloads, body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := config.AlertsConfig{
		Enabled:              true,
		QueryTimeout:         5 * time.Second,
		MaxConcurrency:       2,
		AllowPrivateWebhooks: true,
		MaxRetries:           3,
	}
	notifier := NewNotifier(cfg, stor.Alerts())
	notifier.retryBaseDelay = 5 * time.Millisecond

	ch := &models.NotificationChannel{
		ID:      "ch-hook",
		Name:    "Ops Webhook",
		Type:    "webhook",
		Enabled: true,
		Config:  map[string]any{"url": srv.URL},
		Secrets: map[string]string{"token": "top-secret"},
	}
	if err := stor.Alerts().SaveChannel(ctx, ch); err != nil {
		t.Fatalf("SaveChannel: %v", err)
	}

	rec := 50.0
	mon := &models.AlertMonitor{
		ID:                "mon-err",
		Name:              "Checkout Errors",
		Query:             `from events | where service = "checkout" and level = "error" | summarize count()`,
		Operator:          ">",
		Threshold:         100,
		RecoveryThreshold: &rec,
		Window:            "1m",
		IntervalSeconds:   60,
		Severity:          "critical",
		Enabled:           true,
		ChannelIDs:        []string{"ch-hook"},
		State:             models.AlertStateOK,
	}
	if err := stor.Alerts().SaveMonitor(ctx, mon); err != nil {
		t.Fatalf("SaveMonitor: %v", err)
	}

	var currentVal float64
	var lastQuery string
	var broadcasts int
	evalEngine := NewEvaluator(
		cfg,
		stor.Alerts(),
		stor.Incidents(),
		&stubQueryExecutor{fn: func(_ context.Context, query string, _ int) ([]map[string]any, error) {
			lastQuery = query
			return []map[string]any{{"count": currentVal}}, nil
		}},
		notifier,
		func(map[string]any) { broadcasts++ },
	)

	now := time.Now().UTC()

	// 1. Breaching (> 100) -> Firing, links Cortex incident, dispatches webhook with retry
	currentVal = 142
	eval1, dlvs1 := evalEngine.EvaluateMonitor(ctx, mon, now, false)
	if eval1.State != models.AlertStateFiring || !eval1.Transitioned {
		t.Fatalf("expected firing transition, got %+v", eval1)
	}
	if lastQuery != `from events | where timestamp >= ago(1m) | where service = "checkout" and level = "error" | summarize count()` {
		t.Fatalf("expected injected rolling window query, got %q", lastQuery)
	}
	if mon.IncidentID == "" {
		t.Fatalf("expected critical firing monitor to link a Cortex incident")
	}
	inc, err := stor.Incidents().Get(ctx, mon.IncidentID)
	if err != nil || inc == nil || inc.Status != "active" {
		t.Fatalf("expected active linked incident, got inc=%+v err=%v", inc, err)
	}
	if len(dlvs1) != 1 || dlvs1[0].Status != "delivered" || dlvs1[0].Attempts != 2 {
		t.Fatalf("expected 1 delivered notification after 2 attempts, got %+v", dlvs1)
	}

	// 2. Hysteresis check: 80 is below threshold (100) but above recovery threshold (50) -> stays firing, no duplicate notification
	currentVal = 80
	eval2, dlvs2 := evalEngine.EvaluateMonitor(ctx, mon, now.Add(time.Minute), false)
	if eval2.State != models.AlertStateFiring || eval2.Transitioned || len(dlvs2) != 0 {
		t.Fatalf("expected hysteresis to keep firing without re-notifying, got eval=%+v dlvs=%+v", eval2, dlvs2)
	}

	// 3. Recovery: 40 <= 50 -> transitions to resolved, resolves linked incident, sends resolved notification
	currentVal = 40
	linkedIncID := mon.IncidentID
	eval3, dlvs3 := evalEngine.EvaluateMonitor(ctx, mon, now.Add(2*time.Minute), false)
	if eval3.State != models.AlertStateResolved || !eval3.Transitioned {
		t.Fatalf("expected resolved transition, got %+v", eval3)
	}
	if len(dlvs3) != 1 || dlvs3[0].EventType != "resolved" || dlvs3[0].Status != "delivered" {
		t.Fatalf("expected resolved delivery, got %+v", dlvs3)
	}
	incResolved, _ := stor.Incidents().Get(ctx, linkedIncID)
	if incResolved == nil || incResolved.Status != "resolved" {
		t.Fatalf("expected linked incident resolved, got %+v", incResolved)
	}

	// 4. Silence suppression: silence monitor, trigger breach -> records evaluation, suppresses outbound notification
	sil := &models.AlertSilence{
		ID:        "sil-maint",
		MonitorID: mon.ID,
		Reason:    "planned deploy",
		StartsAt:  now.Add(2 * time.Minute),
		EndsAt:    now.Add(35 * time.Minute),
	}
	if err := stor.Alerts().SaveSilence(ctx, sil); err != nil {
		t.Fatalf("SaveSilence: %v", err)
	}
	currentVal = 200
	eval4, dlvs4 := evalEngine.EvaluateMonitor(ctx, mon, now.Add(5*time.Minute), false)
	if !eval4.Silenced || eval4.State != models.AlertStateFiring {
		t.Fatalf("expected silenced firing eval, got %+v", eval4)
	}
	if len(dlvs4) != 1 || dlvs4[0].Status != "suppressed" {
		t.Fatalf("expected suppressed delivery, got %+v", dlvs4)
	}
	if len(receivedPayloads) != 2 {
		t.Fatalf("expected only 2 outbound HTTP deliveries (firing + resolved), got %d", len(receivedPayloads))
	}
	if broadcasts < 4 {
		t.Fatalf("expected WS broadcasts for evaluations, got %d", broadcasts)
	}
}

func TestScheduler_EnforcesBoundedConcurrency(t *testing.T) {
	stor, err := storage.NewDuckDBStorage(":memory:")
	if err != nil {
		t.Fatalf("NewDuckDBStorage: %v", err)
	}
	defer stor.Close()
	ctx := context.Background()
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	for i := 0; i < 6; i++ {
		if err := stor.Alerts().SaveMonitor(ctx, &models.AlertMonitor{
			ID:              newAlertID("mon"),
			Name:            "Concurrent Monitor",
			Query:           `from events | summarize count()`,
			Operator:        ">",
			Threshold:       10,
			Window:          "1m",
			IntervalSeconds: 60,
			Severity:        "warning",
			Enabled:         true,
		}); err != nil {
			t.Fatalf("SaveMonitor: %v", err)
		}
	}

	var active, peak atomic.Int32
	exec := &stubQueryExecutor{fn: func(_ context.Context, _ string, _ int) ([]map[string]any, error) {
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		active.Add(-1)
		return []map[string]any{{"count": 1}}, nil
	}}

	cfg := config.AlertsConfig{Enabled: true, MaxConcurrency: 2, QueryTimeout: 5 * time.Second}
	eval := NewEvaluator(cfg, stor.Alerts(), stor.Incidents(), exec, nil, nil)
	sched := NewScheduler(cfg, stor.Alerts(), eval)
	sched.RunOnce(ctx, time.Now().UTC())

	if got := peak.Load(); got > 2 {
		t.Fatalf("peak concurrency = %d, want <= 2", got)
	}
	if got := peak.Load(); got == 0 {
		t.Fatal("expected scheduler to execute due monitors")
	}
}

func TestNotifier_SSRFBlockedOnSend(t *testing.T) {
	cfg := config.AlertsConfig{AllowPrivateWebhooks: false, MaxRetries: 2}
	n := NewNotifier(cfg, nil)
	ch := &models.NotificationChannel{
		ID:      "ch-ssrf",
		Name:    "Localhost Hook",
		Type:    "webhook",
		Enabled: true,
		Config:  map[string]any{"url": "http://127.0.0.1:9999/steal"},
	}
	d := n.TestChannel(context.Background(), ch)
	if d.Status != "failed" || d.Attempts != 1 || d.Error == "" {
		t.Fatalf("expected immediate SSRF failure without retry, got %+v", d)
	}
	if !errors.Is(ValidateDestinationURL("http://127.0.0.1:9999/steal", false), ErrBlockedDestination) {
		t.Fatal("expected ErrBlockedDestination")
	}
}

func TestValidateChannelDestinations_EmailCanonicalAndLegacy(t *testing.T) {
	tests := []struct {
		name    string
		config  map[string]any
		wantErr bool
	}{
		{
			name: "canonical recipients array and string smtp_port",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"smtp_port":  "2525",
				"recipients": []any{"oncall@example.com", "sre@example.com"},
			},
			wantErr: false,
		},
		{
			name: "legacy to array and float64 smtp_port",
			config: map[string]any{
				"smtp_host": "smtp.example.com",
				"smtp_port": float64(2525),
				"to":        []any{"oncall@example.com", "sre@example.com"},
			},
			wantErr: false,
		},
		{
			name: "legacy comma-separated to string and omitted smtp_port",
			config: map[string]any{
				"smtp_host": "smtp.example.com",
				"to":        "oncall@example.com, sre@example.com",
			},
			wantErr: false,
		},
		{
			name: "empty smtp_port string falls back to default",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"smtp_port":  "  ",
				"recipients": []string{"oncall@example.com"},
			},
			wantErr: false,
		},
		{
			name: "blank recipients array rejected",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"recipients": []string{"  ", ""},
			},
			wantErr: true,
		},
		{
			name: "non-numeric smtp_port rejected",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"smtp_port":  "not-a-port",
				"recipients": []string{"oncall@example.com"},
			},
			wantErr: true,
		},
		{
			name: "out-of-range smtp_port string rejected",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"smtp_port":  "70000",
				"recipients": []string{"oncall@example.com"},
			},
			wantErr: true,
		},
		{
			name: "zero numeric smtp_port rejected",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"smtp_port":  float64(0),
				"recipients": []string{"oncall@example.com"},
			},
			wantErr: true,
		},
		{
			name: "fractional numeric smtp_port rejected",
			config: map[string]any{
				"smtp_host":  "smtp.example.com",
				"smtp_port":  587.5,
				"recipients": []string{"oncall@example.com"},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ch := &models.NotificationChannel{
				ID:      "ch-email",
				Name:    "Ops Email",
				Type:    "email",
				Enabled: true,
				Config:  tc.config,
			}
			err := ValidateChannelDestinations(ch, false)
			if tc.wantErr && err == nil {
				t.Fatalf("expected validation error for config %+v, got nil", tc.config)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected valid config %+v, got error: %v", tc.config, err)
			}
		})
	}
}

type capturedSMTPMessage struct {
	AuthUser   string
	AuthPass   string
	MailFrom   string
	Recipients []string
}

func startTestSMTPServer(t *testing.T) (string, int, func() []capturedSMTPMessage) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen smtp: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var mu sync.Mutex
	var messages []capturedSMTPMessage

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(5 * time.Second))
				r := bufio.NewReader(c)
				w := bufio.NewWriter(c)
				writeLine := func(line string) {
					_, _ = w.WriteString(line + "\r\n")
					_ = w.Flush()
				}
				writeLine("220 localhost ESMTP test")
				var msg capturedSMTPMessage
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					trimmed := strings.TrimRight(line, "\r\n")
					upper := strings.ToUpper(trimmed)
					switch {
					case strings.HasPrefix(upper, "EHLO"):
						writeLine("250-localhost")
						writeLine("250 AUTH PLAIN")
					case strings.HasPrefix(upper, "HELO"):
						writeLine("250 localhost")
					case strings.HasPrefix(upper, "AUTH PLAIN "):
						encoded := strings.TrimSpace(trimmed[len("AUTH PLAIN "):])
						decoded, err := base64.StdEncoding.DecodeString(encoded)
						if err == nil {
							parts := strings.Split(string(decoded), "\x00")
							if len(parts) == 3 {
								msg.AuthUser = parts[1]
								msg.AuthPass = parts[2]
							}
						}
						writeLine("235 2.7.0 Authentication successful")
					case strings.HasPrefix(upper, "MAIL FROM:"):
						msg.MailFrom = strings.Trim(strings.TrimSpace(trimmed[len("MAIL FROM:"):]), "<>")
						writeLine("250 OK")
					case strings.HasPrefix(upper, "RCPT TO:"):
						rcpt := strings.Trim(strings.TrimSpace(trimmed[len("RCPT TO:"):]), "<>")
						msg.Recipients = append(msg.Recipients, rcpt)
						writeLine("250 OK")
					case upper == "DATA":
						writeLine("354 End data with <CR><LF>.<CR><LF>")
						for {
							dataLine, err := r.ReadString('\n')
							if err != nil {
								return
							}
							if strings.TrimRight(dataLine, "\r\n") == "." {
								break
							}
						}
						mu.Lock()
						messages = append(messages, msg)
						mu.Unlock()
						writeLine("250 OK")
					case upper == "QUIT":
						writeLine("221 Bye")
						return
					default:
						writeLine("250 OK")
					}
				}
			}(conn)
		}
	}()

	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split smtp addr: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse smtp port: %v", err)
	}
	return host, port, func() []capturedSMTPMessage {
		mu.Lock()
		defer mu.Unlock()
		out := make([]capturedSMTPMessage, len(messages))
		copy(out, messages)
		return out
	}
}

func TestNotifier_EmailDeliveryCanonicalAndLegacy(t *testing.T) {
	host, port, getMessages := startTestSMTPServer(t)
	n := NewNotifier(config.AlertsConfig{AllowPrivateWebhooks: true, MaxRetries: 1}, nil)

	canonical := &models.NotificationChannel{
		ID:      "ch-email-canonical",
		Name:    "Canonical Email",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host":  host,
			"smtp_port":  strconv.Itoa(port),
			"smtp_user":  "canonical-user",
			"from":       "alerts@example.com",
			"recipients": []any{"oncall@example.com", "sre@example.com"},
		},
		Secrets: map[string]string{
			"smtp_password": "canonical-password",
		},
	}
	if d := n.TestChannel(context.Background(), canonical); d.Status != "delivered" {
		t.Fatalf("expected canonical email delivery to succeed, got %+v", d)
	}

	legacy := &models.NotificationChannel{
		ID:      "ch-email-legacy",
		Name:    "Legacy Email",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": host,
			"smtp_port": float64(port),
			"username":  "legacy-user",
			"from":      "legacy@example.com",
			"to":        []any{"legacy1@example.com", "legacy2@example.com"},
		},
		Secrets: map[string]string{
			"password": "legacy-password",
		},
	}
	if d := n.TestChannel(context.Background(), legacy); d.Status != "delivered" {
		t.Fatalf("expected legacy email delivery to succeed, got %+v", d)
	}

	msgs := getMessages()
	if len(msgs) != 2 {
		t.Fatalf("expected 2 captured SMTP messages, got %d", len(msgs))
	}
	if msgs[0].AuthUser != "canonical-user" || msgs[0].AuthPass != "canonical-password" {
		t.Fatalf("unexpected canonical SMTP auth: %+v", msgs[0])
	}
	if len(msgs[0].Recipients) != 2 || msgs[0].Recipients[0] != "oncall@example.com" || msgs[0].Recipients[1] != "sre@example.com" {
		t.Fatalf("unexpected canonical SMTP recipients: %+v", msgs[0].Recipients)
	}
	if msgs[1].AuthUser != "legacy-user" || msgs[1].AuthPass != "legacy-password" {
		t.Fatalf("unexpected legacy SMTP auth: %+v", msgs[1])
	}
	if len(msgs[1].Recipients) != 2 || msgs[1].Recipients[0] != "legacy1@example.com" || msgs[1].Recipients[1] != "legacy2@example.com" {
		t.Fatalf("unexpected legacy SMTP recipients: %+v", msgs[1].Recipients)
	}
}

func TestNotifier_WebhookBearerTokenCanonicalAndLegacy(t *testing.T) {
	var authHeaders []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := NewNotifier(config.AlertsConfig{AllowPrivateWebhooks: true, MaxRetries: 1}, nil)

	canonical := &models.NotificationChannel{
		ID:      "ch-wh-canonical",
		Name:    "Canonical Webhook",
		Type:    "webhook",
		Enabled: true,
		Secrets: map[string]string{
			"url":   srv.URL,
			"token": "canonical-token",
		},
	}
	if d := n.TestChannel(context.Background(), canonical); d.Status != "delivered" {
		t.Fatalf("expected canonical webhook delivery to succeed, got %+v", d)
	}

	legacy := &models.NotificationChannel{
		ID:      "ch-wh-legacy",
		Name:    "Legacy Webhook",
		Type:    "webhook",
		Enabled: true,
		Secrets: map[string]string{
			"url":          srv.URL,
			"bearer_token": "legacy-bearer-token",
		},
	}
	if d := n.TestChannel(context.Background(), legacy); d.Status != "delivered" {
		t.Fatalf("expected legacy webhook delivery to succeed, got %+v", d)
	}

	if len(authHeaders) != 2 {
		t.Fatalf("expected 2 webhook requests, got %d", len(authHeaders))
	}
	if authHeaders[0] != "Bearer canonical-token" {
		t.Fatalf("expected canonical Authorization header, got %q", authHeaders[0])
	}
	if authHeaders[1] != "Bearer legacy-bearer-token" {
		t.Fatalf("expected legacy Authorization header, got %q", authHeaders[1])
	}
}

func TestNotifier_PagerDutySeverityFallback(t *testing.T) {
	var severities []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Payload struct {
				Severity string `json:"severity"`
			} `json:"payload"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		severities = append(severities, body.Payload.Severity)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	n := NewNotifier(config.AlertsConfig{AllowPrivateWebhooks: true, MaxRetries: 1}, nil)
	ch := &models.NotificationChannel{
		ID:      "ch-pd",
		Name:    "PagerDuty",
		Type:    "pagerduty",
		Enabled: true,
		Config: map[string]any{
			"events_url": srv.URL,
			"severity":   "error",
		},
		Secrets: map[string]string{
			"routing_key": "pd-key",
		},
	}

	// Monitor severity unset -> falls back to channel config.severity ("error")
	d1 := n.DeliverToChannel(context.Background(), ch, NotificationEvent{
		EventType: "firing",
		Monitor:   &models.AlertMonitor{ID: "mon-1", Name: "M1", Severity: ""},
		Summary:   "test",
	})
	if d1.Status != "delivered" {
		t.Fatalf("expected delivery 1 to succeed, got %+v", d1)
	}

	// Monitor severity set -> monitor severity ("critical") takes precedence over config.severity ("error")
	d2 := n.DeliverToChannel(context.Background(), ch, NotificationEvent{
		EventType: "firing",
		Monitor:   &models.AlertMonitor{ID: "mon-2", Name: "M2", Severity: "critical"},
		Summary:   "test",
	})
	if d2.Status != "delivered" {
		t.Fatalf("expected delivery 2 to succeed, got %+v", d2)
	}

	if len(severities) != 2 || severities[0] != "error" || severities[1] != "critical" {
		t.Fatalf("expected severities [error critical], got %+v", severities)
	}
}
