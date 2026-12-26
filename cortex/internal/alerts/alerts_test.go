package alerts

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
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

func TestValidateChannelDestinations_Email(t *testing.T) {
	blockedHosts := []string{
		"127.0.0.1",
		"localhost",
		"sub.localhost",
		"relay.local",
		"::1",
		"[::1]",
		"169.254.169.254",
		"10.0.0.5",
		"192.168.1.10",
		"172.16.0.1",
		"100.64.0.1",
		"224.0.0.1",
		"0.0.0.0",
	}
	for _, host := range blockedHosts {
		ch := &models.NotificationChannel{
			Type: "email",
			Config: map[string]any{
				"smtp_host": host,
				"to":        "ops@example.com",
			},
		}
		err := ValidateChannelDestinations(ch, false)
		if !errors.Is(err, ErrBlockedDestination) {
			t.Errorf("expected ErrBlockedDestination for smtp_host=%q, got %v", host, err)
		}
		if err := ValidateChannelDestinations(ch, true); err != nil {
			t.Errorf("expected smtp_host=%q to pass when allowPrivate=true, got %v", host, err)
		}
	}

	invalidConfigs := []struct {
		name string
		cfg  map[string]any
	}{
		{
			name: "missing smtp_host",
			cfg:  map[string]any{"to": "ops@example.com"},
		},
		{
			name: "host with embedded port",
			cfg:  map[string]any{"smtp_host": "smtp.example.com:25", "to": "ops@example.com"},
		},
		{
			name: "host with CRLF",
			cfg:  map[string]any{"smtp_host": "smtp.example.com\r\n", "to": "ops@example.com"},
		},
		{
			name: "port zero number",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "smtp_port": float64(0), "to": "ops@example.com"},
		},
		{
			name: "port above 65535 number",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "smtp_port": float64(65536), "to": "ops@example.com"},
		},
		{
			name: "port non-integer float",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "smtp_port": float64(587.5), "to": "ops@example.com"},
		},
		{
			name: "port invalid string",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "smtp_port": "smtp", "to": "ops@example.com"},
		},
		{
			name: "port string with CRLF",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "smtp_port": "587\r\n", "to": "ops@example.com"},
		},
		{
			name: "port bool",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "smtp_port": true, "to": "ops@example.com"},
		},
		{
			name: "from with CRLF",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "from": "alerts@example.com\r\nBcc: evil@example.com", "to": "ops@example.com"},
		},
		{
			name: "malformed from",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "from": "not-an-email", "to": "ops@example.com"},
		},
		{
			name: "to with CRLF",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "to": "ops@example.com\r\n"},
		},
		{
			name: "malformed to",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "to": "bad-address"},
		},
		{
			name: "recipients with CRLF",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "recipients": []any{"ops@example.com", "evil@example.com\nCc: x@y.com"}},
		},
		{
			name: "malformed recipient",
			cfg:  map[string]any{"smtp_host": "smtp.example.com", "recipients": []string{"ops@example.com", "invalid"}},
		},
		{
			name: "missing recipients",
			cfg:  map[string]any{"smtp_host": "smtp.example.com"},
		},
	}

	for _, tc := range invalidConfigs {
		t.Run(tc.name, func(t *testing.T) {
			ch := &models.NotificationChannel{Type: "email", Config: tc.cfg}
			if err := ValidateChannelDestinations(ch, false); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	validConfigs := []map[string]any{
		{
			"smtp_host":  "smtp.example.com",
			"smtp_port":  float64(587),
			"from":       "Loza Alerts <alerts@example.com>",
			"recipients": []any{"ops@example.com", "oncall@example.com"},
		},
		{
			"smtp_host": "smtp.example.com",
			"smtp_port": "2525",
			"to":        "ops@example.com",
		},
		{
			"smtp_host": "smtp.example.com",
			"to":        "ops@example.com",
		},
	}
	for i, cfg := range validConfigs {
		ch := &models.NotificationChannel{Type: "email", Config: cfg}
		if err := ValidateChannelDestinations(ch, false); err != nil {
			t.Errorf("valid config %d failed: %v", i, err)
		}
	}
}

func TestNotifier_EmailSSRFBlockedOnSend(t *testing.T) {
	cfg := config.AlertsConfig{AllowPrivateWebhooks: false, MaxRetries: 3}
	n := NewNotifier(cfg, nil)
	ch := &models.NotificationChannel{
		ID:      "ch-email-ssrf",
		Name:    "Internal SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": "127.0.0.1",
			"smtp_port": float64(25),
			"to":        "ops@example.com",
		},
	}
	d := n.TestChannel(context.Background(), ch)
	if d.Status != "failed" || d.Attempts != 1 {
		t.Fatalf("expected immediate SSRF failure without retry, got %+v", d)
	}
	if d.Error != "destination blocked by network policy" {
		t.Fatalf("expected sanitized blocked error, got %q", d.Error)
	}
	if strings.Contains(d.Error, "127.0.0.1") {
		t.Fatalf("error leaked target IP: %q", d.Error)
	}
}

func TestNotifier_EmailHangingTCPTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var connsMu sync.Mutex
	var conns []net.Conn
	defer func() {
		connsMu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		connsMu.Unlock()
	}()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			connsMu.Lock()
			conns = append(conns, c)
			connsMu.Unlock()
			// Intentionally hang without sending an SMTP greeting.
		}
	}()

	host, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	n := NewNotifier(config.AlertsConfig{AllowPrivateWebhooks: true, MaxRetries: 1}, nil)
	n.smtpTimeout = 150 * time.Millisecond

	ch := &models.NotificationChannel{
		ID:      "ch-email-hang",
		Name:    "Hanging SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": host,
			"smtp_port": port,
			"to":        "ops@example.com",
		},
	}

	start := time.Now()
	d := n.TestChannel(context.Background(), ch)
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("expected hanging SMTP attempt to time out quickly, took %v", elapsed)
	}
	if d.Status != "failed" {
		t.Fatalf("expected failed delivery, got %+v", d)
	}
	if d.Error != "notification delivery timed out" {
		t.Fatalf("expected sanitized timeout error, got %q", d.Error)
	}
}

func TestNotifier_EmailHeaderSanitizationAndDelivery(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var capturedData string
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		r := bufio.NewReader(conn)
		_, _ = conn.Write([]byte("220 fake.smtp.local ESMTP\r\n"))
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			upper := strings.ToUpper(strings.TrimSpace(line))
			switch {
			case strings.HasPrefix(upper, "EHLO"), strings.HasPrefix(upper, "HELO"):
				_, _ = conn.Write([]byte("250-fake.smtp.local\r\n250 OK\r\n"))
			case strings.HasPrefix(upper, "MAIL FROM:"):
				_, _ = conn.Write([]byte("250 OK\r\n"))
			case strings.HasPrefix(upper, "RCPT TO:"):
				_, _ = conn.Write([]byte("250 OK\r\n"))
			case upper == "DATA":
				_, _ = conn.Write([]byte("354 End data with <CR><LF>.<CR><LF>\r\n"))
				var b strings.Builder
				for {
					dataLine, err := r.ReadString('\n')
					if err != nil {
						return
					}
					if dataLine == ".\r\n" {
						break
					}
					b.WriteString(dataLine)
				}
				mu.Lock()
				capturedData = b.String()
				mu.Unlock()
				_, _ = conn.Write([]byte("250 Queued\r\n"))
			case upper == "QUIT":
				_, _ = conn.Write([]byte("221 Bye\r\n"))
				return
			default:
				_, _ = conn.Write([]byte("250 OK\r\n"))
			}
		}
	}()

	host, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	n := NewNotifier(config.AlertsConfig{AllowPrivateWebhooks: true, MaxRetries: 1}, nil)
	ch := &models.NotificationChannel{
		ID:      "ch-email-ok",
		Name:    "Local SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host":  host,
			"smtp_port":  port,
			"from":       "alerts@example.com",
			"recipients": []string{"ops@example.com"},
		},
	}
	event := NotificationEvent{
		EventType: "firing\r\nBcc: attacker@evil.com",
		Monitor: &models.AlertMonitor{
			ID:    "mon-1",
			Name:  "Checkout\r\nX-Injected: yes",
			Query: "from events | summarize count()",
		},
		MeasuredText: "100",
		Summary:      "Alert triggered",
	}

	d := n.DeliverToChannel(context.Background(), ch, event)
	if d.Status != "delivered" {
		t.Fatalf("expected delivered status, got %+v", d)
	}

	mu.Lock()
	raw := capturedData
	mu.Unlock()

	headerSection, _, found := strings.Cut(raw, "\r\n\r\n")
	if !found {
		t.Fatalf("expected CRLF header separator in message: %q", raw)
	}
	headerLines := strings.Split(headerSection, "\r\n")
	if len(headerLines) != 3 {
		t.Fatalf("expected exactly 3 header lines (From, To, Subject), got %d: %q", len(headerLines), headerLines)
	}
	for _, h := range headerLines {
		if strings.HasPrefix(strings.ToLower(h), "bcc:") || strings.HasPrefix(strings.ToLower(h), "x-injected:") {
			t.Fatalf("header injection succeeded: %q", h)
		}
	}
}

func TestNotifier_EmailErrorRedaction(t *testing.T) {
	// 1. Server returning an SMTP banner with sensitive internal details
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
			_, _ = conn.Write([]byte("550 5.7.1 internal-relay.corp.local rejected 10.20.30.40\r\n"))
			_ = conn.Close()
		}
	}()

	host, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}

	n := NewNotifier(config.AlertsConfig{AllowPrivateWebhooks: true, MaxRetries: 1}, nil)
	ch := &models.NotificationChannel{
		ID:      "ch-email-banner",
		Name:    "Rejecting SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": host,
			"smtp_port": port,
			"to":        "ops@example.com",
		},
	}

	d := n.TestChannel(context.Background(), ch)
	if d.Status != "failed" {
		t.Fatalf("expected failed delivery, got %+v", d)
	}
	if d.Error != "email delivery failed" {
		t.Fatalf("expected sanitized email error, got %q", d.Error)
	}
	for _, leaked := range []string{"550", "internal-relay.corp.local", "10.20.30.40", "127.0.0.1"} {
		if strings.Contains(d.Error, leaked) {
			t.Fatalf("delivery.Error leaked %q: %q", leaked, d.Error)
		}
	}

	// 2. Closed port (TCP connection refused)
	closedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen closed: %v", err)
	}
	closedHost, closedPort, _ := net.SplitHostPort(closedLn.Addr().String())
	_ = closedLn.Close()

	chClosed := &models.NotificationChannel{
		ID:      "ch-email-refused",
		Name:    "Closed SMTP",
		Type:    "email",
		Enabled: true,
		Config: map[string]any{
			"smtp_host": closedHost,
			"smtp_port": closedPort,
			"to":        "ops@example.com",
		},
	}
	d2 := n.TestChannel(context.Background(), chClosed)
	if d2.Status != "failed" || d2.Error != "email delivery failed" {
		t.Fatalf("expected sanitized email error for connection refused, got %+v", d2)
	}
	for _, leaked := range []string{"dial tcp", "connection refused", "127.0.0.1"} {
		if strings.Contains(d2.Error, leaked) {
			t.Fatalf("delivery.Error leaked %q: %q", leaked, d2.Error)
		}
	}
}
