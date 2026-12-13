package alerts

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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
