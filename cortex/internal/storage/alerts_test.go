package storage

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
)

func TestDuckDBAlertStore_FullLifecycle(t *testing.T) {
	stor, err := NewDuckDBStorage(":memory:")
	if err != nil {
		t.Fatalf("NewDuckDBStorage: %v", err)
	}
	defer stor.Close()

	ctx := context.Background()
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	alerts := stor.Alerts()

	// 1. Monitors CRUD
	rec := 50.0
	mon := &models.AlertMonitor{
		ID:                "mon-1",
		Name:              "High Error Rate",
		Description:       "Tracks errors",
		Query:             `from events | where level = "error" | summarize count()`,
		Operator:          ">",
		Threshold:         100,
		RecoveryThreshold: &rec,
		Window:            "1m",
		IntervalSeconds:   60,
		Severity:          "critical",
		Enabled:           true,
		Icon:              "shield",
		ChannelIDs:        []string{"ch-1"},
		State:             models.AlertStatePending,
	}
	if err := alerts.SaveMonitor(ctx, mon); err != nil {
		t.Fatalf("SaveMonitor: %v", err)
	}

	got, err := alerts.GetMonitor(ctx, "mon-1")
	if err != nil {
		t.Fatalf("GetMonitor: %v", err)
	}
	if got.Name != "High Error Rate" || got.RecoveryThreshold == nil || *got.RecoveryThreshold != 50 {
		t.Fatalf("unexpected monitor: %+v", got)
	}
	if len(got.ChannelIDs) != 1 || got.ChannelIDs[0] != "ch-1" {
		t.Fatalf("unexpected channel IDs: %+v", got.ChannelIDs)
	}

	list, err := alerts.ListMonitors(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("ListMonitors: len=%d err=%v", len(list), err)
	}

	// 2. Channels CRUD + secret extraction
	ch := &models.NotificationChannel{
		ID:      "ch-1",
		Name:    "Ops Slack",
		Type:    "slack",
		Enabled: true,
		Config: map[string]any{
			"channel":     "#ops-alerts",
			"webhook_url": "https://hooks.slack.com/services/T00/B00/SECRET",
		},
	}
	if err := alerts.SaveChannel(ctx, ch); err != nil {
		t.Fatalf("SaveChannel: %v", err)
	}
	gotCh, err := alerts.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatalf("GetChannel: %v", err)
	}
	if gotCh.Secrets["webhook_url"] != "https://hooks.slack.com/services/T00/B00/SECRET" {
		t.Fatalf("expected secret stored in Secrets map, got %+v", gotCh.Secrets)
	}
	sanitized := gotCh.Sanitize()
	if len(sanitized.Secrets) != 0 || sanitized.Config["webhook_url"] != models.MaskedSecretPlaceholder || !sanitized.HasSecret {
		t.Fatalf("expected sanitized channel secrets masked, got %+v", sanitized)
	}

	// 3. Silences
	now := time.Now().UTC()
	sil := &models.AlertSilence{
		ID:        "sil-1",
		MonitorID: "mon-1",
		Reason:    "deploy window",
		CreatedBy: "oncall",
		StartsAt:  now.Add(-time.Minute),
		EndsAt:    now.Add(30 * time.Minute),
	}
	if err := alerts.SaveSilence(ctx, sil); err != nil {
		t.Fatalf("SaveSilence: %v", err)
	}
	active, err := alerts.GetActiveSilence(ctx, "mon-1", now)
	if err != nil || active == nil || active.ID != "sil-1" {
		t.Fatalf("GetActiveSilence: active=%+v err=%v", active, err)
	}

	// 4. Evaluations & transition filtering
	v1 := 142.0
	if err := alerts.SaveEvaluation(ctx, &models.AlertEvaluation{
		ID:            "eval-1",
		MonitorID:     "mon-1",
		MonitorName:   "High Error Rate",
		Severity:      "critical",
		State:         models.AlertStateFiring,
		PreviousState: models.AlertStateOK,
		Transitioned:  true,
		Value:         &v1,
		Threshold:     100,
		DurationMs:    15,
		IncidentID:    "inc-alert-1",
		EvaluatedAt:   now,
	}); err != nil {
		t.Fatalf("SaveEvaluation: %v", err)
	}
	v2 := 150.0
	if err := alerts.SaveEvaluation(ctx, &models.AlertEvaluation{
		ID:            "eval-2",
		MonitorID:     "mon-1",
		MonitorName:   "High Error Rate",
		Severity:      "critical",
		State:         models.AlertStateFiring,
		PreviousState: models.AlertStateFiring,
		Transitioned:  false,
		Value:         &v2,
		Threshold:     100,
		DurationMs:    12,
		EvaluatedAt:   now.Add(time.Minute),
	}); err != nil {
		t.Fatalf("SaveEvaluation 2: %v", err)
	}

	allEvals, err := alerts.ListEvaluations(ctx, "mon-1", false, 10, 0)
	if err != nil || len(allEvals) != 2 {
		t.Fatalf("ListEvaluations all: len=%d err=%v", len(allEvals), err)
	}
	transEvals, err := alerts.ListEvaluations(ctx, "mon-1", true, 10, 0)
	if err != nil || len(transEvals) != 1 || transEvals[0].ID != "eval-1" {
		t.Fatalf("ListEvaluations transitions: got=%+v err=%v", transEvals, err)
	}

	// 5. Deliveries
	if err := alerts.SaveDelivery(ctx, &models.NotificationDelivery{
		ID:           "dlv-1",
		MonitorID:    "mon-1",
		EvaluationID: "eval-1",
		ChannelID:    "ch-1",
		ChannelName:  "Ops Slack",
		ChannelType:  "slack",
		EventType:    "firing",
		Status:       "delivered",
		Attempts:     1,
		HTTPStatus:   200,
		DeliveredAt:  now,
	}); err != nil {
		t.Fatalf("SaveDelivery: %v", err)
	}
	dlvs, err := alerts.ListDeliveries(ctx, "mon-1", 10)
	if err != nil || len(dlvs) != 1 || dlvs[0].Status != "delivered" {
		t.Fatalf("ListDeliveries: got=%+v err=%v", dlvs, err)
	}

	// 6. Deletes
	if err := alerts.DeleteSilencesForMonitor(ctx, "mon-1"); err != nil {
		t.Fatalf("DeleteSilencesForMonitor: %v", err)
	}
	if err := alerts.DeleteChannel(ctx, "ch-1"); err != nil {
		t.Fatalf("DeleteChannel: %v", err)
	}
	if err := alerts.DeleteMonitor(ctx, "mon-1"); err != nil {
		t.Fatalf("DeleteMonitor: %v", err)
	}
	if _, err := alerts.GetMonitor(ctx, "mon-1"); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestPostgresAlertStore_QueriesAndScanning(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	handler := &fakePGHandler{
		onQuery: func(query string, args []driver.Value) scriptedPGResponse {
			switch {
			case strings.Contains(query, "FROM alert_monitors"):
				return scriptedPGResponse{
					columns: []string{
						"id", "name", "description", "query", "operator", "threshold", "recovery_threshold",
						"window_expr", "interval_seconds", "severity", "enabled", "icon", "channel_ids",
						"state", "last_value", "last_evaluated_at", "last_transition_at", "last_error",
						"incident_id", "silenced_until", "created_at", "updated_at",
					},
					rows: [][]driver.Value{{
						"mon-pg-1", "PG Monitor", "desc", `from events | summarize count()`, ">", 10.0, 5.0,
						"5m", int64(60), "critical", true, "bell", `["ch-pg-1"]`,
						"firing", 22.0, now, now, "", "inc-1", nil, now, now,
					}},
				}
			case strings.Contains(query, "FROM alert_channels"):
				return scriptedPGResponse{
					columns: []string{"id", "name", "type", "enabled", "config", "secrets", "created_at", "updated_at"},
					rows: [][]driver.Value{{
						"ch-pg-1", "PG Webhook", "webhook", true, `{"url":"https://example.com/hook"}`, `{"token":"secret-tok"}`, now, now,
					}},
				}
			case strings.Contains(query, "FROM alert_evaluations"):
				return scriptedPGResponse{
					columns: []string{
						"id", "monitor_id", "monitor_name", "severity", "state", "previous_state",
						"transitioned", "value", "threshold", "duration_ms", "error", "incident_id",
						"silenced", "evaluated_at",
					},
					rows: [][]driver.Value{{
						"eval-pg-1", "mon-pg-1", "PG Monitor", "critical", "firing", "ok",
						true, 22.0, 10.0, int64(14), "", "inc-1", false, now,
					}},
				}
			default:
				return scriptedPGResponse{}
			}
		},
	}

	db := newFakePGDB(t, handler)
	stor := &PostgresStorage{db: db}
	alerts := stor.Alerts()
	ctx := context.Background()

	if err := alerts.SaveMonitor(ctx, &models.AlertMonitor{
		ID:              "mon-pg-1",
		Name:            "PG Monitor",
		Query:           `from events | summarize count()`,
		Operator:        ">",
		Threshold:       10,
		Window:          "5m",
		IntervalSeconds: 60,
		Severity:        "critical",
		Enabled:         true,
	}); err != nil {
		t.Fatalf("SaveMonitor: %v", err)
	}

	monitors, err := alerts.ListMonitors(ctx)
	if err != nil || len(monitors) != 1 || monitors[0].ID != "mon-pg-1" {
		t.Fatalf("ListMonitors: got=%+v err=%v", monitors, err)
	}

	channels, err := alerts.ListChannels(ctx)
	if err != nil || len(channels) != 1 || channels[0].Secrets["token"] != "secret-tok" {
		t.Fatalf("ListChannels: got=%+v err=%v", channels, err)
	}

	evals, err := alerts.ListEvaluations(ctx, "mon-pg-1", true, 10, 0)
	if err != nil || len(evals) != 1 || !evals[0].Transitioned {
		t.Fatalf("ListEvaluations: got=%+v err=%v", evals, err)
	}

	// Verify PostgreSQL $1 placeholder syntax was used
	calls := handler.recordedCalls()
	foundPGPlaceholder := false
	for _, c := range calls {
		if strings.Contains(c.query, "$1") && strings.Contains(c.query, "ON CONFLICT (id) DO UPDATE") {
			foundPGPlaceholder = true
			break
		}
	}
	if !foundPGPlaceholder {
		t.Fatalf("expected PostgreSQL $1 upsert query in recorded calls")
	}
}
