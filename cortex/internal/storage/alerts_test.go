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

func TestDuckDBAlertStore_EmptyListsAndNotFound(t *testing.T) {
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

	monitors, err := alerts.ListMonitors(ctx)
	if err != nil || monitors == nil || len(monitors) != 0 {
		t.Fatalf("ListMonitors empty: got=%#v err=%v", monitors, err)
	}
	channels, err := alerts.ListChannels(ctx)
	if err != nil || channels == nil || len(channels) != 0 {
		t.Fatalf("ListChannels empty: got=%#v err=%v", channels, err)
	}
	silences, err := alerts.ListSilences(ctx, "")
	if err != nil || silences == nil || len(silences) != 0 {
		t.Fatalf("ListSilences empty: got=%#v err=%v", silences, err)
	}
	silencesByMon, err := alerts.ListSilences(ctx, "mon-missing")
	if err != nil || silencesByMon == nil || len(silencesByMon) != 0 {
		t.Fatalf("ListSilences(monitor) empty: got=%#v err=%v", silencesByMon, err)
	}
	evals, err := alerts.ListEvaluations(ctx, "", false, 10, 0)
	if err != nil || evals == nil || len(evals) != 0 {
		t.Fatalf("ListEvaluations empty: got=%#v err=%v", evals, err)
	}
	deliveries, err := alerts.ListDeliveries(ctx, "", 10)
	if err != nil || deliveries == nil || len(deliveries) != 0 {
		t.Fatalf("ListDeliveries empty: got=%#v err=%v", deliveries, err)
	}
	deliveriesByMon, err := alerts.ListDeliveries(ctx, "mon-missing", 10)
	if err != nil || deliveriesByMon == nil || len(deliveriesByMon) != 0 {
		t.Fatalf("ListDeliveries(monitor) empty: got=%#v err=%v", deliveriesByMon, err)
	}

	if _, err := alerts.GetMonitor(ctx, "missing"); err != ErrNotFound {
		t.Fatalf("GetMonitor missing: got %v, want ErrNotFound", err)
	}
	if _, err := alerts.GetChannel(ctx, "missing"); err != ErrNotFound {
		t.Fatalf("GetChannel missing: got %v, want ErrNotFound", err)
	}
	if err := alerts.DeleteMonitor(ctx, "missing"); err != ErrNotFound {
		t.Fatalf("DeleteMonitor missing: got %v, want ErrNotFound", err)
	}
	if err := alerts.DeleteChannel(ctx, "missing"); err != ErrNotFound {
		t.Fatalf("DeleteChannel missing: got %v, want ErrNotFound", err)
	}
	activeSil, err := alerts.GetActiveSilence(ctx, "missing", time.Now().UTC())
	if err != nil || activeSil != nil {
		t.Fatalf("GetActiveSilence missing: got (%+v, %v), want (nil, nil)", activeSil, err)
	}
}

func TestDuckDBAlertStore_OnConflictSemantics(t *testing.T) {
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
	origCreated := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	laterCreated := origCreated.Add(24 * time.Hour)

	// 1. Monitor upsert updates fields while preserving created_at.
	if err := alerts.SaveMonitor(ctx, &models.AlertMonitor{
		ID:              "mon-dup",
		Name:            "Original Name",
		Query:           `from events | summarize count()`,
		Operator:        ">",
		Threshold:       10,
		Window:          "5m",
		IntervalSeconds: 60,
		Severity:        "warning",
		Enabled:         true,
		CreatedAt:       origCreated,
	}); err != nil {
		t.Fatalf("SaveMonitor initial: %v", err)
	}
	if err := alerts.SaveMonitor(ctx, &models.AlertMonitor{
		ID:              "mon-dup",
		Name:            "Updated Name",
		Query:           `from events | summarize count()`,
		Operator:        ">=",
		Threshold:       25,
		Window:          "10m",
		IntervalSeconds: 120,
		Severity:        "critical",
		Enabled:         false,
		CreatedAt:       laterCreated,
	}); err != nil {
		t.Fatalf("SaveMonitor conflict update: %v", err)
	}
	gotMon, err := alerts.GetMonitor(ctx, "mon-dup")
	if err != nil {
		t.Fatalf("GetMonitor: %v", err)
	}
	if gotMon.Name != "Updated Name" || gotMon.Threshold != 25 || gotMon.Severity != "critical" || gotMon.Enabled {
		t.Fatalf("expected updated monitor fields, got %+v", gotMon)
	}
	if !gotMon.CreatedAt.Equal(origCreated) {
		t.Fatalf("expected monitor created_at preserved (%v), got %v", origCreated, gotMon.CreatedAt)
	}

	// 2. Channel upsert updates fields while preserving created_at.
	if err := alerts.SaveChannel(ctx, &models.NotificationChannel{
		ID:      "ch-dup",
		Name:    "Original Channel",
		Type:    "slack",
		Enabled: true,
		Config: map[string]any{
			"channel":     "#old",
			"webhook_url": "https://hooks.slack.com/services/OLD",
		},
		CreatedAt: origCreated,
	}); err != nil {
		t.Fatalf("SaveChannel initial: %v", err)
	}
	if err := alerts.SaveChannel(ctx, &models.NotificationChannel{
		ID:      "ch-dup",
		Name:    "Updated Channel",
		Type:    "slack",
		Enabled: false,
		Config: map[string]any{
			"channel":     "#new",
			"webhook_url": "https://hooks.slack.com/services/NEW",
		},
		CreatedAt: laterCreated,
	}); err != nil {
		t.Fatalf("SaveChannel conflict update: %v", err)
	}
	gotCh, err := alerts.GetChannel(ctx, "ch-dup")
	if err != nil {
		t.Fatalf("GetChannel: %v", err)
	}
	if gotCh.Name != "Updated Channel" || gotCh.Enabled || gotCh.Config["channel"] != "#new" || gotCh.Secrets["webhook_url"] != "https://hooks.slack.com/services/NEW" {
		t.Fatalf("expected updated channel fields, got %+v", gotCh)
	}
	if !gotCh.CreatedAt.Equal(origCreated) {
		t.Fatalf("expected channel created_at preserved (%v), got %v", origCreated, gotCh.CreatedAt)
	}

	// 3. Silence upsert updates reason/starts_at/ends_at while preserving created_at.
	start1 := origCreated.Add(time.Hour)
	end1 := origCreated.Add(2 * time.Hour)
	start2 := origCreated.Add(3 * time.Hour)
	end2 := origCreated.Add(4 * time.Hour)
	if err := alerts.SaveSilence(ctx, &models.AlertSilence{
		ID:        "sil-dup",
		MonitorID: "mon-dup",
		Reason:    "initial reason",
		CreatedBy: "alice",
		StartsAt:  start1,
		EndsAt:    end1,
		CreatedAt: origCreated,
	}); err != nil {
		t.Fatalf("SaveSilence initial: %v", err)
	}
	if err := alerts.SaveSilence(ctx, &models.AlertSilence{
		ID:        "sil-dup",
		MonitorID: "mon-dup",
		Reason:    "extended window",
		CreatedBy: "bob",
		StartsAt:  start2,
		EndsAt:    end2,
		CreatedAt: laterCreated,
	}); err != nil {
		t.Fatalf("SaveSilence conflict update: %v", err)
	}
	sils, err := alerts.ListSilences(ctx, "mon-dup")
	if err != nil || len(sils) != 1 {
		t.Fatalf("ListSilences: got=%+v err=%v", sils, err)
	}
	if sils[0].Reason != "extended window" || !sils[0].StartsAt.Equal(start2) || !sils[0].EndsAt.Equal(end2) {
		t.Fatalf("expected updated silence fields, got %+v", sils[0])
	}
	if !sils[0].CreatedAt.Equal(origCreated) {
		t.Fatalf("expected silence created_at preserved (%v), got %v", origCreated, sils[0].CreatedAt)
	}

	// 4. Evaluation duplicate ID is ignored (ON CONFLICT DO NOTHING).
	v1 := 42.0
	v2 := 99.0
	if err := alerts.SaveEvaluation(ctx, &models.AlertEvaluation{
		ID:          "eval-dup",
		MonitorID:   "mon-dup",
		MonitorName: "Updated Name",
		Severity:    "critical",
		State:       models.AlertStateFiring,
		Value:       &v1,
		Threshold:   10,
		EvaluatedAt: origCreated,
	}); err != nil {
		t.Fatalf("SaveEvaluation initial: %v", err)
	}
	if err := alerts.SaveEvaluation(ctx, &models.AlertEvaluation{
		ID:          "eval-dup",
		MonitorID:   "mon-dup",
		MonitorName: "Updated Name",
		Severity:    "warning",
		State:       models.AlertStateOK,
		Value:       &v2,
		Threshold:   10,
		EvaluatedAt: laterCreated,
	}); err != nil {
		t.Fatalf("SaveEvaluation duplicate: %v", err)
	}
	evals, err := alerts.ListEvaluations(ctx, "mon-dup", false, 10, 0)
	if err != nil || len(evals) != 1 {
		t.Fatalf("ListEvaluations: got=%+v err=%v", evals, err)
	}
	if evals[0].State != models.AlertStateFiring || evals[0].Value == nil || *evals[0].Value != 42.0 {
		t.Fatalf("expected original evaluation preserved on duplicate ID, got %+v", evals[0])
	}

	// 5. Delivery duplicate ID is ignored (ON CONFLICT DO NOTHING).
	if err := alerts.SaveDelivery(ctx, &models.NotificationDelivery{
		ID:          "dlv-dup",
		MonitorID:   "mon-dup",
		ChannelID:   "ch-dup",
		ChannelName: "Updated Channel",
		ChannelType: "slack",
		EventType:   "firing",
		Status:      "delivered",
		Attempts:    1,
		HTTPStatus:  200,
		DeliveredAt: origCreated,
	}); err != nil {
		t.Fatalf("SaveDelivery initial: %v", err)
	}
	if err := alerts.SaveDelivery(ctx, &models.NotificationDelivery{
		ID:          "dlv-dup",
		MonitorID:   "mon-dup",
		ChannelID:   "ch-dup",
		ChannelName: "Updated Channel",
		ChannelType: "slack",
		EventType:   "firing",
		Status:      "failed",
		Attempts:    3,
		HTTPStatus:  500,
		DeliveredAt: laterCreated,
	}); err != nil {
		t.Fatalf("SaveDelivery duplicate: %v", err)
	}
	dlvs, err := alerts.ListDeliveries(ctx, "mon-dup", 10)
	if err != nil || len(dlvs) != 1 {
		t.Fatalf("ListDeliveries: got=%+v err=%v", dlvs, err)
	}
	if dlvs[0].Status != "delivered" || dlvs[0].HTTPStatus != 200 || dlvs[0].Attempts != 1 {
		t.Fatalf("expected original delivery preserved on duplicate ID, got %+v", dlvs[0])
	}
}

func TestPostgresAlertStore_RebindAndOnConflictQueries(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	handler := &fakePGHandler{
		onQuery: func(query string, args []driver.Value) scriptedPGResponse {
			return scriptedPGResponse{}
		},
	}
	db := newFakePGDB(t, handler)
	stor := &PostgresStorage{db: db}
	alerts := stor.Alerts()
	ctx := context.Background()

	// Exercise all 5 write methods.
	if err := alerts.SaveMonitor(ctx, &models.AlertMonitor{
		ID: "mon-1", Name: "M", Query: "from events", Operator: ">", Threshold: 1, Window: "5m", IntervalSeconds: 60, Severity: "warning",
	}); err != nil {
		t.Fatalf("SaveMonitor: %v", err)
	}
	if err := alerts.SaveChannel(ctx, &models.NotificationChannel{
		ID: "ch-1", Name: "C", Type: "webhook", Config: map[string]any{"url": "https://example.com"},
	}); err != nil {
		t.Fatalf("SaveChannel: %v", err)
	}
	if err := alerts.SaveSilence(ctx, &models.AlertSilence{
		ID: "sil-1", MonitorID: "mon-1", Reason: "maint", StartsAt: now, EndsAt: now.Add(time.Hour),
	}); err != nil {
		t.Fatalf("SaveSilence: %v", err)
	}
	if err := alerts.SaveEvaluation(ctx, &models.AlertEvaluation{
		ID: "eval-1", MonitorID: "mon-1", MonitorName: "M", Severity: "warning", State: models.AlertStateOK, EvaluatedAt: now,
	}); err != nil {
		t.Fatalf("SaveEvaluation: %v", err)
	}
	if err := alerts.SaveDelivery(ctx, &models.NotificationDelivery{
		ID: "dlv-1", MonitorID: "mon-1", ChannelID: "ch-1", ChannelName: "C", ChannelType: "webhook", EventType: "firing", Status: "delivered", DeliveredAt: now,
	}); err != nil {
		t.Fatalf("SaveDelivery: %v", err)
	}

	// Exercise parameterized read & delete methods, including empty-slice checks.
	if _, err := alerts.GetMonitor(ctx, "mon-1"); err != ErrNotFound {
		t.Fatalf("GetMonitor: got %v, want ErrNotFound", err)
	}
	if _, err := alerts.GetChannel(ctx, "ch-1"); err != ErrNotFound {
		t.Fatalf("GetChannel: got %v, want ErrNotFound", err)
	}
	if sil, err := alerts.GetActiveSilence(ctx, "mon-1", now); err != nil || sil != nil {
		t.Fatalf("GetActiveSilence: got (%+v, %v), want (nil, nil)", sil, err)
	}
	if sils, err := alerts.ListSilences(ctx, "mon-1"); err != nil || sils == nil {
		t.Fatalf("ListSilences(mon): got (%#v, %v)", sils, err)
	}
	if sils, err := alerts.ListSilences(ctx, ""); err != nil || sils == nil {
		t.Fatalf("ListSilences(all): got (%#v, %v)", sils, err)
	}
	if evals, err := alerts.ListEvaluations(ctx, "mon-1", true, 10, 5); err != nil || evals == nil {
		t.Fatalf("ListEvaluations(mon): got (%#v, %v)", evals, err)
	}
	if evals, err := alerts.ListEvaluations(ctx, "", false, 10, 0); err != nil || evals == nil {
		t.Fatalf("ListEvaluations(all): got (%#v, %v)", evals, err)
	}
	if dlvs, err := alerts.ListDeliveries(ctx, "mon-1", 10); err != nil || dlvs == nil {
		t.Fatalf("ListDeliveries(mon): got (%#v, %v)", dlvs, err)
	}
	if dlvs, err := alerts.ListDeliveries(ctx, "", 10); err != nil || dlvs == nil {
		t.Fatalf("ListDeliveries(all): got (%#v, %v)", dlvs, err)
	}
	if err := alerts.DeleteMonitor(ctx, "mon-1"); err != nil {
		t.Fatalf("DeleteMonitor: %v", err)
	}
	if err := alerts.DeleteChannel(ctx, "ch-1"); err != nil {
		t.Fatalf("DeleteChannel: %v", err)
	}
	if err := alerts.DeleteSilencesForMonitor(ctx, "mon-1"); err != nil {
		t.Fatalf("DeleteSilencesForMonitor: %v", err)
	}

	calls := handler.recordedCalls()
	if len(calls) == 0 {
		t.Fatalf("expected recorded SQL calls")
	}

	checks := map[string]struct {
		match    func(string) bool
		expected []string
		seen     bool
	}{
		"SaveMonitor": {
			match:    func(q string) bool { return strings.Contains(q, "INSERT INTO alert_monitors") },
			expected: []string{"$1", "$22", "ON CONFLICT (id) DO UPDATE SET"},
		},
		"SaveChannel": {
			match:    func(q string) bool { return strings.Contains(q, "INSERT INTO alert_channels") },
			expected: []string{"$1", "$8", "ON CONFLICT (id) DO UPDATE SET"},
		},
		"SaveSilence": {
			match:    func(q string) bool { return strings.Contains(q, "INSERT INTO alert_silences") },
			expected: []string{"$1", "$7", "ON CONFLICT (id) DO UPDATE SET"},
		},
		"SaveEvaluation": {
			match:    func(q string) bool { return strings.Contains(q, "INSERT INTO alert_evaluations") },
			expected: []string{"$1", "$14", "ON CONFLICT (id) DO NOTHING"},
		},
		"SaveDelivery": {
			match:    func(q string) bool { return strings.Contains(q, "INSERT INTO alert_deliveries") },
			expected: []string{"$1", "$12", "ON CONFLICT (id) DO NOTHING"},
		},
		"ListEvaluationsWithMonitor": {
			match: func(q string) bool {
				return strings.Contains(q, "FROM alert_evaluations") && strings.Contains(q, "monitor_id = $1")
			},
			expected: []string{"monitor_id = $1", "transitioned = TRUE", "LIMIT $2 OFFSET $3"},
		},
		"ListEvaluationsAll": {
			match: func(q string) bool {
				return strings.Contains(q, "FROM alert_evaluations") && !strings.Contains(q, "WHERE")
			},
			expected: []string{"LIMIT $1 OFFSET $2"},
		},
		"GetActiveSilence": {
			match:    func(q string) bool { return strings.Contains(q, "starts_at <= $2") },
			expected: []string{"monitor_id = $1", "starts_at <= $2", "ends_at > $3"},
		},
	}

	for _, c := range calls {
		if strings.Contains(c.query, "?") {
			t.Fatalf("found unbound '?' placeholder in Postgres query: %s", c.query)
		}
		for name, chk := range checks {
			if chk.match(c.query) {
				for _, exp := range chk.expected {
					if !strings.Contains(c.query, exp) {
						t.Fatalf("%s query missing %q: %s", name, exp, c.query)
					}
				}
				chk.seen = true
				checks[name] = chk
			}
		}
	}

	for name, chk := range checks {
		if !chk.seen {
			t.Fatalf("expected to observe %s query in recorded Postgres calls", name)
		}
	}
}
