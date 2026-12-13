package alerts

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/collectorbridge"
	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

// QueryExecutor executes an LQL query and returns result rows.
type QueryExecutor interface {
	QueryLQL(ctx context.Context, query string, limit int) ([]map[string]any, error)
}

type bridgeQueryExecutor struct {
	client *collectorbridge.Client
}

// NewBridgeQueryExecutor wraps a collectorbridge.Client for alert LQL evaluation.
func NewBridgeQueryExecutor(client *collectorbridge.Client) QueryExecutor {
	return &bridgeQueryExecutor{client: client}
}

func (b *bridgeQueryExecutor) QueryLQL(ctx context.Context, query string, limit int) ([]map[string]any, error) {
	if b.client == nil {
		return nil, fmt.Errorf("collector bridge client is not configured")
	}
	return b.client.QueryLQL(ctx, query, nil, limit)
}

// UpdateBroadcastFn is invoked when a monitor's evaluation or silence state changes.
type UpdateBroadcastFn func(payload map[string]any)

// Evaluator executes LQL alert monitors, tracks state transitions, links
// critical firing alerts to Cortex incidents, and dispatches notifications.
type Evaluator struct {
	cfg       config.AlertsConfig
	store     storage.AlertStore
	incidents storage.IncidentStore
	executor  QueryExecutor
	notifier  *Notifier
	broadcast UpdateBroadcastFn
}

func NewEvaluator(
	cfg config.AlertsConfig,
	store storage.AlertStore,
	incidents storage.IncidentStore,
	executor QueryExecutor,
	notifier *Notifier,
	broadcast UpdateBroadcastFn,
) *Evaluator {
	if cfg.QueryTimeout <= 0 {
		cfg.QueryTimeout = 10 * time.Second
	}
	return &Evaluator{
		cfg:       cfg,
		store:     store,
		incidents: incidents,
		executor:  executor,
		notifier:  notifier,
		broadcast: broadcast,
	}
}

// ExtractMetricValue extracts a single numeric metric value from LQL rows,
// matching Lozana's client-side extraction semantics.
func ExtractMetricValue(rows []map[string]any) float64 {
	if len(rows) == 0 {
		return 0
	}
	first := rows[0]
	preferredKeys := []string{"count", "count_", "event_count", "value", "total", "avg", "sum", "p95", "p99"}
	for _, key := range preferredKeys {
		if raw, ok := first[key]; ok {
			if f, ok := toFiniteFloat(raw); ok {
				return f
			}
		}
	}
	for _, raw := range first {
		if f, ok := toFiniteFloat(raw); ok {
			return f
		}
	}
	return float64(len(rows))
}

func toFiniteFloat(raw any) (float64, bool) {
	switch v := raw.(type) {
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case float32:
		f := float64(v)
		return f, !math.IsNaN(f) && !math.IsInf(f, 0)
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case int32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(trimmed, 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}

// EvaluateThreshold reports whether value breaches the monitor condition.
func EvaluateThreshold(value float64, operator string, threshold float64) bool {
	switch operator {
	case ">":
		return value > threshold
	case ">=":
		return value >= threshold
	case "<":
		return value < threshold
	case "<=":
		return value <= threshold
	case "=":
		return value == threshold
	case "!=":
		return value != threshold
	default:
		return false
	}
}

// ComputeNextState computes the next monitor state with optional recovery threshold hysteresis.
func ComputeNextState(monitor *models.AlertMonitor, value float64) (nextState string, transitioned bool) {
	prev := monitor.State
	if prev == "" {
		prev = models.AlertStatePending
	}
	breaching := EvaluateThreshold(value, monitor.Operator, monitor.Threshold)

	if prev == models.AlertStateFiring {
		if breaching {
			return models.AlertStateFiring, false
		}
		if monitor.RecoveryThreshold != nil {
			rec := *monitor.RecoveryThreshold
			recovered := false
			switch monitor.Operator {
			case ">", ">=":
				recovered = value <= rec
			case "<", "<=":
				recovered = value >= rec
			default:
				recovered = !breaching
			}
			if !recovered {
				return models.AlertStateFiring, false
			}
		}
		return models.AlertStateResolved, true
	}

	if breaching {
		return models.AlertStateFiring, true
	}
	return models.AlertStateOK, prev != models.AlertStateOK
}

// EvaluateMonitor runs the monitor's LQL query with rolling-window injection,
// updates persisted monitor state & evaluation history (unless dryRun is true),
// links critical alerts to Cortex incidents, and dispatches notifications.
func (e *Evaluator) EvaluateMonitor(ctx context.Context, monitor *models.AlertMonitor, now time.Time, dryRun bool) (*models.AlertEvaluation, []*models.NotificationDelivery) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	prevState := monitor.State
	if prevState == "" {
		prevState = models.AlertStatePending
	}

	effectiveQuery := InjectRollingWindow(monitor.Query, monitor.Window)

	queryCtx, cancel := context.WithTimeout(ctx, e.cfg.QueryTimeout)
	defer cancel()

	started := time.Now()
	rows, err := e.executor.QueryLQL(queryCtx, effectiveQuery, 1000)
	durationMs := time.Since(started).Milliseconds()

	eval := &models.AlertEvaluation{
		ID:            newAlertID("eval"),
		MonitorID:     monitor.ID,
		MonitorName:   monitor.Name,
		Severity:      monitor.Severity,
		PreviousState: prevState,
		Threshold:     monitor.Threshold,
		DurationMs:    durationMs,
		EvaluatedAt:   now.UTC(),
	}

	if err != nil {
		eval.State = models.AlertStateError
		eval.Transitioned = prevState != models.AlertStateError
		eval.Error = err.Error()
		if !dryRun && e.store != nil {
			monitor.State = models.AlertStateError
			monitor.LastError = err.Error()
			monitor.LastEvaluatedAt = &eval.EvaluatedAt
			if eval.Transitioned {
				monitor.LastTransitionAt = &eval.EvaluatedAt
			}
			_ = e.store.SaveMonitor(ctx, monitor)
			_ = e.store.SaveEvaluation(ctx, eval)
			e.emitUpdate(monitor, eval)
		}
		return eval, nil
	}

	value := ExtractMetricValue(rows)
	eval.Value = &value
	nextState, transitioned := ComputeNextState(monitor, value)
	eval.State = nextState
	eval.Transitioned = transitioned

	if dryRun {
		return eval, nil
	}

	// Check active silence window
	var activeSilence *models.AlertSilence
	if e.store != nil {
		activeSilence, _ = e.store.GetActiveSilence(ctx, monitor.ID, now)
	}
	if activeSilence != nil {
		eval.Silenced = true
		ends := activeSilence.EndsAt
		monitor.SilencedUntil = &ends
	} else {
		monitor.SilencedUntil = nil
	}

	// Link firing critical monitors to Cortex incidents; resolve on recovery.
	if transitioned && nextState == models.AlertStateFiring && monitor.Severity == "critical" && e.incidents != nil {
		incID := newAlertID("inc-alert")
		inc := &models.Incident{
			ID:               incID,
			Timestamp:        now.UTC(),
			Status:           "active",
			Severity:         "critical",
			PrimaryService:   inferServiceFromMonitor(monitor),
			AffectedServices: []string{inferServiceFromMonitor(monitor)},
			CreatedAt:        now.UTC(),
		}
		if saveErr := e.incidents.Save(ctx, inc); saveErr == nil {
			monitor.IncidentID = incID
			eval.IncidentID = incID
		}
	} else if transitioned && nextState == models.AlertStateResolved && monitor.IncidentID != "" && e.incidents != nil {
		if inc, getErr := e.incidents.Get(ctx, monitor.IncidentID); getErr == nil && inc != nil {
			resolvedAt := now.UTC()
			inc.Status = "resolved"
			inc.ResolvedAt = &resolvedAt
			_ = e.incidents.Save(ctx, inc)
		}
		eval.IncidentID = monitor.IncidentID
		monitor.IncidentID = ""
	} else if monitor.IncidentID != "" {
		eval.IncidentID = monitor.IncidentID
	}

	// Persist updated monitor state and evaluation history
	monitor.State = nextState
	monitor.LastValue = &value
	monitor.LastError = ""
	monitor.LastEvaluatedAt = &eval.EvaluatedAt
	if transitioned {
		monitor.LastTransitionAt = &eval.EvaluatedAt
	}

	if e.store != nil {
		_ = e.store.SaveMonitor(ctx, monitor)
		_ = e.store.SaveEvaluation(ctx, eval)
	}

	// Dispatch deduplicated notifications only on firing/resolved transitions
	var deliveries []*models.NotificationDelivery
	if transitioned && (nextState == models.AlertStateFiring || nextState == models.AlertStateResolved) && e.notifier != nil {
		measuredText := fmt.Sprintf("%g (threshold %s %g)", value, monitor.Operator, monitor.Threshold)
		summary := fmt.Sprintf("Monitor %q transitioned %s -> %s: measured %s", monitor.Name, prevState, nextState, measuredText)
		notifEvent := NotificationEvent{
			EventType:    nextState,
			Monitor:      monitor,
			Evaluation:   eval,
			MeasuredText: measuredText,
			Summary:      summary,
		}
		if eval.Silenced {
			deliveries = e.notifier.RecordSuppressed(ctx, notifEvent, "suppressed by active silence window")
		} else {
			deliveries = e.notifier.Dispatch(ctx, notifEvent)
		}
	}

	e.emitUpdate(monitor, eval)
	return eval, deliveries
}

func (e *Evaluator) emitUpdate(monitor *models.AlertMonitor, eval *models.AlertEvaluation) {
	if e.broadcast == nil {
		return
	}
	e.broadcast(map[string]any{
		"monitor":    monitor,
		"evaluation": eval,
	})
}

func inferServiceFromMonitor(m *models.AlertMonitor) string {
	lower := strings.ToLower(m.Query)
	if idx := strings.Index(lower, `service = "`); idx >= 0 {
		rest := m.Query[idx+len(`service = "`):]
		if end := strings.Index(rest, `"`); end > 0 {
			return rest[:end]
		}
	}
	return "alert-engine"
}
