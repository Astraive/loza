package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
)

type DuckDBAlertStore struct {
	db *sql.DB
}

func decodeJSONColumn(raw any, dst any) error {
	if raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []byte:
		if len(v) == 0 {
			return nil
		}
		return json.Unmarshal(v, dst)
	case string:
		if strings.TrimSpace(v) == "" {
			return nil
		}
		return json.Unmarshal([]byte(v), dst)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		return json.Unmarshal(b, dst)
	}
}

func nullFloatPtr(v *float64) sql.NullFloat64 {
	if v == nil {
		return sql.NullFloat64{}
	}
	return sql.NullFloat64{Float64: *v, Valid: true}
}

func nullTimePtr(v *time.Time) sql.NullTime {
	if v == nil || v.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: v.UTC(), Valid: true}
}

func ptrFromNullFloat(v sql.NullFloat64) *float64 {
	if !v.Valid {
		return nil
	}
	f := v.Float64
	return &f
}

func ptrFromNullTime(v sql.NullTime) *time.Time {
	if !v.Valid {
		return nil
	}
	t := v.Time.UTC()
	return &t
}

func (s *DuckDBAlertStore) SaveMonitor(ctx context.Context, m *models.AlertMonitor) error {
	m.Normalize()
	now := time.Now().UTC()
	if m.CreatedAt.IsZero() {
		m.CreatedAt = now
	}
	m.UpdatedAt = now

	channelsJSON, err := json.Marshal(m.ChannelIDs)
	if err != nil {
		return fmt.Errorf("marshal channel_ids: %w", err)
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO alert_monitors (
			id, name, description, query, operator, threshold, recovery_threshold,
			window_expr, interval_seconds, severity, enabled, icon, channel_ids,
			state, last_value, last_evaluated_at, last_transition_at, last_error,
			incident_id, silenced_until, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.ID, m.Name, m.Description, m.Query, m.Operator, m.Threshold,
		nullFloatPtr(m.RecoveryThreshold), m.Window, m.IntervalSeconds,
		m.Severity, m.Enabled, m.Icon, string(channelsJSON),
		m.State, nullFloatPtr(m.LastValue), nullTimePtr(m.LastEvaluatedAt),
		nullTimePtr(m.LastTransitionAt), m.LastError, m.IncidentID,
		nullTimePtr(m.SilencedUntil), m.CreatedAt.UTC(), m.UpdatedAt.UTC(),
	)
	return err
}

func scanAlertMonitor(scanner interface{ Scan(...any) error }) (*models.AlertMonitor, error) {
	var (
		m             models.AlertMonitor
		desc          sql.NullString
		icon          sql.NullString
		channelIDsRaw any
		recovery      sql.NullFloat64
		lastVal       sql.NullFloat64
		lastEval      sql.NullTime
		lastTrans     sql.NullTime
		lastErr       sql.NullString
		incidentID    sql.NullString
		silencedUntil sql.NullTime
	)
	if err := scanner.Scan(
		&m.ID, &m.Name, &desc, &m.Query, &m.Operator, &m.Threshold, &recovery,
		&m.Window, &m.IntervalSeconds, &m.Severity, &m.Enabled, &icon, &channelIDsRaw,
		&m.State, &lastVal, &lastEval, &lastTrans, &lastErr,
		&incidentID, &silencedUntil, &m.CreatedAt, &m.UpdatedAt,
	); err != nil {
		return nil, err
	}
	m.Description = desc.String
	m.Icon = icon.String
	m.RecoveryThreshold = ptrFromNullFloat(recovery)
	m.LastValue = ptrFromNullFloat(lastVal)
	m.LastEvaluatedAt = ptrFromNullTime(lastEval)
	m.LastTransitionAt = ptrFromNullTime(lastTrans)
	m.LastError = lastErr.String
	m.IncidentID = incidentID.String
	m.SilencedUntil = ptrFromNullTime(silencedUntil)
	m.CreatedAt = m.CreatedAt.UTC()
	m.UpdatedAt = m.UpdatedAt.UTC()

	var channelIDs []string
	if err := decodeJSONColumn(channelIDsRaw, &channelIDs); err != nil {
		return nil, fmt.Errorf("decode channel_ids: %w", err)
	}
	if channelIDs == nil {
		channelIDs = []string{}
	}
	m.ChannelIDs = channelIDs
	return &m, nil
}

const alertMonitorSelectCols = `
	id, name, description, query, operator, threshold, recovery_threshold,
	window_expr, interval_seconds, severity, enabled, icon, channel_ids,
	state, last_value, last_evaluated_at, last_transition_at, last_error,
	incident_id, silenced_until, created_at, updated_at
`

func (s *DuckDBAlertStore) GetMonitor(ctx context.Context, id string) (*models.AlertMonitor, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+alertMonitorSelectCols+` FROM alert_monitors WHERE id = ?`, id)
	m, err := scanAlertMonitor(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return m, err
}

func (s *DuckDBAlertStore) ListMonitors(ctx context.Context) ([]*models.AlertMonitor, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+alertMonitorSelectCols+` FROM alert_monitors ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	monitors := make([]*models.AlertMonitor, 0)
	for rows.Next() {
		m, err := scanAlertMonitor(rows)
		if err != nil {
			return nil, err
		}
		monitors = append(monitors, m)
	}
	return monitors, rows.Err()
}

func (s *DuckDBAlertStore) DeleteMonitor(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM alert_monitors WHERE id = ?`, id)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *DuckDBAlertStore) SaveChannel(ctx context.Context, ch *models.NotificationChannel) error {
	ch.ExtractSecrets()
	now := time.Now().UTC()
	if ch.CreatedAt.IsZero() {
		ch.CreatedAt = now
	}
	ch.UpdatedAt = now

	cfgJSON, err := json.Marshal(ch.Config)
	if err != nil {
		return fmt.Errorf("marshal channel config: %w", err)
	}
	secretsJSON, err := json.Marshal(ch.Secrets)
	if err != nil {
		return fmt.Errorf("marshal channel secrets: %w", err)
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO alert_channels (
			id, name, type, enabled, config, secrets, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		ch.ID, ch.Name, ch.Type, ch.Enabled, string(cfgJSON), string(secretsJSON),
		ch.CreatedAt.UTC(), ch.UpdatedAt.UTC(),
	)
	return err
}

func scanAlertChannel(scanner interface{ Scan(...any) error }) (*models.NotificationChannel, error) {
	var (
		ch         models.NotificationChannel
		cfgRaw     any
		secretsRaw any
	)
	if err := scanner.Scan(&ch.ID, &ch.Name, &ch.Type, &ch.Enabled, &cfgRaw, &secretsRaw, &ch.CreatedAt, &ch.UpdatedAt); err != nil {
		return nil, err
	}
	ch.CreatedAt = ch.CreatedAt.UTC()
	ch.UpdatedAt = ch.UpdatedAt.UTC()
	ch.Config = map[string]any{}
	ch.Secrets = map[string]string{}
	if err := decodeJSONColumn(cfgRaw, &ch.Config); err != nil {
		return nil, fmt.Errorf("decode channel config: %w", err)
	}
	if err := decodeJSONColumn(secretsRaw, &ch.Secrets); err != nil {
		return nil, fmt.Errorf("decode channel secrets: %w", err)
	}
	ch.HasSecret = len(ch.Secrets) > 0
	return &ch, nil
}

func (s *DuckDBAlertStore) GetChannel(ctx context.Context, id string) (*models.NotificationChannel, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id, name, type, enabled, config, secrets, created_at, updated_at FROM alert_channels WHERE id = ?`, id)
	ch, err := scanAlertChannel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ch, err
}

func (s *DuckDBAlertStore) ListChannels(ctx context.Context) ([]*models.NotificationChannel, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, type, enabled, config, secrets, created_at, updated_at FROM alert_channels ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	channels := make([]*models.NotificationChannel, 0)
	for rows.Next() {
		ch, err := scanAlertChannel(rows)
		if err != nil {
			return nil, err
		}
		channels = append(channels, ch)
	}
	return channels, rows.Err()
}

func (s *DuckDBAlertStore) DeleteChannel(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM alert_channels WHERE id = ?`, id)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *DuckDBAlertStore) SaveSilence(ctx context.Context, sil *models.AlertSilence) error {
	if sil.CreatedAt.IsZero() {
		sil.CreatedAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO alert_silences (
			id, monitor_id, reason, created_by, starts_at, ends_at, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		sil.ID, sil.MonitorID, sil.Reason, sil.CreatedBy,
		sil.StartsAt.UTC(), sil.EndsAt.UTC(), sil.CreatedAt.UTC(),
	)
	return err
}

func scanAlertSilence(scanner interface{ Scan(...any) error }) (*models.AlertSilence, error) {
	var (
		sil       models.AlertSilence
		reason    sql.NullString
		createdBy sql.NullString
	)
	if err := scanner.Scan(&sil.ID, &sil.MonitorID, &reason, &createdBy, &sil.StartsAt, &sil.EndsAt, &sil.CreatedAt); err != nil {
		return nil, err
	}
	sil.Reason = reason.String
	sil.CreatedBy = createdBy.String
	sil.StartsAt = sil.StartsAt.UTC()
	sil.EndsAt = sil.EndsAt.UTC()
	sil.CreatedAt = sil.CreatedAt.UTC()
	return &sil, nil
}

func (s *DuckDBAlertStore) GetActiveSilence(ctx context.Context, monitorID string, now time.Time) (*models.AlertSilence, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, monitor_id, reason, created_by, starts_at, ends_at, created_at
		FROM alert_silences
		WHERE monitor_id = ? AND starts_at <= ? AND ends_at > ?
		ORDER BY ends_at DESC
		LIMIT 1`,
		monitorID, now.UTC(), now.UTC(),
	)
	sil, err := scanAlertSilence(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return sil, err
}

func (s *DuckDBAlertStore) ListSilences(ctx context.Context, monitorID string) ([]*models.AlertSilence, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if monitorID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, monitor_id, reason, created_by, starts_at, ends_at, created_at
			FROM alert_silences WHERE monitor_id = ? ORDER BY ends_at DESC`, monitorID)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, monitor_id, reason, created_by, starts_at, ends_at, created_at
			FROM alert_silences ORDER BY ends_at DESC`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]*models.AlertSilence, 0)
	for rows.Next() {
		sil, err := scanAlertSilence(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sil)
	}
	return out, rows.Err()
}

func (s *DuckDBAlertStore) DeleteSilencesForMonitor(ctx context.Context, monitorID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM alert_silences WHERE monitor_id = ?`, monitorID)
	return err
}

func (s *DuckDBAlertStore) SaveEvaluation(ctx context.Context, eval *models.AlertEvaluation) error {
	if eval.EvaluatedAt.IsZero() {
		eval.EvaluatedAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO alert_evaluations (
			id, monitor_id, monitor_name, severity, state, previous_state,
			transitioned, value, threshold, duration_ms, error, incident_id,
			silenced, evaluated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		eval.ID, eval.MonitorID, eval.MonitorName, eval.Severity, eval.State,
		eval.PreviousState, eval.Transitioned, nullFloatPtr(eval.Value),
		eval.Threshold, eval.DurationMs, eval.Error, eval.IncidentID,
		eval.Silenced, eval.EvaluatedAt.UTC(),
	)
	return err
}

func scanAlertEvaluation(scanner interface{ Scan(...any) error }) (*models.AlertEvaluation, error) {
	var (
		e          models.AlertEvaluation
		val        sql.NullFloat64
		errStr     sql.NullString
		incidentID sql.NullString
	)
	if err := scanner.Scan(
		&e.ID, &e.MonitorID, &e.MonitorName, &e.Severity, &e.State, &e.PreviousState,
		&e.Transitioned, &val, &e.Threshold, &e.DurationMs, &errStr, &incidentID,
		&e.Silenced, &e.EvaluatedAt,
	); err != nil {
		return nil, err
	}
	e.Value = ptrFromNullFloat(val)
	e.Error = errStr.String
	e.IncidentID = incidentID.String
	e.EvaluatedAt = e.EvaluatedAt.UTC()
	return &e, nil
}

func (s *DuckDBAlertStore) ListEvaluations(ctx context.Context, monitorID string, onlyTransitions bool, limit, offset int) ([]*models.AlertEvaluation, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	if monitorID != "" {
		conds = append(conds, "monitor_id = ?")
		args = append(args, monitorID)
	}
	if onlyTransitions {
		conds = append(conds, "transitioned = TRUE")
	}

	query := `SELECT id, monitor_id, monitor_name, severity, state, previous_state,
		transitioned, value, threshold, duration_ms, error, incident_id,
		silenced, evaluated_at FROM alert_evaluations`
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY evaluated_at DESC LIMIT ? OFFSET ?"
	args = append(args, limit, offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]*models.AlertEvaluation, 0)
	for rows.Next() {
		e, err := scanAlertEvaluation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *DuckDBAlertStore) SaveDelivery(ctx context.Context, d *models.NotificationDelivery) error {
	if d.DeliveredAt.IsZero() {
		d.DeliveredAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO alert_deliveries (
			id, monitor_id, evaluation_id, channel_id, channel_name, channel_type,
			event_type, status, attempts, http_status, error, delivered_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.ID, d.MonitorID, d.EvaluationID, d.ChannelID, d.ChannelName, d.ChannelType,
		d.EventType, d.Status, d.Attempts, d.HTTPStatus, d.Error, d.DeliveredAt.UTC(),
	)
	return err
}

func scanAlertDelivery(scanner interface{ Scan(...any) error }) (*models.NotificationDelivery, error) {
	var (
		d          models.NotificationDelivery
		evalID     sql.NullString
		httpStatus sql.NullInt64
		errStr     sql.NullString
	)
	if err := scanner.Scan(
		&d.ID, &d.MonitorID, &evalID, &d.ChannelID, &d.ChannelName, &d.ChannelType,
		&d.EventType, &d.Status, &d.Attempts, &httpStatus, &errStr, &d.DeliveredAt,
	); err != nil {
		return nil, err
	}
	d.EvaluationID = evalID.String
	d.HTTPStatus = int(httpStatus.Int64)
	d.Error = errStr.String
	d.DeliveredAt = d.DeliveredAt.UTC()
	return &d, nil
}

func (s *DuckDBAlertStore) ListDeliveries(ctx context.Context, monitorID string, limit int) ([]*models.NotificationDelivery, error) {
	if limit <= 0 {
		limit = 50
	}
	var (
		rows *sql.Rows
		err  error
	)
	if monitorID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, monitor_id, evaluation_id, channel_id, channel_name, channel_type,
				event_type, status, attempts, http_status, error, delivered_at
			FROM alert_deliveries WHERE monitor_id = ? ORDER BY delivered_at DESC LIMIT ?`,
			monitorID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, monitor_id, evaluation_id, channel_id, channel_name, channel_type,
				event_type, status, attempts, http_status, error, delivered_at
			FROM alert_deliveries ORDER BY delivered_at DESC LIMIT ?`,
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]*models.NotificationDelivery, 0)
	for rows.Next() {
		d, err := scanAlertDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}
