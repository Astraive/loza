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

type PostgresAlertStore struct {
	db *sql.DB
}

func (s *PostgresAlertStore) SaveMonitor(ctx context.Context, m *models.AlertMonitor) error {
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
		INSERT INTO alert_monitors (
			id, name, description, query, operator, threshold, recovery_threshold,
			window_expr, interval_seconds, severity, enabled, icon, channel_ids,
			state, last_value, last_evaluated_at, last_transition_at, last_error,
			incident_id, silenced_until, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			description = EXCLUDED.description,
			query = EXCLUDED.query,
			operator = EXCLUDED.operator,
			threshold = EXCLUDED.threshold,
			recovery_threshold = EXCLUDED.recovery_threshold,
			window_expr = EXCLUDED.window_expr,
			interval_seconds = EXCLUDED.interval_seconds,
			severity = EXCLUDED.severity,
			enabled = EXCLUDED.enabled,
			icon = EXCLUDED.icon,
			channel_ids = EXCLUDED.channel_ids,
			state = EXCLUDED.state,
			last_value = EXCLUDED.last_value,
			last_evaluated_at = EXCLUDED.last_evaluated_at,
			last_transition_at = EXCLUDED.last_transition_at,
			last_error = EXCLUDED.last_error,
			incident_id = EXCLUDED.incident_id,
			silenced_until = EXCLUDED.silenced_until,
			updated_at = EXCLUDED.updated_at`,
		m.ID, m.Name, m.Description, m.Query, m.Operator, m.Threshold,
		nullFloatPtr(m.RecoveryThreshold), m.Window, m.IntervalSeconds,
		m.Severity, m.Enabled, m.Icon, string(channelsJSON),
		m.State, nullFloatPtr(m.LastValue), nullTimePtr(m.LastEvaluatedAt),
		nullTimePtr(m.LastTransitionAt), m.LastError, m.IncidentID,
		nullTimePtr(m.SilencedUntil), m.CreatedAt.UTC(), m.UpdatedAt.UTC(),
	)
	return err
}

func (s *PostgresAlertStore) GetMonitor(ctx context.Context, id string) (*models.AlertMonitor, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+alertMonitorSelectCols+` FROM alert_monitors WHERE id = $1`, id)
	m, err := scanAlertMonitor(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return m, err
}

func (s *PostgresAlertStore) ListMonitors(ctx context.Context) ([]*models.AlertMonitor, error) {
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

func (s *PostgresAlertStore) DeleteMonitor(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM alert_monitors WHERE id = $1`, id)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresAlertStore) SaveChannel(ctx context.Context, ch *models.NotificationChannel) error {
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
		INSERT INTO alert_channels (
			id, name, type, enabled, config, secrets, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name,
			type = EXCLUDED.type,
			enabled = EXCLUDED.enabled,
			config = EXCLUDED.config,
			secrets = EXCLUDED.secrets,
			updated_at = EXCLUDED.updated_at`,
		ch.ID, ch.Name, ch.Type, ch.Enabled, string(cfgJSON), string(secretsJSON),
		ch.CreatedAt.UTC(), ch.UpdatedAt.UTC(),
	)
	return err
}

func (s *PostgresAlertStore) GetChannel(ctx context.Context, id string) (*models.NotificationChannel, error) {
	row := s.db.QueryRowContext(ctx, `SELECT id, name, type, enabled, config, secrets, created_at, updated_at FROM alert_channels WHERE id = $1`, id)
	ch, err := scanAlertChannel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return ch, err
}

func (s *PostgresAlertStore) ListChannels(ctx context.Context) ([]*models.NotificationChannel, error) {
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

func (s *PostgresAlertStore) DeleteChannel(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM alert_channels WHERE id = $1`, id)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err == nil && affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresAlertStore) SaveSilence(ctx context.Context, sil *models.AlertSilence) error {
	if sil.CreatedAt.IsZero() {
		sil.CreatedAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO alert_silences (
			id, monitor_id, reason, created_by, starts_at, ends_at, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (id) DO UPDATE SET
			reason = EXCLUDED.reason,
			starts_at = EXCLUDED.starts_at,
			ends_at = EXCLUDED.ends_at`,
		sil.ID, sil.MonitorID, sil.Reason, sil.CreatedBy,
		sil.StartsAt.UTC(), sil.EndsAt.UTC(), sil.CreatedAt.UTC(),
	)
	return err
}

func (s *PostgresAlertStore) GetActiveSilence(ctx context.Context, monitorID string, now time.Time) (*models.AlertSilence, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, monitor_id, reason, created_by, starts_at, ends_at, created_at
		FROM alert_silences
		WHERE monitor_id = $1 AND starts_at <= $2 AND ends_at > $3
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

func (s *PostgresAlertStore) ListSilences(ctx context.Context, monitorID string) ([]*models.AlertSilence, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if monitorID != "" {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, monitor_id, reason, created_by, starts_at, ends_at, created_at
			FROM alert_silences WHERE monitor_id = $1 ORDER BY ends_at DESC`, monitorID)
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

func (s *PostgresAlertStore) DeleteSilencesForMonitor(ctx context.Context, monitorID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM alert_silences WHERE monitor_id = $1`, monitorID)
	return err
}

func (s *PostgresAlertStore) SaveEvaluation(ctx context.Context, eval *models.AlertEvaluation) error {
	if eval.EvaluatedAt.IsZero() {
		eval.EvaluatedAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO alert_evaluations (
			id, monitor_id, monitor_name, severity, state, previous_state,
			transitioned, value, threshold, duration_ms, error, incident_id,
			silenced, evaluated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		ON CONFLICT (id) DO NOTHING`,
		eval.ID, eval.MonitorID, eval.MonitorName, eval.Severity, eval.State,
		eval.PreviousState, eval.Transitioned, nullFloatPtr(eval.Value),
		eval.Threshold, eval.DurationMs, eval.Error, eval.IncidentID,
		eval.Silenced, eval.EvaluatedAt.UTC(),
	)
	return err
}

func (s *PostgresAlertStore) ListEvaluations(ctx context.Context, monitorID string, onlyTransitions bool, limit, offset int) ([]*models.AlertEvaluation, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}

	var conds []string
	var args []any
	argIdx := 1
	if monitorID != "" {
		conds = append(conds, fmt.Sprintf("monitor_id = $%d", argIdx))
		args = append(args, monitorID)
		argIdx++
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
	query += fmt.Sprintf(" ORDER BY evaluated_at DESC LIMIT $%d OFFSET $%d", argIdx, argIdx+1)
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

func (s *PostgresAlertStore) SaveDelivery(ctx context.Context, d *models.NotificationDelivery) error {
	if d.DeliveredAt.IsZero() {
		d.DeliveredAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO alert_deliveries (
			id, monitor_id, evaluation_id, channel_id, channel_name, channel_type,
			event_type, status, attempts, http_status, error, delivered_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (id) DO NOTHING`,
		d.ID, d.MonitorID, d.EvaluationID, d.ChannelID, d.ChannelName, d.ChannelType,
		d.EventType, d.Status, d.Attempts, d.HTTPStatus, d.Error, d.DeliveredAt.UTC(),
	)
	return err
}

func (s *PostgresAlertStore) ListDeliveries(ctx context.Context, monitorID string, limit int) ([]*models.NotificationDelivery, error) {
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
			FROM alert_deliveries WHERE monitor_id = $1 ORDER BY delivered_at DESC LIMIT $2`,
			monitorID, limit)
	} else {
		rows, err = s.db.QueryContext(ctx, `
			SELECT id, monitor_id, evaluation_id, channel_id, channel_name, channel_type,
				event_type, status, attempts, http_status, error, delivered_at
			FROM alert_deliveries ORDER BY delivered_at DESC LIMIT $1`,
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
