package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/rs/zerolog/log"
)

// eventInsertArgs resolves lifecycle arrays, marshals all JSON event columns,
// and returns the 34 ordered INSERT arguments shared by DuckDB and Postgres.
func eventInsertArgs(event *models.Event, lifecycle *LifecycleData) []any {
	rawJSON, _ := json.Marshal(event.Raw)
	attrsJSON, _ := json.Marshal(event.Attrs)
	checkpoints, processes, groups, timers, links := resolveLifecycleArrays(event, lifecycle)
	checkpointsJSON, _ := json.Marshal(checkpoints)
	processesJSON, _ := json.Marshal(processes)
	groupsJSON, _ := json.Marshal(groups)
	timersJSON, _ := json.Marshal(timers)
	linksJSON, _ := json.Marshal(links)
	httpJSON, _ := json.Marshal(event.HTTP)
	userJSON, _ := json.Marshal(event.User)
	tenantJSON, _ := json.Marshal(event.Tenant)
	errorJSON, _ := json.Marshal(event.Error)

	return []any{
		event.ID, event.EventID, event.Timestamp, event.Service, event.Environment, event.Release,
		event.SchemaVersion, event.EventVersion, event.Event, event.Kind, event.Level, event.Outcome, event.DurationMs,
		event.TraceID, event.SpanID, event.TraceFlags, event.RequestID,
		httpJSON, userJSON, tenantJSON, attrsJSON, errorJSON,
		checkpointsJSON, processesJSON, groupsJSON, timersJSON, linksJSON,
		event.SDKName, event.SDKVersion, event.SDKLanguage,
		rawJSON, event.Provenance, event.IncidentID, time.Now(),
	}
}

func scanRowEvent(scanner interface{ Scan(dest ...any) error }) (*models.Event, error) {
	var event models.Event
	var rawJSON, attrsJSON, httpJSON, userJSON, tenantJSON, errorJSON []byte
	var checkpointsJSON, processesJSON, groupsJSON, timersJSON, linksJSON []byte
	err := scanner.Scan(
		&event.ID, &event.EventID, &event.Timestamp, &event.Service, &event.Environment, &event.Release,
		&event.SchemaVersion, &event.EventVersion, &event.Event, &event.Kind, &event.Level, &event.Outcome, &event.DurationMs,
		&event.TraceID, &event.SpanID, &event.TraceFlags, &event.RequestID,
		&httpJSON, &userJSON, &tenantJSON, &attrsJSON, &errorJSON,
		&checkpointsJSON, &processesJSON, &groupsJSON, &timersJSON, &linksJSON,
		&event.SDKName, &event.SDKVersion, &event.SDKLanguage,
		&rawJSON, &event.Provenance, &event.IncidentID, &event.CreatedAt)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(rawJSON, &event.Raw); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal raw event JSON")
	}
	if err := json.Unmarshal(attrsJSON, &event.Attrs); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal attrs JSON")
	}
	if err := json.Unmarshal(httpJSON, &event.HTTP); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal http JSON")
	}
	if err := json.Unmarshal(userJSON, &event.User); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal user JSON")
	}
	if err := json.Unmarshal(tenantJSON, &event.Tenant); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal tenant JSON")
	}
	if err := json.Unmarshal(errorJSON, &event.Error); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal error JSON")
	}
	if err := json.Unmarshal(checkpointsJSON, &event.Checkpoints); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal checkpoints JSON")
	}
	if err := json.Unmarshal(processesJSON, &event.Processes); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal processes JSON")
	}
	if err := json.Unmarshal(groupsJSON, &event.Groups); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal groups JSON")
	}
	if err := json.Unmarshal(timersJSON, &event.Timers); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal timers JSON")
	}
	if err := json.Unmarshal(linksJSON, &event.Links); err != nil {
		log.Warn().Err(err).Msg("failed to unmarshal links JSON")
	}
	return &event, nil
}

func queryEventRows(ctx context.Context, db *sql.DB, selectCols, clause string, args ...any) ([]*models.Event, error) {
	fullQuery := "SELECT " + selectCols + " FROM events " + clause
	rows, err := db.QueryContext(ctx, fullQuery, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []*models.Event
	for rows.Next() {
		event, err := scanRowEvent(rows)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return events, nil
}
