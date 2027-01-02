package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/rs/zerolog/log"
)

type rowScanner interface{ Scan(dest ...any) error }

func unmarshalJSONField(data []byte, dst any, warnMsg string) {
	if err := json.Unmarshal(data, dst); err != nil {
		log.Warn().Err(err).Msg(warnMsg)
	}
}

func querySlice[T any](ctx context.Context, db *sql.DB, query string, scan func(rowScanner) (T, error), args ...any) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []T
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func queryStringCounts(ctx context.Context, db *sql.DB, query string, args ...any) (map[string]int64, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]int64)
	for rows.Next() {
		var key string
		var count int64
		if err := rows.Scan(&key, &count); err != nil {
			return nil, err
		}
		result[key] = count
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func scanStringRow(r rowScanner) (string, error) {
	var s string
	return s, r.Scan(&s)
}

const eventColumnCount = 34

var (
	jsonNullBytes        = []byte("null")
	jsonEmptyObjectBytes = []byte("{}")
	jsonEmptyArrayBytes  = []byte("[]")
)

func marshalMapOrEmpty(m map[string]interface{}) []byte {
	if m == nil {
		return jsonNullBytes
	}
	if len(m) == 0 {
		return jsonEmptyObjectBytes
	}
	b, _ := json.Marshal(m)
	return b
}

func marshalSliceOrEmpty[T any](s []T) []byte {
	if s == nil {
		return jsonNullBytes
	}
	if len(s) == 0 {
		return jsonEmptyArrayBytes
	}
	b, _ := json.Marshal(s)
	return b
}

func marshalPtrOrNull[T any](p *T) []byte {
	if p == nil {
		return jsonNullBytes
	}
	b, _ := json.Marshal(p)
	return b
}

// appendEventInsertArgs resolves lifecycle arrays, marshals populated JSON
// event columns (skipping json.Marshal for nil/empty values), and appends the
// 34 ordered INSERT arguments shared by DuckDB and Postgres to dst.
func appendEventInsertArgs(dst []any, event *models.Event, lifecycle *LifecycleData, now time.Time) []any {
	rawJSON := marshalMapOrEmpty(event.Raw)
	attrsJSON := marshalMapOrEmpty(event.Attrs)
	checkpoints, processes, groups, timers, links := resolveLifecycleArrays(event, lifecycle)
	checkpointsJSON := marshalSliceOrEmpty(checkpoints)
	processesJSON := marshalSliceOrEmpty(processes)
	groupsJSON := marshalSliceOrEmpty(groups)
	timersJSON := marshalSliceOrEmpty(timers)
	linksJSON := marshalSliceOrEmpty(links)
	httpJSON := marshalPtrOrNull(event.HTTP)
	userJSON := marshalMapOrEmpty(event.User)
	tenantJSON := marshalMapOrEmpty(event.Tenant)
	errorJSON := marshalPtrOrNull(event.Error)

	return append(dst,
		event.ID, event.EventID, event.Timestamp, event.Service, event.Environment, event.Release,
		event.SchemaVersion, event.EventVersion, event.Event, event.Kind, event.Level, event.Outcome, event.DurationMs,
		event.TraceID, event.SpanID, event.TraceFlags, event.RequestID,
		httpJSON, userJSON, tenantJSON, attrsJSON, errorJSON,
		checkpointsJSON, processesJSON, groupsJSON, timersJSON, linksJSON,
		event.SDKName, event.SDKVersion, event.SDKLanguage,
		rawJSON, event.Provenance, event.IncidentID, now,
	)
}

// eventInsertArgs resolves lifecycle arrays, marshals all JSON event columns,
// and returns the 34 ordered INSERT arguments shared by DuckDB and Postgres.
func eventInsertArgs(event *models.Event, lifecycle *LifecycleData, now time.Time) []any {
	return appendEventInsertArgs(make([]any, 0, eventColumnCount), event, lifecycle, now)
}

func scanRowEvent(scanner rowScanner) (*models.Event, error) {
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
	unmarshalJSONField(rawJSON, &event.Raw, "failed to unmarshal raw event JSON")
	unmarshalJSONField(attrsJSON, &event.Attrs, "failed to unmarshal attrs JSON")
	unmarshalJSONField(httpJSON, &event.HTTP, "failed to unmarshal http JSON")
	unmarshalJSONField(userJSON, &event.User, "failed to unmarshal user JSON")
	unmarshalJSONField(tenantJSON, &event.Tenant, "failed to unmarshal tenant JSON")
	unmarshalJSONField(errorJSON, &event.Error, "failed to unmarshal error JSON")
	unmarshalJSONField(checkpointsJSON, &event.Checkpoints, "failed to unmarshal checkpoints JSON")
	unmarshalJSONField(processesJSON, &event.Processes, "failed to unmarshal processes JSON")
	unmarshalJSONField(groupsJSON, &event.Groups, "failed to unmarshal groups JSON")
	unmarshalJSONField(timersJSON, &event.Timers, "failed to unmarshal timers JSON")
	unmarshalJSONField(linksJSON, &event.Links, "failed to unmarshal links JSON")
	return &event, nil
}

// sqlEventStore implements all dialect-agnostic EventStore methods.
type sqlEventStore struct {
	db      *sql.DB
	dialect sqlDialect
}

func (s sqlEventStore) insertSQL() string {
	return s.dialect.rebind(
		"INSERT INTO events (" + s.dialect.eventColumns() + ") " +
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
			"ON CONFLICT (id) DO NOTHING",
	)
}

func (s sqlEventStore) queryEvents(ctx context.Context, clause string, args ...any) ([]*models.Event, error) {
	return querySlice(ctx, s.db, s.dialect.rebind("SELECT "+s.dialect.eventColumns()+" FROM events "+clause), scanRowEvent, args...)
}

// queryAllEvents is kept as an internal helper for DuckDB row-iteration tests.
func queryAllEvents(ctx context.Context, db *sql.DB, query string, args ...any) ([]*models.Event, error) {
	return sqlEventStore{db: db, dialect: duckdbDialect}.queryEvents(ctx, query, args...)
}

func (s sqlEventStore) Save(ctx context.Context, event *models.Event, lifecycle *LifecycleData) error {
	_, err := s.db.ExecContext(ctx, s.insertSQL(), eventInsertArgs(event, lifecycle, time.Now())...)
	return err
}

func (s sqlEventStore) SaveBatch(ctx context.Context, events []*models.Event, lifecycles []*LifecycleData) error {
	if len(events) == 0 {
		return nil
	}

	// Deduplicate intra-batch duplicate event IDs preserving the first
	// occurrence so multi-row ON CONFLICT (id) DO NOTHING matches sequential
	// insert semantics across both DuckDB and PostgreSQL.
	dedupEvents := events
	dedupLifecycles := lifecycles
	if len(events) > 1 {
		seen := make(map[string]struct{}, len(events))
		hasDup := false
		for _, e := range events {
			if e == nil || e.ID == "" {
				continue
			}
			if _, ok := seen[e.ID]; ok {
				hasDup = true
				break
			}
			seen[e.ID] = struct{}{}
		}
		if hasDup {
			clear(seen)
			dedupEvents = make([]*models.Event, 0, len(events))
			if len(lifecycles) > 0 {
				dedupLifecycles = make([]*LifecycleData, 0, len(events))
			}
			for i, e := range events {
				if e != nil && e.ID != "" {
					if _, ok := seen[e.ID]; ok {
						continue
					}
					seen[e.ID] = struct{}{}
				}
				dedupEvents = append(dedupEvents, e)
				if len(lifecycles) > 0 {
					var lc *LifecycleData
					if i < len(lifecycles) {
						lc = lifecycles[i]
					}
					dedupLifecycles = append(dedupLifecycles, lc)
				}
			}
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	chunkSize := s.dialect.eventBatchChunkSize
	if chunkSize <= 0 {
		chunkSize = eventBatchChunkSize
	}
	eventCols := s.dialect.eventColumns()
	now := time.Now()

	for start := 0; start < len(dedupEvents); start += chunkSize {
		end := min(start+chunkSize, len(dedupEvents))
		chunk := dedupEvents[start:end]

		var b strings.Builder
		b.Grow(len(eventCols) + 64 + len(chunk)*(eventColumnCount*5+4))
		b.WriteString("INSERT INTO events (")
		b.WriteString(eventCols)
		b.WriteString(") VALUES ")
		s.dialect.appendValuesPlaceholders(&b, len(chunk), eventColumnCount)
		b.WriteString(" ON CONFLICT (id) DO NOTHING")

		args := make([]any, 0, len(chunk)*eventColumnCount)
		for i, e := range chunk {
			var lifecycle *LifecycleData
			if idx := start + i; idx < len(dedupLifecycles) {
				lifecycle = dedupLifecycles[idx]
			}
			args = appendEventInsertArgs(args, e, lifecycle, now)
		}

		if _, err := tx.ExecContext(ctx, b.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s sqlEventStore) Get(ctx context.Context, id string) (*models.Event, error) {
	query := s.dialect.rebind("SELECT " + s.dialect.eventColumns() + " FROM events WHERE id = ? LIMIT 1")
	return scanRowEvent(s.db.QueryRowContext(ctx, query, id))
}

func (s sqlEventStore) List(ctx context.Context, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "ORDER BY timestamp DESC LIMIT ? OFFSET ?", limit, offset)
}
func (s sqlEventStore) FindByTraceID(ctx context.Context, traceID string) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE trace_id = ? ORDER BY timestamp", traceID)
}
func (s sqlEventStore) FindByIncidentID(ctx context.Context, incidentID string) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE incident_id = ? ORDER BY timestamp", incidentID)
}
func (s sqlEventStore) FindByEventName(ctx context.Context, eventName string, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE event = ? ORDER BY timestamp DESC LIMIT ? OFFSET ?", eventName, limit, offset)
}
func (s sqlEventStore) FindByOutcome(ctx context.Context, outcome string, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE outcome = ? ORDER BY timestamp DESC LIMIT ? OFFSET ?", outcome, limit, offset)
}
func (s sqlEventStore) FindByLevel(ctx context.Context, level string, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE level = ? ORDER BY timestamp DESC LIMIT ? OFFSET ?", level, limit, offset)
}
func (s sqlEventStore) FindByDurationRange(ctx context.Context, minMs, maxMs float64, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE duration_ms >= ? AND duration_ms <= ? ORDER BY duration_ms DESC LIMIT ? OFFSET ?", minMs, maxMs, limit, offset)
}
func (s sqlEventStore) FindByEnvironment(ctx context.Context, env string, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE environment = ? ORDER BY timestamp DESC LIMIT ? OFFSET ?", env, limit, offset)
}
func (s sqlEventStore) FindByRelease(ctx context.Context, release string, limit, offset int) ([]*models.Event, error) {
	return s.queryEvents(ctx, "WHERE release = ? ORDER BY timestamp DESC LIMIT ? OFFSET ?", release, limit, offset)
}

func (s sqlEventStore) FindByService(ctx context.Context, service string, from, to string) ([]*models.Event, error) {
	clause := "WHERE service = ?"
	args := []any{service}
	if from != "" {
		clause += " AND timestamp >= ?"
		args = append(args, from)
	}
	if to != "" {
		clause += " AND timestamp <= ?"
		args = append(args, to)
	}
	return s.queryEvents(ctx, clause+" ORDER BY timestamp", args...)
}

func (s sqlEventStore) CountByOutcome(ctx context.Context, service string, from, to time.Time) (map[string]int64, error) {
	query := s.dialect.rebind("SELECT outcome, COUNT(*) as cnt FROM events WHERE service = ? AND timestamp >= ? AND timestamp <= ? GROUP BY outcome")
	return queryStringCounts(ctx, s.db, query, service, from, to)
}

func (s sqlEventStore) CountByEventName(ctx context.Context, service string, from, to time.Time) (map[string]int64, error) {
	query := s.dialect.rebind("SELECT event, COUNT(*) as cnt FROM events WHERE service = ? AND timestamp >= ? AND timestamp <= ? AND event IS NOT NULL GROUP BY event")
	return queryStringCounts(ctx, s.db, query, service, from, to)
}

func (s sqlEventStore) AverageDuration(ctx context.Context, eventName string, from, to time.Time) (float64, error) {
	var avg sql.NullFloat64
	query := s.dialect.rebind("SELECT AVG(duration_ms) FROM events WHERE event = ? AND timestamp >= ? AND timestamp <= ? AND duration_ms IS NOT NULL")
	err := s.db.QueryRowContext(ctx, query, eventName, from, to).Scan(&avg)
	if err != nil || !avg.Valid {
		return 0, err
	}
	return avg.Float64, nil
}

func (s sqlEventStore) DistinctServices(ctx context.Context) ([]string, error) {
	return querySlice(ctx, s.db, "SELECT DISTINCT service FROM events ORDER BY service", scanStringRow)
}

func (s sqlEventStore) DistinctEventNames(ctx context.Context) ([]string, error) {
	return querySlice(ctx, s.db, "SELECT DISTINCT event FROM events WHERE event IS NOT NULL ORDER BY event", scanStringRow)
}

// sqlTopologyStore implements all dialect-agnostic TopologyStore methods.
type sqlTopologyStore struct {
	db      *sql.DB
	dialect sqlDialect
}

func scanServiceAliasRow(scanner rowScanner) (*models.ServiceAlias, error) {
	var a models.ServiceAlias
	err := scanner.Scan(&a.ID, &a.Alias, &a.Canonical, &a.ValidFrom, &a.ValidTo, &a.CreatedAt)
	return &a, err
}

func (s sqlTopologyStore) SaveAlias(ctx context.Context, alias *models.ServiceAlias) error {
	query := s.dialect.rebind("INSERT INTO topology_aliases (id, alias, canonical, valid_from, valid_to, created_at) VALUES (?, ?, ?, ?, ?, ?)")
	_, err := s.db.ExecContext(ctx, query, alias.ID, alias.Alias, alias.Canonical, alias.ValidFrom, alias.ValidTo, time.Now())
	return err
}

func (s sqlTopologyStore) GetAlias(ctx context.Context, alias string, timestamp string) (*models.ServiceAlias, error) {
	ts, err := parseTopologyTimestamp(timestamp)
	if err != nil {
		return nil, err
	}
	query, args := s.dialect.bind(
		"SELECT id, alias, canonical, valid_from, valid_to, created_at FROM topology_aliases WHERE alias = ?1 AND valid_from <= ?2 AND (valid_to IS NULL OR valid_to > ?2) ORDER BY valid_from DESC LIMIT 1",
		alias, ts,
	)
	return scanServiceAliasRow(s.db.QueryRowContext(ctx, query, args...))
}

func (s sqlTopologyStore) GetHistory(ctx context.Context, service string) ([]*models.ServiceAlias, error) {
	query, args := s.dialect.bind(
		"SELECT id, alias, canonical, valid_from, valid_to, created_at FROM topology_aliases WHERE alias = ?1 OR canonical = ?1 ORDER BY valid_from",
		service,
	)
	return querySlice(ctx, s.db, query, scanServiceAliasRow, args...)
}

// sqlGraphStore implements all dialect-agnostic GraphStore and BatchGraphStore methods.
type sqlGraphStore struct {
	db      *sql.DB
	dialect sqlDialect
}

func scanNodeRow(scanner rowScanner) (*models.Node, error) {
	var node models.Node
	var attrsJSON []byte
	if err := scanner.Scan(&node.ID, &node.Type, &node.Label, &attrsJSON, &node.CreatedAt, &node.UpdatedAt); err != nil {
		return nil, err
	}
	unmarshalJSONField(attrsJSON, &node.Attributes, "failed to unmarshal node attributes")
	return &node, nil
}

func scanEdgeRow(scanner rowScanner) (*models.Edge, error) {
	var edge models.Edge
	var attrsJSON []byte
	if err := scanner.Scan(&edge.ID, &edge.FromNodeID, &edge.ToNodeID, &edge.Type, &edge.Weight, &attrsJSON, &edge.CreatedAt); err != nil {
		return nil, err
	}
	unmarshalJSONField(attrsJSON, &edge.Attributes, "failed to unmarshal edge attributes")
	return &edge, nil
}

func (s sqlGraphStore) SaveNode(ctx context.Context, node *models.Node) error {
	attrsJSON, _ := json.Marshal(node.Attributes)
	query := s.dialect.rebind(
		"INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)" + s.dialect.nodeUpsertClause(),
	)
	_, err := s.db.ExecContext(ctx, query, node.ID, node.Type, node.Label, attrsJSON, node.CreatedAt, time.Now())
	return err
}

func (s sqlGraphStore) EnsureNode(ctx context.Context, node *models.Node) error {
	attrsJSON := marshalMapOrEmpty(node.Attributes)
	now := time.Now()
	createdAt := node.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	query := s.dialect.rebind(
		"INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
	)
	_, err := s.db.ExecContext(ctx, query, node.ID, node.Type, node.Label, attrsJSON, createdAt, now)
	return err
}

func (s sqlGraphStore) EnsureNodes(ctx context.Context, nodes []*models.Node) error {
	uniqueNodes := deduplicateNodesByIDFirst(nodes)
	if len(uniqueNodes) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	chunkSize := s.dialect.graphBatchChunkSize
	if chunkSize <= 0 {
		chunkSize = graphBatchChunkSize
	}
	now := time.Now()

	for start := 0; start < len(uniqueNodes); start += chunkSize {
		chunk := uniqueNodes[start:min(start+chunkSize, len(uniqueNodes))]

		var b strings.Builder
		b.Grow(128 + len(chunk)*32)
		b.WriteString("INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES ")
		s.dialect.appendValuesPlaceholders(&b, len(chunk), 6)
		b.WriteString(" ON CONFLICT (id) DO NOTHING")

		args := make([]any, 0, len(chunk)*6)
		for _, node := range chunk {
			createdAt := node.CreatedAt
			if createdAt.IsZero() {
				createdAt = now
			}
			args = append(args, node.ID, node.Type, node.Label, marshalMapOrEmpty(node.Attributes), createdAt, now)
		}

		if _, err := tx.ExecContext(ctx, b.String(), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func uniqueNonEmptyIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	unique := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	return unique
}

func (s sqlGraphStore) GetNode(ctx context.Context, id string) (*models.Node, error) {
	query := s.dialect.rebind("SELECT id, type, label, attributes, created_at, updated_at FROM graph_nodes WHERE id = ?")
	node, err := scanNodeRow(s.db.QueryRowContext(ctx, query, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: graph node %q", ErrNotFound, id)
	}
	return node, err
}

func (s sqlGraphStore) ListNodes(ctx context.Context, nodeType string, limit int) ([]*models.Node, error) {
	query := "SELECT id, type, label, attributes, created_at, updated_at FROM graph_nodes"
	var args []any
	if nodeType != "" {
		query += " WHERE type = ?"
		args = append(args, nodeType)
	}
	query += " LIMIT ?"
	args = append(args, limit)
	return querySlice(ctx, s.db, s.dialect.rebind(query), scanNodeRow, args...)
}

func (s sqlGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	attrsJSON, _ := json.Marshal(edge.Attributes)
	query := s.dialect.rebind(
		"INSERT INTO graph_edges (id, from_node_id, to_node_id, type, weight, attributes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
	)
	_, err := s.db.ExecContext(ctx, query, edge.ID, edge.FromNodeID, edge.ToNodeID, edge.Type, edge.Weight, attrsJSON, time.Now())
	return err
}

func (s sqlGraphStore) SaveBatch(ctx context.Context, nodes []*models.Node, edges []*models.Edge) error {
	dedupNodes := deduplicateNodesByID(nodes)
	dedupEdges := deduplicateEdgesByID(edges)
	if len(dedupNodes) == 0 && len(dedupEdges) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	chunkSize := s.dialect.graphBatchChunkSize
	now := time.Now()
	for start := 0; start < len(dedupNodes); start += chunkSize {
		chunk := dedupNodes[start:min(start+chunkSize, len(dedupNodes))]
		var b strings.Builder
		b.WriteString("INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES ")
		args := make([]any, 0, len(chunk)*6)
		for i, node := range chunk {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("(?, ?, ?, ?, ?, ?)")
			attrsJSON, _ := json.Marshal(node.Attributes)
			args = append(args, node.ID, node.Type, node.Label, attrsJSON, node.CreatedAt, now)
		}
		b.WriteString(s.dialect.nodeUpsertClause())
		if _, err := tx.ExecContext(ctx, s.dialect.rebind(b.String()), args...); err != nil {
			return err
		}
	}

	for start := 0; start < len(dedupEdges); start += chunkSize {
		chunk := dedupEdges[start:min(start+chunkSize, len(dedupEdges))]
		var b strings.Builder
		b.WriteString("INSERT INTO graph_edges (id, from_node_id, to_node_id, type, weight, attributes, created_at) VALUES ")
		args := make([]any, 0, len(chunk)*7)
		for i, edge := range chunk {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString("(?, ?, ?, ?, ?, ?, ?)")
			attrsJSON, _ := json.Marshal(edge.Attributes)
			createdAt := edge.CreatedAt
			if createdAt.IsZero() {
				createdAt = now
			}
			args = append(args, edge.ID, edge.FromNodeID, edge.ToNodeID, edge.Type, edge.Weight, attrsJSON, createdAt)
		}
		b.WriteString(" ON CONFLICT (id) DO NOTHING")
		if _, err := tx.ExecContext(ctx, s.dialect.rebind(b.String()), args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s sqlGraphStore) GetEdges(ctx context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	args := []any{nodeID}
	query := "SELECT id, from_node_id, to_node_id, type, weight, attributes, created_at FROM graph_edges WHERE (from_node_id = ?1 OR to_node_id = ?1)"
	if edgeType != "" {
		query += " AND type = ?2"
		args = append(args, edgeType)
	}
	boundQuery, boundArgs := s.dialect.bind(query, args...)
	return querySlice(ctx, s.db, boundQuery, scanEdgeRow, boundArgs...)
}

// sqlIncidentStore implements all IncidentStore methods.
type sqlIncidentStore struct {
	db      *sql.DB
	dialect sqlDialect
}

func scanIncidentRow(scanner rowScanner) (*models.Incident, error) {
	var inc models.Incident
	var servicesJSON []byte
	if err := scanner.Scan(&inc.ID, &inc.Timestamp, &inc.SignatureID, &inc.Status, &inc.Severity, &inc.PrimaryService, &servicesJSON, &inc.CreatedAt, &inc.ResolvedAt); err != nil {
		return nil, err
	}
	unmarshalJSONField(servicesJSON, &inc.AffectedServices, "failed to unmarshal incident affected services")
	return &inc, nil
}

func (s sqlIncidentStore) Save(ctx context.Context, incident *models.Incident) error {
	servicesJSON, _ := json.Marshal(incident.AffectedServices)
	query := s.dialect.rebind(
		"INSERT INTO incidents (id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, resolved_at = EXCLUDED.resolved_at",
	)
	_, err := s.db.ExecContext(ctx, query, incident.ID, incident.Timestamp, incident.SignatureID, incident.Status, incident.Severity, incident.PrimaryService, servicesJSON, time.Now(), incident.ResolvedAt)
	return err
}

func (s sqlIncidentStore) Get(ctx context.Context, id string) (*models.Incident, error) {
	query := s.dialect.rebind("SELECT id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at FROM incidents WHERE id = ?")
	inc, err := scanIncidentRow(s.db.QueryRowContext(ctx, query, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: incident %q", ErrNotFound, id)
	}
	return inc, err
}

func (s sqlIncidentStore) GetBySignature(ctx context.Context, signatureID string) (*models.Incident, error) {
	query := s.dialect.rebind("SELECT id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at FROM incidents WHERE signature_id = ? LIMIT 1")
	inc, err := scanIncidentRow(s.db.QueryRowContext(ctx, query, signatureID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: incident for signature %q", ErrNotFound, signatureID)
	}
	return inc, err
}

func (s sqlIncidentStore) List(ctx context.Context, limit, offset int) ([]*models.Incident, error) {
	query := s.dialect.rebind("SELECT id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at FROM incidents ORDER BY timestamp DESC LIMIT ? OFFSET ?")
	return querySlice(ctx, s.db, query, scanIncidentRow, limit, offset)
}

// sqlSignatureStore implements all dialect-agnostic SignatureStore methods.
type sqlSignatureStore struct {
	db      *sql.DB
	dialect sqlDialect
}

const signatureSelectCols = "signature_id, shape, service_roles, symptoms, temporal_pattern, remediation, feature_vector, feature_weights, occurrence_count, avg_resolution_time_seconds, version, parent_signature_id, decay_factor, last_matched_at, behavioral_hash, created_at, updated_at"

func scanSignatureRow(scanner rowScanner) (*models.IncidentSignature, error) {
	var sig models.IncidentSignature
	var rolesJSON, symptomsJSON, patternJSON, remediationJSON, vectorJSON, weightsJSON []byte
	if err := scanner.Scan(&sig.SignatureID, &sig.Shape, &rolesJSON, &symptomsJSON, &patternJSON, &remediationJSON, &vectorJSON, &weightsJSON, &sig.OccurrenceCount, &sig.AvgResolutionTime, &sig.Version, &sig.ParentSignatureID, &sig.DecayFactor, &sig.LastMatchedAt, &sig.BehavioralHash, &sig.CreatedAt, &sig.UpdatedAt); err != nil {
		return nil, err
	}
	unmarshalJSONField(rolesJSON, &sig.ServiceRoles, "failed to unmarshal signature service roles")
	unmarshalJSONField(symptomsJSON, &sig.Symptoms, "failed to unmarshal signature symptoms")
	unmarshalJSONField(patternJSON, &sig.TemporalPattern, "failed to unmarshal signature temporal pattern")
	unmarshalJSONField(remediationJSON, &sig.Remediation, "failed to unmarshal signature remediation")
	unmarshalJSONField(vectorJSON, &sig.FeatureVector, "failed to unmarshal signature feature vector")
	unmarshalJSONField(weightsJSON, &sig.FeatureWeights, "failed to unmarshal signature feature weights")
	return &sig, nil
}

func (s sqlSignatureStore) Save(ctx context.Context, sig *models.IncidentSignature) error {
	rolesJSON, _ := json.Marshal(sig.ServiceRoles)
	symptomsJSON, _ := json.Marshal(sig.Symptoms)
	patternJSON, _ := json.Marshal(sig.TemporalPattern)
	remediationJSON, _ := json.Marshal(sig.Remediation)
	vectorJSON, _ := json.Marshal(sig.FeatureVector)
	weightsJSON, _ := json.Marshal(sig.FeatureWeights)

	if sig.DecayFactor == 0 {
		sig.DecayFactor = 1.0
	}

	query := s.dialect.rebind(
		`INSERT INTO incident_signatures (` + signatureSelectCols + `)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (signature_id) DO UPDATE SET
		shape = EXCLUDED.shape, service_roles = EXCLUDED.service_roles, symptoms = EXCLUDED.symptoms, temporal_pattern = EXCLUDED.temporal_pattern, remediation = EXCLUDED.remediation, feature_vector = EXCLUDED.feature_vector, feature_weights = EXCLUDED.feature_weights, occurrence_count = EXCLUDED.occurrence_count, avg_resolution_time_seconds = EXCLUDED.avg_resolution_time_seconds, version = EXCLUDED.version, parent_signature_id = EXCLUDED.parent_signature_id, decay_factor = EXCLUDED.decay_factor, last_matched_at = EXCLUDED.last_matched_at, behavioral_hash = EXCLUDED.behavioral_hash, updated_at = EXCLUDED.updated_at`,
	)
	_, err := s.db.ExecContext(ctx, query,
		sig.SignatureID, sig.Shape, rolesJSON, symptomsJSON, patternJSON, remediationJSON, vectorJSON, weightsJSON, sig.OccurrenceCount, sig.AvgResolutionTime, sig.Version, sig.ParentSignatureID, sig.DecayFactor, sig.LastMatchedAt, sig.BehavioralHash, sig.CreatedAt, time.Now())
	return err
}

func (s sqlSignatureStore) Get(ctx context.Context, id string) (*models.IncidentSignature, error) {
	query := s.dialect.rebind("SELECT " + signatureSelectCols + " FROM incident_signatures WHERE signature_id = ?")
	sig, err := scanSignatureRow(s.db.QueryRowContext(ctx, query, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: signature %q", ErrNotFound, id)
	}
	return sig, err
}

func (s sqlSignatureStore) List(ctx context.Context, limit int) ([]*models.IncidentSignature, error) {
	query := s.dialect.rebind("SELECT " + signatureSelectCols + " FROM incident_signatures ORDER BY occurrence_count DESC LIMIT ?")
	return querySlice(ctx, s.db, query, scanSignatureRow, limit)
}

func (s sqlSignatureStore) FindByBehavioralHash(ctx context.Context, hash string) ([]*models.IncidentSignature, error) {
	query := s.dialect.rebind("SELECT " + signatureSelectCols + " FROM incident_signatures WHERE behavioral_hash = ? AND decay_factor >= 0.1 ORDER BY occurrence_count DESC")
	rows, err := s.db.QueryContext(ctx, query, hash)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var sigs []*models.IncidentSignature
	for rows.Next() {
		sig, err := scanSignatureRow(rows)
		if err != nil {
			continue
		}
		sigs = append(sigs, sig)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return sigs, nil
}

func (s sqlSignatureStore) UpdateDecay(ctx context.Context, signatureID string, factor float64) error {
	query := s.dialect.rebind("UPDATE incident_signatures SET decay_factor = ?, updated_at = ? WHERE signature_id = ?")
	_, err := s.db.ExecContext(ctx, query, factor, time.Now(), signatureID)
	return err
}

func (s sqlSignatureStore) ArchiveStale(ctx context.Context, threshold float64) (int, error) {
	query := s.dialect.rebind("DELETE FROM incident_signatures WHERE decay_factor < ?")
	result, err := s.db.ExecContext(ctx, query, threshold)
	if err != nil {
		return 0, err
	}
	rows, _ := result.RowsAffected()
	return int(rows), nil
}

func (s sqlSignatureStore) UpdateLastMatched(ctx context.Context, signatureID string) error {
	now := time.Now()
	query := s.dialect.rebind("UPDATE incident_signatures SET last_matched_at = ?, updated_at = ? WHERE signature_id = ?")
	_, err := s.db.ExecContext(ctx, query, now, now, signatureID)
	return err
}

// sqlRemediationStore implements all RemediationStore methods.
type sqlRemediationStore struct {
	db      *sql.DB
	dialect sqlDialect
}

func scanRemediationRow(scanner rowScanner) (*models.Remediation, error) {
	var rem models.Remediation
	var attrsJSON []byte
	if err := scanner.Scan(&rem.RemediationID, &rem.IncidentID, &rem.SignatureID, &rem.Action, &rem.Timestamp, &rem.Operator, &attrsJSON); err != nil {
		return nil, err
	}
	unmarshalJSONField(attrsJSON, &rem.Attributes, "failed to unmarshal remediation attributes")
	return &rem, nil
}

func (s sqlRemediationStore) Save(ctx context.Context, rem *models.Remediation) error {
	attrsJSON, _ := json.Marshal(rem.Attributes)
	query := s.dialect.rebind(
		"INSERT INTO remediations (remediation_id, incident_id, signature_id, action, timestamp, operator, attributes) VALUES (?, ?, ?, ?, ?, ?, ?)",
	)
	_, err := s.db.ExecContext(ctx, query, rem.RemediationID, rem.IncidentID, rem.SignatureID, rem.Action, rem.Timestamp, rem.Operator, attrsJSON)
	return err
}

func (s sqlRemediationStore) Get(ctx context.Context, id string) (*models.Remediation, error) {
	query := s.dialect.rebind("SELECT remediation_id, incident_id, signature_id, action, timestamp, operator, attributes FROM remediations WHERE remediation_id = ?")
	return scanRemediationRow(s.db.QueryRowContext(ctx, query, id))
}

func (s sqlRemediationStore) ListByIncident(ctx context.Context, incidentID string) ([]*models.Remediation, error) {
	query := s.dialect.rebind("SELECT remediation_id, incident_id, signature_id, action, timestamp, operator, attributes FROM remediations WHERE incident_id = ? ORDER BY timestamp")
	return querySlice(ctx, s.db, query, scanRemediationRow, incidentID)
}

func (s sqlRemediationStore) ListBySignature(ctx context.Context, signatureID string, limit int) ([]*models.RemediationStats, error) {
	query := s.dialect.rebind(`
		SELECT r.action,
		       COUNT(*) as total,
		       SUM(CASE WHEN f.outcome_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) as successful,
		       AVG(f.time_to_resolve_seconds) as avg_time
		FROM remediations r
		LEFT JOIN remediation_feedback f ON r.remediation_id = f.remediation_id
		WHERE r.signature_id = ?
		GROUP BY r.action
		ORDER BY successful DESC
		LIMIT ?`)
	return querySlice(ctx, s.db, query, func(r rowScanner) (*models.RemediationStats, error) {
		var stat models.RemediationStats
		var avgTime sql.NullFloat64
		if err := r.Scan(&stat.Action, &stat.TotalAttempts, &stat.SuccessfulCount, &avgTime); err != nil {
			return nil, err
		}
		if stat.TotalAttempts > 0 {
			stat.SuccessRate = float64(stat.SuccessfulCount) / float64(stat.TotalAttempts)
		}
		if avgTime.Valid {
			// RemediationStats exposes whole seconds, so fractional averages
			// are rounded to the nearest second.
			stat.AvgTimeToResolve = int64(math.Round(avgTime.Float64))
		}
		return &stat, nil
	}, signatureID, limit)
}

// sqlFeedbackStore implements all FeedbackStore methods.
type sqlFeedbackStore struct {
	db      *sql.DB
	dialect sqlDialect
}

func (s sqlFeedbackStore) Save(ctx context.Context, fb *models.RemediationFeedback) error {
	fb.OutcomeCategory = models.OutcomeCategory(fb.OutcomeCode)
	query := s.dialect.rebind(
		"INSERT INTO remediation_feedback (feedback_id, remediation_id, incident_id, outcome_code, outcome_category, time_to_resolve_seconds, timestamp, notes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
	)
	_, err := s.db.ExecContext(ctx, query, fb.FeedbackID, fb.RemediationID, fb.IncidentID, fb.OutcomeCode, fb.OutcomeCategory, fb.TimeToResolve, fb.Timestamp, fb.Notes)
	return err
}

func (s sqlFeedbackStore) GetByRemediation(ctx context.Context, remediationID string) ([]*models.RemediationFeedback, error) {
	query := s.dialect.rebind("SELECT feedback_id, remediation_id, incident_id, outcome_code, outcome_category, time_to_resolve_seconds, timestamp, notes FROM remediation_feedback WHERE remediation_id = ? ORDER BY timestamp")
	return querySlice(ctx, s.db, query, func(r rowScanner) (*models.RemediationFeedback, error) {
		var fb models.RemediationFeedback
		err := r.Scan(&fb.FeedbackID, &fb.RemediationID, &fb.IncidentID, &fb.OutcomeCode, &fb.OutcomeCategory, &fb.TimeToResolve, &fb.Timestamp, &fb.Notes)
		return &fb, err
	}, remediationID)
}

func (s sqlFeedbackStore) GetSuccessRate(ctx context.Context, action string, signatureID string) (float64, error) {
	var rate float64
	query := s.dialect.rebind(`
		SELECT COALESCE(AVG(CASE WHEN outcome_code BETWEEN 200 AND 299 THEN 1.0 ELSE 0.0 END), 0)
		FROM remediation_feedback f
		JOIN remediations r ON f.remediation_id = r.remediation_id
		WHERE r.action = ? AND r.signature_id = ?`)
	err := s.db.QueryRowContext(ctx, query, action, signatureID).Scan(&rate)
	return rate, err
}

// GetAverageTimeToResolve returns the average time to resolve for feedback
// attached to remediations with the given action and signature.
func (s sqlFeedbackStore) GetAverageTimeToResolve(ctx context.Context, action string, signatureID string) (int64, error) {
	var avgTime int64
	query := s.dialect.rebind(`
		SELECT COALESCE(CAST(AVG(f.time_to_resolve_seconds) AS BIGINT), 0)
		FROM remediation_feedback f
		JOIN remediations r ON f.remediation_id = r.remediation_id
		WHERE r.action = ? AND r.signature_id = ?`)
	err := s.db.QueryRowContext(ctx, query, action, signatureID).Scan(&avgTime)
	return avgTime, err
}
