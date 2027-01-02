package storage

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	_ "github.com/marcboeker/go-duckdb"
	"github.com/rs/zerolog/log"
)

type DuckDBStorage struct {
	db *sql.DB
}

func NewDuckDBStorage(path string) (*DuckDBStorage, error) {
	db, err := sql.Open("duckdb", path)
	if err != nil {
		return nil, fmt.Errorf("failed to open duckdb: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping duckdb: %w", err)
	}

	return &DuckDBStorage{db: db}, nil
}

// NewDuckDBStorageFromDB creates a storage using an existing DB connection (for unified mode).
func NewDuckDBStorageFromDB(db *sql.DB) *DuckDBStorage {
	return &DuckDBStorage{db: db}
}

func (s *DuckDBStorage) Init(ctx context.Context) error {
	schema := `
	CREATE TABLE IF NOT EXISTS events (
		id TEXT PRIMARY KEY,
		event_id TEXT,
		timestamp TIMESTAMP NOT NULL,
		service TEXT NOT NULL,
		environment TEXT,
		release TEXT,
		schema_version TEXT,
		event_version TEXT,
		event TEXT,
		kind TEXT NOT NULL,
		level TEXT,
		outcome TEXT,
		duration_ms DOUBLE,
		trace_id TEXT,
		span_id TEXT,
		trace_flags TEXT,
		request_id TEXT,
		http JSON,
		user JSON,
		tenant JSON,
		attrs JSON,
		error JSON,
		checkpoints JSON,
		processes JSON,
		groups JSON,
		timers JSON,
		links JSON,
		sdk_name TEXT,
		sdk_version TEXT,
		sdk_language TEXT,
		raw JSON,
		provenance TEXT NOT NULL,
		incident_id TEXT,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events(timestamp);
	CREATE INDEX IF NOT EXISTS idx_events_service ON events(service);
	CREATE INDEX IF NOT EXISTS idx_events_event ON events(event);
	CREATE INDEX IF NOT EXISTS idx_events_trace_id ON events(trace_id);
	CREATE INDEX IF NOT EXISTS idx_events_incident_id ON events(incident_id);
	CREATE INDEX IF NOT EXISTS idx_events_outcome ON events(outcome);
	CREATE INDEX IF NOT EXISTS idx_events_level ON events(level);
	CREATE INDEX IF NOT EXISTS idx_events_environment ON events(environment);
	CREATE INDEX IF NOT EXISTS idx_events_duration_ms ON events(duration_ms);

	CREATE TABLE IF NOT EXISTS topology_aliases (
		id TEXT PRIMARY KEY,
		alias TEXT NOT NULL,
		canonical TEXT NOT NULL,
		valid_from TIMESTAMP NOT NULL,
		valid_to TIMESTAMP,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_topology_aliases_alias ON topology_aliases(alias);
	CREATE INDEX IF NOT EXISTS idx_topology_aliases_canonical ON topology_aliases(canonical);

	CREATE TABLE IF NOT EXISTS graph_nodes (
		id TEXT PRIMARY KEY,
		type TEXT NOT NULL,
		label TEXT NOT NULL,
		attributes JSON,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_graph_nodes_type ON graph_nodes(type);

	CREATE TABLE IF NOT EXISTS graph_edges (
		id TEXT PRIMARY KEY,
		from_node_id TEXT NOT NULL,
		to_node_id TEXT NOT NULL,
		type TEXT NOT NULL,
		weight DOUBLE DEFAULT 1.0,
		attributes JSON,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY (from_node_id) REFERENCES graph_nodes(id),
		FOREIGN KEY (to_node_id) REFERENCES graph_nodes(id)
	);
	CREATE INDEX IF NOT EXISTS idx_graph_edges_from ON graph_edges(from_node_id);
	CREATE INDEX IF NOT EXISTS idx_graph_edges_to ON graph_edges(to_node_id);
	CREATE INDEX IF NOT EXISTS idx_graph_edges_type ON graph_edges(type);

	CREATE TABLE IF NOT EXISTS incidents (
		id TEXT PRIMARY KEY,
		timestamp TIMESTAMP NOT NULL,
		signature_id TEXT,
		status TEXT NOT NULL,
		severity TEXT NOT NULL,
		primary_service TEXT NOT NULL,
		affected_services JSON,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		resolved_at TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_incidents_timestamp_id ON incidents(timestamp DESC, id DESC);
	CREATE INDEX IF NOT EXISTS idx_incidents_status_timestamp ON incidents(LOWER(status), timestamp DESC, id DESC);
	CREATE INDEX IF NOT EXISTS idx_incidents_severity_timestamp ON incidents(LOWER(severity), timestamp DESC, id DESC);
	CREATE INDEX IF NOT EXISTS idx_incidents_status_severity_timestamp ON incidents(LOWER(status), LOWER(severity), timestamp DESC, id DESC);

	CREATE TABLE IF NOT EXISTS incident_signatures (
		signature_id TEXT PRIMARY KEY,
		shape TEXT NOT NULL,
		service_roles JSON,
		symptoms JSON,
		temporal_pattern JSON,
		remediation JSON,
		feature_vector JSON,
		feature_weights JSON,
		occurrence_count INTEGER DEFAULT 0,
		avg_resolution_time_seconds BIGINT DEFAULT 0,
		version INTEGER DEFAULT 1,
		parent_signature_id TEXT,
		decay_factor DOUBLE DEFAULT 1.0,
		last_matched_at TIMESTAMP,
		behavioral_hash TEXT,
		embedding FLOAT[768],
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS remediations (
		remediation_id TEXT PRIMARY KEY,
		incident_id TEXT NOT NULL,
		signature_id TEXT,
		action TEXT NOT NULL,
		timestamp TIMESTAMP NOT NULL,
		operator TEXT,
		attributes JSON,
		FOREIGN KEY (incident_id) REFERENCES incidents(id)
	);

	CREATE TABLE IF NOT EXISTS remediation_feedback (
		feedback_id TEXT PRIMARY KEY,
		remediation_id TEXT,
		incident_id TEXT NOT NULL,
		outcome_code INTEGER NOT NULL,
		outcome_category TEXT NOT NULL,
		time_to_resolve_seconds BIGINT,
		timestamp TIMESTAMP NOT NULL,
		notes TEXT
	);

	CREATE TABLE IF NOT EXISTS alert_monitors (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		description TEXT,
		query TEXT NOT NULL,
		operator TEXT NOT NULL,
		threshold DOUBLE NOT NULL,
		recovery_threshold DOUBLE,
		window_expr TEXT NOT NULL,
		interval_seconds INTEGER NOT NULL,
		severity TEXT NOT NULL,
		enabled BOOLEAN NOT NULL,
		icon TEXT,
		channel_ids JSON,
		state TEXT NOT NULL,
		last_value DOUBLE,
		last_evaluated_at TIMESTAMP,
		last_transition_at TIMESTAMP,
		last_error TEXT,
		incident_id TEXT,
		silenced_until TIMESTAMP,
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);

	CREATE TABLE IF NOT EXISTS alert_channels (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		type TEXT NOT NULL,
		enabled BOOLEAN NOT NULL,
		config JSON,
		secrets JSON,
		created_at TIMESTAMP NOT NULL,
		updated_at TIMESTAMP NOT NULL
	);

	CREATE TABLE IF NOT EXISTS alert_silences (
		id TEXT PRIMARY KEY,
		monitor_id TEXT NOT NULL,
		reason TEXT,
		created_by TEXT,
		starts_at TIMESTAMP NOT NULL,
		ends_at TIMESTAMP NOT NULL,
		created_at TIMESTAMP NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_alert_silences_monitor ON alert_silences(monitor_id, ends_at);

	CREATE TABLE IF NOT EXISTS alert_evaluations (
		id TEXT PRIMARY KEY,
		monitor_id TEXT NOT NULL,
		monitor_name TEXT NOT NULL,
		severity TEXT NOT NULL,
		state TEXT NOT NULL,
		previous_state TEXT NOT NULL,
		transitioned BOOLEAN NOT NULL,
		value DOUBLE,
		threshold DOUBLE NOT NULL,
		duration_ms BIGINT NOT NULL,
		error TEXT,
		incident_id TEXT,
		silenced BOOLEAN NOT NULL,
		evaluated_at TIMESTAMP NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_alert_evaluations_monitor ON alert_evaluations(monitor_id, evaluated_at);

	CREATE TABLE IF NOT EXISTS alert_deliveries (
		id TEXT PRIMARY KEY,
		monitor_id TEXT NOT NULL,
		evaluation_id TEXT,
		channel_id TEXT NOT NULL,
		channel_name TEXT NOT NULL,
		channel_type TEXT NOT NULL,
		event_type TEXT NOT NULL,
		status TEXT NOT NULL,
		attempts INTEGER NOT NULL,
		http_status INTEGER,
		error TEXT,
		delivered_at TIMESTAMP NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_alert_deliveries_monitor ON alert_deliveries(monitor_id, delivered_at);
	`

	_, err := s.db.ExecContext(ctx, schema)
	return err
}

func (s *DuckDBStorage) Close() error {
	return s.db.Close()
}

func (s *DuckDBStorage) Events() EventStore {
	return &DuckDBEventStore{db: s.db}
}

func (s *DuckDBStorage) Topology() TopologyStore {
	return &DuckDBTopologyStore{db: s.db}
}

func (s *DuckDBStorage) Graph() GraphStore {
	return &DuckDBGraphStore{db: s.db}
}

func (s *DuckDBStorage) Incidents() IncidentStore {
	return &DuckDBIncidentStore{db: s.db}
}

func (s *DuckDBStorage) Signatures() SignatureStore {
	return &DuckDBSignatureStore{db: s.db}
}

func (s *DuckDBStorage) Remediations() RemediationStore {
	return &DuckDBRemediationStore{db: s.db}
}

func (s *DuckDBStorage) Feedback() FeedbackStore {
	return &DuckDBFeedbackStore{db: s.db}
}

func (s *DuckDBStorage) Alerts() AlertStore {
	return &DuckDBAlertStore{db: s.db}
}

type DuckDBEventStore struct {
	db *sql.DB
}

func (s *DuckDBEventStore) sql() sqlEventStore {
	return sqlEventStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBEventStore) Save(ctx context.Context, event *models.Event, lifecycle *LifecycleData) error {
	return s.sql().Save(ctx, event, lifecycle)
}
func (s *DuckDBEventStore) SaveBatch(ctx context.Context, events []*models.Event, lifecycles []*LifecycleData) error {
	return s.sql().SaveBatch(ctx, events, lifecycles)
}
func (s *DuckDBEventStore) Get(ctx context.Context, id string) (*models.Event, error) {
	return s.sql().Get(ctx, id)
}
func (s *DuckDBEventStore) List(ctx context.Context, limit, offset int) ([]*models.Event, error) {
	return s.sql().List(ctx, limit, offset)
}
func (s *DuckDBEventStore) FindByTraceID(ctx context.Context, traceID string) ([]*models.Event, error) {
	return s.sql().FindByTraceID(ctx, traceID)
}
func (s *DuckDBEventStore) FindByIncidentID(ctx context.Context, incidentID string) ([]*models.Event, error) {
	return s.sql().FindByIncidentID(ctx, incidentID)
}

func (s *DuckDBEventStore) FindTraceAnchorIDs(ctx context.Context, traceIDs []string) (map[string]string, error) {
	return s.findGroupAnchorIDs(ctx, "trace_id", traceIDs)
}

func (s *DuckDBEventStore) FindIncidentAnchorIDs(ctx context.Context, incidentIDs []string) (map[string]string, error) {
	return s.findGroupAnchorIDs(ctx, "incident_id", incidentIDs)
}

func (s *DuckDBEventStore) findGroupAnchorIDs(ctx context.Context, groupCol string, groupIDs []string) (map[string]string, error) {
	unique := deduplicateNonEmptyStrings(groupIDs)
	anchors := make(map[string]string, len(unique))
	if len(unique) == 0 {
		return anchors, nil
	}

	for start := 0; start < len(unique); start += anchorLookupChunkSize {
		end := start + anchorLookupChunkSize
		if end > len(unique) {
			end = len(unique)
		}
		chunk := unique[start:end]

		placeholders := make([]string, len(chunk))
		args := make([]interface{}, len(chunk))
		for i, id := range chunk {
			placeholders[i] = "?"
			args[i] = id
		}

		query := fmt.Sprintf(
			"SELECT %s, id FROM (SELECT %s, id, ROW_NUMBER() OVER (PARTITION BY %s ORDER BY timestamp ASC, id ASC) AS rn FROM events WHERE %s IN (%s)) sub WHERE rn = 1",
			groupCol, groupCol, groupCol, groupCol, strings.Join(placeholders, ", "),
		)
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}

		for rows.Next() {
			var groupKey, eventID string
			if err := rows.Scan(&groupKey, &eventID); err != nil {
				_ = rows.Close()
				return nil, err
			}
			anchors[groupKey] = eventID
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	return anchors, nil
}

func (s *DuckDBEventStore) FindByService(ctx context.Context, service string, from, to string) ([]*models.Event, error) {
	return s.sql().FindByService(ctx, service, from, to)
}
func (s *DuckDBEventStore) FindByEventName(ctx context.Context, eventName string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByEventName(ctx, eventName, limit, offset)
}
func (s *DuckDBEventStore) FindByOutcome(ctx context.Context, outcome string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByOutcome(ctx, outcome, limit, offset)
}
func (s *DuckDBEventStore) FindByLevel(ctx context.Context, level string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByLevel(ctx, level, limit, offset)
}
func (s *DuckDBEventStore) FindByDurationRange(ctx context.Context, minMs, maxMs float64, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByDurationRange(ctx, minMs, maxMs, limit, offset)
}
func (s *DuckDBEventStore) FindByEnvironment(ctx context.Context, env string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByEnvironment(ctx, env, limit, offset)
}
func (s *DuckDBEventStore) FindByRelease(ctx context.Context, release string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByRelease(ctx, release, limit, offset)
}
func (s *DuckDBEventStore) CountByOutcome(ctx context.Context, service string, from, to time.Time) (map[string]int64, error) {
	return s.sql().CountByOutcome(ctx, service, from, to)
}
func (s *DuckDBEventStore) CountByEventName(ctx context.Context, service string, from, to time.Time) (map[string]int64, error) {
	return s.sql().CountByEventName(ctx, service, from, to)
}
func (s *DuckDBEventStore) AverageDuration(ctx context.Context, eventName string, from, to time.Time) (float64, error) {
	return s.sql().AverageDuration(ctx, eventName, from, to)
}

func (s *DuckDBEventStore) PercentileDuration(ctx context.Context, eventName string, percentile float64, from, to time.Time) (float64, error) {
	var val sql.NullFloat64
	// Use DuckDB's approx_quantile function
	err := s.db.QueryRowContext(ctx, "SELECT approx_quantile(duration_ms, ?) FROM events WHERE event = ? AND timestamp >= ? AND timestamp <= ? AND duration_ms IS NOT NULL", percentile, eventName, from, to).Scan(&val)
	if err != nil || !val.Valid {
		return 0, err
	}
	return val.Float64, nil
}

func (s *DuckDBEventStore) DistinctServices(ctx context.Context) ([]string, error) {
	return s.sql().DistinctServices(ctx)
}
func (s *DuckDBEventStore) DistinctEventNames(ctx context.Context) ([]string, error) {
	return s.sql().DistinctEventNames(ctx)
}

func (s *DuckDBEventStore) ListLifecycleSummaries(ctx context.Context, filter *LifecycleFilter) ([]*models.LifecycleSummary, int, error) {
	where := "WHERE 1=1"
	var args []interface{}
	if filter != nil {
		if filter.Service != "" {
			where += " AND service = ?"
			args = append(args, filter.Service)
		}
		if filter.EventName != "" {
			where += " AND event = ?"
			args = append(args, filter.EventName)
		}
		if filter.Outcome != "" {
			where += " AND outcome = ?"
			args = append(args, filter.Outcome)
		}
		if filter.Level != "" {
			where += " AND level = ?"
			args = append(args, filter.Level)
		}
		if filter.TraceID != "" {
			where += " AND trace_id = ?"
			args = append(args, filter.TraceID)
		}
		if !filter.From.IsZero() {
			where += " AND timestamp >= ?"
			args = append(args, filter.From)
		}
		if !filter.To.IsZero() {
			where += " AND timestamp <= ?"
			args = append(args, filter.To)
		}
		if filter.MinDuration > 0 {
			where += " AND duration_ms >= ?"
			args = append(args, filter.MinDuration)
		}
		if filter.MaxDuration > 0 {
			where += " AND duration_ms <= ?"
			args = append(args, filter.MaxDuration)
		}
	}

	// Count total
	var total int
	countQuery := "SELECT COUNT(*) FROM events " + where
	if err := s.db.QueryRowContext(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	// Fetch summaries
	limit := 50
	offset := 0
	if filter != nil {
		if filter.Limit > 0 {
			limit = filter.Limit
		}
		if filter.Offset > 0 {
			offset = filter.Offset
		}
	}

	// json_array_length returns a scalar, so it must be selected directly.
	// json_extract_string(col, '$') normalizes values that DuckDB stored as a
	// JSON string (rather than a JSON array) back into array text before the
	// cast, so the count is correct for both storage representations.
	childCount := func(col string) string {
		return " COALESCE(json_array_length(try_cast(json_extract_string(" + col + ", '$') AS JSON)), 0)"
	}
	query := "SELECT id, event, service, outcome, duration_ms," +
		childCount("checkpoints") + " as cp_count," +
		childCount("processes") + " as pr_count," +
		childCount("groups") + " as gr_count," +
		childCount("timers") + " as ti_count," +
		childCount("links") + " as li_count," +
		" trace_id" +
		" FROM events " + where + " ORDER BY timestamp DESC LIMIT ? OFFSET ?"
	args = append(args, limit, offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var summaries []*models.LifecycleSummary
	for rows.Next() {
		var s models.LifecycleSummary
		if err := rows.Scan(&s.EventID, &s.Event, &s.Service, &s.Outcome, &s.DurationMs,
			&s.CheckpointCount, &s.ProcessCount, &s.GroupCount, &s.TimerCount, &s.LinkCount,
			&s.TraceID); err != nil {
			return nil, 0, err
		}
		summaries = append(summaries, &s)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return summaries, total, nil
}

type DuckDBTopologyStore struct {
	db *sql.DB
}

func (s *DuckDBTopologyStore) sql() sqlTopologyStore {
	return sqlTopologyStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBTopologyStore) SaveAlias(ctx context.Context, alias *models.ServiceAlias) error {
	return s.sql().SaveAlias(ctx, alias)
}
func (s *DuckDBTopologyStore) GetAlias(ctx context.Context, alias string, timestamp string) (*models.ServiceAlias, error) {
	return s.sql().GetAlias(ctx, alias, timestamp)
}

func (s *DuckDBTopologyStore) GetAliasesBatch(ctx context.Context, aliases []string) (map[string][]*models.ServiceAlias, error) {
	unique := deduplicateNonEmptyStrings(aliases)
	result := make(map[string][]*models.ServiceAlias, len(unique))
	if len(unique) == 0 {
		return result, nil
	}

	for start := 0; start < len(unique); start += anchorLookupChunkSize {
		end := start + anchorLookupChunkSize
		if end > len(unique) {
			end = len(unique)
		}
		chunk := unique[start:end]

		placeholders := make([]string, len(chunk))
		args := make([]interface{}, len(chunk))
		for i, alias := range chunk {
			placeholders[i] = "?"
			args[i] = alias
		}

		query := fmt.Sprintf(
			"SELECT id, alias, canonical, valid_from, valid_to, created_at FROM topology_aliases WHERE alias IN (%s) ORDER BY alias, valid_from DESC",
			strings.Join(placeholders, ", "),
		)
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}

		for rows.Next() {
			var a models.ServiceAlias
			if err := rows.Scan(&a.ID, &a.Alias, &a.Canonical, &a.ValidFrom, &a.ValidTo, &a.CreatedAt); err != nil {
				_ = rows.Close()
				return nil, err
			}
			result[a.Alias] = append(result[a.Alias], &a)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	return result, nil
}

func (s *DuckDBTopologyStore) GetHistory(ctx context.Context, service string) ([]*models.ServiceAlias, error) {
	return s.sql().GetHistory(ctx, service)
}

type DuckDBGraphStore struct {
	db *sql.DB
}

func (s *DuckDBGraphStore) sql() sqlGraphStore {
	return sqlGraphStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBGraphStore) SaveNode(ctx context.Context, node *models.Node) error {
	attrsJSON, _ := json.Marshal(node.Attributes)
	now := time.Now()
	createdAt := node.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	res, err := s.db.ExecContext(ctx,
		"INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
		node.ID, node.Type, node.Label, attrsJSON, createdAt, now)
	if err != nil {
		return err
	}
	if affected, err := res.RowsAffected(); err == nil && affected > 0 {
		return nil
	}

	return s.updateExistingNode(ctx, node.ID, node.Type, node.Label, attrsJSON, now)
}

// updateExistingNode updates an existing graph_nodes row. DuckDB implements
// UPDATE on indexed columns (idx_graph_nodes_type) as delete+insert, and its
// FK ART index retains deleted child keys until commit. Updating non-indexed
// columns works in place; when type itself changes on a node already referenced
// by graph_edges, we save the referencing edges, commit their temporary
// removal, update the node, and restore the edges (restoring on any error).
func (s *DuckDBGraphStore) updateExistingNode(ctx context.Context, nodeID string, nodeType models.NodeType, label string, attrsJSON []byte, updatedAt time.Time) error {
	var existingType, existingLabel string
	var existingAttrs sql.NullString
	var existingCreatedAt time.Time
	if err := s.db.QueryRowContext(ctx,
		"SELECT type, label, CAST(attributes AS VARCHAR), created_at FROM graph_nodes WHERE id = ?",
		nodeID).Scan(&existingType, &existingLabel, &existingAttrs, &existingCreatedAt); err != nil {
		return err
	}
	if existingType == string(nodeType) && existingLabel == label && existingAttrs.String == string(attrsJSON) {
		return nil
	}

	if existingType == string(nodeType) {
		_, err := s.db.ExecContext(ctx,
			"UPDATE graph_nodes SET label = ?, attributes = ?, updated_at = ? WHERE id = ?",
			label, attrsJSON, updatedAt, nodeID)
		return err
	}

	type rawEdge struct {
		id         string
		fromNodeID string
		toNodeID   string
		edgeType   string
		weight     float64
		attributes sql.NullString
		createdAt  time.Time
	}

	rows, err := s.db.QueryContext(ctx,
		"SELECT id, from_node_id, to_node_id, type, weight, CAST(attributes AS VARCHAR), created_at FROM graph_edges WHERE from_node_id = ? OR to_node_id = ?",
		nodeID, nodeID)
	if err != nil {
		return err
	}
	var edges []rawEdge
	for rows.Next() {
		var e rawEdge
		if err := rows.Scan(&e.id, &e.fromNodeID, &e.toNodeID, &e.edgeType, &e.weight, &e.attributes, &e.createdAt); err != nil {
			_ = rows.Close()
			return err
		}
		edges = append(edges, e)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	if len(edges) > 0 {
		if _, err := s.db.ExecContext(ctx, "DELETE FROM graph_edges WHERE from_node_id = ? OR to_node_id = ?", nodeID, nodeID); err != nil {
			return err
		}
	}

	restoreEdges := func() error {
		for _, e := range edges {
			var attrs any
			if e.attributes.Valid {
				attrs = e.attributes.String
			}
			if _, err := s.db.ExecContext(ctx,
				"INSERT INTO graph_edges (id, from_node_id, to_node_id, type, weight, attributes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
				e.id, e.fromNodeID, e.toNodeID, e.edgeType, e.weight, attrs, e.createdAt); err != nil {
				return err
			}
		}
		return nil
	}

	if _, err := s.db.ExecContext(ctx, "DELETE FROM graph_nodes WHERE id = ?", nodeID); err != nil {
		_ = restoreEdges()
		return err
	}
	if _, err := s.db.ExecContext(ctx,
		"INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
		nodeID, nodeType, label, attrsJSON, existingCreatedAt, updatedAt); err != nil {
		// Restore previous node row and edges on insert failure.
		var oldAttrs any
		if existingAttrs.Valid {
			oldAttrs = existingAttrs.String
		}
		_, _ = s.db.ExecContext(ctx,
			"INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
			nodeID, existingType, existingLabel, oldAttrs, existingCreatedAt, updatedAt)
		_ = restoreEdges()
		return err
	}

	return restoreEdges()
}

func (s *DuckDBGraphStore) EnsureNode(ctx context.Context, node *models.Node) error {
	return s.sql().EnsureNode(ctx, node)
}

func (s *DuckDBGraphStore) NodesExist(ctx context.Context, ids []string) (map[string]bool, error) {
	existing := make(map[string]bool)
	uniqueIDs := uniqueNonEmptyIDs(ids)
	if len(uniqueIDs) == 0 {
		return existing, nil
	}

	const chunkSize = 500
	for start := 0; start < len(uniqueIDs); start += chunkSize {
		end := start + chunkSize
		if end > len(uniqueIDs) {
			end = len(uniqueIDs)
		}
		chunk := uniqueIDs[start:end]
		placeholders := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			placeholders[i] = "?"
			args[i] = id
		}

		query := "SELECT id FROM graph_nodes WHERE id IN (" + strings.Join(placeholders, ", ") + ")"
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return nil, err
			}
			existing[id] = true
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	return existing, nil
}
func (s *DuckDBGraphStore) GetNode(ctx context.Context, id string) (*models.Node, error) {
	return s.sql().GetNode(ctx, id)
}

func (s *DuckDBGraphStore) GetNodes(ctx context.Context, ids []string) (map[string]*models.Node, error) {
	uniqueIDs := uniqueNonEmptyIDs(ids)
	result := make(map[string]*models.Node, len(uniqueIDs))
	if len(uniqueIDs) == 0 {
		return result, nil
	}

	for start := 0; start < len(uniqueIDs); start += graphReadBatchChunkSize {
		chunk := uniqueIDs[start:min(start+graphReadBatchChunkSize, len(uniqueIDs))]
		placeholders := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			placeholders[i] = "?"
			args[i] = id
		}

		query := "SELECT id, type, label, attributes, created_at, updated_at FROM graph_nodes WHERE id IN (" + strings.Join(placeholders, ", ") + ")"
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			node, err := scanNodeRow(rows)
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			result[node.ID] = node
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	return result, nil
}

func (s *DuckDBGraphStore) ListNodes(ctx context.Context, nodeType string, limit int) ([]*models.Node, error) {
	return s.sql().ListNodes(ctx, nodeType, limit)
}
func (s *DuckDBGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	return s.sql().SaveEdge(ctx, edge)
}
func (s *DuckDBGraphStore) SaveBatch(ctx context.Context, nodes []*models.Node, edges []*models.Edge) error {
	dedupNodes := deduplicateNodesByID(nodes)
	dedupEdges := deduplicateEdgesByID(edges)
	if len(dedupNodes) == 0 && len(dedupEdges) == 0 {
		return nil
	}

	if err := s.upgradeChangedNodeTypes(ctx, dedupNodes, time.Now()); err != nil {
		return err
	}

	return s.sql().SaveBatch(ctx, dedupNodes, dedupEdges)
}

func (s *DuckDBGraphStore) upgradeChangedNodeTypes(ctx context.Context, nodes []*models.Node, now time.Time) error {
	if len(nodes) == 0 {
		return nil
	}

	existingTypes := make(map[string]string)
	for start := 0; start < len(nodes); start += duckDBGraphBatchChunkSize {
		end := start + duckDBGraphBatchChunkSize
		if end > len(nodes) {
			end = len(nodes)
		}
		chunk := nodes[start:end]
		placeholders := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, node := range chunk {
			placeholders[i] = "?"
			args[i] = node.ID
		}
		query := "SELECT id, type FROM graph_nodes WHERE id IN (" + strings.Join(placeholders, ", ") + ")"
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id, nodeType string
			if err := rows.Scan(&id, &nodeType); err != nil {
				_ = rows.Close()
				return err
			}
			existingTypes[id] = nodeType
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
	}

	for _, node := range nodes {
		existingType, ok := existingTypes[node.ID]
		if !ok || existingType == string(node.Type) {
			continue
		}
		attrsJSON, _ := json.Marshal(node.Attributes)
		if err := s.updateExistingNode(ctx, node.ID, node.Type, node.Label, attrsJSON, now); err != nil {
			return err
		}
	}
	return nil
}
func (s *DuckDBGraphStore) GetEdges(ctx context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	return s.sql().GetEdges(ctx, nodeID, edgeType)
}

func (s *DuckDBGraphStore) GetEdgesBatch(ctx context.Context, nodeIDs []string, edgeType string) (map[string][]*models.Edge, error) {
	uniqueIDs := uniqueNonEmptyIDs(nodeIDs)
	result := make(map[string][]*models.Edge, len(uniqueIDs))
	if len(uniqueIDs) == 0 {
		return result, nil
	}

	for start := 0; start < len(uniqueIDs); start += graphReadBatchChunkSize {
		chunk := uniqueIDs[start:min(start+graphReadBatchChunkSize, len(uniqueIDs))]
		chunkSet := make(map[string]struct{}, len(chunk))
		placeholders := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*2+1)
		for i, id := range chunk {
			chunkSet[id] = struct{}{}
			placeholders[i] = "?"
			args = append(args, id)
		}
		for _, id := range chunk {
			args = append(args, id)
		}

		inList := strings.Join(placeholders, ", ")
		query := "SELECT id, from_node_id, to_node_id, type, weight, attributes, created_at FROM graph_edges WHERE (from_node_id IN (" + inList + ") OR to_node_id IN (" + inList + "))"
		if edgeType != "" {
			query += " AND type = ?"
			args = append(args, edgeType)
		}

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			edge, err := scanEdgeRow(rows)
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			appendBatchEdge(result, chunkSet, edge)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}

	return result, nil
}

func (s *DuckDBGraphStore) Traverse(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	if opts.MaxDepth == 0 {
		opts.MaxDepth = 3
	}

	// Build edge type filter
	edgeTypeFilter := ""
	if len(opts.EdgeTypes) > 0 {
		quoted := make([]string, len(opts.EdgeTypes))
		for i, t := range opts.EdgeTypes {
			quoted[i] = "'" + strings.ReplaceAll(string(t), "'", "''") + "'"
		}
		edgeTypeFilter = "AND e.type IN (" + strings.Join(quoted, ",") + ")"
	}

	// Recursive CTE for graph traversal
	query := fmt.Sprintf(`
		WITH RECURSIVE traverse AS (
			SELECT
				n.id AS node_id, n.type AS node_type, n.label, n.attributes AS node_attrs,
				n.created_at AS node_created, n.updated_at AS node_updated,
				e.id AS edge_id, e.from_node_id, e.to_node_id, e.type AS edge_type,
				e.weight, e.attributes AS edge_attrs, e.created_at AS edge_created,
				0 AS depth
			FROM graph_nodes n
			LEFT JOIN graph_edges e ON e.from_node_id = n.id %s
			WHERE n.id = ?

			UNION ALL

			SELECT
				n.id, n.type, n.label, n.attributes,
				n.created_at, n.updated_at,
				e.id, e.from_node_id, e.to_node_id, e.type,
				e.weight, e.attributes, e.created_at,
				t.depth + 1
			FROM traverse t
			JOIN graph_nodes n ON n.id = t.to_node_id
			LEFT JOIN graph_edges e ON e.from_node_id = n.id %s
			WHERE t.to_node_id IS NOT NULL
			  AND t.depth < ?
			  AND t.to_node_id != ?
		)
		SELECT DISTINCT
			node_id, node_type, label, node_attrs, node_created, node_updated,
			edge_id, from_node_id, to_node_id, edge_type, weight, edge_attrs, edge_created
		FROM traverse
		WHERE edge_id IS NOT NULL
		ORDER BY depth
	`, edgeTypeFilter, edgeTypeFilter)

	rows, err := s.db.QueryContext(ctx, query, startNodeID, opts.MaxDepth, startNodeID)
	if err != nil {
		return nil, fmt.Errorf("graph traverse: %w", err)
	}
	defer rows.Close()

	seenNodes := make(map[string]bool)
	var resultNodes []*models.Node
	var resultEdges []*models.Edge

	for rows.Next() {
		var nodeID, nodeType, label string
		var nodeAttrsJSON []byte
		var nodeCreated, nodeUpdated time.Time
		var edgeID, fromNodeID, toNodeID, edgeType string
		var weight float64
		var edgeAttrsJSON []byte
		var createdAt time.Time

		if err := rows.Scan(&nodeID, &nodeType, &label, &nodeAttrsJSON, &nodeCreated, &nodeUpdated,
			&edgeID, &fromNodeID, &toNodeID, &edgeType, &weight, &edgeAttrsJSON, &createdAt); err != nil {
			continue
		}

		// Add node if not seen
		if !seenNodes[nodeID] {
			seenNodes[nodeID] = true
			nodeAttrs := make(map[string]interface{})
			if err := json.Unmarshal(nodeAttrsJSON, &nodeAttrs); err != nil {
				log.Warn().Err(err).Msg("failed to unmarshal node attrs JSON")
			}
			resultNodes = append(resultNodes, &models.Node{
				ID:         nodeID,
				Type:       models.NodeType(nodeType),
				Label:      label,
				Attributes: nodeAttrs,
				CreatedAt:  nodeCreated,
				UpdatedAt:  nodeUpdated,
			})
		}

		// Add edge
		edgeAttrs := make(map[string]interface{})
		if err := json.Unmarshal(edgeAttrsJSON, &edgeAttrs); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal edge attrs JSON")
		}
		resultEdges = append(resultEdges, &models.Edge{
			ID:         edgeID,
			FromNodeID: fromNodeID,
			ToNodeID:   toNodeID,
			Type:       models.EdgeType(edgeType),
			Weight:     weight,
			Attributes: edgeAttrs,
			CreatedAt:  createdAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &models.GraphView{Nodes: resultNodes, Edges: resultEdges}, nil
}

type DuckDBIncidentStore struct {
	db *sql.DB
}

func (s *DuckDBIncidentStore) sql() sqlIncidentStore {
	return sqlIncidentStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBIncidentStore) Save(ctx context.Context, incident *models.Incident) error {
	servicesJSON, _ := json.Marshal(incident.AffectedServices)
	res, err := s.db.ExecContext(ctx,
		"INSERT INTO incidents (id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
		incident.ID, incident.Timestamp, incident.SignatureID, incident.Status, incident.Severity, incident.PrimaryService, servicesJSON, time.Now(), incident.ResolvedAt)
	if err != nil {
		return err
	}
	if affected, err := res.RowsAffected(); err == nil && affected > 0 {
		return nil
	}
	return s.updateExistingIncident(ctx, incident)
}

// updateExistingIncident updates status and resolved_at for an existing incident
// row in DuckDB. Because status is referenced by secondary ART indexes, DuckDB
// rejects ON CONFLICT DO UPDATE and implements UPDATE on status as an in-statement
// delete+insert that collides with the PK ART index. Updating resolved_at alone
// works in place; when status changes, we temporarily remove any referencing
// remediations rows, replace the incident row across auto-committed statements,
// and restore the remediations rows (restoring on any error).
func (s *DuckDBIncidentStore) updateExistingIncident(ctx context.Context, incident *models.Incident) error {
	var (
		existingTimestamp      time.Time
		existingSignatureID    sql.NullString
		existingStatus         string
		existingSeverity       string
		existingPrimaryService string
		existingServices       sql.NullString
		existingCreatedAt      time.Time
		existingResolvedAt     sql.NullTime
	)
	if err := s.db.QueryRowContext(ctx,
		"SELECT timestamp, signature_id, status, severity, primary_service, CAST(affected_services AS VARCHAR), created_at, resolved_at FROM incidents WHERE id = ?",
		incident.ID,
	).Scan(
		&existingTimestamp,
		&existingSignatureID,
		&existingStatus,
		&existingSeverity,
		&existingPrimaryService,
		&existingServices,
		&existingCreatedAt,
		&existingResolvedAt,
	); err != nil {
		return err
	}

	if existingStatus == incident.Status {
		_, err := s.db.ExecContext(ctx,
			"UPDATE incidents SET resolved_at = ? WHERE id = ?",
			incident.ResolvedAt, incident.ID)
		return err
	}

	type rawRemediation struct {
		id          string
		incidentID  string
		signatureID sql.NullString
		action      string
		timestamp   time.Time
		operator    sql.NullString
		attributes  sql.NullString
	}

	rows, err := s.db.QueryContext(ctx,
		"SELECT remediation_id, incident_id, signature_id, action, timestamp, operator, CAST(attributes AS VARCHAR) FROM remediations WHERE incident_id = ?",
		incident.ID)
	if err != nil {
		return err
	}
	var remediations []rawRemediation
	for rows.Next() {
		var r rawRemediation
		if err := rows.Scan(&r.id, &r.incidentID, &r.signatureID, &r.action, &r.timestamp, &r.operator, &r.attributes); err != nil {
			_ = rows.Close()
			return err
		}
		remediations = append(remediations, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	if len(remediations) > 0 {
		if _, err := s.db.ExecContext(ctx, "DELETE FROM remediations WHERE incident_id = ?", incident.ID); err != nil {
			return err
		}
	}

	restoreRemediations := func() error {
		for _, r := range remediations {
			var sigID, op, attrs any
			if r.signatureID.Valid {
				sigID = r.signatureID.String
			}
			if r.operator.Valid {
				op = r.operator.String
			}
			if r.attributes.Valid {
				attrs = r.attributes.String
			}
			if _, err := s.db.ExecContext(ctx,
				"INSERT INTO remediations (remediation_id, incident_id, signature_id, action, timestamp, operator, attributes) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (remediation_id) DO NOTHING",
				r.id, r.incidentID, sigID, r.action, r.timestamp, op, attrs); err != nil {
				return err
			}
		}
		return nil
	}

	if _, err := s.db.ExecContext(ctx, "DELETE FROM incidents WHERE id = ?", incident.ID); err != nil {
		_ = restoreRemediations()
		return err
	}

	var sigVal, svcVal any
	if existingSignatureID.Valid {
		sigVal = existingSignatureID.String
	}
	if existingServices.Valid {
		svcVal = existingServices.String
	}
	if _, err := s.db.ExecContext(ctx,
		"INSERT INTO incidents (id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		incident.ID, existingTimestamp, sigVal, incident.Status, existingSeverity, existingPrimaryService, svcVal, existingCreatedAt, incident.ResolvedAt); err != nil {
		var oldResolved any
		if existingResolvedAt.Valid {
			oldResolved = existingResolvedAt.Time
		}
		_, _ = s.db.ExecContext(ctx,
			"INSERT INTO incidents (id, timestamp, signature_id, status, severity, primary_service, affected_services, created_at, resolved_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
			incident.ID, existingTimestamp, sigVal, existingStatus, existingSeverity, existingPrimaryService, svcVal, existingCreatedAt, oldResolved)
		_ = restoreRemediations()
		return err
	}

	return restoreRemediations()
}
func (s *DuckDBIncidentStore) Get(ctx context.Context, id string) (*models.Incident, error) {
	return s.sql().Get(ctx, id)
}
func (s *DuckDBIncidentStore) GetBySignature(ctx context.Context, signatureID string) (*models.Incident, error) {
	return s.sql().GetBySignature(ctx, signatureID)
}
func (s *DuckDBIncidentStore) List(ctx context.Context, limit, offset int) ([]*models.Incident, error) {
	return s.sql().List(ctx, limit, offset)
}
func (s *DuckDBIncidentStore) ListFiltered(ctx context.Context, filter IncidentFilter) ([]*models.Incident, int, error) {
	return s.sql().ListFiltered(ctx, filter)
}

type DuckDBSignatureStore struct {
	db *sql.DB
}

func (s *DuckDBSignatureStore) sql() sqlSignatureStore {
	return sqlSignatureStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBSignatureStore) Save(ctx context.Context, sig *models.IncidentSignature) error {
	return s.sql().Save(ctx, sig)
}
func (s *DuckDBSignatureStore) Get(ctx context.Context, id string) (*models.IncidentSignature, error) {
	return s.sql().Get(ctx, id)
}
func (s *DuckDBSignatureStore) List(ctx context.Context, limit int) ([]*models.IncidentSignature, error) {
	return s.sql().List(ctx, limit)
}
func (s *DuckDBSignatureStore) FindByBehavioralHash(ctx context.Context, hash string) ([]*models.IncidentSignature, error) {
	return s.sql().FindByBehavioralHash(ctx, hash)
}
func (s *DuckDBSignatureStore) UpdateDecay(ctx context.Context, signatureID string, factor float64) error {
	return s.sql().UpdateDecay(ctx, signatureID, factor)
}
func (s *DuckDBSignatureStore) ArchiveStale(ctx context.Context, threshold float64) (int, error) {
	return s.sql().ArchiveStale(ctx, threshold)
}
func (s *DuckDBSignatureStore) UpdateLastMatched(ctx context.Context, signatureID string) error {
	return s.sql().UpdateLastMatched(ctx, signatureID)
}

func (s *DuckDBSignatureStore) FindSimilar(ctx context.Context, sig *models.IncidentSignature, limit int) ([]*models.SimilarIncident, error) {
	// Try SQL-based cosine similarity on embeddings first
	if len(sig.FeatureVector) > 0 {
		results, err := s.findSimilarSQL(ctx, sig, limit)
		if err == nil && len(results) > 0 {
			return results, nil
		}
	}

	// Fallback: Go-level similarity computation
	rows, err := s.db.QueryContext(ctx, "SELECT signature_id, shape, service_roles, symptoms, temporal_pattern, remediation, feature_vector, occurrence_count, avg_resolution_time_seconds, decay_factor FROM incident_signatures WHERE signature_id != ? AND decay_factor >= 0.1 ORDER BY occurrence_count DESC LIMIT ?", sig.SignatureID, limit*3)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []*models.SimilarIncident
	for rows.Next() {
		var candidate models.IncidentSignature
		var rolesJSON, symptomsJSON, patternJSON, remediationJSON, vectorJSON []byte
		if err := rows.Scan(&candidate.SignatureID, &candidate.Shape, &rolesJSON, &symptomsJSON, &patternJSON, &remediationJSON, &vectorJSON, &candidate.OccurrenceCount, &candidate.AvgResolutionTime, &candidate.DecayFactor); err != nil {
			continue
		}
		if err := json.Unmarshal(rolesJSON, &candidate.ServiceRoles); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal candidate service roles")
		}
		if err := json.Unmarshal(symptomsJSON, &candidate.Symptoms); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal candidate symptoms")
		}
		if err := json.Unmarshal(patternJSON, &candidate.TemporalPattern); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal candidate temporal pattern")
		}
		if err := json.Unmarshal(remediationJSON, &candidate.Remediation); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal candidate remediation")
		}
		if err := json.Unmarshal(vectorJSON, &candidate.FeatureVector); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal candidate feature vector")
		}

		similarity := computeSimilarity(sig, &candidate)
		resolution := ""
		if len(candidate.Remediation) > 0 {
			resolution = candidate.Remediation[0]
		}
		results = append(results, &models.SimilarIncident{
			IncidentID:     candidate.SignatureID,
			Similarity:     similarity,
			Shape:          candidate.Shape,
			Resolution:     resolution,
			ResolutionTime: candidate.AvgResolutionTime,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	slices.SortFunc(results, func(a, b *models.SimilarIncident) int {
		return cmp.Compare(b.Similarity, a.Similarity)
	})

	if len(results) > limit {
		results = results[:limit]
	}
	return results, nil
}

// findSimilarSQL uses DuckDB array functions for SQL-based cosine similarity.
func (s *DuckDBSignatureStore) findSimilarSQL(ctx context.Context, sig *models.IncidentSignature, limit int) ([]*models.SimilarIncident, error) {
	// Build the query vector as a DuckDB array literal
	vectorJSON, _ := json.Marshal(sig.FeatureVector)

	query := `
		SELECT
			signature_id,
			shape,
			occurrence_count,
			avg_resolution_time_seconds,
			remediation,
			-- Cosine similarity using DuckDB array functions
			CASE
				WHEN embedding IS NOT NULL AND len(embedding) > 0 THEN
					list_sum(list_transform(list_zip(embedding, $2::FLOAT[]), x -> x[1] * x[2]))
					/ (sqrt(list_sum(list_transform(embedding, x -> x * x)))
					* sqrt(list_sum(list_transform($2::FLOAT[], x -> x * x))))
				ELSE 0.0
			END AS similarity
		FROM incident_signatures
		WHERE signature_id != $1
		AND decay_factor >= 0.1
		ORDER BY similarity DESC
		LIMIT $3
	`

	rows, err := s.db.QueryContext(ctx, query, sig.SignatureID, string(vectorJSON), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []*models.SimilarIncident
	for rows.Next() {
		var candidate models.SimilarIncident
		var remediationJSON []byte
		var occCount int64
		if err := rows.Scan(&candidate.IncidentID, &candidate.Shape, &occCount, &candidate.ResolutionTime, &remediationJSON, &candidate.Similarity); err != nil {
			continue
		}
		if len(remediationJSON) > 0 {
			var remediations []string
			if err := json.Unmarshal(remediationJSON, &remediations); err != nil {
				log.Warn().Err(err).Msg("failed to unmarshal remediations")
			}
			if len(remediations) > 0 {
				candidate.Resolution = remediations[0]
			}
		}
		results = append(results, &candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return results, nil
}

type DuckDBRemediationStore struct {
	db *sql.DB
}

func (s *DuckDBRemediationStore) sql() sqlRemediationStore {
	return sqlRemediationStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBRemediationStore) Save(ctx context.Context, rem *models.Remediation) error {
	return s.sql().Save(ctx, rem)
}
func (s *DuckDBRemediationStore) Get(ctx context.Context, id string) (*models.Remediation, error) {
	return s.sql().Get(ctx, id)
}
func (s *DuckDBRemediationStore) ListByIncident(ctx context.Context, incidentID string) ([]*models.Remediation, error) {
	return s.sql().ListByIncident(ctx, incidentID)
}
func (s *DuckDBRemediationStore) ListBySignature(ctx context.Context, signatureID string, limit int) ([]*models.RemediationStats, error) {
	return s.sql().ListBySignature(ctx, signatureID, limit)
}

type DuckDBFeedbackStore struct {
	db *sql.DB
}

func (s *DuckDBFeedbackStore) sql() sqlFeedbackStore {
	return sqlFeedbackStore{db: s.db, dialect: duckdbDialect}
}
func (s *DuckDBFeedbackStore) Save(ctx context.Context, fb *models.RemediationFeedback) error {
	return s.sql().Save(ctx, fb)
}
func (s *DuckDBFeedbackStore) GetByRemediation(ctx context.Context, remediationID string) ([]*models.RemediationFeedback, error) {
	return s.sql().GetByRemediation(ctx, remediationID)
}
func (s *DuckDBFeedbackStore) GetSuccessRate(ctx context.Context, action string, signatureID string) (float64, error) {
	return s.sql().GetSuccessRate(ctx, action, signatureID)
}
func (s *DuckDBFeedbackStore) GetAverageTimeToResolve(ctx context.Context, action string, signatureID string) (int64, error) {
	return s.sql().GetAverageTimeToResolve(ctx, action, signatureID)
}
