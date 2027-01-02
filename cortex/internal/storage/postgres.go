package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/lib/pq"
	"github.com/rs/zerolog/log"
)

type PostgresStorage struct {
	db *sql.DB
}

// isLocalPostgresHost reports whether host refers to the local machine (a
// loopback address, an empty host, or a unix socket). Plaintext TLS modes are
// only tolerated for these hosts so local development keeps working.
func isLocalPostgresHost(host string) bool {
	host = strings.TrimSpace(host)
	switch strings.ToLower(host) {
	case "", "localhost", "localhost.", "127.0.0.1", "::1", "[::1]":
		return true
	}
	if strings.HasPrefix(host, "/") { // unix domain socket directory
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// buildPostgresDSN constructs an lib/pq DSN that never sends credentials or
// event data in the clear for non-local hosts. Credentials are passed through
// url.UserPassword so the password is structurally escaped instead of being
// interpolated into a printable, loggable string with fmt.Sprintf. For remote
// hosts insecure sslmodes are upgraded to verify-full and an explicit CA
// certificate is required; otherwise an error is returned and no connection is
// attempted.
func buildPostgresDSN(cfg config.PostgresConfig) (string, error) {
	host := strings.TrimSpace(cfg.Host)
	sslMode := strings.ToLower(strings.TrimSpace(cfg.SSLMode))
	sslRootCert := strings.TrimSpace(cfg.SSLRootCert)
	local := isLocalPostgresHost(host)

	if local {
		if sslMode == "" {
			sslMode = "disable"
		}
		switch sslMode {
		case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
			// Local connections may use any valid mode for development.
		default:
			return "", fmt.Errorf("invalid postgres sslmode %q", cfg.SSLMode)
		}
	} else {
		switch sslMode {
		case "verify-full":
			// Already the strongest mode; nothing to upgrade.
		case "", "disable", "allow", "prefer", "require", "verify-ca":
			// Never allow plaintext or unauthenticated TLS to a remote database.
			log.Warn().
				Str("host", host).
				Str("configured_sslmode", cfg.SSLMode).
				Msg("upgrading insecure postgres sslmode to verify-full for non-local host")
			sslMode = "verify-full"
		default:
			return "", fmt.Errorf("invalid postgres sslmode %q", cfg.SSLMode)
		}
		if sslRootCert == "" {
			return "", fmt.Errorf("postgres sslrootcert (CA certificate) is required for non-local host %q with sslmode=verify-full", host)
		}
	}

	port := cfg.Port
	if port == 0 {
		port = 5432
	}
	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, cfg.Password),
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
		Path:   "/" + strings.TrimPrefix(cfg.Database, "/"),
	}
	query := u.Query()
	query.Set("sslmode", sslMode)
	if sslRootCert != "" {
		query.Set("sslrootcert", sslRootCert)
	}
	u.RawQuery = query.Encode()

	return u.String(), nil
}

func NewPostgresStorage(cfg config.PostgresConfig) (*PostgresStorage, error) {
	dsn, err := buildPostgresDSN(cfg)
	if err != nil {
		return nil, fmt.Errorf("invalid postgres configuration: %w", err)
	}

	return newPostgresStorage("postgres", dsn, cfg)
}

// newPostgresStorage opens and verifies a postgres connection pool. The driver
// name is a parameter so the lifecycle, including cleanup when Ping fails, can
// be exercised in tests with a fake driver.
func newPostgresStorage(driverName, dsn string, cfg config.PostgresConfig) (*PostgresStorage, error) {
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open postgres: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxConnections)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	if err := db.Ping(); err != nil {
		// sql.Open starts a connection-opener goroutine and Ping may leave a
		// connection in the idle pool. Close the pool so neither is leaked when
		// startup fails.
		_ = db.Close()
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	return &PostgresStorage{db: db}, nil
}

func (s *PostgresStorage) Init(ctx context.Context) error {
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
		duration_ms DOUBLE PRECISION,
		trace_id TEXT,
		span_id TEXT,
		trace_flags TEXT,
		request_id TEXT,
		http JSONB,
		"user" JSONB,
		tenant JSONB,
		attrs JSONB,
		error JSONB,
		checkpoints JSONB,
		processes JSONB,
		groups JSONB,
		timers JSONB,
		links JSONB,
		sdk_name TEXT,
		sdk_version TEXT,
		sdk_language TEXT,
		raw JSONB,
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
		attributes JSONB,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);
	CREATE INDEX IF NOT EXISTS idx_graph_nodes_type ON graph_nodes(type);

	CREATE TABLE IF NOT EXISTS graph_edges (
		id TEXT PRIMARY KEY,
		from_node_id TEXT NOT NULL REFERENCES graph_nodes(id),
		to_node_id TEXT NOT NULL REFERENCES graph_nodes(id),
		type TEXT NOT NULL,
		weight DOUBLE PRECISION DEFAULT 1.0,
		attributes JSONB,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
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
		affected_services JSONB,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		resolved_at TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS incident_signatures (
		signature_id TEXT PRIMARY KEY,
		shape TEXT NOT NULL,
		service_roles JSONB,
		symptoms JSONB,
		temporal_pattern JSONB,
		remediation JSONB,
		feature_vector JSONB,
		feature_weights JSONB,
		occurrence_count INTEGER DEFAULT 0,
		avg_resolution_time_seconds BIGINT DEFAULT 0,
		version INTEGER DEFAULT 1,
		parent_signature_id TEXT,
		decay_factor DOUBLE PRECISION DEFAULT 1.0,
		last_matched_at TIMESTAMP,
		behavioral_hash TEXT,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
	);

	CREATE TABLE IF NOT EXISTS remediations (
		remediation_id TEXT PRIMARY KEY,
		incident_id TEXT NOT NULL REFERENCES incidents(id),
		signature_id TEXT,
		action TEXT NOT NULL,
		timestamp TIMESTAMP NOT NULL,
		operator TEXT,
		attributes JSONB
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
		threshold DOUBLE PRECISION NOT NULL,
		recovery_threshold DOUBLE PRECISION,
		window_expr TEXT NOT NULL,
		interval_seconds INTEGER NOT NULL,
		severity TEXT NOT NULL,
		enabled BOOLEAN NOT NULL,
		icon TEXT,
		channel_ids JSONB,
		state TEXT NOT NULL,
		last_value DOUBLE PRECISION,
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
		config JSONB,
		secrets JSONB,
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
		value DOUBLE PRECISION,
		threshold DOUBLE PRECISION NOT NULL,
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

func (s *PostgresStorage) Close() error {
	return s.db.Close()
}

func (s *PostgresStorage) Events() EventStore {
	return &PostgresEventStore{db: s.db}
}

func (s *PostgresStorage) Topology() TopologyStore {
	return &PostgresTopologyStore{db: s.db}
}

func (s *PostgresStorage) Graph() GraphStore {
	return &PostgresGraphStore{db: s.db}
}

func (s *PostgresStorage) Incidents() IncidentStore {
	return &PostgresIncidentStore{db: s.db}
}

func (s *PostgresStorage) Signatures() SignatureStore {
	return &PostgresSignatureStore{db: s.db}
}

func (s *PostgresStorage) Remediations() RemediationStore {
	return &PostgresRemediationStore{db: s.db}
}

func (s *PostgresStorage) Feedback() FeedbackStore {
	return &PostgresFeedbackStore{db: s.db}
}

func (s *PostgresStorage) Alerts() AlertStore {
	return &PostgresAlertStore{db: s.db}
}

type PostgresEventStore struct {
	db *sql.DB
}

func (s *PostgresEventStore) sql() sqlEventStore {
	return sqlEventStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresEventStore) Save(ctx context.Context, event *models.Event, lifecycle *LifecycleData) error {
	return s.sql().Save(ctx, event, lifecycle)
}
func (s *PostgresEventStore) SaveBatch(ctx context.Context, events []*models.Event, lifecycles []*LifecycleData) error {
	return s.sql().SaveBatch(ctx, events, lifecycles)
}
func (s *PostgresEventStore) Get(ctx context.Context, id string) (*models.Event, error) {
	return s.sql().Get(ctx, id)
}
func (s *PostgresEventStore) List(ctx context.Context, limit, offset int) ([]*models.Event, error) {
	return s.sql().List(ctx, limit, offset)
}
func (s *PostgresEventStore) FindByTraceID(ctx context.Context, traceID string) ([]*models.Event, error) {
	return s.sql().FindByTraceID(ctx, traceID)
}
func (s *PostgresEventStore) FindByIncidentID(ctx context.Context, incidentID string) ([]*models.Event, error) {
	return s.sql().FindByIncidentID(ctx, incidentID)
}

func (s *PostgresEventStore) FindTraceAnchorIDs(ctx context.Context, traceIDs []string) (map[string]string, error) {
	unique := deduplicateNonEmptyStrings(traceIDs)
	anchors := make(map[string]string, len(unique))
	if len(unique) == 0 {
		return anchors, nil
	}

	query := "SELECT DISTINCT ON (trace_id) trace_id, id FROM events WHERE trace_id = ANY($1) ORDER BY trace_id, timestamp ASC, id ASC"
	rows, err := s.db.QueryContext(ctx, query, pq.Array(unique))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var traceID, eventID string
		if err := rows.Scan(&traceID, &eventID); err != nil {
			return nil, err
		}
		anchors[traceID] = eventID
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return anchors, nil
}

func (s *PostgresEventStore) FindIncidentAnchorIDs(ctx context.Context, incidentIDs []string) (map[string]string, error) {
	unique := deduplicateNonEmptyStrings(incidentIDs)
	anchors := make(map[string]string, len(unique))
	if len(unique) == 0 {
		return anchors, nil
	}

	query := "SELECT DISTINCT ON (incident_id) incident_id, id FROM events WHERE incident_id = ANY($1) ORDER BY incident_id, timestamp ASC, id ASC"
	rows, err := s.db.QueryContext(ctx, query, pq.Array(unique))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var incidentID, eventID string
		if err := rows.Scan(&incidentID, &eventID); err != nil {
			return nil, err
		}
		anchors[incidentID] = eventID
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return anchors, nil
}

func (s *PostgresEventStore) FindByService(ctx context.Context, service string, from, to string) ([]*models.Event, error) {
	return s.sql().FindByService(ctx, service, from, to)
}
func (s *PostgresEventStore) FindByEventName(ctx context.Context, eventName string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByEventName(ctx, eventName, limit, offset)
}
func (s *PostgresEventStore) FindByOutcome(ctx context.Context, outcome string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByOutcome(ctx, outcome, limit, offset)
}
func (s *PostgresEventStore) FindByLevel(ctx context.Context, level string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByLevel(ctx, level, limit, offset)
}
func (s *PostgresEventStore) FindByDurationRange(ctx context.Context, minMs, maxMs float64, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByDurationRange(ctx, minMs, maxMs, limit, offset)
}
func (s *PostgresEventStore) FindByEnvironment(ctx context.Context, env string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByEnvironment(ctx, env, limit, offset)
}
func (s *PostgresEventStore) FindByRelease(ctx context.Context, release string, limit, offset int) ([]*models.Event, error) {
	return s.sql().FindByRelease(ctx, release, limit, offset)
}
func (s *PostgresEventStore) CountByOutcome(ctx context.Context, service string, from, to time.Time) (map[string]int64, error) {
	return s.sql().CountByOutcome(ctx, service, from, to)
}
func (s *PostgresEventStore) CountByEventName(ctx context.Context, service string, from, to time.Time) (map[string]int64, error) {
	return s.sql().CountByEventName(ctx, service, from, to)
}
func (s *PostgresEventStore) AverageDuration(ctx context.Context, eventName string, from, to time.Time) (float64, error) {
	return s.sql().AverageDuration(ctx, eventName, from, to)
}

func (s *PostgresEventStore) PercentileDuration(ctx context.Context, eventName string, percentile float64, from, to time.Time) (float64, error) {
	var val sql.NullFloat64
	err := s.db.QueryRowContext(ctx, "SELECT percentile_cont($1) WITHIN GROUP (ORDER BY duration_ms) FROM events WHERE event = $2 AND timestamp >= $3 AND timestamp <= $4 AND duration_ms IS NOT NULL", percentile, eventName, from, to).Scan(&val)
	if err != nil || !val.Valid {
		return 0, err
	}
	return val.Float64, nil
}

func (s *PostgresEventStore) DistinctServices(ctx context.Context) ([]string, error) {
	return s.sql().DistinctServices(ctx)
}
func (s *PostgresEventStore) DistinctEventNames(ctx context.Context) ([]string, error) {
	return s.sql().DistinctEventNames(ctx)
}

func (s *PostgresEventStore) ListLifecycleSummaries(ctx context.Context, filter *LifecycleFilter) ([]*models.LifecycleSummary, int, error) {
	where := "WHERE 1=1"
	var args []interface{}
	argIdx := 1

	if filter != nil {
		if filter.Service != "" {
			where += fmt.Sprintf(" AND service = $%d", argIdx)
			args = append(args, filter.Service)
			argIdx++
		}
		if filter.EventName != "" {
			where += fmt.Sprintf(" AND event = $%d", argIdx)
			args = append(args, filter.EventName)
			argIdx++
		}
		if filter.Outcome != "" {
			where += fmt.Sprintf(" AND outcome = $%d", argIdx)
			args = append(args, filter.Outcome)
			argIdx++
		}
		if filter.Level != "" {
			where += fmt.Sprintf(" AND level = $%d", argIdx)
			args = append(args, filter.Level)
			argIdx++
		}
		if filter.TraceID != "" {
			where += fmt.Sprintf(" AND trace_id = $%d", argIdx)
			args = append(args, filter.TraceID)
			argIdx++
		}
		if !filter.From.IsZero() {
			where += fmt.Sprintf(" AND timestamp >= $%d", argIdx)
			args = append(args, filter.From)
			argIdx++
		}
		if !filter.To.IsZero() {
			where += fmt.Sprintf(" AND timestamp <= $%d", argIdx)
			args = append(args, filter.To)
			argIdx++
		}
		if filter.MinDuration > 0 {
			where += fmt.Sprintf(" AND duration_ms >= $%d", argIdx)
			args = append(args, filter.MinDuration)
			argIdx++
		}
		if filter.MaxDuration > 0 {
			where += fmt.Sprintf(" AND duration_ms <= $%d", argIdx)
			args = append(args, filter.MaxDuration)
			argIdx++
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

	query := fmt.Sprintf("SELECT id, event, service, outcome, duration_ms,"+
		" jsonb_array_length(COALESCE(checkpoints, '[]'::jsonb)) as cp_count,"+
		" jsonb_array_length(COALESCE(processes, '[]'::jsonb)) as pr_count,"+
		" jsonb_array_length(COALESCE(groups, '[]'::jsonb)) as gr_count,"+
		" jsonb_array_length(COALESCE(timers, '[]'::jsonb)) as ti_count,"+
		" jsonb_array_length(COALESCE(links, '[]'::jsonb)) as li_count,"+
		" trace_id"+
		" FROM events %s ORDER BY timestamp DESC LIMIT $%d OFFSET $%d", where, argIdx, argIdx+1)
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

type PostgresTopologyStore struct {
	db *sql.DB
}

func (s *PostgresTopologyStore) sql() sqlTopologyStore {
	return sqlTopologyStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresTopologyStore) SaveAlias(ctx context.Context, alias *models.ServiceAlias) error {
	return s.sql().SaveAlias(ctx, alias)
}
func (s *PostgresTopologyStore) GetAlias(ctx context.Context, alias string, timestamp string) (*models.ServiceAlias, error) {
	return s.sql().GetAlias(ctx, alias, timestamp)
}

func (s *PostgresTopologyStore) GetAliasesBatch(ctx context.Context, aliases []string) (map[string][]*models.ServiceAlias, error) {
	unique := deduplicateNonEmptyStrings(aliases)
	result := make(map[string][]*models.ServiceAlias, len(unique))
	if len(unique) == 0 {
		return result, nil
	}

	rows, err := s.db.QueryContext(ctx,
		"SELECT id, alias, canonical, valid_from, valid_to, created_at FROM topology_aliases WHERE alias = ANY($1) ORDER BY alias, valid_from DESC",
		pq.Array(unique))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var a models.ServiceAlias
		if err := rows.Scan(&a.ID, &a.Alias, &a.Canonical, &a.ValidFrom, &a.ValidTo, &a.CreatedAt); err != nil {
			return nil, err
		}
		result[a.Alias] = append(result[a.Alias], &a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *PostgresTopologyStore) GetHistory(ctx context.Context, service string) ([]*models.ServiceAlias, error) {
	return s.sql().GetHistory(ctx, service)
}

type PostgresGraphStore struct {
	db *sql.DB
}

func (s *PostgresGraphStore) sql() sqlGraphStore {
	return sqlGraphStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresGraphStore) SaveNode(ctx context.Context, node *models.Node) error {
	return s.sql().SaveNode(ctx, node)
}

func (s *PostgresGraphStore) EnsureNode(ctx context.Context, node *models.Node) error {
	return s.sql().EnsureNode(ctx, node)
}

func (s *PostgresGraphStore) NodesExist(ctx context.Context, ids []string) (map[string]bool, error) {
	existing := make(map[string]bool)
	uniqueIDs := uniqueNonEmptyIDs(ids)
	if len(uniqueIDs) == 0 {
		return existing, nil
	}

	const chunkSize = 1000
	for start := 0; start < len(uniqueIDs); start += chunkSize {
		end := start + chunkSize
		if end > len(uniqueIDs) {
			end = len(uniqueIDs)
		}
		chunk := uniqueIDs[start:end]
		rows, err := s.db.QueryContext(ctx, "SELECT id FROM graph_nodes WHERE id = ANY($1)", pq.Array(chunk))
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
func (s *PostgresGraphStore) GetNode(ctx context.Context, id string) (*models.Node, error) {
	return s.sql().GetNode(ctx, id)
}

func (s *PostgresGraphStore) GetNodes(ctx context.Context, ids []string) (map[string]*models.Node, error) {
	uniqueIDs := uniqueNonEmptyIDs(ids)
	result := make(map[string]*models.Node, len(uniqueIDs))
	if len(uniqueIDs) == 0 {
		return result, nil
	}

	for start := 0; start < len(uniqueIDs); start += graphReadBatchChunkSize {
		chunk := uniqueIDs[start:min(start+graphReadBatchChunkSize, len(uniqueIDs))]
		rows, err := s.db.QueryContext(
			ctx,
			"SELECT id, type, label, attributes, created_at, updated_at FROM graph_nodes WHERE id = ANY($1)",
			pq.Array(chunk),
		)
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

func (s *PostgresGraphStore) ListNodes(ctx context.Context, nodeType string, limit int) ([]*models.Node, error) {
	return s.sql().ListNodes(ctx, nodeType, limit)
}
func (s *PostgresGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	return s.sql().SaveEdge(ctx, edge)
}
func (s *PostgresGraphStore) SaveBatch(ctx context.Context, nodes []*models.Node, edges []*models.Edge) error {
	return s.sql().SaveBatch(ctx, nodes, edges)
}
func (s *PostgresGraphStore) GetEdges(ctx context.Context, nodeID string, edgeType string) ([]*models.Edge, error) {
	return s.sql().GetEdges(ctx, nodeID, edgeType)
}

func (s *PostgresGraphStore) GetEdgesBatch(ctx context.Context, nodeIDs []string, edgeType string) (map[string][]*models.Edge, error) {
	uniqueIDs := uniqueNonEmptyIDs(nodeIDs)
	result := make(map[string][]*models.Edge, len(uniqueIDs))
	if len(uniqueIDs) == 0 {
		return result, nil
	}

	query := "SELECT id, from_node_id, to_node_id, type, weight, attributes, created_at FROM graph_edges WHERE (from_node_id = ANY($1) OR to_node_id = ANY($1))"
	if edgeType != "" {
		query += " AND type = $2"
	}

	for start := 0; start < len(uniqueIDs); start += graphReadBatchChunkSize {
		chunk := uniqueIDs[start:min(start+graphReadBatchChunkSize, len(uniqueIDs))]
		chunkSet := make(map[string]struct{}, len(chunk))
		for _, id := range chunk {
			chunkSet[id] = struct{}{}
		}

		var (
			rows *sql.Rows
			err  error
		)
		if edgeType != "" {
			rows, err = s.db.QueryContext(ctx, query, pq.Array(chunk), edgeType)
		} else {
			rows, err = s.db.QueryContext(ctx, query, pq.Array(chunk))
		}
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

func (s *PostgresGraphStore) Traverse(ctx context.Context, startNodeID string, opts models.TraversalOptions) (*models.GraphView, error) {
	if opts.MaxDepth == 0 {
		opts.MaxDepth = 3
	}

	visited := make(map[string]bool)
	var resultNodes []*models.Node
	var resultEdges []*models.Edge

	queue := []string{startNodeID}
	depth := 0

	for len(queue) > 0 && depth < opts.MaxDepth {
		currentLen := len(queue)
		for i := 0; i < currentLen; i++ {
			nodeID := queue[i]
			if visited[nodeID] {
				continue
			}
			visited[nodeID] = true

			node, err := s.GetNode(ctx, nodeID)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					continue
				}
				return nil, err
			}
			resultNodes = append(resultNodes, node)

			edges, err := s.loadOutgoingEdges(ctx, nodeID, opts.EdgeTypes)
			if err != nil {
				return nil, err
			}
			for _, edge := range edges {
				resultEdges = append(resultEdges, edge)
				if !visited[edge.ToNodeID] {
					queue = append(queue, edge.ToNodeID)
				}
			}
		}
		queue = queue[currentLen:]
		depth++
	}

	return &models.GraphView{Nodes: resultNodes, Edges: resultEdges}, nil
}

func (s *PostgresGraphStore) loadOutgoingEdges(ctx context.Context, nodeID string, edgeTypes []models.EdgeType) ([]*models.Edge, error) {
	edgeRows, err := s.db.QueryContext(ctx,
		"SELECT id, from_node_id, to_node_id, type, weight, attributes, created_at FROM graph_edges WHERE from_node_id = $1",
		nodeID)
	if err != nil {
		return nil, err
	}
	defer edgeRows.Close()

	var edges []*models.Edge
	for edgeRows.Next() {
		var edge models.Edge
		var attrsJSON []byte
		if err := edgeRows.Scan(&edge.ID, &edge.FromNodeID, &edge.ToNodeID, &edge.Type, &edge.Weight, &attrsJSON, &edge.CreatedAt); err != nil {
			continue
		}
		if err := json.Unmarshal(attrsJSON, &edge.Attributes); err != nil {
			log.Warn().Err(err).Msg("failed to unmarshal edge attributes JSON")
		}

		if len(edgeTypes) > 0 {
			found := false
			for _, t := range edgeTypes {
				if edge.Type == t {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}
		edges = append(edges, &edge)
	}
	if err := edgeRows.Err(); err != nil {
		return nil, err
	}
	return edges, nil
}

type PostgresIncidentStore struct {
	db *sql.DB
}

func (s *PostgresIncidentStore) sql() sqlIncidentStore {
	return sqlIncidentStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresIncidentStore) Save(ctx context.Context, incident *models.Incident) error {
	return s.sql().Save(ctx, incident)
}
func (s *PostgresIncidentStore) Get(ctx context.Context, id string) (*models.Incident, error) {
	return s.sql().Get(ctx, id)
}
func (s *PostgresIncidentStore) GetBySignature(ctx context.Context, signatureID string) (*models.Incident, error) {
	return s.sql().GetBySignature(ctx, signatureID)
}
func (s *PostgresIncidentStore) List(ctx context.Context, limit, offset int) ([]*models.Incident, error) {
	return s.sql().List(ctx, limit, offset)
}

type PostgresSignatureStore struct {
	db *sql.DB
}

func (s *PostgresSignatureStore) sql() sqlSignatureStore {
	return sqlSignatureStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresSignatureStore) Save(ctx context.Context, sig *models.IncidentSignature) error {
	return s.sql().Save(ctx, sig)
}
func (s *PostgresSignatureStore) Get(ctx context.Context, id string) (*models.IncidentSignature, error) {
	return s.sql().Get(ctx, id)
}
func (s *PostgresSignatureStore) List(ctx context.Context, limit int) ([]*models.IncidentSignature, error) {
	return s.sql().List(ctx, limit)
}
func (s *PostgresSignatureStore) FindByBehavioralHash(ctx context.Context, hash string) ([]*models.IncidentSignature, error) {
	return s.sql().FindByBehavioralHash(ctx, hash)
}
func (s *PostgresSignatureStore) UpdateDecay(ctx context.Context, signatureID string, factor float64) error {
	return s.sql().UpdateDecay(ctx, signatureID, factor)
}
func (s *PostgresSignatureStore) ArchiveStale(ctx context.Context, threshold float64) (int, error) {
	return s.sql().ArchiveStale(ctx, threshold)
}
func (s *PostgresSignatureStore) UpdateLastMatched(ctx context.Context, signatureID string) error {
	return s.sql().UpdateLastMatched(ctx, signatureID)
}

func (s *PostgresSignatureStore) FindSimilar(ctx context.Context, sig *models.IncidentSignature, limit int) ([]*models.SimilarIncident, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT signature_id, shape, service_roles, symptoms, temporal_pattern, remediation, feature_vector, occurrence_count, avg_resolution_time_seconds FROM incident_signatures WHERE signature_id != $1 ORDER BY occurrence_count DESC LIMIT $2", sig.SignatureID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var results []*models.SimilarIncident
	for rows.Next() {
		var candidate models.IncidentSignature
		var rolesJSON, symptomsJSON, patternJSON, remediationJSON, vectorJSON []byte
		if err := rows.Scan(&candidate.SignatureID, &candidate.Shape, &rolesJSON, &symptomsJSON, &patternJSON, &remediationJSON, &vectorJSON, &candidate.OccurrenceCount, &candidate.AvgResolutionTime); err != nil {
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

	if len(results) > limit {
		results = results[:limit]
	}
	return results, nil
}

type PostgresRemediationStore struct {
	db *sql.DB
}

func (s *PostgresRemediationStore) sql() sqlRemediationStore {
	return sqlRemediationStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresRemediationStore) Save(ctx context.Context, rem *models.Remediation) error {
	return s.sql().Save(ctx, rem)
}
func (s *PostgresRemediationStore) Get(ctx context.Context, id string) (*models.Remediation, error) {
	return s.sql().Get(ctx, id)
}
func (s *PostgresRemediationStore) ListByIncident(ctx context.Context, incidentID string) ([]*models.Remediation, error) {
	return s.sql().ListByIncident(ctx, incidentID)
}
func (s *PostgresRemediationStore) ListBySignature(ctx context.Context, signatureID string, limit int) ([]*models.RemediationStats, error) {
	return s.sql().ListBySignature(ctx, signatureID, limit)
}

type PostgresFeedbackStore struct {
	db *sql.DB
}

func (s *PostgresFeedbackStore) sql() sqlFeedbackStore {
	return sqlFeedbackStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresFeedbackStore) Save(ctx context.Context, fb *models.RemediationFeedback) error {
	return s.sql().Save(ctx, fb)
}
func (s *PostgresFeedbackStore) GetByRemediation(ctx context.Context, remediationID string) ([]*models.RemediationFeedback, error) {
	return s.sql().GetByRemediation(ctx, remediationID)
}
func (s *PostgresFeedbackStore) GetSuccessRate(ctx context.Context, action string, signatureID string) (float64, error) {
	return s.sql().GetSuccessRate(ctx, action, signatureID)
}
func (s *PostgresFeedbackStore) GetAverageTimeToResolve(ctx context.Context, action string, signatureID string) (int64, error) {
	return s.sql().GetAverageTimeToResolve(ctx, action, signatureID)
}

type PostgresAlertStore struct {
	db *sql.DB
}

func (s *PostgresAlertStore) sql() sqlAlertStore {
	return sqlAlertStore{db: s.db, dialect: postgresDialect}
}
func (s *PostgresAlertStore) SaveMonitor(ctx context.Context, monitor *models.AlertMonitor) error {
	return s.sql().SaveMonitor(ctx, monitor)
}
func (s *PostgresAlertStore) GetMonitor(ctx context.Context, id string) (*models.AlertMonitor, error) {
	return s.sql().GetMonitor(ctx, id)
}
func (s *PostgresAlertStore) ListMonitors(ctx context.Context) ([]*models.AlertMonitor, error) {
	return s.sql().ListMonitors(ctx)
}
func (s *PostgresAlertStore) DeleteMonitor(ctx context.Context, id string) error {
	return s.sql().DeleteMonitor(ctx, id)
}
func (s *PostgresAlertStore) SaveChannel(ctx context.Context, channel *models.NotificationChannel) error {
	return s.sql().SaveChannel(ctx, channel)
}
func (s *PostgresAlertStore) GetChannel(ctx context.Context, id string) (*models.NotificationChannel, error) {
	return s.sql().GetChannel(ctx, id)
}
func (s *PostgresAlertStore) ListChannels(ctx context.Context) ([]*models.NotificationChannel, error) {
	return s.sql().ListChannels(ctx)
}
func (s *PostgresAlertStore) DeleteChannel(ctx context.Context, id string) error {
	return s.sql().DeleteChannel(ctx, id)
}
func (s *PostgresAlertStore) SaveSilence(ctx context.Context, silence *models.AlertSilence) error {
	return s.sql().SaveSilence(ctx, silence)
}
func (s *PostgresAlertStore) GetActiveSilence(ctx context.Context, monitorID string, now time.Time) (*models.AlertSilence, error) {
	return s.sql().GetActiveSilence(ctx, monitorID, now)
}
func (s *PostgresAlertStore) ListSilences(ctx context.Context, monitorID string) ([]*models.AlertSilence, error) {
	return s.sql().ListSilences(ctx, monitorID)
}
func (s *PostgresAlertStore) DeleteSilencesForMonitor(ctx context.Context, monitorID string) error {
	return s.sql().DeleteSilencesForMonitor(ctx, monitorID)
}
func (s *PostgresAlertStore) SaveEvaluation(ctx context.Context, eval *models.AlertEvaluation) error {
	return s.sql().SaveEvaluation(ctx, eval)
}
func (s *PostgresAlertStore) ListEvaluations(ctx context.Context, monitorID string, onlyTransitions bool, limit, offset int) ([]*models.AlertEvaluation, error) {
	return s.sql().ListEvaluations(ctx, monitorID, onlyTransitions, limit, offset)
}
func (s *PostgresAlertStore) SaveDelivery(ctx context.Context, delivery *models.NotificationDelivery) error {
	return s.sql().SaveDelivery(ctx, delivery)
}
func (s *PostgresAlertStore) ListDeliveries(ctx context.Context, monitorID string, limit int) ([]*models.NotificationDelivery, error) {
	return s.sql().ListDeliveries(ctx, monitorID, limit)
}
