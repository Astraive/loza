package postgres

import (
	"context"
	"crypto/tls"
	"fmt"
	"regexp"
	"strings"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/atrest"
	"github.com/astraive/loza/collector/internal/sinks/internal/projection"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config controls Postgres sink behavior.
type Config struct {
	DSN    string
	Table  string
	Schema map[string]string
	// StoreRaw stores the original encoded event in RawColumn in schema mode.
	StoreRaw bool
	// RawColumn is used for raw mode and optional raw storage in schema mode.
	RawColumn string
	// TLSConfig enables TLS for the Postgres connection when provided.
	TLSConfig  *tls.Config
	EncryptRaw bool
	EncryptKey string
}

type pgxPool interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
	Close()
}

type sink struct {
	pool        pgxPool
	rawColumn   string
	schema      map[string]string
	columns     []string
	projector   *projection.Projector
	rawQuery    string
	schemaQuery string
	storeRaw    bool
	encryptRaw  bool
	encryptKey  string
}

var _ collectorevent.BatchSink = (*sink)(nil)

var tableIdentPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// DefaultCoreProjectionSchema returns a copy of the standardized core column
// projection map for PostgreSQL loza_events tables.
func DefaultCoreProjectionSchema() map[string]string {
	return map[string]string{
		"collector":   "collector",
		"environment": "environment",
		"ts":          "timestamp",
		"service":     "service",
		"level":       "level",
		"trace_id":    "trace_id",
		"event_id":    "event_id",
	}
}

// New creates a Postgres sink.
func New(ctx context.Context, cfg Config) (collectorevent.Sink, error) {
	if cfg.EncryptRaw && strings.TrimSpace(cfg.EncryptKey) == "" {
		return nil, fmt.Errorf("postgres: encrypt_key must not be empty when encrypt_raw is enabled")
	}
	if cfg.DSN == "" {
		return nil, fmt.Errorf("postgres: DSN is required")
	}
	if cfg.Table == "" {
		cfg.Table = "loza_events"
	}
	if cfg.RawColumn == "" {
		cfg.RawColumn = "raw"
	}
	rawColumnName := strings.TrimSpace(cfg.RawColumn)
	quotedTable, err := quoteTableName(cfg.Table, `"`)
	if err != nil {
		return nil, err
	}
	quotedRaw, err := quoteIdentifier(rawColumnName, `"`)
	if err != nil {
		return nil, fmt.Errorf("postgres: invalid raw column: %w", err)
	}

	var schema map[string]string
	var columns []string
	var projector *projection.Projector
	var schemaQuery string
	storeRaw := false
	if len(cfg.Schema) > 0 {
		schema = make(map[string]string, len(cfg.Schema))
		for col, path := range cfg.Schema {
			col = strings.TrimSpace(col)
			if _, err := quoteIdentifier(col, `"`); err != nil {
				return nil, fmt.Errorf("postgres: invalid schema column %q", col)
			}
			path = strings.TrimSpace(path)
			if path == "" {
				return nil, fmt.Errorf("postgres: empty schema path for column %q", col)
			}
			if err := projection.ValidatePath(path); err != nil {
				return nil, fmt.Errorf("postgres: invalid schema path for column %q: %w", col, err)
			}
			schema[col] = path
		}
		if cfg.StoreRaw {
			if _, exists := schema[rawColumnName]; exists {
				return nil, fmt.Errorf("postgres: raw column %q conflicts with schema column", rawColumnName)
			}
		}
		projector, err = projection.NewProjector(schema)
		if err != nil {
			return nil, fmt.Errorf("postgres: compile schema projector: %w", err)
		}
		columns = projector.Columns()
		storeRaw = cfg.StoreRaw
		schemaQuery = buildSchemaInsertQuery(quotedTable, columns, storeRaw, quotedRaw)
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, err
	}
	if cfg.TLSConfig != nil {
		poolCfg.ConnConfig.TLSConfig = cfg.TLSConfig.Clone()
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, err
	}

	return &sink{
		pool:        pool,
		rawColumn:   quotedRaw,
		schema:      schema,
		columns:     columns,
		projector:   projector,
		rawQuery:    fmt.Sprintf("INSERT INTO %s (%s) VALUES ($1)", quotedTable, quotedRaw),
		schemaQuery: schemaQuery,
		storeRaw:    storeRaw,
		encryptRaw:  cfg.EncryptRaw,
		encryptKey:  cfg.EncryptKey,
	}, nil
}

func (s *sink) Name() string { return "postgres" }

func (s *sink) prepareInsert(encoded []byte) (string, []any, error) {
	if len(s.columns) == 0 {
		value := string(encoded)
		if s.encryptRaw {
			enc, err := atrest.EncryptString(encoded, s.encryptKey)
			if err != nil {
				return "", nil, err
			}
			value = enc
		}
		return s.rawQuery, []any{value}, nil
	}

	var (
		values []any
		err    error
	)
	if s.projector != nil {
		values, err = s.projector.ProjectValues(encoded)
	} else {
		values, err = projection.ProjectValues(encoded, s.schema, s.columns)
	}
	if err != nil {
		return "", nil, err
	}
	normalizeProjectedValues(s.columns, s.schema, values)
	if s.storeRaw {
		if s.encryptRaw {
			enc, err := atrest.EncryptString(encoded, s.encryptKey)
			if err != nil {
				return "", nil, err
			}
			values = append(values, enc)
		} else {
			values = append(values, string(encoded))
		}
	}
	return s.schemaQuery, values, nil
}

func (s *sink) WriteEvent(ctx context.Context, encoded []byte, _ *collectorevent.Event) error {
	query, args, err := s.prepareInsert(encoded)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, query, args...)
	return err
}

// WriteBatch sends all events in a single pgx.Batch round-trip.
func (s *sink) WriteBatch(ctx context.Context, events [][]byte) error {
	if len(events) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, encoded := range events {
		query, args, err := s.prepareInsert(encoded)
		if err != nil {
			return err
		}
		batch.Queue(query, args...)
	}
	br := s.pool.SendBatch(ctx, batch)
	for range events {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return err
		}
	}
	return br.Close()
}

func (s *sink) Flush(_ context.Context) error { return nil }

func (s *sink) Close(_ context.Context) error {
	s.pool.Close()
	return nil
}

func quoteTableName(table, quote string) (string, error) {
	table = strings.TrimSpace(table)
	if table == "" {
		return "", fmt.Errorf("postgres: table is required")
	}
	parts := strings.Split(table, ".")
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		if !tableIdentPattern.MatchString(part) {
			return "", fmt.Errorf("postgres: invalid table identifier %q", table)
		}
		quoted = append(quoted, quote+part+quote)
	}
	return strings.Join(quoted, "."), nil
}

func quoteIdentifier(ident, quote string) (string, error) {
	ident = strings.TrimSpace(ident)
	if !tableIdentPattern.MatchString(ident) {
		return "", fmt.Errorf("invalid identifier %q", ident)
	}
	return quote + ident + quote, nil
}

func buildSchemaInsertQuery(table string, columns []string, storeRaw bool, rawColumn string) string {
	quotedCols := make([]string, 0, len(columns)+1)
	for _, c := range columns {
		quotedCols = append(quotedCols, `"`+c+`"`)
	}
	if storeRaw {
		quotedCols = append(quotedCols, rawColumn)
	}
	placeholders := make([]string, len(quotedCols))
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s)",
		table,
		strings.Join(quotedCols, ", "),
		strings.Join(placeholders, ", "),
	)
}

func normalizeProjectedValues(columns []string, schema map[string]string, values []any) {
	for i, col := range columns {
		if i >= len(values) {
			break
		}
		if col == "ts" && schema[col] == "timestamp" {
			values[i] = normalizeTimestampValue(values[i])
		}
	}
}

func normalizeTimestampValue(v any) any {
	switch vv := v.(type) {
	case nil:
		return time.Now().UTC()
	case time.Time:
		if vv.IsZero() {
			return time.Now().UTC()
		}
		return vv.UTC()
	case string:
		trimmed := strings.TrimSpace(vv)
		if trimmed == "" {
			return time.Now().UTC()
		}
		if parsed, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
			return parsed.UTC()
		}
		if parsed, err := time.Parse(time.RFC3339, trimmed); err == nil {
			return parsed.UTC()
		}
		return trimmed
	default:
		return v
	}
}
