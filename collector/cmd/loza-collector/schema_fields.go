package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
)

const (
	schemaFieldsSampleLimit   = 200
	schemaFieldsQueryTimeout  = 3 * time.Second
	schemaFieldsCacheTTL      = 30 * time.Second
	schemaFieldsCacheMaxSize  = 256
	schemaFieldsMaxCustomAttr = 500
	schemaFieldsMaxAttrDepth  = 3
)

var lqlAttrIdentifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

type schemaFieldEntry struct {
	Name        string `json:"name"`
	Type        string `json:"type,omitempty"`
	Description string `json:"description,omitempty"`
	Source      string `json:"source,omitempty"`
}

type schemaFieldsResponse struct {
	Fields           []schemaFieldEntry `json:"fields"`
	CustomAttributes []string           `json:"custom_attributes"`
}

type schemaFieldsCacheKey struct {
	collector   string
	environment string
	connection  string
}

type schemaFieldsCacheEntry struct {
	response  schemaFieldsResponse
	expiresAt time.Time
}

// canonicalLozaV1Fields mirrors the bundled LQL compiler Schema::loza_v1
// (lql/schemas/loza-v1.json). Dynamic fields omit Type so the Collector never
// fabricates types, descriptions, or cardinality hints.
var canonicalLozaV1Fields = []schemaFieldEntry{
	{Name: "attrs", Type: "object", Source: "canonical"},
	{Name: "checkpoints", Type: "array", Source: "canonical"},
	{Name: "collector", Type: "object", Source: "canonical"},
	{Name: "delivery_attempts", Type: "number", Source: "canonical"},
	{Name: "deployment", Type: "object", Source: "canonical"},
	{Name: "deployment.environment", Type: "string", Source: "canonical"},
	{Name: "deployment.region", Type: "string", Source: "canonical"},
	{Name: "duration_ms", Type: "number", Source: "canonical"},
	{Name: "environment", Type: "string", Source: "canonical"},
	{Name: "error", Type: "object", Source: "canonical"},
	{Name: "error.cause", Type: "string", Source: "canonical"},
	{Name: "error.code", Type: "string", Source: "canonical"},
	{Name: "error.message", Type: "string", Source: "canonical"},
	{Name: "error.retriable", Type: "boolean", Source: "canonical"},
	{Name: "error.stack", Type: "string", Source: "canonical"},
	{Name: "error.type", Type: "string", Source: "canonical"},
	{Name: "errors", Type: "array", Source: "canonical"},
	{Name: "event", Type: "string", Source: "canonical"},
	{Name: "event_id", Type: "string", Source: "canonical"},
	{Name: "event_state", Type: "string", Source: "canonical"},
	{Name: "event_version", Type: "string", Source: "canonical"},
	{Name: "finished_at", Type: "timestamp", Source: "canonical"},
	{Name: "groups", Type: "array", Source: "canonical"},
	{Name: "http", Type: "object", Source: "canonical"},
	{Name: "http.client_ip", Type: "string", Source: "canonical"},
	{Name: "http.host", Type: "string", Source: "canonical"},
	{Name: "http.method", Type: "string", Source: "canonical"},
	{Name: "http.path", Type: "string", Source: "canonical"},
	{Name: "http.route", Type: "string", Source: "canonical"},
	{Name: "http.status_code", Type: "number", Source: "canonical"},
	{Name: "http.url", Type: "string", Source: "canonical"},
	{Name: "http.user_agent", Type: "string", Source: "canonical"},
	{Name: "incident_id", Type: "string", Source: "canonical"},
	{Name: "kind", Type: "string", Source: "canonical"},
	{Name: "level", Type: "string", Source: "canonical"},
	{Name: "links", Type: "array", Source: "canonical"},
	{Name: "message", Type: "string", Source: "canonical"},
	{Name: "method", Type: "string", Source: "canonical"},
	{Name: "organization", Type: "object", Source: "canonical"},
	{Name: "organization.id", Type: "string", Source: "canonical"},
	{Name: "outcome", Type: "string", Source: "canonical"},
	{Name: "parent_span_id", Type: "string", Source: "canonical"},
	{Name: "partial", Type: "boolean", Source: "canonical"},
	{Name: "partial_reason", Type: "string", Source: "canonical"},
	{Name: "path", Type: "string", Source: "canonical"},
	{Name: "pii", Type: "object", Source: "canonical"},
	{Name: "pii.classification", Type: "string", Source: "canonical"},
	{Name: "pii.redacted", Type: "boolean", Source: "canonical"},
	{Name: "pii.redaction_policy", Type: "string", Source: "canonical"},
	{Name: "processes", Type: "array", Source: "canonical"},
	{Name: "redaction", Type: "object", Source: "canonical"},
	{Name: "release", Type: "string", Source: "canonical"},
	{Name: "request_id", Type: "string", Source: "canonical"},
	{Name: "resource", Type: "object", Source: "canonical"},
	{Name: "route", Type: "string", Source: "canonical"},
	{Name: "sampling", Type: "object", Source: "canonical"},
	{Name: "schema_version", Type: "string", Source: "canonical"},
	{Name: "sdk", Type: "object", Source: "canonical"},
	{Name: "sdk.language", Type: "string", Source: "canonical"},
	{Name: "sdk.name", Type: "string", Source: "canonical"},
	{Name: "sdk.version", Type: "string", Source: "canonical"},
	{Name: "service", Source: "canonical"},
	{Name: "service.name", Type: "string", Source: "canonical"},
	{Name: "service.version", Type: "string", Source: "canonical"},
	{Name: "source", Type: "object", Source: "canonical"},
	{Name: "source.instance_id", Type: "string", Source: "canonical"},
	{Name: "source.sdk", Source: "canonical"},
	{Name: "source.sdk.name", Type: "string", Source: "canonical"},
	{Name: "source.sdk.version", Type: "string", Source: "canonical"},
	{Name: "span_id", Type: "string", Source: "canonical"},
	{Name: "started_at", Type: "timestamp", Source: "canonical"},
	{Name: "status_code", Type: "number", Source: "canonical"},
	{Name: "tenant", Type: "object", Source: "canonical"},
	{Name: "tenant.id", Type: "string", Source: "canonical"},
	{Name: "timers", Type: "array", Source: "canonical"},
	{Name: "timestamp", Type: "timestamp", Source: "canonical"},
	{Name: "trace_flags", Type: "string", Source: "canonical"},
	{Name: "trace_id", Type: "string", Source: "canonical"},
	{Name: "user", Type: "object", Source: "canonical"},
	{Name: "user.email", Type: "string", Source: "canonical"},
	{Name: "user.id", Type: "string", Source: "canonical"},
	{Name: "user.plan", Type: "string", Source: "canonical"},
	{Name: "version", Type: "string", Source: "canonical"},
	{Name: "workspace", Type: "object", Source: "canonical"},
	{Name: "workspace.id", Type: "string", Source: "canonical"},
}

func (s *collectorState) handleSchemaFields(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok || strings.TrimSpace(scope.Name) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}

	connName := strings.TrimSpace(r.URL.Query().Get("connection"))
	var (
		conn    database.Connection
		timeout = schemaFieldsQueryTimeout
	)
	if connName != "" {
		var err error
		conn, timeout, err = s.databaseConnection(connName)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
			return
		}
		if timeout <= 0 || timeout > schemaFieldsQueryTimeout {
			timeout = schemaFieldsQueryTimeout
		}
	} else if c, t, err := s.databaseConnection(""); err == nil && c != nil {
		conn = c
		if t > 0 && t < timeout {
			timeout = t
		}
	}

	cacheKey := schemaFieldsCacheKey{
		collector:   scope.Name,
		environment: scope.Environment,
		connection:  connName,
	}
	if cached, hit := s.getCachedSchemaFields(cacheKey); hit {
		writeJSON(w, http.StatusOK, cached)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	resp := s.discoverSchemaFields(ctx, scope, conn)
	s.putCachedSchemaFields(cacheKey, resp)
	writeJSON(w, http.StatusOK, resp)
}

func (s *collectorState) getCachedSchemaFields(key schemaFieldsCacheKey) (schemaFieldsResponse, bool) {
	s.schemaFieldsCacheMu.Lock()
	defer s.schemaFieldsCacheMu.Unlock()
	if s.schemaFieldsCache == nil {
		return schemaFieldsResponse{}, false
	}
	entry, ok := s.schemaFieldsCache[key]
	if !ok || time.Now().After(entry.expiresAt) {
		if ok {
			delete(s.schemaFieldsCache, key)
		}
		return schemaFieldsResponse{}, false
	}
	return cloneSchemaFieldsResponse(entry.response), true
}

func (s *collectorState) putCachedSchemaFields(key schemaFieldsCacheKey, resp schemaFieldsResponse) {
	s.schemaFieldsCacheMu.Lock()
	defer s.schemaFieldsCacheMu.Unlock()
	if s.schemaFieldsCache == nil {
		s.schemaFieldsCache = make(map[schemaFieldsCacheKey]schemaFieldsCacheEntry)
	}
	now := time.Now()
	if len(s.schemaFieldsCache) >= schemaFieldsCacheMaxSize {
		for k, entry := range s.schemaFieldsCache {
			if now.After(entry.expiresAt) {
				delete(s.schemaFieldsCache, k)
			}
		}
		if len(s.schemaFieldsCache) >= schemaFieldsCacheMaxSize {
			clear(s.schemaFieldsCache)
		}
	}
	s.schemaFieldsCache[key] = schemaFieldsCacheEntry{
		response:  cloneSchemaFieldsResponse(resp),
		expiresAt: now.Add(schemaFieldsCacheTTL),
	}
}

func cloneSchemaFieldsResponse(resp schemaFieldsResponse) schemaFieldsResponse {
	fields := make([]schemaFieldEntry, len(resp.Fields))
	copy(fields, resp.Fields)
	attrs := make([]string, len(resp.CustomAttributes))
	copy(attrs, resp.CustomAttributes)
	return schemaFieldsResponse{
		Fields:           fields,
		CustomAttributes: attrs,
	}
}

type schemaQueryRunner interface {
	backend() string
	tableName() string
	queryWithLimit(ctx context.Context, limit int, query string, args ...any) (database.Result, error)
}

type connSchemaRunner struct {
	conn  database.Connection
	table string
}

func (r connSchemaRunner) backend() string   { return r.conn.Backend() }
func (r connSchemaRunner) tableName() string { return r.table }
func (r connSchemaRunner) queryWithLimit(ctx context.Context, limit int, query string, args ...any) (database.Result, error) {
	return r.conn.QueryWithLimit(ctx, limit, query, args...)
}

type sqlDBSchemaRunner struct {
	db    *sql.DB
	table string
}

func (r sqlDBSchemaRunner) backend() string   { return "duckdb" }
func (r sqlDBSchemaRunner) tableName() string { return r.table }
func (r sqlDBSchemaRunner) queryWithLimit(ctx context.Context, limit int, query string, args ...any) (database.Result, error) {
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return database.Result{}, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return database.Result{}, err
	}
	out := database.Result{Columns: cols, Rows: make([][]any, 0)}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return database.Result{}, err
		}
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				vals[i] = string(b)
			}
		}
		out.Rows = append(out.Rows, vals)
		if limit > 0 && len(out.Rows) >= limit {
			break
		}
	}
	return out, rows.Err()
}

func (s *collectorState) discoverSchemaFields(ctx context.Context, scope publichttp.AuthorizedCollector, conn database.Connection) schemaFieldsResponse {
	cfg := s.config()
	defaultTable := strings.TrimSpace(cfg.duckDBTable)
	if defaultTable == "" {
		defaultTable = "events"
	}
	rawCol := strings.TrimSpace(cfg.duckDBRawColumn)
	if rawCol == "" {
		rawCol = "raw"
	}

	var (
		runner  schemaQueryRunner
		closeDB func()
	)
	if conn != nil {
		table := strings.TrimSpace(conn.Metadata().Table)
		if table == "" {
			table = defaultTable
		}
		runner = connSchemaRunner{conn: conn, table: table}
	} else if s.queryDB != nil {
		runner = sqlDBSchemaRunner{db: s.queryDB, table: defaultTable}
	} else if strings.TrimSpace(cfg.duckDBDriver) != "" && strings.TrimSpace(cfg.duckDBPath) != "" {
		if db, err := sql.Open(cfg.duckDBDriver, cfg.duckDBPath); err == nil {
			closeDB = func() { _ = db.Close() }
			runner = sqlDBSchemaRunner{db: db, table: defaultTable}
		}
	}
	if closeDB != nil {
		defer closeDB()
	}

	customAttrs := []string{}
	if runner != nil {
		physicalCols := queryPhysicalColumns(ctx, runner)
		customAttrs = queryScopedCustomAttributes(ctx, runner, scope, physicalCols, rawCol, cfg.storageEncryptionKey)
	}

	fields := slices.Clone(canonicalLozaV1Fields)
	slices.SortFunc(fields, func(a, b schemaFieldEntry) int {
		return strings.Compare(a.Name, b.Name)
	})

	return schemaFieldsResponse{
		Fields:           fields,
		CustomAttributes: customAttrs,
	}
}

func sqlPlaceholder(backend string, index int) string {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "postgres", "postgresql":
		return fmt.Sprintf("$%d", index)
	default:
		return "?"
	}
}

func queryPhysicalColumns(ctx context.Context, runner schemaQueryRunner) []schemaFieldEntry {
	table := strings.TrimSpace(runner.tableName())
	if table == "" {
		return nil
	}
	var query string
	if strings.EqualFold(runner.backend(), "clickhouse") {
		query = "SELECT name, type FROM system.columns WHERE table = ? ORDER BY position"
	} else {
		query = fmt.Sprintf(
			"SELECT column_name, data_type FROM information_schema.columns WHERE table_name = %s ORDER BY ordinal_position",
			sqlPlaceholder(runner.backend(), 1),
		)
	}
	result, err := runner.queryWithLimit(ctx, 500, query, table)
	if err != nil {
		return nil
	}
	cols := make([]schemaFieldEntry, 0, len(result.Rows))
	for _, row := range result.Rows {
		if len(row) < 2 {
			continue
		}
		name := strings.TrimSpace(fmt.Sprint(row[0]))
		if name == "" || !lqlAttrIdentifierPattern.MatchString(name) {
			continue
		}
		dataType := ""
		if row[1] != nil {
			dataType = mapSQLDataType(fmt.Sprint(row[1]))
		}
		cols = append(cols, schemaFieldEntry{
			Name:   name,
			Type:   dataType,
			Source: "physical",
		})
	}
	return cols
}

func mapSQLDataType(rawType string) string {
	upper := strings.ToUpper(strings.TrimSpace(rawType))
	if upper == "" {
		return ""
	}
	// Strip Nullable(...) wrapper (ClickHouse) or type parameters like DECIMAL(10,2).
	if strings.HasPrefix(upper, "NULLABLE(") && strings.HasSuffix(upper, ")") {
		upper = strings.TrimSuffix(strings.TrimPrefix(upper, "NULLABLE("), ")")
	}
	if idx := strings.IndexByte(upper, '('); idx > 0 {
		upper = strings.TrimSpace(upper[:idx])
	}
	switch {
	case strings.Contains(upper, "TIMESTAMP") || upper == "DATE" || strings.HasPrefix(upper, "DATETIME"):
		return "timestamp"
	case strings.Contains(upper, "BOOL"):
		return "boolean"
	case strings.Contains(upper, "INT") || upper == "DOUBLE" || upper == "FLOAT" || upper == "REAL" ||
		strings.HasPrefix(upper, "FLOAT") || strings.Contains(upper, "DECIMAL") || strings.Contains(upper, "NUMERIC"):
		return "number"
	case upper == "JSON" || upper == "JSONB" || strings.HasPrefix(upper, "MAP") || strings.HasPrefix(upper, "STRUCT"):
		return "object"
	case strings.HasPrefix(upper, "ARRAY") || strings.HasSuffix(upper, "[]"):
		return "array"
	case strings.Contains(upper, "CHAR") || upper == "TEXT" || upper == "STRING" || upper == "UUID":
		return "string"
	default:
		return ""
	}
}

func queryScopedCustomAttributes(
	ctx context.Context,
	runner schemaQueryRunner,
	scope publichttp.AuthorizedCollector,
	physicalCols []schemaFieldEntry,
	rawCol string,
	storageEncryptionKey string,
) []string {
	colSet := make(map[string]struct{}, len(physicalCols))
	for _, col := range physicalCols {
		colSet[strings.ToLower(col.Name)] = struct{}{}
	}
	// Enforce ownership scope: only sample when ownership columns exist so a
	// table without tenant ownership columns can never leak cross-tenant keys.
	if _, hasCollector := colSet[collectorOwnershipColumn]; !hasCollector {
		return []string{}
	}
	if _, hasEnv := colSet[environmentOwnershipColumn]; !hasEnv {
		return []string{}
	}

	var targetCol string
	var readRawPayload bool
	if _, ok := colSet[strings.ToLower(rawCol)]; ok {
		targetCol = rawCol
		readRawPayload = true
	} else if _, ok := colSet["attrs"]; ok {
		targetCol = "attrs"
		readRawPayload = false
	} else {
		return []string{}
	}

	tableIdent, err := quoteSQLIdent(runner.tableName())
	if err != nil {
		return []string{}
	}
	targetIdent, err := quoteSQLIdent(targetCol)
	if err != nil {
		return []string{}
	}

	orderClause := ""
	if _, hasTS := colSet["timestamp"]; hasTS {
		orderClause = ` ORDER BY "timestamp" DESC`
	} else if _, hasTS := colSet["ts"]; hasTS {
		orderClause = ` ORDER BY "ts" DESC`
	}

	p1 := sqlPlaceholder(runner.backend(), 1)
	p2 := sqlPlaceholder(runner.backend(), 2)
	p3 := sqlPlaceholder(runner.backend(), 3)
	query := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = %s AND %s = %s%s LIMIT %s",
		targetIdent,
		tableIdent,
		collectorOwnershipColumn,
		p1,
		environmentOwnershipColumn,
		p2,
		orderClause,
		p3,
	)

	result, err := runner.queryWithLimit(ctx, schemaFieldsSampleLimit, query, scope.Name, scope.Environment, schemaFieldsSampleLimit)
	if err != nil {
		return []string{}
	}

	seen := make(map[string]struct{})
	for _, row := range result.Rows {
		if len(row) == 0 || row[0] == nil {
			continue
		}
		var attrsObj map[string]any
		switch typed := row[0].(type) {
		case string, []byte:
			var rawBytes []byte
			switch v := typed.(type) {
			case string:
				trimmed := strings.TrimSpace(v)
				if trimmed == "" {
					continue
				}
				rawBytes = []byte(trimmed)
			case []byte:
				trimmed := strings.TrimSpace(string(v))
				if trimmed == "" {
					continue
				}
				rawBytes = []byte(trimmed)
			}
			if readRawPayload && encryptionEnabled(storageEncryptionKey) {
				decrypted, err := duckdbsink.DecryptRaw(rawBytes, storageEncryptionKey)
				if err != nil {
					// One corrupt row or a row encrypted with a stale key must not
					// empty custom_attributes discovery. Log and skip it.
					logJSON("warn", "schema_fields_decrypt_failed", map[string]any{
						"error": err.Error(),
					})
					continue
				}
				rawBytes = decrypted
			}
			var decoded map[string]any
			if err := json.Unmarshal(rawBytes, &decoded); err != nil {
				logJSON("warn", "schema_fields_decode_failed", map[string]any{
					"error": err.Error(),
				})
				continue
			}
			if readRawPayload {
				if nested, ok := decoded["attrs"].(map[string]any); ok {
					attrsObj = nested
				}
			} else {
				attrsObj = decoded
			}
		case map[string]any:
			if readRawPayload {
				if nested, ok := typed["attrs"].(map[string]any); ok {
					attrsObj = nested
				}
			} else {
				attrsObj = typed
			}
		}
		if attrsObj != nil {
			collectAttrPaths(attrsObj, "attrs", 1, seen)
			if len(seen) >= schemaFieldsMaxCustomAttr {
				break
			}
		}
	}

	out := make([]string, 0, len(seen))
	for attr := range seen {
		out = append(out, attr)
	}
	slices.Sort(out)
	if len(out) > schemaFieldsMaxCustomAttr {
		out = out[:schemaFieldsMaxCustomAttr]
	}
	return out
}

func collectAttrPaths(obj map[string]any, prefix string, depth int, seen map[string]struct{}) {
	if depth > schemaFieldsMaxAttrDepth || len(seen) >= schemaFieldsMaxCustomAttr {
		return
	}
	for key, val := range obj {
		full := prefix + "." + key
		if !lqlAttrIdentifierPattern.MatchString(full) {
			continue
		}
		if nested, ok := val.(map[string]any); ok && len(nested) > 0 && depth < schemaFieldsMaxAttrDepth {
			collectAttrPaths(nested, full, depth+1, seen)
			continue
		}
		seen[full] = struct{}{}
		if len(seen) >= schemaFieldsMaxCustomAttr {
			return
		}
	}
}
