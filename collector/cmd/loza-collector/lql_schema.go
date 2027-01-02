package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/astraive/loza/collector/internal/database"
)

const (
	lqlSchemaVersionV1  = "v1"
	lqlMaxSchemaFields  = 512
	lqlMaxSchemaNameLen = 128
)

// LQLSchemaDocument matches the LQL protocol v1 schema document contract
// parsed by Schema::from_document in lql/src/schema.rs.
type LQLSchemaDocument struct {
	SchemaVersion string                     `json:"schema_version"`
	Sources       map[string]LQLSchemaSource `json:"sources"`
}

// CachedLQLSchema holds an immutable compiled LQL schema document together
// with its canonical pre-marshaled JSON payload and SHA-256 digest ID.
// Callers must treat Document and RawJSON as strictly read-only after creation.
type CachedLQLSchema struct {
	Document *LQLSchemaDocument
	RawJSON  json.RawMessage
	SchemaID string
}

// newCachedLQLSchema canonically marshals doc once and computes its SHA-256
// schema_id digest.
func newCachedLQLSchema(doc *LQLSchemaDocument) (*CachedLQLSchema, error) {
	if doc == nil {
		return nil, nil
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("lql schema: marshal document: %w", err)
	}
	sum := sha256.Sum256(raw)
	return &CachedLQLSchema{
		Document: doc,
		RawJSON:  json.RawMessage(raw),
		SchemaID: hex.EncodeToString(sum[:]),
	}, nil
}

type lqlSchemaCacheKey struct {
	name    string
	backend string
	table   string
}

type lqlSchemaCache struct {
	mu      sync.RWMutex
	entries map[lqlSchemaCacheKey]*CachedLQLSchema
}

func newLQLSchemaCache() *lqlSchemaCache {
	return &lqlSchemaCache{
		entries: make(map[lqlSchemaCacheKey]*CachedLQLSchema),
	}
}

func (c *lqlSchemaCache) get(key lqlSchemaCacheKey) (*CachedLQLSchema, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()
	return entry, ok
}

func (c *lqlSchemaCache) set(key lqlSchemaCacheKey, entry *CachedLQLSchema) {
	if c == nil || entry == nil {
		return
	}
	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[lqlSchemaCacheKey]*CachedLQLSchema)
	}
	c.entries[key] = entry
	c.mu.Unlock()
}

// lqlSchemaBuildCount tracks invocations of buildLQLSchemaDocument for
// regression tests verifying zero redundant schema builds on cache hits.
var lqlSchemaBuildCount atomic.Int64

// LQLSchemaSource declares one logical source (such as "events") and its
// physical table and projected fields.
type LQLSchemaSource struct {
	Physical    string           `json:"physical"`
	RowIdentity string           `json:"row_identity,omitempty"`
	Fields      []LQLSchemaField `json:"fields"`
}

// LQLSchemaField declares one logical LQL field and its physical mapping.
type LQLSchemaField struct {
	Name        string            `json:"name"`
	FieldType   string            `json:"field_type"`
	Nullable    bool              `json:"nullable"`
	Physical    LQLSchemaPhysical `json:"physical"`
	Sensitivity string            `json:"sensitivity,omitempty"`
	Structured  bool              `json:"structured,omitempty"`
}

// LQLSchemaPhysical maps a logical field to a physical table column and storage mode.
type LQLSchemaPhysical struct {
	Source  string `json:"source,omitempty"`
	Column  string `json:"column"`
	Storage string `json:"storage"`
}

type lqlSchemaInput struct {
	Backend     string
	Table       string
	RawColumn   string
	StoreRaw    bool
	EncryptRaw  bool
	Schema      map[string]string
	ColumnTypes map[string]string
}

var defaultIdentityDuckDBSchema = map[string]string{
	"collector":   "collector",
	"duration_ms": "duration_ms",
	"environment": "environment",
	"event":       "event",
	"event_id":    "event_id",
	"host":        "host",
	"incident_id": "incident_id",
	"level":       "level",
	"method":      "method",
	"outcome":     "outcome",
	"path":        "path",
	"region":      "region",
	"request_id":  "request_id",
	"service":     "service",
	"span_id":     "span_id",
	"status_code": "status_code",
	"timestamp":   "timestamp",
	"trace_id":    "trace_id",
}

var defaultIdentityDuckDBColumnTypes = map[string]string{
	"duration_ms": "DOUBLE",
	"status_code": "INTEGER",
	"timestamp":   "TIMESTAMP",
}

// buildCollectorLQLSchema constructs a versioned v1 LQL schema document
// matching the collector's active DuckDB table layout (withOwnershipProjections
// and ensureSchemaContext). Raw-backed fields are excluded whenever encryptRaw
// is true or store_raw is disabled.
func buildCollectorLQLSchema(cfg collectorConfig, encryptRaw bool) *LQLSchemaDocument {
	schemaMap := defaultIdentityDuckDBSchema
	columnTypes := defaultIdentityDuckDBColumnTypes
	if len(cfg.duckDBSchema) > 0 {
		projectedCfg := withOwnershipProjections(cfg)
		schemaMap = projectedCfg.duckDBSchema
		columnTypes = projectedCfg.duckDBColumnTypes
	}
	doc, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:     "duckdb",
		Table:       cfg.duckDBTable,
		RawColumn:   cfg.duckDBRawColumn,
		StoreRaw:    cfg.duckDBStoreRaw,
		EncryptRaw:  encryptRaw,
		Schema:      schemaMap,
		ColumnTypes: columnTypes,
	})
	if err != nil {
		return nil
	}
	return doc
}

type lqlCanonicalField struct {
	name         string
	fieldType    string
	nullable     bool
	structured   bool
	duckDBColumn string
}

// lqlCanonicalLozaV1Fields mirrors lql/schemas/loza-v1.json so unencrypted
// raw-JSON connections preserve the full canonical LOZA v1 field catalog while
// overriding physical table and column mappings for the active connection.
var lqlCanonicalLozaV1Fields = []lqlCanonicalField{
	{name: "attrs", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "checkpoints", fieldType: "array<dynamic>", nullable: true, structured: false, duckDBColumn: ""},
	{name: "collector", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "delivery_attempts", fieldType: "int", nullable: true, structured: false, duckDBColumn: ""},
	{name: "deployment", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "deployment.environment", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "deployment.region", fieldType: "string", nullable: true, structured: false, duckDBColumn: "region"},
	{name: "duration_ms", fieldType: "int", nullable: true, structured: false, duckDBColumn: "duration_ms"},
	{name: "environment", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "error", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "error.cause", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "error.code", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "error.message", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "error.retriable", fieldType: "bool", nullable: true, structured: false, duckDBColumn: ""},
	{name: "error.stack", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "error.type", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "errors", fieldType: "array<dynamic>", nullable: true, structured: false, duckDBColumn: ""},
	{name: "event", fieldType: "string", nullable: false, structured: false, duckDBColumn: "event_name"},
	{name: "event_id", fieldType: "string", nullable: false, structured: false, duckDBColumn: "event_id"},
	{name: "event_state", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "event_version", fieldType: "string", nullable: false, structured: false, duckDBColumn: ""},
	{name: "finished_at", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "groups", fieldType: "array<dynamic>", nullable: true, structured: false, duckDBColumn: ""},
	{name: "http", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "http.client_ip", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "http.host", fieldType: "string", nullable: true, structured: false, duckDBColumn: "host"},
	{name: "http.method", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "http.path", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "http.route", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "http.status_code", fieldType: "int", nullable: true, structured: false, duckDBColumn: "http_status"},
	{name: "http.url", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "http.user_agent", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "incident_id", fieldType: "string", nullable: true, structured: false, duckDBColumn: "incident_id"},
	{name: "kind", fieldType: "string", nullable: false, structured: false, duckDBColumn: ""},
	{name: "level", fieldType: "string", nullable: true, structured: false, duckDBColumn: "level"},
	{name: "links", fieldType: "array<dynamic>", nullable: true, structured: false, duckDBColumn: ""},
	{name: "message", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "method", fieldType: "string", nullable: true, structured: false, duckDBColumn: "http_method"},
	{name: "organization", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "organization.id", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "outcome", fieldType: "string", nullable: true, structured: false, duckDBColumn: "outcome"},
	{name: "partial", fieldType: "bool", nullable: true, structured: false, duckDBColumn: ""},
	{name: "partial_reason", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "path", fieldType: "string", nullable: true, structured: false, duckDBColumn: "http_path"},
	{name: "pii", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "pii.classification", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "pii.redacted", fieldType: "bool", nullable: true, structured: false, duckDBColumn: ""},
	{name: "pii.redaction_policy", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "processes", fieldType: "array<dynamic>", nullable: true, structured: false, duckDBColumn: ""},
	{name: "redaction", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "release", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "request_id", fieldType: "string", nullable: true, structured: false, duckDBColumn: "request_id"},
	{name: "resource", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "route", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "sampling", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "schema_version", fieldType: "string", nullable: false, structured: false, duckDBColumn: ""},
	{name: "sdk", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "sdk.language", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "sdk.name", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "sdk.version", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "service", fieldType: "dynamic", nullable: false, structured: false, duckDBColumn: "service"},
	{name: "source", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "source.instance_id", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "source.sdk", fieldType: "dynamic", nullable: true, structured: false, duckDBColumn: ""},
	{name: "span_id", fieldType: "string", nullable: true, structured: false, duckDBColumn: "span_id"},
	{name: "started_at", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "status_code", fieldType: "int", nullable: true, structured: false, duckDBColumn: "status_code"},
	{name: "tenant", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "tenant.id", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "timers", fieldType: "array<dynamic>", nullable: true, structured: false, duckDBColumn: ""},
	{name: "timestamp", fieldType: "string", nullable: false, structured: false, duckDBColumn: "timestamp"},
	{name: "trace_flags", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "trace_id", fieldType: "string", nullable: true, structured: false, duckDBColumn: "trace_id"},
	{name: "user", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "user.email", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "user.id", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "user.plan", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "version", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
	{name: "workspace", fieldType: "object", nullable: true, structured: true, duckDBColumn: ""},
	{name: "workspace.id", fieldType: "string", nullable: true, structured: false, duckDBColumn: ""},
}

// defaultTableForBackend returns the physical table name used when a connection
// omits an explicit table override. PostgreSQL and ClickHouse sinks default to
// "loza_events"; DuckDB defaults to "events".
func defaultTableForBackend(backend string) string {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "postgres", "postgresql", "clickhouse":
		return "loza_events"
	default:
		return "events"
	}
}

// isSafeLQLSchemaName mirrors lql/src/escape.rs:is_safe_schema_name.
func isSafeLQLSchemaName(name string) bool {
	if name == "" || len(name) > lqlMaxSchemaNameLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		isAlphaNum := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
		if !isAlphaNum && b != '_' && b != '.' {
			return false
		}
	}
	return true
}

// isValidLQLIdent mirrors lql/src/schema.rs:is_valid_ident.
func isValidLQLIdent(value string) bool {
	if value == "" {
		return false
	}
	for i := 0; i < len(value); i++ {
		b := value[i]
		isAlpha := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
		isDigit := b >= '0' && b <= '9'
		if i == 0 {
			if !isAlpha && b != '_' {
				return false
			}
			continue
		}
		if !isAlpha && !isDigit && b != '_' {
			return false
		}
	}
	return true
}

// isValidLQLFieldName mirrors lql/src/schema.rs:is_valid_field_name.
func isValidLQLFieldName(value string) bool {
	if value == "" {
		return false
	}
	for _, segment := range strings.Split(value, ".") {
		if !isValidLQLIdent(segment) {
			return false
		}
	}
	return true
}

// sqlTypeToLQLFieldType maps a SQL column type declaration (from column_types)
// to one of the field_type names accepted by lql/src/schema.rs:parse_field_type.
func sqlTypeToLQLFieldType(sqlType string) string {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	if upper == "" {
		return "string"
	}
	for strings.HasPrefix(upper, "NULLABLE(") && strings.HasSuffix(upper, ")") {
		upper = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(upper, "NULLABLE("), ")"))
	}
	if strings.HasSuffix(upper, "[]") || strings.HasPrefix(upper, "ARRAY") || strings.HasPrefix(upper, "LIST") {
		return "array"
	}
	if idx := strings.IndexByte(upper, '('); idx > 0 {
		upper = strings.TrimSpace(upper[:idx])
	}
	switch {
	case strings.Contains(upper, "TIMESTAMP") || upper == "DATE" || strings.HasPrefix(upper, "DATETIME"):
		return "timestamp"
	case strings.Contains(upper, "BOOL"):
		return "bool"
	case strings.Contains(upper, "DECIMAL") || strings.Contains(upper, "NUMERIC"):
		return "decimal"
	case upper == "DOUBLE" || upper == "DOUBLE PRECISION" || upper == "REAL" || strings.HasPrefix(upper, "FLOAT"):
		return "float"
	case strings.Contains(upper, "INT") || strings.Contains(upper, "SERIAL"):
		return "int"
	case upper == "INTERVAL" || upper == "DURATION":
		return "duration"
	case upper == "JSON" || upper == "JSONB" || strings.HasPrefix(upper, "MAP") || strings.HasPrefix(upper, "STRUCT") || upper == "OBJECT":
		return "object"
	default:
		return "string"
	}
}

func buildLQLSchemaDocument(input lqlSchemaInput) (*LQLSchemaDocument, error) {
	lqlSchemaBuildCount.Add(1)
	backend := strings.ToLower(strings.TrimSpace(input.Backend))
	table := strings.TrimSpace(input.Table)
	if table == "" {
		table = defaultTableForBackend(backend)
	}
	if !isSafeLQLSchemaName(table) {
		return nil, fmt.Errorf("lql schema: unsafe physical table name %q", table)
	}

	// Iterate physical columns in sorted order so duplicate logical paths (if any)
	// resolve deterministically, and validate every configured mapping.
	physicalCols := make([]string, 0, len(input.Schema))
	for col := range input.Schema {
		physicalCols = append(physicalCols, col)
	}
	slices.Sort(physicalCols)

	logicalToPhysical := make(map[string]string, len(input.Schema))
	for _, rawCol := range physicalCols {
		col := strings.TrimSpace(rawCol)
		path := strings.TrimSpace(input.Schema[rawCol])
		if !isValidLQLIdent(col) || !isSafeLQLSchemaName(col) {
			return nil, fmt.Errorf("lql schema: invalid physical column name %q", col)
		}
		if !isValidLQLFieldName(path) || !isSafeLQLSchemaName(path) {
			return nil, fmt.Errorf("lql schema: invalid logical field name %q", path)
		}
		if _, exists := logicalToPhysical[path]; !exists {
			logicalToPhysical[path] = col
		}
	}

	// Unencrypted raw-JSON mode (e.g. raw PostgreSQL/ClickHouse tables storing
	// plaintext JSON in the raw column): expose the canonical LOZA v1 catalog
	// with explicit sink projections overriding storage to "projection".
	if input.StoreRaw && !input.EncryptRaw {
		rawColumn := strings.TrimSpace(input.RawColumn)
		if rawColumn == "" {
			rawColumn = "raw"
		}
		if !isValidLQLIdent(rawColumn) || !isSafeLQLSchemaName(rawColumn) {
			return nil, fmt.Errorf("lql schema: invalid raw column name %q", rawColumn)
		}

		isRawBackend := backend == "clickhouse" || backend == "postgres" || backend == "postgresql"
		seen := make(map[string]bool, len(lqlCanonicalLozaV1Fields)+len(logicalToPhysical))
		fields := make([]LQLSchemaField, 0, len(lqlCanonicalLozaV1Fields)+len(logicalToPhysical))

		for _, field := range lqlCanonicalLozaV1Fields {
			seen[field.name] = true
			physCol := rawColumn
			storage := "raw"

			if explicitCol, ok := logicalToPhysical[field.name]; ok {
				physCol = explicitCol
				storage = "projection"
			} else if isRawBackend {
				if field.name == "timestamp" {
					physCol = "ts"
					storage = "projection"
				}
			} else if len(logicalToPhysical) == 0 && field.duckDBColumn != "" {
				physCol = field.duckDBColumn
				storage = "projection"
			}

			fields = append(fields, LQLSchemaField{
				Name:        field.name,
				FieldType:   field.fieldType,
				Nullable:    field.nullable,
				Sensitivity: "public",
				Structured:  field.structured,
				Physical: LQLSchemaPhysical{
					Source:  table,
					Column:  physCol,
					Storage: storage,
				},
			})
		}

		extraPaths := make([]string, 0)
		for logical := range logicalToPhysical {
			if !seen[logical] {
				extraPaths = append(extraPaths, logical)
			}
		}
		slices.Sort(extraPaths)
		for _, logical := range extraPaths {
			physCol := logicalToPhysical[logical]
			sqlType := input.ColumnTypes[logical]
			if sqlType == "" {
				sqlType = input.ColumnTypes[physCol]
			}
			fieldType := sqlTypeToLQLFieldType(sqlType)
			fields = append(fields, LQLSchemaField{
				Name:        logical,
				FieldType:   fieldType,
				Nullable:    true,
				Sensitivity: "public",
				Structured:  fieldType == "object",
				Physical: LQLSchemaPhysical{
					Source:  table,
					Column:  physCol,
					Storage: "projection",
				},
			})
		}

		if len(fields) > lqlMaxSchemaFields {
			return nil, fmt.Errorf("lql schema: field count %d exceeds limit %d", len(fields), lqlMaxSchemaFields)
		}

		return &LQLSchemaDocument{
			SchemaVersion: lqlSchemaVersionV1,
			Sources: map[string]LQLSchemaSource{
				"events": {
					Physical:    table,
					RowIdentity: "event_id",
					Fields:      fields,
				},
			},
		}, nil
	}

	// Whenever raw encryption is enabled or raw storage is disabled, never emit
	// storage: "raw" field mappings. Queries referencing unprojected fields will
	// then fail cleanly at LQL compile time with diagnostics.
	fieldsByName := make(map[string]LQLSchemaField, len(logicalToPhysical)+2)
	for path, col := range logicalToPhysical {
		sqlType := input.ColumnTypes[path]
		if sqlType == "" {
			sqlType = input.ColumnTypes[col]
		}
		fieldType := sqlTypeToLQLFieldType(sqlType)
		fieldsByName[path] = LQLSchemaField{
			Name:      path,
			FieldType: fieldType,
			Nullable:  true,
			Physical: LQLSchemaPhysical{
				Source:  table,
				Column:  col,
				Storage: "projection",
			},
			Sensitivity: "public",
			Structured:  fieldType == "object",
		}
	}

	// Ownership columns are always projected physical columns so scope predicates
	// never fall back to reading the raw column.
	for _, ownershipCol := range []string{collectorOwnershipColumn, environmentOwnershipColumn} {
		fieldsByName[ownershipCol] = LQLSchemaField{
			Name:      ownershipCol,
			FieldType: "string",
			Nullable:  true,
			Physical: LQLSchemaPhysical{
				Source:  table,
				Column:  ownershipCol,
				Storage: "projection",
			},
			Sensitivity: "public",
		}
	}

	if len(fieldsByName) > lqlMaxSchemaFields {
		return nil, fmt.Errorf("lql schema: field count %d exceeds limit %d", len(fieldsByName), lqlMaxSchemaFields)
	}

	fields := make([]LQLSchemaField, 0, len(fieldsByName))
	for _, field := range fieldsByName {
		fields = append(fields, field)
	}
	slices.SortFunc(fields, func(a, b LQLSchemaField) int {
		return strings.Compare(a.Name, b.Name)
	})

	return &LQLSchemaDocument{
		SchemaVersion: lqlSchemaVersionV1,
		Sources: map[string]LQLSchemaSource{
			"events": {
				Physical: table,
				Fields:   fields,
			},
		},
	}, nil
}

// lqlSchemaForConnection synthesizes or retrieves the cached LQL v1 schema
// document for the resolved database connection so both POST /lql/query and
// POST /database/query compile against the connection's real physical table
// and projected columns.
func (s *collectorState) lqlSchemaForConnection(requestedName string, connection database.Connection) (*LQLSchemaDocument, error) {
	cached, err := s.lqlCachedSchemaForConnection(requestedName, connection)
	if err != nil {
		return nil, err
	}
	if cached == nil {
		return nil, nil
	}
	return cached.Document, nil
}

// lqlCachedSchemaForConnection returns the immutable cached schema entry
// (document, pre-marshaled JSON, and SHA-256 schema_id) for the active config
// snapshot and resolved database connection.
func (s *collectorState) lqlCachedSchemaForConnection(requestedName string, connection database.Connection) (*CachedLQLSchema, error) {
	cfg := s.config()
	cache := cfg.lqlSchemaCache
	if cache == nil {
		s.cfgMu.Lock()
		if s.cfg.lqlSchemaCache == nil {
			s.cfg.lqlSchemaCache = newLQLSchemaCache()
		}
		cache = s.cfg.lqlSchemaCache
		cfg = s.cfg
		s.cfgMu.Unlock()
	}

	name := strings.TrimSpace(requestedName)
	if name == "" && cfg.storageConnection != "" {
		name = cfg.storageConnection
	}
	if name == "" && connection != nil {
		name = strings.TrimSpace(connection.Metadata().Name)
	}

	for _, configured := range cfg.databaseConnections {
		if configured.name != name {
			continue
		}
		backend := strings.TrimSpace(configured.backend)
		if backend == "" && connection != nil {
			backend = connection.Backend()
		}
		table := strings.TrimSpace(configured.table)
		if table == "" && connection != nil {
			table = strings.TrimSpace(connection.Metadata().Table)
		}
		key := lqlSchemaCacheKey{name: name, backend: backend, table: table}
		if cached, ok := cache.get(key); ok {
			return cached, nil
		}
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:     backend,
			Table:       table,
			RawColumn:   configured.rawColumn,
			StoreRaw:    configured.storeRaw,
			EncryptRaw:  true,
			Schema:      configured.schema,
			ColumnTypes: configured.columnTypes,
		})
		if err != nil {
			return nil, err
		}
		cached, err := newCachedLQLSchema(doc)
		if err != nil {
			return nil, err
		}
		cache.set(key, cached)
		return cached, nil
	}

	backend := "duckdb"
	table := strings.TrimSpace(cfg.duckDBTable)
	if connection != nil {
		if b := strings.TrimSpace(connection.Backend()); b != "" {
			backend = b
		}
		if table == "" {
			table = strings.TrimSpace(connection.Metadata().Table)
		}
	}
	key := lqlSchemaCacheKey{name: name, backend: backend, table: table}
	if cached, ok := cache.get(key); ok {
		return cached, nil
	}
	doc, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:     backend,
		Table:       table,
		RawColumn:   cfg.duckDBRawColumn,
		StoreRaw:    cfg.duckDBStoreRaw,
		EncryptRaw:  true,
		Schema:      cfg.duckDBSchema,
		ColumnTypes: cfg.duckDBColumnTypes,
	})
	if err != nil {
		return nil, err
	}
	cached, err := newCachedLQLSchema(doc)
	if err != nil {
		return nil, err
	}
	cache.set(key, cached)
	return cached, nil
}
