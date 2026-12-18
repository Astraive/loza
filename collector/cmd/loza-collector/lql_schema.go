package main

import (
	"fmt"
	"slices"
	"strings"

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

// LQLSchemaSource declares one logical source (such as "events") and its
// physical table, optional DuckDB raw decryption UDF, and fields.
type LQLSchemaSource struct {
	Physical           string           `json:"physical"`
	RowIdentity        string           `json:"row_identity,omitempty"`
	RawDecryptFunction string           `json:"raw_decrypt_function,omitempty"`
	Fields             []LQLSchemaField `json:"fields"`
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
	Backend            string
	Table              string
	RawColumn          string
	StoreRaw           bool
	EncryptRaw         bool
	RawDecryptFunction string
	Schema             map[string]string
	ColumnTypes        map[string]string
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
	sensitivity  string
	structured   bool
	duckDBColumn string
}

// lqlCanonicalLozaV1Fields mirrors the 85 canonical event fields declared in
// lql/schemas/loza-v1.json so connection-aware schema documents preserve the
// full canonical LOZA v1 field catalog while overriding physical table,
// column mappings, ownership projections, and DuckDB raw decryption UDF.
var lqlCanonicalLozaV1Fields = []lqlCanonicalField{
	{name: "attrs", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "checkpoints", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "collector", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "delivery_attempts", fieldType: "int", nullable: true, sensitivity: "public"},
	{name: "deployment", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "deployment.environment", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "deployment.region", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "region"},
	{name: "duration_ms", fieldType: "int", nullable: true, sensitivity: "public", duckDBColumn: "duration_ms"},
	{name: "environment", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "error.cause", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.code", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.message", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.retriable", fieldType: "bool", nullable: true, sensitivity: "public"},
	{name: "error.stack", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.type", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "errors", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "event", fieldType: "string", nullable: false, sensitivity: "public", duckDBColumn: "event_name"},
	{name: "event_id", fieldType: "string", nullable: false, sensitivity: "public", duckDBColumn: "event_id"},
	{name: "event_state", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "event_version", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "finished_at", fieldType: "timestamp", nullable: true, sensitivity: "public"},
	{name: "groups", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "http", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "http.client_ip", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.host", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "host"},
	{name: "http.method", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.path", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.route", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.status_code", fieldType: "int", nullable: true, sensitivity: "public", duckDBColumn: "http_status"},
	{name: "http.url", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.user_agent", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "incident_id", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "incident_id"},
	{name: "kind", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "level", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "level"},
	{name: "links", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "message", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "method", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "http_method"},
	{name: "organization", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "organization.id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "outcome", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "outcome"},
	{name: "parent_span_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "partial", fieldType: "bool", nullable: true, sensitivity: "public"},
	{name: "partial_reason", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "path", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "http_path"},
	{name: "pii", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "pii.classification", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "pii.redacted", fieldType: "bool", nullable: true, sensitivity: "public"},
	{name: "pii.redaction_policy", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "processes", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "redaction", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "release", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "request_id", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "request_id"},
	{name: "resource", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "route", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "sampling", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "schema_version", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "sdk", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "sdk.language", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "sdk.name", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "sdk.version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "service", fieldType: "dynamic", nullable: false, sensitivity: "public", duckDBColumn: "service"},
	{name: "service.name", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "service.version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "source", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "source.instance_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "source.sdk", fieldType: "dynamic", nullable: true, sensitivity: "public"},
	{name: "source.sdk.name", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "source.sdk.version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "span_id", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "span_id"},
	{name: "started_at", fieldType: "timestamp", nullable: true, sensitivity: "public"},
	{name: "status_code", fieldType: "int", nullable: true, sensitivity: "public", duckDBColumn: "status_code"},
	{name: "tenant", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "tenant.id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "timers", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "timestamp", fieldType: "timestamp", nullable: false, sensitivity: "public", duckDBColumn: "timestamp"},
	{name: "trace_flags", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "trace_id", fieldType: "string", nullable: true, sensitivity: "public", duckDBColumn: "trace_id"},
	{name: "user", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "user.email", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "user.id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "user.plan", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "workspace", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "workspace.id", fieldType: "string", nullable: true, sensitivity: "public"},
}

type lqlRawDecryptCapability interface {
	SupportsRawDecryptFunction() bool
}

func (s *collectorState) compilerSupportsRawDecrypt() bool {
	if s == nil || s.lqlCompiler == nil {
		return true
	}
	if capChecker, ok := s.lqlCompiler.(lqlRawDecryptCapability); ok {
		return capChecker.SupportsRawDecryptFunction()
	}
	return true
}

// buildDuckDBLQLSchema builds a versioned LQL v1 schema document for a DuckDB
// connection, including ownership projections and raw_decrypt_function when
// raw storage and encryption are active.
func buildDuckDBLQLSchema(cfg collectorConfig) (*LQLSchemaDocument, error) {
	return buildDuckDBLQLSchemaWithDecrypt(cfg, true)
}

func buildDuckDBLQLSchemaWithDecrypt(cfg collectorConfig, allowRawDecrypt bool) (*LQLSchemaDocument, error) {
	effective := withOwnershipProjections(cfg)
	rawDecryptFn := ""
	if allowRawDecrypt && effective.duckDBStoreRaw && encryptionEnabled(effective.storageEncryptionKey) {
		rawDecryptFn = duckDBRawDecryptFunctionName
	}
	return buildLQLSchemaDocument(lqlSchemaInput{
		Backend:            "duckdb",
		Table:              effective.duckDBTable,
		RawColumn:          effective.duckDBRawColumn,
		StoreRaw:           effective.duckDBStoreRaw,
		EncryptRaw:         true,
		RawDecryptFunction: rawDecryptFn,
		Schema:             effective.duckDBSchema,
		ColumnTypes:        effective.duckDBColumnTypes,
	})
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

	rawDecryptFn := strings.TrimSpace(input.RawDecryptFunction)
	if rawDecryptFn != "" && (!isValidLQLIdent(rawDecryptFn) || !isSafeLQLSchemaName(rawDecryptFn)) {
		return nil, fmt.Errorf("lql schema: invalid raw decrypt function name %q", rawDecryptFn)
	}

	// Raw-JSON mode is available when raw storage is enabled and either raw
	// payloads are unencrypted or DuckDB has a registered raw decryption UDF.
	canReadRaw := input.StoreRaw && (!input.EncryptRaw || (backend == "duckdb" && rawDecryptFn != ""))
	if canReadRaw {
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
			fieldType := field.fieldType
			structured := field.structured

			if explicitCol, ok := logicalToPhysical[field.name]; ok {
				physCol = explicitCol
				storage = "projection"
				if field.name == collectorOwnershipColumn || field.name == environmentOwnershipColumn {
					fieldType = "string"
					structured = false
				}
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
				FieldType:   fieldType,
				Nullable:    field.nullable,
				Sensitivity: "public",
				Structured:  structured,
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

		source := LQLSchemaSource{
			Physical:    table,
			RowIdentity: "event_id",
			Fields:      fields,
		}
		if backend == "duckdb" && rawDecryptFn != "" {
			source.RawDecryptFunction = rawDecryptFn
		}

		return &LQLSchemaDocument{
			SchemaVersion: lqlSchemaVersionV1,
			Sources: map[string]LQLSchemaSource{
				"events": source,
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

// lqlSchemaForConnection synthesizes the LQL v1 schema document for the
// resolved database connection so both POST /lql/query and POST /database/query
// compile against the connection's real physical table and projected columns.
func (s *collectorState) lqlSchemaForConnection(requestedName string, connection database.Connection) (*LQLSchemaDocument, error) {
	cfg := s.config()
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
		if strings.EqualFold(backend, "duckdb") {
			duckCfg := databaseSchemaConfig(cfg, configured)
			if duckCfg.duckDBTable == "" {
				duckCfg.duckDBTable = table
			}
			return buildDuckDBLQLSchemaWithDecrypt(duckCfg, s.compilerSupportsRawDecrypt())
		}
		return buildLQLSchemaDocument(lqlSchemaInput{
			Backend:     backend,
			Table:       table,
			RawColumn:   configured.rawColumn,
			StoreRaw:    configured.storeRaw,
			EncryptRaw:  true,
			Schema:      configured.schema,
			ColumnTypes: configured.columnTypes,
		})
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
	if strings.EqualFold(backend, "duckdb") {
		if cfg.duckDBTable == "" {
			cfg.duckDBTable = table
		}
		return buildDuckDBLQLSchemaWithDecrypt(cfg, s.compilerSupportsRawDecrypt())
	}
	return buildLQLSchemaDocument(lqlSchemaInput{
		Backend:     backend,
		Table:       table,
		RawColumn:   cfg.duckDBRawColumn,
		StoreRaw:    cfg.duckDBStoreRaw,
		EncryptRaw:  true,
		Schema:      cfg.duckDBSchema,
		ColumnTypes: cfg.duckDBColumnTypes,
	})
}
