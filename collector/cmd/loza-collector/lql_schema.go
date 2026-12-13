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
// physical table and projected fields.
type LQLSchemaSource struct {
	Physical string           `json:"physical"`
	Fields   []LQLSchemaField `json:"fields"`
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
	table := strings.TrimSpace(input.Table)
	if table == "" {
		table = defaultTableForBackend(input.Backend)
	}
	if !isSafeLQLSchemaName(table) {
		return nil, fmt.Errorf("lql schema: unsafe physical table name %q", table)
	}

	fieldsByName := make(map[string]LQLSchemaField, len(input.Schema)+2)

	// Iterate physical columns in sorted order so duplicate logical paths (if any)
	// resolve deterministically.
	physicalCols := make([]string, 0, len(input.Schema))
	for col := range input.Schema {
		physicalCols = append(physicalCols, col)
	}
	slices.Sort(physicalCols)

	for _, rawCol := range physicalCols {
		col := strings.TrimSpace(rawCol)
		path := strings.TrimSpace(input.Schema[rawCol])
		if !isValidLQLIdent(col) || !isSafeLQLSchemaName(col) {
			return nil, fmt.Errorf("lql schema: invalid physical column name %q", col)
		}
		if !isValidLQLFieldName(path) || !isSafeLQLSchemaName(path) {
			return nil, fmt.Errorf("lql schema: invalid logical field name %q", path)
		}
		sqlType := input.ColumnTypes[path]
		if sqlType == "" {
			sqlType = input.ColumnTypes[col]
		}
		fieldType := sqlTypeToLQLFieldType(sqlType)
		if _, exists := fieldsByName[path]; !exists {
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

	// Whenever raw encryption is enabled or raw storage is disabled, never emit
	// storage: "raw" field mappings. Queries referencing unprojected fields will
	// then fail cleanly at LQL compile time with diagnostics.
	_ = input.RawColumn
	_ = input.StoreRaw
	_ = input.EncryptRaw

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
