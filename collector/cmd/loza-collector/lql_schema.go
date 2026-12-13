package main

import (
	"fmt"
	"slices"
	"strings"
)

const (
	lqlMaxSchemaFields  = 512
	lqlMaxSchemaNameLen = 128
)

type lqlCanonicalField struct {
	Name        string
	FieldType   string
	Nullable    bool
	Sensitivity string
	Structured  bool
}

// canonicalLQLV1Fields mirrors lql/schemas/loza-v1.json so Collector can
// synthesize a connection-specific v1 schema document without requiring an LQL
// protocol change or database table migrations.
var canonicalLQLV1Fields = []lqlCanonicalField{
	{Name: "attrs", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "checkpoints", FieldType: "array<dynamic>", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "collector", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "delivery_attempts", FieldType: "int", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "deployment", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "deployment.environment", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "deployment.region", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "duration_ms", FieldType: "int", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "environment", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "error", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "error.cause", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "error.code", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "error.message", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "error.retriable", FieldType: "bool", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "error.stack", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "error.type", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "errors", FieldType: "array<dynamic>", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "event", FieldType: "string", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "event_id", FieldType: "string", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "event_state", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "event_version", FieldType: "string", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "finished_at", FieldType: "timestamp", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "groups", FieldType: "array<dynamic>", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "http.client_ip", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.host", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.method", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.path", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.route", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.status_code", FieldType: "int", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.url", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "http.user_agent", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "incident_id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "kind", FieldType: "string", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "level", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "links", FieldType: "array<dynamic>", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "message", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "method", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "organization", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "organization.id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "outcome", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "parent_span_id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "partial", FieldType: "bool", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "partial_reason", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "path", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "pii", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "pii.classification", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "pii.redacted", FieldType: "bool", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "pii.redaction_policy", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "processes", FieldType: "array<dynamic>", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "redaction", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "release", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "request_id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "resource", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "route", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "sampling", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "schema_version", FieldType: "string", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "sdk", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "sdk.language", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "sdk.name", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "sdk.version", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "service", FieldType: "dynamic", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "service.name", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "service.version", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "source", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "source.instance_id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "source.sdk", FieldType: "dynamic", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "source.sdk.name", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "source.sdk.version", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "span_id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "started_at", FieldType: "timestamp", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "status_code", FieldType: "int", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "tenant", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "tenant.id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "timers", FieldType: "array<dynamic>", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "timestamp", FieldType: "timestamp", Nullable: false, Sensitivity: "public", Structured: false},
	{Name: "trace_flags", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "trace_id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "user", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "user.email", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "user.id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "user.plan", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "version", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
	{Name: "workspace", FieldType: "object", Nullable: true, Sensitivity: "public", Structured: true},
	{Name: "workspace.id", FieldType: "string", Nullable: true, Sensitivity: "public", Structured: false},
}

// defaultTableForBackend returns the default physical table name for a
// Collector storage backend. PostgreSQL and ClickHouse sink DDLs create
// loza_events, while DuckDB defaults to events.
func defaultTableForBackend(backend string) string {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "postgres", "postgresql", "clickhouse":
		return "loza_events"
	default:
		return "events"
	}
}

// isSafeLQLSchemaName matches lql/src/escape.rs:is_safe_schema_name.
func isSafeLQLSchemaName(name string) bool {
	if len(name) == 0 || len(name) > lqlMaxSchemaNameLen {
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

// isValidLQLIdent matches lql/src/schema.rs:is_valid_ident.
func isValidLQLIdent(value string) bool {
	if len(value) == 0 || len(value) > lqlMaxSchemaNameLen {
		return false
	}
	first := value[0]
	if !((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first == '_') {
		return false
	}
	for i := 1; i < len(value); i++ {
		b := value[i]
		if !((b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_') {
			return false
		}
	}
	return true
}

// isValidLQLFieldName matches lql/src/schema.rs:is_valid_field_name.
func isValidLQLFieldName(value string) bool {
	if !isSafeLQLSchemaName(value) {
		return false
	}
	for _, part := range strings.Split(value, ".") {
		if !isValidLQLIdent(part) {
			return false
		}
	}
	return true
}

// buildLQLSchemaDocument builds a v1 LQL schema document from explicit backend,
// table, rawColumn, projections, and columnTypes values.
func buildLQLSchemaDocument(backend, table, rawColumn string, projections map[string]string, columnTypes map[string]string) map[string]any {
	doc, err := buildConnectionLQLSchema(backend, databaseConnectionConfig{
		backend:     backend,
		table:       table,
		rawColumn:   rawColumn,
		schema:      projections,
		columnTypes: columnTypes,
	})
	if err != nil {
		return nil
	}
	return doc
}

// buildConnectionLQLSchema synthesizes a v1 LQL schema document for the given
// connection configuration. Configured schema columns are mapped with
// storage="projection"; all remaining canonical fields fall back to
// storage="raw" on rawColumn. For default PostgreSQL and ClickHouse sink tables
// (loza_events), timestamp maps to the projected ts column created by the sink DDL.
func buildConnectionLQLSchema(backend string, connCfg databaseConnectionConfig) (map[string]any, error) {
	normalizedBackend := strings.ToLower(strings.TrimSpace(backend))
	table := strings.TrimSpace(connCfg.table)
	if table == "" {
		table = defaultTableForBackend(normalizedBackend)
	}
	if !isValidLQLFieldName(table) {
		return nil, fmt.Errorf("unsafe physical table name %q", table)
	}
	rawColumn := strings.TrimSpace(connCfg.rawColumn)
	if rawColumn == "" {
		rawColumn = "raw"
	}
	if !isValidLQLIdent(rawColumn) || !isSafeLQLSchemaName(rawColumn) {
		return nil, fmt.Errorf("unsafe raw column name %q", rawColumn)
	}

	// Build logicalField -> physicalColumn projection map deterministically.
	physicalCols := make([]string, 0, len(connCfg.schema))
	for col := range connCfg.schema {
		physicalCols = append(physicalCols, col)
	}
	slices.Sort(physicalCols)

	projections := make(map[string]string, len(connCfg.schema))
	for _, rawPhysCol := range physicalCols {
		physCol := strings.TrimSpace(rawPhysCol)
		if !isValidLQLIdent(physCol) || !isSafeLQLSchemaName(physCol) {
			return nil, fmt.Errorf("unsafe projected column name %q", rawPhysCol)
		}
		logicalField := strings.TrimSpace(connCfg.schema[rawPhysCol])
		if !isValidLQLFieldName(logicalField) {
			return nil, fmt.Errorf("unsafe schema field name %q", connCfg.schema[rawPhysCol])
		}
		if _, exists := projections[logicalField]; !exists {
			projections[logicalField] = physCol
		}
	}

	isDefaultRawSinkTable := (normalizedBackend == "postgres" || normalizedBackend == "postgresql" || normalizedBackend == "clickhouse") &&
		table == defaultTableForBackend(normalizedBackend) && len(projections) == 0

	fields := make([]map[string]any, 0, len(canonicalLQLV1Fields)+len(projections))
	seen := make(map[string]struct{}, len(canonicalLQLV1Fields)+len(projections))
	for _, canonical := range canonicalLQLV1Fields {
		seen[canonical.Name] = struct{}{}
		column := rawColumn
		storage := "raw"
		if projectedCol, ok := projections[canonical.Name]; ok {
			column = projectedCol
			storage = "projection"
		} else if isDefaultRawSinkTable && canonical.Name == "timestamp" {
			column = "ts"
			storage = "projection"
		}
		fields = append(fields, map[string]any{
			"name":        canonical.Name,
			"field_type":  canonical.FieldType,
			"nullable":    canonical.Nullable,
			"sensitivity": canonical.Sensitivity,
			"structured":  canonical.Structured,
			"description": "",
			"physical": map[string]any{
				"source":  "events",
				"column":  column,
				"storage": storage,
			},
		})
	}

	// Include any custom projected fields not in the canonical Loza v1 list.
	customFields := make([]string, 0)
	for logicalField := range projections {
		if _, ok := seen[logicalField]; !ok {
			customFields = append(customFields, logicalField)
		}
	}
	slices.Sort(customFields)
	for _, logicalField := range customFields {
		physCol := projections[logicalField]
		sqlType := connCfg.columnTypes[logicalField]
		if sqlType == "" {
			sqlType = connCfg.columnTypes[physCol]
		}
		fieldType := inferLQLFieldType(sqlType)
		fields = append(fields, map[string]any{
			"name":        logicalField,
			"field_type":  fieldType,
			"nullable":    true,
			"sensitivity": "public",
			"structured":  false,
			"description": "",
			"physical": map[string]any{
				"source":  "events",
				"column":  physCol,
				"storage": "projection",
			},
		})
	}

	if len(fields) > lqlMaxSchemaFields {
		return nil, fmt.Errorf("schema has %d fields (limit %d)", len(fields), lqlMaxSchemaFields)
	}

	return map[string]any{
		"schema_version": "v1",
		"sources": map[string]any{
			"events": map[string]any{
				"physical":     table,
				"row_identity": "event_id",
				"fields":       fields,
			},
		},
	}, nil
}

func inferLQLFieldType(sqlType string) string {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	if upper == "" {
		return "dynamic"
	}
	switch {
	case strings.Contains(upper, "BOOL"):
		return "bool"
	case strings.Contains(upper, "INT"):
		return "int"
	case strings.Contains(upper, "DECIMAL") || strings.Contains(upper, "NUMERIC"):
		return "decimal"
	case strings.Contains(upper, "FLOAT") || strings.Contains(upper, "DOUBLE") || strings.Contains(upper, "REAL"):
		return "float"
	case strings.Contains(upper, "TIMESTAMP") || strings.Contains(upper, "DATETIME"):
		return "timestamp"
	case strings.Contains(upper, "JSON") || strings.Contains(upper, "MAP") || strings.Contains(upper, "STRUCT"):
		return "object"
	case strings.Contains(upper, "ARRAY"):
		return "array<dynamic>"
	case strings.Contains(upper, "CHAR") || strings.Contains(upper, "TEXT") || strings.Contains(upper, "STRING") || strings.Contains(upper, "UUID"):
		return "string"
	default:
		return "dynamic"
	}
}
