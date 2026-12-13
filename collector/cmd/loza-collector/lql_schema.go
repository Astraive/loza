package main

import (
	"sort"
	"strings"

	"github.com/astraive/loza/collector/internal/database"
)

type lqlSchemaFieldSpec struct {
	name       string
	column     string
	fieldType  string
	structured bool
}

var defaultIdentityLQLFields = []lqlSchemaFieldSpec{
	{name: "collector", fieldType: "string"},
	{name: "deployment.region", column: "region", fieldType: "string"},
	{name: "duration_ms", fieldType: "float"},
	{name: "environment", fieldType: "string"},
	{name: "event", column: "event_name", fieldType: "string"},
	{name: "event_id", fieldType: "string"},
	{name: "http.host", column: "host", fieldType: "string"},
	{name: "http.status_code", column: "http_status", fieldType: "int"},
	{name: "incident_id", fieldType: "string"},
	{name: "level", fieldType: "string"},
	{name: "method", column: "http_method", fieldType: "string"},
	{name: "outcome", fieldType: "string"},
	{name: "path", column: "http_path", fieldType: "string"},
	{name: "request_id", fieldType: "string"},
	{name: "service", fieldType: "string"},
	{name: "span_id", fieldType: "string"},
	{name: "status_code", fieldType: "int"},
	{name: "timestamp", fieldType: "timestamp"},
	{name: "trace_id", fieldType: "string"},
}

var plaintextRawLQLFields = []lqlSchemaFieldSpec{
	{name: "attrs", fieldType: "object", structured: true},
	{name: "deployment_id", fieldType: "string"},
	{name: "error.code", fieldType: "string"},
	{name: "error.message", fieldType: "string"},
	{name: "error.type", fieldType: "string"},
	{name: "event_state", fieldType: "string"},
	{name: "event_version", fieldType: "string"},
	{name: "finished_at", fieldType: "timestamp"},
	{name: "kind", fieldType: "string"},
	{name: "message", fieldType: "string"},
	{name: "release", fieldType: "string"},
	{name: "schema_version", fieldType: "string"},
	{name: "sdk_name", fieldType: "string"},
	{name: "sdk_version", fieldType: "string"},
	{name: "started_at", fieldType: "timestamp"},
	{name: "user.email", fieldType: "string"},
	{name: "user.id", fieldType: "string"},
	{name: "user_agent", fieldType: "string"},
	{name: "version", fieldType: "string"},
}

// buildCollectorLQLSchema constructs a versioned v1 LQL schema document
// matching the collector's active DuckDB table layout (withOwnershipProjections
// and ensureSchemaContext). Raw-backed fields are excluded whenever encryptRaw
// is true or store_raw is disabled.
func buildCollectorLQLSchema(cfg collectorConfig, encryptRaw bool) map[string]any {
	table := strings.TrimSpace(cfg.duckDBTable)
	if table == "" {
		table = "events"
	}

	seen := make(map[string]struct{})
	fields := make([]map[string]any, 0, len(cfg.duckDBSchema)+len(defaultIdentityLQLFields))

	if len(cfg.duckDBSchema) == 0 {
		for _, spec := range defaultIdentityLQLFields {
			seen[spec.name] = struct{}{}
			col := spec.column
			if col == "" {
				col = spec.name
			}
			fields = append(fields, map[string]any{
				"name":        spec.name,
				"field_type":  spec.fieldType,
				"nullable":    true,
				"sensitivity": "public",
				"structured":  spec.structured,
				"physical": map[string]any{
					"column":  col,
					"source":  "events",
					"storage": "projection",
				},
			})
		}
	} else {
		projectedCfg := withOwnershipProjections(cfg)
		columns := make([]string, 0, len(projectedCfg.duckDBSchema))
		for col := range projectedCfg.duckDBSchema {
			columns = append(columns, col)
		}
		sort.Strings(columns)

		for _, col := range columns {
			path := strings.TrimSpace(projectedCfg.duckDBSchema[col])
			if path == "" {
				path = col
			}
			if _, exists := seen[path]; exists {
				continue
			}
			seen[path] = struct{}{}

			sqlType := projectedCfg.duckDBColumnTypes[path]
			if sqlType == "" {
				sqlType = projectedCfg.duckDBColumnTypes[col]
			}
			fields = append(fields, map[string]any{
				"name":        path,
				"field_type":  duckDBSQLTypeToLQLFieldType(sqlType),
				"nullable":    true,
				"sensitivity": "public",
				"structured":  false,
				"physical": map[string]any{
					"column":  col,
					"source":  "events",
					"storage": "projection",
				},
			})
		}
	}

	if !encryptRaw && cfg.duckDBStoreRaw {
		rawCol := strings.TrimSpace(cfg.duckDBRawColumn)
		if rawCol == "" {
			rawCol = "raw"
		}
		for _, spec := range plaintextRawLQLFields {
			if _, exists := seen[spec.name]; exists {
				continue
			}
			seen[spec.name] = struct{}{}
			fields = append(fields, map[string]any{
				"name":        spec.name,
				"field_type":  spec.fieldType,
				"nullable":    true,
				"sensitivity": "public",
				"structured":  spec.structured,
				"physical": map[string]any{
					"column":  rawCol,
					"source":  "events",
					"storage": "raw",
				},
			})
		}
	}

	sort.Slice(fields, func(i, j int) bool {
		return fields[i]["name"].(string) < fields[j]["name"].(string)
	})

	return map[string]any{
		"schema_version": "v1",
		"sources": map[string]any{
			"events": map[string]any{
				"physical":     table,
				"row_identity": "event_id",
				"fields":       fields,
			},
		},
	}
}

func duckDBSQLTypeToLQLFieldType(sqlType string) string {
	normalized := strings.ToUpper(strings.TrimSpace(sqlType))
	if idx := strings.IndexByte(normalized, '('); idx >= 0 {
		normalized = strings.TrimSpace(normalized[:idx])
	}
	switch {
	case normalized == "INT" || normalized == "INTEGER" || normalized == "BIGINT" ||
		normalized == "SMALLINT" || normalized == "TINYINT" || normalized == "HUGEINT" ||
		normalized == "UINTEGER" || normalized == "UBIGINT" || normalized == "USMALLINT" || normalized == "UTINYINT":
		return "int"
	case normalized == "DOUBLE" || normalized == "FLOAT" || normalized == "REAL":
		return "float"
	case normalized == "DECIMAL" || normalized == "NUMERIC":
		return "decimal"
	case normalized == "BOOL" || normalized == "BOOLEAN":
		return "bool"
	case strings.HasPrefix(normalized, "TIMESTAMP") || normalized == "DATETIME":
		return "timestamp"
	case normalized == "INTERVAL":
		return "duration"
	case normalized == "JSON":
		return "object"
	default:
		return "string"
	}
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

// lqlSchemaForConnection builds a versioned LQL v1 schema document tailored to
// the active connection's backend, table name, raw column, sink projection
// columns, and (for encrypted DuckDB connections) raw decryption UDF.
func (s *collectorState) lqlSchemaForConnection(connection database.Connection) map[string]any {
	if connection == nil {
		return nil
	}
	info := connection.Metadata()
	backend := strings.ToLower(strings.TrimSpace(connection.Backend()))
	cfg := s.config()

	if backend == "duckdb" {
		for _, configured := range cfg.databaseConnections {
			if configured.name == info.Name && info.Name != "" && strings.EqualFold(configured.backend, "duckdb") {
				return buildDuckDBLQLSchema(databaseSchemaConfig(cfg, configured))
			}
		}
		if info.Table != "" && cfg.duckDBTable == "" {
			cfg.duckDBTable = info.Table
		}
		return buildDuckDBLQLSchema(cfg)
	}

	table := strings.TrimSpace(info.Table)
	rawColumn := "raw"
	var projections map[string]string
	var columnTypes map[string]string

	for _, configured := range cfg.databaseConnections {
		if configured.name == info.Name && info.Name != "" {
			if table == "" {
				table = strings.TrimSpace(configured.table)
			}
			if rc := strings.TrimSpace(configured.rawColumn); rc != "" {
				rawColumn = rc
			}
			projections = configured.schema
			columnTypes = configured.columnTypes
			break
		}
	}

	return buildLQLSchemaDocument(backend, table, rawColumn, projections, columnTypes)
}

func buildDuckDBLQLSchema(cfg collectorConfig) map[string]any {
	effective := withOwnershipProjections(cfg)
	table := strings.TrimSpace(effective.duckDBTable)
	if table == "" {
		table = "events"
	}
	rawColumn := strings.TrimSpace(effective.duckDBRawColumn)
	if rawColumn == "" {
		rawColumn = "raw"
	}

	// duckDBSchema maps physical column -> logical event field path.
	pathToColumn := make(map[string]string, len(effective.duckDBSchema))
	physCols := make([]string, 0, len(effective.duckDBSchema))
	for col := range effective.duckDBSchema {
		physCols = append(physCols, col)
	}
	sort.Strings(physCols)
	for _, physicalCol := range physCols {
		logicalPath := effective.duckDBSchema[physicalCol]
		if strings.TrimSpace(physicalCol) == "" || strings.TrimSpace(logicalPath) == "" {
			continue
		}
		pathToColumn[logicalPath] = physicalCol
	}

	seen := make(map[string]struct{}, len(lqlCanonicalLozaV1Fields)+len(pathToColumn))
	fields := make([]map[string]any, 0, len(lqlCanonicalLozaV1Fields)+len(pathToColumn))

	for _, spec := range lqlCanonicalLozaV1Fields {
		seen[spec.name] = struct{}{}
		fieldType := spec.fieldType
		structured := spec.structured

		if physicalCol, projected := pathToColumn[spec.name]; projected {
			if spec.name == collectorOwnershipColumn || spec.name == environmentOwnershipColumn {
				fieldType = "string"
				structured = false
			}
			fields = append(fields, map[string]any{
				"name":        spec.name,
				"field_type":  fieldType,
				"nullable":    spec.nullable,
				"sensitivity": spec.sensitivity,
				"structured":  structured,
				"physical": map[string]any{
					"source":  table,
					"column":  physicalCol,
					"storage": "projection",
				},
			})
			continue
		}

		if !effective.duckDBStoreRaw {
			continue
		}
		fields = append(fields, map[string]any{
			"name":        spec.name,
			"field_type":  fieldType,
			"nullable":    spec.nullable,
			"sensitivity": spec.sensitivity,
			"structured":  structured,
			"physical": map[string]any{
				"source":  table,
				"column":  rawColumn,
				"storage": "raw",
			},
		})
	}

	extraPaths := make([]string, 0)
	for logicalPath := range pathToColumn {
		if _, ok := seen[logicalPath]; !ok {
			extraPaths = append(extraPaths, logicalPath)
		}
	}
	sort.Strings(extraPaths)
	for _, logicalPath := range extraPaths {
		physicalCol := pathToColumn[logicalPath]
		fieldType := "string"
		if ct, ok := effective.duckDBColumnTypes[logicalPath]; ok {
			fieldType = lqlFieldTypeFromColumnType(ct)
		} else if ct, ok := effective.duckDBColumnTypes[physicalCol]; ok {
			fieldType = lqlFieldTypeFromColumnType(ct)
		}
		fields = append(fields, map[string]any{
			"name":        logicalPath,
			"field_type":  fieldType,
			"nullable":    true,
			"sensitivity": "public",
			"structured":  false,
			"physical": map[string]any{
				"source":  table,
				"column":  physicalCol,
				"storage": "projection",
			},
		})
	}

	source := map[string]any{
		"physical":     table,
		"row_identity": "event_id",
		"fields":       fields,
	}
	if effective.duckDBStoreRaw && encryptionEnabled(effective.storageEncryptionKey) {
		source["raw_decrypt_function"] = duckDBRawDecryptFunctionName
	}

	return map[string]any{
		"schema_version": "v1",
		"sources": map[string]any{
			"events": source,
		},
	}
}

func defaultTableForBackend(backend string) string {
	switch strings.ToLower(strings.TrimSpace(backend)) {
	case "clickhouse", "postgres", "postgresql":
		return "loza_events"
	default:
		return "events"
	}
}

func lqlFieldTypeFromColumnType(sqlType string) string {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	switch {
	case strings.Contains(upper, "BOOL"):
		return "bool"
	case strings.Contains(upper, "INT"):
		return "int"
	case strings.Contains(upper, "DOUBLE") || strings.Contains(upper, "FLOAT"):
		return "float"
	case strings.Contains(upper, "DECIMAL") || strings.Contains(upper, "NUMERIC"):
		return "decimal"
	case strings.Contains(upper, "TIMESTAMP") || strings.Contains(upper, "DATETIME"):
		return "timestamp"
	default:
		return "string"
	}
}

// buildLQLSchemaDocument creates a versioned LQL v1 schema document for the
// "events" source. projections maps physical column names to logical field
// paths (matching collector sink schema config).
func buildLQLSchemaDocument(backend, table, rawColumn string, projections map[string]string, columnTypes map[string]string) map[string]any {
	backend = strings.ToLower(strings.TrimSpace(backend))
	table = strings.TrimSpace(table)
	if table == "" {
		table = defaultTableForBackend(backend)
	}
	rawColumn = strings.TrimSpace(rawColumn)
	if rawColumn == "" {
		rawColumn = "raw"
	}

	// Invert sink projections (physical_column -> logical_path) to
	// logical_path -> physical_column in deterministic order.
	logicalToPhysical := make(map[string]string, len(projections))
	if len(projections) > 0 {
		physCols := make([]string, 0, len(projections))
		for col := range projections {
			physCols = append(physCols, col)
		}
		sort.Strings(physCols)
		for _, col := range physCols {
			phys := strings.TrimSpace(col)
			logical := strings.TrimSpace(projections[col])
			if phys != "" && logical != "" {
				logicalToPhysical[logical] = phys
			}
		}
	}

	isRawBackend := backend == "clickhouse" || backend == "postgres" || backend == "postgresql"
	seen := make(map[string]bool, len(lqlCanonicalLozaV1Fields)+len(logicalToPhysical))
	fields := make([]map[string]any, 0, len(lqlCanonicalLozaV1Fields)+len(logicalToPhysical))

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

		fields = append(fields, map[string]any{
			"name":        field.name,
			"field_type":  field.fieldType,
			"nullable":    field.nullable,
			"sensitivity": field.sensitivity,
			"structured":  field.structured,
			"physical": map[string]any{
				"source":  table,
				"column":  physCol,
				"storage": storage,
			},
		})
	}

	// Include any custom projected paths not present in the canonical catalog.
	if len(logicalToPhysical) > 0 {
		extraPaths := make([]string, 0)
		for logical := range logicalToPhysical {
			if !seen[logical] {
				extraPaths = append(extraPaths, logical)
			}
		}
		sort.Strings(extraPaths)
		for _, logical := range extraPaths {
			physCol := logicalToPhysical[logical]
			fieldType := "string"
			if ct, ok := columnTypes[logical]; ok {
				fieldType = lqlFieldTypeFromColumnType(ct)
			} else if ct, ok := columnTypes[physCol]; ok {
				fieldType = lqlFieldTypeFromColumnType(ct)
			}
			fields = append(fields, map[string]any{
				"name":        logical,
				"field_type":  fieldType,
				"nullable":    true,
				"sensitivity": "public",
				"structured":  false,
				"physical": map[string]any{
					"source":  table,
					"column":  physCol,
					"storage": "projection",
				},
			})
		}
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
	}
}
