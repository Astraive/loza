package main

import (
	"sort"
	"strings"
)

type lqlSchemaFieldSpec struct {
	name       string
	fieldType  string
	structured bool
}

var defaultIdentityLQLFields = []lqlSchemaFieldSpec{
	{name: "collector", fieldType: "string"},
	{name: "duration_ms", fieldType: "float"},
	{name: "environment", fieldType: "string"},
	{name: "event", fieldType: "string"},
	{name: "event_id", fieldType: "string"},
	{name: "host", fieldType: "string"},
	{name: "incident_id", fieldType: "string"},
	{name: "level", fieldType: "string"},
	{name: "method", fieldType: "string"},
	{name: "outcome", fieldType: "string"},
	{name: "path", fieldType: "string"},
	{name: "region", fieldType: "string"},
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
			fields = append(fields, map[string]any{
				"name":        spec.name,
				"field_type":  spec.fieldType,
				"nullable":    true,
				"sensitivity": "public",
				"structured":  spec.structured,
				"physical": map[string]any{
					"column":  spec.name,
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
				"physical": table,
				"fields":   fields,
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
