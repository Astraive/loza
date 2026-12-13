package main

import (
	"sort"
	"strings"

	"github.com/astraive/loza/collector/internal/database"
)

type lqlCanonicalFieldSpec struct {
	name        string
	fieldType   string
	nullable    bool
	sensitivity string
	structured  bool
}

// canonicalLozaV1SchemaFields mirrors the 85 canonical event fields declared in
// lql/schemas/loza-v1.json so Collector can serialize its active physical DuckDB
// table layout (including projected ownership columns and raw decryption UDF)
// into the LQL compile RPC schema document.
var canonicalLozaV1SchemaFields = []lqlCanonicalFieldSpec{
	{name: "attrs", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "checkpoints", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "collector", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "delivery_attempts", fieldType: "int", nullable: true, sensitivity: "public"},
	{name: "deployment", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "deployment.environment", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "deployment.region", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "duration_ms", fieldType: "int", nullable: true, sensitivity: "public"},
	{name: "environment", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "error.cause", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.code", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.message", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.retriable", fieldType: "bool", nullable: true, sensitivity: "public"},
	{name: "error.stack", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "error.type", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "errors", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "event", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "event_id", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "event_state", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "event_version", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "finished_at", fieldType: "timestamp", nullable: true, sensitivity: "public"},
	{name: "groups", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "http", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "http.client_ip", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.host", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.method", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.path", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.route", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.status_code", fieldType: "int", nullable: true, sensitivity: "public"},
	{name: "http.url", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "http.user_agent", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "incident_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "kind", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "level", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "links", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "message", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "method", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "organization", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "organization.id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "outcome", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "parent_span_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "partial", fieldType: "bool", nullable: true, sensitivity: "public"},
	{name: "partial_reason", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "path", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "pii", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "pii.classification", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "pii.redacted", fieldType: "bool", nullable: true, sensitivity: "public"},
	{name: "pii.redaction_policy", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "processes", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "redaction", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "release", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "request_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "resource", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "route", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "sampling", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "schema_version", fieldType: "string", nullable: false, sensitivity: "public"},
	{name: "sdk", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "sdk.language", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "sdk.name", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "sdk.version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "service", fieldType: "dynamic", nullable: false, sensitivity: "public"},
	{name: "service.name", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "service.version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "source", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "source.instance_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "source.sdk", fieldType: "dynamic", nullable: true, sensitivity: "public"},
	{name: "source.sdk.name", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "source.sdk.version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "span_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "started_at", fieldType: "timestamp", nullable: true, sensitivity: "public"},
	{name: "status_code", fieldType: "int", nullable: true, sensitivity: "public"},
	{name: "tenant", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "tenant.id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "timers", fieldType: "array<dynamic>", nullable: true, sensitivity: "public"},
	{name: "timestamp", fieldType: "timestamp", nullable: false, sensitivity: "public"},
	{name: "trace_flags", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "trace_id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "user", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "user.email", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "user.id", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "user.plan", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "version", fieldType: "string", nullable: true, sensitivity: "public"},
	{name: "workspace", fieldType: "object", nullable: true, sensitivity: "public", structured: true},
	{name: "workspace.id", fieldType: "string", nullable: true, sensitivity: "public"},
}

func (s *collectorState) lqlSchemaForConnection(connection database.Connection) map[string]any {
	if connection == nil || !strings.EqualFold(connection.Backend(), "duckdb") {
		return nil
	}
	cfg := s.config()
	meta := connection.Metadata()
	for _, configured := range cfg.databaseConnections {
		if configured.name == meta.Name && strings.EqualFold(configured.backend, "duckdb") {
			return buildDuckDBLQLSchema(databaseSchemaConfig(cfg, configured))
		}
	}
	if meta.Table != "" && cfg.duckDBTable == "" {
		cfg.duckDBTable = meta.Table
	}
	return buildDuckDBLQLSchema(cfg)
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
	for physicalCol, logicalPath := range effective.duckDBSchema {
		if strings.TrimSpace(physicalCol) == "" || strings.TrimSpace(logicalPath) == "" {
			continue
		}
		pathToColumn[logicalPath] = physicalCol
	}

	seen := make(map[string]struct{}, len(canonicalLozaV1SchemaFields)+len(pathToColumn))
	fields := make([]map[string]any, 0, len(canonicalLozaV1SchemaFields)+len(pathToColumn))

	for _, spec := range canonicalLozaV1SchemaFields {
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
		fields = append(fields, map[string]any{
			"name":        logicalPath,
			"field_type":  duckDBColumnTypeToLQLFieldType(effective.duckDBColumnTypes[logicalPath]),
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
	if effective.duckDBStoreRaw && strings.TrimSpace(effective.storageEncryptionKey) != "" {
		source["raw_decrypt_function"] = duckDBRawDecryptFunctionName
	}

	return map[string]any{
		"schema_version": "v1",
		"sources": map[string]any{
			"events": source,
		},
	}
}

func duckDBColumnTypeToLQLFieldType(sqlType string) string {
	switch strings.ToUpper(strings.TrimSpace(sqlType)) {
	case "INTEGER", "INT", "BIGINT", "SMALLINT", "TINYINT":
		return "int"
	case "DOUBLE", "FLOAT", "REAL":
		return "float"
	case "BOOLEAN", "BOOL":
		return "bool"
	case "TIMESTAMP", "TIMESTAMPTZ":
		return "timestamp"
	default:
		return "string"
	}
}
