package main

import (
	"regexp"
	"sort"
	"strings"

	"github.com/astraive/loza/collector/internal/database"
)

// LQLSchemaDocument matches the schema_version "v1" contract accepted by
// lql::schema::Schema::from_document (lql/src/schema.rs).
type LQLSchemaDocument struct {
	SchemaVersion string                     `json:"schema_version"`
	Sources       map[string]LQLSchemaSource `json:"sources"`
}

type LQLSchemaSource struct {
	Physical    string           `json:"physical"`
	RowIdentity string           `json:"row_identity,omitempty"`
	Fields      []LQLSchemaField `json:"fields"`
}

type LQLSchemaField struct {
	Name        string            `json:"name"`
	FieldType   string            `json:"field_type"`
	Nullable    bool              `json:"nullable"`
	Physical    LQLSchemaPhysical `json:"physical"`
	Sensitivity string            `json:"sensitivity"`
	Structured  bool              `json:"structured"`
	Description string            `json:"description"`
}

type LQLSchemaPhysical struct {
	Column  string `json:"column"`
	Source  string `json:"source"`
	Storage string `json:"storage"`
}

type canonicalLQLFieldSpec struct {
	name       string
	fieldType  string
	nullable   bool
	structured bool
}

var (
	lqlSchemaIdentPattern     = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	lqlSchemaFieldNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)
)

// canonicalLQLFields mirrors lql/schemas/loza-v1.json while typing collector
// as "string" so server-owned LQLScope filters type-check across all backends.
var canonicalLQLFields = []canonicalLQLFieldSpec{
	{name: "attrs", fieldType: "object", nullable: true, structured: true},
	{name: "checkpoints", fieldType: "array<dynamic>", nullable: true},
	{name: "collector", fieldType: "string", nullable: true},
	{name: "delivery_attempts", fieldType: "int", nullable: true},
	{name: "deployment", fieldType: "object", nullable: true, structured: true},
	{name: "deployment.environment", fieldType: "string", nullable: true},
	{name: "deployment.region", fieldType: "string", nullable: true},
	{name: "duration_ms", fieldType: "int", nullable: true},
	{name: "environment", fieldType: "string", nullable: true},
	{name: "error", fieldType: "object", nullable: true, structured: true},
	{name: "error.cause", fieldType: "string", nullable: true},
	{name: "error.code", fieldType: "string", nullable: true},
	{name: "error.message", fieldType: "string", nullable: true},
	{name: "error.retriable", fieldType: "bool", nullable: true},
	{name: "error.stack", fieldType: "string", nullable: true},
	{name: "error.type", fieldType: "string", nullable: true},
	{name: "errors", fieldType: "array<dynamic>", nullable: true},
	{name: "event", fieldType: "string", nullable: false},
	{name: "event_id", fieldType: "string", nullable: false},
	{name: "event_state", fieldType: "string", nullable: true},
	{name: "event_version", fieldType: "string", nullable: false},
	{name: "finished_at", fieldType: "timestamp", nullable: true},
	{name: "groups", fieldType: "array<dynamic>", nullable: true},
	{name: "http", fieldType: "object", nullable: true, structured: true},
	{name: "http.client_ip", fieldType: "string", nullable: true},
	{name: "http.host", fieldType: "string", nullable: true},
	{name: "http.method", fieldType: "string", nullable: true},
	{name: "http.path", fieldType: "string", nullable: true},
	{name: "http.route", fieldType: "string", nullable: true},
	{name: "http.status_code", fieldType: "int", nullable: true},
	{name: "http.url", fieldType: "string", nullable: true},
	{name: "http.user_agent", fieldType: "string", nullable: true},
	{name: "incident_id", fieldType: "string", nullable: true},
	{name: "kind", fieldType: "string", nullable: false},
	{name: "level", fieldType: "string", nullable: true},
	{name: "links", fieldType: "array<dynamic>", nullable: true},
	{name: "message", fieldType: "string", nullable: true},
	{name: "method", fieldType: "string", nullable: true},
	{name: "organization", fieldType: "object", nullable: true, structured: true},
	{name: "organization.id", fieldType: "string", nullable: true},
	{name: "outcome", fieldType: "string", nullable: true},
	{name: "parent_span_id", fieldType: "string", nullable: true},
	{name: "partial", fieldType: "bool", nullable: true},
	{name: "partial_reason", fieldType: "string", nullable: true},
	{name: "path", fieldType: "string", nullable: true},
	{name: "pii", fieldType: "object", nullable: true, structured: true},
	{name: "pii.classification", fieldType: "string", nullable: true},
	{name: "pii.redacted", fieldType: "bool", nullable: true},
	{name: "pii.redaction_policy", fieldType: "string", nullable: true},
	{name: "processes", fieldType: "array<dynamic>", nullable: true},
	{name: "redaction", fieldType: "object", nullable: true, structured: true},
	{name: "release", fieldType: "string", nullable: true},
	{name: "request_id", fieldType: "string", nullable: true},
	{name: "resource", fieldType: "object", nullable: true, structured: true},
	{name: "route", fieldType: "string", nullable: true},
	{name: "sampling", fieldType: "object", nullable: true, structured: true},
	{name: "schema_version", fieldType: "string", nullable: false},
	{name: "sdk", fieldType: "object", nullable: true, structured: true},
	{name: "sdk.language", fieldType: "string", nullable: true},
	{name: "sdk.name", fieldType: "string", nullable: true},
	{name: "sdk.version", fieldType: "string", nullable: true},
	{name: "service", fieldType: "dynamic", nullable: false},
	{name: "service.name", fieldType: "string", nullable: true},
	{name: "service.version", fieldType: "string", nullable: true},
	{name: "source", fieldType: "object", nullable: true, structured: true},
	{name: "source.instance_id", fieldType: "string", nullable: true},
	{name: "source.sdk", fieldType: "dynamic", nullable: true},
	{name: "source.sdk.name", fieldType: "string", nullable: true},
	{name: "source.sdk.version", fieldType: "string", nullable: true},
	{name: "span_id", fieldType: "string", nullable: true},
	{name: "started_at", fieldType: "timestamp", nullable: true},
	{name: "status_code", fieldType: "int", nullable: true},
	{name: "tenant", fieldType: "object", nullable: true, structured: true},
	{name: "tenant.id", fieldType: "string", nullable: true},
	{name: "timers", fieldType: "array<dynamic>", nullable: true},
	{name: "timestamp", fieldType: "timestamp", nullable: false},
	{name: "trace_flags", fieldType: "string", nullable: true},
	{name: "trace_id", fieldType: "string", nullable: true},
	{name: "user", fieldType: "object", nullable: true, structured: true},
	{name: "user.email", fieldType: "string", nullable: true},
	{name: "user.id", fieldType: "string", nullable: true},
	{name: "user.plan", fieldType: "string", nullable: true},
	{name: "version", fieldType: "string", nullable: true},
	{name: "workspace", fieldType: "object", nullable: true, structured: true},
	{name: "workspace.id", fieldType: "string", nullable: true},
}

var canonicalLQLFieldsByName = func() map[string]canonicalLQLFieldSpec {
	out := make(map[string]canonicalLQLFieldSpec, len(canonicalLQLFields))
	for _, field := range canonicalLQLFields {
		out[field.name] = field
	}
	return out
}()

func (s *collectorState) activeLQLSchema(connection database.Connection) *LQLSchemaDocument {
	if s == nil || connection == nil {
		return nil
	}
	return buildActiveLQLSchema(s.config(), connection)
}

func buildActiveLQLSchema(cfg collectorConfig, connection database.Connection) *LQLSchemaDocument {
	if connection == nil {
		return nil
	}
	meta := connection.Metadata()
	backend := strings.ToLower(strings.TrimSpace(connection.Backend()))
	if backend == "postgresql" {
		backend = "postgres"
	}
	encryptRaw := encryptionEnabled(cfg.storageEncryptionKey)

	var (
		namedCfg *databaseConnectionConfig
		name     = strings.TrimSpace(meta.Name)
	)
	for i := range cfg.databaseConnections {
		if cfg.databaseConnections[i].name == name && name != "" {
			namedCfg = &cfg.databaseConnections[i]
			break
		}
	}

	switch backend {
	case "duckdb":
		duckCfg := cfg
		if namedCfg != nil {
			duckCfg = databaseSchemaConfig(cfg, *namedCfg)
		}
		duckCfg = withOwnershipProjections(duckCfg)
		table := strings.TrimSpace(duckCfg.duckDBTable)
		if table == "" {
			table = strings.TrimSpace(meta.Table)
		}
		if table == "" {
			table = "events"
		}
		rawColumn := strings.TrimSpace(duckCfg.duckDBRawColumn)
		if rawColumn == "" {
			rawColumn = "raw"
		}
		includeRaw := duckCfg.duckDBStoreRaw && !encryptRaw
		return buildLQLSchemaDocument(table, rawColumn, duckCfg.duckDBSchema, duckCfg.duckDBColumnTypes, includeRaw)

	case "postgres", "clickhouse":
		table := ""
		rawColumn := ""
		var (
			projections map[string]string
			columnTypes map[string]string
			rawActive   = true
		)
		if namedCfg != nil {
			table = strings.TrimSpace(namedCfg.table)
			rawColumn = strings.TrimSpace(namedCfg.rawColumn)
			projections = namedCfg.schema
			columnTypes = namedCfg.columnTypes
			if len(projections) > 0 {
				rawActive = namedCfg.storeRaw
			}
		}
		if table == "" {
			table = strings.TrimSpace(meta.Table)
		}
		if table == "" {
			table = "loza_events"
		}
		if rawColumn == "" {
			rawColumn = "raw"
		}
		includeRaw := rawActive && !encryptRaw
		return buildLQLSchemaDocument(table, rawColumn, projections, columnTypes, includeRaw)

	default:
		table := strings.TrimSpace(meta.Table)
		if table == "" {
			table = "events"
		}
		return buildLQLSchemaDocument(table, "raw", nil, nil, !encryptRaw)
	}
}

func buildLQLSchemaDocument(
	table string,
	rawColumn string,
	projections map[string]string,
	columnTypes map[string]string,
	includeRaw bool,
) *LQLSchemaDocument {
	projectedByLogical := make(map[string]string, len(projections))
	physicalCols := make([]string, 0, len(projections))
	for physicalCol := range projections {
		physicalCols = append(physicalCols, physicalCol)
	}
	sort.Strings(physicalCols)
	for _, physicalCol := range physicalCols {
		logicalPath := strings.TrimSpace(projections[physicalCol])
		phys := strings.TrimSpace(physicalCol)
		if !lqlSchemaIdentPattern.MatchString(phys) || !lqlSchemaFieldNamePattern.MatchString(logicalPath) {
			continue
		}
		if _, exists := projectedByLogical[logicalPath]; !exists {
			projectedByLogical[logicalPath] = phys
		}
	}

	fields := make([]LQLSchemaField, 0, len(canonicalLQLFields)+len(projectedByLogical))
	declared := make(map[string]struct{}, len(canonicalLQLFields)+len(projectedByLogical))

	for _, canonical := range canonicalLQLFields {
		if physicalCol, ok := projectedByLogical[canonical.name]; ok {
			fields = append(fields, LQLSchemaField{
				Name:        canonical.name,
				FieldType:   resolveLQLFieldType(canonical.name, columnTypes, canonical.fieldType),
				Nullable:    canonical.nullable,
				Physical:    LQLSchemaPhysical{Column: physicalCol, Source: "events", Storage: "projection"},
				Sensitivity: "public",
				Structured:  false,
				Description: "",
			})
			declared[canonical.name] = struct{}{}
			continue
		}
		if includeRaw && lqlSchemaIdentPattern.MatchString(rawColumn) {
			fields = append(fields, LQLSchemaField{
				Name:        canonical.name,
				FieldType:   canonical.fieldType,
				Nullable:    canonical.nullable,
				Physical:    LQLSchemaPhysical{Column: rawColumn, Source: "events", Storage: "raw"},
				Sensitivity: "public",
				Structured:  canonical.structured,
				Description: "",
			})
			declared[canonical.name] = struct{}{}
		}
	}

	extraLogical := make([]string, 0)
	for logicalPath := range projectedByLogical {
		if _, exists := declared[logicalPath]; !exists {
			extraLogical = append(extraLogical, logicalPath)
		}
	}
	sort.Strings(extraLogical)
	for _, logicalPath := range extraLogical {
		physicalCol := projectedByLogical[logicalPath]
		fields = append(fields, LQLSchemaField{
			Name:        logicalPath,
			FieldType:   resolveLQLFieldType(logicalPath, columnTypes, "string"),
			Nullable:    true,
			Physical:    LQLSchemaPhysical{Column: physicalCol, Source: "events", Storage: "projection"},
			Sensitivity: "public",
			Structured:  false,
			Description: "",
		})
	}

	sort.Slice(fields, func(i, j int) bool {
		return fields[i].Name < fields[j].Name
	})

	return &LQLSchemaDocument{
		SchemaVersion: "v1",
		Sources: map[string]LQLSchemaSource{
			"events": {
				Physical:    table,
				RowIdentity: "event_id",
				Fields:      fields,
			},
		},
	}
}

func resolveLQLFieldType(logicalPath string, columnTypes map[string]string, fallback string) string {
	if rawType, ok := columnTypes[logicalPath]; ok {
		if mapped := sqlTypeToLQLFieldType(rawType); mapped != "" {
			return mapped
		}
	}
	if canonical, ok := canonicalLQLFieldsByName[logicalPath]; ok {
		return canonical.fieldType
	}
	if fallback != "" {
		return fallback
	}
	return "string"
}

func sqlTypeToLQLFieldType(sqlType string) string {
	normalized := strings.ToUpper(strings.TrimSpace(sqlType))
	if idx := strings.IndexByte(normalized, '('); idx >= 0 {
		normalized = strings.TrimSpace(normalized[:idx])
	}
	switch {
	case strings.Contains(normalized, "TIMESTAMP"), strings.Contains(normalized, "DATETIME"):
		return "timestamp"
	case strings.Contains(normalized, "INT"):
		return "int"
	case strings.Contains(normalized, "DOUBLE"), strings.Contains(normalized, "FLOAT"), normalized == "REAL":
		return "float"
	case strings.Contains(normalized, "DECIMAL"), strings.Contains(normalized, "NUMERIC"):
		return "decimal"
	case strings.Contains(normalized, "BOOL"):
		return "bool"
	case strings.Contains(normalized, "TEXT"), strings.Contains(normalized, "CHAR"), strings.Contains(normalized, "STRING"):
		return "string"
	default:
		return ""
	}
}
