package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/database"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

func TestBuildLQLSchemaDocumentPrimaryDuckDBDefaults(t *testing.T) {
	defaults := shippedCollectorDefaults(t)
	baseCfg := withOwnershipProjections(runtimeConfigFromFile(defaults))
	primaryConn := &fakeDatabaseConnection{
		info: database.Metadata{Name: "primary", Backend: "duckdb", Table: baseCfg.duckDBTable, Primary: true},
	}

	expectedProjected := map[string]struct {
		column        string
		encryptedType string
	}{
		"collector":         {column: "collector", encryptedType: "string"},
		"environment":       {column: "environment", encryptedType: "string"},
		"event":             {column: "event_name", encryptedType: "string"},
		"event_id":          {column: "event_id", encryptedType: "string"},
		"timestamp":         {column: "timestamp", encryptedType: "timestamp"},
		"level":             {column: "level", encryptedType: "string"},
		"service":           {column: "service", encryptedType: "string"},
		"status_code":       {column: "status_code", encryptedType: "int"},
		"http.status_code":  {column: "http_status", encryptedType: "int"},
		"duration_ms":       {column: "duration_ms", encryptedType: "float"},
		"deployment.region": {column: "region", encryptedType: "string"},
		"http.host":         {column: "host", encryptedType: "string"},
		"method":            {column: "http_method", encryptedType: "string"},
		"path":              {column: "http_path", encryptedType: "string"},
	}

	for _, tc := range []struct {
		name      string
		key       string
		encrypted bool
	}{
		{name: "unencrypted", key: "", encrypted: false},
		{name: "encrypted", key: "0123456789abcdef0123456789abcdef", encrypted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg
			cfg.storageEncryptionKey = tc.key
			state := &collectorState{
				cfg:             cfg,
				queryConnection: primaryConn,
			}

			doc, err := state.lqlSchemaForConnection("", primaryConn)
			if err != nil {
				t.Fatalf("lqlSchemaForConnection: %v", err)
			}
			if doc.SchemaVersion != "v1" {
				t.Fatalf("schema_version = %q, want v1", doc.SchemaVersion)
			}
			eventsSrc, ok := doc.Sources["events"]
			if !ok {
				t.Fatalf("sources missing 'events': %#v", doc.Sources)
			}
			if eventsSrc.Physical != "events" {
				t.Fatalf("physical table = %q, want events", eventsSrc.Physical)
			}

			byName := make(map[string]LQLSchemaField, len(eventsSrc.Fields))
			for _, field := range eventsSrc.Fields {
				if tc.encrypted && field.Physical.Storage != "projection" {
					t.Fatalf("field %q has storage %q, want projection (no raw mappings allowed)", field.Name, field.Physical.Storage)
				}
				byName[field.Name] = field
			}

			for logical, want := range expectedProjected {
				got, exists := byName[logical]
				if !exists {
					t.Fatalf("missing expected projected field %q", logical)
				}
				if got.Physical.Storage != "projection" || got.Physical.Column != want.column {
					t.Fatalf("field %q physical = %#v, want col=%q storage=projection",
						logical, got.Physical, want.column)
				}
				if tc.encrypted && got.FieldType != want.encryptedType {
					t.Fatalf("field %q type = %q, want %q", logical, got.FieldType, want.encryptedType)
				}
			}

			if tc.encrypted {
				if _, exists := byName["message"]; exists {
					t.Fatal("encrypted DuckDB schema must not expose raw-backed field 'message'")
				}
				if _, exists := byName["error.code"]; exists {
					t.Fatal("encrypted DuckDB schema must not expose raw-backed field 'error.code'")
				}
			} else {
				for _, rawField := range []string{"message", "error.code"} {
					got, exists := byName[rawField]
					if !exists {
						t.Fatalf("unencrypted DuckDB schema missing raw-backed field %q", rawField)
					}
					if got.Physical.Storage != "raw" || got.Physical.Column != cfg.duckDBRawColumn {
						t.Fatalf("field %q physical = %#v, want col=%q storage=raw",
							rawField, got.Physical, cfg.duckDBRawColumn)
					}
				}
			}
		})
	}
}

func TestBuildLQLSchemaDocumentPostgresAndClickHouse(t *testing.T) {
	fileConns := []collectorconfig.DatabaseConnectionConfig{
		{
			Name: "pg-default", Type: "postgres", Enabled: true,
			Schema: map[string]string{
				"event_name":  "event",
				"http_status": "http.status_code",
				"service":     "service",
			},
			ColumnTypes: map[string]string{
				"http.status_code": "INTEGER",
			},
			StoreRaw: true,
		},
		{
			Name: "pg-custom", Type: "postgresql", Enabled: true,
			Table: "audit_pg_events",
			Schema: map[string]string{
				"collector":   "collector",
				"environment": "environment",
				"level":       "level",
				"region":      "deployment.region",
			},
			StoreRaw: false,
		},
		{
			Name: "ch-default", Type: "clickhouse", Enabled: true,
			Schema: map[string]string{
				"event_name":  "event",
				"duration_ms": "duration_ms",
			},
			ColumnTypes: map[string]string{
				"duration_ms": "Float64",
			},
			StoreRaw: true,
		},
		{
			Name: "ch-custom", Type: "clickhouse", Enabled: true,
			Table: "telemetry_ch_events",
			Schema: map[string]string{
				"level": "level",
			},
			StoreRaw: false,
		},
	}

	parsed := databaseConnectionsFromFile(fileConns)

	type wantField struct {
		column    string
		fieldType string
	}
	tests := []struct {
		name               string
		backend            string
		wantTable          string
		storeRaw           bool
		hasExplicitOwnCols bool
		wantProjected      map[string]wantField
	}{
		{
			name:               "pg-default",
			backend:            "postgres",
			wantTable:          "loza_events",
			storeRaw:           true,
			hasExplicitOwnCols: false,
			wantProjected: map[string]wantField{
				"event":            {column: "event_name", fieldType: "string"},
				"http.status_code": {column: "http_status", fieldType: "int"},
				"service":          {column: "service", fieldType: "string"},
			},
		},
		{
			name:               "pg-custom",
			backend:            "postgres",
			wantTable:          "audit_pg_events",
			storeRaw:           false,
			hasExplicitOwnCols: true,
			wantProjected: map[string]wantField{
				"collector":         {column: "collector", fieldType: "string"},
				"environment":       {column: "environment", fieldType: "string"},
				"level":             {column: "level", fieldType: "string"},
				"deployment.region": {column: "region", fieldType: "string"},
			},
		},
		{
			name:               "ch-default",
			backend:            "clickhouse",
			wantTable:          "loza_events",
			storeRaw:           true,
			hasExplicitOwnCols: false,
			wantProjected: map[string]wantField{
				"event":       {column: "event_name", fieldType: "string"},
				"duration_ms": {column: "duration_ms", fieldType: "float"},
			},
		},
		{
			name:               "ch-custom",
			backend:            "clickhouse",
			wantTable:          "telemetry_ch_events",
			storeRaw:           false,
			hasExplicitOwnCols: false,
			wantProjected: map[string]wantField{
				"level": {column: "level", fieldType: "string"},
			},
		},
	}

	for _, mode := range []struct {
		name      string
		key       string
		encrypted bool
	}{
		{name: "unencrypted", key: "", encrypted: false},
		{name: "encrypted", key: "0123456789abcdef0123456789abcdef", encrypted: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			state := &collectorState{
				cfg: collectorConfig{
					databaseConnections:  parsed,
					storageEncryptionKey: mode.key,
				},
			}
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					conn := &fakeDatabaseConnection{
						info: database.Metadata{Name: tt.name, Backend: tt.backend, Table: tt.wantTable},
					}
					doc, err := state.lqlSchemaForConnection(tt.name, conn)
					if err != nil {
						t.Fatalf("lqlSchemaForConnection(%q): %v", tt.name, err)
					}
					src := doc.Sources["events"]
					if src.Physical != tt.wantTable {
						t.Fatalf("physical table = %q, want %q", src.Physical, tt.wantTable)
					}
					got := make(map[string]LQLSchemaField, len(src.Fields))
					for _, field := range src.Fields {
						got[field.Name] = field
					}

					projectionOnly := mode.encrypted || !tt.storeRaw
					if projectionOnly {
						for _, field := range src.Fields {
							if field.Physical.Storage != "projection" {
								t.Fatalf("field %q has storage %q, want projection", field.Name, field.Physical.Storage)
							}
						}
						for logical, want := range tt.wantProjected {
							field, ok := got[logical]
							if !ok {
								t.Fatalf("missing field %q in %#v", logical, src.Fields)
							}
							if field.Physical.Column != want.column || field.FieldType != want.fieldType {
								t.Fatalf("field %q = (col=%q, type=%q), want (col=%q, type=%q)",
									logical, field.Physical.Column, field.FieldType, want.column, want.fieldType)
							}
						}
						if !tt.hasExplicitOwnCols {
							for _, ownCol := range []string{collectorOwnershipColumn, environmentOwnershipColumn} {
								if _, exists := got[ownCol]; exists {
									t.Fatalf("unprojected %s table must not fabricate %q projection", tt.backend, ownCol)
								}
							}
						}
					} else {
						for logical, want := range tt.wantProjected {
							field, ok := got[logical]
							if !ok {
								t.Fatalf("missing projected field %q", logical)
							}
							if field.Physical.Column != want.column || field.Physical.Storage != "projection" {
								t.Fatalf("field %q physical = %#v, want col=%q storage=projection",
									logical, field.Physical, want.column)
							}
						}
						tsField, ok := got["timestamp"]
						if !ok || tsField.Physical.Column != "ts" || tsField.Physical.Storage != "projection" {
							t.Fatalf("timestamp field = %#v, want ts/projection", tsField)
						}
						for _, rawField := range []string{"message", "collector", "environment"} {
							field, ok := got[rawField]
							if !ok || field.Physical.Column != "raw" || field.Physical.Storage != "raw" {
								t.Fatalf("raw field %q = %#v, want raw/raw", rawField, field)
							}
						}
					}
				})
			}
		})
	}
}

func TestLQLSchemaForConnectionDefaultPostgresAndClickHouseUnencrypted(t *testing.T) {
	fileConns := []collectorconfig.DatabaseConnectionConfig{
		{Name: "pg-raw", Type: "postgres", Enabled: true, StoreRaw: true},
		{Name: "ch-raw", Type: "clickhouse", Enabled: true, StoreRaw: true},
	}
	state := &collectorState{
		cfg: collectorConfig{
			databaseConnections:  databaseConnectionsFromFile(fileConns),
			storageEncryptionKey: "",
		},
	}

	for _, tc := range []struct {
		name    string
		backend string
	}{
		{name: "pg-raw", backend: "postgres"},
		{name: "ch-raw", backend: "clickhouse"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &fakeDatabaseConnection{
				info: database.Metadata{Name: tc.name, Backend: tc.backend, Table: "loza_events"},
			}
			doc, err := state.lqlSchemaForConnection(tc.name, conn)
			if err != nil {
				t.Fatalf("lqlSchemaForConnection(%q): %v", tc.name, err)
			}
			table, fields := extractSchemaFields(t, doc)
			if table != "loza_events" {
				t.Fatalf("physical table = %q, want loza_events", table)
			}
			if len(fields) != len(lqlCanonicalLozaV1Fields) {
				t.Fatalf("field count = %d, want %d canonical v1 fields", len(fields), len(lqlCanonicalLozaV1Fields))
			}
			if ts := fields["timestamp"]; ts.Physical.Column != "ts" || ts.Physical.Storage != "projection" {
				t.Fatalf("timestamp physical = %#v, want ts/projection", ts.Physical)
			}
			for _, name := range []string{"collector", "environment", "level", "service", "message", "error.code"} {
				f, ok := fields[name]
				if !ok {
					t.Fatalf("missing canonical field %q", name)
				}
				if f.Physical.Column != "raw" || f.Physical.Storage != "raw" {
					t.Fatalf("field %q physical = %#v, want raw/raw", name, f.Physical)
				}
			}
		})
	}
}

func TestLQLSchemaForConnectionDuckDBFallback(t *testing.T) {
	primaryConn := &fakeDatabaseConnection{
		info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "events", Primary: true},
	}

	t.Run("empty duckDBSchema defaults to identity schema when encrypted", func(t *testing.T) {
		state := &collectorState{
			cfg: collectorConfig{
				duckDBTable:          "events",
				duckDBRawColumn:      "raw",
				duckDBStoreRaw:       true,
				storageEncryptionKey: "0123456789abcdef0123456789abcdef",
			},
			queryConnection: primaryConn,
		}
		doc, err := state.lqlSchemaForConnection("", primaryConn)
		if err != nil {
			t.Fatalf("lqlSchemaForConnection: %v", err)
		}
		table, fields := extractSchemaFields(t, doc)
		if table != "events" {
			t.Fatalf("physical table = %q, want events", table)
		}
		if len(fields) != len(defaultIdentityDuckDBSchema) {
			t.Fatalf("field count = %d, want %d", len(fields), len(defaultIdentityDuckDBSchema))
		}
		for logical, physCol := range defaultIdentityDuckDBSchema {
			f, ok := fields[logical]
			if !ok {
				t.Fatalf("missing default identity field %q", logical)
			}
			if f.Physical.Column != physCol || f.Physical.Storage != "projection" {
				t.Fatalf("field %q physical = %#v, want %q/projection", logical, f.Physical, physCol)
			}
		}
		if fields["timestamp"].FieldType != "timestamp" {
			t.Fatalf("timestamp type = %q, want timestamp", fields["timestamp"].FieldType)
		}
		if fields["status_code"].FieldType != "int" {
			t.Fatalf("status_code type = %q, want int", fields["status_code"].FieldType)
		}
		if fields["duration_ms"].FieldType != "float" {
			t.Fatalf("duration_ms type = %q, want float", fields["duration_ms"].FieldType)
		}
	})

	t.Run("empty duckDBSchema defaults to identity projections plus raw when unencrypted", func(t *testing.T) {
		state := &collectorState{
			cfg: collectorConfig{
				duckDBTable:          "events",
				duckDBRawColumn:      "raw",
				duckDBStoreRaw:       true,
				storageEncryptionKey: "",
			},
			queryConnection: primaryConn,
		}
		doc, err := state.lqlSchemaForConnection("", primaryConn)
		if err != nil {
			t.Fatalf("lqlSchemaForConnection: %v", err)
		}
		_, fields := extractSchemaFields(t, doc)
		for _, projected := range []string{"collector", "environment", "event_id", "level", "service", "timestamp"} {
			if f := fields[projected]; f.Physical.Column != projected || f.Physical.Storage != "projection" {
				t.Fatalf("field %q physical = %#v, want %q/projection", projected, f.Physical, projected)
			}
		}
		if msg := fields["message"]; msg.Physical.Column != "raw" || msg.Physical.Storage != "raw" {
			t.Fatalf("message physical = %#v, want raw/raw", msg.Physical)
		}
	})

	t.Run("non-empty duckDBSchema applies ownership projections", func(t *testing.T) {
		state := &collectorState{
			cfg: collectorConfig{
				duckDBTable:          "events",
				duckDBRawColumn:      "raw",
				duckDBStoreRaw:       true,
				duckDBSchema:         map[string]string{"svc": "service"},
				storageEncryptionKey: "",
			},
			queryConnection: primaryConn,
		}
		doc, err := state.lqlSchemaForConnection("", primaryConn)
		if err != nil {
			t.Fatalf("lqlSchemaForConnection: %v", err)
		}
		_, fields := extractSchemaFields(t, doc)
		if f := fields["service"]; f.Physical.Column != "svc" || f.Physical.Storage != "projection" {
			t.Fatalf("service physical = %#v, want svc/projection", f.Physical)
		}
		for _, ownCol := range []string{collectorOwnershipColumn, environmentOwnershipColumn} {
			if f := fields[ownCol]; f.Physical.Column != ownCol || f.Physical.Storage != "projection" {
				t.Fatalf("ownership field %q physical = %#v, want %q/projection", ownCol, f.Physical, ownCol)
			}
		}
	})
}

func TestBuildLQLSchemaDocumentOmitsFabricatedOwnershipOnUnprojectedPostgresAndClickHouse(t *testing.T) {
	for _, backend := range []string{"postgres", "postgresql", "clickhouse"} {
		t.Run(backend+"/unprojected", func(t *testing.T) {
			doc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    backend,
				StoreRaw:   true,
				EncryptRaw: true,
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument(%s): %v", backend, err)
			}
			_, fields := extractSchemaFields(t, doc)
			if len(fields) != 0 {
				t.Fatalf("expected 0 projected fields for unprojected encrypted %s table, got %#v", backend, fields)
			}
		})

		t.Run(backend+"/explicit_ownership_preserved", func(t *testing.T) {
			doc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    backend,
				StoreRaw:   true,
				EncryptRaw: true,
				Schema: map[string]string{
					"collector":   "collector",
					"environment": "environment",
					"level":       "level",
				},
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument(%s): %v", backend, err)
			}
			_, fields := extractSchemaFields(t, doc)
			for _, col := range []string{"collector", "environment", "level"} {
				f, ok := fields[col]
				if !ok || f.Physical.Column != col || f.Physical.Storage != "projection" {
					t.Fatalf("field %q = %#v, want %q/projection", col, f, col)
				}
			}
		})
	}
}

func TestBuildLQLSchemaDocumentValidation(t *testing.T) {
	if _, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend: "duckdb", Table: "events; DROP TABLE x", EncryptRaw: true,
	}); err == nil {
		t.Fatal("expected unsafe table name to be rejected")
	}

	if _, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend: "duckdb", Table: "events", EncryptRaw: true,
		Schema: map[string]string{"bad;col": "level"},
	}); err == nil {
		t.Fatal("expected invalid physical column to be rejected")
	}

	if _, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend: "duckdb", Table: "events", EncryptRaw: true,
		Schema: map[string]string{"col": "bad'field"},
	}); err == nil {
		t.Fatal("expected invalid logical field name to be rejected")
	}

	if _, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend: "duckdb", Table: "events", EncryptRaw: true,
		Schema: map[string]string{"col": strings.Repeat("a", lqlMaxSchemaNameLen+1)},
	}); err == nil {
		t.Fatal("expected overly long logical field name to be rejected")
	}

	tooMany := make(map[string]string, lqlMaxSchemaFields+1)
	for i := 0; i <= lqlMaxSchemaFields; i++ {
		name := fmt.Sprintf("f_%d", i)
		tooMany[name] = name
	}
	if _, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend: "duckdb", Table: "events", EncryptRaw: true,
		Schema: tooMany,
	}); err == nil {
		t.Fatal("expected schema exceeding MAX_SCHEMA_FIELDS to be rejected")
	}
}

func TestLQLScopeJSONOmitsEmptyEnvironment(t *testing.T) {
	noEnvBytes, err := json.Marshal(LQLScope{Collector: "acme"})
	if err != nil {
		t.Fatalf("marshal scope without environment: %v", err)
	}
	var noEnv map[string]any
	if err := json.Unmarshal(noEnvBytes, &noEnv); err != nil {
		t.Fatalf("unmarshal scope without environment: %v", err)
	}
	if noEnv["collector"] != "acme" {
		t.Fatalf("collector = %v, want acme", noEnv["collector"])
	}
	if _, exists := noEnv["environment"]; exists {
		t.Fatalf("expected empty environment to be omitted, got %s", string(noEnvBytes))
	}

	withEnvBytes, err := json.Marshal(LQLScope{Collector: "acme", Environment: "prod"})
	if err != nil {
		t.Fatalf("marshal scope with environment: %v", err)
	}
	var withEnv map[string]any
	if err := json.Unmarshal(withEnvBytes, &withEnv); err != nil {
		t.Fatalf("unmarshal scope with environment: %v", err)
	}
	if withEnv["collector"] != "acme" || withEnv["environment"] != "prod" {
		t.Fatalf("unexpected scope with environment: %s", string(withEnvBytes))
	}
}

func TestLQLStdioCompilerSendsSchemaInRPCRequest(t *testing.T) {
	schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:    "postgres",
		Table:      "loza_events",
		EncryptRaw: true,
		Schema:     map[string]string{"event_name": "event", "level": "level"},
	})
	if err != nil {
		t.Fatalf("buildLQLSchemaDocument: %v", err)
	}

	worker, buf := newFramedTestWorker(t, []string{
		`{"id":1,"result":{"plan":{"sql":"SELECT \"level\" FROM \"loza_events\"","parameters":[],"output_schema":[]}}}`,
	}, 0)
	worker.protocol = 1
	worker.language = "0.1"
	worker.timeout = time.Second
	worker.cmd = &exec.Cmd{}
	pool := make(chan *lqlStdioWorker, 1)
	pool <- worker
	framed := &lqlStdioPool{
		workers: []*lqlStdioWorker{worker},
		idle:    pool,
		closeCh: make(chan struct{}),
	}

	plan, err := framed.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | where level = \"error\"",
		Target: "postgres",
		Limit:  25,
		Schema: schemaDoc,
		Scope:  LQLScope{Collector: "acme"},
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if plan.SQL == "" {
		t.Fatal("expected non-empty SQL plan")
	}

	var frame struct {
		Method string `json:"method"`
		Params struct {
			Target string             `json:"target"`
			Schema *LQLSchemaDocument `json:"schema"`
			Scope  map[string]any     `json:"scope"`
		} `json:"params"`
	}
	if err := json.Unmarshal(buf.Bytes(), &frame); err != nil {
		t.Fatalf("unmarshal RPC frame: %v (raw=%s)", err, buf.String())
	}
	if frame.Method != "compile" {
		t.Fatalf("method = %q, want compile", frame.Method)
	}
	if frame.Params.Schema == nil {
		t.Fatalf("expected non-nil schema in RPC frame, got raw=%s", buf.String())
	}
	if frame.Params.Schema.SchemaVersion != "v1" || frame.Params.Schema.Sources["events"].Physical != "loza_events" {
		t.Fatalf("unexpected schema in RPC frame: %#v", frame.Params.Schema)
	}
	if _, hasEnv := frame.Params.Scope["environment"]; hasEnv {
		t.Fatalf("expected empty environment to be omitted from RPC scope, got %#v", frame.Params.Scope)
	}
	if frame.Params.Scope["collector"] != "acme" {
		t.Fatalf("scope collector = %v, want acme", frame.Params.Scope["collector"])
	}
}

type schemaRecordingLQLCompiler struct {
	requests []LQLCompileRequest
}

func (r *schemaRecordingLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	r.requests = append(r.requests, req)
	return ParameterizedPlan{SQL: "SELECT 1", Args: []any{}, Limit: req.Limit}, nil
}

func (*schemaRecordingLQLCompiler) Close(context.Context) error { return nil }

func TestHandlersPassIdenticalConnectionSchema(t *testing.T) {
	conn := &fakeDatabaseConnection{
		info: database.Metadata{Name: "pg-analytics", Backend: "postgres", Table: "custom_pg_events"},
	}
	recorderCompiler := &schemaRecordingLQLCompiler{}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled: false,
			databaseConnections: []databaseConnectionConfig{{
				name:         "pg-analytics",
				backend:      "postgres",
				table:        "custom_pg_events",
				queryTimeout: time.Second,
				schema: map[string]string{
					"event_name":  "event",
					"http_status": "http.status_code",
				},
				columnTypes: map[string]string{
					"http.status_code": "INTEGER",
				},
			}},
		},
		databaseConnections: map[string]database.Connection{"pg-analytics": conn},
		lqlCompiler:         recorderCompiler,
	}

	lqlReq := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"pg-analytics","query":"from events | take 5","limit":5}`))
	lqlReq = lqlReq.WithContext(publichttp.WithAuthorizedCollector(lqlReq.Context(), "acme", ""))
	lqlRec := httptest.NewRecorder()
	state.HandleLQLQuery(lqlRec, lqlReq)
	if lqlRec.Code != http.StatusOK {
		t.Fatalf("HandleLQLQuery status = %d, body = %s", lqlRec.Code, lqlRec.Body.String())
	}

	dbReq := httptest.NewRequest(http.MethodPost, "/database/query", strings.NewReader(`{"connection":"pg-analytics","query":"from events | take 5","limit":5}`))
	dbReq = dbReq.WithContext(publichttp.WithAuthorizedCollector(dbReq.Context(), "acme", ""))
	dbRec := httptest.NewRecorder()
	state.HandleDatabaseQuery(dbRec, dbReq)
	if dbRec.Code != http.StatusOK {
		t.Fatalf("HandleDatabaseQuery status = %d, body = %s", dbRec.Code, dbRec.Body.String())
	}

	if len(recorderCompiler.requests) != 2 {
		t.Fatalf("expected 2 compile requests, got %d", len(recorderCompiler.requests))
	}
	if recorderCompiler.requests[0].Schema == nil || recorderCompiler.requests[1].Schema == nil {
		t.Fatalf("expected non-nil schemas from both handlers: %#v", recorderCompiler.requests)
	}
	if !reflect.DeepEqual(recorderCompiler.requests[0].Schema, recorderCompiler.requests[1].Schema) {
		t.Fatalf("schemas differed between HandleLQLQuery and HandleDatabaseQuery:\n%#v\nvs\n%#v",
			recorderCompiler.requests[0].Schema, recorderCompiler.requests[1].Schema)
	}
	if recorderCompiler.requests[0].Scope.Environment != "" || recorderCompiler.requests[1].Scope.Environment != "" {
		t.Fatalf("expected empty environment scope, got %#v / %#v",
			recorderCompiler.requests[0].Scope, recorderCompiler.requests[1].Scope)
	}
}

func TestLQLEndToEndEncryptedDuckDBAndStoreRawFalse(t *testing.T) {
	binary := testLQLBinary(t)
	compiler, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(context.Background())

	defaults := shippedCollectorDefaults(t)
	baseCfg := withOwnershipProjections(runtimeConfigFromFile(defaults))
	baseCfg.authEnabled = false
	baseCfg.storageEncryptionKey = "0123456789abcdef0123456789abcdef"

	for _, storeRaw := range []bool{true, false} {
		name := fmt.Sprintf("store_raw=%v", storeRaw)
		t.Run(name, func(t *testing.T) {
			cfg := baseCfg
			cfg.duckDBStoreRaw = storeRaw
			cfg.duckDBPath = ":memory:"

			db, err := sql.Open("duckdb", ":memory:")
			if err != nil {
				t.Fatalf("open duckdb: %v", err)
			}
			defer db.Close()

			if err := ensureSchema(db, cfg); err != nil {
				t.Fatalf("ensureSchema: %v", err)
			}

			sink, err := duckdb.New(duckdb.Config{
				DB:         db,
				Driver:     "duckdb",
				Table:      cfg.duckDBTable,
				StoreRaw:   storeRaw,
				RawColumn:  cfg.duckDBRawColumn,
				Schema:     cfg.duckDBSchema,
				EncryptRaw: true,
				EncryptKey: cfg.storageEncryptionKey,
			})
			if err != nil {
				t.Fatalf("duckdb.New: %v", err)
			}

			events := []map[string]any{
				{
					"event_id":    "evt-acme-prod",
					"timestamp":   "2026-06-01T12:00:00Z",
					"event":       "checkout.failed",
					"level":       "error",
					"service":     "billing",
					"status_code": 500,
					"http":        map[string]any{"status_code": 500, "host": "api.acme.test"},
					"deployment":  map[string]any{"region": "us-east-1"},
					"collector":   "acme",
					"environment": "prod",
					"error":       map[string]any{"stack": "secret-stack-trace"},
				},
				{
					"event_id":    "evt-acme-staging",
					"timestamp":   "2026-06-01T12:01:00Z",
					"event":       "checkout.failed",
					"level":       "error",
					"service":     "billing",
					"status_code": 500,
					"http":        map[string]any{"status_code": 500, "host": "staging.acme.test"},
					"deployment":  map[string]any{"region": "us-west-2"},
					"collector":   "acme",
					"environment": "staging",
				},
				{
					"event_id":    "evt-other-prod",
					"timestamp":   "2026-06-01T12:02:00Z",
					"event":       "checkout.failed",
					"level":       "error",
					"service":     "billing",
					"status_code": 500,
					"http":        map[string]any{"status_code": 500, "host": "api.other.test"},
					"deployment":  map[string]any{"region": "us-east-1"},
					"collector":   "other",
					"environment": "prod",
				},
			}
			for _, payload := range events {
				encoded, err := json.Marshal(payload)
				if err != nil {
					t.Fatalf("marshal event: %v", err)
				}
				if err := sink.WriteEvent(context.Background(), encoded, &collectorevent.Event{}); err != nil {
					t.Fatalf("WriteEvent: %v", err)
				}
			}

			if storeRaw {
				var rawSample string
				if err := db.QueryRow(`SELECT "raw" FROM "events" WHERE "event_id" = 'evt-acme-prod'`).Scan(&rawSample); err != nil {
					t.Fatalf("verify encrypted raw column: %v", err)
				}
				if !strings.HasPrefix(rawSample, "enc:v2:") {
					t.Fatalf("expected encrypted raw payload starting with enc:v2:, got %q", rawSample)
				}
			}

			queryConn := &database.SQL{
				DB: db,
				Info: database.Metadata{
					Name: "primary", Backend: "duckdb", Table: cfg.duckDBTable, Enabled: true, Primary: true,
				},
			}
			state := &collectorState{
				cfg:             cfg,
				queryDB:         db,
				queryConnection: queryConn,
				lqlCompiler:     compiler,
			}

			// 1. Scoped POST /lql/query with X-Loza-Env: prod
			lqlReq := httptest.NewRequest(http.MethodPost, "/lql/query",
				strings.NewReader(`{"query":"from events | where level = \"error\" and service = \"billing\" | project event_id, event, http.status_code, deployment.region"}`))
			lqlReq = lqlReq.WithContext(publichttp.WithAuthorizedCollector(lqlReq.Context(), "acme", "prod"))
			lqlRec := httptest.NewRecorder()
			state.HandleLQLQuery(lqlRec, lqlReq)
			if lqlRec.Code != http.StatusOK {
				t.Fatalf("POST /lql/query status = %d, body = %s", lqlRec.Code, lqlRec.Body.String())
			}
			var lqlResp struct {
				RowCount int              `json:"row_count"`
				Rows     []map[string]any `json:"rows"`
			}
			if err := json.Unmarshal(lqlRec.Body.Bytes(), &lqlResp); err != nil {
				t.Fatalf("decode /lql/query response: %v", err)
			}
			if lqlResp.RowCount != 1 || len(lqlResp.Rows) != 1 || lqlResp.Rows[0]["event_id"] != "evt-acme-prod" {
				t.Fatalf("unexpected /lql/query rows: %#v", lqlResp)
			}

			// 2. Scoped POST /database/query with X-Loza-Env: prod filtering on nested projected paths
			dbReq := httptest.NewRequest(http.MethodPost, "/database/query",
				strings.NewReader(`{"connection":"primary","query":"from events | where http.status_code = 500 and deployment.region = \"us-east-1\" | project event_id, event"}`))
			dbReq = dbReq.WithContext(publichttp.WithAuthorizedCollector(dbReq.Context(), "acme", "prod"))
			dbRec := httptest.NewRecorder()
			state.HandleDatabaseQuery(dbRec, dbReq)
			if dbRec.Code != http.StatusOK {
				t.Fatalf("POST /database/query status = %d, body = %s", dbRec.Code, dbRec.Body.String())
			}
			var dbResp struct {
				RowCount int              `json:"row_count"`
				Rows     []map[string]any `json:"rows"`
			}
			if err := json.Unmarshal(dbRec.Body.Bytes(), &dbResp); err != nil {
				t.Fatalf("decode /database/query response: %v", err)
			}
			if dbResp.RowCount != 1 || len(dbResp.Rows) != 1 || dbResp.Rows[0]["event_id"] != "evt-acme-prod" {
				t.Fatalf("unexpected /database/query rows: %#v", dbResp)
			}

			// 3. POST /lql/query without X-Loza-Env returns all environments for collector "acme" only
			noEnvReq := httptest.NewRequest(http.MethodPost, "/lql/query",
				strings.NewReader(`{"query":"from events | where level = \"error\" | project event_id, environment"}`))
			noEnvReq = noEnvReq.WithContext(publichttp.WithAuthorizedCollector(noEnvReq.Context(), "acme", ""))
			noEnvRec := httptest.NewRecorder()
			state.HandleLQLQuery(noEnvRec, noEnvReq)
			if noEnvRec.Code != http.StatusOK {
				t.Fatalf("POST /lql/query without env status = %d, body = %s", noEnvRec.Code, noEnvRec.Body.String())
			}
			var noEnvResp struct {
				RowCount int              `json:"row_count"`
				Rows     []map[string]any `json:"rows"`
			}
			if err := json.Unmarshal(noEnvRec.Body.Bytes(), &noEnvResp); err != nil {
				t.Fatalf("decode no-env response: %v", err)
			}
			if noEnvResp.RowCount != 2 {
				t.Fatalf("expected 2 rows across acme environments without X-Loza-Env, got %d: %#v", noEnvResp.RowCount, noEnvResp.Rows)
			}

			// 4. Query referencing an unprojected field returns LQL compile diagnostics (HTTP 400), not a DB error
			unprojReq := httptest.NewRequest(http.MethodPost, "/lql/query",
				strings.NewReader(`{"query":"from events | where error.stack = \"secret-stack-trace\""}`))
			unprojReq = unprojReq.WithContext(publichttp.WithAuthorizedCollector(unprojReq.Context(), "acme", "prod"))
			unprojRec := httptest.NewRecorder()
			state.HandleLQLQuery(unprojRec, unprojReq)
			if unprojRec.Code != http.StatusBadRequest {
				t.Fatalf("unprojected field status = %d, want 400; body = %s", unprojRec.Code, unprojRec.Body.String())
			}
			var diagResp struct {
				Error       string          `json:"error"`
				Diagnostics []LQLDiagnostic `json:"diagnostics"`
			}
			if err := json.Unmarshal(unprojRec.Body.Bytes(), &diagResp); err != nil {
				t.Fatalf("decode diagnostic response: %v", err)
			}
			if diagResp.Error != "lql_compile_failed" || len(diagResp.Diagnostics) == 0 {
				t.Fatalf("expected lql_compile_failed with diagnostics, got %#v", diagResp)
			}
		})
	}
}

func TestLQLCompiledSQLTargetsBackendTablesAndOwnershipColumns(t *testing.T) {
	binary := testLQLBinary(t)
	compiler, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(context.Background())

	projectedTests := []struct {
		name            string
		target          string
		table           string
		env             string
		includeOwnCols  bool
		wantTableToken  string
		wantCollector   string
		wantEnvironment string
	}{
		{
			name:            "duckdb default table with env",
			target:          "duckdb",
			table:           "",
			env:             "prod",
			includeOwnCols:  false,
			wantTableToken:  `FROM "events"`,
			wantCollector:   `"collector"`,
			wantEnvironment: `"environment"`,
		},
		{
			name:            "postgres default loza_events table with explicit ownership projections",
			target:          "postgres",
			table:           "",
			env:             "prod",
			includeOwnCols:  true,
			wantTableToken:  `FROM "loza_events"`,
			wantCollector:   `"collector"`,
			wantEnvironment: `"environment"`,
		},
		{
			name:            "postgres custom table without env",
			target:          "postgres",
			table:           "custom_pg_events",
			env:             "",
			includeOwnCols:  true,
			wantTableToken:  `FROM "custom_pg_events"`,
			wantCollector:   `"collector"`,
			wantEnvironment: "",
		},
		{
			name:            "clickhouse default loza_events table with explicit ownership projections",
			target:          "clickhouse",
			table:           "",
			env:             "prod",
			includeOwnCols:  true,
			wantTableToken:  "FROM `loza_events`",
			wantCollector:   "`collector`",
			wantEnvironment: "`environment`",
		},
		{
			name:            "clickhouse custom table with explicit ownership projections",
			target:          "clickhouse",
			table:           "custom_ch_events",
			env:             "staging",
			includeOwnCols:  true,
			wantTableToken:  "FROM `custom_ch_events`",
			wantCollector:   "`collector`",
			wantEnvironment: "`environment`",
		},
	}

	for _, tt := range projectedTests {
		t.Run("encrypted/"+tt.name, func(t *testing.T) {
			schema := map[string]string{
				"level":       "level",
				"event_name":  "event",
				"http_status": "http.status_code",
			}
			if tt.includeOwnCols {
				schema["collector"] = "collector"
				schema["environment"] = "environment"
			}
			schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    tt.target,
				Table:      tt.table,
				EncryptRaw: true,
				Schema:     schema,
				ColumnTypes: map[string]string{
					"http.status_code": "INTEGER",
				},
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument: %v", err)
			}

			plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
				Source: `from events | where level = "error" | project event, http.status_code`,
				Target: tt.target,
				Limit:  10,
				Schema: schemaDoc,
				Scope:  LQLScope{Collector: "acme", Environment: tt.env},
			})
			if err != nil {
				t.Fatalf("Compile(%s): %v", tt.target, err)
			}

			if !strings.Contains(plan.SQL, tt.wantTableToken) {
				t.Fatalf("SQL missing %q:\n%s", tt.wantTableToken, plan.SQL)
			}
			if !strings.Contains(plan.SQL, tt.wantCollector) {
				t.Fatalf("SQL missing collector filter %q:\n%s", tt.wantCollector, plan.SQL)
			}
			if tt.wantEnvironment != "" && !strings.Contains(plan.SQL, tt.wantEnvironment) {
				t.Fatalf("SQL missing environment filter %q:\n%s", tt.wantEnvironment, plan.SQL)
			}
			if tt.wantEnvironment == "" && strings.Contains(strings.ToLower(plan.SQL), "environment") {
				t.Fatalf("SQL unexpectedly filtered on environment when omitted:\n%s", plan.SQL)
			}
			for _, forbidden := range []string{"json_extract_string", "JSONExtractString", "::jsonb", `"raw"`, "`raw`"} {
				if strings.Contains(plan.SQL, forbidden) {
					t.Fatalf("SQL unexpectedly referenced raw storage (%q):\n%s", forbidden, plan.SQL)
				}
			}
		})
	}

	for _, target := range []string{"postgres", "clickhouse"} {
		t.Run("encrypted/unprojected_"+target+"_fails_cleanly", func(t *testing.T) {
			schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    target,
				StoreRaw:   true,
				EncryptRaw: true,
				Schema:     map[string]string{"level": "level"},
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument(%s): %v", target, err)
			}
			_, err = compiler.Compile(context.Background(), LQLCompileRequest{
				Source: `from events | where level = "error"`,
				Target: target,
				Limit:  10,
				Schema: schemaDoc,
				Scope:  LQLScope{Collector: "acme", Environment: "prod"},
			})
			if err == nil {
				t.Fatalf("expected compile error for encrypted unprojected %s scoped query", target)
			}
		})
	}

	unencryptedTests := []struct {
		name           string
		target         string
		schema         map[string]string
		wantTableToken string
		wantRawToken   string
	}{
		{
			name:           "duckdb unencrypted raw extraction",
			target:         "duckdb",
			schema:         defaultIdentityDuckDBSchema,
			wantTableToken: `FROM "events"`,
			wantRawToken:   `json_extract_string`,
		},
		{
			name:           "postgres default unprojected raw extraction",
			target:         "postgres",
			schema:         nil,
			wantTableToken: `FROM "loza_events"`,
			wantRawToken:   `"raw"`,
		},
		{
			name:           "clickhouse default unprojected raw extraction",
			target:         "clickhouse",
			schema:         nil,
			wantTableToken: "FROM `loza_events`",
			wantRawToken:   "`raw`",
		},
	}

	for _, tt := range unencryptedTests {
		t.Run("unencrypted/"+tt.name, func(t *testing.T) {
			schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    tt.target,
				StoreRaw:   true,
				EncryptRaw: false,
				Schema:     tt.schema,
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument(%s): %v", tt.target, err)
			}
			plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
				Source: `from events | where message = "boom" | project event_id, message`,
				Target: tt.target,
				Limit:  10,
				Schema: schemaDoc,
				Scope:  LQLScope{Collector: "acme", Environment: "prod"},
			})
			if err != nil {
				t.Fatalf("Compile(%s unencrypted): %v", tt.target, err)
			}
			if !strings.Contains(plan.SQL, tt.wantTableToken) {
				t.Fatalf("SQL missing %q:\n%s", tt.wantTableToken, plan.SQL)
			}
			if !strings.Contains(plan.SQL, tt.wantRawToken) {
				t.Fatalf("SQL missing raw extraction token %q:\n%s", tt.wantRawToken, plan.SQL)
			}
		})
	}
}

func testCollectorDuckDBLQLConfig(t *testing.T, binary string) collectorConfig {
	t.Helper()
	defaults := shippedCollectorDefaults(t)
	cfg := testLQLConfig(t, binary)
	cfg.duckDBTable = defaults.DuckDB.Table
	cfg.duckDBRawColumn = defaults.DuckDB.RawColumn
	cfg.duckDBStoreRaw = defaults.DuckDB.StoreRaw
	cfg.duckDBSchema = defaults.DuckDB.Schema
	cfg.duckDBColumnTypes = defaults.DuckDB.ColumnTypes
	cfg.storageEncryptionKey = "test-encryption-key-for-lql-32bytes!"
	return cfg
}

func extractSchemaFields(t *testing.T, doc *LQLSchemaDocument) (string, map[string]LQLSchemaField) {
	t.Helper()
	if doc == nil {
		t.Fatal("schema document is nil")
	}
	if doc.SchemaVersion != "v1" {
		t.Fatalf("schema_version = %q, want v1", doc.SchemaVersion)
	}
	events, ok := doc.Sources["events"]
	if !ok {
		t.Fatalf("events source missing: %#v", doc.Sources)
	}
	byName := make(map[string]LQLSchemaField, len(events.Fields))
	for _, field := range events.Fields {
		byName[field.Name] = field
	}
	return events.Physical, byName
}

func TestBuildCollectorLQLSchemaExcludesRawWhenEncryptedOrDisabled(t *testing.T) {
	defaults := shippedCollectorDefaults(t)
	baseCfg := collectorConfig{
		duckDBTable:       defaults.DuckDB.Table,
		duckDBRawColumn:   defaults.DuckDB.RawColumn,
		duckDBStoreRaw:    true,
		duckDBSchema:      defaults.DuckDB.Schema,
		duckDBColumnTypes: defaults.DuckDB.ColumnTypes,
	}

	// EncryptRaw: true must map configured columns + ownership columns as projections and omit raw-backed fields.
	encryptedDoc := buildCollectorLQLSchema(baseCfg, true)
	table, fields := extractSchemaFields(t, encryptedDoc)
	if table != "events" {
		t.Fatalf("physical table = %q, want events", table)
	}
	for _, expected := range []struct {
		logical  string
		physical string
		typ      string
	}{
		{"timestamp", "timestamp", "timestamp"},
		{"collector", "collector", "string"},
		{"environment", "environment", "string"},
		{"level", "level", "string"},
		{"event", "event_name", "string"},
		{"status_code", "status_code", "int"},
		{"duration_ms", "duration_ms", "float"},
		{"deployment.region", "region", "string"},
	} {
		field, ok := fields[expected.logical]
		if !ok {
			t.Fatalf("expected projected field %q in schema", expected.logical)
		}
		if field.FieldType != expected.typ {
			t.Fatalf("field %q type = %q, want %q", expected.logical, field.FieldType, expected.typ)
		}
		if field.Physical.Column != expected.physical || field.Physical.Storage != "projection" {
			t.Fatalf("field %q physical = %#v, want column=%q storage=projection", expected.logical, field.Physical, expected.physical)
		}
	}
	for name, field := range fields {
		if field.Physical.Storage == "raw" {
			t.Fatalf("encrypted schema must not expose raw-backed field %q", name)
		}
	}
	if _, ok := fields["message"]; ok {
		t.Fatal("encrypted schema must not include unprojected raw field 'message'")
	}

	// store_raw: false must also exclude raw-backed fields even if encryptRaw is false.
	noRawCfg := baseCfg
	noRawCfg.duckDBStoreRaw = false
	noRawDoc := buildCollectorLQLSchema(noRawCfg, false)
	_, noRawFields := extractSchemaFields(t, noRawDoc)
	if _, ok := noRawFields["message"]; ok {
		t.Fatal("store_raw=false schema must not include raw-backed field 'message'")
	}

	// Plaintext raw (encryptRaw=false && store_raw=true) may include raw-backed fields.
	plaintextDoc := buildCollectorLQLSchema(baseCfg, false)
	_, plaintextFields := extractSchemaFields(t, plaintextDoc)
	msg, ok := plaintextFields["message"]
	if !ok {
		t.Fatal("plaintext raw schema should include raw-backed field 'message'")
	}
	if msg.Physical.Column != "raw" || msg.Physical.Storage != "raw" {
		t.Fatalf("message physical = %#v, want column=raw storage=raw", msg.Physical)
	}
}

func TestLQLEnsureSchemaContextEncryptedRawScopedQuery(t *testing.T) {
	ctx := context.Background()
	cfg := testCollectorDuckDBLQLConfig(t, testLQLBinary(t))
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	if err := ensureSchemaContext(ctx, db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}

	sinkCfg := withOwnershipProjections(cfg)
	sink, err := duckdb.New(duckdb.Config{
		DB:         db,
		Driver:     "duckdb",
		Table:      sinkCfg.duckDBTable,
		StoreRaw:   sinkCfg.duckDBStoreRaw,
		RawColumn:  sinkCfg.duckDBRawColumn,
		Schema:     sinkCfg.duckDBSchema,
		EncryptRaw: true,
		EncryptKey: sinkCfg.storageEncryptionKey,
	})
	if err != nil {
		t.Fatalf("create duckdb sink: %v", err)
	}
	defer func() { _ = sink.Close(ctx) }()

	events := []string{
		`{"event_id":"evt-1","timestamp":"2026-05-11T00:00:00Z","event":"checkout.failed","level":"error","service":"checkout","status_code":500,"duration_ms":42.5,"collector":"acme","environment":"prod","message":"card declined"}`,
		`{"event_id":"evt-2","timestamp":"2026-05-11T00:01:00Z","event":"checkout.ok","level":"info","service":"checkout","status_code":200,"duration_ms":10.0,"collector":"acme","environment":"prod","message":"ok"}`,
		`{"event_id":"evt-3","timestamp":"2026-05-11T00:02:00Z","event":"checkout.failed","level":"error","service":"checkout","status_code":500,"duration_ms":15.0,"collector":"other","environment":"prod","message":"other tenant"}`,
		`{"event_id":"evt-4","timestamp":"2026-05-11T00:03:00Z","event":"checkout.failed","level":"error","service":"checkout","status_code":500,"duration_ms":18.0,"collector":"acme","environment":"staging","message":"staging"}`,
	}
	for _, payload := range events {
		if err := sink.WriteEvent(ctx, []byte(payload), nil); err != nil {
			t.Fatalf("write event: %v", err)
		}
	}

	// Verify raw rows are encrypted at rest rather than plaintext JSON.
	var storedRaw string
	if err := db.QueryRowContext(ctx, `SELECT "raw" FROM "events" WHERE "event_id" = 'evt-1'`).Scan(&storedRaw); err != nil {
		t.Fatalf("read raw column: %v", err)
	}
	if strings.Contains(storedRaw, "card declined") {
		t.Fatalf("expected encrypted raw payload, found plaintext: %q", storedRaw)
	}

	compiler, err := newLQLStdioCompiler(ctx, cfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	plan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where level = "error"`,
		Target: "duckdb",
		Limit:  10,
		Scope:  LQLScope{Collector: "acme", Environment: "prod"},
	})
	if err != nil {
		t.Fatalf("compile scoped query: %v", err)
	}
	if strings.Contains(plan.SQL, `"events"."ts"`) {
		t.Fatalf("compiled SQL must not reference events.ts: %s", plan.SQL)
	}
	if strings.Contains(plan.SQL, "json_extract_string") {
		t.Fatalf("compiled SQL must not emit json_extract_string when EncryptRaw is enabled: %s", plan.SQL)
	}

	rows, err := db.QueryContext(ctx, plan.SQL, plan.Args...)
	if err != nil {
		t.Fatalf("execute compiled query: %v\nSQL: %s\nargs: %#v", err, plan.SQL, plan.Args)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("rows.Columns: %v", err)
	}
	eventIDIdx := -1
	for i, col := range cols {
		if col == "event_id" {
			eventIDIdx = i
			break
		}
	}
	if eventIDIdx < 0 {
		t.Fatalf("expected event_id in output columns, got %v", cols)
	}
	var gotIDs []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		if s, ok := vals[eventIDIdx].(string); ok {
			gotIDs = append(gotIDs, s)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	if len(gotIDs) != 1 || gotIDs[0] != "evt-1" {
		t.Fatalf("got event_ids %v, want [evt-1]", gotIDs)
	}
}

func TestHandleLQLQueryRejectsUnprojectedFieldWithEncryptRaw(t *testing.T) {
	ctx := context.Background()
	cfg := testCollectorDuckDBLQLConfig(t, testLQLBinary(t))
	cfg.authEnabled = false

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchemaContext(ctx, db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}

	compiler, err := newLQLStdioCompiler(ctx, cfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	state := &collectorState{
		cfg: cfg,
		queryConnection: &database.SQL{
			DB: db,
			Info: database.Metadata{
				Name: "primary", Backend: "duckdb", Table: cfg.duckDBTable,
				Enabled: true, Primary: true, Capabilities: []string{"query"},
			},
		},
		lqlCompiler: compiler,
	}

	req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | where message = \"secret\"","limit":10}`))
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
	rec := httptest.NewRecorder()
	state.HandleLQLQuery(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Error       string          `json:"error"`
		Diagnostics []LQLDiagnostic `json:"diagnostics"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode error response: %v (body=%s)", err, rec.Body.String())
	}
	if payload.Error != "lql_compile_failed" || len(payload.Diagnostics) == 0 {
		t.Fatalf("expected structured lql_compile_failed diagnostics, got %#v", payload)
	}
	if !strings.Contains(payload.Diagnostics[0].Message, "message") {
		t.Fatalf("expected diagnostic mentioning unprojected field 'message', got %q", payload.Diagnostics[0].Message)
	}
}

func TestLQLCustomSchemaAndPlaintextRawExtraction(t *testing.T) {
	ctx := context.Background()
	binary := testLQLBinary(t)

	// 1. Custom DuckDB schema with store_raw: false compiles without compiler changes.
	customCfg := testLQLConfig(t, binary)
	customCfg.duckDBTable = "custom_events"
	customCfg.duckDBStoreRaw = false
	customCfg.duckDBSchema = map[string]string{
		"timestamp": "timestamp",
		"sev":       "severity",
		"svc":       "service",
	}
	customCfg.duckDBColumnTypes = map[string]string{
		"timestamp": "TIMESTAMP",
	}

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchemaContext(ctx, db, customCfg); err != nil {
		t.Fatalf("ensureSchemaContext custom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "custom_events" ("timestamp", "sev", "svc", "collector", "environment") VALUES ('2026-05-11 00:00:00', 'fatal', 'billing', 'acme', 'prod')`); err != nil {
		t.Fatalf("insert custom row: %v", err)
	}

	compiler, err := newLQLStdioCompiler(ctx, customCfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler custom: %v", err)
	}
	defer compiler.Close(ctx)

	plan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where severity = "fatal" | project service, severity`,
		Target: "duckdb",
		Limit:  5,
		Scope:  LQLScope{Collector: "acme", Environment: "prod"},
	})
	if err != nil {
		t.Fatalf("compile custom schema query: %v", err)
	}
	rows, err := db.QueryContext(ctx, plan.SQL, plan.Args...)
	if err != nil {
		t.Fatalf("execute custom schema query: %v\nSQL: %s", err, plan.SQL)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("expected 1 row from custom_events")
	}
	var svc, sev string
	if err := rows.Scan(&svc, &sev); err != nil {
		t.Fatalf("scan custom row: %v", err)
	}
	if svc != "billing" || sev != "fatal" {
		t.Fatalf("got (%q, %q), want (billing, fatal)", svc, sev)
	}

	// 2. Plaintext raw storage allows raw-backed extraction with table-qualified raw column.
	rawCfg := testCollectorDuckDBLQLConfig(t, binary)
	rawSchema := buildCollectorLQLSchema(rawCfg, false)
	rawDB, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open raw duckdb: %v", err)
	}
	defer rawDB.Close()
	if err := ensureSchemaContext(ctx, rawDB, rawCfg); err != nil {
		t.Fatalf("ensureSchemaContext raw: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `INSERT INTO "events" ("event_id", "level", "collector", "environment", "raw") VALUES ('evt-raw-1', 'error', 'acme', 'prod', '{"message":"boom"}')`); err != nil {
		t.Fatalf("insert plaintext raw row: %v", err)
	}
	rawPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where message = "boom" | project event_id, message`,
		Target: "duckdb",
		Limit:  5,
		Scope:  LQLScope{Collector: "acme", Environment: "prod"},
		Schema: rawSchema,
	})
	if err != nil {
		t.Fatalf("compile plaintext raw query: %v", err)
	}
	if !strings.Contains(rawPlan.SQL, `json_extract_string("events"."raw", '$.message')`) {
		t.Fatalf("expected table-qualified raw extraction, got: %s", rawPlan.SQL)
	}
	rawRows, err := rawDB.QueryContext(ctx, rawPlan.SQL, rawPlan.Args...)
	if err != nil {
		t.Fatalf("execute plaintext raw query: %v\nSQL: %s", err, rawPlan.SQL)
	}
	defer rawRows.Close()
	if !rawRows.Next() {
		t.Fatalf("expected 1 row from plaintext raw query")
	}
	var evtID, msg string
	if err := rawRows.Scan(&evtID, &msg); err != nil {
		t.Fatalf("scan plaintext raw row: %v", err)
	}
	if evtID != "evt-raw-1" || msg != "boom" {
		t.Fatalf("got (%q, %q), want (evt-raw-1, boom)", evtID, msg)
	}
}
