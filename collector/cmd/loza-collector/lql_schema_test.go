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
	cfg := withOwnershipProjections(runtimeConfigFromFile(defaults))
	primaryConn := &fakeDatabaseConnection{
		info: database.Metadata{Name: "primary", Backend: "duckdb", Table: cfg.duckDBTable, Primary: true},
	}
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
		if field.Physical.Storage != "projection" {
			t.Fatalf("field %q has storage %q, want projection (no raw mappings allowed)", field.Name, field.Physical.Storage)
		}
		byName[field.Name] = field
	}

	expected := map[string]struct {
		column    string
		fieldType string
	}{
		"collector":         {column: "collector", fieldType: "string"},
		"environment":       {column: "environment", fieldType: "string"},
		"event":             {column: "event_name", fieldType: "string"},
		"event_id":          {column: "event_id", fieldType: "string"},
		"timestamp":         {column: "timestamp", fieldType: "timestamp"},
		"level":             {column: "level", fieldType: "string"},
		"service":           {column: "service", fieldType: "string"},
		"status_code":       {column: "status_code", fieldType: "int"},
		"http.status_code":  {column: "http_status", fieldType: "int"},
		"duration_ms":       {column: "duration_ms", fieldType: "float"},
		"deployment.region": {column: "region", fieldType: "string"},
		"http.host":         {column: "host", fieldType: "string"},
		"method":            {column: "http_method", fieldType: "string"},
		"path":              {column: "http_path", fieldType: "string"},
	}
	for logical, want := range expected {
		got, exists := byName[logical]
		if !exists {
			t.Fatalf("missing expected projected field %q", logical)
		}
		if got.Physical.Column != want.column || got.FieldType != want.fieldType {
			t.Fatalf("field %q = (col=%q, type=%q), want (col=%q, type=%q)",
				logical, got.Physical.Column, got.FieldType, want.column, want.fieldType)
		}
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
				"level":  "level",
				"region": "deployment.region",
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
	state := &collectorState{
		cfg: collectorConfig{databaseConnections: parsed},
	}

	tests := []struct {
		name       string
		backend    string
		wantTable  string
		wantFields map[string]struct {
			column    string
			fieldType string
		}
	}{
		{
			name:      "pg-default",
			backend:   "postgres",
			wantTable: "loza_events",
			wantFields: map[string]struct {
				column    string
				fieldType string
			}{
				"collector":        {column: "collector", fieldType: "string"},
				"environment":      {column: "environment", fieldType: "string"},
				"event":            {column: "event_name", fieldType: "string"},
				"http.status_code": {column: "http_status", fieldType: "int"},
				"service":          {column: "service", fieldType: "string"},
			},
		},
		{
			name:      "pg-custom",
			backend:   "postgres",
			wantTable: "audit_pg_events",
			wantFields: map[string]struct {
				column    string
				fieldType string
			}{
				"collector":         {column: "collector", fieldType: "string"},
				"environment":       {column: "environment", fieldType: "string"},
				"level":             {column: "level", fieldType: "string"},
				"deployment.region": {column: "region", fieldType: "string"},
			},
		},
		{
			name:      "ch-default",
			backend:   "clickhouse",
			wantTable: "loza_events",
			wantFields: map[string]struct {
				column    string
				fieldType string
			}{
				"collector":   {column: "collector", fieldType: "string"},
				"environment": {column: "environment", fieldType: "string"},
				"event":       {column: "event_name", fieldType: "string"},
				"duration_ms": {column: "duration_ms", fieldType: "float"},
			},
		},
		{
			name:      "ch-custom",
			backend:   "clickhouse",
			wantTable: "telemetry_ch_events",
			wantFields: map[string]struct {
				column    string
				fieldType string
			}{
				"collector":   {column: "collector", fieldType: "string"},
				"environment": {column: "environment", fieldType: "string"},
				"level":       {column: "level", fieldType: "string"},
			},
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
				if field.Physical.Storage != "projection" {
					t.Fatalf("field %q has storage %q, want projection", field.Name, field.Physical.Storage)
				}
				got[field.Name] = field
			}
			for logical, want := range tt.wantFields {
				field, ok := got[logical]
				if !ok {
					t.Fatalf("missing field %q in %#v", logical, src.Fields)
				}
				if field.Physical.Column != want.column || field.FieldType != want.fieldType {
					t.Fatalf("field %q = (col=%q, type=%q), want (col=%q, type=%q)",
						logical, field.Physical.Column, field.FieldType, want.column, want.fieldType)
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
	framed := &lqlStdioCompiler{
		workers: []*lqlStdioWorker{worker},
		pool:    pool,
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

	tests := []struct {
		name            string
		target          string
		table           string
		env             string
		wantTableToken  string
		wantCollector   string
		wantEnvironment string
	}{
		{
			name:            "duckdb default table with env",
			target:          "duckdb",
			table:           "",
			env:             "prod",
			wantTableToken:  `FROM "events"`,
			wantCollector:   `"collector"`,
			wantEnvironment: `"environment"`,
		},
		{
			name:            "postgres default loza_events table",
			target:          "postgres",
			table:           "",
			env:             "prod",
			wantTableToken:  `FROM "loza_events"`,
			wantCollector:   `"collector"`,
			wantEnvironment: `"environment"`,
		},
		{
			name:            "postgres custom table without env",
			target:          "postgres",
			table:           "custom_pg_events",
			env:             "",
			wantTableToken:  `FROM "custom_pg_events"`,
			wantCollector:   `"collector"`,
			wantEnvironment: "",
		},
		{
			name:            "clickhouse default loza_events table",
			target:          "clickhouse",
			table:           "",
			env:             "prod",
			wantTableToken:  "FROM `loza_events`",
			wantCollector:   "`collector`",
			wantEnvironment: "`environment`",
		},
		{
			name:            "clickhouse custom table",
			target:          "clickhouse",
			table:           "custom_ch_events",
			env:             "staging",
			wantTableToken:  "FROM `custom_ch_events`",
			wantCollector:   "`collector`",
			wantEnvironment: "`environment`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    tt.target,
				Table:      tt.table,
				EncryptRaw: true,
				Schema: map[string]string{
					"level":       "level",
					"event_name":  "event",
					"http_status": "http.status_code",
				},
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
}
