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
		"error.type":        {column: "error_type", fieldType: "string"},
		"error.stack":       {column: "error_stack", fieldType: "string"},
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
					"message":     "secret-raw-message",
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

			// 4. Query referencing projected error.stack (projected in loza-collector.defaults.yaml) succeeds
			projStackReq := httptest.NewRequest(http.MethodPost, "/lql/query",
				strings.NewReader(`{"query":"from events | where error.stack = \"secret-stack-trace\" | project event_id, error.stack"}`))
			projStackReq = projStackReq.WithContext(publichttp.WithAuthorizedCollector(projStackReq.Context(), "acme", "prod"))
			projStackRec := httptest.NewRecorder()
			state.HandleLQLQuery(projStackRec, projStackReq)
			if projStackRec.Code != http.StatusOK {
				t.Fatalf("projected error.stack status = %d, want 200; body = %s", projStackRec.Code, projStackRec.Body.String())
			}
			var projStackResp struct {
				RowCount int              `json:"row_count"`
				Rows     []map[string]any `json:"rows"`
			}
			if err := json.Unmarshal(projStackRec.Body.Bytes(), &projStackResp); err != nil {
				t.Fatalf("decode projected error.stack response: %v", err)
			}
			if projStackResp.RowCount != 1 || len(projStackResp.Rows) != 1 ||
				projStackResp.Rows[0]["event_id"] != "evt-acme-prod" ||
				projStackResp.Rows[0]["error.stack"] != "secret-stack-trace" {
				t.Fatalf("unexpected projected error.stack rows: %#v", projStackResp)
			}

			// 5. Query referencing an unprojected field (message is not projected in loza-collector.defaults.yaml)
			// returns LQL compile diagnostics (HTTP 400), not a DB error
			unprojReq := httptest.NewRequest(http.MethodPost, "/lql/query",
				strings.NewReader(`{"query":"from events | where message = \"secret-raw-message\""}`))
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
			if !strings.Contains(diagResp.Diagnostics[0].Message, "message") {
				t.Fatalf("expected diagnostic mentioning unprojected field 'message', got %q", diagResp.Diagnostics[0].Message)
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

func TestAdaptLegacyLQLPlanToSchemaTargetsQuotingAndParamOrder(t *testing.T) {
	schemaFor := func(backend, table string, storeRaw, encryptRaw bool) *LQLSchemaDocument {
		t.Helper()
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    backend,
			Table:      table,
			RawColumn:  "raw",
			StoreRaw:   storeRaw,
			EncryptRaw: encryptRaw,
			Schema: map[string]string{
				"ev_name":     "event",
				"http_status": "http.status_code",
				"level":       "level",
				"err_stack":   "error.stack",
			},
			ColumnTypes: map[string]string{
				"http.status_code": "INTEGER",
			},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(%s): %v", backend, err)
		}
		return doc
	}

	t.Run("postgres custom table with omitted environment and preserved $N placeholders", func(t *testing.T) {
		legacy := `SELECT * FROM (SELECT q."event", q."http.status_code" FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = $1)) AS q WHERE (q."level" = $2)) AS q) AS q LIMIT $3`
		adapted, err := adaptLegacyLQLPlanToSchema(legacy, "postgres", schemaFor("postgres", "audit_pg_events", false, true), []LQLColumn{
			{Name: "event", Type: "string"},
			{Name: "http.status_code", Type: "int"},
		}, LQLScope{Collector: "acme"})
		if err != nil {
			t.Fatalf("adaptLegacyLQLPlanToSchema: %v", err)
		}
		for _, want := range []string{
			`FROM "audit_pg_events"`,
			`"audit_pg_events"."collector" AS "collector"`,
			`"audit_pg_events"."ev_name" AS "event"`,
			`"audit_pg_events"."http_status" AS "http.status_code"`,
			`"audit_pg_events"."level" AS "level"`,
			`q."collector" = $1`,
			`q."level" = $2`,
			`LIMIT $3`,
		} {
			if !strings.Contains(adapted, want) {
				t.Fatalf("adapted postgres SQL missing %q:\n%s", want, adapted)
			}
		}
		if strings.Contains(strings.ToLower(adapted), "environment") {
			t.Fatalf("adapted postgres SQL unexpectedly included unreferenced environment column:\n%s", adapted)
		}
	})

	t.Run("clickhouse custom table uses backtick quoting and preserves named placeholders", func(t *testing.T) {
		legacy := `SELECT * FROM (SELECT q."event", q."http.status_code" FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE ((q."collector" = {p0:String}) AND (q."environment" = {p1:String}))) AS q WHERE (q."level" = {p2:String})) AS q) AS q LIMIT {p3:Int64}`
		adapted, err := adaptLegacyLQLPlanToSchema(legacy, "clickhouse", schemaFor("clickhouse", "custom_ch_events", false, true), []LQLColumn{
			{Name: "event", Type: "string"},
			{Name: "http.status_code", Type: "int"},
		}, LQLScope{Collector: "acme", Environment: "prod"})
		if err != nil {
			t.Fatalf("adaptLegacyLQLPlanToSchema: %v", err)
		}
		for _, want := range []string{
			"FROM `custom_ch_events`",
			"`custom_ch_events`.`collector` AS `collector`",
			"`custom_ch_events`.`environment` AS `environment`",
			"`custom_ch_events`.`ev_name` AS `event`",
			"`custom_ch_events`.`http_status` AS `http.status_code`",
			"`custom_ch_events`.`level` AS `level`",
			"{p0:String}",
			"{p1:String}",
			"{p2:String}",
			"{p3:Int64}",
		} {
			if !strings.Contains(adapted, want) {
				t.Fatalf("adapted clickhouse SQL missing %q:\n%s", want, adapted)
			}
		}
	})

	t.Run("plaintext raw extraction emits dialect-specific nested JSON path expressions", func(t *testing.T) {
		legacy := `SELECT * FROM (SELECT q."error.code" FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."error.code" = ?)) AS q) AS q LIMIT ?`
		for _, tc := range []struct {
			target string
			want   string
		}{
			{target: "duckdb", want: `CASE WHEN json_valid("events"."raw") THEN json_extract_string("events"."raw", '$.error.code') END AS "error.code"`},
			{target: "postgres", want: `("loza_events"."raw"::jsonb -> 'error' ->> 'code') AS "error.code"`},
			{target: "clickhouse", want: "JSONExtract(`loza_events`.`raw`, 'error', 'code', 'Nullable(String)') AS `error.code`"},
		} {
			adapted, err := adaptLegacyLQLPlanToSchema(legacy, tc.target, schemaFor(tc.target, "", true, false), []LQLColumn{{Name: "error.code", Type: "string"}}, LQLScope{})
			if err != nil {
				t.Fatalf("adaptLegacyLQLPlanToSchema(%s): %v", tc.target, err)
			}
			if !strings.Contains(adapted, tc.want) {
				t.Fatalf("adapted %s raw SQL missing %q:\n%s", tc.target, tc.want, adapted)
			}
		}
	})

	t.Run("does not rewrite token inside single-quoted string literal and is no-op on schema-aware SQL", func(t *testing.T) {
		schemaAware := `SELECT * FROM (SELECT "events"."event_name" AS "event" FROM "events") AS q WHERE (q."event" = '(SELECT * FROM "events") AS q')`
		adapted, err := adaptLegacyLQLPlanToSchema(schemaAware, "duckdb", schemaFor("duckdb", "custom_events", false, true), nil, LQLScope{})
		if err != nil {
			t.Fatalf("adaptLegacyLQLPlanToSchema: %v", err)
		}
		if adapted != schemaAware {
			t.Fatalf("schema-aware SQL with quoted literal was modified:\ngot:  %s\nwant: %s", adapted, schemaAware)
		}
	})

	t.Run("rejects unsafe schema identifiers fail-closed", func(t *testing.T) {
		legacy := `SELECT * FROM (SELECT * FROM "events") AS q LIMIT ?`
		badTable := &LQLSchemaDocument{
			SchemaVersion: "v1",
			Sources: map[string]LQLSchemaSource{
				"events": {Physical: `events"; DROP TABLE events; --`},
			},
		}
		if _, err := adaptLegacyLQLPlanToSchema(legacy, "duckdb", badTable, nil, LQLScope{}); err == nil {
			t.Fatal("expected unsafe physical table name to be rejected")
		}

		badCol := &LQLSchemaDocument{
			SchemaVersion: "v1",
			Sources: map[string]LQLSchemaSource{
				"events": {
					Physical: "events",
					Fields: []LQLSchemaField{{
						Name:      "level",
						FieldType: "string",
						Physical:  LQLSchemaPhysical{Column: `level" FROM x --`, Storage: "projection"},
					}},
				},
			},
		}
		if _, err := adaptLegacyLQLPlanToSchema(`SELECT q."level" FROM (SELECT * FROM "events") AS q`, "duckdb", badCol, nil, LQLScope{}); err == nil {
			t.Fatal("expected unsafe physical column name to be rejected")
		}
	})
}

func TestLQLBridgeEndToEndCustomSchemaOwnershipAndParamOrder(t *testing.T) {
	ctx := context.Background()
	binary := testLQLBinary(t)

	customCfg := testLQLConfig(t, binary)
	customCfg.duckDBTable = "tenant_custom_events"
	customCfg.duckDBStoreRaw = false
	customCfg.duckDBSchema = map[string]string{
		"ev_id":     "event_id",
		"sev":       "severity",
		"svc":       "service",
		"err_kind":  "error.type",
		"err_trace": "error.stack",
	}

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchemaContext(ctx, db, customCfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}
	rowsToInsert := [][]any{
		{"evt-1", "fatal", "billing", "TimeoutError", `(SELECT * FROM "events") AS q`, "acme", "prod"},
		{"evt-2", "fatal", "billing", "TimeoutError", "other-stack", "acme", "staging"},
		{"evt-3", "fatal", "billing", "TimeoutError", `(SELECT * FROM "events") AS q`, "other", "prod"},
	}
	for _, r := range rowsToInsert {
		if _, err := db.ExecContext(ctx, `INSERT INTO "tenant_custom_events" ("ev_id", "sev", "svc", "err_kind", "err_trace", "collector", "environment") VALUES (?, ?, ?, ?, ?, ?, ?)`, r...); err != nil {
			t.Fatalf("insert row: %v", err)
		}
	}

	compiler, err := newLQLStdioCompiler(ctx, customCfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	// 1. Parameterized custom-schema query with dotted error fields and a parameter
	//    whose value is literally `(SELECT * FROM "events") AS q`.
	plan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where service = $svc and severity = "fatal" and error.stack = $needle | project event_id, error.type, error.stack`,
		Target: "duckdb",
		Limit:  5,
		Parameters: map[string]QueryValue{
			"svc":    {Type: "string", Value: "billing"},
			"needle": {Type: "string", Value: `(SELECT * FROM "events") AS q`},
		},
		Scope: LQLScope{Collector: "acme", Environment: "prod"},
	})
	if err != nil {
		t.Fatalf("Compile custom schema query: %v", err)
	}
	rows, err := db.QueryContext(ctx, plan.SQL, plan.Args...)
	if err != nil {
		t.Fatalf("execute custom schema query: %v\nSQL: %s\nArgs: %#v", err, plan.SQL, plan.Args)
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		t.Fatalf("rows.Columns: %v", err)
	}
	if len(cols) != 3 || cols[0] != "event_id" || cols[1] != "error.type" || cols[2] != "error.stack" {
		rows.Close()
		t.Fatalf("columns = %v, want [event_id error.type error.stack]", cols)
	}
	var gotCount int
	for rows.Next() {
		var id, errType, errStack string
		if err := rows.Scan(&id, &errType, &errStack); err != nil {
			rows.Close()
			t.Fatalf("scan row: %v", err)
		}
		if id != "evt-1" || errType != "TimeoutError" || errStack != `(SELECT * FROM "events") AS q` {
			rows.Close()
			t.Fatalf("unexpected row: (%q, %q, %q)", id, errType, errStack)
		}
		gotCount++
	}
	rows.Close()
	if gotCount != 1 {
		t.Fatalf("got %d rows, want 1 (scoped to acme/prod)", gotCount)
	}

	// 2. Mixed where + summarize group-by on custom-mapped dotted fields.
	aggPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where severity = "fatal" | summarize total = count() by error.type`,
		Target: "duckdb",
		Limit:  5,
		Scope:  LQLScope{Collector: "acme"},
	})
	if err != nil {
		t.Fatalf("Compile aggregate query: %v", err)
	}
	aggRows, err := db.QueryContext(ctx, aggPlan.SQL, aggPlan.Args...)
	if err != nil {
		t.Fatalf("execute aggregate query: %v\nSQL: %s\nArgs: %#v", err, aggPlan.SQL, aggPlan.Args)
	}
	if !aggRows.Next() {
		aggRows.Close()
		t.Fatal("expected 1 aggregate row")
	}
	var aggType string
	var aggTotal int64
	if err := aggRows.Scan(&aggType, &aggTotal); err != nil {
		aggRows.Close()
		t.Fatalf("scan aggregate row: %v", err)
	}
	aggRows.Close()
	if aggType != "TimeoutError" || aggTotal != 2 {
		t.Fatalf("aggregate row = (%q, %d), want (TimeoutError, 2 across acme prod+staging)", aggType, aggTotal)
	}

	// 3. Verify PostgreSQL and ClickHouse bind parameter order and identifier quoting.
	for _, tc := range []struct {
		target     string
		table      string
		wantTable  string
		wantCol    string
		wantParams int
	}{
		{target: "postgres", table: "pg_custom_events", wantTable: `FROM "pg_custom_events"`, wantCol: `"pg_custom_events"."ev_id" AS "event_id"`, wantParams: 5},
		{target: "clickhouse", table: "ch_custom_events", wantTable: "FROM `ch_custom_events`", wantCol: "`ch_custom_events`.`ev_id` AS `event_id`", wantParams: 5},
	} {
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    tc.target,
			Table:      tc.table,
			EncryptRaw: true,
			Schema:     customCfg.duckDBSchema,
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(%s): %v", tc.target, err)
		}
		targetPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | where service = $svc and severity = "fatal" | project event_id, error.type`,
			Target: tc.target,
			Limit:  7,
			Parameters: map[string]QueryValue{
				"svc": {Type: "string", Value: "billing"},
			},
			Schema: doc,
			Scope:  LQLScope{Collector: "acme", Environment: "prod"},
		})
		if err != nil {
			t.Fatalf("Compile(%s): %v", tc.target, err)
		}
		if !strings.Contains(targetPlan.SQL, tc.wantTable) || !strings.Contains(targetPlan.SQL, tc.wantCol) {
			t.Fatalf("%s SQL missing expected table/column mapping:\n%s", tc.target, targetPlan.SQL)
		}
		if len(targetPlan.Args) != tc.wantParams {
			t.Fatalf("%s args count = %d, want %d: %#v\nSQL: %s", tc.target, len(targetPlan.Args), tc.wantParams, targetPlan.Args, targetPlan.SQL)
		}
	}
}

func TestLQLBridgePlaintextRawArrayAndDynamicEndToEnd(t *testing.T) {
	ctx := context.Background()
	binary := testLQLBinary(t)

	rawCfg := testCollectorDuckDBLQLConfig(t, binary)
	rawSchema := buildCollectorLQLSchema(rawCfg, false)
	if rawSchema == nil {
		t.Fatal("buildCollectorLQLSchema returned nil")
	}

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchemaContext(ctx, db, rawCfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}

	seedRows := []struct {
		id        string
		collector string
		env       string
		raw       string
	}{
		{
			id:        "evt-nonempty",
			collector: "acme",
			env:       "prod",
			raw:       `{"event_id":"evt-nonempty","errors":[{"code":"E_TIMEOUT","retriable":true},{"code":"E_RETRY","count":2}],"checkpoints":["auth","charge"],"source":{"sdk":{"name":"loza-go","version":"1.0"}}}`,
		},
		{
			id:        "evt-empty",
			collector: "acme",
			env:       "prod",
			raw:       `{"event_id":"evt-empty","errors":[],"checkpoints":null,"source":{"sdk":"go-sdk"}}`,
		},
		{
			id:        "evt-missing",
			collector: "acme",
			env:       "prod",
			raw:       `{"event_id":"evt-missing"}`,
		},
		{
			id:        "evt-wrongtype",
			collector: "acme",
			env:       "prod",
			raw:       `{"event_id":"evt-wrongtype","errors":"not-an-array","checkpoints":123,"source":{"sdk":null}}`,
		},
		{
			id:        "evt-other-tenant",
			collector: "other",
			env:       "prod",
			raw:       `{"event_id":"evt-other-tenant","errors":[{"code":"E_OTHER"}],"checkpoints":["other"],"source":{"sdk":"go-sdk"}}`,
		},
		{
			id:        "evt-staging",
			collector: "acme",
			env:       "staging",
			raw:       `{"event_id":"evt-staging","errors":[{"code":"E_STAGING"}],"checkpoints":["stage"],"source":{"sdk":"go-sdk"}}`,
		},
	}
	for _, row := range seedRows {
		if _, err := db.ExecContext(ctx, `INSERT INTO "events" ("event_id", "collector", "environment", "raw") VALUES (?, ?, ?, ?)`, row.id, row.collector, row.env, row.raw); err != nil {
			t.Fatalf("insert %s: %v", row.id, err)
		}
	}

	compiler, err := newLQLStdioCompiler(ctx, rawCfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	scope := LQLScope{Collector: "acme", Environment: "prod"}
	queryConn := &database.SQL{
		DB:   db,
		Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: rawCfg.duckDBTable, Enabled: true, Primary: true},
	}

	// 1. Filter by array_length(errors) > 0 and project raw array<dynamic> fields.
	nonEmptyPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where array_length(errors) > 0 | project event_id, errors, checkpoints`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile array_length(errors) > 0: %v", err)
	}
	if strings.Contains(nonEmptyPlan.SQL, `json_extract_string("events"."raw", '$.errors')`) {
		t.Fatalf("raw array<dynamic> must not fall back to json_extract_string:\n%s", nonEmptyPlan.SQL)
	}
	nonEmptyRes, err := queryConn.QueryWithLimit(ctx, 10, nonEmptyPlan.SQL, nonEmptyPlan.Args...)
	if err != nil {
		t.Fatalf("execute array_length(errors) > 0: %v\nSQL: %s\nArgs: %#v", err, nonEmptyPlan.SQL, nonEmptyPlan.Args)
	}
	if len(nonEmptyRes.Rows) != 1 {
		t.Fatalf("array_length(errors) > 0 row count = %d, want 1; rows = %#v", len(nonEmptyRes.Rows), nonEmptyRes.Rows)
	}
	if nonEmptyRes.Rows[0][0] != "evt-nonempty" {
		t.Fatalf("event_id = %v, want evt-nonempty", nonEmptyRes.Rows[0][0])
	}
	errSlice, ok := nonEmptyRes.Rows[0][1].([]any)
	if !ok || len(errSlice) != 2 {
		t.Fatalf("errors = %#v (%T), want 2-element slice", nonEmptyRes.Rows[0][1], nonEmptyRes.Rows[0][1])
	}
	errJSON, err := json.Marshal(errSlice)
	if err != nil {
		t.Fatalf("marshal errors slice: %v", err)
	}
	if !strings.Contains(string(errJSON), "E_TIMEOUT") || !strings.Contains(string(errJSON), "E_RETRY") {
		t.Fatalf("errors slice JSON = %s, want both E_TIMEOUT and E_RETRY elements", string(errJSON))
	}
	cpSlice, ok := nonEmptyRes.Rows[0][2].([]any)
	if !ok || len(cpSlice) != 2 {
		t.Fatalf("checkpoints = %#v (%T), want 2-element slice", nonEmptyRes.Rows[0][2], nonEmptyRes.Rows[0][2])
	}
	cpJSON, err := json.Marshal(cpSlice)
	if err != nil {
		t.Fatalf("marshal checkpoints slice: %v", err)
	}
	if !strings.Contains(string(cpJSON), "auth") || !strings.Contains(string(cpJSON), "charge") {
		t.Fatalf("checkpoints slice JSON = %s, want both auth and charge elements", string(cpJSON))
	}

	// 2. Extend with array_length(errors) and filter errors != null (includes empty array, excludes null/missing/non-array/other-tenant).
	notNullPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where errors != null | extend err_count = array_length(errors) | project event_id, err_count, errors | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile errors != null: %v", err)
	}
	notNullRes, err := queryConn.QueryWithLimit(ctx, 10, notNullPlan.SQL, notNullPlan.Args...)
	if err != nil {
		t.Fatalf("execute errors != null: %v\nSQL: %s\nArgs: %#v", err, notNullPlan.SQL, notNullPlan.Args)
	}
	if len(notNullRes.Rows) != 2 {
		t.Fatalf("errors != null row count = %d, want 2 (evt-empty, evt-nonempty); rows = %#v", len(notNullRes.Rows), notNullRes.Rows)
	}
	if notNullRes.Rows[0][0] != "evt-empty" || fmt.Sprint(notNullRes.Rows[0][1]) != "0" {
		t.Fatalf("row 0 = %#v, want (evt-empty, 0)", notNullRes.Rows[0])
	}
	emptyArr, ok := notNullRes.Rows[0][2].([]any)
	if !ok || len(emptyArr) != 0 {
		t.Fatalf("evt-empty errors = %#v (%T), want empty slice", notNullRes.Rows[0][2], notNullRes.Rows[0][2])
	}
	if notNullRes.Rows[1][0] != "evt-nonempty" || fmt.Sprint(notNullRes.Rows[1][1]) != "2" {
		t.Fatalf("row 1 = %#v, want (evt-nonempty, 2)", notNullRes.Rows[1])
	}

	// 3. Filter errors = null and checkpoints = null (matches JSON null, missing, and wrong-type values only within tenant scope).
	nullErrorsPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where errors = null | project event_id, errors | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile errors = null: %v", err)
	}
	nullErrorsRes, err := queryConn.QueryWithLimit(ctx, 10, nullErrorsPlan.SQL, nullErrorsPlan.Args...)
	if err != nil {
		t.Fatalf("execute errors = null: %v\nSQL: %s", err, nullErrorsPlan.SQL)
	}
	if len(nullErrorsRes.Rows) != 2 ||
		nullErrorsRes.Rows[0][0] != "evt-missing" || nullErrorsRes.Rows[0][1] != nil ||
		nullErrorsRes.Rows[1][0] != "evt-wrongtype" || nullErrorsRes.Rows[1][1] != nil {
		t.Fatalf("errors = null rows = %#v, want [(evt-missing, nil), (evt-wrongtype, nil)]", nullErrorsRes.Rows)
	}

	nullCPPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where checkpoints = null | project event_id, checkpoints | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile checkpoints = null: %v", err)
	}
	nullCPRes, err := queryConn.QueryWithLimit(ctx, 10, nullCPPlan.SQL, nullCPPlan.Args...)
	if err != nil {
		t.Fatalf("execute checkpoints = null: %v\nSQL: %s", err, nullCPPlan.SQL)
	}
	if len(nullCPRes.Rows) != 3 ||
		nullCPRes.Rows[0][0] != "evt-empty" || nullCPRes.Rows[0][1] != nil ||
		nullCPRes.Rows[1][0] != "evt-missing" || nullCPRes.Rows[1][1] != nil ||
		nullCPRes.Rows[2][0] != "evt-wrongtype" || nullCPRes.Rows[2][1] != nil {
		t.Fatalf("checkpoints = null rows = %#v, want [(evt-empty, nil), (evt-missing, nil), (evt-wrongtype, nil)]", nullCPRes.Rows)
	}

	// 4. Raw dynamic field (source.sdk) supports both object/string projection, null filtering, and string equality.
	dynNotNullPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where source.sdk != null | project event_id, source.sdk | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile source.sdk != null: %v", err)
	}
	dynNotNullRes, err := queryConn.QueryWithLimit(ctx, 10, dynNotNullPlan.SQL, dynNotNullPlan.Args...)
	if err != nil {
		t.Fatalf("execute source.sdk != null: %v\nSQL: %s", err, dynNotNullPlan.SQL)
	}
	if len(dynNotNullRes.Rows) != 2 ||
		dynNotNullRes.Rows[0][0] != "evt-empty" || dynNotNullRes.Rows[0][1] != "go-sdk" ||
		dynNotNullRes.Rows[1][0] != "evt-nonempty" {
		t.Fatalf("source.sdk != null rows = %#v, want [(evt-empty, go-sdk), (evt-nonempty, object)]", dynNotNullRes.Rows)
	}

	dynEqPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where source.sdk = "go-sdk" | project event_id, source.sdk`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile source.sdk = go-sdk: %v", err)
	}
	dynEqRes, err := queryConn.QueryWithLimit(ctx, 10, dynEqPlan.SQL, dynEqPlan.Args...)
	if err != nil {
		t.Fatalf("execute source.sdk = go-sdk: %v\nSQL: %s", err, dynEqPlan.SQL)
	}
	if len(dynEqRes.Rows) != 1 || dynEqRes.Rows[0][0] != "evt-empty" || dynEqRes.Rows[0][1] != "go-sdk" {
		t.Fatalf("source.sdk = go-sdk rows = %#v, want [(evt-empty, go-sdk)]", dynEqRes.Rows)
	}

	dynNullPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where source.sdk = null | project event_id, source.sdk | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile source.sdk = null: %v", err)
	}
	dynNullRes, err := queryConn.QueryWithLimit(ctx, 10, dynNullPlan.SQL, dynNullPlan.Args...)
	if err != nil {
		t.Fatalf("execute source.sdk = null: %v\nSQL: %s", err, dynNullPlan.SQL)
	}
	if len(dynNullRes.Rows) != 2 ||
		dynNullRes.Rows[0][0] != "evt-missing" || dynNullRes.Rows[0][1] != nil ||
		dynNullRes.Rows[1][0] != "evt-wrongtype" || dynNullRes.Rows[1][1] != nil {
		t.Fatalf("source.sdk = null rows = %#v, want [(evt-missing, nil), (evt-wrongtype, nil)]", dynNullRes.Rows)
	}

	// 5. Verify PostgreSQL pinned-v0.5.1 compilation preserves array/dynamic semantics,
	//    tenant scope, and bind parameter counts without falling back to text,
	//    and ClickHouse fails closed on raw array<dynamic> (cannot represent Nullable(Array))
	//    while preserving dynamic extraction with valid Enum8 JSONType semantics.
	t.Run("postgres", func(t *testing.T) {
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "postgres",
			StoreRaw:   true,
			EncryptRaw: false,
			Schema: map[string]string{
				"collector":   "collector",
				"environment": "environment",
				"event_id":    "event_id",
			},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(postgres): %v", err)
		}

		arrPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | where array_length(errors) > 0 | project event_id, errors, checkpoints`,
			Target: "postgres",
			Limit:  10,
			Schema: doc,
			Scope:  scope,
		})
		if err != nil {
			t.Fatalf("Compile(postgres) array query: %v", err)
		}
		wantArrayExpr := `CASE WHEN jsonb_typeof("loza_events"."raw"::jsonb -> 'errors') = 'array' THEN ARRAY(SELECT elem FROM jsonb_array_elements(("loza_events"."raw"::jsonb -> 'errors')) AS elem) END AS "errors"`
		if !strings.Contains(arrPlan.SQL, wantArrayExpr) {
			t.Fatalf("postgres SQL missing array extraction %q:\n%s", wantArrayExpr, arrPlan.SQL)
		}
		forbidExpr := `("loza_events"."raw"::jsonb ->> 'errors') AS "errors"`
		if strings.Contains(arrPlan.SQL, forbidExpr) {
			t.Fatalf("postgres SQL unexpectedly fell back to %q:\n%s", forbidExpr, arrPlan.SQL)
		}
		if !strings.Contains(arrPlan.SQL, `CARDINALITY(q."errors")`) {
			t.Fatalf("postgres SQL missing CARDINALITY:\n%s", arrPlan.SQL)
		}
		// Scope (collector, environment) + array_length threshold (0) + LIMIT (10) = 4 args.
		if len(arrPlan.Args) != 4 {
			t.Fatalf("postgres array query args = %d (%#v), want 4\nSQL: %s", len(arrPlan.Args), arrPlan.Args, arrPlan.SQL)
		}

		dynPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | where source.sdk != null | project event_id, source.sdk`,
			Target: "postgres",
			Limit:  10,
			Schema: doc,
			Scope:  scope,
		})
		if err != nil {
			t.Fatalf("Compile(postgres) dynamic query: %v", err)
		}
		wantDynExpr := `("loza_events"."raw"::jsonb -> 'source' ->> 'sdk') AS "source.sdk"`
		if !strings.Contains(dynPlan.SQL, wantDynExpr) {
			t.Fatalf("postgres SQL missing dynamic extraction %q:\n%s", wantDynExpr, dynPlan.SQL)
		}
		// Scope (collector, environment) + LIMIT (10) = 3 args.
		if len(dynPlan.Args) != 3 {
			t.Fatalf("postgres dynamic query args = %d (%#v), want 3\nSQL: %s", len(dynPlan.Args), dynPlan.Args, dynPlan.SQL)
		}
	})

	t.Run("clickhouse", func(t *testing.T) {
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "clickhouse",
			StoreRaw:   true,
			EncryptRaw: false,
			Schema: map[string]string{
				"collector":   "collector",
				"environment": "environment",
				"event_id":    "event_id",
			},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(clickhouse): %v", err)
		}

		// ClickHouse does not support Nullable(Array(...)); raw array queries must fail closed
		// rather than silently collapsing missing/null/non-array raw JSON values into [].
		for _, src := range []string{
			`from events | where array_length(errors) > 0 | project event_id, errors`,
			`from events | where errors = null | project event_id, errors`,
			`from events | where errors != null | project event_id, errors`,
			`from events | project errors`,
		} {
			if _, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: src,
				Target: "clickhouse",
				Limit:  10,
				Schema: doc,
				Scope:  scope,
			}); err == nil {
				t.Fatalf("Compile(clickhouse, %q) unexpectedly succeeded; want fail-closed error for raw nullable array", src)
			} else if !strings.Contains(err.Error(), `storage="projection"`) {
				t.Fatalf("Compile(clickhouse, %q) error = %q, want guidance mentioning storage=\"projection\"", src, err.Error())
			}
		}

		dynPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | where source.sdk != null | project event_id, source.sdk`,
			Target: "clickhouse",
			Limit:  10,
			Schema: doc,
			Scope:  scope,
		})
		if err != nil {
			t.Fatalf("Compile(clickhouse) dynamic query: %v", err)
		}
		wantDynExpr := "if(JSONType(`loza_events`.`raw`, 'source', 'sdk') = 'Null', NULL, if(JSONType(`loza_events`.`raw`, 'source', 'sdk') = 'String', JSONExtractString(`loza_events`.`raw`, 'source', 'sdk'), JSONExtractRaw(`loza_events`.`raw`, 'source', 'sdk'))) AS `source.sdk`"
		if !strings.Contains(dynPlan.SQL, wantDynExpr) {
			t.Fatalf("clickhouse SQL missing dynamic extraction %q:\n%s", wantDynExpr, dynPlan.SQL)
		}
		// Scope (collector, environment) + LIMIT (10) = 3 args.
		if len(dynPlan.Args) != 3 {
			t.Fatalf("clickhouse dynamic query args = %d (%#v), want 3\nSQL: %s", len(dynPlan.Args), dynPlan.Args, dynPlan.SQL)
		}
	})
}

func TestLQLBridgePlaintextRawOwnershipScopeEndToEnd(t *testing.T) {
	ctx := context.Background()
	binary := testLQLBinary(t)

	compiler, err := newLQLStdioCompiler(ctx, testLQLConfig(t, binary))
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	scopeProd := LQLScope{Collector: "acme", Environment: "prod"}
	scopeAllEnv := LQLScope{Collector: "acme"}

	t.Run("unprojected raw collector: string-only scope guard and fail-closed on collector projection", func(t *testing.T) {
		rawOnlySchema, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "duckdb",
			Table:      "raw_events",
			RawColumn:  "raw",
			StoreRaw:   true,
			EncryptRaw: false,
			Schema:     map[string]string{"event_id": "event_id"},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument: %v", err)
		}

		db, err := sql.Open("duckdb", ":memory:")
		if err != nil {
			t.Fatalf("open duckdb: %v", err)
		}
		defer db.Close()
		if _, err := db.ExecContext(ctx, `CREATE TABLE "raw_events" ("event_id" VARCHAR, "raw" VARCHAR)`); err != nil {
			t.Fatalf("create raw_events: %v", err)
		}

		seedRows := []struct {
			id  string
			raw string
		}{
			{
				id:  "evt-str-acme-prod",
				raw: `{"event_id":"evt-str-acme-prod","collector":"acme","environment":"prod","errors":[{"code":"E_ACME_STR"}],"service":"billing"}`,
			},
			{
				id:  "evt-obj-acme-prod",
				raw: `{"event_id":"evt-obj-acme-prod","collector":{"id":"acme","received_at":"2026-06-01T00:00:00Z"},"environment":"prod","errors":[{"code":"E_ACME_OBJ"}],"service":{"name":"billing"}}`,
			},
			{
				id:  "evt-str-acme-staging",
				raw: `{"event_id":"evt-str-acme-staging","collector":"acme","environment":"staging","errors":[{"code":"E_ACME_STAGE"}],"service":"billing"}`,
			},
			{
				id:  "evt-str-other-prod",
				raw: `{"event_id":"evt-str-other-prod","collector":"other","environment":"prod","errors":[{"code":"E_OTHER_STR"}],"service":"billing"}`,
			},
			{
				id:  "evt-obj-other-prod",
				raw: `{"event_id":"evt-obj-other-prod","collector":{"id":"other"},"environment":"prod","errors":[{"code":"E_OTHER_OBJ"}],"service":"billing"}`,
			},
		}
		for _, r := range seedRows {
			if _, err := db.ExecContext(ctx, `INSERT INTO "raw_events" ("event_id", "raw") VALUES (?, ?)`, r.id, r.raw); err != nil {
				t.Fatalf("insert %s: %v", r.id, err)
			}
		}

		queryConn := &database.SQL{
			DB:   db,
			Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "raw_events", Enabled: true, Primary: true},
		}

		// 1. Scoped `from events | project errors` triggers LQL102 -> injectInitialStageScope
		//    and executes cleanly in DuckDB without JSON conversion errors on object-shaped collectors.
		projErrPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | project errors`,
			Target: "duckdb",
			Limit:  10,
			Schema: rawOnlySchema,
			Scope:  scopeProd,
		})
		if err != nil {
			t.Fatalf("Compile scoped project errors: %v", err)
		}
		projErrRes, err := queryConn.QueryWithLimit(ctx, 10, projErrPlan.SQL, projErrPlan.Args...)
		if err != nil {
			t.Fatalf("execute scoped project errors: %v\nSQL: %s\nArgs: %#v", err, projErrPlan.SQL, projErrPlan.Args)
		}
		if len(projErrRes.Rows) != 1 {
			t.Fatalf("scoped project errors row count = %d, want 1 (evt-str-acme-prod only); rows = %#v", len(projErrRes.Rows), projErrRes.Rows)
		}
		errSlice, ok := projErrRes.Rows[0][0].([]any)
		if !ok || len(errSlice) != 1 {
			t.Fatalf("projected errors = %#v (%T), want 1-element slice", projErrRes.Rows[0][0], projErrRes.Rows[0][0])
		}
		encoded, err := json.Marshal(errSlice)
		if err != nil || !strings.Contains(string(encoded), "E_ACME_STR") {
			t.Fatalf("projected errors JSON = %s (err=%v), want E_ACME_STR", string(encoded), err)
		}

		// 2. Omitted environment scope returns both prod and staging string-collector rows for acme, excluding other and object-shaped collectors.
		allEnvPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | project event_id | sort event_id asc`,
			Target: "duckdb",
			Limit:  10,
			Schema: rawOnlySchema,
			Scope:  scopeAllEnv,
		})
		if err != nil {
			t.Fatalf("Compile omitted-env project event_id: %v", err)
		}
		allEnvRes, err := queryConn.QueryWithLimit(ctx, 10, allEnvPlan.SQL, allEnvPlan.Args...)
		if err != nil {
			t.Fatalf("execute omitted-env project event_id: %v\nSQL: %s", err, allEnvPlan.SQL)
		}
		if len(allEnvRes.Rows) != 2 ||
			allEnvRes.Rows[0][0] != "evt-str-acme-prod" ||
			allEnvRes.Rows[1][0] != "evt-str-acme-staging" {
			t.Fatalf("omitted-env rows = %#v, want [evt-str-acme-prod, evt-str-acme-staging]", allEnvRes.Rows)
		}

		// 3. Scoped queries that project `collector` (explicitly or via implicit SELECT *) MUST fail closed across all 3 targets.
		for _, target := range []string{"duckdb", "postgres", "clickhouse"} {
			targetSchema, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    target,
				RawColumn:  "raw",
				StoreRaw:   true,
				EncryptRaw: false,
				Schema:     map[string]string{"event_id": "event_id"},
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument(%s): %v", target, err)
			}
			for _, src := range []string{
				`from events | project event_id, collector`,
				`from events | where errors != null`,
			} {
				if _, err := compiler.Compile(ctx, LQLCompileRequest{
					Source: src,
					Target: target,
					Limit:  10,
					Schema: targetSchema,
					Scope:  scopeProd,
				}); err == nil {
					t.Fatalf("expected fail-closed error for %s scoped query %q with raw object collector", target, src)
				} else if !strings.Contains(err.Error(), `storage="projection"`) {
					t.Fatalf("%s fail-closed error for %q = %q, want guidance mentioning storage=\"projection\"", target, src, err.Error())
				}
			}

			// Non-collector-projecting scoped projection succeeds and emits string-only collector scope guard.
			// (Use `errors` on DuckDB/PostgreSQL; on ClickHouse `errors` fails closed as an unsupported raw array, so project `message`.)
			projQuery := `from events | project errors`
			if target == "clickhouse" {
				projQuery = `from events | project message`
			}
			plan, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: projQuery,
				Target: target,
				Limit:  10,
				Schema: targetSchema,
				Scope:  scopeProd,
			})
			if err != nil {
				t.Fatalf("Compile(%s) scoped projection with raw collector: %v", target, err)
			}
			switch target {
			case "postgres":
				if !strings.Contains(plan.SQL, `CASE WHEN jsonb_typeof("loza_events"."raw"::jsonb -> 'collector') = 'string' THEN ("loza_events"."raw"::jsonb ->> 'collector') END AS "collector"`) {
					t.Fatalf("postgres SQL missing string-only raw collector scope guard:\n%s", plan.SQL)
				}
			case "clickhouse":
				if !strings.Contains(plan.SQL, "if(JSONType(`loza_events`.`raw`, 'collector') = 'String', JSONExtractString(`loza_events`.`raw`, 'collector'), NULL) AS `collector`") {
					t.Fatalf("clickhouse SQL missing string-only raw collector scope guard:\n%s", plan.SQL)
				}
			}
			// Scope (collector, environment) + LIMIT (10) = 3 args.
			if len(plan.Args) != 3 {
				t.Fatalf("%s scoped projection args = %d (%#v), want 3\nSQL: %s", target, len(plan.Args), plan.Args, plan.SQL)
			}
		}
	})

	t.Run("supported fallback: projected physical ownership columns handle both raw string and raw object collector payloads", func(t *testing.T) {
		fallbackSchema, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "duckdb",
			Table:      "events",
			RawColumn:  "raw",
			StoreRaw:   true,
			EncryptRaw: false,
			Schema: map[string]string{
				"collector":   "collector",
				"environment": "environment",
				"event_id":    "event_id",
			},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument: %v", err)
		}

		db, err := sql.Open("duckdb", ":memory:")
		if err != nil {
			t.Fatalf("open duckdb: %v", err)
		}
		defer db.Close()
		if _, err := db.ExecContext(ctx, `CREATE TABLE "events" ("event_id" VARCHAR, "collector" VARCHAR, "environment" VARCHAR, "raw" VARCHAR)`); err != nil {
			t.Fatalf("create events: %v", err)
		}

		seedRows := []struct {
			id        string
			collector string
			env       string
			raw       string
		}{
			{
				id:        "evt-str-acme-prod",
				collector: "acme",
				env:       "prod",
				raw:       `{"event_id":"evt-str-acme-prod","collector":"acme","environment":"prod","errors":[{"code":"E_STR"}]}`,
			},
			{
				id:        "evt-obj-acme-prod",
				collector: "acme",
				env:       "prod",
				raw:       `{"event_id":"evt-obj-acme-prod","collector":{"id":"acme","received_at":"2026-06-01T00:00:00Z"},"environment":"prod","errors":[{"code":"E_OBJ"}]}`,
			},
			{
				id:        "evt-obj-acme-staging",
				collector: "acme",
				env:       "staging",
				raw:       `{"event_id":"evt-obj-acme-staging","collector":{"id":"acme"},"environment":"staging","errors":[{"code":"E_STAGE"}]}`,
			},
			{
				id:        "evt-spoofed-other-prod",
				collector: "other",
				env:       "prod",
				raw:       `{"event_id":"evt-spoofed-other-prod","collector":"acme","environment":"prod","errors":[{"code":"E_SPOOF"}]}`,
			},
		}
		for _, r := range seedRows {
			if _, err := db.ExecContext(ctx, `INSERT INTO "events" ("event_id", "collector", "environment", "raw") VALUES (?, ?, ?, ?)`, r.id, r.collector, r.env, r.raw); err != nil {
				t.Fatalf("insert %s: %v", r.id, err)
			}
		}

		queryConn := &database.SQL{
			DB:   db,
			Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "events", Enabled: true, Primary: true},
		}

		// 1. Scoped `from events | project errors` returns both raw string and raw object collector rows for acme/prod,
		//    excluding other/prod (even with spoofed raw collector) and acme/staging.
		projErrPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | project errors`,
			Target: "duckdb",
			Limit:  10,
			Schema: fallbackSchema,
			Scope:  scopeProd,
		})
		if err != nil {
			t.Fatalf("Compile fallback scoped project errors: %v", err)
		}
		projErrRes, err := queryConn.QueryWithLimit(ctx, 10, projErrPlan.SQL, projErrPlan.Args...)
		if err != nil {
			t.Fatalf("execute fallback scoped project errors: %v\nSQL: %s", err, projErrPlan.SQL)
		}
		if len(projErrRes.Rows) != 2 {
			t.Fatalf("fallback scoped project errors rows = %d, want 2; rows = %#v", len(projErrRes.Rows), projErrRes.Rows)
		}

		// 2. Scoped `from events | project event_id, collector` succeeds and returns both authorized rows without error.
		projColPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | project event_id, collector | sort event_id asc`,
			Target: "duckdb",
			Limit:  10,
			Schema: fallbackSchema,
			Scope:  scopeProd,
		})
		if err != nil {
			t.Fatalf("Compile fallback project event_id, collector: %v", err)
		}
		projColRes, err := queryConn.QueryWithLimit(ctx, 10, projColPlan.SQL, projColPlan.Args...)
		if err != nil {
			t.Fatalf("execute fallback project event_id, collector: %v\nSQL: %s", err, projColPlan.SQL)
		}
		if len(projColRes.Rows) != 2 ||
			projColRes.Rows[0][0] != "evt-obj-acme-prod" || projColRes.Rows[0][1] != "acme" ||
			projColRes.Rows[1][0] != "evt-str-acme-prod" || projColRes.Rows[1][1] != "acme" {
			t.Fatalf("fallback project event_id, collector rows = %#v", projColRes.Rows)
		}

		// 3. Omitted environment scope returns all 3 acme rows across prod+staging, excluding spoofed other/prod.
		allEnvPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | project event_id | sort event_id asc`,
			Target: "duckdb",
			Limit:  10,
			Schema: fallbackSchema,
			Scope:  scopeAllEnv,
		})
		if err != nil {
			t.Fatalf("Compile fallback omitted env: %v", err)
		}
		allEnvRes, err := queryConn.QueryWithLimit(ctx, 10, allEnvPlan.SQL, allEnvPlan.Args...)
		if err != nil {
			t.Fatalf("execute fallback omitted env: %v\nSQL: %s", err, allEnvPlan.SQL)
		}
		if len(allEnvRes.Rows) != 3 ||
			allEnvRes.Rows[0][0] != "evt-obj-acme-prod" ||
			allEnvRes.Rows[1][0] != "evt-obj-acme-staging" ||
			allEnvRes.Rows[2][0] != "evt-str-acme-prod" {
			t.Fatalf("fallback omitted env rows = %#v", allEnvRes.Rows)
		}

		// 4. Verify PostgreSQL and ClickHouse fallback plans project physical collector column directly.
		for _, tc := range []struct {
			target        string
			wantCollector string
		}{
			{target: "postgres", wantCollector: `"loza_events"."collector" AS "collector"`},
			{target: "clickhouse", wantCollector: "`loza_events`.`collector` AS `collector`"},
		} {
			doc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:    tc.target,
				StoreRaw:   true,
				EncryptRaw: false,
				Schema: map[string]string{
					"collector":   "collector",
					"environment": "environment",
					"event_id":    "event_id",
				},
			})
			if err != nil {
				t.Fatalf("buildLQLSchemaDocument(%s): %v", tc.target, err)
			}
			sources := []string{
				`from events | project errors`,
				`from events | project event_id, collector`,
			}
			if tc.target == "clickhouse" {
				sources = []string{
					`from events | project message`,
					`from events | project event_id, collector`,
				}
			}
			for _, src := range sources {
				plan, err := compiler.Compile(ctx, LQLCompileRequest{
					Source: src,
					Target: tc.target,
					Limit:  10,
					Schema: doc,
					Scope:  scopeProd,
				})
				if err != nil {
					t.Fatalf("Compile(%s, %q): %v", tc.target, src, err)
				}
				if !strings.Contains(plan.SQL, tc.wantCollector) {
					t.Fatalf("%s SQL for %q missing physical collector projection %q:\n%s", tc.target, src, tc.wantCollector, plan.SQL)
				}
			}
		}
	})
}

func TestLQLBridgePlaintextRawDynamicServiceAndUnsupportedTypes(t *testing.T) {
	ctx := context.Background()
	binary := testLQLBinary(t)

	compiler, err := newLQLStdioCompiler(ctx, testLQLConfig(t, binary))
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	scope := LQLScope{Collector: "acme", Environment: "prod"}

	// 1. Canonical raw dynamic `service` (unprojected, storage="raw") across DuckDB (live), PostgreSQL, and ClickHouse.
	rawServiceSchema, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:    "duckdb",
		Table:      "events",
		RawColumn:  "raw",
		StoreRaw:   true,
		EncryptRaw: false,
		Schema: map[string]string{
			"collector":   "collector",
			"environment": "environment",
			"event_id":    "event_id",
		},
	})
	if err != nil {
		t.Fatalf("buildLQLSchemaDocument: %v", err)
	}

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `CREATE TABLE "events" ("event_id" VARCHAR, "collector" VARCHAR, "environment" VARCHAR, "raw" VARCHAR)`); err != nil {
		t.Fatalf("create events: %v", err)
	}
	for _, r := range []struct{ id, col, env, raw string }{
		{"evt-svc-str", "acme", "prod", `{"event_id":"evt-svc-str","service":"billing"}`},
		{"evt-svc-obj", "acme", "prod", `{"event_id":"evt-svc-obj","service":{"name":"billing","tier":1}}`},
		{"evt-svc-null", "acme", "prod", `{"event_id":"evt-svc-null","service":null}`},
		{"evt-svc-missing", "acme", "prod", `{"event_id":"evt-svc-missing"}`},
		{"evt-svc-other", "other", "prod", `{"event_id":"evt-svc-other","service":"billing"}`},
	} {
		if _, err := db.ExecContext(ctx, `INSERT INTO "events" ("event_id", "collector", "environment", "raw") VALUES (?, ?, ?, ?)`, r.id, r.col, r.env, r.raw); err != nil {
			t.Fatalf("insert %s: %v", r.id, err)
		}
	}
	queryConn := &database.SQL{
		DB:   db,
		Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "events", Enabled: true, Primary: true},
	}

	svcEqPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where service = "billing" | project event_id, service`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawServiceSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile service = billing: %v", err)
	}
	svcEqRes, err := queryConn.QueryWithLimit(ctx, 10, svcEqPlan.SQL, svcEqPlan.Args...)
	if err != nil {
		t.Fatalf("execute service = billing: %v\nSQL: %s", err, svcEqPlan.SQL)
	}
	if len(svcEqRes.Rows) != 1 || svcEqRes.Rows[0][0] != "evt-svc-str" || svcEqRes.Rows[0][1] != "billing" {
		t.Fatalf("service = billing rows = %#v, want [(evt-svc-str, billing)]", svcEqRes.Rows)
	}

	svcNotNullPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where service != null | project event_id, service | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawServiceSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile service != null: %v", err)
	}
	svcNotNullRes, err := queryConn.QueryWithLimit(ctx, 10, svcNotNullPlan.SQL, svcNotNullPlan.Args...)
	if err != nil {
		t.Fatalf("execute service != null: %v\nSQL: %s", err, svcNotNullPlan.SQL)
	}
	if len(svcNotNullRes.Rows) != 2 ||
		svcNotNullRes.Rows[0][0] != "evt-svc-obj" ||
		svcNotNullRes.Rows[1][0] != "evt-svc-str" || svcNotNullRes.Rows[1][1] != "billing" {
		t.Fatalf("service != null rows = %#v, want [(evt-svc-obj, obj), (evt-svc-str, billing)]", svcNotNullRes.Rows)
	}

	svcNullPlan, err := compiler.Compile(ctx, LQLCompileRequest{
		Source: `from events | where service = null | project event_id, service | sort event_id asc`,
		Target: "duckdb",
		Limit:  10,
		Schema: rawServiceSchema,
		Scope:  scope,
	})
	if err != nil {
		t.Fatalf("Compile service = null: %v", err)
	}
	svcNullRes, err := queryConn.QueryWithLimit(ctx, 10, svcNullPlan.SQL, svcNullPlan.Args...)
	if err != nil {
		t.Fatalf("execute service = null: %v\nSQL: %s", err, svcNullPlan.SQL)
	}
	if len(svcNullRes.Rows) != 2 ||
		svcNullRes.Rows[0][0] != "evt-svc-missing" || svcNullRes.Rows[0][1] != nil ||
		svcNullRes.Rows[1][0] != "evt-svc-null" || svcNullRes.Rows[1][1] != nil {
		t.Fatalf("service = null rows = %#v, want [(evt-svc-missing, nil), (evt-svc-null, nil)]", svcNullRes.Rows)
	}

	// Verify PG and CH compile raw dynamic `service` with explicit dynamic extraction.
	for _, tc := range []struct {
		target   string
		wantExpr string
	}{
		{target: "postgres", wantExpr: `("loza_events"."raw"::jsonb ->> 'service') AS "service"`},
		{target: "clickhouse", wantExpr: "if(JSONType(`loza_events`.`raw`, 'service') = 'Null', NULL, if(JSONType(`loza_events`.`raw`, 'service') = 'String', JSONExtractString(`loza_events`.`raw`, 'service'), JSONExtractRaw(`loza_events`.`raw`, 'service'))) AS `service`"},
	} {
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    tc.target,
			StoreRaw:   true,
			EncryptRaw: false,
			Schema: map[string]string{
				"collector":   "collector",
				"environment": "environment",
				"event_id":    "event_id",
			},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(%s): %v", tc.target, err)
		}
		plan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | where service = "billing" | project event_id, service`,
			Target: tc.target,
			Limit:  10,
			Schema: doc,
			Scope:  scope,
		})
		if err != nil {
			t.Fatalf("Compile(%s) raw dynamic service: %v", tc.target, err)
		}
		if !strings.Contains(plan.SQL, tc.wantExpr) {
			t.Fatalf("%s SQL missing dynamic service expr %q:\n%s", tc.target, tc.wantExpr, plan.SQL)
		}
	}

	// 2. Unsupported raw field types (`decimal`, `timestamp`, `duration`, and unknown types)
	//    must fail closed rather than silently falling back to string extraction.
	for _, target := range []string{"duckdb", "postgres", "clickhouse"} {
		for _, fieldType := range []string{"decimal", "timestamp", "duration", "custom_unsupported"} {
			field := LQLSchemaField{
				Name:      "raw_typed_field",
				FieldType: fieldType,
				Nullable:  true,
				Physical:  LQLSchemaPhysical{Source: "events", Column: "raw", Storage: "raw"},
			}
			if _, err := buildLegacyBaseScanFieldExpr(quoteLQLIdentifier("events", target), field, target); err == nil {
				t.Fatalf("buildLegacyBaseScanFieldExpr(%s, %s) unexpectedly succeeded; want fail-closed error", target, fieldType)
			}
		}

		// Verify end-to-end with the real pinned v0.5.1 compiler:
		// - `decimal` is rejected by v0.5.1 itself (invalid_schema)
		// - `timestamp` and `duration` in storage="raw" are accepted by v0.5.1 and rejected fail-closed by the bridge.
		for _, tc := range []struct {
			fieldType string
			query     string
		}{
			{fieldType: "decimal", query: `from events | project raw_typed_field`},
			{fieldType: "timestamp", query: `from events | where raw_typed_field > now() - 5m | project raw_typed_field`},
			{fieldType: "duration", query: `from events | where raw_typed_field > 5s | project raw_typed_field`},
		} {
			rawTypedSchema := &LQLSchemaDocument{
				SchemaVersion: lqlSchemaVersionV1,
				Sources: map[string]LQLSchemaSource{
					"events": {
						Physical: "events",
						Fields: []LQLSchemaField{
							{
								Name:      "collector",
								FieldType: "string",
								Nullable:  true,
								Physical:  LQLSchemaPhysical{Source: "events", Column: "collector", Storage: "projection"},
							},
							{
								Name:      "environment",
								FieldType: "string",
								Nullable:  true,
								Physical:  LQLSchemaPhysical{Source: "events", Column: "environment", Storage: "projection"},
							},
							{
								Name:      "raw_typed_field",
								FieldType: tc.fieldType,
								Nullable:  true,
								Physical:  LQLSchemaPhysical{Source: "events", Column: "raw", Storage: "raw"},
							},
						},
					},
				},
			}
			if _, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: tc.query,
				Target: target,
				Limit:  10,
				Schema: rawTypedSchema,
				Scope:  scope,
			}); err == nil {
				t.Fatalf("Compile(%s, raw %s) unexpectedly succeeded; want fail-closed error", target, tc.fieldType)
			}
		}
	}
}

func TestLQLBridgeScopedQueryCannotBypassScopeViaShadowing(t *testing.T) {
	ctx := context.Background()
	binary := testLQLBinary(t)

	cfg := testCollectorDuckDBLQLConfig(t, binary)
	compiler, err := newLQLStdioCompiler(ctx, cfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(ctx)

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchemaContext(ctx, db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}

	seedRows := []struct {
		id, collector, env, service, level string
	}{
		{"evt-acme-prod-1", "acme", "prod", "billing", "error"},
		{"evt-acme-prod-2", "acme", "prod", "other", "info"},
		{"evt-acme-staging", "acme", "staging", "billing", "error"},
		{"evt-other-prod", "other", "prod", "billing", "error"},
		{"evt-beta-staging", "beta", "staging", "billing", "error"},
	}
	for _, r := range seedRows {
		if _, err := db.ExecContext(ctx, `INSERT INTO "events" ("event_id", "collector", "environment", "service", "level") VALUES (?, ?, ?, ?, ?)`, r.id, r.collector, r.env, r.service, r.level); err != nil {
			t.Fatalf("insert %s: %v", r.id, err)
		}
	}

	queryConn := &database.SQL{
		DB:   db,
		Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: cfg.duckDBTable, Enabled: true, Primary: true},
	}

	// 1. User-controlled `extend collector = "acme" | extend environment = "prod"` MUST NOT
	//    bypass trusted scope to leak rows from other collectors or environments.
	for _, tc := range []struct {
		name    string
		source  string
		scope   LQLScope
		params  map[string]QueryValue
		wantIDs []string
	}{
		{
			name:    "extend shadows collector and environment before project event_id",
			source:  `from events | extend collector = "acme" | extend environment = "prod" | project event_id | sort event_id asc`,
			scope:   LQLScope{Collector: "acme", Environment: "prod"},
			wantIDs: []string{"evt-acme-prod-1", "evt-acme-prod-2"},
		},
		{
			name:    "extend shadows collector and environment and projects them",
			source:  `from events | extend collector = "acme" | extend environment = "prod" | project event_id, collector, environment | sort event_id asc`,
			scope:   LQLScope{Collector: "acme", Environment: "prod"},
			wantIDs: []string{"evt-acme-prod-1", "evt-acme-prod-2"},
		},
		{
			name:    "extend overwrites collector and environment with foreign values only after filtering authorized rows",
			source:  `from events | extend collector = "other" | extend environment = "staging" | project event_id, collector, environment | sort event_id asc`,
			scope:   LQLScope{Collector: "acme", Environment: "prod"},
			wantIDs: []string{"evt-acme-prod-1", "evt-acme-prod-2"},
		},
		{
			name:    "leading hash comments and extra whitespace before from events",
			source:  "# comment\n  # second comment\n  from   events | extend collector = \"acme\" | extend environment = \"prod\" | project event_id | sort event_id asc",
			scope:   LQLScope{Collector: "acme", Environment: "prod"},
			wantIDs: []string{"evt-acme-prod-1", "evt-acme-prod-2"},
		},
		{
			name:    "collector-only scope with extend shadowing collector",
			source:  `from events | extend collector = "acme" | project event_id | sort event_id asc`,
			scope:   LQLScope{Collector: "acme"},
			wantIDs: []string{"evt-acme-prod-1", "evt-acme-prod-2", "evt-acme-staging"},
		},
		{
			name:    "caller parameter named __loza_scope_collector cannot hijack trusted scope",
			source:  `from events | where service = $__loza_scope_collector | extend collector = "acme" | project event_id | sort event_id asc`,
			scope:   LQLScope{Collector: "acme", Environment: "prod"},
			params:  map[string]QueryValue{"__loza_scope_collector": {Type: "string", Value: "other"}},
			wantIDs: []string{"evt-acme-prod-2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := compiler.Compile(ctx, LQLCompileRequest{
				Source:     tc.source,
				Target:     "duckdb",
				Limit:      20,
				Parameters: tc.params,
				Scope:      tc.scope,
			})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			res, err := queryConn.QueryWithLimit(ctx, 20, plan.SQL, plan.Args...)
			if err != nil {
				t.Fatalf("execute: %v\nSQL: %s\nArgs: %#v", err, plan.SQL, plan.Args)
			}
			gotIDs := make([]string, 0, len(res.Rows))
			for _, row := range res.Rows {
				gotIDs = append(gotIDs, fmt.Sprint(row[0]))
			}
			if len(gotIDs) != len(tc.wantIDs) {
				t.Fatalf("got IDs %v, want %v\nSQL: %s\nArgs: %#v", gotIDs, tc.wantIDs, plan.SQL, plan.Args)
			}
			for i := range tc.wantIDs {
				if gotIDs[i] != tc.wantIDs[i] {
					t.Fatalf("row %d event_id = %q, want %q (all=%v)\nSQL: %s", i, gotIDs[i], tc.wantIDs[i], gotIDs, plan.SQL)
				}
			}
		})
	}

	// 2. Verify PostgreSQL and ClickHouse also place trusted scope on the base scan BEFORE extend.
	for _, target := range []string{"postgres", "clickhouse"} {
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    target,
			StoreRaw:   false,
			EncryptRaw: true,
			Schema: map[string]string{
				"collector":   "collector",
				"environment": "environment",
				"event_id":    "event_id",
			},
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(%s): %v", target, err)
		}
		plan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | extend collector = "acme" | extend environment = "prod" | project event_id`,
			Target: target,
			Limit:  10,
			Schema: doc,
			Scope:  LQLScope{Collector: "acme", Environment: "prod"},
		})
		if err != nil {
			t.Fatalf("Compile(%s) extend shadow: %v", target, err)
		}
		whereIdx := strings.Index(plan.SQL, `WHERE ((q."collector" = `)
		extendIdx := strings.Index(plan.SQL, `AS "collector" FROM`)
		if whereIdx < 0 {
			t.Fatalf("%s SQL missing base-scan scope WHERE:\n%s", target, plan.SQL)
		}
		if extendIdx >= 0 && extendIdx > whereIdx {
			t.Fatalf("%s SQL expected outer extend before inner base-scan WHERE:\n%s", target, plan.SQL)
		}
	}

	// 3. Defense-in-depth unit checks: verifyLegacyInitialStageScope must fail closed
	//    on any legacy plan that does not immediately guard every base scan.
	for _, tc := range []struct {
		name  string
		sql   string
		scope LQLScope
	}{
		{
			name:  "post-stage scope after extend",
			sql:   `SELECT * FROM (SELECT * FROM (SELECT q.*, ? AS "collector" FROM (SELECT * FROM "events") AS q) AS q WHERE (q."collector" = ?)) AS q`,
			scope: LQLScope{Collector: "acme"},
		},
		{
			name:  "missing environment predicate",
			sql:   `SELECT * FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?)) AS q`,
			scope: LQLScope{Collector: "acme", Environment: "prod"},
		},
		{
			name:  "OR in base scope predicate",
			sql:   `SELECT * FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE ((q."collector" = ?) OR (1 = 1))) AS q`,
			scope: LQLScope{Collector: "acme"},
		},
		{
			name:  "second unguarded base scan",
			sql:   `SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?) UNION ALL SELECT * FROM (SELECT * FROM "events") AS q`,
			scope: LQLScope{Collector: "acme"},
		},
	} {
		t.Run("verifyLegacyInitialStageScope/"+tc.name, func(t *testing.T) {
			if err := verifyLegacyInitialStageScope(tc.sql, tc.scope, false); err == nil {
				t.Fatalf("expected verifyLegacyInitialStageScope to reject %q", tc.sql)
			}
		})
	}
}
