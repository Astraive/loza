package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	chdriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/database"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

func findSchemaField(t *testing.T, doc map[string]any, name string) (map[string]any, bool) {
	t.Helper()
	if doc == nil {
		t.Fatal("schema document is nil")
	}
	sources, ok := doc["sources"].(map[string]any)
	if !ok {
		t.Fatalf("schema document missing 'sources': %#v", doc)
	}
	events, ok := sources["events"].(map[string]any)
	if !ok {
		t.Fatalf("schema document missing 'events' source: %#v", doc)
	}
	fields, ok := events["fields"].([]map[string]any)
	if !ok {
		t.Fatalf("schema document missing 'fields': %#v", events)
	}
	for _, field := range fields {
		if field["name"] == name {
			return field, true
		}
	}
	return nil, false
}

func schemaPhysicalTable(t *testing.T, doc map[string]any) string {
	t.Helper()
	sources := doc["sources"].(map[string]any)
	events := sources["events"].(map[string]any)
	return events["physical"].(string)
}

func schemaFields(t *testing.T, doc map[string]any) []map[string]any {
	t.Helper()
	sources := doc["sources"].(map[string]any)
	events := sources["events"].(map[string]any)
	return events["fields"].([]map[string]any)
}

func TestBuildActiveLQLSchemaBackends(t *testing.T) {
	t.Run("duckdb with projections and unencrypted raw", func(t *testing.T) {
		cfg := collectorConfig{
			duckDBTable:     "custom_duck_events",
			duckDBRawColumn: "raw",
			duckDBStoreRaw:  true,
			duckDBSchema: map[string]string{
				"timestamp":  "timestamp",
				"event_name": "event",
				"level":      "level",
			},
			duckDBColumnTypes: map[string]string{
				"timestamp": "TIMESTAMP",
			},
		}
		conn := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "custom_duck_events"}}
		doc := buildActiveLQLSchema(cfg, conn)

		if doc["schema_version"] != "v1" {
			t.Fatalf("schema_version = %v, want v1", doc["schema_version"])
		}
		if got := schemaPhysicalTable(t, doc); got != "custom_duck_events" {
			t.Fatalf("physical table = %q, want custom_duck_events", got)
		}
		for _, check := range []struct {
			logical  string
			physical string
			storage  string
			typ      string
		}{
			{"collector", "collector", "projection", "string"},
			{"environment", "environment", "projection", "string"},
			{"event", "event_name", "projection", "string"},
			{"timestamp", "timestamp", "projection", "timestamp"},
			{"message", "raw", "raw", "string"},
		} {
			field, ok := findSchemaField(t, doc, check.logical)
			if !ok {
				t.Fatalf("expected field %q in schema", check.logical)
			}
			phys := field["physical"].(map[string]any)
			if phys["column"] != check.physical || phys["storage"] != check.storage {
				t.Fatalf("field %q physical = %+v, want column=%q storage=%q", check.logical, phys, check.physical, check.storage)
			}
			if field["field_type"] != check.typ {
				t.Fatalf("field %q type = %v, want %q", check.logical, field["field_type"], check.typ)
			}
		}
	})

	t.Run("duckdb omits raw fields when store_raw is false or encrypt_raw is true", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			storeRaw   bool
			encryptKey string
		}{
			{name: "store_raw false", storeRaw: false, encryptKey: ""},
			{name: "encrypt_raw true", storeRaw: true, encryptKey: "test-encryption-key"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := collectorConfig{
					duckDBTable:          "events",
					duckDBRawColumn:      "raw",
					duckDBStoreRaw:       tc.storeRaw,
					storageEncryptionKey: tc.encryptKey,
					duckDBSchema:         map[string]string{"level": "level", "timestamp": "timestamp"},
				}
				conn := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
				doc := buildActiveLQLSchema(cfg, conn)

				if _, ok := findSchemaField(t, doc, "message"); ok {
					t.Fatalf("expected raw-only field 'message' to be omitted when %s", tc.name)
				}
				for _, field := range schemaFields(t, doc) {
					phys := field["physical"].(map[string]any)
					if phys["storage"] == "raw" {
						t.Fatalf("unexpected raw field %v when %s", field["name"], tc.name)
					}
				}
				if _, ok := findSchemaField(t, doc, "collector"); !ok {
					t.Fatal("expected ownership column 'collector' to remain projected")
				}
				if _, ok := findSchemaField(t, doc, "environment"); !ok {
					t.Fatal("expected ownership column 'environment' to remain projected")
				}
			})
		}
	})

	t.Run("postgres and clickhouse default to loza_events and raw storage", func(t *testing.T) {
		for _, backend := range []string{"postgres", "clickhouse"} {
			t.Run(backend, func(t *testing.T) {
				parsed := databaseConnectionsFromFile([]collectorconfig.DatabaseConnectionConfig{{
					Name:    "analytics",
					Type:    backend,
					Enabled: true,
				}})
				cfg := collectorConfig{databaseConnections: parsed}
				conn := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: backend}}
				doc := buildActiveLQLSchema(cfg, conn)

				if got := schemaPhysicalTable(t, doc); got != "loza_events" {
					t.Fatalf("%s physical table = %q, want loza_events", backend, got)
				}
				tsField, ok := findSchemaField(t, doc, "timestamp")
				if !ok {
					t.Fatalf("%s expected field 'timestamp'", backend)
				}
				tsPhys := tsField["physical"].(map[string]any)
				if tsPhys["storage"] != "projection" || tsPhys["column"] != "ts" {
					t.Fatalf("%s timestamp physical = %+v, want ts/projection", backend, tsPhys)
				}
				for _, logical := range []string{"collector", "environment", "level", "message"} {
					field, ok := findSchemaField(t, doc, logical)
					if !ok {
						t.Fatalf("%s expected field %q", backend, logical)
					}
					phys := field["physical"].(map[string]any)
					if phys["storage"] != "raw" || phys["column"] != "raw" {
						t.Fatalf("%s field %q physical = %+v, want raw/raw", backend, logical, phys)
					}
				}
			})
		}
	})

	t.Run("postgres and clickhouse honor custom table, projections, and encryption", func(t *testing.T) {
		cfg := collectorConfig{
			storageEncryptionKey: "active-encryption-key",
			databaseConnections: []databaseConnectionConfig{{
				name:      "ch_main",
				backend:   "clickhouse",
				table:     "custom_ch_events",
				rawColumn: "raw",
				storeRaw:  true,
				schema: map[string]string{
					"level":     "level",
					"collector": "collector",
				},
			}},
		}
		conn := &fakeDatabaseConnection{info: database.Metadata{Name: "ch_main", Backend: "clickhouse"}}
		doc := buildActiveLQLSchema(cfg, conn)

		if got := schemaPhysicalTable(t, doc); got != "custom_ch_events" {
			t.Fatalf("physical table = %q, want custom_ch_events", got)
		}
		levelField, ok := findSchemaField(t, doc, "level")
		if !ok || levelField["physical"].(map[string]any)["storage"] != "projection" {
			t.Fatalf("expected level projection, got %+v (ok=%v)", levelField, ok)
		}
		if _, ok := findSchemaField(t, doc, "message"); ok {
			t.Fatal("expected raw field 'message' to be omitted when encryption is active")
		}
	})
}

func TestLQLStdioCompilerSendsSchemaDocumentAndPreservesClickHouseParamNames(t *testing.T) {
	tests := []struct {
		name      string
		target    string
		table     string
		wantNamed bool
	}{
		{name: "duckdb", target: "duckdb", table: "custom_events", wantNamed: false},
		{name: "postgres", target: "postgres", table: "loza_events", wantNamed: false},
		{name: "clickhouse", target: "clickhouse", table: "loza_events", wantNamed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reply := `{"id":1,"result":{"plan":{"sql":"SELECT 1 WHERE a = {p0:String} AND b = {p1:Int64}","parameters":[{"logical_type":"string","value":"error"},{"logical_type":"int","value":42}],"output_schema":[{"name":"a","field_type":"string","nullable":true}]}}}`
			worker, written := newFramedTestWorker(t, []string{reply}, 0)
			// Provide a dummy non-nil cmd so ensureStartedLocked uses the framed pipes.
			worker.cmd = &exec.Cmd{}
			worker.timeout = time.Second
			pool := make(chan *lqlStdioWorker, 1)
			pool <- worker
			compiler := &lqlStdioCompiler{
				workers: []*lqlStdioWorker{worker},
				pool:    pool,
				closeCh: make(chan struct{}),
			}

			schema := buildLQLSchemaDocumentWithOptions(tt.target, tt.table, "raw", map[string]string{
				"level":       "level",
				"collector":   "collector",
				"environment": "environment",
			}, nil, tt.target != "duckdb")

			plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
				Source: "from events | where level = \"error\"",
				Target: tt.target,
				Limit:  10,
				Scope:  LQLScope{Collector: "acme", Environment: "prod"},
				Schema: schema,
			})
			if err != nil {
				t.Fatalf("Compile(%s): %v", tt.target, err)
			}

			var rpcReq struct {
				Method string `json:"method"`
				Params struct {
					Target string         `json:"target"`
					Schema map[string]any `json:"schema"`
				} `json:"params"`
			}
			if err := json.Unmarshal(written.Bytes(), &rpcReq); err != nil {
				t.Fatalf("unmarshal sent RPC request: %v", err)
			}
			if rpcReq.Method != "compile" {
				t.Fatalf("method = %q, want compile", rpcReq.Method)
			}
			if rpcReq.Params.Schema == nil {
				t.Fatal("expected non-nil schema document in compile RPC request")
			}
			if rpcReq.Params.Schema["schema_version"] != "v1" {
				t.Fatalf("schema_version = %v, want v1", rpcReq.Params.Schema["schema_version"])
			}
			events := rpcReq.Params.Schema["sources"].(map[string]any)["events"].(map[string]any)
			if got := events["physical"]; got != tt.table {
				t.Fatalf("sent physical table = %v, want %q", got, tt.table)
			}

			if len(plan.Args) != 2 {
				t.Fatalf("len(plan.Args) = %d, want 2", len(plan.Args))
			}
			if tt.wantNamed {
				if plan.Args[0] != clickhouse.Named("p0", "error") || plan.Args[1] != clickhouse.Named("p1", int64(42)) {
					t.Fatalf("unexpected ClickHouse named args: %#v", plan.Args)
				}
			} else {
				if plan.Args[0] != "error" || plan.Args[1] != int64(42) {
					t.Fatalf("unexpected positional args for %s: %#v", tt.target, plan.Args)
				}
			}
		})
	}
}

func TestLiveDuckDBLQLQueriesAcrossSchemaConfigurations(t *testing.T) {
	binary := testLQLBinary(t)
	lqlCfg := testLQLConfig(t, binary)
	compiler, err := newLQLStdioCompiler(context.Background(), lqlCfg)
	if err != nil {
		t.Fatalf("start lql compiler: %v", err)
	}
	defer compiler.Close(context.Background())

	now := time.Now().UTC()
	recentTS := now.Add(-1 * time.Minute).Format("2006-01-02 15:04:05")
	oldTS := now.Add(-20 * time.Minute).Format("2006-01-02 15:04:05")

	t.Run("ago(5m) and custom duckdb.table", func(t *testing.T) {
		db, err := sql.Open("duckdb", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		cfg := collectorConfig{
			authEnabled:     false,
			duckDBTable:     "custom_events_tbl",
			duckDBRawColumn: "raw",
			duckDBStoreRaw:  true,
			duckDBSchema: map[string]string{
				"event_id":  "event_id",
				"timestamp": "timestamp",
				"level":     "level",
			},
			duckDBColumnTypes: map[string]string{
				"timestamp": "TIMESTAMP",
			},
		}
		if err := ensureSchema(db, cfg); err != nil {
			t.Fatalf("ensureSchema: %v", err)
		}
		_, err = db.Exec(`INSERT INTO "custom_events_tbl" ("event_id", "timestamp", "level", "collector", "environment", "raw") VALUES
			('ev-recent', CAST(? AS TIMESTAMP), 'error', 'acme', 'prod', '{"message":"recent failure"}'),
			('ev-old',    CAST(? AS TIMESTAMP), 'error', 'acme', 'prod', '{"message":"old failure"}'),
			('ev-other',  CAST(? AS TIMESTAMP), 'error', 'other', 'prod', '{"message":"other tenant"}')`,
			recentTS, oldTS, recentTS,
		)
		if err != nil {
			t.Fatalf("insert rows: %v", err)
		}

		conn := &database.SQL{DB: db, Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: cfg.duckDBTable}}
		state := &collectorState{
			cfg:             cfg,
			queryConnection: conn,
			lqlCompiler:     compiler,
		}

		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | where timestamp > ago(5m) | where level = \"error\" | project event_id, message"}`))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
		rec := httptest.NewRecorder()
		state.HandleLQLQuery(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		var payload struct {
			RowCount int              `json:"row_count"`
			Rows     []map[string]any `json:"rows"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if payload.RowCount != 1 || len(payload.Rows) != 1 {
			t.Fatalf("expected 1 recent scoped row, got %+v", payload)
		}
		if payload.Rows[0]["event_id"] != "ev-recent" || payload.Rows[0]["message"] != "recent failure" {
			t.Fatalf("unexpected row: %+v", payload.Rows[0])
		}
	})

	t.Run("duckdb store_raw false allows projected fields and rejects raw fields with 400", func(t *testing.T) {
		db, err := sql.Open("duckdb", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		cfg := collectorConfig{
			authEnabled:     false,
			duckDBTable:     "events",
			duckDBRawColumn: "raw",
			duckDBStoreRaw:  false,
			duckDBSchema: map[string]string{
				"event_id":  "event_id",
				"timestamp": "timestamp",
				"level":     "level",
			},
			duckDBColumnTypes: map[string]string{
				"timestamp": "TIMESTAMP",
			},
		}
		if err := ensureSchema(db, cfg); err != nil {
			t.Fatalf("ensureSchema: %v", err)
		}
		_, err = db.Exec(`INSERT INTO "events" ("event_id", "timestamp", "level", "collector", "environment") VALUES ('ev-1', CAST(? AS TIMESTAMP), 'error', 'acme', 'prod')`, recentTS)
		if err != nil {
			t.Fatalf("insert row: %v", err)
		}

		conn := &database.SQL{DB: db, Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "events"}}
		state := &collectorState{cfg: cfg, queryConnection: conn, lqlCompiler: compiler}

		okReq := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | where timestamp > ago(5m) | where level = \"error\" | project event_id, level"}`))
		okReq = okReq.WithContext(publichttp.WithAuthorizedCollector(okReq.Context(), "acme", "prod"))
		okRec := httptest.NewRecorder()
		state.HandleLQLQuery(okRec, okReq)
		if okRec.Code != http.StatusOK {
			t.Fatalf("projected query status = %d, want 200; body=%s", okRec.Code, okRec.Body.String())
		}

		badReq := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | where message = \"boom\""}`))
		badReq = badReq.WithContext(publichttp.WithAuthorizedCollector(badReq.Context(), "acme", "prod"))
		badRec := httptest.NewRecorder()
		state.HandleLQLQuery(badRec, badReq)
		if badRec.Code != http.StatusBadRequest {
			t.Fatalf("unprojected raw field status = %d, want 400 compile diagnostic; body=%s", badRec.Code, badRec.Body.String())
		}
	})

	t.Run("duckdb encrypt_raw true allows projected fields and rejects raw fields with 400", func(t *testing.T) {
		db, err := sql.Open("duckdb", ":memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		cfg := collectorConfig{
			authEnabled:          false,
			duckDBTable:          "events",
			duckDBRawColumn:      "raw",
			duckDBStoreRaw:       true,
			storageEncryptionKey: "test-at-rest-encryption-key-32bytes!",
			duckDBSchema: map[string]string{
				"event_id":  "event_id",
				"timestamp": "timestamp",
				"level":     "level",
			},
			duckDBColumnTypes: map[string]string{
				"timestamp": "TIMESTAMP",
			},
		}
		if err := ensureSchema(db, cfg); err != nil {
			t.Fatalf("ensureSchema: %v", err)
		}
		// Store non-JSON encrypted ciphertext in raw, matching duckdb sink behavior.
		_, err = db.Exec(`INSERT INTO "events" ("event_id", "timestamp", "level", "collector", "environment", "raw") VALUES ('ev-enc', CAST(? AS TIMESTAMP), 'error', 'acme', 'prod', 'enc:not-json-ciphertext')`, recentTS)
		if err != nil {
			t.Fatalf("insert row: %v", err)
		}

		conn := &database.SQL{DB: db, Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "events"}}
		state := &collectorState{cfg: cfg, queryConnection: conn, lqlCompiler: compiler}

		okReq := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | where timestamp > ago(5m) | where level = \"error\" | project event_id, level"}`))
		okReq = okReq.WithContext(publichttp.WithAuthorizedCollector(okReq.Context(), "acme", "prod"))
		okRec := httptest.NewRecorder()
		state.HandleLQLQuery(okRec, okReq)
		if okRec.Code != http.StatusOK {
			t.Fatalf("projected query with encrypted raw status = %d, want 200; body=%s", okRec.Code, okRec.Body.String())
		}

		badReq := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | where message = \"boom\""}`))
		badReq = badReq.WithContext(publichttp.WithAuthorizedCollector(badReq.Context(), "acme", "prod"))
		badRec := httptest.NewRecorder()
		state.HandleLQLQuery(badRec, badReq)
		if badRec.Code != http.StatusBadRequest {
			t.Fatalf("unprojected raw field with encrypted raw status = %d, want 400 compile diagnostic; body=%s", badRec.Code, badRec.Body.String())
		}
	})

	t.Run("real lql binary compiles postgres and clickhouse active schemas", func(t *testing.T) {
		for _, backend := range []string{"postgres", "clickhouse"} {
			t.Run(backend, func(t *testing.T) {
				cfg := collectorConfig{
					databaseConnections: databaseConnectionsFromFile([]collectorconfig.DatabaseConnectionConfig{{
						Name:    "analytics",
						Type:    backend,
						Enabled: true,
					}}),
				}
				conn := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: backend}}
				schema := buildActiveLQLSchema(cfg, conn)

				plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
					Source: `from events | where level = "error" | project event_id, level`,
					Target: backend,
					Limit:  10,
					Scope:  LQLScope{Collector: "acme", Environment: "prod"},
					Schema: schema,
				})
				if err != nil {
					t.Fatalf("Compile(%s): %v", backend, err)
				}
				if !strings.Contains(plan.SQL, "loza_events") {
					t.Fatalf("%s SQL did not target loza_events: %s", backend, plan.SQL)
				}
				if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
					t.Fatalf("%s ValidateQuery failed: %v\nSQL: %s", backend, err, plan.SQL)
				}
				if backend == "clickhouse" {
					if !strings.Contains(plan.SQL, "{p0:String}") {
						t.Fatalf("ClickHouse SQL missing {p0:String}: %s", plan.SQL)
					}
					if len(plan.Args) < 3 {
						t.Fatalf("ClickHouse expected at least 3 named args, got %#v", plan.Args)
					}
					for i, arg := range plan.Args {
						named, ok := arg.(chdriver.NamedValue)
						if !ok || named.Name != fmt.Sprintf("p%d", i) {
							t.Fatalf("ClickHouse arg[%d] = %#v, want driver.NamedValue p%d", i, arg, i)
						}
					}
				}
			})
		}
	})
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

func extractSchemaFields(t *testing.T, doc map[string]any) (string, map[string]map[string]any) {
	t.Helper()
	if got := doc["schema_version"]; got != "v1" {
		t.Fatalf("schema_version = %v, want v1", got)
	}
	sources, ok := doc["sources"].(map[string]any)
	if !ok {
		t.Fatalf("sources missing or wrong type: %#v", doc["sources"])
	}
	events, ok := sources["events"].(map[string]any)
	if !ok {
		t.Fatalf("events source missing: %#v", sources)
	}
	physical, _ := events["physical"].(string)
	rawFields, ok := events["fields"].([]map[string]any)
	if !ok {
		t.Fatalf("fields missing or wrong type: %#v", events["fields"])
	}
	byName := make(map[string]map[string]any, len(rawFields))
	for _, field := range rawFields {
		name, _ := field["name"].(string)
		byName[name] = field
	}
	return physical, byName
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
		if field["field_type"] != expected.typ {
			t.Fatalf("field %q type = %v, want %q", expected.logical, field["field_type"], expected.typ)
		}
		phys := field["physical"].(map[string]any)
		if phys["column"] != expected.physical || phys["storage"] != "projection" {
			t.Fatalf("field %q physical = %#v, want column=%q storage=projection", expected.logical, phys, expected.physical)
		}
	}
	for name, field := range fields {
		phys := field["physical"].(map[string]any)
		if phys["storage"] == "raw" {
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
	if phys := msg["physical"].(map[string]any); phys["column"] != "raw" || phys["storage"] != "raw" {
		t.Fatalf("message physical = %#v, want column=raw storage=raw", phys)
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
