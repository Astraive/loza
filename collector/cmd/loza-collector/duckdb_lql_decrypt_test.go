package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
)

func TestBuildDuckDBLQLSchemaIncludesCanonicalAndOwnershipProjections(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.storageEncryptionKey = "unit-test-storage-key-32-bytes!!"

	doc, err := buildDuckDBLQLSchema(cfg)
	if err != nil {
		t.Fatalf("buildDuckDBLQLSchema: %v", err)
	}
	if doc.SchemaVersion != "v1" {
		t.Fatalf("schema_version = %q, want v1", doc.SchemaVersion)
	}
	events, ok := doc.Sources["events"]
	if !ok {
		t.Fatalf("events source missing: %#v", doc.Sources)
	}
	if events.RawDecryptFunction != duckDBRawDecryptFunctionName {
		t.Fatalf("raw_decrypt_function = %q, want %q", events.RawDecryptFunction, duckDBRawDecryptFunctionName)
	}

	if len(events.Fields) < 85 {
		t.Fatalf("expected at least 85 canonical fields, got %d", len(events.Fields))
	}

	byName := make(map[string]LQLSchemaField, len(events.Fields))
	for _, field := range events.Fields {
		byName[field.Name] = field
	}

	for _, ownershipCol := range []string{"collector", "environment"} {
		field, ok := byName[ownershipCol]
		if !ok {
			t.Fatalf("missing ownership field %q", ownershipCol)
		}
		if field.FieldType != "string" {
			t.Fatalf("%s field_type = %q, want string", ownershipCol, field.FieldType)
		}
		if field.Physical.Storage != "projection" || field.Physical.Column != ownershipCol {
			t.Fatalf("%s physical = %#v, want projection/%s", ownershipCol, field.Physical, ownershipCol)
		}
	}

	messageField := byName["message"]
	if messageField.Physical.Storage != "raw" || messageField.Physical.Column != cfg.duckDBRawColumn {
		t.Fatalf("message physical = %#v, want raw/%s", messageField.Physical, cfg.duckDBRawColumn)
	}

	// Non-DuckDB connections receive connection-aware schemas without DuckDB raw_decrypt_function.
	state := &collectorState{cfg: cfg}
	for _, backend := range []string{"clickhouse", "postgres"} {
		conn := &fakeDatabaseConnection{info: database.Metadata{Name: backend, Backend: backend}}
		got, err := state.lqlSchemaForConnection(backend, conn)
		if err != nil {
			t.Fatalf("backend %s lqlSchemaForConnection: %v", backend, err)
		}
		if got == nil {
			t.Fatalf("backend %s returned nil schema, want connection-aware schema", backend)
		}
		gotEvents := got.Sources["events"]
		if gotEvents.RawDecryptFunction != "" {
			t.Fatalf("backend %s must not set raw_decrypt_function: %q", backend, gotEvents.RawDecryptFunction)
		}
	}
}

func TestNormalizeCompiledSchemaBindingsDuckDBCompatibility(t *testing.T) {
	schemaDoc := &LQLSchemaDocument{
		SchemaVersion: "v1",
		Sources: map[string]LQLSchemaSource{
			"events": {
				Physical:           "custom_events",
				RowIdentity:        "event_id",
				RawDecryptFunction: duckDBRawDecryptFunctionName,
				Fields: []LQLSchemaField{
					{Name: "event_id", FieldType: "string", Physical: LQLSchemaPhysical{Source: "custom_events", Column: "event_id", Storage: "projection"}},
					{Name: "event", FieldType: "string", Physical: LQLSchemaPhysical{Source: "custom_events", Column: "event_name", Storage: "projection"}},
					{Name: "collector", FieldType: "string", Physical: LQLSchemaPhysical{Source: "custom_events", Column: "collector", Storage: "projection"}},
					{Name: "message", FieldType: "string", Physical: LQLSchemaPhysical{Source: "custom_events", Column: "raw", Storage: "raw"}},
					{Name: "route", FieldType: "string", Physical: LQLSchemaPhysical{Source: "custom_events", Column: "raw", Storage: "raw"}},
				},
			},
		},
	}

	// 1. Legacy lql v0.5.1 projected-only query must omit unreferenced raw fields and never emit loza_decrypt_raw.
	projectedSQL := `SELECT * FROM (SELECT q."event_id", q."event" FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?)) AS q) AS q LIMIT ?`
	gotProjected := normalizeCompiledSchemaBindings(projectedSQL, "duckdb", schemaDoc)
	if strings.Contains(gotProjected, duckDBRawDecryptFunctionName) || strings.Contains(gotProjected, "json_extract_string") {
		t.Fatalf("projected query should not invoke raw decrypt UDF: %s", gotProjected)
	}
	if !strings.Contains(gotProjected, `"custom_events"."event_name" AS "event"`) {
		t.Fatalf("projected query missing physical column alias: %s", gotProjected)
	}

	// 2. Legacy lql v0.5.1 wildcard explore query expands projected + decrypted raw fields.
	wildcardSQL := `SELECT * FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?)) AS q LIMIT ?`
	gotWildcard := normalizeCompiledSchemaBindings(wildcardSQL, "duckdb", schemaDoc)
	if !strings.Contains(gotWildcard, `json_extract_string(loza_decrypt_raw("custom_events"."raw"), '$.message') AS "message"`) {
		t.Fatalf("wildcard query missing decrypted raw message extraction: %s", gotWildcard)
	}
	if !strings.Contains(gotWildcard, `json_extract_string(loza_decrypt_raw("custom_events"."raw"), '$.route') AS "route"`) {
		t.Fatalf("wildcard query missing decrypted raw route extraction: %s", gotWildcard)
	}

	// 3. Current lql@main CASE WHEN json_valid("table"."raw") guard is rewritten to validate decrypted JSON.
	mainSQL := `SELECT * FROM (SELECT "custom_events"."event_id" AS "event_id", CASE WHEN json_valid("custom_events"."raw") THEN json_extract_string(loza_decrypt_raw("custom_events"."raw"), '$.message') END AS "message" FROM "custom_events") AS q LIMIT ?`
	gotMain := normalizeCompiledSchemaBindings(mainSQL, "duckdb", schemaDoc)
	if !strings.Contains(gotMain, `CASE WHEN json_valid(loza_decrypt_raw("custom_events"."raw")) THEN `) {
		t.Fatalf("expected json_valid to wrap loza_decrypt_raw, got: %s", gotMain)
	}
}

func TestDuckDBRawDecryptUDFSafeHandlingAndConnectionPool(t *testing.T) {
	const key = "test-duckdb-udf-encryption-key-32b"
	dbPath := filepath.Join(t.TempDir(), "udf-safety.db")

	var invocations atomic.Int64
	db, err := openDuckDBWithDecryptUDFHook(context.Background(), "duckdb", dbPath, key, func() {
		invocations.Add(1)
	})
	if err != nil {
		t.Fatalf("open duckdb with udf: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	cfg := withOwnershipProjections(testCollectorConfig())
	cfg.duckDBPath = dbPath
	cfg.storageEncryptionKey = key
	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}

	sink, err := duckdbsink.New(duckdbsink.Config{
		DB:         db,
		Table:      cfg.duckDBTable,
		StoreRaw:   true,
		RawColumn:  cfg.duckDBRawColumn,
		Schema:     cfg.duckDBSchema,
		EncryptRaw: true,
		EncryptKey: key,
	})
	if err != nil {
		t.Fatalf("new duckdb sink: %v", err)
	}
	defer func() { _ = sink.Close(context.Background()) }()

	payload := `{"event_id":"evt-ok","event":"app.ok","service":"api","level":"info","message":"hello encrypted","collector":"acme","environment":"prod","timestamp":"2026-06-01T00:00:00Z"}`
	if err := sink.WriteEvent(context.Background(), []byte(payload), nil); err != nil {
		t.Fatalf("write encrypted event: %v", err)
	}

	// Verify raw column on disk is actually enc:v2: ciphertext, not plaintext.
	var storedRaw string
	if err := db.QueryRow(`SELECT raw FROM events WHERE event_id = 'evt-ok'`).Scan(&storedRaw); err != nil {
		t.Fatalf("read stored raw: %v", err)
	}
	if !strings.HasPrefix(storedRaw, "enc:v2:") {
		t.Fatalf("stored raw must be encrypted with enc:v2:, got %q", storedRaw)
	}

	// Insert corrupt ciphertext, stale-key ciphertext, and NULL raw rows.
	if _, err := db.Exec(`INSERT INTO events (event_id, service, level, collector, environment, raw) VALUES
		('evt-corrupt', 'api', 'error', 'acme', 'prod', 'enc:v2:not-valid-base64!!!'),
		('evt-null', 'api', 'info', 'acme', 'prod', NULL)`); err != nil {
		t.Fatalf("insert edge-case rows: %v", err)
	}

	// Query decrypted message across all three rows; corrupt and NULL rows must return NULL safely.
	rows, err := db.Query(`SELECT event_id, json_extract_string(loza_decrypt_raw(raw), '$.message') FROM events ORDER BY event_id`)
	if err != nil {
		t.Fatalf("query with udf: %v", err)
	}
	defer rows.Close()

	got := make(map[string]sql.NullString)
	for rows.Next() {
		var id string
		var msg sql.NullString
		if err := rows.Scan(&id, &msg); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		got[id] = msg
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	if !got["evt-ok"].Valid || got["evt-ok"].String != "hello encrypted" {
		t.Fatalf("evt-ok message = %+v, want 'hello encrypted'", got["evt-ok"])
	}
	if got["evt-corrupt"].Valid {
		t.Fatalf("evt-corrupt should degrade to NULL, got %+v", got["evt-corrupt"])
	}
	if got["evt-null"].Valid {
		t.Fatalf("evt-null should remain NULL, got %+v", got["evt-null"])
	}
	if invocations.Load() == 0 {
		t.Fatal("expected UDF to be invoked at least once")
	}
}

func TestEncryptedDuckDBLQLAndDatabaseQueryEndToEnd(t *testing.T) {
	binary := testLQLBinary(t)

	const encKey = "e2e-storage-encryption-key-32bytes!"
	lqlCfg := testLQLConfig(t, binary)
	compiler, err := newLQLStdioCompiler(context.Background(), lqlCfg)
	if err != nil {
		t.Fatalf("start lql stdio compiler: %v", err)
	}
	defer func() { _ = compiler.Close(context.Background()) }()

	cfg := withOwnershipProjections(testCollectorConfig())
	cfg.authEnabled = false
	cfg.storageEncryptionKey = encKey

	// 1. Primary DuckDB connection with EncryptRaw: true and UDF invocation counter.
	primaryPath := filepath.Join(t.TempDir(), "primary.db")
	cfg.duckDBPath = primaryPath
	var primaryUDFCalls atomic.Int64
	primaryDB, err := openDuckDBWithDecryptUDFHook(context.Background(), "duckdb", primaryPath, encKey, func() {
		primaryUDFCalls.Add(1)
	})
	if err != nil {
		t.Fatalf("open primary duckdb: %v", err)
	}
	defer primaryDB.Close()
	if err := ensureSchema(primaryDB, cfg); err != nil {
		t.Fatalf("ensure primary schema: %v", err)
	}

	// 2. Named DuckDB connection opened via openNamedDuckDB (production path).
	namedPath := filepath.Join(t.TempDir(), "named.db")
	namedItem := databaseConnectionConfig{
		name:              "analytics",
		backend:           "duckdb",
		enabled:           true,
		path:              namedPath,
		driver:            "duckdb",
		table:             cfg.duckDBTable,
		rawColumn:         cfg.duckDBRawColumn,
		storeRaw:          true,
		schema:            cfg.duckDBSchema,
		columnTypes:       cfg.duckDBColumnTypes,
		connectionTimeout: 5 * time.Second,
		queryTimeout:      5 * time.Second,
	}
	cfg.databaseConnections = []databaseConnectionConfig{namedItem}
	namedConn, err := openNamedDuckDB(context.Background(), cfg, namedItem)
	if err != nil {
		t.Fatalf("open named duckdb: %v", err)
	}
	defer func() { _ = namedConn.Close(context.Background()) }()
	namedSQLConn := namedConn.(*database.SQL)

	seedEncryptedEvents := func(t *testing.T, db *sql.DB) {
		t.Helper()
		sink, err := duckdbsink.New(duckdbsink.Config{
			DB:         db,
			Table:      cfg.duckDBTable,
			StoreRaw:   true,
			RawColumn:  cfg.duckDBRawColumn,
			Schema:     cfg.duckDBSchema,
			EncryptRaw: true,
			EncryptKey: encKey,
		})
		if err != nil {
			t.Fatalf("create duckdb sink: %v", err)
		}
		defer func() { _ = sink.Close(context.Background()) }()

		events := []string{
			`{"event_id":"evt-1","event":"http.request","service":"checkout","level":"error","route":"/v1/checkout","message":"upstream timeout","error":{"type":"TimeoutError","code":"ETIMEDOUT"},"attrs":{"customer_tier":"enterprise"},"collector":"acme","environment":"prod","timestamp":"2026-06-01T10:00:00Z"}`,
			`{"event_id":"evt-2","event":"http.request","service":"checkout","level":"error","route":"/v1/checkout","message":"second timeout","error":{"type":"TimeoutError","code":"ETIMEDOUT"},"attrs":{"customer_tier":"pro"},"collector":"acme","environment":"prod","timestamp":"2026-06-01T10:01:00Z"}`,
			`{"event_id":"evt-3","event":"http.request","service":"billing","level":"error","route":"/v1/charge","message":"billing timeout","error":{"type":"TimeoutError","code":"ETIMEDOUT"},"collector":"acme","environment":"staging","timestamp":"2026-06-01T10:02:00Z"}`,
			`{"event_id":"evt-4","event":"http.request","service":"checkout","level":"info","route":"/v1/health","message":"ok","collector":"other","environment":"prod","timestamp":"2026-06-01T10:03:00Z"}`,
		}
		for _, raw := range events {
			if err := sink.WriteEvent(context.Background(), []byte(raw), nil); err != nil {
				t.Fatalf("write encrypted event: %v", err)
			}
		}

		var sampleRaw string
		if err := db.QueryRow(`SELECT raw FROM events WHERE event_id = 'evt-1'`).Scan(&sampleRaw); err != nil {
			t.Fatalf("read sample raw: %v", err)
		}
		if !strings.HasPrefix(sampleRaw, "enc:v2:") {
			t.Fatalf("expected enc:v2: ciphertext on disk, got %q", sampleRaw)
		}
	}

	seedEncryptedEvents(t, primaryDB)
	seedEncryptedEvents(t, namedSQLConn.DB)

	primaryConn := &database.SQL{
		DB: primaryDB,
		Info: database.Metadata{
			Name: "primary", Backend: "duckdb", Path: primaryPath,
			Table: cfg.duckDBTable, Enabled: true, Primary: true,
		},
	}

	state := &collectorState{
		cfg:                 cfg,
		queryDB:             primaryDB,
		queryConnection:     primaryConn,
		databaseConnections: map[string]database.Connection{"analytics": namedConn},
		databaseMetadata:    map[string]database.Metadata{"analytics": namedConn.Metadata()},
		lqlCompiler:         compiler,
	}

	runQuery := func(t *testing.T, endpoint, connection, query, collector, env string) struct {
		Columns  []string         `json:"columns"`
		Rows     []map[string]any `json:"rows"`
		RowCount int              `json:"row_count"`
	} {
		t.Helper()
		reqBody, err := json.Marshal(map[string]any{
			"connection": connection,
			"query":      query,
			"limit":      100,
		})
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, endpoint, strings.NewReader(string(reqBody)))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), collector, env))
		rec := httptest.NewRecorder()
		if endpoint == "/lql/query" {
			state.HandleLQLQuery(rec, req)
		} else {
			state.HandleDatabaseQuery(rec, req)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("%s (%s) status = %d, want 200; body=%s", endpoint, query, rec.Code, rec.Body.String())
		}
		var out struct {
			Columns  []string         `json:"columns"`
			Rows     []map[string]any `json:"rows"`
			RowCount int              `json:"row_count"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode response: %v (raw=%s)", err, rec.Body.String())
		}
		return out
	}

	// Criterion 2: Projected query executes ZERO calls to the raw decryption UDF.
	// This runs against all LQL compiler versions (including older releases without raw_decrypt_function).
	t.Run("projected query executes zero decrypt UDF calls", func(t *testing.T) {
		primaryUDFCalls.Store(0)
		res := runQuery(t, "/lql/query", "", "from events | project event_id, service, level | limit 5", "acme", "prod")
		if res.RowCount != 2 {
			t.Fatalf("projected row_count = %d, want 2", res.RowCount)
		}
		if calls := primaryUDFCalls.Load(); calls != 0 {
			t.Fatalf("projected query invoked raw decryption UDF %d times, want 0", calls)
		}
	})

	// Criterion 1: Default Explore query `from events | limit 100` succeeds with decrypted canonical fields.
	t.Run("default explore query decrypts canonical fields with unscoped environment", func(t *testing.T) {
		for _, tc := range []struct {
			endpoint string
			conn     string
		}{
			{"/lql/query", ""},
			{"/lql/query", "analytics"},
			{"/database/query", ""},
			{"/database/query", "analytics"},
		} {
			res := runQuery(t, tc.endpoint, tc.conn, "from events | limit 100", "acme", "")
			if res.RowCount != 3 {
				t.Fatalf("%s conn=%q unscoped env row_count = %d, want 3 (acme rows only)", tc.endpoint, tc.conn, res.RowCount)
			}
			found := false
			for _, row := range res.Rows {
				if row["event_id"] == "evt-1" {
					found = true
					if row["message"] != "upstream timeout" {
						t.Fatalf("evt-1 message = %v, want 'upstream timeout'", row["message"])
					}
					if row["error.type"] != "TimeoutError" {
						t.Fatalf("evt-1 error.type = %v, want 'TimeoutError'", row["error.type"])
					}
					if row["route"] != "/v1/checkout" {
						t.Fatalf("evt-1 route = %v, want '/v1/checkout'", row["route"])
					}
				}
			}
			if !found {
				t.Fatalf("evt-1 missing from %s conn=%q result: %+v", tc.endpoint, tc.conn, res.Rows)
			}
		}
	})

	// Criterion 3: Raw-field filter and aggregation query succeeds on encrypted DuckDB rows.
	t.Run("raw field filter and aggregation succeeds on primary and named connections", func(t *testing.T) {
		for _, tc := range []struct {
			endpoint string
			conn     string
		}{
			{"/lql/query", ""},
			{"/lql/query", "analytics"},
			{"/database/query", ""},
			{"/database/query", "analytics"},
		} {
			res := runQuery(t, tc.endpoint, tc.conn, `from events | where error.type = "TimeoutError" | summarize count() by route`, "acme", "")
			if res.RowCount != 2 {
				t.Fatalf("%s conn=%q grouped row_count = %d, want 2; rows=%+v", tc.endpoint, tc.conn, res.RowCount, res.Rows)
			}
			counts := make(map[string]float64, len(res.Rows))
			for _, row := range res.Rows {
				route, _ := row["route"].(string)
				for k, v := range row {
					if k != "route" {
						if num, ok := v.(float64); ok {
							counts[route] = num
						}
					}
				}
			}
			if counts["/v1/checkout"] != 2 || counts["/v1/charge"] != 1 {
				t.Fatalf("%s conn=%q unexpected grouped counts: %+v (rows=%+v)", tc.endpoint, tc.conn, counts, res.Rows)
			}
		}
	})
}
