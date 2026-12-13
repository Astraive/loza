package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/astraive/loza/collector/internal/database"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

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

func TestHandleLQLQueryRejectsUnprojectedFieldWhenStoreRawDisabled(t *testing.T) {
	ctx := context.Background()
	cfg := testCollectorDuckDBLQLConfig(t, testLQLBinary(t))
	cfg.authEnabled = false
	cfg.duckDBStoreRaw = false

	db, err := openDuckDBWithDecryptUDF(ctx, "duckdb", ":memory:", cfg.storageEncryptionKey)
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
