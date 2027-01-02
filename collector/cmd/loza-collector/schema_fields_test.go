package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/astraive/loza/collector/internal/database"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

func newSchemaFieldsTestDB(t *testing.T, name string) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), name+".db"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		timestamp TIMESTAMP,
		collector VARCHAR,
		environment VARCHAR,
		custom_blueprint_col BIGINT,
		raw TEXT
	)`)
	if err != nil {
		t.Fatalf("create events table: %v", err)
	}
	return db
}

func scopedSchemaFieldsRequest(path, collector, environment string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	return req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), collector, environment))
}

func TestHandleSchemaFieldsRequiresCollectorScope(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	req := httptest.NewRequest(http.MethodGet, "/schema/fields", nil)
	rec := httptest.NewRecorder()

	state.HandleSchemaFields(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusForbidden, rec.Body.String())
	}
}

func TestHandleSchemaFieldsEnforcesScopeAndReturnsRealFields(t *testing.T) {
	db := newSchemaFieldsTestDB(t, "scoped")
	rows := []struct {
		id, ts, collector, env, raw string
	}{
		{
			id: "e1", ts: "2026-01-01 00:00:01", collector: "collector-a", env: "prod",
			raw: `{"attrs":{"tenant_tier":"enterprise","checkout_flow":"express","bad key":"x","pipe|inject":"y"}}`,
		},
		{
			id: "e2", ts: "2026-01-01 00:00:02", collector: "collector-a", env: "staging",
			raw: `{"attrs":{"staging_only":"1"}}`,
		},
		{
			id: "e3", ts: "2026-01-01 00:00:03", collector: "collector-b", env: "prod",
			raw: `{"attrs":{"other_tenant_secret":"should_not_leak"}}`,
		},
	}
	for _, r := range rows {
		if _, err := db.Exec(`INSERT INTO events VALUES (?, ?, ?, ?, 42, ?)`, r.id, r.ts, r.collector, r.env, r.raw); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	cfg := testCollectorConfig()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	state := &collectorState{cfg: cfg, queryDB: db}

	rec := httptest.NewRecorder()
	state.HandleSchemaFields(rec, scopedSchemaFieldsRequest("/schema/fields", "collector-a", "prod"))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	// Verify raw JSON does not fabricate metadata fields.
	var rawMap map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rawMap); err != nil {
		t.Fatalf("decode raw json: %v", err)
	}
	rawFields := rawMap["fields"].([]any)
	for _, item := range rawFields {
		m := item.(map[string]any)
		if _, hasIndexed := m["is_indexed"]; hasIndexed {
			t.Fatalf("unexpected fabricated is_indexed on field %v", m["name"])
		}
		if _, hasCard := m["cardinality_hint"]; hasCard {
			t.Fatalf("unexpected fabricated cardinality_hint on field %v", m["name"])
		}
		if m["name"] == "service" || m["name"] == "source.sdk" {
			if _, hasType := m["type"]; hasType {
				t.Fatalf("expected dynamic field %q to omit type, got %v", m["name"], m["type"])
			}
		}
	}

	var resp schemaFieldsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	// Only canonical Loza v1 fields (85 total) should be present; physical SQL columns must be excluded.
	if len(resp.Fields) != 85 {
		t.Fatalf("len(fields) = %d, want 85", len(resp.Fields))
	}
	fieldTypes := make(map[string]string, len(resp.Fields))
	for _, f := range resp.Fields {
		if f.Source != "canonical" {
			t.Fatalf("unexpected non-canonical field %q (source=%q)", f.Name, f.Source)
		}
		fieldTypes[f.Name] = f.Type
	}
	if _, exists := fieldTypes["custom_blueprint_col"]; exists {
		t.Fatalf("expected physical column custom_blueprint_col to be excluded from fields")
	}
	if fieldTypes["http.status_code"] != "number" {
		t.Fatalf("expected canonical http.status_code type=number, got %q", fieldTypes["http.status_code"])
	}
	for _, name := range []string{
		"parent_span_id",
		"service.name",
		"service.version",
		"source.sdk.name",
		"source.sdk.version",
	} {
		got, exists := fieldTypes[name]
		if !exists {
			t.Fatalf("missing canonical field %q", name)
		}
		if got != "string" {
			t.Fatalf("canonical field %q type = %q, want %q", name, got, "string")
		}
	}
	for _, name := range []string{"finished_at", "started_at", "timestamp"} {
		if got := fieldTypes[name]; got != "timestamp" {
			t.Fatalf("canonical field %q type = %q, want %q", name, got, "timestamp")
		}
	}

	// Only collector-a/prod valid attrs should be returned.
	wantAttrs := []string{"attrs.checkout_flow", "attrs.tenant_tier"}
	if !slices.Equal(resp.CustomAttributes, wantAttrs) {
		t.Fatalf("custom_attributes = %v, want %v", resp.CustomAttributes, wantAttrs)
	}

	// Verify GET /schema still returns governance config unchanged.
	govRec := httptest.NewRecorder()
	state.HandleSchemaList(govRec, scopedSchemaFieldsRequest("/schema", "collector-a", "prod"))
	if govRec.Code != http.StatusOK {
		t.Fatalf("GET /schema status = %d, want 200", govRec.Code)
	}
	var gov map[string]any
	if err := json.Unmarshal(govRec.Body.Bytes(), &gov); err != nil {
		t.Fatalf("decode GET /schema: %v", err)
	}
	if _, ok := gov["mode"]; !ok {
		t.Fatalf("GET /schema missing governance 'mode' field: %v", gov)
	}
}

func TestHandleSchemaFieldsConnectionSwitchAndCacheIsolation(t *testing.T) {
	dbPrimary := newSchemaFieldsTestDB(t, "primary")
	dbAnalytics := newSchemaFieldsTestDB(t, "analytics")

	if _, err := dbPrimary.Exec(`INSERT INTO events VALUES ('1', '2026-01-01 00:00:01', 'c1', 'prod', 1, '{"attrs":{"primary_attr":"a"}}')`); err != nil {
		t.Fatalf("insert primary: %v", err)
	}
	if _, err := dbAnalytics.Exec(`INSERT INTO events VALUES ('2', '2026-01-01 00:00:01', 'c1', 'prod', 1, '{"attrs":{"analytics_attr":"b"}}')`); err != nil {
		t.Fatalf("insert analytics: %v", err)
	}

	primaryConn := &database.SQL{Info: database.Metadata{Name: "primary", Backend: "duckdb", Table: "events", Enabled: true, Primary: true}, DB: dbPrimary}
	analyticsConn := &database.SQL{Info: database.Metadata{Name: "analytics", Backend: "duckdb", Table: "events", Enabled: true}, DB: dbAnalytics}

	cfg := testCollectorConfig()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	state := &collectorState{
		cfg:             cfg,
		queryConnection: primaryConn,
		databaseConnections: map[string]database.Connection{
			"primary":   primaryConn,
			"analytics": analyticsConn,
		},
	}

	// Primary connection
	rec1 := httptest.NewRecorder()
	state.HandleSchemaFields(rec1, scopedSchemaFieldsRequest("/schema/fields", "c1", "prod"))
	if rec1.Code != http.StatusOK {
		t.Fatalf("primary status = %d: %s", rec1.Code, rec1.Body.String())
	}
	var resp1 schemaFieldsResponse
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode primary: %v", err)
	}
	if !slices.Equal(resp1.CustomAttributes, []string{"attrs.primary_attr"}) {
		t.Fatalf("primary attrs = %v, want [attrs.primary_attr]", resp1.CustomAttributes)
	}

	// Analytics connection
	rec2 := httptest.NewRecorder()
	state.HandleSchemaFields(rec2, scopedSchemaFieldsRequest("/schema/fields?connection=analytics", "c1", "prod"))
	if rec2.Code != http.StatusOK {
		t.Fatalf("analytics status = %d: %s", rec2.Code, rec2.Body.String())
	}
	var resp2 schemaFieldsResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode analytics: %v", err)
	}
	if !slices.Equal(resp2.CustomAttributes, []string{"attrs.analytics_attr"}) {
		t.Fatalf("analytics attrs = %v, want [attrs.analytics_attr]", resp2.CustomAttributes)
	}

	// Unknown connection returns 404
	rec3 := httptest.NewRecorder()
	state.HandleSchemaFields(rec3, scopedSchemaFieldsRequest("/schema/fields?connection=missing", "c1", "prod"))
	if rec3.Code != http.StatusNotFound {
		t.Fatalf("missing connection status = %d, want 404", rec3.Code)
	}
}

func TestHandleSchemaFieldsDecryptsEncryptedRawRows(t *testing.T) {
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), "encrypted.db"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		timestamp TIMESTAMP,
		collector VARCHAR,
		environment VARCHAR,
		event_name VARCHAR,
		http_status VARCHAR,
		raw TEXT
	)`)
	if err != nil {
		t.Fatalf("create events table: %v", err)
	}

	key := "schema-fields-encryption-key"
	sinkSchema := map[string]string{
		"event_id":    "event_id",
		"timestamp":   "timestamp",
		"collector":   "collector",
		"environment": "environment",
		"event_name":  "event",
		"http_status": "http.status_code",
	}
	sinkCfg := func(encryptKey string) duckdbsink.Config {
		return duckdbsink.Config{
			DB:         db,
			Table:      "events",
			Schema:     sinkSchema,
			StoreRaw:   true,
			RawColumn:  "raw",
			EncryptRaw: true,
			EncryptKey: encryptKey,
		}
	}

	sink, err := duckdbsink.New(sinkCfg(key))
	if err != nil {
		t.Fatalf("duckdb.New: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close(context.Background()) })

	staleSink, err := duckdbsink.New(sinkCfg("stale-encryption-key"))
	if err != nil {
		t.Fatalf("duckdb.New (stale): %v", err)
	}
	t.Cleanup(func() { _ = staleSink.Close(context.Background()) })

	events := [][]byte{
		[]byte(`{"event_id":"e1","timestamp":"2026-01-01T00:00:01Z","collector":"collector-a","environment":"prod","event":"checkout","http":{"status_code":200},"attrs":{"tenant_tier":"enterprise","nested":{"region_code":"us-east"},"bad key":"x"}}`),
		[]byte(`{"event_id":"e2","timestamp":"2026-01-01T00:00:02Z","collector":"collector-a","environment":"staging","event":"checkout","http":{"status_code":200},"attrs":{"staging_only":"1"}}`),
		[]byte(`{"event_id":"e3","timestamp":"2026-01-01T00:00:03Z","collector":"collector-b","environment":"prod","event":"checkout","http":{"status_code":200},"attrs":{"other_tenant_secret":"should_not_leak"}}`),
	}
	for _, raw := range events {
		if err := sink.WriteEvent(context.Background(), raw, nil); err != nil {
			t.Fatalf("WriteEvent: %v", err)
		}
	}

	// Row encrypted with a stale key and a corrupt ciphertext row in the same scope must be skipped without failing discovery.
	staleEvent := []byte(`{"event_id":"e4","timestamp":"2026-01-01T00:00:04Z","collector":"collector-a","environment":"prod","event":"checkout","attrs":{"stale_key_attr":"skip_me"}}`)
	if err := staleSink.WriteEvent(context.Background(), staleEvent, nil); err != nil {
		t.Fatalf("stale WriteEvent: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO events (event_id, timestamp, collector, environment, event_name, http_status, raw) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"e5", "2026-01-01 00:00:05", "collector-a", "prod", "checkout", "200", "enc:not-valid-base64!!!",
	); err != nil {
		t.Fatalf("insert corrupt row: %v", err)
	}

	// Confirm the sink wrote enc:v2: ciphertext to the raw column.
	var storedRaw string
	if err := db.QueryRow(`SELECT raw FROM events WHERE event_id = 'e1'`).Scan(&storedRaw); err != nil {
		t.Fatalf("query stored raw: %v", err)
	}
	if !strings.HasPrefix(storedRaw, "enc:v2:") {
		t.Fatalf("stored raw = %q, want enc:v2: prefix", storedRaw)
	}

	cfg := testCollectorConfig()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	cfg.storageEncryptionKey = key
	state := &collectorState{cfg: cfg, queryDB: db}

	rec := httptest.NewRecorder()
	state.HandleSchemaFields(rec, scopedSchemaFieldsRequest("/schema/fields", "collector-a", "prod"))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	var resp schemaFieldsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	wantAttrs := []string{"attrs.nested.region_code", "attrs.tenant_tier"}
	if !slices.Equal(resp.CustomAttributes, wantAttrs) {
		t.Fatalf("custom_attributes = %v, want %v", resp.CustomAttributes, wantAttrs)
	}

	// Projected physical column names must not be merged into fields.
	for _, f := range resp.Fields {
		if f.Name == "event_name" || f.Name == "http_status" {
			t.Fatalf("unexpected physical projection column %q in fields", f.Name)
		}
	}
}

func TestHandleSchemaFieldsPlaintextAttrsColumnWithEncryptionEnabled(t *testing.T) {
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), "attrs-only.db"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		timestamp TIMESTAMP,
		collector VARCHAR,
		environment VARCHAR,
		attrs TEXT
	)`)
	if err != nil {
		t.Fatalf("create events table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO events VALUES ('e1', '2026-01-01 00:00:01', 'collector-a', 'prod', '{"plan":"pro"}')`); err != nil {
		t.Fatalf("insert event: %v", err)
	}

	cfg := testCollectorConfig()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	cfg.storageEncryptionKey = "non-empty-encryption-key"
	state := &collectorState{cfg: cfg, queryDB: db}

	rec := httptest.NewRecorder()
	state.HandleSchemaFields(rec, scopedSchemaFieldsRequest("/schema/fields", "collector-a", "prod"))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	var resp schemaFieldsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	wantAttrs := []string{"attrs.plan"}
	if !slices.Equal(resp.CustomAttributes, wantAttrs) {
		t.Fatalf("custom_attributes = %v, want %v", resp.CustomAttributes, wantAttrs)
	}
}
