package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"

	"github.com/astraive/loza/collector/internal/database"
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
		if m["name"] == "service" {
			if _, hasType := m["type"]; hasType {
				t.Fatalf("expected dynamic field 'service' to omit type, got %v", m["type"])
			}
		}
	}

	var resp schemaFieldsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	// Canonical + physical blueprint column should be present.
	fieldTypes := make(map[string]string, len(resp.Fields))
	for _, f := range resp.Fields {
		fieldTypes[f.Name] = f.Type
	}
	if fieldTypes["http.status_code"] != "number" {
		t.Fatalf("expected canonical http.status_code type=number, got %q", fieldTypes["http.status_code"])
	}
	if fieldTypes["custom_blueprint_col"] != "number" {
		t.Fatalf("expected physical custom_blueprint_col type=number, got %q", fieldTypes["custom_blueprint_col"])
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
