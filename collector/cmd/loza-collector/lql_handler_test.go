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
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

type recordingLQLCompiler struct {
	lastReq LQLCompileRequest
	calls   int
	plan    ParameterizedPlan
	err     error
}

func (r *recordingLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	r.calls++
	r.lastReq = req
	if r.err != nil {
		return ParameterizedPlan{}, r.err
	}
	plan := r.plan
	if plan.Limit == 0 {
		plan.Limit = req.Limit
	}
	return plan, nil
}

func (r *recordingLQLCompiler) Close(context.Context) error { return nil }

func TestHandleLQLQueryExecutesAcrossValidAndOutOfRangeLimits(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, service VARCHAR, collector VARCHAR, environment VARCHAR);
		INSERT INTO events VALUES
			('e1', 'api', 'default', ''),
			('e2', 'api', 'default', ''),
			('e3', 'worker', 'default', '')`); err != nil {
		t.Fatalf("seed events: %v", err)
	}

	conn := &database.SQL{
		DB: db,
		Info: database.Metadata{
			Name:    "primary",
			Backend: "duckdb",
			Table:   "events",
			Enabled: true,
			Primary: true,
		},
	}

	cases := []struct {
		name              string
		body              string
		wantCompilerLimit int
		wantRows          int
	}{
		{name: "limit_1", body: `{"query":"from events","limit":1}`, wantCompilerLimit: 1, wantRows: 1},
		{name: "limit_8", body: `{"query":"from events","limit":8}`, wantCompilerLimit: 8, wantRows: 3},
		{name: "limit_100", body: `{"query":"from events","limit":100}`, wantCompilerLimit: 100, wantRows: 3},
		{name: "limit_500", body: `{"query":"from events","limit":500}`, wantCompilerLimit: 500, wantRows: 3},
		{name: "limit_1000", body: `{"query":"from events","limit":1000}`, wantCompilerLimit: 1000, wantRows: 3},
		{name: "limit_omitted", body: `{"query":"from events"}`, wantCompilerLimit: 1000, wantRows: 3},
		{name: "limit_negative", body: `{"query":"from events","limit":-10}`, wantCompilerLimit: 1000, wantRows: 3},
		{name: "limit_over_max", body: `{"query":"from events","limit":5000}`, wantCompilerLimit: 1000, wantRows: 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiler := &recordingLQLCompiler{
				plan: ParameterizedPlan{
					SQL:  `SELECT event_id, service FROM events WHERE collector = ? AND environment = ?`,
					Args: []any{"default", ""},
				},
			}
			state := &collectorState{
				cfg:             testCollectorConfig(),
				queryConnection: conn,
				lqlCompiler:     compiler,
			}
			req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(tc.body))
			req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "default", ""))
			rec := httptest.NewRecorder()

			state.HandleLQLQuery(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
				t.Fatalf("Content-Type = %q, want application/json", ct)
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != tc.wantCompilerLimit {
				t.Fatalf("compiler limit = %d, want %d", compiler.lastReq.Limit, tc.wantCompilerLimit)
			}
			if compiler.lastReq.Scope.Collector != "default" || compiler.lastReq.Scope.Environment != "" {
				t.Fatalf("compiler scope = %#v, want default/''", compiler.lastReq.Scope)
			}
			var payload struct {
				Columns  []string         `json:"columns"`
				Rows     []map[string]any `json:"rows"`
				RowCount int              `json:"row_count"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response %q: %v", rec.Body.String(), err)
			}
			if len(payload.Columns) != 2 {
				t.Fatalf("columns = %#v, want 2 columns", payload.Columns)
			}
			if len(payload.Rows) != tc.wantRows || payload.RowCount != tc.wantRows {
				t.Fatalf("rows=%d row_count=%d, want %d", len(payload.Rows), payload.RowCount, tc.wantRows)
			}
		})
	}
}

func TestHandleLQLAndDatabaseQueryEndToEndWithDefaultSchema(t *testing.T) {
	binary := testLQLBinary(t)
	defaults := shippedCollectorDefaults(t)
	cfg := testLQLConfig(t, binary)
	cfg.duckDBTable = defaults.DuckDB.Table
	cfg.duckDBRawColumn = defaults.DuckDB.RawColumn
	cfg.duckDBStoreRaw = defaults.DuckDB.StoreRaw
	cfg.duckDBSchema = defaults.DuckDB.Schema
	cfg.duckDBColumnTypes = defaults.DuckDB.ColumnTypes
	cfg.authDefaultCollector = "default"

	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler: %v", err)
	}
	defer compiler.Close(context.Background())

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensureSchema: %v", err)
	}
	rawJSON := `{"event_id":"ev-1","timestamp":"2026-12-12T05:00:00Z","event":"checkout_failed","level":"error","service":"checkout","duration_ms":42.5,"collector":"default","environment":"","error":{"type":"PaymentDeclined","message":"card declined"}}`
	if _, err := db.Exec(
		`INSERT INTO events (event_id, timestamp, event_name, level, service, duration_ms, collector, environment, raw) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"ev-1", "2026-12-12T05:00:00Z", "checkout_failed", "error", "checkout", 42.5, "default", "", rawJSON,
	); err != nil {
		t.Fatalf("insert event: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO events (event_id, timestamp, event_name, level, service, duration_ms, collector, environment, raw) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"ev-other", "2026-12-12T05:01:00Z", "checkout_failed", "error", "checkout", 12.0, "other-collector", "", rawJSON,
	); err != nil {
		t.Fatalf("insert other event: %v", err)
	}

	conn := &database.SQL{
		DB: db,
		Info: database.Metadata{
			Name:    "primary",
			Backend: "duckdb",
			Table:   "events",
			Enabled: true,
			Primary: true,
		},
	}
	state := &collectorState{
		cfg:             cfg,
		queryConnection: conn,
		lqlCompiler:     compiler,
	}

	queries := []string{
		`from events | sort timestamp desc | take 10`,
		`from events | where level = "error" | summarize event_count = count() by error.type | sort event_count desc | take 10`,
		`from events | summarize event_count = count() by bin(timestamp, 5m) | sort bin asc`,
	}
	for _, query := range queries {
		body, _ := json.Marshal(map[string]any{"query": query, "limit": 100})
		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(string(body)))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "default", ""))
		rec := httptest.NewRecorder()
		state.HandleLQLQuery(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /lql/query %q: status=%d body=%s", query, rec.Code, rec.Body.String())
		}
		var payload struct {
			RowCount int `json:"row_count"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode /lql/query response: %v", err)
		}
		if payload.RowCount != 1 {
			t.Fatalf("POST /lql/query %q: row_count=%d, want 1 (body=%s)", query, payload.RowCount, rec.Body.String())
		}
	}

	dbBody, _ := json.Marshal(map[string]any{"query": `from events | sort timestamp desc | take 5`, "limit": 5})
	dbReq := httptest.NewRequest(http.MethodPost, "/database/query", strings.NewReader(string(dbBody)))
	dbReq = dbReq.WithContext(publichttp.WithAuthorizedCollector(dbReq.Context(), "default", ""))
	dbRec := httptest.NewRecorder()
	state.HandleDatabaseQuery(dbRec, dbReq)
	if dbRec.Code != http.StatusOK {
		t.Fatalf("POST /database/query: status=%d body=%s", dbRec.Code, dbRec.Body.String())
	}
	if !strings.Contains(dbRec.Body.String(), "ev-1") || strings.Contains(dbRec.Body.String(), "ev-other") {
		t.Fatalf("POST /database/query leaked or omitted rows: %s", dbRec.Body.String())
	}
}
