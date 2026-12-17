package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
	"github.com/rs/zerolog/log"
)

type paginationFakeLQLCompiler struct {
	sqlFn func(req LQLCompileRequest) (ParameterizedPlan, error)
}

func (f paginationFakeLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	return f.sqlFn(req)
}

func (f paginationFakeLQLCompiler) Close(context.Context) error { return nil }

func newTestLQLState(t *testing.T, rowCount int) *collectorState {
	t.Helper()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(`CREATE TABLE events (id INTEGER, service VARCHAR, level VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	if rowCount > 0 {
		if _, err := db.Exec(`INSERT INTO events SELECT i, 'checkout', 'info' FROM range(1, ?) AS t(i)`, rowCount+1); err != nil {
			t.Fatalf("seed events: %v", err)
		}
	}

	conn := &database.SQL{
		DB: db,
		Info: database.Metadata{
			Name:    "primary",
			Backend: "duckdb",
			Enabled: true,
			Primary: true,
		},
	}

	return &collectorState{
		serverSecret:    []byte("test-collector-cursor-secret-32b"),
		queryConnection: conn,
		lqlCompiler: paginationFakeLQLCompiler{
			sqlFn: func(req LQLCompileRequest) (ParameterizedPlan, error) {
				return ParameterizedPlan{
					SQL:   "SELECT id, service, level FROM events ORDER BY id ASC",
					Limit: req.Limit,
				}, nil
			},
		},
	}
}

func postLQLQuery(t *testing.T, state *collectorState, body map[string]any, scope publichttp.AuthorizedCollector) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/lql/query", bytes.NewReader(raw))
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), scope.Name, scope.Environment))
	rec := httptest.NewRecorder()
	state.HandleLQLQuery(rec, req)
	return rec
}

func TestHandleLQLQuery_CursorPaginationAndTruncation(t *testing.T) {
	state := newTestLQLState(t, 1500)
	scope := publichttp.AuthorizedCollector{Name: "prod-collector", Environment: "production"}

	// Page 1: 1,500 matching rows with limit = 1000 -> 1,000 rows, has_more=true, truncated=true, non-empty next_cursor
	rec1 := postLQLQuery(t, state, map[string]any{
		"query": `from events | where service = "checkout" | sort id asc`,
		"limit": 1000,
	}, scope)
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d, body = %s", rec1.Code, rec1.Body.String())
	}

	var page1 struct {
		Rows         []map[string]any `json:"rows"`
		RowCount     int              `json:"row_count"`
		HasMore      bool             `json:"has_more"`
		Truncated    bool             `json:"truncated"`
		LimitApplied int              `json:"limit_applied"`
		NextCursor   string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &page1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if len(page1.Rows) != 1000 || page1.RowCount != 1000 {
		t.Fatalf("page 1 rows = %d (row_count=%d), want 1000", len(page1.Rows), page1.RowCount)
	}
	if !page1.HasMore || !page1.Truncated {
		t.Fatalf("page 1 has_more=%v truncated=%v, want both true", page1.HasMore, page1.Truncated)
	}
	if page1.LimitApplied != 1000 {
		t.Fatalf("page 1 limit_applied = %d, want 1000", page1.LimitApplied)
	}
	if strings.TrimSpace(page1.NextCursor) == "" {
		t.Fatal("page 1 next_cursor is empty, want non-empty cursor")
	}

	// Page 2: submitting next_cursor returns remaining 500 rows with has_more=false, truncated=false, empty next_cursor
	rec2 := postLQLQuery(t, state, map[string]any{
		"query":  `from events | where service = "checkout" | sort id asc`,
		"limit":  1000,
		"cursor": page1.NextCursor,
	}, scope)
	if rec2.Code != http.StatusOK {
		t.Fatalf("page 2 status = %d, body = %s", rec2.Code, rec2.Body.String())
	}

	var page2 struct {
		Rows         []map[string]any `json:"rows"`
		RowCount     int              `json:"row_count"`
		HasMore      bool             `json:"has_more"`
		Truncated    bool             `json:"truncated"`
		LimitApplied int              `json:"limit_applied"`
		NextCursor   string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &page2); err != nil {
		t.Fatalf("decode page 2: %v", err)
	}
	if len(page2.Rows) != 500 || page2.RowCount != 500 {
		t.Fatalf("page 2 rows = %d (row_count=%d), want 500", len(page2.Rows), page2.RowCount)
	}
	if page2.HasMore || page2.Truncated {
		t.Fatalf("page 2 has_more=%v truncated=%v, want both false", page2.HasMore, page2.Truncated)
	}
	if page2.NextCursor != "" {
		t.Fatalf("page 2 next_cursor = %q, want empty", page2.NextCursor)
	}
	if gotID, ok := page2.Rows[0]["id"].(float64); !ok || int(gotID) != 1001 {
		t.Fatalf("page 2 first row id = %#v, want 1001", page2.Rows[0]["id"])
	}
	if gotID, ok := page2.Rows[len(page2.Rows)-1]["id"].(float64); !ok || int(gotID) != 1500 {
		t.Fatalf("page 2 last row id = %#v, want 1500", page2.Rows[len(page2.Rows)-1]["id"])
	}
}

func TestHandleLQLQuery_ExactLimitNotTruncatedAndPageSize(t *testing.T) {
	state := newTestLQLState(t, 100)
	scope := publichttp.AuthorizedCollector{Name: "prod-collector", Environment: "production"}

	rec := postLQLQuery(t, state, map[string]any{
		"query":     "from events | sort id asc",
		"limit":     500,
		"page_size": 100,
	}, scope)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		RowCount     int    `json:"row_count"`
		HasMore      bool   `json:"has_more"`
		Truncated    bool   `json:"truncated"`
		LimitApplied int    `json:"limit_applied"`
		NextCursor   string `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.RowCount != 100 || resp.LimitApplied != 100 {
		t.Fatalf("row_count=%d limit_applied=%d, want 100/100", resp.RowCount, resp.LimitApplied)
	}
	if resp.HasMore || resp.Truncated || resp.NextCursor != "" {
		t.Fatalf("expected exact boundary not truncated: has_more=%v truncated=%v next_cursor=%q", resp.HasMore, resp.Truncated, resp.NextCursor)
	}
}

func TestHandleLQLQuery_RejectsTamperedOrMismatchedCursor(t *testing.T) {
	state := newTestLQLState(t, 25)
	scope := publichttp.AuthorizedCollector{Name: "collector-a", Environment: "prod"}

	rec1 := postLQLQuery(t, state, map[string]any{
		"query":     "from events | sort id asc",
		"page_size": 10,
	}, scope)
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d, body = %s", rec1.Code, rec1.Body.String())
	}
	var page1 struct {
		NextCursor string `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &page1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if page1.NextCursor == "" {
		t.Fatal("expected non-empty cursor")
	}

	cases := []struct {
		name   string
		query  string
		cursor string
		scope  publichttp.AuthorizedCollector
	}{
		{
			name:   "malformed cursor",
			query:  "from events | sort id asc",
			cursor: "not-a-valid-cursor",
			scope:  scope,
		},
		{
			name:   "tampered cursor signature",
			query:  "from events | sort id asc",
			cursor: page1.NextCursor + "x",
			scope:  scope,
		},
		{
			name:   "mismatched query fingerprint",
			query:  "from events | where level = \"error\"",
			cursor: page1.NextCursor,
			scope:  scope,
		},
		{
			name:   "mismatched collector scope",
			query:  "from events | sort id asc",
			cursor: page1.NextCursor,
			scope:  publichttp.AuthorizedCollector{Name: "collector-b", Environment: "prod"},
		},
		{
			name:   "mismatched environment scope",
			query:  "from events | sort id asc",
			cursor: page1.NextCursor,
			scope:  publichttp.AuthorizedCollector{Name: "collector-a", Environment: "staging"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postLQLQuery(t, state, map[string]any{
				"query":     tc.query,
				"page_size": 10,
				"cursor":    tc.cursor,
			}, tc.scope)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", rec.Code, rec.Body.String())
			}
		})
	}
}

type eventsRecordingLQLCompiler struct {
	requests []LQLCompileRequest
	compile  func(LQLCompileRequest) (ParameterizedPlan, error)
}

func (c *eventsRecordingLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	c.requests = append(c.requests, req)
	if c.compile != nil {
		return c.compile(req)
	}
	return ParameterizedPlan{
		SQL:   "SELECT event_id, service, collector, environment FROM events WHERE collector = ? AND environment = ? ORDER BY event_id LIMIT ?",
		Args:  []any{req.Scope.Collector, req.Scope.Environment, req.Limit},
		Limit: req.Limit,
	}, nil
}

func (c *eventsRecordingLQLCompiler) Close(context.Context) error { return nil }

type sqlDBConnection struct {
	db   *sql.DB
	meta database.Metadata
}

func (c *sqlDBConnection) Backend() string             { return c.meta.Backend }
func (c *sqlDBConnection) Metadata() database.Metadata { return c.meta }
func (c *sqlDBConnection) Ping(ctx context.Context) error {
	return c.db.PingContext(ctx)
}
func (c *sqlDBConnection) Close(context.Context) error { return nil }
func (c *sqlDBConnection) Query(ctx context.Context, query string, args ...any) (database.Result, error) {
	return c.QueryWithLimit(ctx, 0, query, args...)
}
func (c *sqlDBConnection) QueryWithLimit(ctx context.Context, limit int, query string, args ...any) (database.Result, error) {
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return database.Result{}, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return database.Result{}, err
	}
	out := make([][]any, 0)
	for rows.Next() {
		if limit > 0 && len(out) >= limit {
			break
		}
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return database.Result{}, err
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		return database.Result{}, err
	}
	return database.Result{Columns: cols, Rows: out}, nil
}

func TestHandleLQLQueryLimitClampingAndExecution(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, service VARCHAR, collector VARCHAR, environment VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	for _, row := range [][4]string{
		{"a-1", "checkout", "collector-a", "production"},
		{"a-2", "billing", "collector-a", "production"},
		{"b-1", "checkout", "collector-b", "production"},
	} {
		if _, err := db.Exec(`INSERT INTO events VALUES (?, ?, ?, ?)`, row[0], row[1], row[2], row[3]); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	conn := &sqlDBConnection{
		db:   db,
		meta: database.Metadata{Name: "primary", Backend: "duckdb"},
	}

	tests := []struct {
		name          string
		body          string
		wantPlanLimit int
	}{
		{name: "limit_10", body: `{"query":"FROM events","limit":10}`, wantPlanLimit: 10},
		{name: "limit_0_clamped", body: `{"query":"FROM events","limit":0}`, wantPlanLimit: 1000},
		{name: "limit_2000_clamped", body: `{"query":"FROM events","limit":2000}`, wantPlanLimit: 1000},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			compiler := &eventsRecordingLQLCompiler{}
			state := &collectorState{
				cfg: collectorConfig{
					authEnabled: false,
				},
				queryConnection: conn,
				lqlCompiler:     compiler,
			}

			req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(tc.body))
			req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "collector-a", "production"))
			rec := httptest.NewRecorder()

			state.HandleLQLQuery(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			if rec.Body.Len() == 0 {
				t.Fatal("expected JSON response body, got empty response")
			}
			if len(compiler.requests) != 1 {
				t.Fatalf("expected 1 compiler invocation, got %d", len(compiler.requests))
			}
			if got := compiler.requests[0].Limit; got != tc.wantPlanLimit+1 {
				t.Fatalf("compiler probe limit = %d, want %d", got, tc.wantPlanLimit+1)
			}
			if compiler.requests[0].Scope.Collector != "collector-a" || compiler.requests[0].Scope.Environment != "production" {
				t.Fatalf("unexpected compiler scope: %+v", compiler.requests[0].Scope)
			}

			var resp struct {
				Columns      []string         `json:"columns"`
				Rows         []map[string]any `json:"rows"`
				RowCount     int              `json:"row_count"`
				LimitApplied int              `json:"limit_applied"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response %q: %v", rec.Body.String(), err)
			}
			if len(resp.Columns) == 0 {
				t.Fatalf("expected non-empty columns in response: %s", rec.Body.String())
			}
			if resp.LimitApplied != tc.wantPlanLimit {
				t.Fatalf("limit_applied=%d, want %d", resp.LimitApplied, tc.wantPlanLimit)
			}
			if resp.RowCount != 2 || len(resp.Rows) != 2 {
				t.Fatalf("row_count=%d len(rows)=%d, want 2; body=%s", resp.RowCount, len(resp.Rows), rec.Body.String())
			}
			if strings.Contains(rec.Body.String(), "b-1") {
				t.Fatalf("response leaked cross-collector row: %s", rec.Body.String())
			}
		})
	}
}

type recordingLQLCompiler struct {
	lastReq LQLCompileRequest
	calls   int
	plan    ParameterizedPlan
	err     error
}

func (c *recordingLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	c.calls++
	c.lastReq = req
	if c.err != nil {
		return ParameterizedPlan{}, c.err
	}
	plan := c.plan
	if plan.SQL == "" {
		plan.SQL = "SELECT value"
	}
	if plan.Limit == 0 {
		plan.Limit = req.Limit
	}
	return plan, nil
}

func (*recordingLQLCompiler) Close(context.Context) error { return nil }

type multiRowDatabaseConnection struct {
	fakeDatabaseConnection
	result database.Result
}

func (m *multiRowDatabaseConnection) QueryWithLimit(_ context.Context, limit int, _ string, _ ...any) (database.Result, error) {
	m.lastLimit = limit
	m.queries++
	return m.result, nil
}

func newLQLTestState(connection database.Connection, compiler LQLCompiler) *collectorState {
	return &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		lqlCompiler:         compiler,
	}
}

func newAuthorizedLQLRequest(body string) *http.Request {
	request := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(body))
	return request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
}

func newTestLQLHandlerState(compiler LQLCompiler) (*collectorState, *fakeDatabaseConnection) {
	connection := &fakeDatabaseConnection{info: database.Metadata{
		Name:    "analytics",
		Backend: "duckdb",
	}}
	state := newLQLTestState(connection, compiler)
	return state, connection
}

func TestHandleLQLQueryLimits(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		wantLimit int
	}{
		{
			name:      "valid limit 50 executes and preserves limit",
			body:      `{"connection":"analytics","query":"from events | take 50","limit":50}`,
			wantLimit: 50,
		},
		{
			name:      "zero limit clamps to 1000",
			body:      `{"connection":"analytics","query":"from events","limit":0}`,
			wantLimit: 1000,
		},
		{
			name:      "limit above 1000 clamps to 1000",
			body:      `{"connection":"analytics","query":"from events","limit":1001}`,
			wantLimit: 1000,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			compiler := &recordingLQLCompiler{}
			state, connection := newTestLQLHandlerState(compiler)

			req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(tc.body))
			req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
			rec := httptest.NewRecorder()

			state.HandleLQLQuery(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != tc.wantLimit+1 {
				t.Fatalf("compile request probe limit = %d, want %d", compiler.lastReq.Limit, tc.wantLimit+1)
			}
			if connection.queries != 1 {
				t.Fatalf("database queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != tc.wantLimit+1 {
				t.Fatalf("database query probe limit = %d, want %d", connection.lastLimit, tc.wantLimit+1)
			}

			var payload struct {
				Connection   string           `json:"connection"`
				Backend      string           `json:"backend"`
				Columns      []string         `json:"columns"`
				Rows         []map[string]any `json:"rows"`
				RowCount     int              `json:"row_count"`
				LimitApplied int              `json:"limit_applied"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response: %v; body=%q", err, rec.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected response metadata: %+v", payload)
			}
			if payload.LimitApplied != tc.wantLimit {
				t.Fatalf("limit_applied = %d, want %d", payload.LimitApplied, tc.wantLimit)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
		})
	}
}
func TestHandleLQLQueryLimitHandling(t *testing.T) {
	tests := []struct {
		name      string
		body      string
		wantLimit int
	}{
		{
			name:      "valid limit 1",
			body:      `{"connection":"analytics","query":"from events | take 1","limit":1}`,
			wantLimit: 1,
		},
		{
			name:      "valid limit 10",
			body:      `{"connection":"analytics","query":"from events | take 10","limit":10}`,
			wantLimit: 10,
		},
		{
			name:      "valid limit 1000",
			body:      `{"connection":"analytics","query":"from events | take 1000","limit":1000}`,
			wantLimit: 1000,
		},
		{
			name:      "omitted limit clamps to 1000",
			body:      `{"connection":"analytics","query":"from events"}`,
			wantLimit: 1000,
		},
		{
			name:      "zero limit clamps to 1000",
			body:      `{"connection":"analytics","query":"from events","limit":0}`,
			wantLimit: 1000,
		},
		{
			name:      "negative limit clamps to 1000",
			body:      `{"connection":"analytics","query":"from events","limit":-1}`,
			wantLimit: 1000,
		},
		{
			name:      "over max limit clamps to 1000",
			body:      `{"connection":"analytics","query":"from events","limit":5000}`,
			wantLimit: 1000,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
			compiler := &recordingLQLCompiler{}
			state := &collectorState{
				cfg: collectorConfig{
					authEnabled:         false,
					databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
				},
				databaseConnections: map[string]database.Connection{"analytics": connection},
				lqlCompiler:         compiler,
			}

			req := httptest.NewRequest(http.MethodPost, "/collectors/acme/lql/query", strings.NewReader(tc.body))
			req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
			rec := httptest.NewRecorder()

			state.HandleLQLQuery(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
			}
			if rec.Body.Len() == 0 {
				t.Fatalf("expected non-empty JSON body, got empty response")
			}

			var payload struct {
				Connection   string           `json:"connection"`
				Backend      string           `json:"backend"`
				Columns      []string         `json:"columns"`
				Rows         []map[string]any `json:"rows"`
				RowCount     int              `json:"row_count"`
				LimitApplied int              `json:"limit_applied"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (body=%q)", err, rec.Body.String())
			}
			if payload.Connection != "analytics" {
				t.Fatalf("connection = %q, want analytics", payload.Connection)
			}
			if payload.Backend != "duckdb" {
				t.Fatalf("backend = %q, want duckdb", payload.Backend)
			}
			if payload.LimitApplied != tc.wantLimit {
				t.Fatalf("limit_applied = %d, want %d", payload.LimitApplied, tc.wantLimit)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != tc.wantLimit+1 {
				t.Fatalf("compiler probe limit = %d, want %d", compiler.lastReq.Limit, tc.wantLimit+1)
			}
			if connection.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != tc.wantLimit+1 {
				t.Fatalf("connection probe limit = %d, want %d", connection.lastLimit, tc.wantLimit+1)
			}
		})
	}
}

func TestScopedQueryEventIDFilterEnforcesOwnership(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, service VARCHAR, collector VARCHAR, environment VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	for _, row := range [][4]string{
		{"a-1", "checkout", "collector-a", "production"},
		{"a-2", "billing", "collector-a", "production"},
		{"a-1", "staging-checkout", "collector-a", "staging"},
		{"a-1", "other-checkout", "collector-b", "production"},
		{"b-1", "other-billing", "collector-b", "production"},
	} {
		if _, err := db.Exec(`INSERT INTO events VALUES (?, ?, ?, ?)`, row[0], row[1], row[2], row[3]); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}
	state := &collectorState{
		cfg:     collectorConfig{duckDBTable: "events"},
		queryDB: db,
	}

	t.Run("matching_event_in_authorized_scope", func(t *testing.T) {
		rec := httptest.NewRecorder()
		state.handleQuery(rec, legacyScopedRequest("collector-a", "production", `{"event_id":"a-1","limit":1}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Columns  []string         `json:"columns"`
			Rows     []map[string]any `json:"rows"`
			RowCount int              `json:"row_count"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.RowCount != 1 || len(resp.Rows) != 1 {
			t.Fatalf("expected 1 row, got row_count=%d rows=%v", resp.RowCount, resp.Rows)
		}
		if resp.Rows[0]["event_id"] != "a-1" || resp.Rows[0]["collector"] != "collector-a" || resp.Rows[0]["environment"] != "production" || resp.Rows[0]["service"] != "checkout" {
			t.Fatalf("unexpected row: %#v", resp.Rows[0])
		}
	})

	t.Run("cross_collector_event_not_leaked", func(t *testing.T) {
		rec := httptest.NewRecorder()
		state.handleQuery(rec, legacyScopedRequest("collector-a", "production", `{"event_id":"b-1","limit":1}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Rows     []map[string]any `json:"rows"`
			RowCount int              `json:"row_count"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.RowCount != 0 || len(resp.Rows) != 0 {
			t.Fatalf("expected 0 rows for cross-collector event_id, got %s", rec.Body.String())
		}
	})

	t.Run("event_id_is_parameterized_against_sql_injection", func(t *testing.T) {
		rec := httptest.NewRecorder()
		state.handleQuery(rec, legacyScopedRequest("collector-a", "production", `{"event_id":"' OR '1'='1","limit":10}`))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		var resp struct {
			RowCount int `json:"row_count"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.RowCount != 0 {
			t.Fatalf("SQL injection payload matched %d rows; body=%s", resp.RowCount, rec.Body.String())
		}
	})

	t.Run("raw_sql_with_event_id_is_still_rejected", func(t *testing.T) {
		rec := httptest.NewRecorder()
		state.handleQuery(rec, legacyScopedRequest("collector-a", "production", `{"event_id":"a-1","sql":"SELECT * FROM events"}`))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
		}
		if got := queryErrorBody(t, rec)["error"]; got != "scoped_raw_sql_unsupported" {
			t.Fatalf("error = %#v, want scoped_raw_sql_unsupported", got)
		}
	})
}

func TestCLIQueryExportDebugEndToEndAgainstCollector(t *testing.T) {
	cliDir, err := filepath.Abs(filepath.Join("..", "..", "..", "cli"))
	if err != nil {
		t.Fatalf("resolve cli dir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cliDir, "cmd", "loza")); err != nil {
		t.Skipf("cli directory unavailable: %v", err)
	}

	cliBin := filepath.Join(t.TempDir(), "loza")
	buildCmd := exec.Command("go", "build", "-o", cliBin, "./cmd/loza")
	buildCmd.Dir = cliDir
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build loza cli: %v\n%s", err, string(out))
	}

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, service VARCHAR, collector VARCHAR, environment VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	for _, row := range [][4]string{
		{"a-1", "checkout", "collector-a", "production"},
		{"a-2", "billing", "collector-a", "production"},
		{"a-1", "staging-checkout", "collector-a", "staging"},
		{"b-1", "other-service", "collector-b", "production"},
	} {
		if _, err := db.Exec(`INSERT INTO events VALUES (?, ?, ?, ?)`, row[0], row[1], row[2], row[3]); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	conn := &sqlDBConnection{
		db:   db,
		meta: database.Metadata{Name: "primary", Backend: "duckdb"},
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled: false,
			duckDBTable: "events",
		},
		queryDB:         db,
		queryConnection: conn,
		lqlCompiler: &eventsRecordingLQLCompiler{
			compile: func(req LQLCompileRequest) (ParameterizedPlan, error) {
				if eventID, ok := req.Parameters["event_id"]; ok {
					return ParameterizedPlan{
						SQL:   "SELECT event_id, service, collector, environment FROM events WHERE collector = ? AND environment = ? AND event_id = ? ORDER BY event_id LIMIT ?",
						Args:  []any{req.Scope.Collector, req.Scope.Environment, eventID.Value, req.Limit},
						Limit: req.Limit,
					}, nil
				}
				return ParameterizedPlan{
					SQL:   "SELECT event_id, service, collector, environment FROM events WHERE collector = ? AND environment = ? ORDER BY event_id LIMIT ?",
					Args:  []any{req.Scope.Collector, req.Scope.Environment, req.Limit},
					Limit: req.Limit,
				}, nil
			},
		},
	}

	mux := http.NewServeMux()
	withScope := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			next(w, r.WithContext(publichttp.WithAuthorizedCollector(r.Context(), "collector-a", "production")))
		}
	}
	mux.HandleFunc("POST /lql/query", withScope(state.HandleLQLQuery))
	mux.HandleFunc("POST /collectors/{collector}/lql/query", withScope(state.HandleLQLQuery))
	mux.HandleFunc("POST /query", withScope(state.HandleQuery))
	mux.HandleFunc("POST /collectors/{collector}/query", withScope(state.HandleQuery))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	cfgPath := filepath.Join(t.TempDir(), "loza-cli.yaml")
	if err := os.WriteFile(cfgPath, []byte("collector_url: "+srv.URL+"\n"), 0o600); err != nil {
		t.Fatalf("write cli config: %v", err)
	}

	runCLI := func(args ...string) ([]byte, error) {
		cmd := exec.Command(cliBin, args...)
		cmd.Dir = cliDir
		cmd.Env = append(os.Environ(), "LOZA_CLI_CONFIG="+cfgPath)
		return cmd.CombinedOutput()
	}

	t.Run("query_lql_json", func(t *testing.T) {
		out, err := runCLI("query", "-q", "FROM events", "--limit", "10", "--format", "json")
		if err != nil {
			t.Fatalf("loza query failed: %v\n%s", err, string(out))
		}
		var resp struct {
			Columns  []string         `json:"columns"`
			Rows     []map[string]any `json:"rows"`
			RowCount int              `json:"row_count"`
		}
		if err := json.Unmarshal(out, &resp); err != nil {
			t.Fatalf("decode loza query json %q: %v", string(out), err)
		}
		if resp.RowCount != 2 || len(resp.Rows) != 2 || len(resp.Columns) == 0 {
			t.Fatalf("unexpected query result: %s", string(out))
		}
		if strings.Contains(string(out), "b-1") || strings.Contains(string(out), "staging-checkout") {
			t.Fatalf("loza query leaked out-of-scope row: %s", string(out))
		}
	})

	t.Run("export_lql_and_debug_with_lql_disabled", func(t *testing.T) {
		exportPath := filepath.Join(t.TempDir(), "events.ndjson")
		out, err := runCLI("export", "--output", exportPath)
		if err != nil {
			t.Fatalf("loza export failed: %v\n%s", err, string(out))
		}
		raw, err := os.ReadFile(exportPath)
		if err != nil {
			t.Fatalf("read exported file: %v", err)
		}
		scanner := bufio.NewScanner(strings.NewReader(string(raw)))
		exported := 0
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}
			var row map[string]any
			if err := json.Unmarshal([]byte(line), &row); err != nil {
				t.Fatalf("export line is not valid NDJSON %q: %v", line, err)
			}
			if row["collector"] != "collector-a" || row["environment"] != "production" {
				t.Fatalf("exported out-of-scope row: %#v", row)
			}
			exported++
		}
		if exported != 2 {
			t.Fatalf("expected 2 exported NDJSON rows, got %d (%q)", exported, string(raw))
		}

		debugOut, err := runCLI("debug", "event", "a-1")
		if err != nil {
			t.Fatalf("loza debug event failed: %v\n%s", err, string(debugOut))
		}
		if !strings.Contains(string(debugOut), "a-1") || !strings.Contains(string(debugOut), "checkout") {
			t.Fatalf("unexpected debug event output: %s", string(debugOut))
		}
		if strings.Contains(string(debugOut), "staging-checkout") || strings.Contains(string(debugOut), "collector-b") {
			t.Fatalf("debug event leaked out-of-scope data: %s", string(debugOut))
		}

		missingOut, err := runCLI("debug", "event", "b-1")
		if err != nil {
			t.Fatalf("loza debug event for cross-collector ID failed: %v\n%s", err, string(missingOut))
		}
		if !strings.Contains(string(missingOut), "Event not found") {
			t.Fatalf("expected Event not found for cross-collector event_id, got: %s", string(missingOut))
		}
	})

	t.Run("raw_sql_exits_nonzero_with_lql_guidance", func(t *testing.T) {
		out, err := runCLI("query", "-q", "SELECT * FROM events", "--raw-sql")
		if err == nil {
			t.Fatalf("expected non-zero exit for --raw-sql, got success: %s", string(out))
		}
		msg := string(out)
		if !strings.Contains(msg, "LQL") || !strings.Contains(msg, "FROM events") {
			t.Fatalf("expected actionable LQL migration message, got: %s", msg)
		}
	})
}

func TestHandleLQLQueryRejectsOversizedBodyWith413(t *testing.T) {
	compiler := &recordingLQLCompiler{}
	state, connection := newTestLQLHandlerState(compiler)

	oversized := `{"connection":"analytics","query":"` + strings.Repeat("a", (1<<20)+64) + `","limit":10}`
	req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(oversized))
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
	rec := httptest.NewRecorder()

	state.HandleLQLQuery(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body=%s", rec.Code, rec.Body.String())
	}
	if compiler.calls != 0 || connection.queries != 0 {
		t.Fatalf("oversized request should not reach compiler or database: compiler=%d queries=%d", compiler.calls, connection.queries)
	}
}

func TestHandleLQLQueryMapsCompileErrorAndUnavailableStatusCodes(t *testing.T) {
	t.Run("compile error returns 400", func(t *testing.T) {
		compiler := &recordingLQLCompiler{
			err: NewLQLCompileError(LQLDiagnostic{
				Code:     "invalid_params",
				Severity: "error",
				Message:  "bad parameter",
			}),
		}
		state, _ := newTestLQLHandlerState(compiler)

		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"analytics","query":"from events","limit":50}`))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
		rec := httptest.NewRecorder()

		state.HandleLQLQuery(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"invalid_params"`) {
			t.Fatalf("expected diagnostic code in 400 body, got %s", rec.Body.String())
		}
	})

	t.Run("compiler unavailable returns 503", func(t *testing.T) {
		compiler := &recordingLQLCompiler{
			err: NewLQLCompilerUnavailable(errors.New("process exited (stderr: panic)")),
		}
		state, _ := newTestLQLHandlerState(compiler)

		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"analytics","query":"from events","limit":50}`))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
		rec := httptest.NewRecorder()

		state.HandleLQLQuery(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503; body=%s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "stderr") {
			t.Fatalf("503 response should not leak internal stderr to client: %s", rec.Body.String())
		}
	})
}

func TestHandleLQLQueryRespectsStricterPlanLimit(t *testing.T) {
	connection := &fakeDatabaseConnection{
		info: database.Metadata{Name: "analytics", Backend: "duckdb"},
	}
	state := newLQLTestState(connection, fakeLQLCompiler{planLimit: 3})

	recorder := httptest.NewRecorder()
	state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events","limit":50}`))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	if connection.queries != 1 {
		t.Fatalf("connection queries = %d, want 1", connection.queries)
	}
	if connection.lastLimit != 3 {
		t.Fatalf("connection limit = %d, want plan limit 3", connection.lastLimit)
	}
}

type pagedFakeDatabaseConnection struct {
	info      database.Metadata
	allRows   [][]any
	columns   []string
	lastLimit int
	offset    int
}

func (f *pagedFakeDatabaseConnection) Backend() string             { return f.info.Backend }
func (f *pagedFakeDatabaseConnection) Metadata() database.Metadata { return f.info }
func (f *pagedFakeDatabaseConnection) Query(ctx context.Context, query string, args ...any) (database.Result, error) {
	return f.QueryWithLimit(ctx, 0, query, args...)
}
func (f *pagedFakeDatabaseConnection) QueryWithLimit(_ context.Context, limit int, _ string, args ...any) (database.Result, error) {
	f.lastLimit = limit
	offset := 0
	if len(args) > 0 {
		if v, ok := args[0].(int); ok {
			offset = v
		}
	}
	f.offset = offset
	if offset >= len(f.allRows) {
		return database.Result{Columns: f.columns, Rows: nil}, nil
	}
	end := len(f.allRows)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return database.Result{
		Columns: f.columns,
		Rows:    append([][]any(nil), f.allRows[offset:end]...),
	}, nil
}
func (f *pagedFakeDatabaseConnection) Ping(context.Context) error  { return nil }
func (f *pagedFakeDatabaseConnection) Close(context.Context) error { return nil }

type offsetEchoCompiler struct{}

func (offsetEchoCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	return ParameterizedPlan{
		SQL:   "SELECT id FROM events OFFSET $1",
		Args:  []any{req.Offset},
		Limit: req.Limit,
	}, nil
}
func (offsetEchoCompiler) Close(context.Context) error { return nil }

func TestHandleLQLQueryPaginationAndCursorRejection(t *testing.T) {
	conn := &pagedFakeDatabaseConnection{
		info:    database.Metadata{Name: "analytics", Backend: "duckdb"},
		columns: []string{"event_id"},
		allRows: [][]any{{"evt_1"}, {"evt_2"}, {"evt_3"}, {"evt_4"}, {"evt_5"}},
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": conn},
		lqlCompiler:         offsetEchoCompiler{},
	}

	type lqlResp struct {
		Rows       []map[string]any `json:"rows"`
		RowCount   int              `json:"row_count"`
		Truncated  bool             `json:"truncated"`
		HasMore    bool             `json:"has_more"`
		NextCursor string           `json:"next_cursor"`
	}

	doQuery := func(body, collector, env string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(body))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), collector, env))
		rec := httptest.NewRecorder()
		state.HandleLQLQuery(rec, req)
		return rec
	}

	// Page 1: limit 2 -> evt_1, evt_2, truncated=true, has_more=true
	rec := doQuery(`{"connection":"analytics","query":"from events","limit":2}`, "acme", "prod")
	if rec.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var p1 lqlResp
	if err := json.Unmarshal(rec.Body.Bytes(), &p1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if !p1.Truncated || !p1.HasMore || p1.NextCursor == "" || p1.RowCount != 2 {
		t.Fatalf("unexpected page 1 metadata: %+v", p1)
	}
	if p1.Rows[0]["event_id"] != "evt_1" || p1.Rows[1]["event_id"] != "evt_2" {
		t.Fatalf("unexpected page 1 rows: %+v", p1.Rows)
	}

	// Cursor from page 1 must be rejected for tampered token, different query, different params, or different scope.
	rejectCases := []struct {
		name      string
		body      string
		collector string
		env       string
	}{
		{"tampered cursor", fmt.Sprintf(`{"connection":"analytics","query":"from events","cursor":%q}`, p1.NextCursor+"tampered"), "acme", "prod"},
		{"different query", fmt.Sprintf(`{"connection":"analytics","query":"from events | where level == 'error'","cursor":%q}`, p1.NextCursor), "acme", "prod"},
		{"different params", fmt.Sprintf(`{"connection":"analytics","query":"from events","parameters":{"a":{"type":"string","value":"1"}},"cursor":%q}`, p1.NextCursor), "acme", "prod"},
		{"different collector", fmt.Sprintf(`{"connection":"analytics","query":"from events","cursor":%q}`, p1.NextCursor), "other", "prod"},
		{"different env", fmt.Sprintf(`{"connection":"analytics","query":"from events","cursor":%q}`, p1.NextCursor), "acme", "staging"},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			badRec := doQuery(tc.body, tc.collector, tc.env)
			if badRec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400; body=%s", tc.name, badRec.Code, badRec.Body.String())
			}
		})
	}

	// Page 2 (inheriting limit from cursor when limit omitted): evt_3, evt_4
	rec = doQuery(fmt.Sprintf(`{"connection":"analytics","query":"from events","cursor":%q}`, p1.NextCursor), "acme", "prod")
	if rec.Code != http.StatusOK {
		t.Fatalf("page 2 status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var p2 lqlResp
	if err := json.Unmarshal(rec.Body.Bytes(), &p2); err != nil {
		t.Fatalf("decode page 2: %v", err)
	}
	if !p2.Truncated || !p2.HasMore || p2.NextCursor == "" || p2.RowCount != 2 {
		t.Fatalf("unexpected page 2 metadata: %+v", p2)
	}
	if p2.Rows[0]["event_id"] != "evt_3" || p2.Rows[1]["event_id"] != "evt_4" {
		t.Fatalf("unexpected page 2 rows: %+v", p2.Rows)
	}

	// Page 3 (final page): evt_5, truncated=false, has_more=false, no next_cursor
	rec = doQuery(fmt.Sprintf(`{"connection":"analytics","query":"from events","cursor":%q}`, p2.NextCursor), "acme", "prod")
	if rec.Code != http.StatusOK {
		t.Fatalf("page 3 status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var p3 lqlResp
	if err := json.Unmarshal(rec.Body.Bytes(), &p3); err != nil {
		t.Fatalf("decode page 3: %v", err)
	}
	if p3.Truncated || p3.HasMore || p3.NextCursor != "" || p3.RowCount != 1 {
		t.Fatalf("unexpected page 3 metadata: %+v", p3)
	}
	if p3.Rows[0]["event_id"] != "evt_5" {
		t.Fatalf("unexpected page 3 rows: %+v", p3.Rows)
	}
}

func TestHandleLQLQueryLiveDuckDBPagination(t *testing.T) {
	binary := testLQLBinary(t)
	compiler, err := newLQLStdioCompiler(context.Background(), collectorConfig{
		lqlBinary:           binary,
		lqlExpectedProtocol: 1,
		lqlExpectedLanguage: "0.1",
		lqlStartupTimeout:   5 * time.Second,
		lqlCompileTimeout:   5 * time.Second,
		lqlMaxConcurrent:    1,
	})
	if err != nil {
		t.Fatalf("start lql compiler: %v", err)
	}
	defer compiler.Close(context.Background())

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE events (
			event_id VARCHAR,
			event_name VARCHAR,
			level VARCHAR,
			service VARCHAR,
			timestamp VARCHAR,
			collector VARCHAR,
			environment VARCHAR,
			raw VARCHAR
		);
		INSERT INTO events VALUES
			('evt_1', 'req.err', 'error', 'api', '2026-01-01T00:01:00Z', 'acme', 'prod', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_1"}'),
			('evt_2', 'req.err', 'error', 'api', '2026-01-01T00:02:00Z', 'acme', 'prod', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_2"}'),
			('evt_3', 'req.err', 'error', 'api', '2026-01-01T00:03:00Z', 'acme', 'prod', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_3"}'),
			('evt_4', 'req.err', 'error', 'api', '2026-01-01T00:04:00Z', 'acme', 'prod', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_4"}'),
			('evt_5', 'req.err', 'error', 'api', '2026-01-01T00:05:00Z', 'acme', 'prod', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_5"}'),
			('evt_other', 'req.err', 'error', 'api', '2026-01-01T00:06:00Z', 'other', 'prod', '{"collector":"other","environment":"prod","level":"error","event_id":"evt_other"}');
	`)
	if err != nil {
		t.Fatalf("seed duckdb: %v", err)
	}

	conn := &database.SQL{
		DB: db,
		Info: database.Metadata{
			Name:    "analytics",
			Backend: "duckdb",
			Table:   "events",
			Enabled: true,
		},
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled: false,
			databaseConnections: []databaseConnectionConfig{{
				name:         "analytics",
				backend:      "duckdb",
				table:        "events",
				queryTimeout: 5 * time.Second,
				schema: map[string]string{
					"event_id":    "event_id",
					"event":       "event",
					"level":       "level",
					"service":     "service",
					"timestamp":   "timestamp",
					"collector":   "collector",
					"environment": "environment",
				},
				columnTypes: map[string]string{
					"timestamp": "TIMESTAMP",
				},
			}},
		},
		databaseConnections: map[string]database.Connection{"analytics": conn},
		lqlCompiler:         compiler,
	}

	var collected []string
	cursor := ""
	pages := 0
	for {
		pages++
		payload := map[string]any{
			"connection": "analytics",
			"query":      `from events | where timestamp >= $loza_since | where level = "error" | sort timestamp asc | project event_id, level`,
			"parameters": map[string]any{
				"loza_since": map[string]any{"type": "timestamp", "value": "2026-01-01T00:01:00Z"},
			},
			"limit": 2,
		}
		if cursor != "" {
			payload["cursor"] = cursor
		}
		rawReq, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(string(rawReq)))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
		rec := httptest.NewRecorder()
		state.HandleLQLQuery(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("page %d status = %d, body = %s", pages, rec.Code, rec.Body.String())
		}
		var resp struct {
			Rows       []map[string]any `json:"rows"`
			Truncated  bool             `json:"truncated"`
			HasMore    bool             `json:"has_more"`
			NextCursor string           `json:"next_cursor"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode page %d: %v", pages, err)
		}
		for _, row := range resp.Rows {
			collected = append(collected, fmt.Sprint(row["event_id"]))
		}
		if !resp.HasMore {
			if resp.Truncated || resp.NextCursor != "" {
				t.Fatalf("final page should have truncated=false and empty next_cursor: %+v", resp)
			}
			break
		}
		if !resp.Truncated || resp.NextCursor == "" {
			t.Fatalf("intermediate page %d missing truncated/next_cursor: %+v", pages, resp)
		}
		cursor = resp.NextCursor
	}

	want := []string{"evt_1", "evt_2", "evt_3", "evt_4", "evt_5"}
	if pages != 3 || strings.Join(collected, ",") != strings.Join(want, ",") {
		t.Fatalf("live duckdb pagination got %d pages %v, want 3 pages %v", pages, collected, want)
	}
}

func TestHandleLQLQueryCompileErrorMapping(t *testing.T) {
	t.Run("diagnostics return 400", func(t *testing.T) {
		connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
		compiler := &recordingLQLCompiler{
			err: NewLQLCompileError(LQLDiagnostic{
				Code:     "E_SYNTAX",
				Severity: "error",
				Message:  "unexpected token",
			}),
		}
		state := &collectorState{
			cfg: collectorConfig{
				authEnabled:         false,
				databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
			},
			databaseConnections: map[string]database.Connection{"analytics": connection},
			lqlCompiler:         compiler,
		}

		req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"analytics","query":"bad query","limit":10}`))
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
			t.Fatalf("decode response JSON: %v (body=%q)", err, rec.Body.String())
		}
		if payload.Error != "lql_compile_failed" {
			t.Fatalf("error = %q, want lql_compile_failed", payload.Error)
		}
		if len(payload.Diagnostics) != 1 || payload.Diagnostics[0].Code != "E_SYNTAX" || payload.Diagnostics[0].Message != "unexpected token" {
			t.Fatalf("unexpected diagnostics: %+v", payload.Diagnostics)
		}
	})

	outageCases := []struct {
		name     string
		compiler LQLCompiler
		secret   string
		wantLog  bool
	}{
		{
			name:     "nil compiler returns 503",
			compiler: nil,
			wantLog:  false,
		},
		{
			name:     "unavailable compile error returns 503",
			compiler: &recordingLQLCompiler{err: NewLQLCompilerUnavailable(errors.New("internal socket /var/run/lql.sock refused"))},
			secret:   "/var/run/lql.sock",
			wantLog:  true,
		},
		{
			name:     "generic error returns 503",
			compiler: &recordingLQLCompiler{err: fmt.Errorf("unexpected pipe failure: secret-internal-detail")},
			secret:   "secret-internal-detail",
			wantLog:  true,
		},
	}

	for _, tc := range outageCases {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			prevLogger := log.Logger
			log.Logger = log.Output(&logBuf)
			t.Cleanup(func() { log.Logger = prevLogger })

			connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
			state := &collectorState{
				cfg: collectorConfig{
					authEnabled:         false,
					databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
				},
				databaseConnections: map[string]database.Connection{"analytics": connection},
				lqlCompiler:         tc.compiler,
			}

			req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"analytics","query":"from events","limit":10}`))
			req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
			rec := httptest.NewRecorder()

			state.HandleLQLQuery(rec, req)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", rec.Code, rec.Body.String())
			}
			var payload struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (body=%q)", err, rec.Body.String())
			}
			if payload.Error != "lql_compiler_unavailable" {
				t.Fatalf("error = %q, want lql_compiler_unavailable", payload.Error)
			}
			if tc.secret != "" && strings.Contains(rec.Body.String(), tc.secret) {
				t.Fatalf("response body leaked internal error text: %s", rec.Body.String())
			}
			if tc.wantLog {
				logged := logBuf.String()
				if !strings.Contains(logged, `"request_id":"lql_`) || !strings.Contains(logged, "lql compiler unavailable") {
					t.Fatalf("expected outage log with request_id, got: %s", logged)
				}
			}
		})
	}
}

func TestHandleLQLQueryValidLimitsExecuteAndPreserveLimit(t *testing.T) {
	for _, limit := range []int{1, 10, 1000} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) {
			compiler := &recordingLQLCompiler{}
			state, conn := newTestLQLHandlerState(compiler)

			body := fmt.Sprintf(`{"connection":"analytics","query":"from events | take %d","limit":%d}`, limit, limit)
			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != limit+1 {
				t.Fatalf("compiler probe limit = %d, want %d", compiler.lastReq.Limit, limit+1)
			}
			if conn.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", conn.queries)
			}
			if conn.lastLimit != limit+1 {
				t.Fatalf("connection lastLimit = %d, want %d", conn.lastLimit, limit+1)
			}

			var payload struct {
				Connection   string           `json:"connection"`
				Backend      string           `json:"backend"`
				Columns      []string         `json:"columns"`
				Rows         []map[string]any `json:"rows"`
				RowCount     int              `json:"row_count"`
				LimitApplied int              `json:"limit_applied"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v; body=%q", err, recorder.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected connection metadata: %+v", payload)
			}
			if payload.LimitApplied != limit {
				t.Fatalf("limit_applied = %d, want %d", payload.LimitApplied, limit)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
		})
	}
}

func TestHandleLQLQueryValidLimits(t *testing.T) {
	for _, limit := range []int{1, 50, 1000} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) {
			connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
			compiler := &recordingLQLCompiler{}
			state := newLQLTestState(connection, compiler)

			body := fmt.Sprintf(`{"connection":"analytics","query":"from events | take %d","limit":%d}`, limit, limit)
			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if recorder.Body.Len() == 0 {
				t.Fatal("expected JSON response body, got empty body")
			}

			var payload struct {
				Connection   string           `json:"connection"`
				Backend      string           `json:"backend"`
				Columns      []string         `json:"columns"`
				Rows         []map[string]any `json:"rows"`
				RowCount     int              `json:"row_count"`
				LimitApplied int              `json:"limit_applied"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (body=%s)", err, recorder.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected metadata: connection=%q backend=%q", payload.Connection, payload.Backend)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
			if payload.LimitApplied != limit {
				t.Fatalf("limit_applied = %d, want %d", payload.LimitApplied, limit)
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != limit+1 {
				t.Fatalf("compiled limit = %d, want %d (page size + 1 probe)", compiler.lastReq.Limit, limit+1)
			}
			if compiler.lastReq.Scope != (LQLScope{Collector: "acme", Environment: "prod"}) {
				t.Fatalf("compiled scope = %+v, want acme/prod", compiler.lastReq.Scope)
			}
			if connection.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != limit+1 {
				t.Fatalf("QueryWithLimit limit = %d, want %d (page size + 1 probe)", connection.lastLimit, limit+1)
			}
		})
	}
}

func TestHandleLQLQueryDefaultedAndClampedLimits(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{name: "limit_zero", body: `{"connection":"analytics","query":"from events","limit":0}`},
		{name: "limit_omitted", body: `{"connection":"analytics","query":"from events"}`},
		{name: "limit_negative", body: `{"connection":"analytics","query":"from events","limit":-1}`},
		{name: "limit_over_max", body: `{"connection":"analytics","query":"from events","limit":1001}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiler := &recordingLQLCompiler{}
			state, conn := newTestLQLHandlerState(compiler)

			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(tc.body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != 1001 {
				t.Fatalf("compiler probe limit = %d, want 1001", compiler.lastReq.Limit)
			}
			if conn.queries != 1 || conn.lastLimit != 1001 {
				t.Fatalf("connection queries=%d lastLimit=%d, want 1 and 1001", conn.queries, conn.lastLimit)
			}
			var payload struct {
				LimitApplied int `json:"limit_applied"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v; body=%q", err, recorder.Body.String())
			}
			if payload.LimitApplied != 1000 {
				t.Fatalf("limit_applied = %d, want 1000", payload.LimitApplied)
			}
		})
	}
}

func TestHandleLQLQueryClampsOutOfRangeLimits(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{name: "omitted", body: `{"connection":"analytics","query":"from events"}`},
		{name: "zero", body: `{"connection":"analytics","query":"from events","limit":0}`},
		{name: "negative", body: `{"connection":"analytics","query":"from events","limit":-5}`},
		{name: "above_max", body: `{"connection":"analytics","query":"from events","limit":2000}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
			compiler := &recordingLQLCompiler{}
			state := newLQLTestState(connection, compiler)

			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(tc.body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			var payload struct {
				LimitApplied int `json:"limit_applied"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (body=%s)", err, recorder.Body.String())
			}
			if payload.LimitApplied != 1000 {
				t.Fatalf("limit_applied = %d, want clamped 1000", payload.LimitApplied)
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != 1001 {
				t.Fatalf("compiled limit = %d, want 1001 (clamped 1000 + 1 probe)", compiler.lastReq.Limit)
			}
			if connection.lastLimit != 1001 {
				t.Fatalf("QueryWithLimit limit = %d, want 1001 (clamped 1000 + 1 probe)", connection.lastLimit)
			}
		})
	}
}

func TestHandleLQLQueryMapsClientRPCErrorsToHTTP400(t *testing.T) {
	compiler := &recordingLQLCompiler{
		err: NewLQLCompileError(LQLDiagnostic{
			Code:     "invalid_target",
			Severity: "error",
			Message:  "unsupported target",
		}),
	}
	state, _ := newTestLQLHandlerState(compiler)

	recorder := httptest.NewRecorder()
	state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events","limit":10}`))

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Error       string          `json:"error"`
		Diagnostics []LQLDiagnostic `json:"diagnostics"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode error payload: %v; body=%q", err, recorder.Body.String())
	}
	if payload.Error != "lql_compile_failed" {
		t.Fatalf("error = %q, want %q", payload.Error, "lql_compile_failed")
	}
	if len(payload.Diagnostics) != 1 || payload.Diagnostics[0].Code != "invalid_target" || payload.Diagnostics[0].Message != "unsupported target" {
		t.Fatalf("unexpected diagnostics: %+v", payload.Diagnostics)
	}
}

func TestHandleLQLQueryReturnsCompilerDiagnostics(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
	compiler := &recordingLQLCompiler{
		err: NewLQLCompileError(LQLDiagnostic{
			Code:     "E1001",
			Severity: "error",
			Message:  "unknown column foo",
		}),
	}
	state := newLQLTestState(connection, compiler)

	recorder := httptest.NewRecorder()
	state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events | select foo","limit":25}`))

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", recorder.Code, recorder.Body.String())
	}
	if connection.queries != 0 {
		t.Fatalf("expected 0 database queries on compile error, got %d", connection.queries)
	}

	var payload struct {
		Error       string          `json:"error"`
		Diagnostics []LQLDiagnostic `json:"diagnostics"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode error response: %v (body=%s)", err, recorder.Body.String())
	}
	if payload.Error != "lql_compile_failed" {
		t.Fatalf("error = %q, want lql_compile_failed", payload.Error)
	}
	if len(payload.Diagnostics) != 1 || payload.Diagnostics[0].Code != "E1001" || payload.Diagnostics[0].Message != "unknown column foo" {
		t.Fatalf("unexpected diagnostics: %+v", payload.Diagnostics)
	}
}

func TestHandleLQLQueryMapsUnavailableErrorsToHTTP503(t *testing.T) {
	cases := []struct {
		name     string
		compiler LQLCompiler
	}{
		{
			name:     "compiler_unavailable_error",
			compiler: &recordingLQLCompiler{err: NewLQLCompilerUnavailable(errors.New("protocol or language version mismatch"))},
		},
		{
			name:     "generic_compiler_error",
			compiler: &recordingLQLCompiler{err: errors.New("unexpected io failure")},
		},
		{
			name:     "nil_compiler",
			compiler: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := newTestLQLHandlerState(tc.compiler)
			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events","limit":10}`))

			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			var payload struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode error payload: %v; body=%q", err, recorder.Body.String())
			}
			if payload.Error != "lql_compiler_unavailable" {
				t.Fatalf("error = %q, want %q", payload.Error, "lql_compiler_unavailable")
			}
		})
	}
}

func TestHandleLQLQueryReturnsCompilerUnavailable(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
	compiler := &recordingLQLCompiler{
		err: NewLQLCompilerUnavailable(errors.New("process exited")),
	}
	state := newLQLTestState(connection, compiler)

	recorder := httptest.NewRecorder()
	state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events","limit":10}`))

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), `"lql_compiler_unavailable"`) {
		t.Fatalf("unexpected body: %s", recorder.Body.String())
	}
}

func TestHandleLQLQueryThreadsPlanLimitToConnection(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
	state := newLQLTestState(connection, fakeLQLCompiler{planLimit: 3})

	recorder := httptest.NewRecorder()
	state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events","limit":50}`))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	if connection.queries != 1 {
		t.Fatalf("queries = %d, want 1", connection.queries)
	}
	if connection.lastLimit != 3 {
		t.Fatalf("QueryWithLimit limit = %d, want plan limit 3", connection.lastLimit)
	}
}

func TestHandleLQLQueryTruncatesRowsAboveRequestLimit(t *testing.T) {
	connection := &multiRowDatabaseConnection{
		fakeDatabaseConnection: fakeDatabaseConnection{
			info: database.Metadata{Name: "analytics", Backend: "duckdb"},
		},
		result: database.Result{
			Columns: []string{"id"},
			Rows:    [][]any{{1}, {2}, {3}, {4}, {5}},
		},
	}
	state := newLQLTestState(connection, fakeLQLCompiler{})

	recorder := httptest.NewRecorder()
	state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(`{"connection":"analytics","query":"from events","limit":2}`))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}

	var payload struct {
		Rows     []map[string]any `json:"rows"`
		RowCount int              `json:"row_count"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response JSON: %v (body=%s)", err, recorder.Body.String())
	}
	if payload.RowCount != 2 || len(payload.Rows) != 2 {
		t.Fatalf("got %d rows (row_count=%d), want 2", len(payload.Rows), payload.RowCount)
	}
	if payload.Rows[0]["id"] != float64(1) || payload.Rows[1]["id"] != float64(2) {
		t.Fatalf("unexpected truncated rows: %+v", payload.Rows)
	}
}
