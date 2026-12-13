package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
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
		limit     int
		wantLimit int
	}{
		{name: "min valid limit 1", limit: 1, wantLimit: 1},
		{name: "mid valid limit 10", limit: 10, wantLimit: 10},
		{name: "max valid limit 1000", limit: 1000, wantLimit: 1000},
		{name: "zero limit clamps to 1000", limit: 0, wantLimit: 1000},
		{name: "negative limit clamps to 1000", limit: -5, wantLimit: 1000},
		{name: "above max limit clamps to 1000", limit: 5000, wantLimit: 1000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			connection := &fakeDatabaseConnection{
				info: database.Metadata{Name: "analytics", Backend: "duckdb"},
			}
			state := newLQLTestState(connection, fakeLQLCompiler{})

			body := fmt.Sprintf(`{"connection":"analytics","query":"from events","limit":%d}`, tt.limit)
			recorder := httptest.NewRecorder()

			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if connection.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != tt.wantLimit+1 {
				t.Fatalf("connection probe limit = %d, want %d", connection.lastLimit, tt.wantLimit+1)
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
				t.Fatalf("decode response JSON: %v (raw=%q)", err, recorder.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected connection/backend: %+v", payload)
			}
			if payload.LimitApplied != tt.wantLimit {
				t.Fatalf("limit_applied = %d, want %d", payload.LimitApplied, tt.wantLimit)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
		})
	}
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
