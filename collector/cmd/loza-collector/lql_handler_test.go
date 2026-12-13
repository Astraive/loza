package main

import (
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
			if compiler.lastReq.Limit != tc.wantLimit {
				t.Fatalf("compile request limit = %d, want %d", compiler.lastReq.Limit, tc.wantLimit)
			}
			if connection.queries != 1 {
				t.Fatalf("database queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != tc.wantLimit+1 {
				t.Fatalf("database query limit = %d, want %d (limit + 1 lookahead)", connection.lastLimit, tc.wantLimit+1)
			}

			var payload struct {
				Connection string           `json:"connection"`
				Backend    string           `json:"backend"`
				Columns    []string         `json:"columns"`
				Rows       []map[string]any `json:"rows"`
				RowCount   int              `json:"row_count"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response: %v; body=%q", err, rec.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected response metadata: %+v", payload)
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
				t.Fatalf("connection limit = %d, want %d (limit + 1 lookahead)", connection.lastLimit, tt.wantLimit+1)
			}

			var payload struct {
				Connection string           `json:"connection"`
				Backend    string           `json:"backend"`
				Columns    []string         `json:"columns"`
				Rows       []map[string]any `json:"rows"`
				RowCount   int              `json:"row_count"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (raw=%q)", err, recorder.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected connection/backend: %+v", payload)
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
	if connection.lastLimit != 4 {
		t.Fatalf("connection limit = %d, want plan limit + 1 (4)", connection.lastLimit)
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
			raw VARCHAR
		);
		INSERT INTO events VALUES
			('evt_1', 'req.err', 'error', 'api', '2026-01-01T00:01:00Z', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_1"}'),
			('evt_2', 'req.err', 'error', 'api', '2026-01-01T00:02:00Z', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_2"}'),
			('evt_3', 'req.err', 'error', 'api', '2026-01-01T00:03:00Z', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_3"}'),
			('evt_4', 'req.err', 'error', 'api', '2026-01-01T00:04:00Z', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_4"}'),
			('evt_5', 'req.err', 'error', 'api', '2026-01-01T00:05:00Z', '{"collector":"acme","environment":"prod","level":"error","event_id":"evt_5"}'),
			('evt_other', 'req.err', 'error', 'api', '2026-01-01T00:06:00Z', '{"collector":"other","environment":"prod","level":"error","event_id":"evt_other"}');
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
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: 5 * time.Second}},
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
				Connection string           `json:"connection"`
				Backend    string           `json:"backend"`
				Columns    []string         `json:"columns"`
				Rows       []map[string]any `json:"rows"`
				RowCount   int              `json:"row_count"`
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
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != limit {
				t.Fatalf("compiled limit = %d, want %d", compiler.lastReq.Limit, limit)
			}
			if compiler.lastReq.Scope != (LQLScope{Collector: "acme", Environment: "prod"}) {
				t.Fatalf("compiled scope = %+v, want acme/prod", compiler.lastReq.Scope)
			}
			if connection.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != limit+1 {
				t.Fatalf("QueryWithLimit limit = %d, want %d", connection.lastLimit, limit+1)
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
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != 1000 {
				t.Fatalf("compiled limit = %d, want clamped 1000", compiler.lastReq.Limit)
			}
			if connection.lastLimit != 1001 {
				t.Fatalf("QueryWithLimit limit = %d, want 1001", connection.lastLimit)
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
	if connection.lastLimit != 4 {
		t.Fatalf("QueryWithLimit limit = %d, want plan limit + 1 (4)", connection.lastLimit)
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
