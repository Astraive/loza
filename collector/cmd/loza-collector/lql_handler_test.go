package main

import (
	"bytes"
	"context"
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
	"github.com/rs/zerolog/log"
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
			if connection.lastLimit != tc.wantLimit {
				t.Fatalf("database query limit = %d, want %d", connection.lastLimit, tc.wantLimit)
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
				Connection string           `json:"connection"`
				Backend    string           `json:"backend"`
				Columns    []string         `json:"columns"`
				Rows       []map[string]any `json:"rows"`
				RowCount   int              `json:"row_count"`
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
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != tc.wantLimit {
				t.Fatalf("compiler limit = %d, want %d", compiler.lastReq.Limit, tc.wantLimit)
			}
			if connection.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != tc.wantLimit {
				t.Fatalf("connection limit = %d, want %d", connection.lastLimit, tc.wantLimit)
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
			if connection.lastLimit != limit {
				t.Fatalf("QueryWithLimit limit = %d, want %d", connection.lastLimit, limit)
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
			if connection.lastLimit != 1000 {
				t.Fatalf("QueryWithLimit limit = %d, want 1000", connection.lastLimit)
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
