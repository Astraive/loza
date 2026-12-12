package main

import (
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

func newTestLQLHandlerState(compiler LQLCompiler, conn *fakeDatabaseConnection) *collectorState {
	if conn == nil {
		conn = &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
	}
	return &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: conn.info.Name, queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{conn.info.Name: conn},
		lqlCompiler:         compiler,
	}
}

func newAuthorizedLQLRequest(body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(body))
	return req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
}

func TestHandleLQLQueryValidLimitsExecuteAndPreserveLimit(t *testing.T) {
	for _, limit := range []int{1, 10, 1000} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) {
			conn := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
			compiler := &recordingLQLCompiler{}
			state := newTestLQLHandlerState(compiler, conn)

			body := fmt.Sprintf(`{"connection":"analytics","query":"from events | take %d","limit":%d}`, limit, limit)
			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != limit {
				t.Fatalf("compiler limit = %d, want %d", compiler.lastReq.Limit, limit)
			}
			if conn.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", conn.queries)
			}
			if conn.lastLimit != limit {
				t.Fatalf("connection lastLimit = %d, want %d", conn.lastLimit, limit)
			}

			var payload struct {
				Connection string           `json:"connection"`
				Backend    string           `json:"backend"`
				Columns    []string         `json:"columns"`
				Rows       []map[string]any `json:"rows"`
				RowCount   int              `json:"row_count"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v; body=%q", err, recorder.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected connection metadata: %+v", payload)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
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
			conn := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "duckdb"}}
			compiler := &recordingLQLCompiler{}
			state := newTestLQLHandlerState(compiler, conn)

			recorder := httptest.NewRecorder()
			state.HandleLQLQuery(recorder, newAuthorizedLQLRequest(tc.body))

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if compiler.calls != 1 {
				t.Fatalf("compiler calls = %d, want 1", compiler.calls)
			}
			if compiler.lastReq.Limit != 1000 {
				t.Fatalf("compiler limit = %d, want 1000", compiler.lastReq.Limit)
			}
			if conn.queries != 1 || conn.lastLimit != 1000 {
				t.Fatalf("connection queries=%d lastLimit=%d, want 1 and 1000", conn.queries, conn.lastLimit)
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
	state := newTestLQLHandlerState(compiler, nil)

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
			state := newTestLQLHandlerState(tc.compiler, nil)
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
