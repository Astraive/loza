package main

import (
	"context"
	"encoding/json"
	"errors"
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

func newTestLQLHandlerState(compiler LQLCompiler) (*collectorState, *fakeDatabaseConnection) {
	connection := &fakeDatabaseConnection{info: database.Metadata{
		Name:    "analytics",
		Backend: "duckdb",
	}}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		lqlCompiler:         compiler,
	}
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
