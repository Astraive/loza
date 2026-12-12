package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	publichttp "github.com/astraive/loza/collector/server/http"
)

func TestHandleLQLCheckAuthAndScope(t *testing.T) {
	conn := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         true,
			databaseConnections: []databaseConnectionConfig{{name: "primary", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"primary": conn},
		lqlCompiler:         fakeLQLCompiler{},
	}

	// Unauthenticated request returns 401.
	req := httptest.NewRequest(http.MethodPost, "/lql/check", strings.NewReader(`{"query":"from events"}`))
	rec := httptest.NewRecorder()
	state.HandleLQLCheck(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthorized request, got %d", rec.Code)
	}

	// Missing collector scope returns 403 even when auth is disabled.
	state.cfg.authEnabled = false
	req = httptest.NewRequest(http.MethodPost, "/lql/check", strings.NewReader(`{"query":"from events"}`))
	rec = httptest.NewRecorder()
	state.HandleLQLCheck(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when collector scope is missing, got %d", rec.Code)
	}
	if conn.queries != 0 {
		t.Fatalf("expected 0 SQL queries executed, got %d", conn.queries)
	}
}

func TestHandleLQLCheckValidInvalidAndBusy(t *testing.T) {
	conn := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
	var captured LQLCheckRequest
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "primary", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"primary": conn},
		lqlCompiler:         fakeLQLCompiler{lastCheck: &captured},
	}

	withScope := func(r *http.Request) *http.Request {
		return r.WithContext(publichttp.WithAuthorizedCollector(r.Context(), "edge-1", "prod"))
	}

	// 1. Valid query -> HTTP 200 {"ok": true, "diagnostics": []}, zero SQL executed.
	req := withScope(httptest.NewRequest(http.MethodPost, "/lql/check", strings.NewReader(`{"query":"from events | take 5","connection":"primary"}`)))
	rec := httptest.NewRecorder()
	state.HandleLQLCheck(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid query, got %d: %s", rec.Code, rec.Body.String())
	}
	var okBody LQLCheckResult
	if err := json.Unmarshal(rec.Body.Bytes(), &okBody); err != nil {
		t.Fatalf("unmarshal valid response: %v", err)
	}
	if !okBody.OK || okBody.Diagnostics == nil || len(okBody.Diagnostics) != 0 {
		t.Fatalf("expected ok=true and empty diagnostics array, got %+v (%s)", okBody, rec.Body.String())
	}
	if captured.Scope.Collector != "edge-1" || captured.Scope.Environment != "prod" {
		t.Fatalf("expected server-owned scope passed to Check, got %+v", captured.Scope)
	}
	if conn.queries != 0 {
		t.Fatalf("POST /lql/check must execute zero SQL statements, executed %d", conn.queries)
	}

	// 2. Invalid / policy-violating query -> HTTP 200 {"ok": false, "diagnostics": [...]}.
	state.lqlCompiler = fakeLQLCompiler{
		checkResult: LQLCheckResult{
			OK: false,
			Diagnostics: []LQLDiagnostic{{
				Code:        "LQL003",
				Severity:    "error",
				Message:     "unexpected token '==' at position 28, expected expression",
				PrimarySpan: json.RawMessage(`{"start":28,"end":30}`),
				Labels:      []json.RawMessage{},
			}},
		},
	}
	req = withScope(httptest.NewRequest(http.MethodPost, "/lql/check", strings.NewReader(`{"query":"from events | where service == \"api\"","connection":"primary"}`)))
	rec = httptest.NewRecorder()
	state.HandleLQLCheck(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for diagnostic failure, got %d: %s", rec.Code, rec.Body.String())
	}
	var errBody LQLCheckResult
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil {
		t.Fatalf("unmarshal diagnostic response: %v", err)
	}
	if errBody.OK || len(errBody.Diagnostics) != 1 || errBody.Diagnostics[0].Code != "LQL003" {
		t.Fatalf("expected ok=false with LQL003 diagnostic, got %+v", errBody)
	}
	if conn.queries != 0 {
		t.Fatalf("POST /lql/check must execute zero SQL statements, executed %d", conn.queries)
	}

	// 3. Compiler busy -> HTTP 503 {"error": "lql_compiler_busy"}.
	state.lqlCompiler = fakeLQLCompiler{checkErr: ErrLQLCompilerBusy}
	req = withScope(httptest.NewRequest(http.MethodPost, "/lql/check", strings.NewReader(`{"query":"from events","connection":"primary"}`)))
	rec = httptest.NewRecorder()
	state.HandleLQLCheck(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 for busy compiler, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "lql_compiler_busy") {
		t.Fatalf("expected lql_compiler_busy body, got %s", rec.Body.String())
	}
}

func TestLQLStdioCompilerCheckWithRealBinary(t *testing.T) {
	binary := testLQLBinary(t)
	cfg := testLQLConfig(t, binary)
	cfg.lqlExpectedCompiler = ""
	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatalf("start real lql binary: %v", err)
	}
	defer compiler.Close(context.Background())

	okRes, err := compiler.Check(context.Background(), LQLCheckRequest{
		Source: `from events | where service = "api" | take 10`,
		Target: "duckdb",
		Limit:  100,
		Scope:  LQLScope{Collector: "edge-1", Environment: "prod"},
	})
	if err != nil {
		t.Fatalf("valid real check failed: %v", err)
	}
	if !okRes.OK || len(okRes.Diagnostics) != 0 {
		t.Fatalf("expected valid real check ok=true, got %+v", okRes)
	}

	badRes, err := compiler.Check(context.Background(), LQLCheckRequest{
		Source: `from events | where service == "api"`,
		Target: "duckdb",
		Limit:  100,
		Scope:  LQLScope{Collector: "edge-1", Environment: "prod"},
	})
	if err != nil {
		t.Fatalf("invalid real check returned transport err: %v", err)
	}
	if badRes.OK || len(badRes.Diagnostics) == 0 || badRes.Diagnostics[0].Code != "LQL003" {
		t.Fatalf("expected LQL003 from real lql binary, got %+v", badRes)
	}

	policyRes, err := compiler.Check(context.Background(), LQLCheckRequest{
		Source: `from traces | take 10`,
		Target: "duckdb",
		Limit:  100,
		Scope:  LQLScope{Collector: "edge-1", Environment: "prod"},
	})
	if err != nil {
		t.Fatalf("policy real check returned transport err: %v", err)
	}
	if policyRes.OK || len(policyRes.Diagnostics) == 0 {
		t.Fatalf("expected policy violation from real lql binary for disallowed source 'traces', got %+v", policyRes)
	}
}
