package main

import (
	"bytes"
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
	"github.com/rs/zerolog/log"
)

type fakeDatabaseConnection struct {
	info      database.Metadata
	lastLimit int
	queries   int
}

func (f *fakeDatabaseConnection) Backend() string             { return f.info.Backend }
func (f *fakeDatabaseConnection) Metadata() database.Metadata { return f.info }
func (f *fakeDatabaseConnection) Query(ctx context.Context, query string, args ...any) (database.Result, error) {
	return f.QueryWithLimit(ctx, 0, query, args...)
}
func (f *fakeDatabaseConnection) QueryWithLimit(_ context.Context, limit int, _ string, _ ...any) (database.Result, error) {
	f.lastLimit = limit
	f.queries++
	return database.Result{Columns: []string{"value"}, Rows: [][]any{{"ok"}}}, nil
}
func (f *fakeDatabaseConnection) Ping(context.Context) error  { return nil }
func (f *fakeDatabaseConnection) Close(context.Context) error { return nil }

type fakeLQLCompiler struct {
	planLimit int
}

func (f fakeLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	limit := f.planLimit
	if limit == 0 {
		limit = req.Limit
	}
	return ParameterizedPlan{SQL: "SELECT value", Args: []any{}, Limit: limit}, nil
}
func (fakeLQLCompiler) Close(context.Context) error { return nil }

// unsafePlanCompiler stands in for a buggy or compromised compiler that emits
// raw, non-parameterized SQL instead of a safe parameterized plan.
type unsafePlanCompiler struct {
	sql  string
	args []any
}

func (c unsafePlanCompiler) Compile(context.Context, LQLCompileRequest) (ParameterizedPlan, error) {
	return ParameterizedPlan{SQL: c.sql, Args: c.args}, nil
}
func (unsafePlanCompiler) Close(context.Context) error { return nil }

type recordingConnection struct {
	fakeDatabaseConnection
	queried  bool
	gotQuery string
}

func (r *recordingConnection) Query(_ context.Context, query string, _ ...any) (database.Result, error) {
	r.queried = true
	r.gotQuery = query
	return database.Result{Columns: []string{"value"}, Rows: [][]any{{"ok"}}}, nil
}

func TestDatabaseQueryRejectsUnsafePlanBeforeExecution(t *testing.T) {
	connection := &recordingConnection{}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		lqlCompiler:         unsafePlanCompiler{sql: "SELECT 1; DROP TABLE events"},
	}
	request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"analytics","query":"from events | take 1","limit":1}`))
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseQuery(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", recorder.Code, recorder.Body.String())
	}
	if connection.queried {
		t.Fatalf("unsafe plan reached the database connection: %q", connection.gotQuery)
	}
}

func TestDatabaseConnectionsMetadataIsSanitized(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{
		Name: "analytics", Backend: "postgres", Host: "db.internal", Port: 5432,
		Database: "loza", Table: "events", Enabled: true, Capabilities: []string{"query"},
	}}
	state := &collectorState{

		cfg:                 collectorConfig{authEnabled: false},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		databaseMetadata:    map[string]database.Metadata{"analytics": connection.Metadata()},
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/collectors/acme/database/connections", nil)
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	state.HandleDatabaseConnections(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("metadata status = %d", recorder.Code)
	}
	body := recorder.Body.String()
	if body == "" || containsSecretField(body) {
		t.Fatalf("metadata response leaked secret fields: %s", body)
	}
}

func TestDatabaseConnectionsIncludesLegacyQueryConnectionWithNamedConnections(t *testing.T) {
	named := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "postgres"}}
	legacy := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
	state := &collectorState{
		cfg:                 collectorConfig{authEnabled: false},
		databaseConnections: map[string]database.Connection{"analytics": named},
		databaseMetadata:    map[string]database.Metadata{"analytics": named.Metadata()},
		queryConnection:     legacy,
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/collectors/acme/database/connections", nil)
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	state.HandleDatabaseConnections(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("metadata status = %d", recorder.Code)
	}
	var payload struct {
		Connections []databaseConnectionResponse `json:"connections"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode connections: %v (body=%s)", err, recorder.Body.String())
	}
	names := make(map[string]int, len(payload.Connections))
	for _, entry := range payload.Connections {
		names[entry.Name]++
	}
	if names["analytics"] != 1 {
		t.Fatalf("named connection missing or duplicated: %s", recorder.Body.String())
	}
	if names["primary"] != 1 {
		t.Fatalf("legacy queryConnection hidden when named connection exists: %s", recorder.Body.String())
	}
}

func TestDatabaseConnectionsDoesNotDuplicateNamedStorageConnection(t *testing.T) {
	storage := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "postgres"}}
	state := &collectorState{
		cfg:                 collectorConfig{authEnabled: false, storageConnection: "analytics"},
		databaseConnections: map[string]database.Connection{"analytics": storage},
		databaseMetadata:    map[string]database.Metadata{"analytics": storage.Metadata()},
		queryConnection:     storage, // storage.connection points at the named connection
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/collectors/acme/database/connections", nil)
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	state.HandleDatabaseConnections(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("metadata status = %d", recorder.Code)
	}
	var payload struct {
		Connections []databaseConnectionResponse `json:"connections"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode connections: %v (body=%s)", err, recorder.Body.String())
	}
	if len(payload.Connections) != 1 || payload.Connections[0].Name != "analytics" {
		t.Fatalf("storage connection duplicated or renamed: %s", recorder.Body.String())
	}
}

func TestDatabaseQueryUsesNamedConnection(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "postgres"}}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		lqlCompiler:         fakeLQLCompiler{},
	}
	request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"analytics","query":"from events | take 1","limit":1}`))
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseQuery(recorder, request)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"backend":"postgres"`) {
		t.Fatalf("named query failed: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestDatabaseQueryThreadsPlanLimitToCollector(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "postgres"}}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		// The compiler enforces a tighter bound than the request asked for;
		// the collector must receive the plan's limit, not zero.
		lqlCompiler: fakeLQLCompiler{planLimit: 3},
	}
	request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"analytics","query":"from events","limit":50}`))
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseQuery(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("query status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if connection.queries != 1 {
		t.Fatalf("expected one collector query, got %d", connection.queries)
	}
	if connection.lastLimit != 4 {
		t.Fatalf("collector limit = %d, want plan limit + 1 (4)", connection.lastLimit)
	}
}

func TestHandleDatabaseQueryPaginationAndCursorRejection(t *testing.T) {
	conn := &pagedFakeDatabaseConnection{
		info:    database.Metadata{Name: "analytics", Backend: "duckdb"},
		columns: []string{"event_id"},
		allRows: [][]any{{"evt_1"}, {"evt_2"}, {"evt_3"}},
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": conn},
		lqlCompiler:         offsetEchoCompiler{},
	}

	doReq := func(body, collector, env string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(body))
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), collector, env))
		rec := httptest.NewRecorder()
		state.HandleDatabaseQuery(rec, req)
		return rec
	}

	rec := doReq(`{"connection":"analytics","query":"from events","limit":2}`, "acme", "prod")
	if rec.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var p1 struct {
		Rows       []map[string]any `json:"rows"`
		RowCount   int              `json:"row_count"`
		Truncated  bool             `json:"truncated"`
		HasMore    bool             `json:"has_more"`
		NextCursor string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if !p1.Truncated || !p1.HasMore || p1.NextCursor == "" || p1.RowCount != 2 {
		t.Fatalf("unexpected page 1: %+v", p1)
	}

	// Mismatched scope must return 400.
	bad := doReq(`{"connection":"analytics","query":"from events","cursor":"`+p1.NextCursor+`"}`, "other", "prod")
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("mismatched scope status = %d, want 400; body = %s", bad.Code, bad.Body.String())
	}

	// Final page: 1 row, truncated=false, has_more=false.
	rec2 := doReq(`{"connection":"analytics","query":"from events","cursor":"`+p1.NextCursor+`"}`, "acme", "prod")
	if rec2.Code != http.StatusOK {
		t.Fatalf("page 2 status = %d, body = %s", rec2.Code, rec2.Body.String())
	}
	var p2 struct {
		Rows       []map[string]any `json:"rows"`
		RowCount   int              `json:"row_count"`
		Truncated  bool             `json:"truncated"`
		HasMore    bool             `json:"has_more"`
		NextCursor string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &p2); err != nil {
		t.Fatalf("decode page 2: %v", err)
	}
	if p2.Truncated || p2.HasMore || p2.NextCursor != "" || p2.RowCount != 1 {
		t.Fatalf("unexpected page 2: %+v", p2)
	}
	if p2.Rows[0]["event_id"] != "evt_3" {
		t.Fatalf("unexpected page 2 row: %+v", p2.Rows)
	}
}

// budgetConsumingConnection models a healthy connection whose Ping consumes the
// whole timeout budget before succeeding. The follow-up SELECT 1 probe must be
// given a fresh budget, otherwise it inherits an expired deadline.
type budgetConsumingConnection struct {
	info          database.Metadata
	queryObserved bool
	queryCtxErr   error
}

func (f *budgetConsumingConnection) Backend() string             { return f.info.Backend }
func (f *budgetConsumingConnection) Metadata() database.Metadata { return f.info }
func (f *budgetConsumingConnection) Ping(ctx context.Context) error {
	// Block until this operation's budget is exhausted, then report success —
	// a slow but ultimately healthy database.
	<-ctx.Done()
	return nil
}
func (f *budgetConsumingConnection) Query(ctx context.Context, query string, args ...any) (database.Result, error) {
	f.queryObserved = true
	f.queryCtxErr = ctx.Err()
	if err := ctx.Err(); err != nil {
		return database.Result{}, err
	}
	return database.Result{Columns: []string{"value"}, Rows: [][]any{{"ok"}}}, nil
}
func (f *budgetConsumingConnection) QueryWithLimit(ctx context.Context, limit int, query string, args ...any) (database.Result, error) {
	return f.Query(ctx, query, args...)
}
func (f *budgetConsumingConnection) Close(context.Context) error { return nil }

func TestDatabaseConnectionTestGivesProbeFreshTimeoutBudget(t *testing.T) {
	const timeout = 40 * time.Millisecond
	connection := &budgetConsumingConnection{
		info: database.Metadata{Name: "analytics", Backend: "postgres"},
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: timeout}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
	}
	request := httptest.NewRequest(http.MethodGet, "/collectors/acme/database/connections/analytics/test", nil)
	request.SetPathValue("name", "analytics")
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseConnectionTest(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s (query ctx err = %v)", recorder.Code, recorder.Body.String(), connection.queryCtxErr)
	}
	if !connection.queryObserved {
		t.Fatal("SELECT 1 probe was not executed")
	}
	if connection.queryCtxErr != nil {
		t.Fatalf("SELECT 1 probe received an exhausted context: %v", connection.queryCtxErr)
	}
	if !strings.Contains(recorder.Body.String(), `"healthy":true`) {
		t.Fatalf("expected healthy response, got: %s", recorder.Body.String())
	}
}

func TestDatabaseQueryCompileErrorMapping(t *testing.T) {
	t.Run("diagnostics return 400", func(t *testing.T) {
		connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "postgres"}}
		compiler := &recordingLQLCompiler{
			err: NewLQLCompileError(LQLDiagnostic{
				Code:     "E_UNKNOWN_FIELD",
				Severity: "error",
				Message:  "unknown field foo",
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

		request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"analytics","query":"from events | where foo == 1","limit":10}`))
		request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
		recorder := httptest.NewRecorder()

		state.HandleDatabaseQuery(recorder, request)

		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body=%s", recorder.Code, recorder.Body.String())
		}
		var payload struct {
			Error       string          `json:"error"`
			Diagnostics []LQLDiagnostic `json:"diagnostics"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode response JSON: %v (body=%s)", err, recorder.Body.String())
		}
		if payload.Error != "lql_compile_failed" {
			t.Fatalf("error = %q, want lql_compile_failed", payload.Error)
		}
		if len(payload.Diagnostics) != 1 || payload.Diagnostics[0].Code != "E_UNKNOWN_FIELD" || payload.Diagnostics[0].Message != "unknown field foo" {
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
			compiler: &recordingLQLCompiler{err: NewLQLCompilerUnavailable(errors.New("compiler daemon crashed at /internal/lql-bin"))},
			secret:   "/internal/lql-bin",
			wantLog:  true,
		},
		{
			name:     "non-LQLCompileError returns 503",
			compiler: &recordingLQLCompiler{err: errors.New("unexpected broken pipe: secret-dbq-detail")},
			secret:   "secret-dbq-detail",
			wantLog:  true,
		},
	}

	for _, tc := range outageCases {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			prevLogger := log.Logger
			log.Logger = log.Output(&logBuf)
			t.Cleanup(func() { log.Logger = prevLogger })

			connection := &fakeDatabaseConnection{info: database.Metadata{Name: "analytics", Backend: "postgres"}}
			state := &collectorState{
				cfg: collectorConfig{
					authEnabled:         false,
					databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
				},
				databaseConnections: map[string]database.Connection{"analytics": connection},
				lqlCompiler:         tc.compiler,
			}

			request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"analytics","query":"from events","limit":10}`))
			request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
			recorder := httptest.NewRecorder()

			state.HandleDatabaseQuery(recorder, request)

			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503; body=%s", recorder.Code, recorder.Body.String())
			}
			var payload struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (body=%s)", err, recorder.Body.String())
			}
			if payload.Error != "lql_compiler_unavailable" {
				t.Fatalf("error = %q, want lql_compiler_unavailable", payload.Error)
			}
			if tc.secret != "" && strings.Contains(recorder.Body.String(), tc.secret) {
				t.Fatalf("response body leaked internal error text: %s", recorder.Body.String())
			}
			if tc.wantLog {
				logged := logBuf.String()
				if !strings.Contains(logged, `"request_id":"dbq_`) || !strings.Contains(logged, "lql compiler unavailable") {
					t.Fatalf("expected outage log with request_id, got: %s", logged)
				}
			}
		})
	}
}

type failingPingConnection struct {
	fakeDatabaseConnection
	pingErr error
}

func (f *failingPingConnection) Ping(context.Context) error { return f.pingErr }

func TestDatabasePrimaryConnectionResolvesForTestAndQuery(t *testing.T) {
	legacy := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
	state := &collectorState{
		cfg:         collectorConfig{authEnabled: false},
		lqlCompiler: fakeLQLCompiler{},
		// queryConnection is synthesized as "primary" by HandleDatabaseConnections.
		queryConnection: legacy,
	}

	// 1. POST /database/connections/primary/test must resolve s.queryConnection
	testReq := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/connections/primary/test", nil)
	testReq.SetPathValue("name", "primary")
	testReq = testReq.WithContext(publichttp.WithAuthorizedCollector(testReq.Context(), "acme", "prod"))
	testRec := httptest.NewRecorder()
	state.HandleDatabaseConnectionTest(testRec, testReq)
	if testRec.Code != http.StatusOK {
		t.Fatalf("primary test status = %d, want 200; body=%s", testRec.Code, testRec.Body.String())
	}
	var testPayload map[string]any
	if err := json.Unmarshal(testRec.Body.Bytes(), &testPayload); err != nil {
		t.Fatalf("decode primary test response: %v", err)
	}
	if testPayload["connection"] != "primary" || testPayload["backend"] != "duckdb" || testPayload["healthy"] != true {
		t.Fatalf("unexpected primary test payload: %#v", testPayload)
	}

	// 2. POST /database/query with connection: "primary" must resolve s.queryConnection
	queryReq := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"primary","query":"from events | take 1","limit":1}`))
	queryReq = queryReq.WithContext(publichttp.WithAuthorizedCollector(queryReq.Context(), "acme", "prod"))
	queryRec := httptest.NewRecorder()
	state.HandleDatabaseQuery(queryRec, queryReq)
	if queryRec.Code != http.StatusOK {
		t.Fatalf("primary query status = %d, want 200; body=%s", queryRec.Code, queryRec.Body.String())
	}
	if !strings.Contains(queryRec.Body.String(), `"backend":"duckdb"`) {
		t.Fatalf("primary query did not target duckdb queryConnection: %s", queryRec.Body.String())
	}
}

func TestDatabaseConnectionTestReturnsStructuredUnhealthyResponse(t *testing.T) {
	unhealthy := &failingPingConnection{
		fakeDatabaseConnection: fakeDatabaseConnection{
			info: database.Metadata{Name: "analytics", Backend: "postgres"},
		},
		pingErr: context.DeadlineExceeded,
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": unhealthy},
	}

	req := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/connections/analytics/test", nil)
	req.SetPathValue("name", "analytics")
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "acme", "prod"))
	rec := httptest.NewRecorder()
	state.HandleDatabaseConnectionTest(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("unhealthy probe status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload["connection"] != "analytics" {
		t.Fatalf("connection = %v, want analytics", payload["connection"])
	}
	if payload["backend"] != "postgres" {
		t.Fatalf("backend = %v, want postgres", payload["backend"])
	}
	if payload["healthy"] != false {
		t.Fatalf("healthy = %v, want false", payload["healthy"])
	}
	if _, ok := payload["duration_ms"].(float64); !ok {
		t.Fatalf("duration_ms missing or non-numeric: %#v", payload["duration_ms"])
	}
	if payload["error"] != "connection_test_failed" {
		t.Fatalf("error = %v, want connection_test_failed", payload["error"])
	}
	if strings.Contains(rec.Body.String(), "deadline") {
		t.Fatalf("unhealthy response leaked internal error string: %s", rec.Body.String())
	}
}

func containsSecretField(body string) bool {
	return stringContains(body, "password") || stringContains(body, "username") || stringContains(body, "dsn")
}

func stringContains(body, needle string) bool {
	for i := 0; i+len(needle) <= len(body); i++ {
		if body[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

type capturingLQLCompiler struct {
	lastReq LQLCompileRequest
}

func (c *capturingLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	c.lastReq = req
	return ParameterizedPlan{SQL: "SELECT value", Args: []any{}, Limit: req.Limit}, nil
}

func (*capturingLQLCompiler) Close(context.Context) error { return nil }

func TestHandlersPassConnectionAwareSchemaToLQLCompiler(t *testing.T) {
	connection := &fakeDatabaseConnection{info: database.Metadata{
		Name: "ch_custom", Backend: "clickhouse", Table: "custom_loza_events",
	}}
	compiler := &capturingLQLCompiler{}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled: false,
			databaseConnections: []databaseConnectionConfig{{
				name:         "ch_custom",
				backend:      "clickhouse",
				table:        "custom_loza_events",
				rawColumn:    "payload",
				schema:       map[string]string{"svc": "service"},
				queryTimeout: time.Second,
			}},
		},
		databaseConnections: map[string]database.Connection{"ch_custom": connection},
		lqlCompiler:         compiler,
	}

	t.Run("HandleDatabaseQuery", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"ch_custom","query":"from events | take 5","limit":5}`))
		request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
		recorder := httptest.NewRecorder()
		state.HandleDatabaseQuery(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
		}
		if compiler.lastReq.Schema == nil {
			t.Fatal("HandleDatabaseQuery passed nil Schema")
		}
		events := compiler.lastReq.Schema["sources"].(map[string]any)["events"].(map[string]any)
		if events["physical"] != "custom_loza_events" {
			t.Fatalf("physical table = %v, want custom_loza_events", events["physical"])
		}
	})

	t.Run("HandleLQLQuery", func(t *testing.T) {
		compiler.lastReq = LQLCompileRequest{}
		request := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"ch_custom","query":"from events | take 5","limit":5}`))
		request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
		recorder := httptest.NewRecorder()
		state.HandleLQLQuery(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
		}
		if compiler.lastReq.Schema == nil {
			t.Fatal("HandleLQLQuery passed nil Schema")
		}
		events := compiler.lastReq.Schema["sources"].(map[string]any)["events"].(map[string]any)
		if events["physical"] != "custom_loza_events" {
			t.Fatalf("physical table = %v, want custom_loza_events", events["physical"])
		}
	})
}
