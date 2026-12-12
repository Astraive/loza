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
	if connection.lastLimit != 3 {
		t.Fatalf("collector limit = %d, want plan limit 3", connection.lastLimit)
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

type failingPingConnection struct {
	fakeDatabaseConnection
	pingErr error
}

func (f *failingPingConnection) Ping(context.Context) error { return f.pingErr }

func TestDatabaseConnectionTestResolvesSynthesizedPrimary(t *testing.T) {
	legacy := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
	state := &collectorState{
		cfg:             collectorConfig{authEnabled: false},
		queryConnection: legacy,
	}
	request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/connections/primary/test", nil)
	request.SetPathValue("name", "primary")
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseConnectionTest(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Connection string `json:"connection"`
		Backend    string `json:"backend"`
		Healthy    bool   `json:"healthy"`
		DurationMs int64  `json:"duration_ms"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, recorder.Body.String())
	}
	if payload.Connection != "primary" || payload.Backend != "duckdb" || !payload.Healthy {
		t.Fatalf("unexpected payload: %+v", payload)
	}
}

func TestDatabaseQueryResolvesSynthesizedPrimary(t *testing.T) {
	legacy := &fakeDatabaseConnection{info: database.Metadata{Name: "primary", Backend: "duckdb"}}
	state := &collectorState{
		cfg:             collectorConfig{authEnabled: false},
		queryConnection: legacy,
		lqlCompiler:     fakeLQLCompiler{},
	}
	request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/query", strings.NewReader(`{"connection":"primary","query":"from events | take 1","limit":1}`))
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseQuery(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	if legacy.queries != 1 {
		t.Fatalf("expected legacy queryConnection to be queried once, got %d", legacy.queries)
	}
	if !strings.Contains(recorder.Body.String(), `"connection":"primary"`) || !strings.Contains(recorder.Body.String(), `"backend":"duckdb"`) {
		t.Fatalf("unexpected body: %s", recorder.Body.String())
	}
}

func TestDatabaseConnectionTestReturnsStructuredUnhealthyResponse(t *testing.T) {
	connection := &failingPingConnection{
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
		databaseConnections: map[string]database.Connection{"analytics": connection},
	}
	request := httptest.NewRequest(http.MethodPost, "/collectors/acme/database/connections/analytics/test", nil)
	request.SetPathValue("name", "analytics")
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()
	state.HandleDatabaseConnectionTest(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, recorder.Body.String())
	}
	if payload["connection"] != "analytics" {
		t.Fatalf("connection = %v, want analytics", payload["connection"])
	}
	if payload["backend"] != "postgres" {
		t.Fatalf("backend = %v, want postgres", payload["backend"])
	}
	if healthy, ok := payload["healthy"].(bool); !ok || healthy {
		t.Fatalf("healthy = %v, want false", payload["healthy"])
	}
	if _, ok := payload["duration_ms"].(float64); !ok {
		t.Fatalf("duration_ms missing or non-numeric: %v", payload["duration_ms"])
	}
	if payload["error"] != "connection_test_failed" {
		t.Fatalf("error = %v, want connection_test_failed", payload["error"])
	}
	if containsSecretField(recorder.Body.String()) {
		t.Fatalf("unhealthy response leaked secret fields: %s", recorder.Body.String())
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
