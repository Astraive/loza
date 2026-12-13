package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/astraive/loza/collector/internal/auth"
	_ "github.com/marcboeker/go-duckdb"
	"golang.org/x/time/rate"
)

func newLegacyGrantTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		user_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	rows := [][6]string{
		{"shared-event", "tenant-1", "user-1", "collector-a", "prod", `{"user_id":"user-1"}`},
		{"shared-event", "tenant-1", "user-1", "collector-b", "prod", `{"user_id":"user-1"}`},
		{"shared-event", "tenant-1", "user-1", "collector-a", "staging", `{"user_id":"user-1"}`},
		{"a-1", "tenant-a", "user-a", "collector-a", "prod", `{"user_id":"user-a"}`},
		{"b-1", "tenant-b", "user-b", "collector-b", "prod", `{"user_id":"user-b"}`},
	}
	for _, r := range rows {
		if _, err := db.Exec(
			`INSERT INTO events (event_id, tenant_id, user_id, collector, environment, raw) VALUES (?, ?, ?, ?, ?, ?)`,
			r[0], r[1], r[2], r[3], r[4], r[5],
		); err != nil {
			t.Fatalf("insert event %s: %v", r[0], err)
		}
	}
	return db
}

func newLegacyGrantTestState(t *testing.T, db *sql.DB) *collectorState {
	t.Helper()
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-server-secret-for-legacy-grants-32bytes"
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a", "collector-b"}
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	cfg.authTokens = []collectorAuthToken{
		{
			name:        "token-b-read",
			token:       "tok-b-read",
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectReadonly},
			collector:   "collector-b",
			permissions: []auth.Permission{auth.PermEventsRead},
			allowedEnvs: []string{"prod"},
		},
		{
			name:        "token-b-admin",
			token:       "tok-b-admin",
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectAdmin},
			collector:   "collector-b",
			permissions: []auth.Permission{auth.PermEventsRead, auth.PermEventsWrite, auth.PermEventsDelete},
			allowedEnvs: []string{"prod"},
		},
		{
			name:        "token-a-read",
			token:       "tok-a-read",
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectReadonly},
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsRead},
			allowedEnvs: []string{"prod"},
		},
		{
			name:        "token-a-delete",
			token:       "tok-a-delete",
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectAdmin},
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsDelete},
			allowedEnvs: []string{"prod"},
		},
		{
			name:  "token-legacy-readonly",
			token: "tok-legacy-readonly",
			mode:  auth.ModePrivate,
			roles: []auth.Role{auth.RoleProjectReadonly},
		},
	}

	state := &collectorState{
		cfg:         cfg,
		queryDB:     db,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	return state
}

func TestLegacyRoutesEnforceCollectorGrants(t *testing.T) {
	db := newLegacyGrantTestDB(t)
	state := newLegacyGrantTestState(t, db)
	mux := buildMux(state)

	doReq := func(method, path, token, env, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// Cross-collector token must receive 403 on both canonical and legacy routes.
	if rec := doReq(http.MethodPost, "/collectors/collector-a/query", "tok-b-read", "prod", `{"limit":10}`); rec.Code != http.StatusForbidden {
		t.Fatalf("canonical cross-collector query status = %d, want 403: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/query", "tok-b-read", "prod", `{"limit":10}`); rec.Code != http.StatusForbidden {
		t.Fatalf("legacy cross-collector query status = %d, want 403: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/events", "tok-b-admin", "prod", `{"event":"test.event"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("legacy cross-collector ingest status = %d, want 403: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodDelete, "/events/shared-event", "tok-b-admin", "prod", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("legacy cross-collector delete status = %d, want 403: %s", rec.Code, rec.Body.String())
	}

	// Token scoped to collector-a succeeds on both canonical and legacy query routes for prod.
	for _, path := range []string{"/collectors/collector-a/query", "/query"} {
		rec := doReq(http.MethodPost, path, "tok-a-read", "prod", `{"limit":10}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s with collector-a token status = %d, want 200: %s", path, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, "a-1") || strings.Contains(body, "b-1") {
			t.Fatalf("%s returned unexpected rows: %s", path, body)
		}
	}

	// Token scoped to collector-a/prod must be rejected for wrong or missing environment (401 by authMW AllowedEnvs).
	if rec := doReq(http.MethodPost, "/query", "tok-a-read", "staging", `{"limit":10}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("legacy wrong-env query status = %d, want 401: %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/query", "tok-a-read", "", `{"limit":10}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("legacy missing-env query status = %d, want 401: %s", rec.Code, rec.Body.String())
	}
	// Token scoped to collector-a with only events:delete grant (even with project_admin role)
	// must be rejected with 403 on legacy /query because its collector grant lacks events:read.
	if rec := doReq(http.MethodPost, "/query", "tok-a-delete", "prod", `{"limit":10}`); rec.Code != http.StatusForbidden {
		t.Fatalf("legacy query with delete-only collector-a grant status = %d, want 403: %s", rec.Code, rec.Body.String())
	}

	// Unscoped legacy role-only token continues to work on legacy routes,
	// while canonical routes still reject it unconditionally.
	if rec := doReq(http.MethodPost, "/query", "tok-legacy-readonly", "prod", `{"limit":10}`); rec.Code != http.StatusOK {
		t.Fatalf("legacy query with unscoped role token status = %d, want 200: %s", rec.Code, rec.Body.String())
	} else if !strings.Contains(rec.Body.String(), "a-1") || strings.Contains(rec.Body.String(), "b-1") {
		t.Fatalf("legacy query with unscoped role token returned unexpected rows: %s", rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/collectors/collector-a/query", "tok-legacy-readonly", "prod", `{"limit":10}`); rec.Code != http.StatusForbidden {
		t.Fatalf("canonical query with unscoped role token status = %d, want 403: %s", rec.Code, rec.Body.String())
	}
}

func TestHandleQueryEnforcesCollectorGrantsOverRolePermissions(t *testing.T) {
	db := newLegacyGrantTestDB(t)
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.duckDBTable = "events"
	state := &collectorState{cfg: cfg, queryDB: db}

	ac := &auth.AuthContext{
		Roles:       []auth.Role{auth.RoleProjectReadonly},
		Permissions: map[auth.Permission]bool{auth.PermEventsRead: true},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-b",
			Environments: []string{"prod"},
			Permissions:  map[auth.Permission]bool{auth.PermEventsRead: true},
		}},
	}

	// Cross-collector scope must not short-circuit on HasPermission(PermEventsRead).
	crossReq := legacyScopedRequest("collector-a", "prod", `{"limit":5}`)
	crossReq = crossReq.WithContext(auth.WithAuthContext(crossReq.Context(), ac))
	crossRec := httptest.NewRecorder()
	state.handleQuery(crossRec, crossReq)
	if crossRec.Code != http.StatusForbidden {
		t.Fatalf("cross-collector direct handleQuery status = %d, want 403: %s", crossRec.Code, crossRec.Body.String())
	}
	if got := queryErrorBody(t, crossRec)["error"]; got != "query_permission_required" {
		t.Fatalf("error = %#v, want query_permission_required", got)
	}

	// Missing scope must also fail closed when CollectorGrants are present.
	unscopedReq := httptest.NewRequest(http.MethodPost, "/query", strings.NewReader(`{"limit":5}`))
	unscopedReq = unscopedReq.WithContext(auth.WithAuthContext(unscopedReq.Context(), ac))
	unscopedRec := httptest.NewRecorder()
	state.handleQuery(unscopedRec, unscopedReq)
	if unscopedRec.Code != http.StatusForbidden {
		t.Fatalf("unscoped direct handleQuery status = %d, want 403: %s", unscopedRec.Code, unscopedRec.Body.String())
	}

	// Matching collector and environment succeeds.
	okReq := legacyScopedRequest("collector-b", "prod", `{"limit":5}`)
	okReq = okReq.WithContext(auth.WithAuthContext(okReq.Context(), ac))
	okRec := httptest.NewRecorder()
	state.handleQuery(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("matching collector direct handleQuery status = %d, want 200: %s", okRec.Code, okRec.Body.String())
	}
	if !strings.Contains(okRec.Body.String(), "b-1") || strings.Contains(okRec.Body.String(), "a-1") {
		t.Fatalf("matching collector direct handleQuery returned unexpected rows: %s", okRec.Body.String())
	}
}

func TestLegacyDeletionFiltersByAuthorizedCollectorAndEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "by_event_id", path: "/events/shared-event"},
		{name: "by_tenant", path: "/events/by-tenant/tenant-1"},
		{name: "by_user", path: "/events/by-user/user-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newLegacyGrantTestDB(t)
			state := newLegacyGrantTestState(t, db)
			mux := buildMux(state)

			req := httptest.NewRequest(http.MethodDelete, tc.path, nil)
			req.Header.Set("Authorization", "Bearer tok-a-delete")
			req.Header.Set("X-Loza-Env", "prod")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("legacy delete %s status = %d, want 200: %s", tc.path, rec.Code, rec.Body.String())
			}
			var resp DeletionResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode deletion response: %v", err)
			}
			if resp.Deleted != 1 {
				t.Fatalf("deleted = %d, want 1", resp.Deleted)
			}

			var remainingAProd, remainingBProd, remainingAStaging int
			if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = 'shared-event' AND collector = 'collector-a' AND environment = 'prod'`).Scan(&remainingAProd); err != nil {
				t.Fatalf("count collector-a/prod: %v", err)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = 'shared-event' AND collector = 'collector-b' AND environment = 'prod'`).Scan(&remainingBProd); err != nil {
				t.Fatalf("count collector-b/prod: %v", err)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = 'shared-event' AND collector = 'collector-a' AND environment = 'staging'`).Scan(&remainingAStaging); err != nil {
				t.Fatalf("count collector-a/staging: %v", err)
			}
			if remainingAProd != 0 || remainingBProd != 1 || remainingAStaging != 1 {
				t.Fatalf("remaining shared-event rows a/prod=%d b/prod=%d a/staging=%d, want 0, 1, 1",
					remainingAProd, remainingBProd, remainingAStaging)
			}
		})
	}
}

func TestLegacyGlobalEndpointsRejectCollectorScopedPrincipals(t *testing.T) {
	db := newLegacyGrantTestDB(t)
	state := newLegacyGrantTestState(t, db)
	tmpDir := t.TempDir()
	dlqPath := filepath.Join(tmpDir, "dlq.ndjson")
	dlqRecord := `{"id":"dlq-b-1","collector":"collector-b","error":"sink_failed","event":{"event_id":"b-secret","collector":"collector-b","user_id":"secret-user"}}` + "\n"
	if err := os.WriteFile(dlqPath, []byte(dlqRecord), 0o600); err != nil {
		t.Fatalf("write dlq file: %v", err)
	}
	state.cfg.dlqPath = dlqPath
	state.cfg.schemaRegistryFile = filepath.Join(tmpDir, "registry.json")
	state.cfg.authTokens = append(state.cfg.authTokens,
		collectorAuthToken{
			name:      "token-a-all-perms",
			token:     "tok-a-all-perms",
			mode:      auth.ModePrivate,
			roles:     []auth.Role{auth.RoleProjectAdmin, auth.RoleIngestServer},
			collector: "collector-a",
			permissions: []auth.Permission{
				auth.PermEventsRead,
				auth.PermEventsWrite,
				auth.PermEventsDelete,
				auth.PermProjectAdmin,
				auth.PermLogsWrite,
			},
			allowedEnvs: []string{"prod"},
		},
		collectorAuthToken{
			name:  "token-legacy-admin",
			token: "tok-legacy-admin",
			mode:  auth.ModePrivate,
			roles: []auth.Role{auth.RoleProjectAdmin},
		},
	)

	mux := buildMux(state)

	doReq := func(method, path, token, env, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	globalEndpoints := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "audit_pii", method: http.MethodPost, path: "/audit/pii", body: `{"limit":10}`},
		{name: "retention_apply", method: http.MethodPost, path: "/retention/apply"},
		{name: "schema_publish", method: http.MethodPost, path: "/schema/publish", body: `{"schema_version":"v2","event_version":"v1","required_fields":["event_id"]}`},
		{name: "schema_blueprint", method: http.MethodPost, path: "/schema/blueprint", body: `{"name":"a-bp","columns":{"a_col":{"json_path":"a","duckdb_type":"TEXT"}}}`},
		{name: "sink_test", method: http.MethodPost, path: "/sinks/stdout/test"},
	}

	for _, tc := range globalEndpoints {
		for _, route := range []struct {
			kind string
			path string
		}{
			{kind: "legacy", path: tc.path},
			{kind: "canonical", path: "/collectors/collector-a" + tc.path},
		} {
			t.Run(tc.name+"_"+route.kind, func(t *testing.T) {
				rec := doReq(tc.method, route.path, "tok-a-all-perms", "prod", tc.body)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("%s %s status = %d, want 400 (body=%s)", tc.method, route.path, rec.Code, rec.Body.String())
				}
				var resp map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
					t.Fatalf("decode response for %s %s: %v", tc.method, route.path, err)
				}
				if resp["error"] != "scoped_operation_unsupported" {
					t.Fatalf("%s %s error = %#v, want scoped_operation_unsupported", tc.method, route.path, resp["error"])
				}
				if strings.Contains(rec.Body.String(), "collector-b") || strings.Contains(rec.Body.String(), "secret-user") {
					t.Fatalf("%s %s leaked collector-b data: %s", tc.method, route.path, rec.Body.String())
				}
			})
		}
	}

	// Collector-scoped principals on DLQ and replay routes must be strictly isolated
	// to their authorized collector/environment and must never leak collector-b data.
	for _, path := range []string{"/dlq", "/collectors/collector-a/dlq"} {
		rec := doReq(http.MethodGet, path, "tok-a-all-perms", "prod", "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s with collector-a principal status = %d, want 200 (body=%s)", path, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "collector-b") || strings.Contains(rec.Body.String(), "secret-user") {
			t.Fatalf("GET %s leaked collector-b data: %s", path, rec.Body.String())
		}
	}
	for _, tc := range []struct {
		method string
		path   string
	}{
		{method: http.MethodGet, path: "/dlq/dlq-b-1"},
		{method: http.MethodGet, path: "/collectors/collector-a/dlq/dlq-b-1"},
		{method: http.MethodPost, path: "/dlq/dlq-b-1/replay"},
		{method: http.MethodPost, path: "/collectors/collector-a/dlq/dlq-b-1/replay"},
		{method: http.MethodDelete, path: "/dlq/dlq-b-1"},
		{method: http.MethodDelete, path: "/collectors/collector-a/dlq/dlq-b-1"},
	} {
		rec := doReq(tc.method, tc.path, "tok-a-all-perms", "prod", "")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s %s with collector-a principal status = %d, want 404 (body=%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "collector-b") || strings.Contains(rec.Body.String(), "secret-user") {
			t.Fatalf("%s %s leaked collector-b data: %s", tc.method, tc.path, rec.Body.String())
		}
	}

	// Unscoped global admin continues to work on legacy global endpoints.
	if rec := doReq(http.MethodGet, "/dlq", "tok-legacy-admin", "", ""); rec.Code != http.StatusOK {
		t.Fatalf("legacy GET /dlq with unscoped admin status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	} else if !strings.Contains(rec.Body.String(), "dlq-b-1") {
		t.Fatalf("legacy GET /dlq with unscoped admin did not return DLQ entry: %s", rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/audit/pii", "tok-legacy-admin", "", `{"limit":10}`); rec.Code != http.StatusOK {
		t.Fatalf("legacy POST /audit/pii with unscoped admin status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPost, "/schema/publish", "tok-legacy-admin", "", `{"schema_version":"v2","event_version":"v1","required_fields":["event_id"]}`); rec.Code != http.StatusOK {
		t.Fatalf("legacy POST /schema/publish with unscoped admin status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// Direct handler invocations must also reject collector-scoped principals.
	scopedAC := &auth.AuthContext{
		Roles: []auth.Role{auth.RoleProjectAdmin},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"prod"},
			Permissions:  map[auth.Permission]bool{auth.PermProjectAdmin: true, auth.PermLogsWrite: true},
		}},
	}
	for _, tc := range []struct {
		name    string
		method  string
		path    string
		body    string
		handler func(http.ResponseWriter, *http.Request)
	}{
		{name: "direct_pii_audit", method: http.MethodPost, path: "/audit/pii", body: `{"limit":5}`, handler: state.handlePIIAudit},
		{name: "direct_retention_apply", method: http.MethodPost, path: "/retention/apply", handler: state.handleRetentionApply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req = req.WithContext(auth.WithAuthContext(req.Context(), scopedAC))
			rec := httptest.NewRecorder()
			tc.handler(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s status = %d, want 400 (body=%s)", tc.name, rec.Code, rec.Body.String())
			}
			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response for %s: %v", tc.name, err)
			}
			if resp["error"] != "scoped_operation_unsupported" {
				t.Fatalf("%s error = %#v, want scoped_operation_unsupported", tc.name, resp["error"])
			}
		})
	}
}
