package main

import (
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"golang.org/x/time/rate"
)

func TestScopedDLQOwnershipEnforcement(t *testing.T) {
	tmpDir := t.TempDir()
	dlqPath := filepath.Join(tmpDir, "dlq.ndjson")
	dlqLines := strings.Join([]string{
		// Owned by collector-a/prod via raw JSON payload (matches processor.writeDLQ format).
		`{"dlq_id":"dlq-a-prod","event_id":"evt-a-prod","error":"sink_failed","raw":"{\"event_id\":\"evt-a-prod\",\"event\":\"order.created\",\"service\":\"orders\",\"collector\":\"collector-a\",\"environment\":\"prod\"}"}`,
		// Owned by collector-a/staging (different environment).
		`{"dlq_id":"dlq-a-staging","event_id":"evt-a-staging","error":"sink_failed","raw":"{\"event_id\":\"evt-a-staging\",\"event\":\"order.created\",\"service\":\"orders\",\"collector\":\"collector-a\",\"environment\":\"staging\"}"}`,
		// Owned by collector-b/prod (different collector).
		`{"dlq_id":"dlq-b-prod","event_id":"evt-b-prod","error":"sink_failed","raw":"{\"event_id\":\"evt-b-prod\",\"event\":\"secret.event\",\"service\":\"billing\",\"collector\":\"collector-b\",\"environment\":\"prod\"}"}`,
		// Legacy record lacking environment metadata (unowned -> fail closed for scoped principals).
		`{"dlq_id":"dlq-legacy-no-env","event_id":"evt-legacy-no-env","collector":"collector-a","error":"sink_failed","raw":"{\"event_id\":\"evt-legacy-no-env\",\"event\":\"legacy.event\"}"}`,
		// Legacy record lacking both collector and environment.
		`{"dlq_id":"dlq-legacy-unowned","event_id":"evt-legacy-unowned","error":"sink_failed","raw":"{\"event_id\":\"evt-legacy-unowned\",\"event\":\"unowned.event\"}"}`,
		// Malformed non-JSON DLQ line (fail closed for scoped principals).
		`not-valid-json-line`,
	}, "\n") + "\n"
	if err := os.WriteFile(dlqPath, []byte(dlqLines), 0o600); err != nil {
		t.Fatalf("write dlq file: %v", err)
	}

	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-dlq-ownership-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a", "collector-b"}
	cfg.dlqPath = dlqPath
	cfg.authTokens = []collectorAuthToken{
		{
			name:      "scoped-a-prod",
			token:     "tok-a-prod",
			mode:      auth.ModePrivate,
			collector: "collector-a",
			permissions: []auth.Permission{
				auth.PermEventsRead,
				auth.PermEventsWrite,
				auth.PermEventsDelete,
			},
			allowedEnvs: []string{"prod"},
		},
		{
			name:  "unscoped-admin",
			token: "tok-unscoped-admin",
			mode:  auth.ModePrivate,
			roles: []auth.Role{auth.RoleProjectAdmin},
		},
	}

	sink := &fakeSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	doReq := func(method, path, token, env string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, srv.URL+path, nil)
		if err != nil {
			t.Fatalf("new request %s %s: %v", method, path, err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request %s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read response %s %s: %v", method, path, err)
		}
		return resp.StatusCode, string(raw)
	}

	// 1. Scoped GET /collectors/collector-a/dlq sees ONLY dlq-a-prod.
	status, body := doReq(http.MethodGet, "/collectors/collector-a/dlq", "tok-a-prod", "prod")
	if status != http.StatusOK {
		t.Fatalf("scoped GET /dlq status = %d, want 200 (body=%s)", status, body)
	}
	var listResp struct {
		Count  int              `json:"count"`
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal([]byte(body), &listResp); err != nil {
		t.Fatalf("decode list response: %v", err)
	}
	if listResp.Count != 1 || len(listResp.Events) != 1 || listResp.Events[0]["dlq_id"] != "dlq-a-prod" {
		t.Fatalf("scoped GET /dlq returned %d events (%v), want only dlq-a-prod", listResp.Count, listResp.Events)
	}

	// 2. Unscoped admin on legacy GET /dlq sees ALL 6 records (including legacy/malformed/collector-b).
	status, body = doReq(http.MethodGet, "/dlq", "tok-unscoped-admin", "")
	if status != http.StatusOK {
		t.Fatalf("unscoped GET /dlq status = %d, want 200 (body=%s)", status, body)
	}
	if err := json.Unmarshal([]byte(body), &listResp); err != nil {
		t.Fatalf("decode unscoped list response: %v", err)
	}
	if listResp.Count != 6 {
		t.Fatalf("unscoped admin GET /dlq count = %d, want 6", listResp.Count)
	}

	// 3. Scoped GET /dlq/{id} returns 200 for dlq-a-prod and 404 for collector-b, wrong-env, and legacy entries.
	if status, body = doReq(http.MethodGet, "/collectors/collector-a/dlq/dlq-a-prod", "tok-a-prod", "prod"); status != http.StatusOK {
		t.Fatalf("scoped GET own dlq item status = %d, want 200 (body=%s)", status, body)
	}
	for _, forbiddenID := range []string{"dlq-b-prod", "dlq-a-staging", "dlq-legacy-no-env", "dlq-legacy-unowned"} {
		if status, body = doReq(http.MethodGet, "/collectors/collector-a/dlq/"+forbiddenID, "tok-a-prod", "prod"); status != http.StatusNotFound {
			t.Fatalf("scoped GET %s status = %d, want 404 (body=%s)", forbiddenID, status, body)
		}
	}

	// 4. Scoped POST /dlq/{id}/replay replays own item and returns 404 for cross-collector / legacy items.
	if status, body = doReq(http.MethodPost, "/collectors/collector-a/dlq/dlq-a-prod/replay", "tok-a-prod", "prod"); status != http.StatusAccepted {
		t.Fatalf("scoped replay own item status = %d, want 202 (body=%s)", status, body)
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 replayed event, got %d", len(sink.events))
	}
	for _, forbiddenID := range []string{"dlq-b-prod", "dlq-a-staging", "dlq-legacy-unowned"} {
		if status, body = doReq(http.MethodPost, "/collectors/collector-a/dlq/"+forbiddenID+"/replay", "tok-a-prod", "prod"); status != http.StatusNotFound {
			t.Fatalf("scoped replay %s status = %d, want 404 (body=%s)", forbiddenID, status, body)
		}
	}
	if len(sink.events) != 1 {
		t.Fatalf("forbidden single replay stored unexpected events: got %d", len(sink.events))
	}

	// 5. Scoped POST /dlq/replay replays ONLY collector-a/prod entries.
	if status, body = doReq(http.MethodPost, "/collectors/collector-a/dlq/replay", "tok-a-prod", "prod"); status != http.StatusAccepted {
		t.Fatalf("scoped replay all status = %d, want 202 (body=%s)", status, body)
	}
	var replayAllResp struct {
		Accepted int `json:"accepted"`
		Replayed int `json:"replayed"`
	}
	if err := json.Unmarshal([]byte(body), &replayAllResp); err != nil {
		t.Fatalf("decode replay all response: %v", err)
	}
	if replayAllResp.Replayed != 1 || replayAllResp.Accepted != 1 {
		t.Fatalf("scoped replay all = %+v, want replayed=1 accepted=1", replayAllResp)
	}
	if len(sink.events) != 2 {
		t.Fatalf("expected 2 total stored events after scoped replay all, got %d", len(sink.events))
	}

	// 6. Scoped DELETE /dlq/{id} rejects cross-collector and unowned items with 404 without deleting them.
	for _, forbiddenID := range []string{"dlq-b-prod", "dlq-a-staging", "dlq-legacy-no-env", "dlq-legacy-unowned"} {
		if status, body = doReq(http.MethodDelete, "/collectors/collector-a/dlq/"+forbiddenID, "tok-a-prod", "prod"); status != http.StatusNotFound {
			t.Fatalf("scoped DELETE %s status = %d, want 404 (body=%s)", forbiddenID, status, body)
		}
	}
	// Own item CAN be deleted.
	if status, body = doReq(http.MethodDelete, "/collectors/collector-a/dlq/dlq-a-prod", "tok-a-prod", "prod"); status != http.StatusOK {
		t.Fatalf("scoped DELETE own item status = %d, want 200 (body=%s)", status, body)
	}
	// Verify unscoped admin still sees the other 5 records intact.
	status, body = doReq(http.MethodGet, "/dlq", "tok-unscoped-admin", "")
	if status != http.StatusOK {
		t.Fatalf("unscoped GET /dlq after delete status = %d, want 200", status)
	}
	if err := json.Unmarshal([]byte(body), &listResp); err != nil {
		t.Fatalf("decode unscoped list after delete: %v", err)
	}
	if listResp.Count != 5 {
		t.Fatalf("remaining DLQ records = %d, want 5", listResp.Count)
	}
}

func TestScopedPIIAuditOwnershipEnforcement(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (collector VARCHAR, environment VARCHAR, raw VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	rows := []struct {
		collector string
		env       string
		raw       string
	}{
		{"collector-a", "prod", `{"email":"alice@example.com","service":"orders"}`},
		{"collector-a", "staging", `{"ssn":"123-45-6789","service":"orders"}`},
		{"collector-b", "prod", `{"password":"super-secret-password","service":"billing"}`},
	}
	for _, r := range rows {
		if _, err := db.Exec(`INSERT INTO events (collector, environment, raw) VALUES (?, ?, ?)`, r.collector, r.env, r.raw); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}

	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-pii-audit-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a", "collector-b"}
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	cfg.privacyBlocklist = []string{"email", "ssn", "password"}
	cfg.privacyBlocklistSet = nil
	cfg.authTokens = []collectorAuthToken{
		{
			name:        "admin-a-prod",
			token:       "tok-admin-a-prod",
			mode:        auth.ModePrivate,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"prod"},
		},
		{
			name:  "unscoped-admin",
			token: "tok-unscoped-admin",
			mode:  auth.ModePrivate,
			roles: []auth.Role{auth.RoleProjectAdmin},
		},
	}

	state := &collectorState{
		cfg:         cfg,
		queryDB:     db,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	doAudit := func(path, token, env string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(`{"limit":100}`))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}

	// Canonical scoped PII audit scans ONLY collector-a/prod (1 row, email only).
	status, body := doAudit("/collectors/collector-a/audit/pii", "tok-admin-a-prod", "prod")
	if status != http.StatusOK {
		t.Fatalf("scoped canonical PII audit status = %d, want 200 (body=%s)", status, body)
	}
	var auditResp struct {
		Scanned  int              `json:"scanned"`
		Count    int              `json:"count"`
		Findings []map[string]any `json:"findings"`
	}
	if err := json.Unmarshal([]byte(body), &auditResp); err != nil {
		t.Fatalf("decode audit response: %v", err)
	}
	if auditResp.Scanned != 1 || auditResp.Count != 1 {
		t.Fatalf("scoped canonical PII audit = (scanned=%d, count=%d), want (1, 1); body=%s", auditResp.Scanned, auditResp.Count, body)
	}
	if !strings.Contains(body, `"email"`) || strings.Contains(body, `"ssn"`) || strings.Contains(body, `"password"`) {
		t.Fatalf("scoped canonical PII audit leaked out-of-scope findings: %s", body)
	}

	// Unscoped admin on legacy /audit/pii scans all 3 rows.
	status, body = doAudit("/audit/pii", "tok-unscoped-admin", "")
	if status != http.StatusOK {
		t.Fatalf("unscoped legacy PII audit status = %d, want 200 (body=%s)", status, body)
	}
	if err := json.Unmarshal([]byte(body), &auditResp); err != nil {
		t.Fatalf("decode unscoped audit response: %v", err)
	}
	if auditResp.Scanned != 3 || auditResp.Count != 3 {
		t.Fatalf("unscoped legacy PII audit = (scanned=%d, count=%d), want (3, 3); body=%s", auditResp.Scanned, auditResp.Count, body)
	}
}

func TestAdminMutationsRequireProjectAdminPermission(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, timestamp VARCHAR, raw VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}

	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-admin-mutations-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a"}
	cfg.duckDBTable = "events"
	cfg.schemaRegistryFile = filepath.Join(t.TempDir(), "registry.json")
	cfg.authTokens = []collectorAuthToken{
		{
			name:        "non-admin-writer",
			token:       "tok-writer",
			mode:        auth.ModePrivate,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsWrite, auth.PermEventsRead, auth.PermEventsDelete},
			allowedEnvs: []string{"prod"},
		},
		{
			name:        "scoped-admin",
			token:       "tok-admin",
			mode:        auth.ModePrivate,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"prod"},
		},
	}

	sink := &fakeSink{}
	state := &collectorState{
		cfg:         cfg,
		queryDB:     db,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	mutations := []struct {
		name string
		path string
		body string
	}{
		{name: "schema_publish", path: "/collectors/collector-a/schema/publish", body: `{"schema_version":"v2","event_version":"v1","required_fields":["event_id"]}`},
		{name: "schema_blueprint", path: "/collectors/collector-a/schema/blueprint", body: `{"name":"bp1","columns":{"c1":{"json_path":"c1","duckdb_type":"TEXT"}}}`},
		{name: "retention_apply", path: "/collectors/collector-a/retention/apply", body: `{}`},
		{name: "sink_test", path: "/collectors/collector-a/sinks/primary/test", body: ""},
	}

	for _, tc := range mutations {
		t.Run(tc.name+"_non_admin_403", func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer tok-writer")
			req.Header.Set("X-Loza-Env", "prod")
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden {
				raw, _ := io.ReadAll(resp.Body)
				t.Fatalf("non-admin %s status = %d, want 403 (body=%s)", tc.name, resp.StatusCode, string(raw))
			}
		})

		t.Run(tc.name+"_admin_200", func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer tok-admin")
			req.Header.Set("X-Loza-Env", "prod")
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				raw, _ := io.ReadAll(resp.Body)
				t.Fatalf("admin %s status = %d, want 200 (body=%s)", tc.name, resp.StatusCode, string(raw))
			}
		})
	}
}

// TestCLIOperationalCommandsBuildMuxIntegration verifies all 9 active CLI
// operational commands succeed against a live buildMux server on canonical
// /collectors/{collector}/... paths in both auth-disabled and authenticated modes.
func TestCLIOperationalCommandsBuildMuxIntegration(t *testing.T) {
	for _, authEnabled := range []bool{false, true} {
		modeName := "auth_disabled"
		if authEnabled {
			modeName = "authenticated"
		}
		t.Run(modeName, func(t *testing.T) {
			db, err := sql.Open("duckdb", ":memory:")
			if err != nil {
				t.Fatalf("open duckdb: %v", err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE events (collector VARCHAR, environment VARCHAR, raw VARCHAR)`); err != nil {
				t.Fatalf("create events table: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO events (collector, environment, raw) VALUES ('default', 'dev', '{"email":"dev@example.com"}')`); err != nil {
				t.Fatalf("insert event: %v", err)
			}

			tmpDir := t.TempDir()
			dlqPath := filepath.Join(tmpDir, "dlq.ndjson")
			dlqEntry := `{"dlq_id":"dlq-cli-1","event_id":"evt-cli-1","error":"sink_failed","raw":"{\"event_id\":\"evt-cli-1\",\"event\":\"cli.test\",\"service\":\"cli\",\"collector\":\"default\",\"environment\":\"dev\"}"}` + "\n"
			if err := os.WriteFile(dlqPath, []byte(dlqEntry), 0o600); err != nil {
				t.Fatalf("write dlq: %v", err)
			}

			cfg := testCollectorConfig()
			cfg.authEnabled = authEnabled
			cfg.authDefaultCollector = "default"
			cfg.authCollectors = []string{"default"}
			cfg.duckDBTable = "events"
			cfg.duckDBRawColumn = "raw"
			cfg.privacyBlocklist = []string{"email"}
			cfg.dlqPath = dlqPath
			cfg.schemaRegistryFile = filepath.Join(tmpDir, "registry.json")
			if authEnabled {
				cfg.authServerSecret = "test-cli-integration-secret"
				cfg.authCacheTTL = time.Minute
				cfg.authNegativeCacheTTL = time.Second
				cfg.authTokens = []collectorAuthToken{{
					name:      "cli-admin",
					token:     "tok-cli-admin",
					mode:      auth.ModePrivate,
					collector: "default",
					permissions: []auth.Permission{
						auth.PermEventsRead,
						auth.PermEventsWrite,
						auth.PermEventsDelete,
						auth.PermProjectAdmin,
					},
					allowedEnvs: []string{"dev"},
				}}
			}

			sink := &fakeSink{}
			state := &collectorState{
				cfg:         cfg,
				queryDB:     db,
				ingestSink:  sink,
				rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
			}
			state.ready.Store(true)
			srv := httptest.NewServer(buildMux(state))
			defer srv.Close()

			// All 9 active CLI operational commands:
			// 1. dlq list (GET /collectors/default/dlq)
			// 2. dlq show (GET /collectors/default/dlq/{id})
			// 3. dlq replay item (POST /collectors/default/dlq/{id}/replay)
			// 4. dlq replay all (POST /collectors/default/dlq/replay)
			// 5. dlq delete (DELETE /collectors/default/dlq/{id})
			// 6. sinks test (POST /collectors/default/sinks/primary/test)
			// 7. schema publish (POST /collectors/default/schema/publish)
			// 8. schema blueprint (POST /collectors/default/schema/blueprint)
			// 9. audit pii (POST /collectors/default/audit/pii)
			steps := []struct {
				name       string
				method     string
				path       string
				body       string
				wantStatus int
			}{
				{name: "dlq_list", method: http.MethodGet, path: "/collectors/default/dlq", wantStatus: http.StatusOK},
				{name: "dlq_show", method: http.MethodGet, path: "/collectors/default/dlq/dlq-cli-1", wantStatus: http.StatusOK},
				{name: "dlq_replay_item", method: http.MethodPost, path: "/collectors/default/dlq/dlq-cli-1/replay", wantStatus: http.StatusAccepted},
				{name: "dlq_replay_all", method: http.MethodPost, path: "/collectors/default/dlq/replay", wantStatus: http.StatusAccepted},
				{name: "dlq_delete", method: http.MethodDelete, path: "/collectors/default/dlq/dlq-cli-1", wantStatus: http.StatusOK},
				{name: "sinks_test", method: http.MethodPost, path: "/collectors/default/sinks/primary/test", wantStatus: http.StatusOK},
				{name: "schema_publish", method: http.MethodPost, path: "/collectors/default/schema/publish", body: `{"schema_version":"v2","event_version":"v1","required_fields":["event_id"]}`, wantStatus: http.StatusOK},
				{name: "schema_blueprint", method: http.MethodPost, path: "/collectors/default/schema/blueprint", body: `{"name":"cli_bp","columns":{"cli_col":{"json_path":"cli_col","duckdb_type":"TEXT"}}}`, wantStatus: http.StatusOK},
				{name: "audit_pii", method: http.MethodPost, path: "/collectors/default/audit/pii", body: `{"limit":50}`, wantStatus: http.StatusOK},
			}

			for _, step := range steps {
				t.Run(step.name, func(t *testing.T) {
					var reader io.Reader
					if step.body != "" {
						reader = strings.NewReader(step.body)
					}
					req, err := http.NewRequest(step.method, srv.URL+step.path, reader)
					if err != nil {
						t.Fatalf("new request: %v", err)
					}
					req.Header.Set("X-Loza-Env", "dev")
					if authEnabled {
						req.Header.Set("Authorization", "Bearer tok-cli-admin")
					}
					if step.body != "" {
						req.Header.Set("Content-Type", "application/json")
					}
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatalf("do request: %v", err)
					}
					defer resp.Body.Close()
					raw, _ := io.ReadAll(resp.Body)
					if resp.StatusCode != step.wantStatus {
						t.Fatalf("%s %s status = %d, want %d (body=%s)", step.method, step.path, resp.StatusCode, step.wantStatus, string(raw))
					}
				})
			}
		})
	}
}
