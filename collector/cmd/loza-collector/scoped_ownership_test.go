package main

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
	"golang.org/x/time/rate"
)

func scopedRequest(method, path, collector, environment, body string) *http.Request {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), collector, environment))
	req.SetPathValue("collector", collector)
	return req
}

func TestScopedIngestStampsAuthorizedOwnershipAndRejectsForgery(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.rateLimitEnabled = false
	sink := &fakeSink{}
	state := &collectorState{
		cfg:        cfg,
		ingestSink: sink,
	}

	accepted := scopedRequest(http.MethodPost, "/collectors/collector-a/events", "collector-a", "production", `{"event":"accepted"}`)
	accepted.Header.Set("Content-Type", "application/json")
	acceptedRecorder := httptest.NewRecorder()
	state.handleIngest(acceptedRecorder, accepted)
	if acceptedRecorder.Code != http.StatusAccepted {
		t.Fatalf("expected scoped event to be accepted, got %d: %s", acceptedRecorder.Code, acceptedRecorder.Body.String())
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected one stored event, got %d", len(sink.events))
	}
	var stored map[string]any
	if err := json.Unmarshal(sink.events[0], &stored); err != nil {
		t.Fatalf("decode stored event: %v", err)
	}
	if stored[collectorOwnershipColumn] != "collector-a" || stored[environmentOwnershipColumn] != "production" {
		t.Fatalf("stored event ownership = %#v, want collector-a/production", stored)
	}

	forged := scopedRequest(http.MethodPost, "/collectors/collector-a/events", "collector-a", "production", `{"event":"forged","collector":"collector-b","environment":"production"}`)
	forged.Header.Set("Content-Type", "application/json")
	forgedRecorder := httptest.NewRecorder()
	state.handleIngest(forgedRecorder, forged)
	if forgedRecorder.Code != http.StatusBadRequest {
		t.Fatalf("expected forged ownership to be rejected, got %d: %s", forgedRecorder.Code, forgedRecorder.Body.String())
	}
	if len(sink.events) != 1 {
		t.Fatalf("forged event was stored; got %d stored events", len(sink.events))
	}
}

func TestScopedDeletionDoesNotRemoveAnotherCollectorsEvent(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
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
	for _, collector := range []string{"collector-a", "collector-b"} {
		if _, err := db.Exec(`INSERT INTO events (event_id, collector, environment) VALUES (?, ?, ?)`, "shared-event", collector, "production"); err != nil {
			t.Fatalf("insert %s event: %v", collector, err)
		}
	}
	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
		},
		queryDB: db,
	}

	req := scopedRequest(http.MethodDelete, "/collectors/collector-a/events/shared-event", "collector-a", "production", "")
	rec := httptest.NewRecorder()
	state.handleDeleteEvents(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected scoped deletion to succeed, got %d: %s", rec.Code, rec.Body.String())
	}
	var remainingA, remainingB int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE collector = 'collector-a'`).Scan(&remainingA); err != nil {
		t.Fatalf("count collector-a rows: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE collector = 'collector-b'`).Scan(&remainingB); err != nil {
		t.Fatalf("count collector-b rows: %v", err)
	}
	if remainingA != 0 || remainingB != 1 {
		t.Fatalf("remaining rows collector-a=%d collector-b=%d, want 0 and 1", remainingA, remainingB)
	}
}

func TestScopedRawSQLQueryIsRejected(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	req := scopedRequest(http.MethodPost, "/collectors/collector-a/query", "collector-a", "production", `{"sql":"SELECT * FROM events"}`)
	rec := httptest.NewRecorder()

	state.handleQuery(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected scoped raw SQL to be rejected, got %d: %s", rec.Code, rec.Body.String())
	}

	var response map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response["error"] != "scoped_raw_sql_unsupported" {
		t.Fatalf("error = %#v, want scoped_raw_sql_unsupported", response["error"])
	}
}

func TestScopedQueryReadsOnlyAuthorizedOwnership(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, collector VARCHAR, environment VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	for _, row := range [][3]string{{"a-1", "collector-a", "production"}, {"b-1", "collector-b", "production"}} {
		if _, err := db.Exec(`INSERT INTO events VALUES (?, ?, ?)`, row[0], row[1], row[2]); err != nil {
			t.Fatalf("insert event: %v", err)
		}
	}
	state := &collectorState{cfg: collectorConfig{duckDBTable: "events"}, queryDB: db}
	rec := httptest.NewRecorder()
	state.handleQuery(rec, scopedRequest(http.MethodPost, "/collectors/collector-a/query", "collector-a", "production", `{"limit":5}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected scoped read to succeed, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "b-1") || !strings.Contains(rec.Body.String(), "a-1") {
		t.Fatalf("scoped query leaked or omitted rows: %s", rec.Body.String())
	}
}

func TestEnsureSchemaMigratesOwnershipProjectionColumns(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (raw VARCHAR)`); err != nil {
		t.Fatalf("create legacy events table: %v", err)
	}

	if err := ensureSchema(db, testCollectorConfig()); err != nil {
		t.Fatalf("migrate schema: %v", err)
	}

	for _, column := range []string{collectorOwnershipColumn, environmentOwnershipColumn} {
		var count int
		if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'events' AND column_name = ?`, column).Scan(&count); err != nil {
			t.Fatalf("check %s column: %v", column, err)
		}
		if count != 1 {
			t.Fatalf("ownership column %q missing after migration", column)
		}
	}
}

func TestScopedTailAndReplayAreRejected(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	for _, tc := range []struct {
		name   string
		method string
		path   string
		body   string
		handle func(http.ResponseWriter, *http.Request)
	}{
		{name: "tail", method: http.MethodGet, path: "/collectors/collector-a/tail", handle: state.handleTail},
		{name: "replay", method: http.MethodPost, path: "/collectors/collector-a/replay", body: `{"events":[]}`, handle: state.handleReplay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			tc.handle(rec, scopedRequest(tc.method, tc.path, "collector-a", "production", tc.body))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected scoped operation to be rejected, got %d: %s", rec.Code, rec.Body.String())
			}
			var response map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response["error"] != "scoped_operation_unsupported" {
				t.Fatalf("error = %#v, want scoped_operation_unsupported", response["error"])
			}
		})
	}
}

func TestScopedSchemaAndBlueprintHandlersAreRejectedDirectly(t *testing.T) {
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), "scoped_blueprint.db"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE events (id INTEGER)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}

	originalRegistry := []collectorconfig.SchemaRegistryEntry{
		{
			SchemaVersion:  "v1",
			EventVersion:   "v1",
			RequiredFields: []string{"schema_version", "event_version", "event_id", "event", "timestamp"},
		},
	}
	cfg := testCollectorConfig()
	cfg.duckDBDriver = "duckdb"
	cfg.duckDBTable = "events"
	cfg.schemaRegistryFile = filepath.Join(t.TempDir(), "registry.json")
	cfg.schemaRegistry = cloneRegistryForTest(originalRegistry)

	state := &collectorState{
		cfg:     cfg,
		queryDB: db,
	}

	schemaReq := scopedRequest(
		http.MethodPost,
		"/collectors/collector-a/schema/publish",
		"collector-a",
		"prod",
		`{"schema_version":"v1","event_version":"v1","required_fields":["schema_version","event_version","event_id","event","timestamp","only_collector_a_field"]}`,
	)
	schemaRec := httptest.NewRecorder()
	state.handleSchemaPublish(schemaRec, schemaReq)
	if schemaRec.Code != http.StatusBadRequest {
		t.Fatalf("direct scoped handleSchemaPublish status = %d, want %d (body=%s)", schemaRec.Code, http.StatusBadRequest, schemaRec.Body.String())
	}
	var schemaResp map[string]any
	if err := json.Unmarshal(schemaRec.Body.Bytes(), &schemaResp); err != nil {
		t.Fatalf("decode schema publish response: %v", err)
	}
	if schemaResp["error"] != "scoped_operation_unsupported" {
		t.Fatalf("schema publish error = %#v, want scoped_operation_unsupported", schemaResp["error"])
	}
	if !reflect.DeepEqual(state.config().schemaRegistry, originalRegistry) {
		t.Fatalf("schemaRegistry was mutated: got %#v, want %#v", state.config().schemaRegistry, originalRegistry)
	}

	bpReq := scopedRequest(
		http.MethodPost,
		"/collectors/collector-a/schema/blueprint",
		"collector-a",
		"prod",
		`{"name":"a-bp","columns":{"collector_a_marker_col":{"json_path":"marker","duckdb_type":"TEXT"}}}`,
	)
	bpRec := httptest.NewRecorder()
	state.handleBlueprintPublish(bpRec, bpReq)
	if bpRec.Code != http.StatusBadRequest {
		t.Fatalf("direct scoped handleBlueprintPublish status = %d, want %d (body=%s)", bpRec.Code, http.StatusBadRequest, bpRec.Body.String())
	}
	var bpResp map[string]any
	if err := json.Unmarshal(bpRec.Body.Bytes(), &bpResp); err != nil {
		t.Fatalf("decode blueprint publish response: %v", err)
	}
	if bpResp["error"] != "scoped_operation_unsupported" {
		t.Fatalf("blueprint publish error = %#v, want scoped_operation_unsupported", bpResp["error"])
	}
	if columnExists(t, db, "collector_a_marker_col") {
		t.Fatal("collector_a_marker_col was added to events table despite canonical scoped rejection")
	}
}

func TestScopedSchemaAndBlueprintHTTPIntegration(t *testing.T) {
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), "integration.db"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE events (id INTEGER, collector VARCHAR, environment VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}

	originalRegistry := []collectorconfig.SchemaRegistryEntry{
		{
			SchemaVersion:  "v1",
			EventVersion:   "v1",
			RequiredFields: []string{"schema_version", "event_version", "event_id", "event", "timestamp"},
		},
	}

	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-auth-server-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authDefaultCollector = "default"
	cfg.authCollectors = []string{"collector-a", "collector-b", "default"}
	cfg.authKeys = []collectorAuthKey{
		{
			name:        "admin-a",
			keyID:       "kadmina",
			secret:      "adminasecret",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"prod"},
		},
		{
			name:        "ingest-b",
			keyID:       "kingestb",
			secret:      "ingestbsecret",
			kind:        auth.KeyKindSecret,
			collector:   "collector-b",
			permissions: []auth.Permission{auth.PermEventsWrite, auth.PermEventsRead},
			allowedEnvs: []string{"prod"},
		},
		{
			name:   "legacy-schema-writer",
			keyID:  "kschemaw",
			secret: "schemawsecret",
			kind:   auth.KeyKindSecret,
			roles:  []auth.Role{auth.RoleProjectAdmin},
		},
	}
	cfg.duckDBDriver = "duckdb"
	cfg.duckDBTable = "events"
	cfg.schemaMode = "enforce"
	cfg.schemaSchemaVersion = "v1"
	cfg.schemaEventVersion = "v1"
	cfg.schemaRegistryFile = filepath.Join(t.TempDir(), "registry.json")
	cfg.schemaRegistry = cloneRegistryForTest(originalRegistry)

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

	keyAdminA := "lz_sec_live_kadmina_adminasecret"
	keyIngestB := "lz_sec_live_kingestb_ingestbsecret"
	keySchemaWrite := "lz_sec_live_kschemaw_schemawsecret"

	doReq := func(method, path, apiKey, env, body string) (int, string) {
		t.Helper()
		var reader io.Reader
		if body != "" {
			reader = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, srv.URL+path, reader)
		if err != nil {
			t.Fatalf("new request %s %s: %v", method, path, err)
		}
		req.Header.Set("X-API-Key", apiKey)
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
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

	// 1. Canonical scoped schema publish must be rejected with 400 scoped_operation_unsupported.
	status, body := doReq(
		http.MethodPost,
		"/collectors/collector-a/schema/publish",
		keyAdminA,
		"prod",
		`{"schema_version":"v1","event_version":"v1","required_fields":["schema_version","event_version","event_id","event","timestamp","only_collector_a_field"]}`,
	)
	if status != http.StatusBadRequest {
		t.Fatalf("scoped schema publish status = %d, want %d (body=%s)", status, http.StatusBadRequest, body)
	}
	if !strings.Contains(body, `"scoped_operation_unsupported"`) {
		t.Fatalf("scoped schema publish body = %s, want scoped_operation_unsupported", body)
	}
	if !reflect.DeepEqual(state.config().schemaRegistry, originalRegistry) {
		t.Fatalf("schemaRegistry was mutated: got %#v, want %#v", state.config().schemaRegistry, originalRegistry)
	}

	// 2. Canonical scoped blueprint publish must be rejected with 400 scoped_operation_unsupported.
	status, body = doReq(
		http.MethodPost,
		"/collectors/collector-a/schema/blueprint",
		keyAdminA,
		"prod",
		`{"name":"a-bp","columns":{"collector_a_marker_col":{"json_path":"marker","duckdb_type":"TEXT"}}}`,
	)
	if status != http.StatusBadRequest {
		t.Fatalf("scoped blueprint publish status = %d, want %d (body=%s)", status, http.StatusBadRequest, body)
	}
	if !strings.Contains(body, `"scoped_operation_unsupported"`) {
		t.Fatalf("scoped blueprint publish body = %s, want scoped_operation_unsupported", body)
	}
	if columnExists(t, db, "collector_a_marker_col") {
		t.Fatal("collector_a_marker_col was added to events table despite canonical scoped rejection")
	}

	// 3. collector-b schema and blueprint reads must not show rejected fields/columns.
	status, body = doReq(http.MethodGet, "/collectors/collector-b/schema", keyIngestB, "prod", "")
	if status != http.StatusOK {
		t.Fatalf("collector-b GET schema status = %d, want %d (body=%s)", status, http.StatusOK, body)
	}
	if strings.Contains(body, "only_collector_a_field") {
		t.Fatalf("collector-b schema unexpectedly contains rejected field: %s", body)
	}

	status, body = doReq(http.MethodGet, "/collectors/collector-b/schema/blueprint", keyIngestB, "prod", "")
	if status != http.StatusOK {
		t.Fatalf("collector-b GET blueprint status = %d, want %d (body=%s)", status, http.StatusOK, body)
	}
	if strings.Contains(body, "collector_a_marker_col") {
		t.Fatalf("collector-b blueprint unexpectedly contains rejected column: %s", body)
	}

	// 4. collector-b ingest must continue to accept valid v1 events.
	status, body = doReq(
		http.MethodPost,
		"/collectors/collector-b/events",
		keyIngestB,
		"prod",
		`{"schema_version":"v1","event_version":"v1","event_id":"evt-b-2","event":"order.created","service":"checkout","kind":"event","timestamp":"2026-12-11T00:00:01Z","level":"info","outcome":"success"}`,
	)
	if status != http.StatusAccepted {
		t.Fatalf("collector-b ingest status = %d, want %d (body=%s)", status, http.StatusAccepted, body)
	}

	// 5. Legacy root routes must continue to work when auth.default_collector is configured.
	status, body = doReq(
		http.MethodPost,
		"/schema/publish",
		keySchemaWrite,
		"",
		`{"schema_version":"v2","event_version":"v1","required_fields":["schema_version","event_version","event_id","event","timestamp"]}`,
	)
	if status != http.StatusOK {
		t.Fatalf("legacy schema publish status = %d, want %d (body=%s)", status, http.StatusOK, body)
	}

	status, body = doReq(
		http.MethodPost,
		"/schema/blueprint",
		keySchemaWrite,
		"",
		`{"name":"legacy-bp","columns":{"legacy_marker_col":{"json_path":"marker","duckdb_type":"TEXT"}}}`,
	)
	if status != http.StatusOK {
		t.Fatalf("legacy blueprint publish status = %d, want %d (body=%s)", status, http.StatusOK, body)
	}
	if !columnExists(t, db, "legacy_marker_col") {
		t.Fatal("legacy_marker_col was not added by legacy blueprint publish")
	}
}

func TestPrepareEventOwnershipStampingAndUnscopedSafety(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	raw := []byte(`{"event":"checkout.created","service":"checkout"}`)

	// Unscoped context (e.g. unit tests or auth disabled) passes through without stamping.
	unscoped, gerr := state.prepareEvent(context.Background(), raw)
	if gerr != nil {
		t.Fatalf("unscoped prepareEvent error: %v", gerr)
	}
	if string(unscoped) != string(raw) {
		t.Fatalf("unscoped prepareEvent modified payload: got %s, want %s", unscoped, raw)
	}

	// Nil context is also safe.
	nilCtxOut, gerr := state.prepareEvent(context.TODO(), raw)
	if gerr != nil {
		t.Fatalf("TODO context prepareEvent error: %v", gerr)
	}
	if string(nilCtxOut) != string(raw) {
		t.Fatalf("TODO context prepareEvent modified payload: got %s, want %s", nilCtxOut, raw)
	}

	// Scoped context stamps collector and environment.
	scopedCtx := publichttp.WithAuthorizedCollector(context.Background(), "collector-a", "staging")
	stamped, gerr := state.prepareEvent(scopedCtx, raw)
	if gerr != nil {
		t.Fatalf("scoped prepareEvent error: %v", gerr)
	}
	var payload map[string]any
	if err := json.Unmarshal(stamped, &payload); err != nil {
		t.Fatalf("decode stamped event: %v", err)
	}
	if payload[collectorOwnershipColumn] != "collector-a" || payload[environmentOwnershipColumn] != "staging" {
		t.Fatalf("stamped ownership = %#v, want collector-a/staging", payload)
	}

	// Forged collector or environment returns ownership_conflict.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "forged collector", raw: `{"event":"forged","collector":"collector-b","environment":"staging"}`},
		{name: "forged environment", raw: `{"event":"forged","collector":"collector-a","environment":"prod"}`},
		{name: "forged both", raw: `{"event":"forged","collector":"collector-b","environment":"prod"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, gerr := state.prepareEvent(scopedCtx, []byte(tc.raw)); gerr == nil || gerr.Code != "ownership_conflict" {
				t.Fatalf("prepareEvent(%s) err = %#v, want ownership_conflict", tc.name, gerr)
			}
		})
	}
}

func TestCanonicalIngestStillRejectsMissingScope(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.rateLimitEnabled = false
	sink := &fakeSink{}
	state := &collectorState{
		cfg:        cfg,
		ingestSink: sink,
	}

	req := httptest.NewRequest(http.MethodPost, "/collectors/collector-a/events", strings.NewReader(`{"event":"missing.scope"}`))
	req.Header.Set("Content-Type", "application/json")
	req.SetPathValue("collector", "collector-a")
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusForbidden, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"collector_scope_missing"`) {
		t.Fatalf("body = %s, want collector_scope_missing", rec.Body.String())
	}
	if len(sink.events) != 0 {
		t.Fatalf("expected 0 stored events, got %d", len(sink.events))
	}
}

func TestLegacyAndCanonicalOwnershipEnforcementHTTP(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-auth-server-secret-for-ownership"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a", "collector-b"}
	cfg.authKeys = []collectorAuthKey{
		{
			name:        "writer-a",
			keyID:       "kwritera",
			secret:      "writerasecret",
			kind:        auth.KeyKindSecret,
			roles:       []auth.Role{auth.RoleIngestServer, auth.RoleProjectAdmin},
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsWrite, auth.PermEventsRead, auth.PermLogsWrite},
			allowedEnvs: []string{"staging"},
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

	keyA := "lz_sec_live_kwritera_writerasecret"

	doReq := func(path, env, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("new request %s: %v", path, err)
		}
		req.Header.Set("X-API-Key", keyA)
		req.Header.Set("X-Loza-Env", env)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request %s: %v", path, err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read response %s: %v", path, err)
		}
		return resp.StatusCode, string(raw)
	}

	assertLastStoredOwnership := func(wantCollector, wantEnv string) {
		t.Helper()
		if len(sink.events) == 0 {
			t.Fatal("expected at least one stored event")
		}
		var stored map[string]any
		if err := json.Unmarshal(sink.events[len(sink.events)-1], &stored); err != nil {
			t.Fatalf("decode stored event: %v", err)
		}
		if stored[collectorOwnershipColumn] != wantCollector || stored[environmentOwnershipColumn] != wantEnv {
			t.Fatalf("stored ownership = (%#v, %#v), want (%q, %q)", stored[collectorOwnershipColumn], stored[environmentOwnershipColumn], wantCollector, wantEnv)
		}
	}

	// 1. Canonical /collectors/collector-a/events stamps ownership and rejects forged ownership.
	status, body := doReq("/collectors/collector-a/events", "staging", `{"event":"canonical.ok","service":"svc"}`)
	if status != http.StatusAccepted {
		t.Fatalf("canonical valid ingest status = %d, want 202 (body=%s)", status, body)
	}
	assertLastStoredOwnership("collector-a", "staging")

	countBefore := len(sink.events)
	status, body = doReq("/collectors/collector-a/events", "staging", `{"event":"canonical.forged","service":"svc","collector":"collector-b","environment":"prod"}`)
	if status != http.StatusBadRequest || !strings.Contains(body, `"ownership_conflict"`) {
		t.Fatalf("canonical forged ingest = (%d, %s), want 400 ownership_conflict", status, body)
	}
	if len(sink.events) != countBefore {
		t.Fatalf("forged canonical event was stored")
	}

	// 2. Legacy /events stamps ownership and rejects forged collector/environment with 400 ownership_conflict.
	status, body = doReq("/events", "staging", `{"event":"legacy.ok","service":"svc"}`)
	if status != http.StatusAccepted {
		t.Fatalf("legacy valid ingest status = %d, want 202 (body=%s)", status, body)
	}
	assertLastStoredOwnership("collector-a", "staging")

	countBefore = len(sink.events)
	status, body = doReq("/events", "staging", `{"event":"legacy.forged","service":"svc","collector":"collector-b","environment":"prod"}`)
	if status != http.StatusBadRequest || !strings.Contains(body, `"ownership_conflict"`) {
		t.Fatalf("legacy forged ingest = (%d, %s), want 400 ownership_conflict", status, body)
	}
	if len(sink.events) != countBefore {
		t.Fatalf("forged legacy event was stored")
	}

	// 3. Legacy /replay stamps ownership and rejects forged collector/environment with 400 ownership_conflict.
	validReplayB64 := base64.StdEncoding.EncodeToString([]byte(`{"event":"replay.ok","service":"svc"}`))
	status, body = doReq("/replay", "staging", `{"events":["`+validReplayB64+`"]}`)
	if status != http.StatusAccepted {
		t.Fatalf("legacy valid replay status = %d, want 202 (body=%s)", status, body)
	}
	assertLastStoredOwnership("collector-a", "staging")

	countBefore = len(sink.events)
	forgedReplayB64 := base64.StdEncoding.EncodeToString([]byte(`{"event":"replay.forged","service":"svc","collector":"collector-b","environment":"prod"}`))
	status, body = doReq("/replay", "staging", `{"events":["`+forgedReplayB64+`"]}`)
	if status != http.StatusBadRequest || !strings.Contains(body, `"ownership_conflict"`) {
		t.Fatalf("legacy forged replay = (%d, %s), want 400 ownership_conflict", status, body)
	}
	if len(sink.events) != countBefore {
		t.Fatalf("forged replay event was stored")
	}

	// 4. Legacy /otlp/logs stamps authorized ownership onto converted OTLP events.
	otlpBody := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"otlp.ok"}}]}]}]}`
	status, body = doReq("/otlp/logs", "staging", otlpBody)
	if status != http.StatusAccepted {
		t.Fatalf("legacy otlp ingest status = %d, want 202 (body=%s)", status, body)
	}
	assertLastStoredOwnership("collector-a", "staging")
}

func TestHandleIngestBatchPropagatesOwnershipConflict(t *testing.T) {
	cfg := testCollectorConfig()
	sink := &fakeSink{}
	state := &collectorState{
		cfg:        cfg,
		ingestSink: sink,
	}

	ctx := publichttp.WithAuthorizedCollector(context.Background(), "collector-a", "staging")
	forged := []byte(`{"event":"batch.forged","service":"svc","collector":"collector-b","environment":"prod"}`)
	accepted, err := state.handleIngestBatch(ctx, [][]byte{forged})
	if err == nil {
		t.Fatalf("expected ownership_conflict error from handleIngestBatch, got nil (accepted=%d)", accepted)
	}
	var gerr *governanceError
	if !errors.As(err, &gerr) || gerr.Code != "ownership_conflict" {
		t.Fatalf("expected ownership_conflict governanceError, got %T (%v)", err, err)
	}
	if accepted != 0 || len(sink.events) != 0 {
		t.Fatalf("forged batch event was accepted/stored: accepted=%d stored=%d", accepted, len(sink.events))
	}
}
