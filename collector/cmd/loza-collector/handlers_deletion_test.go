package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

func legacyScopedDeleteRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodDelete, path, body)
	return req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "default", "live"))
}

// TestDeleteEventsByTenant verifies deletion of all events for a specific tenant
func TestDeleteEventsByTenant(t *testing.T) {
	// Create test database
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// Insert test data
	testData := []struct {
		eventID  string
		tenantID string
	}{
		{"evt1", "tenant1"},
		{"evt2", "tenant1"},
		{"evt3", "tenant2"},
		{"evt4", "tenant1"},
	}

	for _, data := range testData {
		if _, err := db.Exec(
			`INSERT INTO events (event_id, tenant_id, collector, environment, timestamp, raw) VALUES (?, ?, 'default', 'live', CURRENT_TIMESTAMP, '{}')`,
			data.eventID, data.tenantID,
		); err != nil {
			t.Fatalf("Failed to insert test data: %v", err)
		}
	}

	// Create collector state with test database
	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
			authEnabled: false,
		},
		queryDB: db,
	}

	// Test deletion by tenant
	req := legacyScopedDeleteRequest("/events/by-tenant/tenant1", nil)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	var resp DeletionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	if resp.Deleted != 3 {
		t.Errorf("Expected 3 deleted events, got %d", resp.Deleted)
	}

	// Verify that only tenant1 events were deleted
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE tenant_id = 'tenant1'`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}

	if count != 0 {
		t.Errorf("Expected 0 tenant1 events, got %d", count)
	}

	// Verify tenant2 events still exist
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE tenant_id = 'tenant2'`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}

	if count != 1 {
		t.Errorf("Expected 1 tenant2 event, got %d", count)
	}
}

// TestDeleteEventsByUser verifies deletion of events for a specific user
func TestDeleteEventsByUser(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		user_id VARCHAR,
		tenant_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// Insert test data with user_id
	testData := []struct {
		eventID  string
		userID   string
		tenantID string
	}{
		{"evt1", "user1", "tenant1"},
		{"evt2", "user1", "tenant1"},
		{"evt3", "user2", "tenant1"},
		{"evt4", "user1", "tenant2"},
	}

	for _, data := range testData {
		if _, err := db.Exec(
			`INSERT INTO events (event_id, user_id, tenant_id, collector, environment, timestamp, raw) VALUES (?, ?, ?, 'default', 'live', CURRENT_TIMESTAMP, '{}')`,
			data.eventID, data.userID, data.tenantID,
		); err != nil {
			t.Fatalf("Failed to insert test data: %v", err)
		}
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
			authEnabled: false,
		},
		queryDB: db,
	}

	// Test deletion by user
	req := legacyScopedDeleteRequest("/events/by-user/user1", nil)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	var resp DeletionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	if resp.Deleted != 3 {
		t.Errorf("Expected 3 deleted events for user1, got %d", resp.Deleted)
	}

	// Verify user1 events are deleted
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE user_id = 'user1'`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}

	if count != 0 {
		t.Errorf("Expected 0 user1 events, got %d", count)
	}

	// Verify user2 events still exist
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE user_id = 'user2'`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}

	if count != 1 {
		t.Errorf("Expected 1 user2 event, got %d", count)
	}
}

// TestDeleteEventByID verifies deletion of a specific event
func TestDeleteEventByID(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// Insert test data
	for i := 1; i <= 5; i++ {
		if _, err := db.Exec(
			`INSERT INTO events (event_id, tenant_id, collector, environment, timestamp, raw) VALUES (?, ?, 'default', 'live', CURRENT_TIMESTAMP, '{}')`,
			fmt.Sprintf("evt%d", i), "tenant1",
		); err != nil {
			t.Fatalf("Failed to insert test data: %v", err)
		}
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
			authEnabled: false,
		},
		queryDB: db,
	}

	// Test deletion by event ID
	req := legacyScopedDeleteRequest("/events/evt3", nil)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	var resp DeletionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	if resp.Deleted != 1 {
		t.Errorf("Expected 1 deleted event, got %d", resp.Deleted)
	}

	// Verify only evt3 is deleted
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = 'evt3'`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}

	if count != 0 {
		t.Errorf("Expected evt3 to be deleted, but found %d records", count)
	}

	// Verify other events still exist
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}

	if count != 4 {
		t.Errorf("Expected 4 remaining events, got %d", count)
	}
}

// TestDeleteWithoutAuth verifies that deletion without auth fails
func TestDeleteWithoutAuth(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable:  "events",
			authEnabled:  true,
			apiKey:       "test-key",
			apiKeyHeader: "X-API-Key",
		},
		queryDB: db,
	}

	// Test deletion without API key
	req := httptest.NewRequest("DELETE", "/events/evt1", nil)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("Expected status 401, got %d", w.Code)
	}
}

// TestDeleteWithAuth verifies that deletion with auth succeeds
func TestDeleteWithAuth(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// Insert test event
	if _, err := db.Exec(
		`INSERT INTO events (event_id, tenant_id, collector, environment, timestamp, raw) VALUES (?, ?, 'default', 'live', CURRENT_TIMESTAMP, '{}')`,
		"evt1", "tenant1",
	); err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable:  "events",
			authEnabled:  true,
			apiKey:       "test-key",
			apiKeyHeader: "X-API-Key",
		},
		queryDB: db,
	}

	// Test deletion with API key
	req := legacyScopedDeleteRequest("/events/evt1", nil)
	req.Header.Set("X-API-Key", "test-key")
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d: %s", w.Code, w.Body.String())
	}
}

// TestDeleteWithAuditLogging verifies deletion audit logging
func TestDeleteWithAuditLogging(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// Insert test data
	if _, err := db.Exec(
		`INSERT INTO events (event_id, tenant_id, collector, environment, timestamp, raw) VALUES (?, ?, 'default', 'live', CURRENT_TIMESTAMP, '{}')`,
		"evt1", "tenant1",
	); err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
			authEnabled: false,
		},
		queryDB: db,
	}

	// Test deletion with reason in body
	body := bytes.NewReader([]byte(`{"reason": "GDPR request - user deletion"}`))
	req := legacyScopedDeleteRequest("/events/by-tenant/tenant1", body)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("Expected status 200, got %d", w.Code)
	}

	var resp DeletionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	if resp.Deleted != 1 {
		t.Errorf("Expected 1 deleted event, got %d", resp.Deleted)
	}
}

// TestDeleteWithMissingID verifies that deletion with missing ID fails
func TestDeleteWithMissingID(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
			authEnabled: false,
		},
		queryDB: db,
	}

	// Test deletion without tenant ID
	req := legacyScopedDeleteRequest("/events/by-tenant/", nil)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("Expected status 400, got %d", w.Code)
	}
}

// TestDeletionResponseFormat verifies the response format
func TestDeletionResponseFormat(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	// Create test table
	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		tenant_id VARCHAR,
		collector VARCHAR,
		environment VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable: "events",
			authEnabled: false,
		},
		queryDB: db,
	}

	req := legacyScopedDeleteRequest("/events/by-tenant/tenant1", nil)
	w := httptest.NewRecorder()

	state.handleDeleteEvents(w, req)

	var resp DeletionResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	// Verify response has required fields
	if resp.Timestamp.IsZero() {
		t.Error("Expected non-zero timestamp in response")
	}

	if resp.Deleted != 0 {
		t.Errorf("Expected 0 deleted events (empty table), got %d", resp.Deleted)
	}
}

// TestDeleteByUserWithSQLMetacharacters verifies that deleting by a user ID
// containing a SQL quote and LIKE wildcard characters is handled by bound
// parameters and escapeLIKE, rather than the removed, unused escapeSQL helper.
// Quotes must be matched literally (no string interpolation) and wildcards
// must not broaden the match.
func TestDeleteByUserWithSQLMetacharacters(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("Failed to open test database: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE events (
		event_id VARCHAR,
		user_id VARCHAR,
		tenant_id VARCHAR,
		timestamp TIMESTAMP,
		raw VARCHAR
	)`); err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// Contains an apostrophe (SQL string delimiter), '%' and '_' (LIKE
	// wildcards). None must be interpreted as SQL syntax or a wildcard.
	userID := `user'%_1`
	// Would match the unescaped LIKE pattern `user%_1`, so it must survive.
	otherUserID := `userX_1`

	rows := []struct {
		eventID string
		userID  string
		raw     string
	}{
		{"evt-1", userID, fmt.Sprintf(`{"user_id":%q}`, userID)},
		{"evt-2", userID, "{}"},
		{"evt-other", otherUserID, fmt.Sprintf(`{"user_id":%q}`, otherUserID)},
	}
	for _, row := range rows {
		if _, err := db.Exec(
			`INSERT INTO events (event_id, user_id, tenant_id, timestamp, raw) VALUES (?, ?, ?, CURRENT_TIMESTAMP, ?)`,
			row.eventID, row.userID, "tenant1", row.raw,
		); err != nil {
			t.Fatalf("Failed to insert test data: %v", err)
		}
	}

	state := &collectorState{
		cfg:     collectorConfig{duckDBTable: "events"},
		queryDB: db,
	}

	deleted, err := state.deleteEventsByUser(context.Background(), userID, nil)
	if err != nil {
		t.Fatalf("deleteEventsByUser with SQL metacharacters failed: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("Expected 2 deleted events, got %d", deleted)
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = 'evt-other'`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected the differently-named user's event to remain, got count %d", count)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		t.Fatalf("Failed to query events: %v", err)
	}
	if count != 1 {
		t.Errorf("Expected exactly 1 event to remain, got %d", count)
	}
}

func TestDeleteRejectsMissingCollectorScope(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	state := &collectorState{
		cfg:     collectorConfig{duckDBTable: "events"},
		queryDB: db,
	}

	for _, tc := range []struct {
		name      string
		path      string
		canonical bool
	}{
		{name: "legacy_by_event", path: "/events/evt1"},
		{name: "legacy_by_user", path: "/events/by-user/u1"},
		{name: "legacy_by_tenant", path: "/events/by-tenant/t1"},
		{name: "canonical_missing_scope", path: "/collectors/collector-a/events/evt1", canonical: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodDelete, tc.path, nil)
			if tc.canonical {
				req.SetPathValue("collector", "collector-a")
			}
			rec := httptest.NewRecorder()
			state.handleDeleteEvents(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403: %s", rec.Code, rec.Body.String())
			}
			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp["error"] != "collector_scope_required" {
				t.Fatalf("error = %#v, want collector_scope_required", resp["error"])
			}
		})
	}
}

func TestDeleteRejectsOversizedBody(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (event_id VARCHAR, collector VARCHAR, environment VARCHAR, raw VARCHAR)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO events VALUES ('evt1', 'default', 'live', '{}')`); err != nil {
		t.Fatalf("insert row: %v", err)
	}

	state := &collectorState{
		cfg:     collectorConfig{duckDBTable: "events"},
		queryDB: db,
	}

	oversized := `{"reason":"` + strings.Repeat("a", maxDeletionBodyBytes+1024) + `"}`
	req := legacyScopedDeleteRequest("/events/evt1", strings.NewReader(oversized))
	rec := httptest.NewRecorder()
	state.handleDeleteEvents(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413: %s", rec.Code, rec.Body.String())
	}

	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_id = 'evt1'`).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 1 {
		t.Fatalf("oversized delete request still deleted row: count=%d", count)
	}
}

func TestLegacyDeleteDoesNotRemoveOtherCollectorsOrEnvironments(t *testing.T) {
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
		t.Fatalf("create table: %v", err)
	}

	rows := [][5]string{
		{"evt-shared", "tenant-1", "user-1", "collector-a", "live"},
		{"evt-shared", "tenant-1", "user-1", "collector-b", "live"},
		{"evt-shared", "tenant-1", "user-1", "collector-a", "test"},
	}
	for _, r := range rows {
		if _, err := db.Exec(`INSERT INTO events VALUES (?, ?, ?, ?, ?, '{}')`, r[0], r[1], r[2], r[3], r[4]); err != nil {
			t.Fatalf("insert row: %v", err)
		}
	}

	state := &collectorState{
		cfg:     collectorConfig{duckDBTable: "events"},
		queryDB: db,
	}

	req := httptest.NewRequest(http.MethodDelete, "/events/by-tenant/tenant-1", nil)
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "collector-a", "live"))
	rec := httptest.NewRecorder()
	state.handleDeleteEvents(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	var resp DeletionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Deleted != 1 {
		t.Fatalf("deleted = %d, want 1", resp.Deleted)
	}

	var remaining int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&remaining); err != nil {
		t.Fatalf("count remaining: %v", err)
	}
	if remaining != 2 {
		t.Fatalf("remaining = %d, want 2 (other collector and other env preserved)", remaining)
	}
}

func TestDeleteFlushesBufferedIngestSinkBeforeDelete(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	cfg := withOwnershipProjections(testCollectorConfig())
	cfg.storageEncryptionKey = "flush-test-encryption-key-32bytes"
	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensureSchema: %v", err)
	}

	// BatchSize > 1 with a long FlushInterval keeps the event buffered until Flush().
	sink, err := duckdbsink.New(duckdbsink.Config{
		DB:            db,
		Table:         cfg.duckDBTable,
		StoreRaw:      cfg.duckDBStoreRaw,
		RawColumn:     cfg.duckDBRawColumn,
		Schema:        cfg.duckDBSchema,
		BatchSize:     10,
		FlushInterval: time.Hour,
		EncryptRaw:    true,
		EncryptKey:    cfg.storageEncryptionKey,
	})
	if err != nil {
		t.Fatalf("create duckdb sink: %v", err)
	}
	defer sink.Close(context.Background())

	eventJSON := []byte(`{"event_id":"evt-buffered-1","timestamp":"2026-12-12T00:00:00Z","event":"login","service":"auth","user_id":"user-buf","collector":"collector-a","environment":"live"}`)
	if err := sink.WriteEvent(context.Background(), eventJSON, nil); err != nil {
		t.Fatalf("write buffered event: %v", err)
	}

	// Confirm the event is still buffered and not yet in DuckDB.
	var beforeCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&beforeCount); err != nil {
		t.Fatalf("count before delete: %v", err)
	}
	if beforeCount != 0 {
		t.Fatalf("expected buffered event not yet flushed, got count=%d", beforeCount)
	}

	state := &collectorState{
		cfg:        cfg,
		queryDB:    db,
		ingestSink: sink,
	}

	req := scopedRequest(http.MethodDelete, "/collectors/collector-a/events/by-user/user-buf", "collector-a", "live", "")
	rec := httptest.NewRecorder()
	state.handleDeleteEvents(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	var resp DeletionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Deleted != 1 {
		t.Fatalf("deleted = %d, want 1 (flushed buffered event)", resp.Deleted)
	}

	var afterCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&afterCount); err != nil {
		t.Fatalf("count after delete: %v", err)
	}
	if afterCount != 0 {
		t.Fatalf("expected 0 events after flush+delete, got %d", afterCount)
	}
}

func TestDeleteByUserWithEncryptedStorageDeletesProjectedAndLegacyEncryptedRows(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	cfg := withOwnershipProjections(testCollectorConfig())
	cfg.storageEncryptionKey = "encrypted-delete-test-key-32bytes"
	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensureSchema: %v", err)
	}

	// Verify user_id column and index were created by default schema initialization.
	var colCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'events' AND column_name = 'user_id'`).Scan(&colCount); err != nil {
		t.Fatalf("check user_id column: %v", err)
	}
	if colCount != 1 {
		t.Fatalf("expected default schema to project user_id column, count=%d", colCount)
	}
	var idxCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM duckdb_indexes() WHERE table_name = 'events' AND index_name = 'idx_events_user_id'`).Scan(&idxCount); err != nil {
		t.Fatalf("check user_id index: %v", err)
	}
	if idxCount != 1 {
		t.Fatalf("expected idx_events_user_id index to be created, count=%d", idxCount)
	}

	// 1. Ingest a newly projected event through the encrypted DuckDB sink (populates user_id column + encrypted raw).
	sink, err := duckdbsink.New(duckdbsink.Config{
		DB:         db,
		Table:      cfg.duckDBTable,
		StoreRaw:   cfg.duckDBStoreRaw,
		RawColumn:  cfg.duckDBRawColumn,
		Schema:     cfg.duckDBSchema,
		EncryptRaw: true,
		EncryptKey: cfg.storageEncryptionKey,
	})
	if err != nil {
		t.Fatalf("create duckdb sink: %v", err)
	}
	defer sink.Close(context.Background())

	projectedEvent := []byte(`{"event_id":"evt-projected","timestamp":"2026-12-12T00:00:00Z","event":"purchase","service":"checkout","user_id":"user-42","collector":"collector-a","environment":"live"}`)
	if err := sink.WriteEvent(context.Background(), projectedEvent, nil); err != nil {
		t.Fatalf("write projected event: %v", err)
	}

	// 2. Insert legacy encrypted rows where user_id is NULL (written by a sink
	// before user_id projection existed, producing real enc: ciphertext).
	legacySchema := make(map[string]string, len(cfg.duckDBSchema))
	for k, v := range cfg.duckDBSchema {
		if k != "user_id" {
			legacySchema[k] = v
		}
	}
	legacySink, err := duckdbsink.New(duckdbsink.Config{
		DB:         db,
		Table:      cfg.duckDBTable,
		StoreRaw:   cfg.duckDBStoreRaw,
		RawColumn:  cfg.duckDBRawColumn,
		Schema:     legacySchema,
		EncryptRaw: true,
		EncryptKey: cfg.storageEncryptionKey,
	})
	if err != nil {
		t.Fatalf("create legacy duckdb sink: %v", err)
	}
	defer legacySink.Close(context.Background())

	legacyEvents := []string{
		// Target user in authorized scope -> MUST be deleted.
		`{"event_id":"evt-legacy-match","timestamp":"2026-12-12T00:00:01Z","event":"login","service":"auth","user_id":"user-42","collector":"collector-a","environment":"live"}`,
		// Target user in another collector -> MUST survive.
		`{"event_id":"evt-other-collector","timestamp":"2026-12-12T00:00:02Z","event":"login","service":"auth","user_id":"user-42","collector":"collector-b","environment":"live"}`,
		// Target user in another environment -> MUST survive.
		`{"event_id":"evt-other-env","timestamp":"2026-12-12T00:00:03Z","event":"login","service":"auth","user_id":"user-42","collector":"collector-a","environment":"test"}`,
		// Different user in authorized scope -> MUST survive.
		`{"event_id":"evt-other-user","timestamp":"2026-12-12T00:00:04Z","event":"login","service":"auth","user_id":"user-99","collector":"collector-a","environment":"live"}`,
	}
	for _, ev := range legacyEvents {
		if err := legacySink.WriteEvent(context.Background(), []byte(ev), nil); err != nil {
			t.Fatalf("write legacy encrypted event: %v", err)
		}
	}

	// Verify the legacy row really has NULL user_id and enc: ciphertext in raw.
	var legacyRaw string
	var legacyUserID sql.NullString
	if err := db.QueryRow(`SELECT user_id, raw FROM events WHERE event_id = 'evt-legacy-match'`).Scan(&legacyUserID, &legacyRaw); err != nil {
		t.Fatalf("inspect legacy row: %v", err)
	}
	if legacyUserID.Valid {
		t.Fatalf("expected legacy row user_id to be NULL, got %q", legacyUserID.String)
	}
	if !strings.HasPrefix(legacyRaw, "enc:") {
		t.Fatalf("expected legacy raw to be encrypted with enc: prefix, got %q", legacyRaw)
	}

	state := &collectorState{
		cfg:        cfg,
		queryDB:    db,
		ingestSink: sink,
	}

	req := scopedRequest(http.MethodDelete, "/collectors/collector-a/events/by-user/user-42", "collector-a", "live", "")
	rec := httptest.NewRecorder()
	state.handleDeleteEvents(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}

	var resp DeletionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Deleted != 2 {
		t.Fatalf("deleted = %d, want 2 (1 projected + 1 legacy encrypted)", resp.Deleted)
	}

	// Verify exact set of surviving event_ids.
	rows, err := db.Query(`SELECT event_id FROM events ORDER BY event_id`)
	if err != nil {
		t.Fatalf("query surviving events: %v", err)
	}
	defer rows.Close()
	var surviving []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan event_id: %v", err)
		}
		surviving = append(surviving, id)
	}
	want := []string{"evt-other-collector", "evt-other-env", "evt-other-user"}
	if strings.Join(surviving, ",") != strings.Join(want, ",") {
		t.Fatalf("surviving events = %v, want %v", surviving, want)
	}
}
