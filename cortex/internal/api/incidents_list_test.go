package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

func newIncidentsTestServer(t *testing.T, configure func(cfg *config.Config)) (*Server, storage.Storage) {
	t.Helper()
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "incidents-list-cortex.duckdb")
	if configure != nil {
		configure(cfg)
	}
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	srv := NewServer(cfg, stor)
	t.Cleanup(srv.Stop)
	return srv, stor
}

func TestListIncidentsPaginationAndFilters(t *testing.T) {
	srv, stor := newIncidentsTestServer(t, nil)
	ctx := context.Background()

	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	resolvedTime := baseTime.Add(30 * time.Minute)
	seed := []*models.Incident{
		{
			ID:               "inc-oldest",
			Timestamp:        baseTime.Add(-2 * time.Hour),
			Status:           "resolved",
			Severity:         "medium",
			PrimaryService:   "orders-worker",
			AffectedServices: []string{"orders-worker"},
			CreatedAt:        baseTime.Add(-2 * time.Hour),
			ResolvedAt:       &resolvedTime,
		},
		{
			ID:               "inc-middle",
			Timestamp:        baseTime.Add(-1 * time.Hour),
			Status:           "active",
			Severity:         "high",
			PrimaryService:   "checkout-api",
			AffectedServices: []string{"checkout-api", "api-gateway"},
			CreatedAt:        baseTime.Add(-1 * time.Hour),
		},
		{
			ID:               "inc-newest",
			Timestamp:        baseTime,
			Status:           "active",
			Severity:         "critical",
			PrimaryService:   "payments-db",
			AffectedServices: []string{"payments-db", "checkout-api"},
			CreatedAt:        baseTime,
		},
	}
	for _, inc := range seed {
		if err := stor.Incidents().Save(ctx, inc); err != nil {
			t.Fatalf("Save incident %s: %v", inc.ID, err)
		}
	}

	router := srv.Router()

	t.Run("default list sorted newest first", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?limit=20&offset=0", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var resp ListIncidentsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if resp.Total != 3 {
			t.Fatalf("total = %d, want 3", resp.Total)
		}
		if len(resp.Incidents) != 3 {
			t.Fatalf("len(incidents) = %d, want 3", len(resp.Incidents))
		}
		if resp.Incidents[0].ID != "inc-newest" || resp.Incidents[1].ID != "inc-middle" || resp.Incidents[2].ID != "inc-oldest" {
			t.Fatalf("unexpected ordering: %s, %s, %s", resp.Incidents[0].ID, resp.Incidents[1].ID, resp.Incidents[2].ID)
		}
	})

	t.Run("pagination with limit and offset", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?limit=1&offset=1", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var resp ListIncidentsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if resp.Total != 3 || len(resp.Incidents) != 1 || resp.Incidents[0].ID != "inc-middle" {
			t.Fatalf("unexpected page response: total=%d incidents=%+v", resp.Total, resp.Incidents)
		}
	})

	t.Run("filter by status and severity", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?status=active&severity=critical", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var resp ListIncidentsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if resp.Total != 1 || len(resp.Incidents) != 1 || resp.Incidents[0].ID != "inc-newest" {
			t.Fatalf("unexpected filtered response: total=%d incidents=%+v", resp.Total, resp.Incidents)
		}
	})

	t.Run("empty filter result returns empty JSON array", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?severity=low", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte(`"incidents":[]`)) {
			t.Fatalf("expected empty JSON array for incidents, got: %s", rec.Body.String())
		}
	})

	t.Run("clamps out-of-range limit/offset and rejects non-integer query params", func(t *testing.T) {
		for _, tc := range []struct {
			url     string
			wantLen int
		}{
			{url: "/incidents?limit=0", wantLen: 1},
			{url: "/incidents?limit=-5", wantLen: 1},
			{url: "/incidents?limit=500", wantLen: 3},
			{url: "/incidents?offset=-1", wantLen: 3},
		} {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.url, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 for %s, got %d: %s", tc.url, rec.Code, rec.Body.String())
			}
			var resp ListIncidentsResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("unmarshal response for %s: %v", tc.url, err)
			}
			if len(resp.Incidents) != tc.wantLen {
				t.Fatalf("%s: len(incidents) = %d, want %d", tc.url, len(resp.Incidents), tc.wantLen)
			}
		}

		for _, badURL := range []string{"/incidents?limit=abc", "/incidents?offset=xyz"} {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, badURL, nil))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for %s, got %d", badURL, rec.Code)
			}
		}
	})
}

func TestListIncidentsEnforcesReaderAuth(t *testing.T) {
	srv, _ := newIncidentsTestServer(t, func(cfg *config.Config) {
		cfg.Authentication.Enabled = true
		cfg.Authentication.HMACSecret = "0123456789abcdef0123456789abcdef"
		cfg.Authentication.APIKeys = []config.APIKey{
			{Name: "reader-key", Key: "cortex-reader-secret-token", Role: "reader"},
		}
	})

	router := srv.Router()

	// Unauthenticated request is rejected
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth header, got %d", rec.Code)
	}

	// Valid reader token is allowed
	req := httptest.NewRequest(http.MethodGet, "/incidents?limit=20&offset=0", nil)
	req.Header.Set("Authorization", "Bearer cortex-reader-secret-token")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with reader token, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestReconstructPopulatesSeverityStatusAndResolvedAt(t *testing.T) {
	srv, stor := newIncidentsTestServer(t, nil)
	ctx := context.Background()

	incidentTime := time.Date(2026, 6, 1, 14, 0, 0, 0, time.UTC)
	resolvedTime := incidentTime.Add(25 * time.Minute)
	if err := stor.Incidents().Save(ctx, &models.Incident{
		ID:               "inc-4082",
		Timestamp:        incidentTime,
		Status:           "resolved",
		Severity:         "critical",
		PrimaryService:   "payments-db",
		AffectedServices: []string{"payments-db", "checkout-api"},
		CreatedAt:        incidentTime,
		ResolvedAt:       &resolvedTime,
	}); err != nil {
		t.Fatalf("Save incident: %v", err)
	}
	if err := stor.Graph().SaveNode(ctx, &models.Node{
		ID:         "inc-4082",
		Type:       models.NodeTypeIncident,
		Label:      "Connection pool exhaustion",
		Attributes: map[string]any{"service": "payments-db"},
		CreatedAt:  incidentTime,
		UpdatedAt:  incidentTime,
	}); err != nil {
		t.Fatalf("SaveNode: %v", err)
	}

	reqBody := bytes.NewBufferString(`{"incident_id":"inc-4082","mode":"fast"}`)
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/reconstruct", reqBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from /reconstruct, got %d: %s", rec.Code, rec.Body.String())
	}

	var result models.IncidentContext
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal reconstruct response: %v", err)
	}
	if result.Severity != "critical" {
		t.Fatalf("severity = %q, want critical", result.Severity)
	}
	if result.Status != "resolved" {
		t.Fatalf("status = %q, want resolved", result.Status)
	}
	if result.ResolvedAt == nil || !result.ResolvedAt.Equal(resolvedTime) {
		t.Fatalf("resolved_at = %v, want %v", result.ResolvedAt, resolvedTime)
	}
}

func TestListIncidentsCaseInsensitiveTieBreakingAndHighOffset(t *testing.T) {
	srv, stor := newIncidentsTestServer(t, nil)
	ctx := context.Background()

	sameTime := time.Date(2026, 6, 1, 15, 0, 0, 0, time.UTC)
	seed := []*models.Incident{
		{ID: "inc-001", Timestamp: sameTime, Status: "active", Severity: "critical", PrimaryService: "payments", AffectedServices: []string{"payments"}},
		{ID: "inc-002", Timestamp: sameTime, Status: "Active", Severity: "CRITICAL", PrimaryService: "checkout", AffectedServices: []string{"checkout"}},
		{ID: "inc-003", Timestamp: sameTime, Status: "resolved", Severity: "high", PrimaryService: "orders", AffectedServices: []string{"orders"}},
	}
	for _, inc := range seed {
		if err := stor.Incidents().Save(ctx, inc); err != nil {
			t.Fatalf("Save(%s): %v", inc.ID, err)
		}
	}

	router := srv.Router()

	t.Run("case-insensitive status and severity filter with deterministic id DESC tie-breaking", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?status=ACTIVE&severity=CrItIcAl&limit=10&offset=0", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var resp ListIncidentsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if resp.Total != 2 || len(resp.Incidents) != 2 {
			t.Fatalf("got total=%d len=%d, want 2 and 2", resp.Total, len(resp.Incidents))
		}
		if resp.Incidents[0].ID != "inc-002" || resp.Incidents[1].ID != "inc-001" {
			t.Fatalf("unexpected tie-breaking order: %s, %s (want inc-002, inc-001)", resp.Incidents[0].ID, resp.Incidents[1].ID)
		}
	})

	t.Run("high offset beyond matching set returns empty JSON array and exact total", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?status=active&limit=10&offset=999", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte(`"incidents":[]`)) {
			t.Fatalf("expected empty JSON array for incidents, got: %s", rec.Body.String())
		}
		var resp ListIncidentsResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if resp.Total != 2 {
			t.Fatalf("total = %d, want 2", resp.Total)
		}
	})
}

type countingListIncidentStore struct {
	storage.IncidentStore
	listCalls         int
	listFilteredCalls int
	lastFilter        storage.IncidentFilter
	returnNilSlice    bool
	returnTotal       int
}

func (c *countingListIncidentStore) List(ctx context.Context, limit, offset int) ([]*models.Incident, error) {
	c.listCalls++
	if c.IncidentStore != nil {
		return c.IncidentStore.List(ctx, limit, offset)
	}
	return nil, nil
}

func (c *countingListIncidentStore) ListFiltered(ctx context.Context, filter storage.IncidentFilter) ([]*models.Incident, int, error) {
	c.listFilteredCalls++
	c.lastFilter = filter
	if c.returnNilSlice {
		return nil, c.returnTotal, nil
	}
	if c.IncidentStore != nil {
		return c.IncidentStore.ListFiltered(ctx, filter)
	}
	return []*models.Incident{}, c.returnTotal, nil
}

func TestListIncidentsSingleStoreCallRegression(t *testing.T) {
	srv, stor := newIncidentsTestServer(t, nil)
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		if err := stor.Incidents().Save(ctx, &models.Incident{
			ID:               fmt.Sprintf("inc-reg-%d", i),
			Timestamp:        now.Add(time.Duration(i) * time.Minute),
			Status:           "active",
			Severity:         "critical",
			PrimaryService:   "checkout-api",
			AffectedServices: []string{"checkout-api"},
		}); err != nil {
			t.Fatalf("Save: %v", err)
		}
	}

	wrapper := &countingListIncidentStore{IncidentStore: stor.Incidents()}
	srv.incidents = wrapper

	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?status=+ACTIVE+&severity=+critical+&limit=2&offset=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if wrapper.listCalls != 0 {
		t.Fatalf("List() called %d times, want 0 (must not scan via List)", wrapper.listCalls)
	}
	if wrapper.listFilteredCalls != 1 {
		t.Fatalf("ListFiltered() called %d times, want 1", wrapper.listFilteredCalls)
	}
	if wrapper.lastFilter.Status != "ACTIVE" || wrapper.lastFilter.Severity != "critical" || wrapper.lastFilter.Limit != 2 || wrapper.lastFilter.Offset != 1 {
		t.Fatalf("unexpected filter passed to ListFiltered: %+v", wrapper.lastFilter)
	}

	var resp ListIncidentsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.Total != 5 || len(resp.Incidents) != 2 {
		t.Fatalf("got total=%d len=%d, want 5 and 2", resp.Total, len(resp.Incidents))
	}

	// Verify nil slice from a store still encodes as JSON [] and supports total > 5000.
	wrapper.returnNilSlice = true
	wrapper.returnTotal = 7420
	rec = httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/incidents?limit=50&offset=8000", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"incidents":[]`)) {
		t.Fatalf("expected empty JSON array for nil store slice, got: %s", rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.Total != 7420 {
		t.Fatalf("total = %d, want 7420", resp.Total)
	}
}

func BenchmarkListIncidents(b *testing.B) {
	cfg, err := config.Default()
	if err != nil {
		b.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(b.TempDir(), "bench-incidents.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		b.Fatalf("NewStorage: %v", err)
	}
	b.Cleanup(func() { _ = stor.Close() })
	srv := NewServer(cfg, stor)
	b.Cleanup(srv.Stop)

	ctx := context.Background()
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	statuses := []string{"active", "resolved", "investigating", "mitigated"}
	severities := []string{"critical", "high", "medium", "low"}
	const totalSeeded = 10000
	for i := 0; i < totalSeeded; i++ {
		ts := baseTime.Add(time.Duration(i) * time.Second)
		inc := &models.Incident{
			ID:               fmt.Sprintf("inc-%05d", i),
			Timestamp:        ts,
			Status:           statuses[i%len(statuses)],
			Severity:         severities[i%len(severities)],
			PrimaryService:   "checkout-api",
			AffectedServices: []string{"checkout-api", "payments-db"},
			CreatedAt:        ts,
		}
		if err := stor.Incidents().Save(ctx, inc); err != nil {
			b.Fatalf("Save incident %d: %v", i, err)
		}
	}

	b.Run("unfiltered_page_50", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/incidents?limit=50&offset=0", nil)
			rec := httptest.NewRecorder()
			srv.ListIncidents(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("expected 200, got %d", rec.Code)
			}
		}
	})

	b.Run("filtered_status_severity_page_50", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/incidents?status=active&severity=critical&limit=50&offset=0", nil)
			rec := httptest.NewRecorder()
			srv.ListIncidents(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("expected 200, got %d", rec.Code)
			}
		}
	})
}
