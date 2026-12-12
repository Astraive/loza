package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/astraive/loza/collector/internal/database"
	publichttp "github.com/astraive/loza/collector/server/http"
	_ "github.com/marcboeker/go-duckdb"
)

type paginationFakeLQLCompiler struct {
	sqlFn func(req LQLCompileRequest) (ParameterizedPlan, error)
}

func (f paginationFakeLQLCompiler) Compile(_ context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	return f.sqlFn(req)
}

func (f paginationFakeLQLCompiler) Close(context.Context) error { return nil }

func newTestLQLState(t *testing.T, rowCount int) *collectorState {
	t.Helper()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(`CREATE TABLE events (id INTEGER, service VARCHAR, level VARCHAR)`); err != nil {
		t.Fatalf("create events table: %v", err)
	}
	if rowCount > 0 {
		if _, err := db.Exec(`INSERT INTO events SELECT i, 'checkout', 'info' FROM range(1, ?) AS t(i)`, rowCount+1); err != nil {
			t.Fatalf("seed events: %v", err)
		}
	}

	conn := &database.SQL{
		DB: db,
		Info: database.Metadata{
			Name:    "primary",
			Backend: "duckdb",
			Enabled: true,
			Primary: true,
		},
	}

	return &collectorState{
		serverSecret:    []byte("test-collector-cursor-secret-32b"),
		queryConnection: conn,
		lqlCompiler: paginationFakeLQLCompiler{
			sqlFn: func(req LQLCompileRequest) (ParameterizedPlan, error) {
				return ParameterizedPlan{
					SQL:   "SELECT id, service, level FROM events ORDER BY id ASC",
					Limit: req.Limit,
				}, nil
			},
		},
	}
}

func postLQLQuery(t *testing.T, state *collectorState, body map[string]any, scope publichttp.AuthorizedCollector) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/lql/query", bytes.NewReader(raw))
	req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), scope.Name, scope.Environment))
	rec := httptest.NewRecorder()
	state.HandleLQLQuery(rec, req)
	return rec
}

func TestHandleLQLQuery_CursorPaginationAndTruncation(t *testing.T) {
	state := newTestLQLState(t, 1500)
	scope := publichttp.AuthorizedCollector{Name: "prod-collector", Environment: "production"}

	// Page 1: 1,500 matching rows with limit = 1000 -> 1,000 rows, has_more=true, truncated=true, non-empty next_cursor
	rec1 := postLQLQuery(t, state, map[string]any{
		"query": `from events | where service = "checkout" | sort id asc`,
		"limit": 1000,
	}, scope)
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d, body = %s", rec1.Code, rec1.Body.String())
	}

	var page1 struct {
		Rows         []map[string]any `json:"rows"`
		RowCount     int              `json:"row_count"`
		HasMore      bool             `json:"has_more"`
		Truncated    bool             `json:"truncated"`
		LimitApplied int              `json:"limit_applied"`
		NextCursor   string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &page1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if len(page1.Rows) != 1000 || page1.RowCount != 1000 {
		t.Fatalf("page 1 rows = %d (row_count=%d), want 1000", len(page1.Rows), page1.RowCount)
	}
	if !page1.HasMore || !page1.Truncated {
		t.Fatalf("page 1 has_more=%v truncated=%v, want both true", page1.HasMore, page1.Truncated)
	}
	if page1.LimitApplied != 1000 {
		t.Fatalf("page 1 limit_applied = %d, want 1000", page1.LimitApplied)
	}
	if strings.TrimSpace(page1.NextCursor) == "" {
		t.Fatal("page 1 next_cursor is empty, want non-empty cursor")
	}

	// Page 2: submitting next_cursor returns remaining 500 rows with has_more=false, truncated=false, empty next_cursor
	rec2 := postLQLQuery(t, state, map[string]any{
		"query":  `from events | where service = "checkout" | sort id asc`,
		"limit":  1000,
		"cursor": page1.NextCursor,
	}, scope)
	if rec2.Code != http.StatusOK {
		t.Fatalf("page 2 status = %d, body = %s", rec2.Code, rec2.Body.String())
	}

	var page2 struct {
		Rows         []map[string]any `json:"rows"`
		RowCount     int              `json:"row_count"`
		HasMore      bool             `json:"has_more"`
		Truncated    bool             `json:"truncated"`
		LimitApplied int              `json:"limit_applied"`
		NextCursor   string           `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &page2); err != nil {
		t.Fatalf("decode page 2: %v", err)
	}
	if len(page2.Rows) != 500 || page2.RowCount != 500 {
		t.Fatalf("page 2 rows = %d (row_count=%d), want 500", len(page2.Rows), page2.RowCount)
	}
	if page2.HasMore || page2.Truncated {
		t.Fatalf("page 2 has_more=%v truncated=%v, want both false", page2.HasMore, page2.Truncated)
	}
	if page2.NextCursor != "" {
		t.Fatalf("page 2 next_cursor = %q, want empty", page2.NextCursor)
	}
	if gotID, ok := page2.Rows[0]["id"].(float64); !ok || int(gotID) != 1001 {
		t.Fatalf("page 2 first row id = %#v, want 1001", page2.Rows[0]["id"])
	}
	if gotID, ok := page2.Rows[len(page2.Rows)-1]["id"].(float64); !ok || int(gotID) != 1500 {
		t.Fatalf("page 2 last row id = %#v, want 1500", page2.Rows[len(page2.Rows)-1]["id"])
	}
}

func TestHandleLQLQuery_ExactLimitNotTruncatedAndPageSize(t *testing.T) {
	state := newTestLQLState(t, 100)
	scope := publichttp.AuthorizedCollector{Name: "prod-collector", Environment: "production"}

	rec := postLQLQuery(t, state, map[string]any{
		"query":     "from events | sort id asc",
		"limit":     500,
		"page_size": 100,
	}, scope)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		RowCount     int    `json:"row_count"`
		HasMore      bool   `json:"has_more"`
		Truncated    bool   `json:"truncated"`
		LimitApplied int    `json:"limit_applied"`
		NextCursor   string `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.RowCount != 100 || resp.LimitApplied != 100 {
		t.Fatalf("row_count=%d limit_applied=%d, want 100/100", resp.RowCount, resp.LimitApplied)
	}
	if resp.HasMore || resp.Truncated || resp.NextCursor != "" {
		t.Fatalf("expected exact boundary not truncated: has_more=%v truncated=%v next_cursor=%q", resp.HasMore, resp.Truncated, resp.NextCursor)
	}
}

func TestHandleLQLQuery_RejectsTamperedOrMismatchedCursor(t *testing.T) {
	state := newTestLQLState(t, 25)
	scope := publichttp.AuthorizedCollector{Name: "collector-a", Environment: "prod"}

	rec1 := postLQLQuery(t, state, map[string]any{
		"query":     "from events | sort id asc",
		"page_size": 10,
	}, scope)
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 status = %d, body = %s", rec1.Code, rec1.Body.String())
	}
	var page1 struct {
		NextCursor string `json:"next_cursor"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &page1); err != nil {
		t.Fatalf("decode page 1: %v", err)
	}
	if page1.NextCursor == "" {
		t.Fatal("expected non-empty cursor")
	}

	cases := []struct {
		name   string
		query  string
		cursor string
		scope  publichttp.AuthorizedCollector
	}{
		{
			name:   "malformed cursor",
			query:  "from events | sort id asc",
			cursor: "not-a-valid-cursor",
			scope:  scope,
		},
		{
			name:   "tampered cursor signature",
			query:  "from events | sort id asc",
			cursor: page1.NextCursor + "x",
			scope:  scope,
		},
		{
			name:   "mismatched query fingerprint",
			query:  "from events | where level = \"error\"",
			cursor: page1.NextCursor,
			scope:  scope,
		},
		{
			name:   "mismatched collector scope",
			query:  "from events | sort id asc",
			cursor: page1.NextCursor,
			scope:  publichttp.AuthorizedCollector{Name: "collector-b", Environment: "prod"},
		},
		{
			name:   "mismatched environment scope",
			query:  "from events | sort id asc",
			cursor: page1.NextCursor,
			scope:  publichttp.AuthorizedCollector{Name: "collector-a", Environment: "staging"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := postLQLQuery(t, state, map[string]any{
				"query":     tc.query,
				"page_size": 10,
				"cursor":    tc.cursor,
			}, tc.scope)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", rec.Code, rec.Body.String())
			}
		})
	}
}
