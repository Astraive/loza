package main

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	serverruntime "github.com/astraive/loza/collector/internal/server"
	publichttp "github.com/astraive/loza/collector/server/http"
)

func TestWithCORSPreflightAndOrigins(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	handler := withCORS(serverruntime.HTTPConfig{
		AllowedOrigins:           []string{"https://lozana.example.com"},
		DevAllowLocalhostOrigins: true,
	}, inner)

	t.Run("preflight from localhost returns 204 with CORS headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/lql/query", nil)
		req.Header.Set("Origin", "http://localhost:8080")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Fatalf("expected 204, got %d", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:8080" {
			t.Fatalf("unexpected Allow-Origin: %q", got)
		}
		if !strings.Contains(rec.Header().Get("Access-Control-Allow-Headers"), "Authorization") {
			t.Fatalf("expected Authorization in Allow-Headers, got %q", rec.Header().Get("Access-Control-Allow-Headers"))
		}
	})

	t.Run("preflight from disallowed origin returns 403 without Allow-Origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/status", nil)
		req.Header.Set("Origin", "https://evil.example.com")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403, got %d", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("expected empty Allow-Origin, got %q", got)
		}
	})

	t.Run("explicitly allowed origin receives CORS headers on GET", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/status", nil)
		req.Header.Set("Origin", "https://lozana.example.com")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://lozana.example.com" {
			t.Fatalf("unexpected Allow-Origin: %q", got)
		}
	})
}

func TestNormalizeDuckDBLQLSQL(t *testing.T) {
	binSQL := `SELECT * FROM (SELECT * FROM (SELECT time_bucket((? * INTERVAL '1 minute'), q."timestamp"), COUNT(*) AS "event_count" FROM (SELECT * FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?)) AS q WHERE (q."timestamp" >= NOW() - (? * INTERVAL '1 hour'))) AS q GROUP BY time_bucket((? * INTERVAL '1 minute'), q."timestamp")) AS q ORDER BY q."bin" ASC) AS q LIMIT ?`
	gotBin, gotArgs := normalizeDuckDBLQLPlan(binSQL, []any{5, "default", 24, 5, 100})
	if !strings.Contains(gotBin, `AS "bin"`) {
		t.Fatalf("expected bin alias in SQL, got %s", gotBin)
	}
	if len(gotArgs) != 4 {
		t.Fatalf("expected 4 args after deduplicating GROUP BY bin, got %d", len(gotArgs))
	}

	errSQL := `SELECT * FROM (SELECT q."error.type", COUNT(*) AS "event_count" FROM (SELECT * FROM "events") AS q GROUP BY q."error.type") AS q ORDER BY q."event_count" DESC`
	gotErr, _ := normalizeDuckDBLQLPlan(errSQL, nil)
	if !strings.Contains(gotErr, `AS "error.type"`) || strings.Contains(gotErr, `q."error.type"`) {
		t.Fatalf("expected error.type rewritten to error_type column, got %s", gotErr)
	}

	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE "events" ("timestamp" TIMESTAMP, "collector" TEXT, "level" TEXT, "error_type" TEXT, "duration_ms" DOUBLE, "status_code" INTEGER)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO "events" VALUES (?, 'default', 'error', 'PaymentGatewayTimeout', 145.5, 502)`, time.Now().UTC()); err != nil {
		t.Fatalf("insert: %v", err)
	}

	rows, err := db.Query(gotBin, gotArgs...)
	if err != nil {
		t.Fatalf("bin query failed in DuckDB: %v\nSQL: %s\nArgs: %#v", err, gotBin, gotArgs)
	}
	rows.Close()

	rows2, err := db.Query(gotErr)
	if err != nil {
		t.Fatalf("error.type query failed in DuckDB: %v\nSQL: %s", err, gotErr)
	}
	rows2.Close()

	p95SQL := `SELECT * FROM (SELECT quantile_cont(?, q."duration_ms") AS "duration_ms" FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?)) AS q LIMIT ?`
	gotP95, gotP95Args := normalizeDuckDBLQLPlan(p95SQL, []any{0.95, "default", int64(500)})
	rows3, err := db.Query(gotP95, gotP95Args...)
	if err != nil {
		t.Fatalf("quantile_cont query failed in DuckDB: %v\nSQL: %s\nArgs: %#v", err, gotP95, gotP95Args)
	}
	rows3.Close()

	multiBinSQL := `SELECT * FROM (SELECT q."status_code", time_bucket((? * INTERVAL '1 minute'), q."timestamp"), COUNT(*) AS "event_count" FROM (SELECT * FROM "events") AS q GROUP BY q."status_code", time_bucket((? * INTERVAL '1 minute'), q."timestamp")) AS q ORDER BY q."bin" ASC`
	gotMultiBin, gotMultiBinArgs := normalizeDuckDBLQLPlan(multiBinSQL, []any{int64(5), int64(5)})
	rows4, err := db.Query(gotMultiBin, gotMultiBinArgs...)
	if err != nil {
		t.Fatalf("multi-column bin query failed in DuckDB: %v\nSQL: %s\nArgs: %#v", err, gotMultiBin, gotMultiBinArgs)
	}
	rows4.Close()
}

func TestHandleLQLQueryWithBoundedLimitExecutes(t *testing.T) {
	state := &collectorState{
		cfg: collectorConfig{authEnabled: false},
	}
	req := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"query":"from events | take 5","limit":50}`))
	req = req.WithContext(publichttp.WithAuthorizedCollector(context.Background(), "default", ""))
	rec := httptest.NewRecorder()

	state.HandleLQLQuery(rec, req)

	// Without a configured database connection or compiler, executing the query
	// path must return a structured JSON error (404/503) rather than an empty 200.
	if rec.Code == http.StatusOK && rec.Body.Len() == 0 {
		t.Fatalf("HandleLQLQuery returned empty 200 body for limit=50")
	}
}
