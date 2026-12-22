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
	if _, err := db.Exec(`CREATE TABLE "events" ("event_id" TEXT, "timestamp" TIMESTAMP, "collector" TEXT, "level" TEXT, "error_type" TEXT, "error_stack" TEXT, "duration_ms" DOUBLE, "status_code" INTEGER)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO "events" VALUES ('evt-1', ?, 'default', 'error', 'PaymentGatewayTimeout', 'stack-line-1', 145.5, 502)`, time.Now().UTC()); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Schema-aware plan (LQL #180 / bridged): inner base scan already exposes
	// "error.type" and "error.stack", so q."error.stack" must not be rewritten.
	aliasedStackSQL := `SELECT * FROM (SELECT q."event_id", q."error.stack" FROM (SELECT * FROM (SELECT "events"."event_id" AS "event_id", "events"."collector" AS "collector", "events"."error_type" AS "error.type", "events"."error_stack" AS "error.stack" FROM "events") AS q WHERE (q."collector" = ?)) AS q WHERE (q."error.stack" = ?)) AS q LIMIT ?`
	gotAliasedStack, gotAliasedStackArgs := normalizeDuckDBLQLPlan(aliasedStackSQL, []any{"default", "stack-line-1", int64(10)})
	if !strings.Contains(gotAliasedStack, `q."error.stack"`) || strings.Contains(gotAliasedStack, `q."error_stack"`) {
		t.Fatalf("schema-aliased error.stack must not be rewritten to q.\"error_stack\", got %s", gotAliasedStack)
	}
	if len(gotAliasedStackArgs) != 3 || gotAliasedStackArgs[0] != "default" || gotAliasedStackArgs[1] != "stack-line-1" || gotAliasedStackArgs[2] != int64(10) {
		t.Fatalf("schema-aliased args mutated: %#v", gotAliasedStackArgs)
	}
	rowsAliased, err := db.Query(gotAliasedStack, gotAliasedStackArgs...)
	if err != nil {
		t.Fatalf("schema-aliased error.stack query failed in DuckDB: %v\nSQL: %s", err, gotAliasedStack)
	}
	if !rowsAliased.Next() {
		rowsAliased.Close()
		t.Fatal("schema-aliased error.stack query returned no rows")
	}
	var aliasedID, aliasedStack string
	if err := rowsAliased.Scan(&aliasedID, &aliasedStack); err != nil {
		rowsAliased.Close()
		t.Fatalf("scan schema-aliased row: %v", err)
	}
	rowsAliased.Close()
	if aliasedID != "evt-1" || aliasedStack != "stack-line-1" {
		t.Fatalf("schema-aliased row = (%q, %q), want (evt-1, stack-line-1)", aliasedID, aliasedStack)
	}

	// Legacy v0.5.1 plan where an outer projection explicitly contains
	// `q."error.stack" AS "error.stack"` while the inner relation is unaliased
	// `(SELECT * FROM "events") AS q` (exposing only error_stack).
	legacyOuterAliasSQL := `SELECT q."error.stack" AS "error.stack" FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ? AND q."error.stack" = ?)`
	gotLegacyOuterAlias, gotLegacyOuterAliasArgs := normalizeDuckDBLQLPlan(legacyOuterAliasSQL, []any{"default", "stack-line-1"})
	if strings.Contains(gotLegacyOuterAlias, `q."error.stack"`) {
		t.Fatalf("legacy outer-aliased error.stack must still rewrite q.\"error.stack\" to q.\"error_stack\", got %s", gotLegacyOuterAlias)
	}
	if len(gotLegacyOuterAliasArgs) != 2 || gotLegacyOuterAliasArgs[0] != "default" || gotLegacyOuterAliasArgs[1] != "stack-line-1" {
		t.Fatalf("legacy outer-aliased args mutated: %#v", gotLegacyOuterAliasArgs)
	}
	rowsOuterAlias, err := db.Query(gotLegacyOuterAlias, gotLegacyOuterAliasArgs...)
	if err != nil {
		t.Fatalf("legacy outer-aliased error.stack query failed in DuckDB: %v\nSQL: %s", err, gotLegacyOuterAlias)
	}
	outerAliasCols, err := rowsOuterAlias.Columns()
	if err != nil {
		rowsOuterAlias.Close()
		t.Fatalf("outer-aliased columns: %v", err)
	}
	if len(outerAliasCols) != 1 || outerAliasCols[0] != "error.stack" {
		rowsOuterAlias.Close()
		t.Fatalf("outer-aliased columns = %v, want [error.stack]", outerAliasCols)
	}
	if !rowsOuterAlias.Next() {
		rowsOuterAlias.Close()
		t.Fatal("legacy outer-aliased query returned no rows")
	}
	var gotStackVal string
	if err := rowsOuterAlias.Scan(&gotStackVal); err != nil {
		rowsOuterAlias.Close()
		t.Fatalf("scan outer-aliased row: %v", err)
	}
	rowsOuterAlias.Close()
	if gotStackVal != "stack-line-1" {
		t.Fatalf("outer-aliased stack = %q, want stack-line-1", gotStackVal)
	}

	// Legacy v0.5.1 `project event_id, error.type, error.stack` with WHERE filter:
	// dotted fields in non-first and final SELECT positions must retain their canonical
	// output column names and exact parameter order.
	legacyProjectSQL := `SELECT * FROM (SELECT q."event_id", q."error.type", q."error.stack" FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."collector" = ?)) AS q WHERE (q."error.stack" = ?)) AS q LIMIT ?`
	gotLegacyProject, gotLegacyProjectArgs := normalizeDuckDBLQLPlan(legacyProjectSQL, []any{"default", "stack-line-1", int64(10)})
	if len(gotLegacyProjectArgs) != 3 || gotLegacyProjectArgs[0] != "default" || gotLegacyProjectArgs[1] != "stack-line-1" || gotLegacyProjectArgs[2] != int64(10) {
		t.Fatalf("legacy project args mutated: %#v", gotLegacyProjectArgs)
	}
	rowsLegacyProj, err := db.Query(gotLegacyProject, gotLegacyProjectArgs...)
	if err != nil {
		t.Fatalf("legacy project error.type/error.stack query failed in DuckDB: %v\nSQL: %s", err, gotLegacyProject)
	}
	legacyProjCols, err := rowsLegacyProj.Columns()
	if err != nil {
		rowsLegacyProj.Close()
		t.Fatalf("legacy project columns: %v", err)
	}
	if len(legacyProjCols) != 3 || legacyProjCols[0] != "event_id" || legacyProjCols[1] != "error.type" || legacyProjCols[2] != "error.stack" {
		rowsLegacyProj.Close()
		t.Fatalf("legacy project columns = %v, want [event_id error.type error.stack]", legacyProjCols)
	}
	if !rowsLegacyProj.Next() {
		rowsLegacyProj.Close()
		t.Fatal("legacy project query returned no rows")
	}
	var lpID, lpType, lpStack string
	if err := rowsLegacyProj.Scan(&lpID, &lpType, &lpStack); err != nil {
		rowsLegacyProj.Close()
		t.Fatalf("scan legacy project row: %v", err)
	}
	rowsLegacyProj.Close()
	if lpID != "evt-1" || lpType != "PaymentGatewayTimeout" || lpStack != "stack-line-1" {
		t.Fatalf("legacy project row = (%q, %q, %q), want (evt-1, PaymentGatewayTimeout, stack-line-1)", lpID, lpType, lpStack)
	}

	// Legacy v0.5.1 mixed where + summarize group-by on dotted error fields.
	legacyMixedSQL := `SELECT * FROM (SELECT q."error.type", COUNT(*) AS "c" FROM (SELECT * FROM (SELECT * FROM "events") AS q WHERE (q."error.stack" = ?)) AS q GROUP BY q."error.type") AS q LIMIT ?`
	gotLegacyMixed, gotLegacyMixedArgs := normalizeDuckDBLQLPlan(legacyMixedSQL, []any{"stack-line-1", int64(10)})
	rowsLegacyMixed, err := db.Query(gotLegacyMixed, gotLegacyMixedArgs...)
	if err != nil {
		t.Fatalf("legacy mixed where/group query failed in DuckDB: %v\nSQL: %s", err, gotLegacyMixed)
	}
	if !rowsLegacyMixed.Next() {
		rowsLegacyMixed.Close()
		t.Fatal("legacy mixed where/group query returned no rows")
	}
	var mixedType string
	var mixedCount int64
	if err := rowsLegacyMixed.Scan(&mixedType, &mixedCount); err != nil {
		rowsLegacyMixed.Close()
		t.Fatalf("scan legacy mixed row: %v", err)
	}
	rowsLegacyMixed.Close()
	if mixedType != "PaymentGatewayTimeout" || mixedCount != 1 {
		t.Fatalf("legacy mixed row = (%q, %d), want (PaymentGatewayTimeout, 1)", mixedType, mixedCount)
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

func TestWithCORSPreflightAndSimpleRequests(t *testing.T) {
	const allowedOrigin = "https://console.example.test"

	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	tests := []struct {
		name            string
		cfg             serverruntime.HTTPConfig
		method          string
		origin          string
		wantStatus      int
		wantAllowOrigin string
		wantPreflight   bool
		wantVaryOrigin  bool
	}{
		{
			name:            "preflight allowed explicit origin returns 204 with CORS headers",
			cfg:             serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:          http.MethodOptions,
			origin:          allowedOrigin,
			wantStatus:      http.StatusNoContent,
			wantAllowOrigin: allowedOrigin,
			wantPreflight:   true,
			wantVaryOrigin:  true,
		},
		{
			name:            "simple GET allowed explicit origin echoes origin",
			cfg:             serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:          http.MethodGet,
			origin:          allowedOrigin,
			wantStatus:      http.StatusOK,
			wantAllowOrigin: allowedOrigin,
			wantVaryOrigin:  true,
		},
		{
			name:            "preflight loopback origin allowed in dev mode",
			cfg:             serverruntime.HTTPConfig{DevAllowLocalhostOrigins: true},
			method:          http.MethodOptions,
			origin:          "http://localhost:3000",
			wantStatus:      http.StatusNoContent,
			wantAllowOrigin: "http://localhost:3000",
			wantPreflight:   true,
			wantVaryOrigin:  true,
		},
		{
			name:            "simple GET loopback 127.0.0.1 allowed in dev mode",
			cfg:             serverruntime.HTTPConfig{DevAllowLocalhostOrigins: true},
			method:          http.MethodGet,
			origin:          "http://127.0.0.1:8080",
			wantStatus:      http.StatusOK,
			wantAllowOrigin: "http://127.0.0.1:8080",
			wantVaryOrigin:  true,
		},
		{
			name:           "preflight loopback origin rejected when dev_allow_localhost_origins is false",
			cfg:            serverruntime.HTTPConfig{DevAllowLocalhostOrigins: false},
			method:         http.MethodOptions,
			origin:         "http://localhost:3000",
			wantStatus:     http.StatusForbidden,
			wantVaryOrigin: true,
		},
		{
			name:           "preflight unlisted origin rejected with 403 and no allow-origin",
			cfg:            serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:         http.MethodOptions,
			origin:         "https://evil.example",
			wantStatus:     http.StatusForbidden,
			wantVaryOrigin: true,
		},
		{
			name:           "simple GET unlisted origin omits allow-origin",
			cfg:            serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:         http.MethodGet,
			origin:         "https://evil.example",
			wantStatus:     http.StatusOK,
			wantVaryOrigin: true,
		},
		{
			name:           "wildcard entry in AllowedOrigins is ignored and never emitted",
			cfg:            serverruntime.HTTPConfig{AllowedOrigins: []string{"*"}},
			method:         http.MethodOptions,
			origin:         "https://any.example",
			wantStatus:     http.StatusForbidden,
			wantVaryOrigin: true,
		},
		{
			name:       "request without Origin passes through unchanged",
			cfg:        serverruntime.HTTPConfig{AllowedOrigins: []string{allowedOrigin}},
			method:     http.MethodGet,
			origin:     "",
			wantStatus: http.StatusOK,
		},
	}

	requiredHeaders := []string{
		"Authorization",
		"Content-Type",
		"X-API-Key",
		"X-Request-Id",
		"X-Loza-Env",
		"X-Loza-Collector",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := withSecurityHeaders(withCORS(tt.cfg, withResponseCompression(mux)))
			req := httptest.NewRequest(tt.method, "/status", nil)
			if tt.origin != "" {
				req.Header.Set("Origin", tt.origin)
			}
			if tt.method == http.MethodOptions {
				req.Header.Set("Access-Control-Request-Method", http.MethodGet)
				req.Header.Set("Access-Control-Request-Headers", "Authorization, X-Request-Id")
			}

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)

			if rr.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d", rr.Code, tt.wantStatus)
			}

			gotOrigin := rr.Header().Get("Access-Control-Allow-Origin")
			if gotOrigin == "*" {
				t.Fatal("Access-Control-Allow-Origin must never be *")
			}
			if gotOrigin != tt.wantAllowOrigin {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", gotOrigin, tt.wantAllowOrigin)
			}

			hasVaryOrigin := false
			for _, v := range rr.Header().Values("Vary") {
				for _, part := range strings.Split(v, ",") {
					if strings.EqualFold(strings.TrimSpace(part), "Origin") {
						hasVaryOrigin = true
					}
				}
			}
			if hasVaryOrigin != tt.wantVaryOrigin {
				t.Fatalf("Vary contains Origin = %v (headers: %v), want %v", hasVaryOrigin, rr.Header().Values("Vary"), tt.wantVaryOrigin)
			}

			if tt.wantPreflight {
				allowMethods := rr.Header().Get("Access-Control-Allow-Methods")
				if allowMethods == "" || !strings.Contains(allowMethods, "GET") || !strings.Contains(allowMethods, "POST") || !strings.Contains(allowMethods, "OPTIONS") {
					t.Fatalf("Access-Control-Allow-Methods = %q, want methods including GET, POST, OPTIONS", allowMethods)
				}
				allowHeaders := rr.Header().Get("Access-Control-Allow-Headers")
				for _, h := range requiredHeaders {
					if !strings.Contains(allowHeaders, h) {
						t.Fatalf("Access-Control-Allow-Headers = %q, missing %q", allowHeaders, h)
					}
				}
			} else if rr.Header().Get("Access-Control-Allow-Headers") != "" {
				t.Fatalf("unexpected Access-Control-Allow-Headers on non-preflight/rejected response: %q", rr.Header().Get("Access-Control-Allow-Headers"))
			}
		})
	}
}
