//go:build integration

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	_ "github.com/marcboeker/go-duckdb"
)

type databaseExecer interface {
	Exec(context.Context, string, ...any) error
}

func TestNamedDatabaseConnectionsRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	duckPath := t.TempDir() + "/listener.duckdb"
	duck := databaseConnectionConfig{
		name: "duckdb", backend: "duckdb", enabled: true, path: duckPath,
		driver: "duckdb", table: "events", rawColumn: "raw",
		connectionTimeout: 5 * time.Second, queryTimeout: 10 * time.Second,
	}
	duckConn, err := openNamedDuckDB(ctx, collectorConfig{duckDBMaxOpenConns: 1, duckDBMaxIdleConns: 1}, duck)
	if err != nil {
		t.Fatalf("open DuckDB named connection: %v", err)
	}
	t.Cleanup(func() { _ = duckConn.Close(context.Background()) })
	runDatabaseRoundTrip(t, ctx, duckConn, "listener_duckdb", "?")

	pgUser, pgPassword := os.Getenv("LOZA_TEST_POSTGRES_USER"), os.Getenv("LOZA_TEST_POSTGRES_PASSWORD")
	if pgUser == "" || pgPassword == "" {
		t.Skip("set LOZA_TEST_POSTGRES_USER and LOZA_TEST_POSTGRES_PASSWORD to run PostgreSQL integration")
	}
	pg := databaseConnectionConfig{
		name: "postgres", backend: "postgres", enabled: true,
		host:     envOr("LOZA_TEST_POSTGRES_HOST", "127.0.0.1"),
		port:     envIntOr("LOZA_TEST_POSTGRES_PORT", 5432),
		database: envOr("LOZA_TEST_POSTGRES_DATABASE", "loza"),
		username: pgUser, password: pgPassword, sslMode: envOr("LOZA_TEST_POSTGRES_SSLMODE", "disable"),
		table: "events", rawColumn: "raw", connectionTimeout: 5 * time.Second,
		queryTimeout: 10 * time.Second,
	}
	pgConn, err := openNamedPostgres(ctx, collectorConfig{}, pg)
	if err != nil {
		t.Fatalf("open PostgreSQL named connection: %v", err)
	}
	t.Cleanup(func() { _ = pgConn.Close(context.Background()) })
	runDatabaseRoundTrip(t, ctx, pgConn, "listener_postgres", "$1")

	chUser, chPassword := os.Getenv("LOZA_TEST_CLICKHOUSE_USER"), os.Getenv("LOZA_TEST_CLICKHOUSE_PASSWORD")
	if chUser == "" {
		chUser = "default"
	}
	ch := databaseConnectionConfig{
		name: "clickhouse", backend: "clickhouse", enabled: true,
		hosts:    strings.Split(envOr("LOZA_TEST_CLICKHOUSE_HOSTS", "127.0.0.1:9000"), ","),
		database: envOr("LOZA_TEST_CLICKHOUSE_DATABASE", "loza"),
		username: chUser, password: chPassword, table: "events", rawColumn: "raw",
		connectionTimeout: 5 * time.Second, queryTimeout: 10 * time.Second,
	}
	chConn, err := openNamedClickHouse(ctx, collectorConfig{}, ch)
	if err != nil {
		t.Fatalf("open ClickHouse named connection: %v", err)
	}
	t.Cleanup(func() { _ = chConn.Close(context.Background()) })
	runDatabaseRoundTrip(t, ctx, chConn, "listener_clickhouse", "")
}

func runDatabaseRoundTrip(t *testing.T, ctx context.Context, conn database.Connection, table, placeholder string) {
	t.Helper()
	execer, ok := conn.(databaseExecer)
	if !ok {
		t.Fatalf("%s connection does not support writes", conn.Backend())
	}
	if err := execer.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)); err != nil {
		t.Fatalf("%s cleanup: %v", conn.Backend(), err)
	}
	if err := execer.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (value VARCHAR NOT NULL)%s", table, databaseEngine(conn.Backend()))); err != nil {
		t.Fatalf("%s schema: %v", conn.Backend(), err)
	}
	if err := execer.Exec(ctx, fmt.Sprintf("INSERT INTO %s (value) VALUES ('listener-event')", table)); err != nil {
		t.Fatalf("%s write: %v", conn.Backend(), err)
	}
	query := fmt.Sprintf("SELECT value FROM %s", table)
	if placeholder != "" {
		query = fmt.Sprintf("SELECT value FROM %s WHERE value = %s", table, placeholder)
	}
	result, err := conn.Query(ctx, query, "listener-event")
	if err != nil {
		t.Fatalf("%s read: %v", conn.Backend(), err)
	}
	if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || result.Rows[0][0] != "listener-event" {
		t.Fatalf("%s normalized result = %#v", conn.Backend(), result)
	}
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("%s test: %v", conn.Backend(), err)
	}
	if err := execer.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table)); err != nil {
		t.Fatalf("%s final cleanup: %v", conn.Backend(), err)
	}
}
func databaseEngine(backend string) string {
	if backend == "clickhouse" {
		return " ENGINE = Memory"
	}
	return ""
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func envIntOr(name string, fallback int) int {
	var value int
	if _, err := fmt.Sscanf(os.Getenv(name), "%d", &value); err == nil && value > 0 {
		return value
	}
	return fallback
}

func TestLQLClickHouseAndPostgresIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	compilerCfg := testLQLConfig(t, testLQLBinary(t))
	// Allow running against a locally built LQL binary during integration tests.
	compilerCfg.lqlExpectedCompiler = ""
	compiler, err := newLQLStdioCompiler(ctx, compilerCfg)
	if err != nil {
		t.Fatalf("start LQL compiler: %v", err)
	}
	defer compiler.Close(context.Background())

	sampleEvents := []string{
		`{"event_id":"evt-1","collector":"acme","environment":"prod","service":"api","level":"error","outcome":"error","message":"payment failed","deployment":{"environment":"prod"},"error":{"code":"E_TIMEOUT","message":"upstream timeout"},"http":{"status_code":504}}`,
		`{"event_id":"evt-2","collector":"acme","environment":"prod","service":"api","level":"info","outcome":"success","message":"ok","deployment":{"environment":"prod"},"http":{"status_code":200}}`,
		`{"event_id":"evt-3","collector":"other","environment":"staging","service":"worker","level":"error","outcome":"error","message":"job failed","deployment":{"environment":"staging"},"error":{"code":"E_RETRY","message":"retry exhausted"}}`,
	}
	scope := LQLScope{Collector: "acme", Environment: "prod"}

	queries := []struct {
		name     string
		source   string
		wantRows int
	}{
		{
			name:     "parameterized filter on top-level and dotted fields",
			source:   `from events | where service = "api" and error.code = "E_TIMEOUT" | project service, error.code, level | take 10`,
			wantRows: 1,
		},
		{
			name:     "filter on deployment.environment and aggregate count by service",
			source:   `from events | where deployment.environment = "prod" | summarize count() by service`,
			wantRows: 1,
		},
		{
			name:     "time-bucketed timeseries query",
			source:   `from events | timeseries 5m`,
			wantRows: 1,
		},
	}

	t.Run("postgres", func(t *testing.T) {
		pgUser, pgPassword := os.Getenv("LOZA_TEST_POSTGRES_USER"), os.Getenv("LOZA_TEST_POSTGRES_PASSWORD")
		if pgUser == "" || pgPassword == "" {
			t.Skip("set LOZA_TEST_POSTGRES_USER and LOZA_TEST_POSTGRES_PASSWORD to run PostgreSQL LQL integration")
		}
		pg := databaseConnectionConfig{
			name: "postgres", backend: "postgres", enabled: true,
			host:     envOr("LOZA_TEST_POSTGRES_HOST", "127.0.0.1"),
			port:     envIntOr("LOZA_TEST_POSTGRES_PORT", 5432),
			database: envOr("LOZA_TEST_POSTGRES_DATABASE", "loza"),
			username: pgUser, password: pgPassword, sslMode: envOr("LOZA_TEST_POSTGRES_SSLMODE", "disable"),
			table: "loza_events", rawColumn: "raw", connectionTimeout: 5 * time.Second,
			queryTimeout: 10 * time.Second,
		}
		conn, err := openNamedPostgres(ctx, collectorConfig{}, pg)
		if err != nil {
			t.Fatalf("open PostgreSQL connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })

		execer := conn.(databaseExecer)
		if err := execer.Exec(ctx, "DROP TABLE IF EXISTS loza_events"); err != nil {
			t.Fatalf("drop postgres loza_events: %v", err)
		}
		ddl, err := os.ReadFile(filepath.Join("..", "..", "internal", "sinks", "postgres", "schema.sql"))
		if err != nil {
			t.Fatalf("read postgres schema.sql: %v", err)
		}
		if err := execer.Exec(ctx, string(ddl)); err != nil {
			t.Fatalf("apply postgres schema.sql: %v", err)
		}
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_events") })
		for _, payload := range sampleEvents {
			if err := execer.Exec(ctx, "INSERT INTO loza_events (raw) VALUES ($1::jsonb)", payload); err != nil {
				t.Fatalf("insert postgres event: %v", err)
			}
		}

		schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:   "postgres",
			Table:     "loza_events",
			RawColumn: "raw",
			StoreRaw:  true,
		})
		if err != nil {
			t.Fatalf("build postgres LQL schema: %v", err)
		}
		for _, q := range queries {
			t.Run(q.name, func(t *testing.T) {
				plan, err := compiler.Compile(ctx, LQLCompileRequest{
					Source: q.source, Target: "postgres", Limit: 100, Schema: schemaDoc, Scope: scope,
				})
				if err != nil {
					t.Fatalf("compile postgres %q: %v", q.source, err)
				}
				if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
					t.Fatalf("ValidateQuery postgres %q: %v\nSQL: %s", q.source, err, plan.SQL)
				}
				res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
				if err != nil {
					t.Fatalf("execute postgres %q: %v\nSQL: %s\nArgs: %#v", q.source, err, plan.SQL, plan.Args)
				}
				if len(res.Rows) < q.wantRows {
					t.Fatalf("postgres %q returned %d rows, want >= %d: %#v", q.source, len(res.Rows), q.wantRows, res)
				}
			})
		}
	})

	t.Run("clickhouse", func(t *testing.T) {
		chHosts := os.Getenv("LOZA_TEST_CLICKHOUSE_HOSTS")
		if chHosts == "" {
			t.Skip("set LOZA_TEST_CLICKHOUSE_HOSTS to run ClickHouse LQL integration")
		}
		chUser := envOr("LOZA_TEST_CLICKHOUSE_USER", "default")
		chPassword := os.Getenv("LOZA_TEST_CLICKHOUSE_PASSWORD")
		ch := databaseConnectionConfig{
			name: "clickhouse", backend: "clickhouse", enabled: true,
			hosts:    strings.Split(chHosts, ","),
			database: envOr("LOZA_TEST_CLICKHOUSE_DATABASE", "loza"),
			username: chUser, password: chPassword, table: "loza_events", rawColumn: "raw",
			connectionTimeout: 5 * time.Second, queryTimeout: 10 * time.Second,
		}
		conn, err := openNamedClickHouse(ctx, collectorConfig{}, ch)
		if err != nil {
			t.Fatalf("open ClickHouse connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })

		execer := conn.(databaseExecer)
		if err := execer.Exec(ctx, "DROP TABLE IF EXISTS loza_events"); err != nil {
			t.Fatalf("drop clickhouse loza_events: %v", err)
		}
		ddl, err := os.ReadFile(filepath.Join("..", "..", "internal", "sinks", "clickhouse", "schema.sql"))
		if err != nil {
			t.Fatalf("read clickhouse schema.sql: %v", err)
		}
		if err := execer.Exec(ctx, string(ddl)); err != nil {
			t.Fatalf("apply clickhouse schema.sql: %v", err)
		}
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_events") })
		for _, payload := range sampleEvents {
			if err := execer.Exec(ctx, "INSERT INTO loza_events (raw) VALUES (?)", payload); err != nil {
				t.Fatalf("insert clickhouse event: %v", err)
			}
		}

		schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:   "clickhouse",
			Table:     "loza_events",
			RawColumn: "raw",
			StoreRaw:  true,
		})
		if err != nil {
			t.Fatalf("build clickhouse LQL schema: %v", err)
		}
		for _, q := range queries {
			t.Run(q.name, func(t *testing.T) {
				plan, err := compiler.Compile(ctx, LQLCompileRequest{
					Source: q.source, Target: "clickhouse", Limit: 100, Schema: schemaDoc, Scope: scope,
				})
				if err != nil {
					t.Fatalf("compile clickhouse %q: %v", q.source, err)
				}
				if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
					t.Fatalf("ValidateQuery clickhouse %q: %v\nSQL: %s", q.source, err, plan.SQL)
				}
				res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
				if err != nil {
					t.Fatalf("execute clickhouse %q: %v\nSQL: %s\nArgs: %#v", q.source, err, plan.SQL, plan.Args)
				}
				if len(res.Rows) < q.wantRows {
					t.Fatalf("clickhouse %q returned %d rows, want >= %d: %#v", q.source, len(res.Rows), q.wantRows, res)
				}
			})
		}
	})
}

func TestLQLBridgePlaintextRawArrayAndScopeIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	compilerCfg := testLQLConfig(t, testLQLBinary(t))
	compilerCfg.lqlExpectedCompiler = ""
	compiler, err := newLQLStdioCompiler(ctx, compilerCfg)
	if err != nil {
		t.Fatalf("start LQL compiler: %v", err)
	}
	defer compiler.Close(context.Background())

	scope := LQLScope{Collector: "acme", Environment: "prod"}
	seedPayloads := []string{
		`{"event_id":"evt-nonempty","collector":"acme","environment":"prod","service":"billing","errors":[{"code":"E_TIMEOUT"},{"code":"E_RETRY"}],"source":{"sdk":{"name":"loza-go"}},"error":{"code":"E_TIMEOUT"}}`,
		`{"event_id":"evt-empty","collector":"acme","environment":"prod","service":{"name":"billing"},"errors":[],"source":{"sdk":"go-sdk"}}`,
		`{"event_id":"evt-null","collector":"acme","environment":"prod","service":null,"errors":null,"source":{"sdk":null}}`,
		`{"event_id":"evt-missing","collector":"acme","environment":"prod"}`,
		`{"event_id":"evt-bad","collector":"acme","environment":"prod","service":123,"errors":"bad"}`,
		`{"event_id":"evt-other-tenant","collector":"other","environment":"prod","service":"billing","errors":[{"code":"E_OTHER"}],"source":{"sdk":"go-sdk"}}`,
		`{"event_id":"evt-staging","collector":"acme","environment":"staging","service":"billing","errors":[{"code":"E_STAGE"}],"source":{"sdk":"go-sdk"}}`,
	}

	t.Run("postgres", func(t *testing.T) {
		pgUser, pgPassword := os.Getenv("LOZA_TEST_POSTGRES_USER"), os.Getenv("LOZA_TEST_POSTGRES_PASSWORD")
		if pgUser == "" || pgPassword == "" {
			t.Skip("set LOZA_TEST_POSTGRES_USER and LOZA_TEST_POSTGRES_PASSWORD to run PostgreSQL bridge integration")
		}
		pg := databaseConnectionConfig{
			name: "postgres", backend: "postgres", enabled: true,
			host:     envOr("LOZA_TEST_POSTGRES_HOST", "127.0.0.1"),
			port:     envIntOr("LOZA_TEST_POSTGRES_PORT", 5432),
			database: envOr("LOZA_TEST_POSTGRES_DATABASE", "loza"),
			username: pgUser, password: pgPassword, sslMode: envOr("LOZA_TEST_POSTGRES_SSLMODE", "disable"),
			table: "loza_bridge_pg_events", rawColumn: "raw", connectionTimeout: 5 * time.Second,
			queryTimeout: 10 * time.Second,
		}
		conn, err := openNamedPostgres(ctx, collectorConfig{}, pg)
		if err != nil {
			t.Fatalf("open PostgreSQL connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })

		execer := conn.(databaseExecer)
		if err := execer.Exec(ctx, "DROP TABLE IF EXISTS loza_bridge_pg_events"); err != nil {
			t.Fatalf("drop postgres table: %v", err)
		}
		if err := execer.Exec(ctx, "CREATE TABLE loza_bridge_pg_events (id BIGSERIAL PRIMARY KEY, ts TIMESTAMPTZ NOT NULL DEFAULT NOW(), raw JSONB NOT NULL)"); err != nil {
			t.Fatalf("create postgres table: %v", err)
		}
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_bridge_pg_events") })
		for _, payload := range seedPayloads {
			if err := execer.Exec(ctx, "INSERT INTO loza_bridge_pg_events (raw) VALUES ($1::jsonb)", payload); err != nil {
				t.Fatalf("insert postgres event: %v", err)
			}
		}

		schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "postgres",
			Table:      "loza_bridge_pg_events",
			RawColumn:  "raw",
			StoreRaw:   true,
			EncryptRaw: false,
		})
		if err != nil {
			t.Fatalf("build postgres LQL schema: %v", err)
		}

		runPGIDs := func(t *testing.T, source string) []string {
			t.Helper()
			plan, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: source, Target: "postgres", Limit: 20, Schema: schemaDoc, Scope: scope,
			})
			if err != nil {
				t.Fatalf("compile postgres %q: %v", source, err)
			}
			res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
			if err != nil {
				t.Fatalf("execute postgres %q: %v\nSQL: %s\nArgs: %#v", source, err, plan.SQL, plan.Args)
			}
			ids := make([]string, 0, len(res.Rows))
			for _, row := range res.Rows {
				ids = append(ids, fmt.Sprint(row[0]))
			}
			return ids
		}

		if got := runPGIDs(t, `from events | where array_length(errors) > 0 | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-nonempty" {
			t.Fatalf("postgres array_length(errors) > 0 = %v, want [evt-nonempty]", got)
		}
		if got := runPGIDs(t, `from events | where errors != null | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-empty,evt-nonempty" {
			t.Fatalf("postgres errors != null = %v, want [evt-empty evt-nonempty]", got)
		}
		if got := runPGIDs(t, `from events | where errors = null | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-bad,evt-missing,evt-null" {
			t.Fatalf("postgres errors = null = %v, want [evt-bad evt-missing evt-null]", got)
		}
		if got := runPGIDs(t, `from events | where service = "billing" | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-nonempty" {
			t.Fatalf("postgres service = billing = %v, want [evt-nonempty]", got)
		}
		if got := runPGIDs(t, `from events | where source.sdk = "go-sdk" | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-empty" {
			t.Fatalf("postgres source.sdk = go-sdk = %v, want [evt-empty]", got)
		}

		// Projected ownership schema: extend shadowing collector/environment must not leak cross-tenant rows.
		projTable := "loza_bridge_pg_scoped"
		if err := execer.Exec(ctx, "DROP TABLE IF EXISTS "+projTable); err != nil {
			t.Fatalf("drop %s: %v", projTable, err)
		}
		if err := execer.Exec(ctx, "CREATE TABLE "+projTable+" (event_id TEXT, collector TEXT, environment TEXT)"); err != nil {
			t.Fatalf("create %s: %v", projTable, err)
		}
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS "+projTable) })
		for _, r := range [][3]string{
			{"evt-acme-prod", "acme", "prod"},
			{"evt-acme-staging", "acme", "staging"},
			{"evt-other-prod", "other", "prod"},
		} {
			if err := execer.Exec(ctx, "INSERT INTO "+projTable+" (event_id, collector, environment) VALUES ($1, $2, $3)", r[0], r[1], r[2]); err != nil {
				t.Fatalf("insert %s: %v", r[0], err)
			}
		}
		projSchema, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "postgres",
			Table:      projTable,
			StoreRaw:   false,
			EncryptRaw: true,
			Schema: map[string]string{
				"event_id":    "event_id",
				"collector":   "collector",
				"environment": "environment",
			},
		})
		if err != nil {
			t.Fatalf("build postgres projected schema: %v", err)
		}
		shadowPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | extend collector = "acme" | extend environment = "prod" | project event_id | sort event_id asc`,
			Target: "postgres", Limit: 20, Schema: projSchema, Scope: scope,
		})
		if err != nil {
			t.Fatalf("compile postgres shadow query: %v", err)
		}
		shadowRes, err := conn.QueryWithLimit(ctx, shadowPlan.Limit, shadowPlan.SQL, shadowPlan.Args...)
		if err != nil {
			t.Fatalf("execute postgres shadow query: %v\nSQL: %s", err, shadowPlan.SQL)
		}
		if len(shadowRes.Rows) != 1 || fmt.Sprint(shadowRes.Rows[0][0]) != "evt-acme-prod" {
			t.Fatalf("postgres shadow rows = %#v, want [[evt-acme-prod]]", shadowRes.Rows)
		}
	})

	t.Run("clickhouse", func(t *testing.T) {
		chHosts := os.Getenv("LOZA_TEST_CLICKHOUSE_HOSTS")
		if chHosts == "" {
			t.Skip("set LOZA_TEST_CLICKHOUSE_HOSTS to run ClickHouse bridge integration")
		}
		chUser := envOr("LOZA_TEST_CLICKHOUSE_USER", "default")
		chPassword := os.Getenv("LOZA_TEST_CLICKHOUSE_PASSWORD")
		ch := databaseConnectionConfig{
			name: "clickhouse", backend: "clickhouse", enabled: true,
			hosts:    strings.Split(chHosts, ","),
			database: envOr("LOZA_TEST_CLICKHOUSE_DATABASE", "loza"),
			username: chUser, password: chPassword, table: "loza_bridge_ch_events", rawColumn: "raw",
			connectionTimeout: 5 * time.Second, queryTimeout: 10 * time.Second,
		}
		conn, err := openNamedClickHouse(ctx, collectorConfig{}, ch)
		if err != nil {
			t.Fatalf("open ClickHouse connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })

		execer := conn.(databaseExecer)
		if err := execer.Exec(ctx, "DROP TABLE IF EXISTS loza_bridge_ch_events"); err != nil {
			t.Fatalf("drop clickhouse table: %v", err)
		}
		if err := execer.Exec(ctx, "CREATE TABLE loza_bridge_ch_events (ts DateTime64(3) DEFAULT now64(3), raw String) ENGINE = MergeTree ORDER BY ts"); err != nil {
			t.Fatalf("create clickhouse table: %v", err)
		}
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_bridge_ch_events") })
		for _, payload := range seedPayloads {
			if err := execer.Exec(ctx, "INSERT INTO loza_bridge_ch_events (raw) VALUES (?)", payload); err != nil {
				t.Fatalf("insert clickhouse event: %v", err)
			}
		}

		schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "clickhouse",
			Table:      "loza_bridge_ch_events",
			RawColumn:  "raw",
			StoreRaw:   true,
			EncryptRaw: false,
		})
		if err != nil {
			t.Fatalf("build clickhouse LQL schema: %v", err)
		}

		// 1. Raw array queries must fail closed on ClickHouse rather than collapsing null/missing/bad into [].
		for _, src := range []string{
			`from events | where errors = null | project event_id`,
			`from events | where errors != null | project event_id`,
			`from events | where array_length(errors) > 0 | project event_id`,
			`from events | project errors`,
		} {
			if _, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: src, Target: "clickhouse", Limit: 20, Schema: schemaDoc, Scope: scope,
			}); err == nil {
				t.Fatalf("compile clickhouse raw array %q unexpectedly succeeded; want fail-closed rejection", src)
			}
		}

		// 2. Live ClickHouse 24.8 execution of raw dynamic (`service`, `source.sdk`) and scalar fields under scope.
		runCHIDs := func(t *testing.T, source string) []string {
			t.Helper()
			plan, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: source, Target: "clickhouse", Limit: 20, Schema: schemaDoc, Scope: scope,
			})
			if err != nil {
				t.Fatalf("compile clickhouse %q: %v", source, err)
			}
			res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
			if err != nil {
				t.Fatalf("execute clickhouse %q: %v\nSQL: %s\nArgs: %#v", source, err, plan.SQL, plan.Args)
			}
			ids := make([]string, 0, len(res.Rows))
			for _, row := range res.Rows {
				ids = append(ids, fmt.Sprint(row[0]))
			}
			return ids
		}

		if got := runCHIDs(t, `from events | where service = "billing" | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-nonempty" {
			t.Fatalf("clickhouse service = billing = %v, want [evt-nonempty]", got)
		}
		if got := runCHIDs(t, `from events | where service != null | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-bad,evt-empty,evt-nonempty" {
			t.Fatalf("clickhouse service != null = %v, want [evt-bad evt-empty evt-nonempty]", got)
		}
		if got := runCHIDs(t, `from events | where service = null | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-missing,evt-null" {
			t.Fatalf("clickhouse service = null = %v, want [evt-missing evt-null]", got)
		}
		if got := runCHIDs(t, `from events | where source.sdk = "go-sdk" | project event_id | sort event_id asc`); strings.Join(got, ",") != "evt-empty" {
			t.Fatalf("clickhouse source.sdk = go-sdk = %v, want [evt-empty]", got)
		}

		// 3. Projected ownership schema: extend shadowing collector/environment must not leak cross-tenant rows.
		projTable := "loza_bridge_ch_scoped"
		if err := execer.Exec(ctx, "DROP TABLE IF EXISTS "+projTable); err != nil {
			t.Fatalf("drop %s: %v", projTable, err)
		}
		if err := execer.Exec(ctx, "CREATE TABLE "+projTable+" (event_id String, collector String, environment String) ENGINE = Memory"); err != nil {
			t.Fatalf("create %s: %v", projTable, err)
		}
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS "+projTable) })
		for _, r := range [][3]string{
			{"evt-acme-prod", "acme", "prod"},
			{"evt-acme-staging", "acme", "staging"},
			{"evt-other-prod", "other", "prod"},
		} {
			if err := execer.Exec(ctx, "INSERT INTO "+projTable+" (event_id, collector, environment) VALUES (?, ?, ?)", r[0], r[1], r[2]); err != nil {
				t.Fatalf("insert %s: %v", r[0], err)
			}
		}
		projSchema, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:    "clickhouse",
			Table:      projTable,
			StoreRaw:   false,
			EncryptRaw: true,
			Schema: map[string]string{
				"event_id":    "event_id",
				"collector":   "collector",
				"environment": "environment",
			},
		})
		if err != nil {
			t.Fatalf("build clickhouse projected schema: %v", err)
		}
		shadowPlan, err := compiler.Compile(ctx, LQLCompileRequest{
			Source: `from events | extend collector = "acme" | extend environment = "prod" | project event_id | sort event_id asc`,
			Target: "clickhouse", Limit: 20, Schema: projSchema, Scope: scope,
		})
		if err != nil {
			t.Fatalf("compile clickhouse shadow query: %v", err)
		}
		shadowRes, err := conn.QueryWithLimit(ctx, shadowPlan.Limit, shadowPlan.SQL, shadowPlan.Args...)
		if err != nil {
			t.Fatalf("execute clickhouse shadow query: %v\nSQL: %s", err, shadowPlan.SQL)
		}
		if len(shadowRes.Rows) != 1 || fmt.Sprint(shadowRes.Rows[0][0]) != "evt-acme-prod" {
			t.Fatalf("clickhouse shadow rows = %#v, want [[evt-acme-prod]]", shadowRes.Rows)
		}
	})
}
