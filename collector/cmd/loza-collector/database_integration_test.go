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
	runDatabaseRoundTrip(t, ctx, chConn, "listener_clickhouse", "{p0:String}")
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
