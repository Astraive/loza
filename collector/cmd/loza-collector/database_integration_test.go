//go:build integration

package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	clickhousesink "github.com/astraive/loza/collector/internal/sinks/clickhouse"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	postgressink "github.com/astraive/loza/collector/internal/sinks/postgres"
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
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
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
		`{"event_id":"evt-1","timestamp":"2026-05-01T12:00:00Z","collector":"acme","environment":"prod","service":"api","level":"error","trace_id":"trace-abc","outcome":"error","message":"payment failed","deployment":{"environment":"prod"},"error":{"code":"E_TIMEOUT","message":"upstream timeout"},"http":{"status_code":504}}`,
		`{"event_id":"evt-2","timestamp":"2026-05-01T12:01:00Z","collector":"acme","environment":"prod","service":"api","level":"info","trace_id":"trace-def","outcome":"success","message":"ok","deployment":{"environment":"prod"},"http":{"status_code":200}}`,
		`{"event_id":"evt-3","timestamp":"2026-05-01T12:02:00Z","collector":"other","environment":"staging","service":"worker","level":"error","trace_id":"trace-xyz","outcome":"error","message":"job failed","deployment":{"environment":"staging"},"error":{"code":"E_RETRY","message":"retry exhausted"}}`,
	}
	scope := LQLScope{Collector: "acme", Environment: "prod"}

	queries := []struct {
		name     string
		source   string
		wantRows int
	}{
		{
			name:     "parameterized filter on top-level and dotted fields",
			source:   `from events | where service = "api" and error.code = "E_TIMEOUT" | project event_id, service, error.code, level | take 10`,
			wantRows: 1,
		},
		{
			name:     "trace_id lookup on core projected column",
			source:   `from events | where trace_id = "trace-abc" | project event_id, service, level, trace_id | take 10`,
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

	// Build DuckDB baseline results for cross-backend semantic equivalence.
	duckBaseline := make(map[string]database.Result, len(queries))
	t.Run("duckdb_baseline", func(t *testing.T) {
		duckPath := filepath.Join(t.TempDir(), "equiv.duckdb")
		duckDB, err := sql.Open("duckdb", duckPath)
		if err != nil {
			t.Fatalf("open duckdb: %v", err)
		}
		duckCfg := collectorConfig{
			duckDBTable:       "events",
			duckDBRawColumn:   "raw",
			duckDBStoreRaw:    true,
			duckDBSchema:      defaultIdentityDuckDBSchema,
			duckDBColumnTypes: defaultIdentityDuckDBColumnTypes,
		}
		if err := ensureSchemaContext(ctx, duckDB, duckCfg); err != nil {
			_ = duckDB.Close()
			t.Fatalf("ensureSchemaContext duckdb: %v", err)
		}
		sink, err := duckdb.New(duckdb.Config{
			DB:        duckDB,
			Table:     "events",
			RawColumn: "raw",
			StoreRaw:  true,
			Schema:    withOwnershipProjections(duckCfg).duckDBSchema,
		})
		if err != nil {
			_ = duckDB.Close()
			t.Fatalf("duckdb.New: %v", err)
		}
		for _, payload := range sampleEvents {
			if err := sink.WriteEvent(ctx, []byte(payload), nil); err != nil {
				_ = sink.Close(context.Background())
				_ = duckDB.Close()
				t.Fatalf("duckdb WriteEvent: %v", err)
			}
		}
		_ = sink.Close(context.Background())
		_ = duckDB.Close()

		duckConnCfg := databaseConnectionConfig{
			name: "duckdb", backend: "duckdb", enabled: true, path: duckPath,
			driver: "duckdb", table: "events", rawColumn: "raw", storeRaw: true,
			connectionTimeout: 5 * time.Second, queryTimeout: 10 * time.Second,
		}
		duckConn, err := openNamedDuckDB(ctx, collectorConfig{duckDBMaxOpenConns: 1, duckDBMaxIdleConns: 1}, duckConnCfg)
		if err != nil {
			t.Fatalf("openNamedDuckDB: %v", err)
		}
		defer duckConn.Close(context.Background())

		schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:     "duckdb",
			Table:       "events",
			RawColumn:   "raw",
			StoreRaw:    true,
			Schema:      withOwnershipProjections(duckCfg).duckDBSchema,
			ColumnTypes: withOwnershipProjections(duckCfg).duckDBColumnTypes,
		})
		if err != nil {
			t.Fatalf("build duckdb LQL schema: %v", err)
		}

		for _, q := range queries {
			if strings.Contains(q.name, "timeseries") {
				continue
			}
			plan, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: q.source, Target: "duckdb", Limit: 100, Schema: schemaDoc, Scope: scope,
			})
			if err != nil {
				t.Fatalf("compile duckdb %q: %v", q.source, err)
			}
			res, err := duckConn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
			if err != nil {
				t.Fatalf("execute duckdb %q: %v\nSQL: %s", q.source, err, plan.SQL)
			}
			if len(res.Rows) < q.wantRows {
				t.Fatalf("duckdb %q returned %d rows, want >= %d: %#v", q.source, len(res.Rows), q.wantRows, res)
			}
			duckBaseline[q.name] = res
		}
	})

	assertEquivalent := func(t *testing.T, backend string, queryName string, got database.Result) {
		t.Helper()
		want, ok := duckBaseline[queryName]
		if !ok || strings.Contains(queryName, "timeseries") {
			return
		}
		if !reflect.DeepEqual(got.Columns, want.Columns) {
			t.Fatalf("%s %q columns = %v, want duckdb baseline %v", backend, queryName, got.Columns, want.Columns)
		}
		if len(got.Rows) != len(want.Rows) {
			t.Fatalf("%s %q row count = %d, want duckdb baseline %d\ngot:  %#v\nwant: %#v", backend, queryName, len(got.Rows), len(want.Rows), got.Rows, want.Rows)
		}
		for i := range want.Rows {
			for j := range want.Rows[i] {
				if fmt.Sprint(got.Rows[i][j]) != fmt.Sprint(want.Rows[i][j]) {
					t.Fatalf("%s %q row[%d][%d] = %v, want %v", backend, queryName, i, j, got.Rows[i][j], want.Rows[i][j])
				}
			}
		}
	}

	t.Run("postgres", func(t *testing.T) {
		pgUser, pgPassword := os.Getenv("LOZA_TEST_POSTGRES_USER"), os.Getenv("LOZA_TEST_POSTGRES_PASSWORD")
		if pgUser == "" || pgPassword == "" {
			t.Skip("set LOZA_TEST_POSTGRES_USER and LOZA_TEST_POSTGRES_PASSWORD to run PostgreSQL LQL integration")
		}
		pgHost := envOr("LOZA_TEST_POSTGRES_HOST", "127.0.0.1")
		pgPort := envIntOr("LOZA_TEST_POSTGRES_PORT", 5432)
		pgDB := envOr("LOZA_TEST_POSTGRES_DATABASE", "loza")
		pgSSL := envOr("LOZA_TEST_POSTGRES_SSLMODE", "disable")
		pg := databaseConnectionConfig{
			name: "postgres", backend: "postgres", enabled: true,
			host: pgHost, port: pgPort, database: pgDB,
			username: pgUser, password: pgPassword, sslMode: pgSSL,
			table: "loza_events", rawColumn: "raw", connectionTimeout: 5 * time.Second,
			queryTimeout: 10 * time.Second,
		}
		conn, err := openNamedPostgres(ctx, collectorConfig{}, pg)
		if err != nil {
			t.Fatalf("open PostgreSQL connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		execer := conn.(databaseExecer)
		t.Cleanup(func() { _ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_events") })

		t.Run("projected_schema", func(t *testing.T) {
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

			dsn := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s", pgUser, pgPassword, pgHost, pgPort, pgDB, pgSSL)
			sink, err := postgressink.New(ctx, postgressink.Config{
				DSN:      dsn,
				Table:    "loza_events",
				Schema:   postgressink.DefaultCoreProjectionSchema(),
				StoreRaw: true,
			})
			if err != nil {
				t.Fatalf("postgres sink New: %v", err)
			}
			defer sink.Close(context.Background())
			batch := make([][]byte, 0, len(sampleEvents))
			for _, payload := range sampleEvents {
				batch = append(batch, []byte(payload))
			}
			if err := sink.(interface {
				WriteBatch(context.Context, [][]byte) error
			}).WriteBatch(ctx, batch); err != nil {
				t.Fatalf("postgres sink WriteBatch: %v", err)
			}

			schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:   "postgres",
				Table:     "loza_events",
				RawColumn: "raw",
				StoreRaw:  true,
			})
			if err != nil {
				t.Fatalf("build postgres projected LQL schema: %v", err)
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
					assertEquivalent(t, "postgres(projected)", q.name, res)
				})
			}
		})

		t.Run("legacy_raw_only_and_migration", func(t *testing.T) {
			if err := execer.Exec(ctx, "DROP TABLE IF EXISTS loza_events"); err != nil {
				t.Fatalf("drop postgres loza_events: %v", err)
			}
			legacyDDL := `CREATE TABLE loza_events (id BIGSERIAL PRIMARY KEY, ts TIMESTAMPTZ NOT NULL DEFAULT NOW(), raw JSONB NOT NULL);`
			if err := execer.Exec(ctx, legacyDDL); err != nil {
				t.Fatalf("create legacy postgres loza_events: %v", err)
			}
			for _, payload := range sampleEvents {
				if err := execer.Exec(ctx, "INSERT INTO loza_events (raw) VALUES ($1::jsonb)", payload); err != nil {
					t.Fatalf("insert legacy postgres event: %v", err)
				}
			}

			legacySchemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:       "postgres",
				Table:         "loza_events",
				RawColumn:     "raw",
				StoreRaw:      true,
				LegacyRawOnly: true,
			})
			if err != nil {
				t.Fatalf("build postgres legacy LQL schema: %v", err)
			}
			for _, q := range queries {
				t.Run("legacy_"+q.name, func(t *testing.T) {
					plan, err := compiler.Compile(ctx, LQLCompileRequest{
						Source: q.source, Target: "postgres", Limit: 100, Schema: legacySchemaDoc, Scope: scope,
					})
					if err != nil {
						t.Fatalf("compile postgres legacy %q: %v", q.source, err)
					}
					if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
						t.Fatalf("ValidateQuery postgres legacy %q: %v\nSQL: %s", q.source, err, plan.SQL)
					}
					res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
					if err != nil {
						t.Fatalf("execute postgres legacy %q: %v\nSQL: %s", q.source, err, plan.SQL)
					}
					if len(res.Rows) < q.wantRows {
						t.Fatalf("postgres legacy %q returned %d rows, want >= %d", q.source, len(res.Rows), q.wantRows)
					}
					assertEquivalent(t, "postgres(legacy)", q.name, res)
				})
			}

			// Apply documented migration script and verify projected queries succeed on migrated table.
			migSQL, err := os.ReadFile(filepath.Join("..", "..", "internal", "sinks", "postgres", "migrate_projected_core.sql"))
			if err != nil {
				t.Fatalf("read postgres migrate_projected_core.sql: %v", err)
			}
			if err := execer.Exec(ctx, string(migSQL)); err != nil {
				t.Fatalf("apply postgres migrate_projected_core.sql: %v", err)
			}
			projectedDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:   "postgres",
				Table:     "loza_events",
				RawColumn: "raw",
				StoreRaw:  true,
			})
			if err != nil {
				t.Fatalf("build postgres migrated LQL schema: %v", err)
			}
			plan, err := compiler.Compile(ctx, LQLCompileRequest{
				Source: queries[1].source, Target: "postgres", Limit: 100, Schema: projectedDoc, Scope: scope,
			})
			if err != nil {
				t.Fatalf("compile postgres migrated query: %v", err)
			}
			res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
			if err != nil {
				t.Fatalf("execute postgres migrated query: %v", err)
			}
			assertEquivalent(t, "postgres(migrated)", queries[1].name, res)
		})
	})

	t.Run("clickhouse", func(t *testing.T) {
		chHosts := os.Getenv("LOZA_TEST_CLICKHOUSE_HOSTS")
		if chHosts == "" {
			t.Skip("set LOZA_TEST_CLICKHOUSE_HOSTS to run ClickHouse LQL integration")
		}
		chUser := envOr("LOZA_TEST_CLICKHOUSE_USER", "default")
		chPassword := os.Getenv("LOZA_TEST_CLICKHOUSE_PASSWORD")
		chDatabase := envOr("LOZA_TEST_CLICKHOUSE_DATABASE", "loza")
		hosts := strings.Split(chHosts, ",")
		ch := databaseConnectionConfig{
			name: "clickhouse", backend: "clickhouse", enabled: true,
			hosts:    hosts,
			database: chDatabase,
			username: chUser, password: chPassword, table: "loza_events", rawColumn: "raw",
			connectionTimeout: 5 * time.Second, queryTimeout: 10 * time.Second,
		}
		conn, err := openNamedClickHouse(ctx, collectorConfig{}, ch)
		if err != nil {
			t.Fatalf("open ClickHouse connection: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		execer := conn.(databaseExecer)
		t.Cleanup(func() {
			_ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_events")
			_ = execer.Exec(context.Background(), "DROP TABLE IF EXISTS loza_events_v2")
		})

		t.Run("projected_schema", func(t *testing.T) {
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

			sink, err := clickhousesink.New(clickhousesink.Config{
				Addrs:    hosts,
				Database: chDatabase,
				Username: chUser,
				Password: chPassword,
				Table:    "loza_events",
				Schema:   clickhousesink.DefaultCoreProjectionSchema(),
				StoreRaw: true,
			})
			if err != nil {
				t.Fatalf("clickhouse sink New: %v", err)
			}
			defer sink.Close(context.Background())
			batch := make([][]byte, 0, len(sampleEvents))
			for _, payload := range sampleEvents {
				batch = append(batch, []byte(payload))
			}
			if err := sink.(interface {
				WriteBatch(context.Context, [][]byte) error
			}).WriteBatch(ctx, batch); err != nil {
				t.Fatalf("clickhouse sink WriteBatch: %v", err)
			}

			schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:   "clickhouse",
				Table:     "loza_events",
				RawColumn: "raw",
				StoreRaw:  true,
			})
			if err != nil {
				t.Fatalf("build clickhouse projected LQL schema: %v", err)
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
					assertEquivalent(t, "clickhouse(projected)", q.name, res)
				})
			}
		})

		t.Run("legacy_raw_only", func(t *testing.T) {
			if err := execer.Exec(ctx, "DROP TABLE IF EXISTS loza_events"); err != nil {
				t.Fatalf("drop clickhouse loza_events: %v", err)
			}
			legacyDDL := `CREATE TABLE loza_events (ts DateTime64(3) DEFAULT now64(3), raw String) ENGINE = MergeTree ORDER BY ts`
			if err := execer.Exec(ctx, legacyDDL); err != nil {
				t.Fatalf("create legacy clickhouse loza_events: %v", err)
			}
			for _, payload := range sampleEvents {
				if err := execer.Exec(ctx, "INSERT INTO loza_events (raw) VALUES (?)", payload); err != nil {
					t.Fatalf("insert legacy clickhouse event: %v", err)
				}
			}

			legacySchemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
				Backend:       "clickhouse",
				Table:         "loza_events",
				RawColumn:     "raw",
				StoreRaw:      true,
				LegacyRawOnly: true,
			})
			if err != nil {
				t.Fatalf("build clickhouse legacy LQL schema: %v", err)
			}
			for _, q := range queries {
				t.Run("legacy_"+q.name, func(t *testing.T) {
					plan, err := compiler.Compile(ctx, LQLCompileRequest{
						Source: q.source, Target: "clickhouse", Limit: 100, Schema: legacySchemaDoc, Scope: scope,
					})
					if err != nil {
						t.Fatalf("compile clickhouse legacy %q: %v", q.source, err)
					}
					if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
						t.Fatalf("ValidateQuery clickhouse legacy %q: %v\nSQL: %s", q.source, err, plan.SQL)
					}
					res, err := conn.QueryWithLimit(ctx, plan.Limit, plan.SQL, plan.Args...)
					if err != nil {
						t.Fatalf("execute clickhouse legacy %q: %v\nSQL: %s", q.source, err, plan.SQL)
					}
					if len(res.Rows) < q.wantRows {
						t.Fatalf("clickhouse legacy %q returned %d rows, want >= %d", q.source, len(res.Rows), q.wantRows)
					}
					assertEquivalent(t, "clickhouse(legacy)", q.name, res)
				})
			}
		})
	})
}
