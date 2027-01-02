package main

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	_ "github.com/marcboeker/go-duckdb"
)

func TestCollectorDefaultsMatchHighThroughputSettings(t *testing.T) {
	fc, err := defaultFileConfig()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if fc.DuckDB.MaxOpenConns != 4 || fc.DuckDB.MaxIdleConns != 4 {
		t.Fatalf("expected default pool 4/4, got %d/%d", fc.DuckDB.MaxOpenConns, fc.DuckDB.MaxIdleConns)
	}
	if fc.DuckDB.BatchSize != 128 {
		t.Fatalf("expected default batch_size 128, got %d", fc.DuckDB.BatchSize)
	}
	if fc.DuckDB.FlushInterval != 100*time.Millisecond {
		t.Fatalf("expected default flush_interval 100ms, got %s", fc.DuckDB.FlushInterval)
	}
	if !fc.DuckDB.WriterLoop {
		t.Fatalf("expected default writer_loop true")
	}
	if fc.DuckDB.UseAppender {
		t.Fatalf("expected default use_appender false")
	}
}

func TestCollectorValidationRejectsUseAppenderWithSingleConn(t *testing.T) {
	fc := validFileConfig()
	fc.DuckDB.UseAppender = true
	fc.DuckDB.MaxOpenConns = 1
	fc.DuckDB.MaxIdleConns = 1

	if err := validateFileConfig(fc); err == nil || !strings.Contains(err.Error(), "max_open_conns") {
		t.Fatalf("expected max_open_conns validation error when use_appender is true, got: %v", err)
	}

	fc.DuckDB.MaxOpenConns = 2
	if err := validateFileConfig(fc); err != nil {
		t.Fatalf("expected max_open_conns=2 with use_appender=true to pass, got: %v", err)
	}
}

func TestCollectorDuckDBOptionsPropagateFromYAMLEnvFlagsToPrimaryAndFanout(t *testing.T) {
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "test-storage-key")

	cfgPath := filepath.Join(t.TempDir(), "collector.yaml")
	yamlContent := `
duckdb:
  max_open_conns: 4
  max_idle_conns: 4
  use_appender: true
  write_timeout: 7s
  retry_attempts: 2
  retry_backoff: 75ms
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	// 1. YAML values propagate into primary and fanout duckdb.Config.
	cfgYAML, err := loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load yaml config: %v", err)
	}
	for _, sinkCfg := range []duckdb.Config{
		buildDuckDBSinkConfig(nil, cfgYAML, cfgYAML.duckDBTable, cfgYAML.duckDBRawColumn, cfgYAML.duckDBStoreRaw),
		buildDuckDBSinkConfig(nil, cfgYAML, "fanout_events", "raw", true),
	} {
		if !sinkCfg.UseAppender || sinkCfg.WriteTimeout != 7*time.Second || sinkCfg.RetryAttempts != 2 || sinkCfg.RetryBackoff != 75*time.Millisecond {
			t.Fatalf("YAML options did not propagate to duckdb.Config: %+v", sinkCfg)
		}
	}

	// 2. Env vars override YAML.
	t.Setenv("DUCKDB_USE_APPENDER", "false")
	t.Setenv("DUCKDB_WRITE_TIMEOUT", "9s")
	t.Setenv("DUCKDB_RETRY_ATTEMPTS", "4")
	t.Setenv("DUCKDB_RETRY_BACKOFF", "125ms")

	cfgEnv, err := loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load env config: %v", err)
	}
	for _, sinkCfg := range []duckdb.Config{
		buildDuckDBSinkConfig(nil, cfgEnv, cfgEnv.duckDBTable, cfgEnv.duckDBRawColumn, cfgEnv.duckDBStoreRaw),
		buildDuckDBSinkConfig(nil, cfgEnv, "fanout_events", "raw", true),
	} {
		if sinkCfg.UseAppender || sinkCfg.WriteTimeout != 9*time.Second || sinkCfg.RetryAttempts != 4 || sinkCfg.RetryBackoff != 125*time.Millisecond {
			t.Fatalf("env options did not propagate to duckdb.Config: %+v", sinkCfg)
		}
	}

	// 3. CLI flags override env vars.
	cfgFlags, err := loadCollectorConfigFromArgs([]string{
		"-c", cfgPath,
		"--use-appender=true",
		"--write-timeout=15s",
		"--retry-attempts=6",
		"--retry-backoff=250ms",
	})
	if err != nil {
		t.Fatalf("load flag config: %v", err)
	}
	for _, sinkCfg := range []duckdb.Config{
		buildDuckDBSinkConfig(nil, cfgFlags, cfgFlags.duckDBTable, cfgFlags.duckDBRawColumn, cfgFlags.duckDBStoreRaw),
		buildDuckDBSinkConfig(nil, cfgFlags, "fanout_events", "raw", true),
	} {
		if !sinkCfg.UseAppender || sinkCfg.WriteTimeout != 15*time.Second || sinkCfg.RetryAttempts != 6 || sinkCfg.RetryBackoff != 250*time.Millisecond {
			t.Fatalf("flag options did not propagate to duckdb.Config: %+v", sinkCfg)
		}
	}
	fanoutCfg := collectorFanoutRuntimeConfig(cfgFlags)
	if !fanoutCfg.DuckDBUseAppender || fanoutCfg.DuckDBWriteTimeout != 15*time.Second || fanoutCfg.DuckDBRetryAttempts != 6 || fanoutCfg.DuckDBRetryBackoff != 250*time.Millisecond {
		t.Fatalf("flag options did not propagate to collectorFanoutRuntimeConfig: %+v", fanoutCfg)
	}
}

func TestEnsureSchemaContextSortedColumnsAndBaselineIndexes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "schema.duckdb")
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	cfg := collectorConfig{
		duckDBTable:     "events",
		duckDBRawColumn: "raw",
		duckDBStoreRaw:  true,
		duckDBSchema: map[string]string{
			"timestamp":  "timestamp",
			"service":    "service",
			"event_id":   "event_id",
			"trace_id":   "trace_id",
			"zeta_field": "zeta",
			"alpha":      "alpha",
		},
		duckDBColumnTypes: map[string]string{
			"timestamp": "TIMESTAMP",
		},
	}

	if err := ensureSchemaContext(context.Background(), db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}
	// Verify idempotency on repeated invocation.
	if err := ensureSchemaContext(context.Background(), db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext second call: %v", err)
	}

	rows, err := db.Query(`SELECT column_name FROM information_schema.columns WHERE table_name = 'events' ORDER BY ordinal_position ASC`)
	if err != nil {
		t.Fatalf("query columns: %v", err)
	}
	defer rows.Close()

	var gotCols []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			t.Fatalf("scan column: %v", err)
		}
		gotCols = append(gotCols, col)
	}

	withOwnership := withOwnershipProjections(cfg)
	wantCols := append(duckdb.SortedSchemaColumns(withOwnership.duckDBSchema), "raw")
	if !slices.Equal(gotCols, wantCols) {
		t.Fatalf("column order mismatch:\nwant: %v\ngot:  %v", wantCols, gotCols)
	}

	idxRows, err := db.Query(`SELECT index_name FROM duckdb_indexes() WHERE table_name = 'events'`)
	if err != nil {
		t.Fatalf("query duckdb_indexes: %v", err)
	}
	defer idxRows.Close()

	indexes := map[string]bool{}
	for idxRows.Next() {
		var name string
		if err := idxRows.Scan(&name); err != nil {
			t.Fatalf("scan index: %v", err)
		}
		indexes[name] = true
	}
	for _, wantIdx := range []string{
		"idx_events_collector_environment_timestamp",
		"idx_events_timestamp",
		"idx_events_service",
		"idx_events_event_id",
		"idx_events_trace_id",
	} {
		if !indexes[wantIdx] {
			t.Fatalf("expected index %q to exist, got indexes: %v", wantIdx, indexes)
		}
	}
	if indexes["idx_events_user_id"] {
		t.Fatalf("unexpected index idx_events_user_id when user_id column is absent: %v", indexes)
	}
}

func TestEnsureSchemaContextSkipsIndexesWhenTargetColumnsMissing(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "minimal.duckdb")
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	cfg := collectorConfig{
		duckDBTable:     "events",
		duckDBRawColumn: "raw",
		duckDBStoreRaw:  true,
		duckDBSchema: map[string]string{
			"service": "service",
		},
	}

	if err := ensureSchemaContext(context.Background(), db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}

	idxRows, err := db.Query(`SELECT index_name FROM duckdb_indexes() WHERE table_name = 'events'`)
	if err != nil {
		t.Fatalf("query duckdb_indexes: %v", err)
	}
	defer idxRows.Close()

	indexes := map[string]bool{}
	for idxRows.Next() {
		var name string
		if err := idxRows.Scan(&name); err != nil {
			t.Fatalf("scan index: %v", err)
		}
		indexes[name] = true
	}
	if !indexes["idx_events_service"] {
		t.Fatalf("expected idx_events_service to exist, got %v", indexes)
	}
	for _, absent := range []string{
		"idx_events_collector_environment_timestamp",
		"idx_events_timestamp",
		"idx_events_event_id",
		"idx_events_trace_id",
	} {
		if indexes[absent] {
			t.Fatalf("unexpected index %q when target columns are absent: %v", absent, indexes)
		}
	}
}
