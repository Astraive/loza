package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	_ "github.com/marcboeker/go-duckdb"
)

func TestWorkerDefaultsMatchHighThroughputSettings(t *testing.T) {
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "test-storage-key")
	fc, err := collectorconfig.LoadDefaults()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if fc.DuckDB.MaxOpenConns != 4 || fc.DuckDB.MaxIdleConns != 4 {
		t.Fatalf("expected default pool 4/4, got %d/%d", fc.DuckDB.MaxOpenConns, fc.DuckDB.MaxIdleConns)
	}
	if fc.DuckDB.BatchSize != 2048 {
		t.Fatalf("expected default batch_size 2048, got %d", fc.DuckDB.BatchSize)
	}
	if fc.DuckDB.FlushInterval != 100*time.Millisecond {
		t.Fatalf("expected default flush_interval 100ms, got %s", fc.DuckDB.FlushInterval)
	}
	if !fc.DuckDB.WriterLoop {
		t.Fatalf("expected default writer_loop true")
	}
	if !fc.DuckDB.UseAppender {
		t.Fatalf("expected default use_appender true")
	}

	cfgPath := filepath.Join(t.TempDir(), "empty.yaml")
	if err := os.WriteFile(cfgPath, []byte("{}\n"), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	cfgDefault, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load default worker config: %v", err)
	}
	if !cfgDefault.duckDBUseAppender || cfgDefault.duckDBMaxOpenConns != 4 || cfgDefault.duckDBBatchSize != 2048 {
		t.Fatalf("unexpected default worker duckdb config: useAppender=%v maxOpenConns=%d batchSize=%d",
			cfgDefault.duckDBUseAppender, cfgDefault.duckDBMaxOpenConns, cfgDefault.duckDBBatchSize)
	}

	cfgFlagFalse, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath, "--use-appender=false"})
	if err != nil {
		t.Fatalf("load flag opt-out worker config: %v", err)
	}
	if cfgFlagFalse.duckDBUseAppender {
		t.Fatalf("expected --use-appender=false to disable use_appender")
	}

	t.Setenv("DUCKDB_USE_APPENDER", "false")
	cfgEnvFalse, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load env opt-out worker config: %v", err)
	}
	if cfgEnvFalse.duckDBUseAppender {
		t.Fatalf("expected DUCKDB_USE_APPENDER=false to disable use_appender")
	}
}

func TestWorkerValidationRejectsUseAppenderWithSingleConn(t *testing.T) {
	fc, err := collectorconfig.LoadDefaults()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	fc.DuckDB.UseAppender = true
	fc.DuckDB.MaxOpenConns = 1

	if err := validateWorkerConfig(fc); err == nil || !strings.Contains(err.Error(), "max_open_conns") {
		t.Fatalf("expected max_open_conns validation error when use_appender is true, got: %v", err)
	}

	fc.DuckDB.MaxOpenConns = 2
	if err := validateWorkerConfig(fc); err != nil {
		t.Fatalf("expected max_open_conns=2 with use_appender=true to pass, got: %v", err)
	}
}

func TestWorkerDuckDBOptionsPropagateFromYAMLEnvFlagsToPrimaryAndFanout(t *testing.T) {
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "test-storage-key")

	cfgPath := filepath.Join(t.TempDir(), "worker.yaml")
	yamlContent := `
duckdb:
  max_open_conns: 4
  max_idle_conns: 4
  use_appender: true
  write_timeout: 8s
  retry_attempts: 3
  retry_backoff: 80ms
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	// 1. YAML values propagate into primary and fanout duckdb.Config.
	cfgYAML, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load yaml config: %v", err)
	}
	for _, sinkCfg := range []duckdb.Config{
		buildWorkerDuckDBSinkConfig(nil, cfgYAML, cfgYAML.duckDBTable, cfgYAML.duckDBRawColumn, cfgYAML.duckDBStoreRaw),
		buildWorkerDuckDBSinkConfig(nil, cfgYAML, "fanout_events", "raw", true),
	} {
		if !sinkCfg.UseAppender || sinkCfg.WriteTimeout != 8*time.Second || sinkCfg.RetryAttempts != 3 || sinkCfg.RetryBackoff != 80*time.Millisecond {
			t.Fatalf("YAML options did not propagate to worker duckdb.Config: %+v", sinkCfg)
		}
	}

	// 2. Env vars override YAML.
	t.Setenv("DUCKDB_USE_APPENDER", "false")
	t.Setenv("DUCKDB_WRITE_TIMEOUT", "11s")
	t.Setenv("DUCKDB_RETRY_ATTEMPTS", "5")
	t.Setenv("DUCKDB_RETRY_BACKOFF", "150ms")

	cfgEnv, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load env config: %v", err)
	}
	for _, sinkCfg := range []duckdb.Config{
		buildWorkerDuckDBSinkConfig(nil, cfgEnv, cfgEnv.duckDBTable, cfgEnv.duckDBRawColumn, cfgEnv.duckDBStoreRaw),
		buildWorkerDuckDBSinkConfig(nil, cfgEnv, "fanout_events", "raw", true),
	} {
		if sinkCfg.UseAppender || sinkCfg.WriteTimeout != 11*time.Second || sinkCfg.RetryAttempts != 5 || sinkCfg.RetryBackoff != 150*time.Millisecond {
			t.Fatalf("env options did not propagate to worker duckdb.Config: %+v", sinkCfg)
		}
	}

	// 3. CLI flags override env vars.
	cfgFlags, err := loadWorkerConfigFromArgs([]string{
		"-c", cfgPath,
		"--use-appender=true",
		"--write-timeout=16s",
		"--retry-attempts=7",
		"--retry-backoff=300ms",
	})
	if err != nil {
		t.Fatalf("load flag config: %v", err)
	}
	for _, sinkCfg := range []duckdb.Config{
		buildWorkerDuckDBSinkConfig(nil, cfgFlags, cfgFlags.duckDBTable, cfgFlags.duckDBRawColumn, cfgFlags.duckDBStoreRaw),
		buildWorkerDuckDBSinkConfig(nil, cfgFlags, "fanout_events", "raw", true),
	} {
		if !sinkCfg.UseAppender || sinkCfg.WriteTimeout != 16*time.Second || sinkCfg.RetryAttempts != 7 || sinkCfg.RetryBackoff != 300*time.Millisecond {
			t.Fatalf("flag options did not propagate to worker duckdb.Config: %+v", sinkCfg)
		}
	}
	fanoutCfg := workerFanoutRuntimeConfig(cfgFlags)
	if !fanoutCfg.DuckDBUseAppender || fanoutCfg.DuckDBWriteTimeout != 16*time.Second || fanoutCfg.DuckDBRetryAttempts != 7 || fanoutCfg.DuckDBRetryBackoff != 300*time.Millisecond {
		t.Fatalf("flag options did not propagate to workerFanoutRuntimeConfig: %+v", fanoutCfg)
	}
}

func TestWorkerEnsureSchemaSortedColumnsAndBaselineIndexes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "worker_schema.duckdb")
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	cfg := workerConfig{
		duckDBTable:     "events",
		duckDBRawColumn: "raw",
		duckDBStoreRaw:  true,
		duckDBSchema: map[string]string{
			"timestamp":  "timestamp",
			"service":    "service",
			"event_id":   "event_id",
			"zeta_field": "zeta",
			"alpha":      "alpha",
		},
		duckDBColumnTypes: map[string]string{
			"timestamp": "TIMESTAMP",
		},
	}

	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensureSchema: %v", err)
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

	wantCols := append(duckdb.SortedSchemaColumns(cfg.duckDBSchema), "raw")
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
	for _, wantIdx := range []string{"idx_events_timestamp", "idx_events_service", "idx_events_event_id"} {
		if !indexes[wantIdx] {
			t.Fatalf("expected index %q to exist, got indexes: %v", wantIdx, indexes)
		}
	}
}
