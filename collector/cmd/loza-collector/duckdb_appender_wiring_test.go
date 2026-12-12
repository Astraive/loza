package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/fanout"
)

func TestPrimaryDuckDBConfigPassesUseAppender(t *testing.T) {
	for _, want := range []bool{false, true} {
		cfg := testCollectorConfig()
		cfg.duckDBUseAppender = want
		got := primaryDuckDBConfig(nil, cfg)
		if got.UseAppender != want {
			t.Fatalf("primaryDuckDBConfig UseAppender=%v, want %v", got.UseAppender, want)
		}
	}
}

func TestCollectorFanoutDuckDBSinkPassesUseAppender(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.duckDBDriver = "duckdb"
	cfg.duckDBTable = "loza_events"
	cfg.duckDBRawColumn = "raw"
	cfg.duckDBStoreRaw = true
	cfg.duckDBBatchSize = 2
	cfg.duckDBFlushInterval = 20 * time.Millisecond
	cfg.duckDBWriterLoop = true
	cfg.duckDBUseAppender = true
	cfg.storageEncryptionKey = "test-collector-fanout-key"
	cfg.duckDBSchema = map[string]string{
		"z_field": "z",
		"a_field": "a",
	}

	outPath := filepath.Join(t.TempDir(), "fanout.duckdb")
	sink, db, err := fanout.NewDuckDBSink(collectorFanoutRuntimeConfig(cfg), fanout.Output{
		Name:       "duckdb-secondary",
		DuckDBPath: outPath,
	})
	if err != nil {
		t.Fatalf("fanout.NewDuckDBSink: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	if err := sink.WriteEvent(ctx, []byte(`{"a":"alpha","z":"omega"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}
	if err := sink.Close(ctx); err != nil {
		t.Fatalf("close sink: %v", err)
	}

	var aVal, zVal string
	if err := db.QueryRowContext(ctx, `SELECT a_field, z_field FROM loza_events`).Scan(&aVal, &zVal); err != nil {
		t.Fatalf("query fanout row: %v", err)
	}
	if aVal != "alpha" || zVal != "omega" {
		t.Fatalf("got (a_field=%q, z_field=%q), want (alpha, omega)", aVal, zVal)
	}
}

func TestEnsureSchemaContextDeterministicColumnOrder(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "schema_order.duckdb")
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()

	cfg := testCollectorConfig()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	cfg.duckDBStoreRaw = true
	cfg.duckDBSchema = map[string]string{
		"z_col": "z",
		"a_col": "a",
		"m_col": "m",
	}

	if err := ensureSchemaContext(context.Background(), db, cfg); err != nil {
		t.Fatalf("ensureSchemaContext: %v", err)
	}

	rows, err := db.Query(`SELECT column_name FROM information_schema.columns WHERE table_name = 'events' ORDER BY ordinal_position`)
	if err != nil {
		t.Fatalf("query columns: %v", err)
	}
	defer rows.Close()

	var cols []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			t.Fatalf("scan column: %v", err)
		}
		cols = append(cols, col)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}

	// withOwnershipProjections adds org_id and project_id when not already present;
	// verify all non-raw columns are sorted alphabetically and raw is last.
	if len(cols) < 4 {
		t.Fatalf("expected at least 4 columns, got %v", cols)
	}
	if cols[len(cols)-1] != "raw" {
		t.Fatalf("expected raw column last, got %v", cols)
	}
	nonRaw := cols[:len(cols)-1]
	if !slices.IsSorted(nonRaw) {
		t.Fatalf("expected schema columns in sorted order, got %v", nonRaw)
	}
}
