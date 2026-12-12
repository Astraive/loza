package main

import (
	"reflect"
	"testing"

	"github.com/astraive/loza/collector/internal/fanout"
)

// Regression test for MASS-0102: a connection marked enabled: false must not
// supply path/DSN/hosts or credentials to a fanout output that references it.
func TestApplyFanoutConnectionRejectsDisabledConnection(t *testing.T) {
	tests := []struct {
		name       string
		connection databaseConnectionConfig
		output     fanout.Output
	}{
		{
			name: "duckdb",
			connection: databaseConnectionConfig{
				name: "disabled", backend: fanout.SinkDuckDB, enabled: false,
				path: "/disabled.duckdb", table: "events", rawColumn: "raw", storeRaw: true,
			},
			output: fanout.Output{Name: "out", Connection: "disabled", SinkType: fanout.SinkDuckDB},
		},
		{
			name: "postgres",
			connection: databaseConnectionConfig{
				name: "disabled", backend: fanout.SinkPostgres, enabled: false,
				host: "db.internal", port: 5432, database: "events", username: "user", password: "secret",
				table: "events", rawColumn: "raw", storeRaw: true,
			},
			output: fanout.Output{Name: "out", Connection: "disabled", SinkType: fanout.SinkPostgres},
		},
		{
			name: "clickhouse",
			connection: databaseConnectionConfig{
				name: "disabled", backend: fanout.SinkClickHouse, enabled: false,
				hosts: []string{"ch.internal:9000"}, database: "events", username: "user", password: "secret",
				table: "events", rawColumn: "raw", storeRaw: true,
			},
			output: fanout.Output{Name: "out", Connection: "disabled", SinkType: fanout.SinkClickHouse},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := collectorConfig{databaseConnections: []databaseConnectionConfig{tt.connection}}
			output := tt.output
			before := output

			err := applyFanoutConnection(&output, cfg)
			if err == nil {
				t.Fatalf("expected an error for disabled %s connection, got nil", tt.name)
			}
			if !reflect.DeepEqual(output, before) {
				t.Fatalf("disabled %s connection was applied to output: before=%+v after=%+v", tt.name, before, output)
			}
		})
	}
}

func TestApplyFanoutConnectionAppliesEnabledConnection(t *testing.T) {
	cfg := collectorConfig{databaseConnections: []databaseConnectionConfig{{
		name: "active", backend: fanout.SinkDuckDB, enabled: true,
		path: "/active.duckdb", table: "events", rawColumn: "raw", storeRaw: true,
	}}}
	output := fanout.Output{Name: "out", Connection: "active", SinkType: fanout.SinkDuckDB}

	if err := applyFanoutConnection(&output, cfg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if output.DuckDBPath != "/active.duckdb" || output.DuckDBTable != "events" || output.DuckDBRawColumn != "raw" {
		t.Fatalf("enabled connection fields were not applied: %+v", output)
	}
	if output.DuckDBStoreRaw == nil || !*output.DuckDBStoreRaw {
		t.Fatalf("enabled connection store_raw was not applied: %+v", output)
	}
}

func TestApplyFanoutConnectionSkipsDisabledAndFindsEnabled(t *testing.T) {
	cfg := collectorConfig{databaseConnections: []databaseConnectionConfig{
		{name: "disabled", backend: fanout.SinkDuckDB, enabled: false, path: "/disabled.duckdb"},
		{name: "active", backend: fanout.SinkDuckDB, enabled: true, path: "/active.duckdb"},
	}}
	output := fanout.Output{Name: "out", Connection: "active"}

	if err := applyFanoutConnection(&output, cfg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if output.DuckDBPath != "/active.duckdb" {
		t.Fatalf("expected enabled connection path, got %q", output.DuckDBPath)
	}
}
