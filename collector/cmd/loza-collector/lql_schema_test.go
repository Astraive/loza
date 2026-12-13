package main

import (
	"strings"
	"testing"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
)

func TestDefaultTableForBackend(t *testing.T) {
	tests := []struct {
		backend string
		want    string
	}{
		{backend: "postgres", want: "loza_events"},
		{backend: "postgresql", want: "loza_events"},
		{backend: "clickhouse", want: "loza_events"},
		{backend: "duckdb", want: "events"},
		{backend: "", want: "events"},
	}
	for _, tt := range tests {
		if got := defaultTableForBackend(tt.backend); got != tt.want {
			t.Errorf("defaultTableForBackend(%q) = %q, want %q", tt.backend, got, tt.want)
		}
	}
}

func TestDatabaseConnectionsFromFileDefaultsTableByBackend(t *testing.T) {
	conns := databaseConnectionsFromFile([]collectorconfig.DatabaseConnectionConfig{
		{Name: "pg", Type: "postgres", Enabled: true},
		{Name: "ch", Type: "clickhouse", Enabled: true},
		{Name: "duck", Type: "duckdb", Enabled: true},
		{Name: "custom-pg", Type: "postgres", Table: "audit_events", Enabled: true},
	})
	want := map[string]string{
		"pg":        "loza_events",
		"ch":        "loza_events",
		"duck":      "events",
		"custom-pg": "audit_events",
	}
	for _, conn := range conns {
		if conn.table != want[conn.name] {
			t.Errorf("connection %q table = %q, want %q", conn.name, conn.table, want[conn.name])
		}
	}
}

func TestBuildConnectionLQLSchemaDefaultsAndProjections(t *testing.T) {
	t.Run("default postgres uses loza_events with raw storage", func(t *testing.T) {
		doc, err := buildConnectionLQLSchema("postgres", databaseConnectionConfig{backend: "postgres"})
		if err != nil {
			t.Fatalf("buildConnectionLQLSchema: %v", err)
		}
		if doc["schema_version"] != "v1" {
			t.Fatalf("schema_version = %v, want v1", doc["schema_version"])
		}
		events := doc["sources"].(map[string]any)["events"].(map[string]any)
		if events["physical"] != "loza_events" {
			t.Fatalf("physical = %v, want loza_events", events["physical"])
		}
		fields := events["fields"].([]map[string]any)
		if len(fields) != len(canonicalLQLV1Fields) {
			t.Fatalf("field count = %d, want %d", len(fields), len(canonicalLQLV1Fields))
		}
		for _, field := range fields {
			physical := field["physical"].(map[string]any)
			if field["name"] == "timestamp" {
				if physical["storage"] != "projection" || physical["column"] != "ts" {
					t.Fatalf("field timestamp has physical=%v, want ts/projection", physical)
				}
				continue
			}
			if physical["storage"] != "raw" || physical["column"] != "raw" {
				t.Fatalf("field %v has physical=%v, want raw/raw", field["name"], physical)
			}
		}
	})

	t.Run("custom table rawColumn and projected columns", func(t *testing.T) {
		doc, err := buildConnectionLQLSchema("clickhouse", databaseConnectionConfig{
			backend:   "clickhouse",
			table:     "custom_events",
			rawColumn: "payload",
			schema: map[string]string{
				"lvl":        "level",
				"event_name": "event",
				"tenant_col": "custom_tenant",
			},
			columnTypes: map[string]string{
				"custom_tenant": "VARCHAR",
			},
		})
		if err != nil {
			t.Fatalf("buildConnectionLQLSchema: %v", err)
		}
		events := doc["sources"].(map[string]any)["events"].(map[string]any)
		if events["physical"] != "custom_events" {
			t.Fatalf("physical = %v, want custom_events", events["physical"])
		}
		byName := make(map[string]map[string]any)
		for _, field := range events["fields"].([]map[string]any) {
			byName[field["name"].(string)] = field
		}
		checkPhysical := func(fieldName, wantCol, wantStorage string) {
			t.Helper()
			field, ok := byName[fieldName]
			if !ok {
				t.Fatalf("missing field %q", fieldName)
			}
			phys := field["physical"].(map[string]any)
			if phys["column"] != wantCol || phys["storage"] != wantStorage {
				t.Fatalf("field %q physical = %v, want column=%q storage=%q", fieldName, phys, wantCol, wantStorage)
			}
		}
		checkPhysical("level", "lvl", "projection")
		checkPhysical("event", "event_name", "projection")
		checkPhysical("custom_tenant", "tenant_col", "projection")
		checkPhysical("service", "payload", "raw")
		checkPhysical("collector", "payload", "raw")
		if byName["custom_tenant"]["field_type"] != "string" {
			t.Fatalf("custom_tenant field_type = %v, want string", byName["custom_tenant"]["field_type"])
		}
	})
}

func TestBuildConnectionLQLSchemaRejectsUnsafeIdentifiers(t *testing.T) {
	longIdent := strings.Repeat("a", lqlMaxSchemaNameLen+1)
	cases := []struct {
		name string
		cfg  databaseConnectionConfig
	}{
		{name: "unsafe table semicolon", cfg: databaseConnectionConfig{table: "events; DROP TABLE users"}},
		{name: "unsafe table quote", cfg: databaseConnectionConfig{table: "events'bad"}},
		{name: "unsafe table too long", cfg: databaseConnectionConfig{table: longIdent}},
		{name: "unsafe raw column", cfg: databaseConnectionConfig{table: "loza_events", rawColumn: "raw; --"}},
		{name: "unsafe raw column dot", cfg: databaseConnectionConfig{table: "loza_events", rawColumn: "a.b"}},
		{name: "unsafe projected column", cfg: databaseConnectionConfig{table: "loza_events", schema: map[string]string{"bad col": "level"}}},
		{name: "unsafe projected field", cfg: databaseConnectionConfig{table: "loza_events", schema: map[string]string{"lvl": "level;drop"}}},
		{name: "empty projected field", cfg: databaseConnectionConfig{table: "loza_events", schema: map[string]string{"lvl": ""}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildConnectionLQLSchema("postgres", tc.cfg); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
