package storage

import (
	"context"
	"database/sql/driver"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSQLDialectRebind(t *testing.T) {
	tests := []struct {
		name         string
		query        string
		wantDuckDB   string
		wantPostgres string
	}{
		{
			name:         "no placeholders",
			query:        "SELECT DISTINCT service FROM events ORDER BY service",
			wantDuckDB:   "SELECT DISTINCT service FROM events ORDER BY service",
			wantPostgres: "SELECT DISTINCT service FROM events ORDER BY service",
		},
		{
			name:         "single placeholder",
			query:        "SELECT id FROM graph_nodes WHERE id = ?",
			wantDuckDB:   "SELECT id FROM graph_nodes WHERE id = ?",
			wantPostgres: "SELECT id FROM graph_nodes WHERE id = $1",
		},
		{
			name:         "multiple placeholders",
			query:        "INSERT INTO topology_aliases (id, alias, canonical) VALUES (?, ?, ?)",
			wantDuckDB:   "INSERT INTO topology_aliases (id, alias, canonical) VALUES (?, ?, ?)",
			wantPostgres: "INSERT INTO topology_aliases (id, alias, canonical) VALUES ($1, $2, $3)",
		},
		{
			name:         "dynamic WHERE clause",
			query:        "SELECT id FROM events WHERE service = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp",
			wantDuckDB:   "SELECT id FROM events WHERE service = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp",
			wantPostgres: "SELECT id FROM events WHERE service = $1 AND timestamp >= $2 AND timestamp <= $3 ORDER BY timestamp",
		},
		{
			name:         "string literal containing question mark is not mutated",
			query:        "SELECT id FROM events WHERE event = 'what?' AND service = ? AND note = 'it''s? really?' AND level = ?",
			wantDuckDB:   "SELECT id FROM events WHERE event = 'what?' AND service = ? AND note = 'it''s? really?' AND level = ?",
			wantPostgres: "SELECT id FROM events WHERE event = 'what?' AND service = $1 AND note = 'it''s? really?' AND level = $2",
		},
		{
			name:         "double quoted identifier containing question mark is not mutated",
			query:        `SELECT "col?" FROM events WHERE id = ?`,
			wantDuckDB:   `SELECT "col?" FROM events WHERE id = ?`,
			wantPostgres: `SELECT "col?" FROM events WHERE id = $1`,
		},
		{
			name:         "sql comments containing question marks are not mutated",
			query:        "SELECT id -- is this?\n/* or this? */ FROM events WHERE id = ?",
			wantDuckDB:   "SELECT id -- is this?\n/* or this? */ FROM events WHERE id = ?",
			wantPostgres: "SELECT id -- is this?\n/* or this? */ FROM events WHERE id = $1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := duckdbDialect.rebind(tc.query); got != tc.wantDuckDB {
				t.Errorf("duckdbDialect.rebind() =\n%s\nwant:\n%s", got, tc.wantDuckDB)
			}
			if got := postgresDialect.rebind(tc.query); got != tc.wantPostgres {
				t.Errorf("postgresDialect.rebind() =\n%s\nwant:\n%s", got, tc.wantPostgres)
			}
		})
	}
}

func TestSQLDialectBindIndexedParameters(t *testing.T) {
	ts := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name            string
		query           string
		args            []any
		wantDuckDBQuery string
		wantDuckDBArgs  []any
		wantPGQuery     string
		wantPGArgs      []any
	}{
		{
			name:            "repeated single parameter (GetHistory)",
			query:           "SELECT id FROM topology_aliases WHERE alias = ?1 OR canonical = ?1 ORDER BY valid_from",
			args:            []any{"gateway"},
			wantDuckDBQuery: "SELECT id FROM topology_aliases WHERE alias = ? OR canonical = ? ORDER BY valid_from",
			wantDuckDBArgs:  []any{"gateway", "gateway"},
			wantPGQuery:     "SELECT id FROM topology_aliases WHERE alias = $1 OR canonical = $1 ORDER BY valid_from",
			wantPGArgs:      []any{"gateway"},
		},
		{
			name:            "repeated second parameter (GetAlias)",
			query:           "SELECT id FROM topology_aliases WHERE alias = ?1 AND valid_from <= ?2 AND (valid_to IS NULL OR valid_to > ?2)",
			args:            []any{"api", ts},
			wantDuckDBQuery: "SELECT id FROM topology_aliases WHERE alias = ? AND valid_from <= ? AND (valid_to IS NULL OR valid_to > ?)",
			wantDuckDBArgs:  []any{"api", ts, ts},
			wantPGQuery:     "SELECT id FROM topology_aliases WHERE alias = $1 AND valid_from <= $2 AND (valid_to IS NULL OR valid_to > $2)",
			wantPGArgs:      []any{"api", ts},
		},
		{
			name:            "repeated parameter with optional dynamic filter (GetEdges)",
			query:           "SELECT id FROM graph_edges WHERE (from_node_id = ?1 OR to_node_id = ?1) AND type = ?2",
			args:            []any{"node-1", "calls"},
			wantDuckDBQuery: "SELECT id FROM graph_edges WHERE (from_node_id = ? OR to_node_id = ?) AND type = ?",
			wantDuckDBArgs:  []any{"node-1", "node-1", "calls"},
			wantPGQuery:     "SELECT id FROM graph_edges WHERE (from_node_id = $1 OR to_node_id = $1) AND type = $2",
			wantPGArgs:      []any{"node-1", "calls"},
		},
		{
			name:            "indexed placeholder inside string literal is preserved",
			query:           "SELECT '?1' FROM graph_edges WHERE from_node_id = ?1 OR to_node_id = ?1",
			args:            []any{"node-1"},
			wantDuckDBQuery: "SELECT '?1' FROM graph_edges WHERE from_node_id = ? OR to_node_id = ?",
			wantDuckDBArgs:  []any{"node-1", "node-1"},
			wantPGQuery:     "SELECT '?1' FROM graph_edges WHERE from_node_id = $1 OR to_node_id = $1",
			wantPGArgs:      []any{"node-1"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotDuckQ, gotDuckArgs := duckdbDialect.bind(tc.query, tc.args...)
			if gotDuckQ != tc.wantDuckDBQuery {
				t.Errorf("duckdb query = %q, want %q", gotDuckQ, tc.wantDuckDBQuery)
			}
			if !reflect.DeepEqual(gotDuckArgs, tc.wantDuckDBArgs) {
				t.Errorf("duckdb args = %#v, want %#v", gotDuckArgs, tc.wantDuckDBArgs)
			}

			gotPGQ, gotPGArgs := postgresDialect.bind(tc.query, tc.args...)
			if gotPGQ != tc.wantPGQuery {
				t.Errorf("postgres query = %q, want %q", gotPGQ, tc.wantPGQuery)
			}
			if !reflect.DeepEqual(gotPGArgs, tc.wantPGArgs) {
				t.Errorf("postgres args = %#v, want %#v", gotPGArgs, tc.wantPGArgs)
			}
		})
	}
}

func TestSQLDialectEventColumns(t *testing.T) {
	if strings.Contains(duckdbDialect.eventColumns(), `"user"`) {
		t.Errorf("duckdbDialect.eventColumns() should not quote user column: %s", duckdbDialect.eventColumns())
	}
	if !strings.Contains(duckdbDialect.eventColumns(), "http, user, tenant") {
		t.Errorf("duckdbDialect.eventColumns() missing unquoted user column: %s", duckdbDialect.eventColumns())
	}
	if !strings.Contains(postgresDialect.eventColumns(), `http, "user", tenant`) {
		t.Errorf("postgresDialect.eventColumns() missing quoted user column: %s", postgresDialect.eventColumns())
	}
}

func TestSharedStoresPlaceholderAndArgCountsAcrossDialects(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	t.Run("DuckDB expands repeated args and uses ? placeholders", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
				if strings.Contains(query, "FROM topology_aliases") {
					return scriptedPGResponse{
						columns: []string{"id", "alias", "canonical", "valid_from", "valid_to", "created_at"},
						rows:    [][]driver.Value{{"a-1", "api", "gateway", now, nil, now}},
					}
				}
				return scriptedPGResponse{
					columns: []string{"id", "from_node_id", "to_node_id", "type", "weight", "attributes", "created_at"},
				}
			},
		}
		db := newFakePGDB(t, handler)

		if _, err := (&DuckDBTopologyStore{db: db}).GetAlias(ctx, "api", now.Format(time.RFC3339)); err != nil {
			t.Fatalf("DuckDBTopologyStore.GetAlias: %v", err)
		}
		if _, err := (&DuckDBTopologyStore{db: db}).GetHistory(ctx, "gateway"); err != nil {
			t.Fatalf("DuckDBTopologyStore.GetHistory: %v", err)
		}
		if _, err := (&DuckDBGraphStore{db: db}).GetEdges(ctx, "node-1", "calls"); err != nil {
			t.Fatalf("DuckDBGraphStore.GetEdges: %v", err)
		}

		calls := handler.recordedCalls()
		if len(calls) != 3 {
			t.Fatalf("recorded %d SQL calls, want 3", len(calls))
		}
		wantArgCounts := []int{3, 2, 3}
		for i, want := range wantArgCounts {
			if strings.Contains(calls[i].query, "$1") {
				t.Errorf("call %d unexpectedly contains postgres placeholder: %s", i, calls[i].query)
			}
			if got := strings.Count(calls[i].query, "?"); got != want {
				t.Errorf("call %d has %d '?' placeholders, want %d: %s", i, got, want, calls[i].query)
			}
			if len(calls[i].args) != want {
				t.Errorf("call %d passed %d args, want %d", i, len(calls[i].args), want)
			}
		}
	})

	t.Run("Postgres reuses indexed placeholders and matches arg counts", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
				return scriptedPGResponse{
					columns: []string{"id", "from_node_id", "to_node_id", "type", "weight", "attributes", "created_at"},
				}
			},
		}
		db := newFakePGDB(t, handler)

		if _, err := (&PostgresGraphStore{db: db}).GetEdges(ctx, "node-1", "calls"); err != nil {
			t.Fatalf("PostgresGraphStore.GetEdges: %v", err)
		}
		if _, err := (&PostgresEventStore{db: db}).FindByService(ctx, "checkout", "2026-05-01T00:00:00Z", "2026-05-02T00:00:00Z"); err != nil {
			t.Fatalf("PostgresEventStore.FindByService: %v", err)
		}

		calls := handler.recordedCalls()
		if len(calls) != 2 {
			t.Fatalf("recorded %d SQL calls, want 2", len(calls))
		}
		if strings.Contains(calls[0].query, "?") {
			t.Errorf("PostgresGraphStore.GetEdges contains '?': %s", calls[0].query)
		}
		if len(calls[0].args) != 2 {
			t.Errorf("PostgresGraphStore.GetEdges passed %d args, want 2 ($1, $2)", len(calls[0].args))
		}
		if !strings.Contains(calls[1].query, "WHERE service = $1 AND timestamp >= $2 AND timestamp <= $3") {
			t.Errorf("PostgresEventStore.FindByService unexpected query: %s", calls[1].query)
		}
		if len(calls[1].args) != 3 {
			t.Errorf("PostgresEventStore.FindByService passed %d args, want 3", len(calls[1].args))
		}
	})
}
