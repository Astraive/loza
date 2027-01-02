package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
)

var fakePGDriverSeq atomic.Int64

type recordedSQLCall struct {
	op    string
	query string
	args  []driver.Value
}

type scriptedPGResponse struct {
	columns  []string
	rows     [][]driver.Value
	queryErr error
	tailErr  error
	closed   *atomic.Int32
}

type fakePGHandler struct {
	mu      sync.Mutex
	calls   []recordedSQLCall
	onQuery func(query string, args []driver.Value) scriptedPGResponse
	onExec  func(query string, args []driver.Value) error
}

func (h *fakePGHandler) record(op, query string, args []driver.Value) {
	h.mu.Lock()
	defer h.mu.Unlock()
	copied := make([]driver.Value, len(args))
	copy(copied, args)
	h.calls = append(h.calls, recordedSQLCall{op: op, query: query, args: copied})
}

func (h *fakePGHandler) recordedCalls() []recordedSQLCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]recordedSQLCall, len(h.calls))
	copy(out, h.calls)
	return out
}

func newFakePGDB(t *testing.T, handler *fakePGHandler) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("loza-fake-pg-%d", fakePGDriverSeq.Add(1))
	sql.Register(name, fakePGDriver{handler: handler})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type fakePGDriver struct{ handler *fakePGHandler }

func (d fakePGDriver) Open(string) (driver.Conn, error) {
	return fakePGConn(d), nil
}

type fakePGConn struct{ handler *fakePGHandler }

func (c fakePGConn) Prepare(query string) (driver.Stmt, error) {
	return fakePGStmt{handler: c.handler, query: query}, nil
}
func (c fakePGConn) Close() error              { return nil }
func (c fakePGConn) Begin() (driver.Tx, error) { return fakePGTx{}, nil }

type fakePGTx struct{}

func (fakePGTx) Commit() error   { return nil }
func (fakePGTx) Rollback() error { return nil }

type fakePGStmt struct {
	handler *fakePGHandler
	query   string
}

func (s fakePGStmt) Close() error  { return nil }
func (s fakePGStmt) NumInput() int { return -1 }

func (s fakePGStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.handler.record("exec", s.query, args)
	if s.handler.onExec != nil {
		if err := s.handler.onExec(s.query, args); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(1), nil
}

func (s fakePGStmt) Query(args []driver.Value) (driver.Rows, error) {
	s.handler.record("query", s.query, args)
	if s.handler.onQuery == nil {
		return &fakePGRows{}, nil
	}
	resp := s.handler.onQuery(s.query, args)
	if resp.queryErr != nil {
		return nil, resp.queryErr
	}
	return &fakePGRows{
		columns: resp.columns,
		rows:    resp.rows,
		tailErr: resp.tailErr,
		closed:  resp.closed,
	}, nil
}

type fakePGRows struct {
	columns []string
	rows    [][]driver.Value
	idx     int
	tailErr error
	closed  *atomic.Int32
}

func (r *fakePGRows) Columns() []string { return r.columns }
func (r *fakePGRows) Close() error {
	if r.closed != nil {
		r.closed.Add(1)
	}
	return nil
}
func (r *fakePGRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		if r.tailErr != nil {
			return r.tailErr
		}
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func TestPostgresEventStoreSaveAndSaveBatchQuoteUserColumn(t *testing.T) {
	handler := &fakePGHandler{}
	db := newFakePGDB(t, handler)
	store := &PostgresEventStore{db: db}

	evt := &models.Event{
		ID:        "evt-1",
		EventID:   "event-1",
		Timestamp: time.Now().UTC(),
		Service:   "checkout",
		Event:     "order.placed",
	}

	if err := store.Save(context.Background(), evt, nil); err != nil {
		t.Fatalf("Save() error: %v", err)
	}
	if err := store.SaveBatch(context.Background(), []*models.Event{evt}, nil); err != nil {
		t.Fatalf("SaveBatch() error: %v", err)
	}

	calls := handler.recordedCalls()
	if len(calls) != 2 {
		t.Fatalf("recorded %d SQL calls, want 2", len(calls))
	}
	for i, c := range calls {
		if !strings.Contains(c.query, `http, "user", tenant`) {
			t.Errorf("call %d query does not quote reserved user column: %s", i, c.query)
		}
		if strings.Contains(c.query, `http, user, tenant`) {
			t.Errorf("call %d query still contains unquoted user column: %s", i, c.query)
		}
	}
}

func TestPostgresEventStoreListLifecycleSummariesUsesJSONBArrayLength(t *testing.T) {
	handler := &fakePGHandler{
		onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
			if strings.HasPrefix(query, "SELECT COUNT(*)") {
				return scriptedPGResponse{
					columns: []string{"count"},
					rows:    [][]driver.Value{{int64(1)}},
				}
			}
			return scriptedPGResponse{
				columns: []string{
					"id", "event", "service", "outcome", "duration_ms",
					"cp_count", "pr_count", "gr_count", "ti_count", "li_count", "trace_id",
				},
				rows: [][]driver.Value{{
					"evt-1", "order.placed", "checkout", "success", float64(42.5),
					int64(2), int64(1), int64(0), int64(1), int64(3), "trace-1",
				}},
			}
		},
	}
	db := newFakePGDB(t, handler)
	store := &PostgresEventStore{db: db}

	summaries, total, err := store.ListLifecycleSummaries(context.Background(), &LifecycleFilter{Service: "checkout"})
	if err != nil {
		t.Fatalf("ListLifecycleSummaries() error: %v", err)
	}
	if total != 1 || len(summaries) != 1 {
		t.Fatalf("got total=%d len=%d, want 1 and 1", total, len(summaries))
	}

	calls := handler.recordedCalls()
	if len(calls) != 2 {
		t.Fatalf("recorded %d SQL calls, want 2", len(calls))
	}
	selectQuery := calls[1].query
	if strings.Contains(selectQuery, "json_array_length(") {
		t.Errorf("query uses json_array_length instead of jsonb_array_length: %s", selectQuery)
	}
	if got := strings.Count(selectQuery, "jsonb_array_length("); got != 5 {
		t.Errorf("query contains %d jsonb_array_length calls, want 5: %s", got, selectQuery)
	}
}

func TestPostgresTopologyStoreArgumentCountsMatchPlaceholders(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	handler := &fakePGHandler{
		onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
			return scriptedPGResponse{
				columns: []string{"id", "alias", "canonical", "valid_from", "valid_to", "created_at"},
				rows:    [][]driver.Value{{"a-1", "api", "gateway", now, nil, now}},
			}
		},
	}
	db := newFakePGDB(t, handler)
	store := &PostgresTopologyStore{db: db}

	gotAlias, err := store.GetAlias(context.Background(), "api", now.Format(time.RFC3339))
	if err != nil {
		t.Fatalf("GetAlias() error: %v", err)
	}
	if gotAlias.Canonical != "gateway" {
		t.Fatalf("GetAlias() canonical = %q, want %q", gotAlias.Canonical, "gateway")
	}

	history, err := store.GetHistory(context.Background(), "gateway")
	if err != nil {
		t.Fatalf("GetHistory() error: %v", err)
	}
	if len(history) != 1 {
		t.Fatalf("GetHistory() len = %d, want 1", len(history))
	}

	calls := handler.recordedCalls()
	if len(calls) != 2 {
		t.Fatalf("recorded %d SQL calls, want 2", len(calls))
	}
	if len(calls[0].args) != 2 {
		t.Errorf("GetAlias passed %d args (%v), want 2 ($1, $2)", len(calls[0].args), calls[0].args)
	}
	if len(calls[1].args) != 1 {
		t.Errorf("GetHistory passed %d args (%v), want 1 ($1)", len(calls[1].args), calls[1].args)
	}
}

func TestPostgresRemediationStoreListBySignatureScansDecimalAndNullAvg(t *testing.T) {
	handler := &fakePGHandler{
		onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
			return scriptedPGResponse{
				columns: []string{"action", "total", "successful", "avg_time"},
				rows: [][]driver.Value{
					{"restart_pod", int64(4), int64(3), []byte("12.6000000000000000")},
					{"scale_out", int64(2), int64(2), float64(7.4)},
					{"drain_node", int64(1), int64(0), nil},
				},
			}
		},
	}
	db := newFakePGDB(t, handler)
	store := &PostgresRemediationStore{db: db}

	stats, err := store.ListBySignature(context.Background(), "sig-1", 10)
	if err != nil {
		t.Fatalf("ListBySignature() error: %v", err)
	}
	if len(stats) != 3 {
		t.Fatalf("ListBySignature() len = %d, want 3", len(stats))
	}
	if stats[0].AvgTimeToResolve != 13 {
		t.Errorf("stats[0].AvgTimeToResolve = %d, want 13", stats[0].AvgTimeToResolve)
	}
	if stats[1].AvgTimeToResolve != 7 {
		t.Errorf("stats[1].AvgTimeToResolve = %d, want 7", stats[1].AvgTimeToResolve)
	}
	if stats[2].AvgTimeToResolve != 0 {
		t.Errorf("stats[2].AvgTimeToResolve = %d, want 0 for NULL avg", stats[2].AvgTimeToResolve)
	}
}

func TestPostgresSingleRowLookupsMapErrNoRowsToErrNotFound(t *testing.T) {
	ctx := context.Background()

	t.Run("no rows maps to ErrNotFound", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
				return scriptedPGResponse{columns: []string{"id"}}
			},
		}
		db := newFakePGDB(t, handler)

		if _, err := (&PostgresGraphStore{db: db}).GetNode(ctx, "missing-node"); !errors.Is(err, ErrNotFound) {
			t.Errorf("GetNode() error = %v, want ErrNotFound", err)
		}
		if _, err := (&PostgresIncidentStore{db: db}).Get(ctx, "missing-inc"); !errors.Is(err, ErrNotFound) {
			t.Errorf("IncidentStore.Get() error = %v, want ErrNotFound", err)
		}
		if _, err := (&PostgresIncidentStore{db: db}).GetBySignature(ctx, "missing-sig"); !errors.Is(err, ErrNotFound) {
			t.Errorf("IncidentStore.GetBySignature() error = %v, want ErrNotFound", err)
		}
		if _, err := (&PostgresSignatureStore{db: db}).Get(ctx, "missing-sig"); !errors.Is(err, ErrNotFound) {
			t.Errorf("SignatureStore.Get() error = %v, want ErrNotFound", err)
		}
	})

	t.Run("db error is not masked as ErrNotFound", func(t *testing.T) {
		dbErr := errors.New("connection reset by peer")
		handler := &fakePGHandler{
			onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
				return scriptedPGResponse{queryErr: dbErr}
			},
		}
		db := newFakePGDB(t, handler)

		checks := []struct {
			name string
			call func() error
		}{
			{"GetNode", func() error { _, err := (&PostgresGraphStore{db: db}).GetNode(ctx, "n"); return err }},
			{"Incident.Get", func() error { _, err := (&PostgresIncidentStore{db: db}).Get(ctx, "i"); return err }},
			{"Incident.GetBySignature", func() error { _, err := (&PostgresIncidentStore{db: db}).GetBySignature(ctx, "s"); return err }},
			{"Signature.Get", func() error { _, err := (&PostgresSignatureStore{db: db}).Get(ctx, "s"); return err }},
		}
		for _, tc := range checks {
			err := tc.call()
			if !errors.Is(err, dbErr) {
				t.Errorf("%s error = %v, want %v", tc.name, err, dbErr)
			}
			if errors.Is(err, ErrNotFound) {
				t.Errorf("%s erroneously wrapped ErrNotFound for db error: %v", tc.name, err)
			}
		}
	})
}

func TestPostgresGraphStoreTraverseCleanupAndErrorPropagation(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	nodeCols := []string{"id", "type", "label", "attributes", "created_at", "updated_at"}
	edgeCols := []string{"id", "from_node_id", "to_node_id", "type", "weight", "attributes", "created_at"}

	t.Run("skips dangling edge target on ErrNotFound", func(t *testing.T) {
		var edgeClosed atomic.Int32
		handler := &fakePGHandler{
			onQuery: func(query string, args []driver.Value) scriptedPGResponse {
				if strings.Contains(query, "FROM graph_nodes") {
					if args[0] == "n1" {
						return scriptedPGResponse{
							columns: nodeCols,
							rows:    [][]driver.Value{{"n1", "service", "api", []byte(`{}`), now, now}},
						}
					}
					return scriptedPGResponse{columns: nodeCols}
				}
				return scriptedPGResponse{
					columns: edgeCols,
					rows:    [][]driver.Value{{"e1", "n1", "dangling", "calls", float64(1), []byte(`{}`), now}},
					closed:  &edgeClosed,
				}
			},
		}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		view, err := store.Traverse(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
		if err != nil {
			t.Fatalf("Traverse() unexpected error: %v", err)
		}
		if len(view.Nodes) != 1 || view.Nodes[0].ID != "n1" {
			t.Fatalf("Traverse() nodes = %+v, want only n1", view.Nodes)
		}
		if len(view.Edges) != 1 || view.Edges[0].ToNodeID != "dangling" {
			t.Fatalf("Traverse() edges = %+v, want edge to dangling", view.Edges)
		}
		if edgeClosed.Load() != 1 {
			t.Errorf("edgeRows.Close() called %d times, want 1", edgeClosed.Load())
		}
	})

	t.Run("propagates GetNode database error", func(t *testing.T) {
		dbErr := errors.New("node query failed")
		handler := &fakePGHandler{
			onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
				return scriptedPGResponse{queryErr: dbErr}
			},
		}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		if _, err := store.Traverse(ctx, "n1", models.TraversalOptions{MaxDepth: 2}); !errors.Is(err, dbErr) {
			t.Fatalf("Traverse() error = %v, want %v", err, dbErr)
		}
	})

	t.Run("propagates edge QueryContext error", func(t *testing.T) {
		edgeQueryErr := errors.New("edge query failed")
		handler := &fakePGHandler{
			onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
				if strings.Contains(query, "FROM graph_nodes") {
					return scriptedPGResponse{
						columns: nodeCols,
						rows:    [][]driver.Value{{"n1", "service", "api", []byte(`{}`), now, now}},
					}
				}
				return scriptedPGResponse{queryErr: edgeQueryErr}
			},
		}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		if _, err := store.Traverse(ctx, "n1", models.TraversalOptions{MaxDepth: 2}); !errors.Is(err, edgeQueryErr) {
			t.Fatalf("Traverse() error = %v, want %v", err, edgeQueryErr)
		}
	})

	t.Run("closes edgeRows when edgeRows.Err fails", func(t *testing.T) {
		var edgeClosed atomic.Int32
		handler := &fakePGHandler{
			onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
				if strings.Contains(query, "FROM graph_nodes") {
					return scriptedPGResponse{
						columns: nodeCols,
						rows:    [][]driver.Value{{"n1", "service", "api", []byte(`{}`), now, now}},
					}
				}
				return scriptedPGResponse{
					columns: edgeCols,
					rows:    [][]driver.Value{{"e1", "n1", "n2", "calls", float64(1), []byte(`{}`), now}},
					tailErr: errIteration,
					closed:  &edgeClosed,
				}
			},
		}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		_, err := store.Traverse(ctx, "n1", models.TraversalOptions{MaxDepth: 2})
		if !errors.Is(err, errIteration) {
			t.Fatalf("Traverse() error = %v, want %v", err, errIteration)
		}
		if edgeClosed.Load() == 0 {
			t.Errorf("edgeRows.Close() was not called when edgeRows.Err() failed")
		}
	})
}

func TestPostgresEventStoreSaveAndSaveBatchUseOnConflictDoNothing(t *testing.T) {
	handler := &fakePGHandler{}
	db := newFakePGDB(t, handler)
	store := &PostgresEventStore{db: db}

	evt := &models.Event{
		ID:        "evt-idempotent",
		EventID:   "event-idempotent",
		Timestamp: time.Now().UTC(),
		Service:   "checkout",
		Event:     "order.placed",
	}

	if err := store.Save(context.Background(), evt, nil); err != nil {
		t.Fatalf("Save() error: %v", err)
	}
	if err := store.SaveBatch(context.Background(), []*models.Event{evt}, nil); err != nil {
		t.Fatalf("SaveBatch() error: %v", err)
	}

	calls := handler.recordedCalls()
	if len(calls) != 2 {
		t.Fatalf("recorded %d SQL calls, want 2", len(calls))
	}
	for i, c := range calls {
		if !strings.Contains(c.query, "ON CONFLICT (id) DO NOTHING") {
			t.Errorf("call %d query missing ON CONFLICT (id) DO NOTHING: %s", i, c.query)
		}
	}
}

func TestPostgresGraphStoreNodesExistEnsureNodeAndSaveNodeSQL(t *testing.T) {
	ctx := context.Background()
	errIter := errors.New("rows iteration failed")

	t.Run("NodesExist queries with ANY($1) and returns matching IDs", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
				return scriptedPGResponse{
					columns: []string{"id"},
					rows:    [][]driver.Value{{"evt-1"}, {"evt-3"}},
				}
			},
		}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		got, err := store.NodesExist(ctx, []string{"evt-1", "evt-2", "evt-3", "evt-1", ""})
		if err != nil {
			t.Fatalf("NodesExist() error: %v", err)
		}
		if !got["evt-1"] || got["evt-2"] || !got["evt-3"] {
			t.Fatalf("NodesExist() = %v, want evt-1=true, evt-2=false, evt-3=true", got)
		}
		calls := handler.recordedCalls()
		if len(calls) != 1 {
			t.Fatalf("recorded %d SQL calls, want 1", len(calls))
		}
		if !strings.Contains(calls[0].query, "SELECT id FROM graph_nodes WHERE id = ANY($1)") {
			t.Errorf("unexpected NodesExist SQL: %s", calls[0].query)
		}
	})

	t.Run("NodesExist skips query on empty input", func(t *testing.T) {
		handler := &fakePGHandler{}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		got, err := store.NodesExist(ctx, []string{"", ""})
		if err != nil {
			t.Fatalf("NodesExist(empty) error: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("NodesExist(empty) = %v, want empty", got)
		}
		if len(handler.recordedCalls()) != 0 {
			t.Fatalf("expected 0 SQL calls for empty input, got %d", len(handler.recordedCalls()))
		}
	})

	t.Run("NodesExist returns rows.Err", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(_ string, _ []driver.Value) scriptedPGResponse {
				return scriptedPGResponse{
					columns: []string{"id"},
					rows:    [][]driver.Value{{"evt-1"}},
					tailErr: errIter,
				}
			},
		}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

		if _, err := store.NodesExist(ctx, []string{"evt-1"}); !errors.Is(err, errIter) {
			t.Fatalf("NodesExist() error = %v, want %v", err, errIter)
		}
	})

	t.Run("EnsureNode uses ON CONFLICT DO NOTHING and SaveNode upgrades type", func(t *testing.T) {
		handler := &fakePGHandler{}
		store := &PostgresGraphStore{db: newFakePGDB(t, handler)}
		now := time.Now().UTC()

		stub := &models.Node{
			ID:         "target-1",
			Type:       models.NodeTypeLog,
			Label:      "target-1",
			Attributes: map[string]any{"placeholder": true},
			CreatedAt:  now,
		}
		if err := store.EnsureNode(ctx, stub); err != nil {
			t.Fatalf("EnsureNode() error: %v", err)
		}

		full := &models.Node{
			ID:         "target-1",
			Type:       models.NodeTypeMetric,
			Label:      "metric",
			Attributes: map[string]any{"service": "payments"},
			CreatedAt:  now,
		}
		if err := store.SaveNode(ctx, full); err != nil {
			t.Fatalf("SaveNode() error: %v", err)
		}

		calls := handler.recordedCalls()
		if len(calls) != 2 {
			t.Fatalf("recorded %d SQL calls, want 2", len(calls))
		}
		if !strings.Contains(calls[0].query, "ON CONFLICT (id) DO NOTHING") {
			t.Errorf("EnsureNode SQL missing ON CONFLICT (id) DO NOTHING: %s", calls[0].query)
		}
		if !strings.Contains(calls[1].query, "ON CONFLICT (id) DO UPDATE SET type = EXCLUDED.type, label = EXCLUDED.label, attributes = EXCLUDED.attributes, updated_at = EXCLUDED.updated_at") {
			t.Errorf("SaveNode SQL does not upgrade type/label/attributes: %s", calls[1].query)
		}
	})
}

func TestPostgresIncidentStoreListFiltered(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("unfiltered query uses numbered placeholders and deterministic tie-breaker", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
				if strings.HasPrefix(query, "SELECT COUNT(*)") {
					return scriptedPGResponse{
						columns: []string{"count"},
						rows:    [][]driver.Value{{int64(5123)}},
					}
				}
				return scriptedPGResponse{
					columns: []string{"id", "timestamp", "signature_id", "status", "severity", "primary_service", "affected_services", "created_at", "resolved_at"},
					rows: [][]driver.Value{{
						"inc-5123", now, "", "active", "critical", "payments-db", []byte(`["payments-db"]`), now, nil,
					}},
				}
			},
		}
		store := &PostgresIncidentStore{db: newFakePGDB(t, handler)}

		items, total, err := store.ListFiltered(ctx, IncidentFilter{Limit: 50, Offset: 10})
		if err != nil {
			t.Fatalf("ListFiltered() error: %v", err)
		}
		if total != 5123 {
			t.Fatalf("total = %d, want 5123 (must not cap at 5000)", total)
		}
		if len(items) != 1 || items[0].ID != "inc-5123" {
			t.Fatalf("items = %+v, want [inc-5123]", items)
		}

		calls := handler.recordedCalls()
		if len(calls) != 2 {
			t.Fatalf("recorded %d SQL calls, want 2", len(calls))
		}
		if calls[0].query != "SELECT COUNT(*) FROM incidents" {
			t.Errorf("count query = %q, want %q", calls[0].query, "SELECT COUNT(*) FROM incidents")
		}
		if len(calls[0].args) != 0 {
			t.Errorf("count args = %v, want empty", calls[0].args)
		}
		if !strings.Contains(calls[1].query, "ORDER BY timestamp DESC, id DESC LIMIT $1 OFFSET $2") {
			t.Errorf("select query missing deterministic ORDER BY / $1,$2 pagination: %s", calls[1].query)
		}
		if len(calls[1].args) != 2 || calls[1].args[0] != int64(50) || calls[1].args[1] != int64(10) {
			t.Errorf("select args = %v, want [50 10]", calls[1].args)
		}
	})

	t.Run("filtered status and severity uses case-insensitive LOWER predicates and $1..$4", func(t *testing.T) {
		handler := &fakePGHandler{
			onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
				if strings.HasPrefix(query, "SELECT COUNT(*)") {
					return scriptedPGResponse{
						columns: []string{"count"},
						rows:    [][]driver.Value{{int64(250)}},
					}
				}
				return scriptedPGResponse{
					columns: []string{"id", "timestamp", "signature_id", "status", "severity", "primary_service", "affected_services", "created_at", "resolved_at"},
					rows: [][]driver.Value{{
						"inc-1", now, "", "active", "critical", "checkout-api", []byte(`["checkout-api"]`), now, nil,
					}},
				}
			},
		}
		store := &PostgresIncidentStore{db: newFakePGDB(t, handler)}

		items, total, err := store.ListFiltered(ctx, IncidentFilter{
			Status:   " ACTIVE ",
			Severity: " Critical ",
			Limit:    20,
			Offset:   5,
		})
		if err != nil {
			t.Fatalf("ListFiltered() error: %v", err)
		}
		if total != 250 || len(items) != 1 {
			t.Fatalf("got total=%d len=%d, want 250 and 1", total, len(items))
		}

		calls := handler.recordedCalls()
		if len(calls) != 2 {
			t.Fatalf("recorded %d SQL calls, want 2", len(calls))
		}
		wantWhere := "WHERE LOWER(status) = LOWER($1) AND LOWER(severity) = LOWER($2)"
		if !strings.Contains(calls[0].query, wantWhere) {
			t.Errorf("count query = %q, want substring %q", calls[0].query, wantWhere)
		}
		if len(calls[0].args) != 2 || calls[0].args[0] != "ACTIVE" || calls[0].args[1] != "Critical" {
			t.Errorf("count args = %v, want [ACTIVE Critical]", calls[0].args)
		}
		if !strings.Contains(calls[1].query, wantWhere+" ORDER BY timestamp DESC, id DESC LIMIT $3 OFFSET $4") {
			t.Errorf("select query = %q, missing expected predicates/pagination", calls[1].query)
		}
		if len(calls[1].args) != 4 || calls[1].args[0] != "ACTIVE" || calls[1].args[1] != "Critical" || calls[1].args[2] != int64(20) || calls[1].args[3] != int64(5) {
			t.Errorf("select args = %v, want [ACTIVE Critical 20 5]", calls[1].args)
		}
	})

	t.Run("skips second query when total is 0 or offset >= total", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			total  int64
			offset int
		}{
			{name: "zero total", total: 0, offset: 0},
			{name: "offset equals total", total: 10, offset: 10},
			{name: "offset exceeds total", total: 10, offset: 50},
		} {
			t.Run(tc.name, func(t *testing.T) {
				handler := &fakePGHandler{
					onQuery: func(query string, _ []driver.Value) scriptedPGResponse {
						if strings.HasPrefix(query, "SELECT COUNT(*)") {
							return scriptedPGResponse{
								columns: []string{"count"},
								rows:    [][]driver.Value{{tc.total}},
							}
						}
						t.Fatalf("unexpected second query when short-circuit expected: %s", query)
						return scriptedPGResponse{}
					},
				}
				store := &PostgresIncidentStore{db: newFakePGDB(t, handler)}

				items, total, err := store.ListFiltered(ctx, IncidentFilter{Status: "active", Limit: 20, Offset: tc.offset})
				if err != nil {
					t.Fatalf("ListFiltered() error: %v", err)
				}
				if total != int(tc.total) {
					t.Fatalf("total = %d, want %d", total, tc.total)
				}
				if items == nil || len(items) != 0 {
					t.Fatalf("items = %#v, want empty non-nil slice", items)
				}
				if calls := handler.recordedCalls(); len(calls) != 1 {
					t.Fatalf("recorded %d SQL calls, want 1", len(calls))
				}
			})
		}
	})

	t.Run("schema defines idempotent secondary indexes on incidents", func(t *testing.T) {
		handler := &fakePGHandler{}
		stor := &PostgresStorage{db: newFakePGDB(t, handler)}
		if err := stor.Init(ctx); err != nil {
			t.Fatalf("PostgresStorage.Init() error: %v", err)
		}
		calls := handler.recordedCalls()
		if len(calls) == 0 {
			t.Fatalf("expected Init() to execute schema DDL")
		}
		var schemaSQL strings.Builder
		for _, c := range calls {
			schemaSQL.WriteString(c.query)
		}
		allDDL := schemaSQL.String()
		for _, idx := range []string{
			"CREATE INDEX IF NOT EXISTS idx_incidents_timestamp_id ON incidents(timestamp DESC, id DESC);",
			"CREATE INDEX IF NOT EXISTS idx_incidents_status_timestamp ON incidents(LOWER(status), timestamp DESC, id DESC);",
			"CREATE INDEX IF NOT EXISTS idx_incidents_severity_timestamp ON incidents(LOWER(severity), timestamp DESC, id DESC);",
			"CREATE INDEX IF NOT EXISTS idx_incidents_status_severity_timestamp ON incidents(LOWER(status), LOWER(severity), timestamp DESC, id DESC);",
		} {
			if !strings.Contains(allDDL, idx) {
				t.Errorf("PostgresStorage.Init DDL missing index: %s", idx)
			}
		}
	})
}
