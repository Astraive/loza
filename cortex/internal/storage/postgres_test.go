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

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
)

// errPingFailure is returned by the fake driver's Pinger to force db.Ping to
// fail after a connection has been established and returned to the idle pool.
var errPingFailure = errors.New("fake ping failure")

type pingFailDriver struct {
	closes *atomic.Int64
}

func (d *pingFailDriver) Open(string) (driver.Conn, error) {
	return &pingFailConn{closes: d.closes}, nil
}

type pingFailConn struct {
	closes *atomic.Int64
}

func (c *pingFailConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not supported")
}

func (c *pingFailConn) Close() error {
	c.closes.Add(1)
	return nil
}

func (c *pingFailConn) Begin() (driver.Tx, error) {
	return nil, errors.New("not supported")
}

// Ping implements driver.Pinger. A plain (non-ErrBadConn) error keeps the
// connection in the idle pool, so only an explicit db.Close closes it.
func (c *pingFailConn) Ping(context.Context) error {
	return errPingFailure
}

func TestNewPostgresStorageClosesPoolWhenPingFails(t *testing.T) {
	const driverName = "postgres-ping-fail-test"
	var closes atomic.Int64
	sql.Register(driverName, &pingFailDriver{closes: &closes})

	cfg := config.PostgresConfig{
		MaxConnections: 2,
		MaxIdleConns:   2,
	}

	stor, err := newPostgresStorage(driverName, "fake-dsn", cfg)
	if err == nil {
		t.Fatal("expected ping error, got nil")
	}
	if stor != nil {
		t.Fatalf("expected nil storage on ping failure, got %#v", stor)
	}
	if !errors.Is(err, errPingFailure) {
		t.Fatalf("expected wrapped ping error, got %v", err)
	}
	if got := closes.Load(); got != 1 {
		t.Fatalf("expected the pooled connection to be closed once on ping failure, got %d", got)
	}
}

var recordingPGDriverSeq atomic.Int64

type recordedSQL struct {
	op    string
	query string
	args  []driver.NamedValue
}

type recordingPGState struct {
	mu          sync.Mutex
	ops         []recordedSQL
	queryResult func(query string, args []driver.NamedValue) ([]string, [][]driver.Value, error)
	execErr     func(query string) error
}

func (s *recordingPGState) record(op, query string, args []driver.NamedValue) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := append([]driver.NamedValue(nil), args...)
	s.ops = append(s.ops, recordedSQL{op: op, query: query, args: copied})
}

func (s *recordingPGState) snapshot() []recordedSQL {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]recordedSQL(nil), s.ops...)
}

type recordingPGDriver struct{ state *recordingPGState }

func (d recordingPGDriver) Open(string) (driver.Conn, error) {
	return &recordingPGConn{state: d.state}, nil
}

type recordingPGConn struct{ state *recordingPGState }

func (c *recordingPGConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected Prepare")
}
func (c *recordingPGConn) Close() error { return nil }
func (c *recordingPGConn) Begin() (driver.Tx, error) {
	c.state.record("BEGIN", "", nil)
	return &recordingPGTx{state: c.state}, nil
}
func (c *recordingPGConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.state.record("BEGIN", "", nil)
	return &recordingPGTx{state: c.state}, nil
}
func (c *recordingPGConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.record("EXEC", query, args)
	if c.state.execErr != nil {
		if err := c.state.execErr(query); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(1), nil
}
func (c *recordingPGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.record("QUERY", query, args)
	if c.state.queryResult != nil {
		cols, rows, err := c.state.queryResult(query, args)
		if err != nil {
			return nil, err
		}
		return &sliceRows{cols: cols, rows: rows}, nil
	}
	return &sliceRows{}, nil
}

type recordingPGTx struct{ state *recordingPGState }

func (tx *recordingPGTx) Commit() error {
	tx.state.record("COMMIT", "", nil)
	return nil
}
func (tx *recordingPGTx) Rollback() error {
	tx.state.record("ROLLBACK", "", nil)
	return nil
}

type sliceRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *sliceRows) Columns() []string { return r.cols }
func (r *sliceRows) Close() error      { return nil }
func (r *sliceRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func newRecordingPGDB(t *testing.T, state *recordingPGState) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("postgres-recording-test-%d", recordingPGDriverSeq.Add(1))
	sql.Register(name, recordingPGDriver{state: state})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPostgresBatchAndAnchorQueriesAndSQLStatementBudget(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 4, 1, 9, 0, 0, 0, time.UTC)
	t2 := t0.Add(2 * time.Hour)

	state := &recordingPGState{
		queryResult: func(query string, _ []driver.NamedValue) ([]string, [][]driver.Value, error) {
			switch {
			case strings.Contains(query, "DISTINCT ON (trace_id)"):
				return []string{"trace_id", "id"}, [][]driver.Value{{"trace-1", "evt-anchor-t1"}}, nil
			case strings.Contains(query, "DISTINCT ON (incident_id)"):
				return []string{"incident_id", "id"}, [][]driver.Value{{"inc-500", "evt-0000"}}, nil
			case strings.Contains(query, "FROM topology_aliases"):
				return []string{"id", "alias", "canonical", "valid_from", "valid_to", "created_at"}, [][]driver.Value{
					{"a2", "legacy", "svc-v2", t0.Add(time.Hour), nil, t0},
					{"a1", "legacy", "svc-v1", t0, t2, t0},
				}, nil
			default:
				return nil, nil, fmt.Errorf("unexpected query: %s", query)
			}
		},
	}
	db := newRecordingPGDB(t, state)
	stor := &PostgresStorage{db: db}

	// 1. Anchor lookups use DISTINCT ON and project only 2 columns (no 34-column decode).
	anchorStore, ok := stor.Events().(EventAnchorStore)
	if !ok {
		t.Fatal("PostgresEventStore must implement EventAnchorStore")
	}
	traceAnchors, err := anchorStore.FindTraceAnchorIDs(ctx, []string{"trace-1", "trace-1"})
	if err != nil {
		t.Fatalf("FindTraceAnchorIDs: %v", err)
	}
	if traceAnchors["trace-1"] != "evt-anchor-t1" {
		t.Fatalf("FindTraceAnchorIDs = %+v, want evt-anchor-t1", traceAnchors)
	}
	incAnchors, err := anchorStore.FindIncidentAnchorIDs(ctx, []string{"inc-500"})
	if err != nil {
		t.Fatalf("FindIncidentAnchorIDs: %v", err)
	}
	if incAnchors["inc-500"] != "evt-0000" {
		t.Fatalf("FindIncidentAnchorIDs = %+v, want evt-0000", incAnchors)
	}

	// 2. Batch alias lookup uses ANY($1) and preserves overlapping windows ordered by valid_from DESC.
	batchTopo, ok := stor.Topology().(BatchTopologyStore)
	if !ok {
		t.Fatal("PostgresTopologyStore must implement BatchTopologyStore")
	}
	aliases, err := batchTopo.GetAliasesBatch(ctx, []string{"legacy"})
	if err != nil {
		t.Fatalf("GetAliasesBatch: %v", err)
	}
	if len(aliases["legacy"]) != 2 || aliases["legacy"][0].Canonical != "svc-v2" {
		t.Fatalf("GetAliasesBatch = %+v, want 2 overlapping aliases with svc-v2 first", aliases)
	}

	// 3. Transactional SaveBatch for 500 events (501 nodes + 1498 edges) runs in < 20 SQL statements.
	batchGraph, ok := stor.Graph().(BatchGraphStore)
	if !ok {
		t.Fatal("PostgresGraphStore must implement BatchGraphStore")
	}
	nodes := make([]*models.Node, 0, 502)
	edges := make([]*models.Edge, 0, 1498)
	// Include a duplicate service node ID to verify deduplication before ON CONFLICT DO UPDATE.
	nodes = append(nodes,
		&models.Node{ID: "svc-v2", Type: models.NodeTypeService, Label: "old", CreatedAt: t0},
		&models.Node{ID: "svc-v2", Type: models.NodeTypeService, Label: "svc-v2", CreatedAt: t0},
	)
	for i := range 500 {
		id := fmt.Sprintf("evt-%04d", i)
		nodes = append(nodes, &models.Node{ID: id, Type: models.NodeTypeLog, Label: "log", CreatedAt: t0.Add(time.Duration(i) * time.Millisecond)})
		edges = append(edges, &models.Edge{ID: id + "->svc-v2", FromNodeID: id, ToNodeID: "svc-v2", Type: models.EdgeTypeDependsOn, Weight: 1, CreatedAt: t0})
		if i > 0 {
			edges = append(edges,
				&models.Edge{ID: "evt-0000->" + id + ":same_incident", FromNodeID: "evt-0000", ToNodeID: id, Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0},
				&models.Edge{ID: id + "->evt-0000:same_incident", FromNodeID: id, ToNodeID: "evt-0000", Type: models.EdgeTypeSameIncident, Weight: 1, CreatedAt: t0},
			)
		}
	}
	if err := batchGraph.SaveBatch(ctx, nodes, edges); err != nil {
		t.Fatalf("PostgresGraphStore.SaveBatch: %v", err)
	}

	ops := state.snapshot()
	sqlCount := 0
	sawNodeInsert := false
	sawEdgeInsert := false
	sawCommit := false
	for _, op := range ops {
		if op.op == "QUERY" || op.op == "EXEC" {
			sqlCount++
		}
		if op.op == "EXEC" && strings.Contains(op.query, "INSERT INTO graph_nodes") {
			if sawEdgeInsert {
				t.Fatal("graph_nodes insert ran after graph_edges insert; nodes must precede edges for FK integrity")
			}
			sawNodeInsert = true
		}
		if op.op == "EXEC" && strings.Contains(op.query, "INSERT INTO graph_edges") {
			if !sawNodeInsert {
				t.Fatal("graph_edges insert ran before graph_nodes insert")
			}
			sawEdgeInsert = true
		}
		if op.op == "COMMIT" {
			sawCommit = true
		}
	}
	if !sawNodeInsert || !sawEdgeInsert || !sawCommit {
		t.Fatalf("expected node insert, edge insert, and commit, got ops=%d", len(ops))
	}
	if sqlCount >= 20 {
		t.Fatalf("expected fewer than 20 SQL statements for 500-event batch, got %d", sqlCount)
	}
	t.Logf("Postgres 500-event batch (anchors + aliases + 501 nodes + 1498 edges) ran %d SQL statements", sqlCount)
}

func TestPostgresGraphStoreBatchReadsAndChunking(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	state := &recordingPGState{
		queryResult: func(query string, _ []driver.NamedValue) ([]string, [][]driver.Value, error) {
			switch {
			case strings.Contains(query, "FROM graph_nodes WHERE id = ANY($1)"):
				return []string{"id", "type", "label", "attributes", "created_at", "updated_at"}, [][]driver.Value{
					{"n-0000", "service", "n-0000", []byte(`{}`), t0, t0},
					{"n-0550", "service", "n-0550", []byte(`{}`), t0, t0},
				}, nil
			case strings.Contains(query, "FROM graph_edges WHERE (from_node_id = ANY($1) OR to_node_id = ANY($1))"):
				return []string{"id", "from_node_id", "to_node_id", "type", "weight", "attributes", "created_at"}, [][]driver.Value{
					{"e-self", "n-0000", "n-0000", "depends_on", 1.0, []byte(`{}`), t0},
					{"e-cross", "n-0010", "n-0550", "depends_on", 1.0, []byte(`{}`), t0},
				}, nil
			default:
				return nil, nil, fmt.Errorf("unexpected query: %s", query)
			}
		},
	}
	db := newRecordingPGDB(t, state)
	stor := &PostgresStorage{db: db}
	batchGraph, ok := stor.Graph().(BatchGraphStore)
	if !ok {
		t.Fatal("PostgresGraphStore must implement BatchGraphStore")
	}

	// Empty input issues 0 SQL queries.
	if nodes, err := batchGraph.GetNodes(ctx, nil); err != nil || len(nodes) != 0 {
		t.Fatalf("GetNodes(nil) = %v, %v", nodes, err)
	}
	if edges, err := batchGraph.GetEdgesBatch(ctx, nil, ""); err != nil || len(edges) != 0 {
		t.Fatalf("GetEdgesBatch(nil) = %v, %v", edges, err)
	}
	if len(state.snapshot()) != 0 {
		t.Fatalf("expected 0 SQL queries for empty inputs, got %d", len(state.snapshot()))
	}

	// 600 IDs (> 500 chunk size) must execute 2 chunked GetNodes queries and 2 chunked GetEdgesBatch queries.
	ids := make([]string, 600)
	for i := range 600 {
		ids[i] = fmt.Sprintf("n-%04d", i)
	}
	nodes, err := batchGraph.GetNodes(ctx, ids)
	if err != nil {
		t.Fatalf("GetNodes: %v", err)
	}
	if nodes["n-0000"] == nil || nodes["n-0550"] == nil {
		t.Fatalf("expected n-0000 and n-0550 in GetNodes result, got %+v", nodes)
	}

	edges, err := batchGraph.GetEdgesBatch(ctx, ids, "depends_on")
	if err != nil {
		t.Fatalf("GetEdgesBatch: %v", err)
	}
	if len(edges["n-0000"]) != 1 {
		t.Fatalf("expected self-loop once on n-0000, got %d", len(edges["n-0000"]))
	}
	if len(edges["n-0010"]) != 1 || len(edges["n-0550"]) != 1 {
		t.Fatalf("expected cross-chunk edge grouped once on both endpoints, got n-0010=%d n-0550=%d", len(edges["n-0010"]), len(edges["n-0550"]))
	}

	ops := state.snapshot()
	nodeQueries := 0
	edgeQueries := 0
	for _, op := range ops {
		if op.op != "QUERY" {
			continue
		}
		if strings.Contains(op.query, "FROM graph_nodes WHERE id = ANY($1)") {
			nodeQueries++
		}
		if strings.Contains(op.query, "FROM graph_edges WHERE (from_node_id = ANY($1) OR to_node_id = ANY($1)) AND type = $2") {
			edgeQueries++
		}
	}
	if nodeQueries != 2 {
		t.Fatalf("expected 2 chunked GetNodes queries for 600 IDs, got %d", nodeQueries)
	}
	if edgeQueries != 2 {
		t.Fatalf("expected 2 chunked GetEdgesBatch queries for 600 IDs, got %d", edgeQueries)
	}
}
