package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/marcboeker/go-duckdb"
	_ "modernc.org/sqlite"
)

func openRealDuckDB(t *testing.T) *sql.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.duckdb")
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestDuckDBAppenderSchemaProjectionEncryptedRawAndColumnOrderMismatchE2E(t *testing.T) {
	db := openRealDuckDB(t)
	// Deliberately create physical columns in non-alphabetical order and include
	// extra unmapped / migrated columns at the beginning and end.
	mustExec(t, db, `CREATE TABLE events (
		extra_migrated TEXT,
		status_code TEXT,
		raw TEXT,
		event_id TEXT,
		trailing_extra INTEGER
	)`)

	const encKey = "test-appender-encryption-key"
	s, err := New(Config{
		DB:              db,
		Table:           "events",
		StoreRaw:        true,
		RawColumn:       "raw",
		BatchSize:       4,
		FlushInterval:   20 * time.Millisecond,
		WriterLoop:      true,
		WriterQueueSize: 32,
		UseAppender:     true,
		EncryptRaw:      true,
		EncryptKey:      encKey,
		Schema: map[string]string{
			"status_code": "http.status",
			"event_id":    "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}

	ctx := context.Background()
	payloads := []struct {
		id     string
		status string
		raw    string
	}{
		{id: "evt-1", status: "200", raw: `{"event_id":"evt-1","http":{"status":"200"}}`},
		{id: "evt-2", status: "201", raw: `{"event_id":"evt-2","http":{"status":"201"}}`},
		{id: "evt-3", status: "404", raw: `{"event_id":"evt-3","http":{"status":"404"}}`},
		{id: "evt-4", status: "500", raw: `{"event_id":"evt-4","http":{"status":"500"}}`},
		{id: "evt-5", status: "202", raw: `{"event_id":"evt-5","http":{"status":"202"}}`},
	}

	for _, p := range payloads {
		if err := s.WriteEvent(ctx, []byte(p.raw), nil); err != nil {
			t.Fatalf("write %s: %v", p.id, err)
		}
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}

	rows, err := db.QueryContext(ctx, `SELECT extra_migrated, status_code, raw, event_id, trailing_extra FROM events ORDER BY event_id`)
	if err != nil {
		t.Fatalf("query rows: %v", err)
	}
	defer rows.Close()

	gotIdx := 0
	for rows.Next() {
		var (
			extraMigrated sql.NullString
			statusCode    string
			raw           string
			eventID       string
			trailingExtra sql.NullInt64
		)
		if err := rows.Scan(&extraMigrated, &statusCode, &raw, &eventID, &trailingExtra); err != nil {
			t.Fatalf("scan row %d: %v", gotIdx, err)
		}
		if gotIdx >= len(payloads) {
			t.Fatalf("unexpected extra row: event_id=%q", eventID)
		}
		want := payloads[gotIdx]
		if extraMigrated.Valid {
			t.Fatalf("row %d: expected extra_migrated to be NULL, got %q", gotIdx, extraMigrated.String)
		}
		if trailingExtra.Valid {
			t.Fatalf("row %d: expected trailing_extra to be NULL, got %d", gotIdx, trailingExtra.Int64)
		}
		if eventID != want.id {
			t.Fatalf("row %d: event_id=%q, want %q", gotIdx, eventID, want.id)
		}
		if statusCode != want.status {
			t.Fatalf("row %d: status_code=%q, want %q", gotIdx, statusCode, want.status)
		}
		if !strings.HasPrefix(raw, "enc:") {
			t.Fatalf("row %d: expected encrypted raw payload prefix, got %q", gotIdx, raw)
		}
		decrypted, err := DecryptRaw([]byte(raw), encKey)
		if err != nil {
			t.Fatalf("row %d: decrypt raw: %v", gotIdx, err)
		}
		if string(decrypted) != want.raw {
			t.Fatalf("row %d: decrypted raw=%q, want %q", gotIdx, string(decrypted), want.raw)
		}
		gotIdx++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	if gotIdx != len(payloads) {
		t.Fatalf("row count=%d, want %d", gotIdx, len(payloads))
	}
}

func TestDuckDBAppenderSchemaQualifiedTableE2E(t *testing.T) {
	db := openRealDuckDB(t)
	mustExec(t, db, `CREATE SCHEMA analytics`)
	mustExec(t, db, `CREATE TABLE analytics.events (raw TEXT, event_id TEXT)`)

	s, err := New(Config{
		DB:          db,
		Table:       "analytics.events",
		StoreRaw:    true,
		RawColumn:   "raw",
		BatchSize:   2,
		WriterLoop:  true,
		UseAppender: true,
		Schema: map[string]string{
			"event_id": "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}

	ctx := context.Background()
	encoded := `{"event_id":"evt-qualified"}`
	if err := s.WriteEvent(ctx, []byte(encoded), nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}

	var eventID, raw string
	if err := db.QueryRowContext(ctx, `SELECT event_id, raw FROM analytics.events`).Scan(&eventID, &raw); err != nil {
		t.Fatalf("query analytics.events: %v", err)
	}
	if eventID != "evt-qualified" || raw != encoded {
		t.Fatalf("got (%q, %q), want (%q, %q)", eventID, raw, "evt-qualified", encoded)
	}
}

func TestDuckDBAppenderMissingColumnSurfacesError(t *testing.T) {
	db := openRealDuckDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       2,
		WriterLoop:      true,
		WriterQueueSize: 4,
		UseAppender:     true,
		Schema: map[string]string{
			"event_id": "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}
	s := rawSink.(*sink)
	defer func() { _ = s.Close(context.Background()) }()

	deadline := time.Now().Add(2 * time.Second)
	var workerErr error
	for time.Now().Before(deadline) {
		s.mu.Lock()
		workerErr = s.lastErr
		s.mu.Unlock()
		if workerErr != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if workerErr == nil || !strings.Contains(workerErr.Error(), "event_id") {
		t.Fatalf("expected missing event_id column error, got %v", workerErr)
	}
}

// countingSQLiteDriver wraps modernc.org/sqlite to count SQL transactions and
// INSERT executions for verifying multi-row batching.
var (
	countingDriverOnce sync.Once
	countingRegistry   sync.Map // dsn -> *sqlExecCounters
)

type sqlExecCounters struct {
	begins      atomic.Int64
	commits     atomic.Int64
	insertExecs atomic.Int64
}

type countingDriver struct{}

func (countingDriver) Open(name string) (driver.Conn, error) {
	// Lookup the underlying sqlite driver.
	baseDB, err := sql.Open("sqlite", name)
	if err != nil {
		return nil, err
	}
	drv := baseDB.Driver()
	_ = baseDB.Close()

	conn, err := drv.Open(name)
	if err != nil {
		return nil, err
	}
	var c *sqlExecCounters
	if v, ok := countingRegistry.Load(name); ok {
		c = v.(*sqlExecCounters)
	}
	return &countingConn{Conn: conn, counters: c}, nil
}

type countingConn struct {
	driver.Conn
	counters *sqlExecCounters
}

func (c *countingConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *countingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.counters != nil {
		c.counters.begins.Add(1)
	}
	btx, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, fmt.Errorf("underlying connection %T does not implement driver.ConnBeginTx", c.Conn)
	}
	tx, err := btx.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &countingTx{Tx: tx, counters: c.counters}, nil
}

func (c *countingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.counters != nil && strings.HasPrefix(strings.TrimSpace(strings.ToUpper(query)), "INSERT ") {
		c.counters.insertExecs.Add(1)
	}
	if ec, ok := c.Conn.(driver.ExecerContext); ok {
		return ec.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *countingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if qc, ok := c.Conn.(driver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

type countingTx struct {
	driver.Tx
	counters *sqlExecCounters
}

func (t *countingTx) Commit() error {
	if t.counters != nil {
		t.counters.commits.Add(1)
	}
	return t.Tx.Commit()
}

func openCountingSQLiteDB(t *testing.T) (*sql.DB, *sqlExecCounters) {
	t.Helper()
	countingDriverOnce.Do(func() {
		sql.Register("sqlite_counting_duckdb_test", countingDriver{})
	})
	dsn := fmt.Sprintf("file:%s_%d?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"), time.Now().UnixNano())
	counters := &sqlExecCounters{}
	countingRegistry.Store(dsn, counters)
	t.Cleanup(func() { countingRegistry.Delete(dsn) })

	db, err := sql.Open("sqlite_counting_duckdb_test", dsn)
	if err != nil {
		t.Fatalf("open counting sqlite db: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db, counters
}

func TestMultiRowBatchFallbackUsesSingleTransactionAndFewerSQLStatements(t *testing.T) {
	cases := []struct {
		name       string
		writerLoop bool
	}{
		{name: "batch-mode", writerLoop: false},
		{name: "writer-loop-mode", writerLoop: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, counters := openCountingSQLiteDB(t)
			mustExec(t, db, `CREATE TABLE events (event_id TEXT, raw TEXT)`)

			const batchSize = 10
			s, err := New(Config{
				DB:              db,
				Table:           "events",
				StoreRaw:        true,
				RawColumn:       "raw",
				BatchSize:       batchSize,
				WriterLoop:      tc.writerLoop,
				WriterQueueSize: 32,
				Schema: map[string]string{
					"event_id": "event_id",
				},
			})
			if err != nil {
				t.Fatalf("new sink: %v", err)
			}

			ctx := context.Background()
			for i := 0; i < batchSize; i++ {
				payload := []byte(fmt.Sprintf(`{"event_id":"evt-%02d"}`, i))
				if err := s.WriteEvent(ctx, payload, nil); err != nil {
					t.Fatalf("write %d: %v", i, err)
				}
			}
			if err := s.Close(ctx); err != nil {
				t.Fatalf("close: %v", err)
			}

			assertRowCount(t, db, batchSize)
			if got := counters.insertExecs.Load(); got >= batchSize || got != 1 {
				t.Fatalf("expected 1 multi-row INSERT for %d rows, got %d", batchSize, got)
			}
			if got := counters.begins.Load(); got != 1 {
				t.Fatalf("expected 1 BeginTx for batch, got %d", got)
			}
			if got := counters.commits.Load(); got != 1 {
				t.Fatalf("expected 1 Commit for batch, got %d", got)
			}
		})
	}
}

func TestMultiRowBatchChunkingBelowParameterLimit(t *testing.T) {
	db, counters := openCountingSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (c1 TEXT, c2 TEXT, c3 TEXT, c4 TEXT, raw TEXT)`)

	// 5 columns/row -> maxBatchInsertParams (900) / 5 = 180 rows/chunk.
	// A 250-row batch must split into 2 chunked INSERTs inside 1 transaction.
	const batchSize = 250
	s, err := New(Config{
		DB:        db,
		Table:     "events",
		StoreRaw:  true,
		RawColumn: "raw",
		BatchSize: batchSize,
		Schema: map[string]string{
			"c1": "c1",
			"c2": "c2",
			"c3": "c3",
			"c4": "c4",
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < batchSize; i++ {
		payload := []byte(fmt.Sprintf(`{"c1":"a%d","c2":"b%d","c3":"c%d","c4":"d%d"}`, i, i, i, i))
		if err := s.WriteEvent(ctx, payload, nil); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}

	assertRowCount(t, db, batchSize)
	if got := counters.insertExecs.Load(); got != 2 {
		t.Fatalf("expected 2 chunked multi-row INSERTs for %d rows (5 cols/row), got %d", batchSize, got)
	}
	if got := counters.begins.Load(); got != 1 || counters.commits.Load() != 1 {
		t.Fatalf("expected 1 transaction (begin=%d, commit=%d)", counters.begins.Load(), counters.commits.Load())
	}
}
