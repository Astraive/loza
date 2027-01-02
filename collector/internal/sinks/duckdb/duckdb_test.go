package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goduckdb "github.com/marcboeker/go-duckdb"
	_ "modernc.org/sqlite"
)

func TestNewRequiresDSNWhenDBMissing(t *testing.T) {
	_, err := New(Config{Table: "events"})
	if err == nil || !strings.Contains(err.Error(), "DSN is required") {
		t.Fatalf("expected DSN required error, got: %v", err)
	}
}

func TestNewRejectsBlankEncryptionKeyWhenRawEncryptionEnabled(t *testing.T) {
	_, err := New(Config{Table: "events", EncryptRaw: true})
	if err == nil || !strings.Contains(err.Error(), "encrypt_key") {
		t.Fatalf("expected encrypted sink with blank key to fail, got %v", err)
	}
}

func TestQuoteTableNameRejectsInvalidIdentifier(t *testing.T) {
	_, err := quoteTableName("events;drop")
	if err == nil {
		t.Fatalf("expected identifier error")
	}
}

func TestAppenderTableRef(t *testing.T) {
	tests := []struct {
		name       string
		table      string
		wantSchema string
		wantTable  string
		wantErr    bool
	}{
		{name: "unqualified quoted", table: `"events"`, wantTable: "events"},
		{name: "unqualified plain", table: "events", wantTable: "events"},
		{name: "schema qualified quoted", table: `"main"."events"`, wantSchema: "main", wantTable: "events"},
		{name: "schema qualified plain", table: "main.events", wantSchema: "main", wantTable: "events"},
		// Regression: a catalog-qualified name used to be parsed as
		// schema=catalog, table=schema, silently appending to the wrong table.
		{name: "catalog qualified quoted", table: `"cat"."main"."events"`, wantErr: true},
		{name: "catalog qualified plain", table: "cat.main.events", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema, table, err := appenderTableRef(tt.table)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got schema=%q table=%q", tt.table, schema, table)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if schema != tt.wantSchema || table != tt.wantTable {
				t.Fatalf("got (%q, %q), want (%q, %q)", schema, table, tt.wantSchema, tt.wantTable)
			}
		})
	}
}

func TestNewRejectsCatalogQualifiedTableWithAppender(t *testing.T) {
	_, err := New(Config{
		Table:       "cat.main.events",
		WriterLoop:  true,
		UseAppender: true,
	})
	if err == nil || !strings.Contains(err.Error(), "catalog-qualified") {
		t.Fatalf("expected catalog-qualified table error, got %v", err)
	}
}

func TestBuildSchemaInsertQuery(t *testing.T) {
	q := buildSchemaInsertQuery(`"events"`, []string{"event_id", "status_code"}, true, `"raw"`)
	want := `INSERT INTO "events" ("event_id", "status_code", "raw") VALUES (?, ?, ?)`
	if q != want {
		t.Fatalf("unexpected query:\nwant: %s\ngot:  %s", want, q)
	}
}

func TestNewRejectsInvalidSchemaPath(t *testing.T) {
	_, err := New(Config{
		Table: "events",
		Schema: map[string]string{
			"status_code": "http..status",
		},
	})
	if err == nil || !strings.Contains(err.Error(), "invalid schema path") {
		t.Fatalf("expected invalid schema path error, got: %v", err)
	}
}

func TestNewRejectsRawColumnConflict(t *testing.T) {
	_, err := New(Config{
		Table:     "events",
		RawColumn: "raw",
		StoreRaw:  true,
		Schema: map[string]string{
			"raw": "event_id",
		},
	})
	if err == nil || !strings.Contains(err.Error(), "conflicts with schema column") {
		t.Fatalf("expected raw-column conflict error, got: %v", err)
	}
}

func TestNewRejectsInvalidRawColumnIdentifier(t *testing.T) {
	_, err := New(Config{
		Table:     "events",
		RawColumn: "raw-column",
	})
	if err == nil || !strings.Contains(err.Error(), "invalid raw column") {
		t.Fatalf("expected invalid raw column error, got: %v", err)
	}
}

func TestWriteEventRawModeE2E(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:    db,
		Table: "events",
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	encoded := []byte(`{"event_id":"evt-raw","status":"ok"}`)
	if err := s.WriteEvent(ctx, encoded, nil); err != nil {
		t.Fatalf("write event failed: %v", err)
	}

	var got string
	if err := db.QueryRowContext(ctx, `SELECT raw FROM events`).Scan(&got); err != nil {
		t.Fatalf("query raw failed: %v", err)
	}
	if got != string(encoded) {
		t.Fatalf("unexpected raw payload:\nwant: %s\ngot:  %s", string(encoded), got)
	}
}

func TestWriteEventEncryptedRawModeE2E(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)
	s, err := New(Config{
		DB:         db,
		Table:      "events",
		EncryptRaw: true,
		EncryptKey: "test-storage-encryption-key",
	})
	if err != nil {
		t.Fatalf("new encrypted sink failed: %v", err)
	}
	if err := s.WriteEvent(context.Background(), []byte(`{"event_id":"evt-encrypted"}`), nil); err != nil {
		t.Fatalf("write encrypted event failed: %v", err)
	}
	var raw string
	if err := db.QueryRow(`SELECT raw FROM events`).Scan(&raw); err != nil {
		t.Fatalf("query encrypted raw event: %v", err)
	}
	if !strings.HasPrefix(raw, "enc:") {
		t.Fatalf("expected encrypted raw event prefix, got %q", raw)
	}
}

func TestWriteEventSchemaProjectionE2E(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (event_id TEXT, status_code TEXT)`)

	s, err := New(Config{
		DB:    db,
		Table: "events",
		Schema: map[string]string{
			"status_code": "http.status",
			"event_id":    "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	encoded := []byte(`{"event_id":"evt-schema","http":{"status":"200"}}`)
	if err := s.WriteEvent(ctx, encoded, nil); err != nil {
		t.Fatalf("write event failed: %v", err)
	}

	var eventID, statusCode string
	if err := db.QueryRowContext(ctx, `SELECT event_id, status_code FROM events`).Scan(&eventID, &statusCode); err != nil {
		t.Fatalf("query projected row failed: %v", err)
	}
	if eventID != "evt-schema" || statusCode != "200" {
		t.Fatalf("unexpected projected values: event_id=%q status_code=%q", eventID, statusCode)
	}
}

func TestWriteEventSchemaProjectionWithStoreRawE2E(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (event_id TEXT, status_code TEXT, raw TEXT)`)

	s, err := New(Config{
		DB:        db,
		Table:     "events",
		StoreRaw:  true,
		RawColumn: "raw",
		Schema: map[string]string{
			"status_code": "http.status",
			"event_id":    "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	encoded := []byte(`{"event_id":"evt-schema-raw","http":{"status":"201"}}`)
	if err := s.WriteEvent(ctx, encoded, nil); err != nil {
		t.Fatalf("write event failed: %v", err)
	}

	var eventID, statusCode, raw string
	if err := db.QueryRowContext(ctx, `SELECT event_id, status_code, raw FROM events`).Scan(&eventID, &statusCode, &raw); err != nil {
		t.Fatalf("query projected row failed: %v", err)
	}
	if eventID != "evt-schema-raw" || statusCode != "201" {
		t.Fatalf("unexpected projected values: event_id=%q status_code=%q", eventID, statusCode)
	}
	if raw != string(encoded) {
		t.Fatalf("unexpected raw payload:\nwant: %s\ngot:  %s", string(encoded), raw)
	}
}

func TestWriteEventBatchingFlushOnBatchSize(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:        db,
		Table:     "events",
		BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"a"}`), nil); err != nil {
		t.Fatalf("write event a failed: %v", err)
	}
	assertRowCount(t, db, 0)

	if err := s.WriteEvent(ctx, []byte(`{"event_id":"b"}`), nil); err != nil {
		t.Fatalf("write event b failed: %v", err)
	}
	assertRowCount(t, db, 2)
}

func TestWriteEventBatchingFlush(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:        db,
		Table:     "events",
		BatchSize: 10,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"a"}`), nil); err != nil {
		t.Fatalf("write event a failed: %v", err)
	}
	assertRowCount(t, db, 0)

	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	assertRowCount(t, db, 1)
}

func TestFlushWritesBufferedBatchWhenPriorErrorPending(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{DB: db, Table: "events", BatchSize: 10})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"buffered"}`), nil); err != nil {
		t.Fatalf("write event failed: %v", err)
	}
	assertRowCount(t, db, 0)

	pendingErr := errors.New("prior background failure")
	s.mu.Lock()
	s.lastErr = pendingErr
	s.mu.Unlock()

	flushErr := s.Flush(ctx)
	if !errors.Is(flushErr, pendingErr) {
		t.Fatalf("Flush should surface pending error, got: %v", flushErr)
	}
	assertRowCount(t, db, 1)
}

func TestCloseFlushesBufferedBatchWhenPriorErrorPending(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{DB: db, Table: "events", BatchSize: 10})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"buffered"}`), nil); err != nil {
		t.Fatalf("write event failed: %v", err)
	}

	pendingErr := errors.New("prior background failure")
	s.mu.Lock()
	s.lastErr = pendingErr
	s.mu.Unlock()

	closeErr := s.Close(ctx)
	if !errors.Is(closeErr, pendingErr) {
		t.Fatalf("Close should surface pending error, got: %v", closeErr)
	}
	assertRowCount(t, db, 1)
}

func TestWriteEventWritesFullBatchWhenPriorErrorPending(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{DB: db, Table: "events", BatchSize: 2})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"a"}`), nil); err != nil {
		t.Fatalf("write event a failed: %v", err)
	}
	assertRowCount(t, db, 0)

	pendingErr := errors.New("prior background failure")
	s.mu.Lock()
	s.lastErr = pendingErr
	s.mu.Unlock()

	writeErr := s.WriteEvent(ctx, []byte(`{"event_id":"b"}`), nil)
	if !errors.Is(writeErr, pendingErr) {
		t.Fatalf("WriteEvent should surface pending error, got: %v", writeErr)
	}
	assertRowCount(t, db, 2)
}

func TestFlushHonorsCanceledContextWhileWaitingForSerialization(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{DB: db, Table: "events", BatchSize: 10})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)
	s.flushMu <- struct{}{}
	defer func() { <-s.flushMu }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result := make(chan error, 1)
	go func() {
		result <- s.Flush(ctx)
	}()

	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context cancellation, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("Flush blocked on serialization after context cancellation")
	}
}

func TestWriteEventRestoresBatchWhenAcquireFlushFails(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{DB: db, Table: "events", BatchSize: 2})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)

	// Occupy the flush lock so acquireFlush cannot succeed while ctx is canceled.
	s.flushMu <- struct{}{}

	// First event only fills the buffer; the second detaches a full batch.
	if err := s.WriteEvent(context.Background(), []byte(`{"event_id":"a"}`), nil); err != nil {
		t.Fatalf("write a failed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"b"}`), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation from acquireFlush, got: %v", err)
	}

	s.mu.Lock()
	buffered := len(s.buffer)
	s.mu.Unlock()
	if buffered != 2 {
		t.Fatalf("expected detached batch to be restored, want 2 buffered events, got %d", buffered)
	}

	// Release the lock and confirm the restored batch is written, not dropped.
	<-s.flushMu
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	assertRowCount(t, db, 2)
}

func TestWriteEventBatchingFlushInterval(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:            db,
		Table:         "events",
		BatchSize:     100,
		FlushInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"a"}`), nil); err != nil {
		t.Fatalf("write event a failed: %v", err)
	}
	assertRowCount(t, db, 0)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if rowCount(t, db) == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected periodic flush to persist row")
}

func TestWriteEventWriterLoopBatching(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       3,
		FlushInterval:   50 * time.Millisecond,
		WriterLoop:      true,
		WriterQueueSize: 16,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"event":"a"}`), nil); err != nil {
		t.Fatalf("write a: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event":"b"}`), nil); err != nil {
		t.Fatalf("write b: %v", err)
	}
	assertRowCount(t, db, 0)

	if err := s.WriteEvent(ctx, []byte(`{"event":"c"}`), nil); err != nil {
		t.Fatalf("write c: %v", err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if rowCount(t, db) == 3 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected writer-loop batch flush")
}

func TestWriterLoopCloseDrainsQueuedEvents(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       100,
		WriterLoop:      true,
		WriterQueueSize: 128,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 25; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"event":"%d"}`, i)), nil); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	if err := s.Close(ctx); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	assertRowCount(t, db, 25)
}

func TestWriterLoopConcurrentStress(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       256,
		FlushInterval:   20 * time.Millisecond,
		WriterLoop:      true,
		WriterQueueSize: 4096,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	const workers = 16
	const perWorker = 500
	ctx := context.Background()
	errCh := make(chan error, workers*perWorker)

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				payload := []byte(fmt.Sprintf(`{"worker":%d,"seq":%d}`, w, i))
				if err := s.WriteEvent(ctx, payload, nil); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("stress write failed: %v", err)
		}
	}

	if err := s.Close(ctx); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	assertRowCount(t, db, workers*perWorker)
}

func TestP0DuckDBWriterLoopFailureSurfaced(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		WriterLoop:      true,
		WriterQueueSize: 1,
		BatchSize:       2,
		Schema: map[string]string{
			"event_id": "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)
	defer func() { _ = s.Close(context.Background()) }()

	if err := s.WriteEvent(context.Background(), []byte(`{"event_id":"evt-1"}`), nil); err != nil {
		t.Fatalf("first write should enqueue before worker error, got %v", err)
	}
	if err := s.WriteEvent(context.Background(), []byte(`{"event_id":"evt-2"}`), nil); err != nil {
		t.Fatalf("second write should enqueue before worker error, got %v", err)
	}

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
	if workerErr == nil {
		t.Fatalf("expected writer loop failure")
	}

	err = s.WriteEvent(context.Background(), []byte(`{"event_id":"evt-3"}`), nil)
	if err == nil {
		t.Fatalf("expected write to surface writer-loop failure")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "event_id") {
		t.Fatalf("expected event_id-related error, got %v", err)
	}
}

func openSQLiteDB(t *testing.T) *sql.DB {
	t.Helper()

	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared", strings.ReplaceAll(t.Name(), "/", "_"))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite db failed: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func mustExec(t *testing.T, db *sql.DB, query string) {
	t.Helper()
	if _, err := db.Exec(query); err != nil {
		t.Fatalf("exec %q failed: %v", query, err)
	}
}

func rowCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM events`).Scan(&count); err != nil {
		t.Fatalf("query row count failed: %v", err)
	}
	return count
}

func assertRowCount(t *testing.T, db *sql.DB, want int) {
	t.Helper()
	if got := rowCount(t, db); got != want {
		t.Fatalf("row count mismatch: want=%d got=%d", want, got)
	}
}

func TestRetrySleepSmallBackoff(t *testing.T) {
	// A 1ns backoff used to panic because base/2 == 0 was passed to
	// rand.Int63n. Small backoffs must return the base without a panic.
	for _, base := range []time.Duration{0, 1, 2, 3} {
		got := retrySleep(base)
		switch {
		case base <= 0:
			if got != 0 {
				t.Fatalf("retrySleep(%s) = %s, want 0", base, got)
			}
		case base < 2:
			if got != base {
				t.Fatalf("retrySleep(%s) = %s, want %s", base, got, base)
			}
		default:
			if got < base || got >= base+base/2 {
				t.Fatalf("retrySleep(%s) = %s, want [base, base+base/2)", base, got)
			}
		}
	}
}

func TestIsRetryableError(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{err: nil, want: false},
		{err: errors.New("database is locked"), want: true},
		{err: errors.New("BUSY"), want: true},
		{err: errors.New("temporary I/O timeout"), want: true},
		{err: errors.New("syntax error near SELECT"), want: false},
	}
	for _, tc := range cases {
		got := isRetryableError(tc.err)
		if got != tc.want {
			t.Fatalf("isRetryableError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestContextWithWriteTimeout(t *testing.T) {
	s := &sink{writeTimeout: 50 * time.Millisecond}
	ctx, cancel := s.contextWithWriteTimeout(context.Background())
	defer cancel()

	if _, ok := ctx.Deadline(); !ok {
		t.Fatalf("expected deadline to be applied")
	}
}

func TestContextWithWriteTimeoutKeepsExistingDeadline(t *testing.T) {
	base, baseCancel := context.WithTimeout(context.Background(), time.Second)
	defer baseCancel()

	s := &sink{writeTimeout: 10 * time.Millisecond}
	ctx, cancel := s.contextWithWriteTimeout(base)
	defer cancel()

	d1, ok1 := base.Deadline()
	d2, ok2 := ctx.Deadline()
	if !ok1 || !ok2 {
		t.Fatalf("expected both contexts to have deadlines")
	}
	if !d1.Equal(d2) {
		t.Fatalf("expected existing deadline to be preserved")
	}
}

type fakeSQLState struct {
	mu            sync.Mutex
	prepareErr    error
	failOnExecNum int
	failErr       error
	execCount     int
	commits       int
	rollbacks     int
	committedRows []string
}

type fakeConnector struct {
	state *fakeSQLState
}

func (c *fakeConnector) Connect(_ context.Context) (driver.Conn, error) {
	return &fakeDriverConn{state: c.state}, nil
}

func (c *fakeConnector) Driver() driver.Driver { return nil }

type fakeDriverConn struct {
	state  *fakeSQLState
	inTx   bool
	txRows []string
}

func (c *fakeDriverConn) Prepare(_ string) (driver.Stmt, error) {
	c.state.mu.Lock()
	err := c.state.prepareErr
	c.state.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &fakeDriverStmt{conn: c}, nil
}

func (c *fakeDriverConn) Close() error { return nil }

func (c *fakeDriverConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fakeDriverConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.inTx = true
	c.txRows = nil
	return &fakeDriverTx{conn: c}, nil
}

type fakeDriverTx struct {
	conn *fakeDriverConn
}

func (tx *fakeDriverTx) Commit() error {
	tx.conn.state.mu.Lock()
	tx.conn.state.commits++
	tx.conn.state.committedRows = append(tx.conn.state.committedRows, tx.conn.txRows...)
	tx.conn.state.mu.Unlock()
	tx.conn.inTx = false
	tx.conn.txRows = nil
	return nil
}

func (tx *fakeDriverTx) Rollback() error {
	tx.conn.state.mu.Lock()
	tx.conn.state.rollbacks++
	tx.conn.state.mu.Unlock()
	tx.conn.inTx = false
	tx.conn.txRows = nil
	return nil
}

type fakeDriverStmt struct {
	conn *fakeDriverConn
}

func (s *fakeDriverStmt) Close() error  { return nil }
func (s *fakeDriverStmt) NumInput() int { return -1 }

func (s *fakeDriverStmt) Exec(args []driver.Value) (driver.Result, error) {
	s.conn.state.mu.Lock()
	s.conn.state.execCount++
	n := s.conn.state.execCount
	failNum := s.conn.state.failOnExecNum
	failErr := s.conn.state.failErr
	s.conn.state.mu.Unlock()

	if failNum > 0 && n == failNum {
		return nil, failErr
	}
	val := fmt.Sprint(args[0])
	if s.conn.inTx {
		s.conn.txRows = append(s.conn.txRows, val)
	} else {
		s.conn.state.mu.Lock()
		s.conn.state.committedRows = append(s.conn.state.committedRows, val)
		s.conn.state.mu.Unlock()
	}
	return driver.RowsAffected(1), nil
}

func (s *fakeDriverStmt) Query(_ []driver.Value) (driver.Rows, error) {
	return nil, errors.New("not implemented")
}

func TestWriterLoopStartupPrepareErrorNoDeadlockAndStickyFatalErr(t *testing.T) {
	prepareBoom := errors.New("prepare startup boom")
	db := sql.OpenDB(&fakeConnector{state: &fakeSQLState{prepareErr: prepareBoom}})
	defer db.Close()

	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       2,
		WriterLoop:      true,
		WriterQueueSize: 1,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}
	s := rawSink.(*sink)

	select {
	case <-s.workerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected workerDone to close after startup prepare error")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	// Write more events than WriterQueueSize to verify no deadlock and sticky fatalErr.
	for i := 0; i < 4; i++ {
		err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"seq":%d}`, i)), nil)
		if !errors.Is(err, prepareBoom) {
			t.Fatalf("WriteEvent #%d: expected %v, got %v", i, prepareBoom, err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := s.Flush(ctx); !errors.Is(err, prepareBoom) {
			t.Fatalf("Flush #%d: expected %v, got %v", i, prepareBoom, err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := s.Close(ctx); !errors.Is(err, prepareBoom) {
			t.Fatalf("Close #%d: expected %v, got %v", i, prepareBoom, err)
		}
	}
}

func TestWriterLoopAppenderStartupErrorNoDeadlockAndStickyFatalErr(t *testing.T) {
	t.Run("conn error", func(t *testing.T) {
		db := openDuckDB(t)
		_ = db.Close()

		rawSink, err := New(Config{
			DB:              db,
			Table:           "events",
			BatchSize:       2,
			WriterLoop:      true,
			UseAppender:     true,
			WriterQueueSize: 1,
		})
		if err == nil {
			_ = rawSink.Close(context.Background())
			t.Fatal("expected New to fail fast on closed DB with UseAppender")
		}
	})

	t.Run("NewAppenderFromConn error", func(t *testing.T) {
		db := openDuckDB(t)
		mustExec(t, db, `CREATE TABLE base_events (raw VARCHAR)`)
		mustExec(t, db, `CREATE VIEW events AS SELECT raw FROM base_events`)

		rawSink, err := New(Config{
			DB:              db,
			Table:           "events",
			BatchSize:       2,
			WriterLoop:      true,
			UseAppender:     true,
			WriterQueueSize: 1,
		})
		if err != nil {
			t.Fatalf("new sink failed: %v", err)
		}
		s := rawSink.(*sink)

		select {
		case <-s.workerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("expected workerDone to close after NewAppenderFromConn error")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		firstErr := s.WriteEvent(ctx, []byte(`{"a":1}`), nil)
		if firstErr == nil {
			t.Fatal("WriteEvent: expected NewAppenderFromConn error")
		}
		if err := s.Flush(ctx); !errors.Is(err, firstErr) {
			t.Fatalf("Flush: expected sticky %v, got %v", firstErr, err)
		}
		if err := s.Close(ctx); !errors.Is(err, firstErr) {
			t.Fatalf("Close: expected sticky %v, got %v", firstErr, err)
		}
	})
}

func TestWriterLoopTransactionalBatchRetryNoDuplicates(t *testing.T) {
	state := &fakeSQLState{
		failOnExecNum: 2,
		failErr:       errors.New("database is busy"),
	}
	db := sql.OpenDB(&fakeConnector{state: state})
	defer db.Close()

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       3,
		WriterLoop:      true,
		WriterQueueSize: 8,
		RetryAttempts:   2,
		RetryBackoff:    time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"seq":%d}`, i)), nil); err != nil {
			t.Fatalf("write %d failed: %v", i, err)
		}
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	if state.rollbacks != 1 {
		t.Fatalf("expected 1 rollback on transient failure, got %d", state.rollbacks)
	}
	if state.commits != 1 {
		t.Fatalf("expected 1 commit after retry, got %d", state.commits)
	}
	if len(state.committedRows) != 3 {
		t.Fatalf("expected 3 unique rows without duplicates, got %d: %v", len(state.committedRows), state.committedRows)
	}
}

func TestWriterLoopConcurrentWriteAndCloseNoLoss(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		db := openSQLiteDB(t)
		mustExec(t, db, `DROP TABLE IF EXISTS events`)
		mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

		s, err := New(Config{
			DB:              db,
			Table:           "events",
			BatchSize:       4,
			WriterLoop:      true,
			WriterQueueSize: 8,
		})
		if err != nil {
			t.Fatalf("iter %d: new sink failed: %v", iter, err)
		}

		const writers = 8
		var accepted atomic.Int64
		var wg sync.WaitGroup
		wg.Add(writers)
		for w := 0; w < writers; w++ {
			w := w
			go func() {
				defer wg.Done()
				for i := 0; i < 100; i++ {
					err := s.WriteEvent(context.Background(), []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, w, i)), nil)
					if err == nil {
						accepted.Add(1)
						continue
					}
					return
				}
			}()
		}

		time.Sleep(2 * time.Millisecond)
		closeErr := s.Close(context.Background())
		wg.Wait()

		if closeErr != nil {
			t.Fatalf("iter %d: close failed: %v", iter, closeErr)
		}
		want := int(accepted.Load())
		if got := rowCount(t, db); got != want {
			t.Fatalf("iter %d: persisted row count mismatch: accepted=%d persisted=%d", iter, want, got)
		}
	}
}

func TestWriterLoopAppenderDrainReportsAppendRowError(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb failed: %v", err)
	}
	defer db.Close()

	// Table expects an INTEGER column while events supply a non-integer string,
	// causing AppendRow to fail during drain.
	mustExec(t, db, `CREATE TABLE events (count INTEGER)`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		Schema:          map[string]string{"count": "count"},
		StoreRaw:        false,
		BatchSize:       100,
		WriterLoop:      true,
		UseAppender:     true,
		WriterQueueSize: 16,
	})
	if err != nil {
		t.Fatalf("new sink failed: %v", err)
	}

	ctx := context.Background()
	var writeErr error
	for i := 0; i < 3; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"count":"not-an-int-%d"}`, i)), nil); err != nil {
			writeErr = err
			break
		}
	}
	closeErr := s.Close(ctx)
	if writeErr == nil && closeErr == nil {
		t.Fatal("expected AppendRow error to be surfaced by WriteEvent or Close during drain")
	}
}

func openDuckDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb failed: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

// faultDriver is an in-memory SQL driver with transaction support and
// configurable fault injection for testing retry atomicity and recovery.
type faultDriver struct {
	mu           sync.Mutex
	rows         []string
	failExecAt   int32 // 1-based exec call number to fail with failExecErr; 0 disables
	failExecErr  error
	execCalls    atomic.Int32
	beginCount   atomic.Int32
	commitCount  atomic.Int32
	rollbackCnt  atomic.Int32
	failAllExecs atomic.Bool
	blockExec    chan struct{}
	execStarted  chan struct{}
	startOnce    sync.Once
}

func (d *faultDriver) Open(_ string) (driver.Conn, error) {
	return &faultConn{drv: d}, nil
}

func (d *faultDriver) committedRows() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, len(d.rows))
	copy(out, d.rows)
	return out
}

type faultConn struct {
	drv   *faultDriver
	inTx  bool
	txBuf []string
}

func (c *faultConn) Prepare(query string) (driver.Stmt, error) {
	return &faultStmt{conn: c, query: query}, nil
}

func (c *faultConn) Close() error { return nil }

func (c *faultConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *faultConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	c.drv.beginCount.Add(1)
	c.inTx = true
	c.txBuf = c.txBuf[:0]
	return &faultTx{conn: c}, nil
}

type faultTx struct {
	conn *faultConn
}

func (tx *faultTx) Commit() error {
	tx.conn.drv.commitCount.Add(1)
	tx.conn.drv.mu.Lock()
	tx.conn.drv.rows = append(tx.conn.drv.rows, tx.conn.txBuf...)
	tx.conn.drv.mu.Unlock()
	tx.conn.txBuf = nil
	tx.conn.inTx = false
	return nil
}

func (tx *faultTx) Rollback() error {
	tx.conn.drv.rollbackCnt.Add(1)
	tx.conn.txBuf = nil
	tx.conn.inTx = false
	return nil
}

type faultStmt struct {
	conn  *faultConn
	query string
}

func (s *faultStmt) Close() error  { return nil }
func (s *faultStmt) NumInput() int { return -1 }

func (s *faultStmt) Exec(args []driver.Value) (driver.Result, error) {
	named := make([]driver.NamedValue, len(args))
	for i, v := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return s.ExecContext(context.Background(), named)
}

func (s *faultStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.conn.drv.execStarted != nil {
		s.conn.drv.startOnce.Do(func() {
			close(s.conn.drv.execStarted)
		})
	}
	if s.conn.drv.blockExec != nil {
		select {
		case <-s.conn.drv.blockExec:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := s.conn.drv.execCalls.Add(1)
	if s.conn.drv.failAllExecs.Load() {
		return nil, errors.New("permanent write failure")
	}
	if s.conn.drv.failExecAt > 0 && call == s.conn.drv.failExecAt {
		return nil, s.conn.drv.failExecErr
	}
	val := ""
	if len(args) > 0 {
		val = fmt.Sprint(args[0].Value)
	}
	if s.conn.inTx {
		s.conn.txBuf = append(s.conn.txBuf, val)
	} else {
		s.conn.drv.mu.Lock()
		s.conn.drv.rows = append(s.conn.drv.rows, val)
		s.conn.drv.mu.Unlock()
	}
	return driver.RowsAffected(1), nil
}

func (s *faultStmt) Query(_ []driver.Value) (driver.Rows, error) {
	return nil, errors.New("not implemented")
}

var faultDriverSeq atomic.Int64

func openFaultDB(t *testing.T, drv *faultDriver) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("fault_duckdb_test_%d", faultDriverSeq.Add(1))
	sql.Register(name, drv)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatalf("open fault db: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSyncBatchRestoredAfterExecBatchFailureInWriteEvent(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	rawSink, err := New(Config{
		DB:        db,
		Table:     "events",
		BatchSize: 2,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = rawSink.Close(context.Background()) }()

	ctx := context.Background()
	if err := rawSink.WriteEvent(ctx, []byte(`{"id":"1"}`), nil); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if err := rawSink.WriteEvent(ctx, []byte(`{"id":"2"}`), nil); err == nil {
		t.Fatalf("expected execBatch error on write 2")
	}

	// Clear the failure and flush; both events must be persisted in order.
	drv.failAllExecs.Store(false)
	if err := rawSink.Flush(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}

	got := drv.committedRows()
	if len(got) != 2 || got[0] != `{"id":"1"}` || got[1] != `{"id":"2"}` {
		t.Fatalf("unexpected rows after recovery: %v", got)
	}
}

func TestSyncBatchRestoredAfterExecBatchFailureInFlush(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	rawSink, err := New(Config{
		DB:        db,
		Table:     "events",
		BatchSize: 10,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = rawSink.Close(context.Background()) }()

	ctx := context.Background()
	if err := rawSink.WriteEvent(ctx, []byte(`{"id":"a"}`), nil); err != nil {
		t.Fatalf("write a: %v", err)
	}
	if err := rawSink.WriteEvent(ctx, []byte(`{"id":"b"}`), nil); err != nil {
		t.Fatalf("write b: %v", err)
	}
	if err := rawSink.Flush(ctx); err == nil {
		t.Fatalf("expected Flush error while DB is failing")
	}

	// Recover and flush again; previously failed batch must still be intact.
	drv.failAllExecs.Store(false)
	if err := rawSink.Flush(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}

	got := drv.committedRows()
	if len(got) != 2 || got[0] != `{"id":"a"}` || got[1] != `{"id":"b"}` {
		t.Fatalf("unexpected rows after flush recovery: %v", got)
	}
}

func TestSyncBatchRestoredAfterExecBatchFailureInPeriodicFlush(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	rawSink, err := New(Config{
		DB:            db,
		Table:         "events",
		BatchSize:     10,
		FlushInterval: 15 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"id":"p1"}`), nil); err != nil {
		t.Fatalf("write p1: %v", err)
	}

	// Wait for periodicFlush to fail at least once.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		hasErr := s.lastErr != nil
		s.mu.Unlock()
		if hasErr {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	s.mu.Lock()
	hasErr := s.lastErr != nil
	s.mu.Unlock()
	if !hasErr {
		t.Fatalf("expected periodicFlush to record error")
	}

	// Recover and wait for periodicFlush to persist the restored batch.
	drv.failAllExecs.Store(false)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(drv.committedRows()) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	got := drv.committedRows()
	if len(got) != 1 || got[0] != `{"id":"p1"}` {
		t.Fatalf("expected periodicFlush to persist restored row, got: %v", got)
	}
}

func TestSyncBatchRetentionIsBoundedOnPermanentErrors(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	var (
		dropMu    sync.Mutex
		dropTotal int
		dropErrs  []error
	)
	rawSink, err := New(Config{
		DB:        db,
		Table:     "events",
		BatchSize: 2,
		OnDrop: func(dropped int, err error) {
			dropMu.Lock()
			dropTotal += dropped
			dropErrs = append(dropErrs, err)
			dropMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	s.maxRetained = 4
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	for i := 0; i < 10; i++ {
		err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"id":%d}`, i)), nil)
		if i >= 1 && err == nil {
			t.Fatalf("write %d: expected failure while DB is failing", i)
		}
	}

	s.mu.Lock()
	bufLen := len(s.buffer)
	s.mu.Unlock()
	if bufLen != s.maxRetained {
		t.Fatalf("buffer length mismatch: got=%d want=%d", bufLen, s.maxRetained)
	}

	const wantDropped = 6
	dropMu.Lock()
	gotDropTotal := dropTotal
	gotDropErrs := len(dropErrs)
	var firstDropErr error
	if gotDropErrs > 0 {
		firstDropErr = dropErrs[0]
	}
	dropMu.Unlock()
	if gotDropTotal != wantDropped {
		t.Fatalf("OnDrop total mismatch: got=%d want=%d", gotDropTotal, wantDropped)
	}
	if got := s.DroppedEvents(); got != wantDropped {
		t.Fatalf("DroppedEvents mismatch: got=%d want=%d", got, wantDropped)
	}
	if firstDropErr == nil || !strings.Contains(firstDropErr.Error(), "dropped") {
		t.Fatalf("expected descriptive drop error in OnDrop callback, got %v", firstDropErr)
	}

	// Sticky drop error must remain visible across repeated WriteEvent calls
	// until a flush succeeds.
	s.batchSize = 100
	for i := 0; i < 2; i++ {
		err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"sticky":%d}`, i)), nil)
		if err == nil || !strings.Contains(err.Error(), "dropped") {
			t.Fatalf("sticky WriteEvent #%d: expected sticky drop error, got %v", i, err)
		}
	}

	// Recover DB and flush: Flush surfaces the sticky drop error while
	// persisting the retained rows and clearing the error for future writes.
	drv.failAllExecs.Store(false)
	flushErr := s.Flush(ctx)
	if flushErr == nil || !strings.Contains(flushErr.Error(), "dropped") {
		t.Fatalf("expected Flush after recovery to surface prior drop error, got %v", flushErr)
	}
	if err := s.WriteEvent(ctx, []byte(`{"id":"recovered"}`), nil); err != nil {
		t.Fatalf("WriteEvent after successful recovery flush should succeed, got %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush after recovery should succeed, got %v", err)
	}
}

func TestExecBatchPreparedRetriesAtomicallyWithoutDuplicates(t *testing.T) {
	drv := &faultDriver{
		failExecAt:  2, // fail on 2nd row of the 3-row batch during 1st attempt
		failExecErr: errors.New("database is locked"),
	}
	db := openFaultDB(t, drv)

	rawSink, err := New(Config{
		DB:            db,
		Table:         "events",
		BatchSize:     3,
		WriterLoop:    true,
		RetryAttempts: 2,
		RetryBackoff:  1 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		if err := rawSink.WriteEvent(ctx, []byte(fmt.Sprintf(`{"seq":%d}`, i)), nil); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := rawSink.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if err := rawSink.Close(ctx); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	got := drv.committedRows()
	if len(got) != 3 {
		t.Fatalf("expected exactly 3 committed rows with zero duplicates, got %d: %v", len(got), got)
	}
	for i := 1; i <= 3; i++ {
		want := fmt.Sprintf(`{"seq":%d}`, i)
		if got[i-1] != want {
			t.Fatalf("row %d mismatch: want %s, got %s", i-1, want, got[i-1])
		}
	}
	if drv.rollbackCnt.Load() < 1 {
		t.Fatalf("expected failed mid-batch attempt to roll back transaction")
	}
}

func TestWriterLoopRetainsFailedBatchUntilRecovery(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       2,
		WriterLoop:      true,
		WriterQueueSize: 16,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	ctx := context.Background()
	if err := rawSink.WriteEvent(ctx, []byte(`{"id":"w1"}`), nil); err != nil {
		t.Fatalf("write w1: %v", err)
	}
	if err := rawSink.WriteEvent(ctx, []byte(`{"id":"w2"}`), nil); err != nil {
		t.Fatalf("write w2: %v", err)
	}
	if err := rawSink.Flush(ctx); err == nil {
		t.Fatalf("expected Flush error while DB is failing")
	}

	// Recover and flush; retained batch must be persisted.
	drv.failAllExecs.Store(false)
	if err := rawSink.Flush(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}
	if err := rawSink.Close(ctx); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	got := drv.committedRows()
	if len(got) != 2 || got[0] != `{"id":"w1"}` || got[1] != `{"id":"w2"}` {
		t.Fatalf("unexpected rows after writer-loop recovery: %v", got)
	}
}

func TestWriterLoopFlushIsOrderedDrainBarrierPrepared(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (raw TEXT)`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       100,
		WriterLoop:      true,
		WriterQueueSize: 256,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	const total = 150
	for i := 0; i < total; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"seq":%d}`, i)), nil); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	assertRowCount(t, db, total)
}

func TestWriterLoopFlushIsOrderedDrainBarrierAppender(t *testing.T) {
	db := openDuckDB(t)
	mustExec(t, db, `CREATE TABLE events (raw VARCHAR)`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       100,
		WriterLoop:      true,
		UseAppender:     true,
		WriterQueueSize: 256,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	const total = 150
	for i := 0; i < total; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"seq":%d}`, i)), nil); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	assertRowCount(t, db, total)
}

func TestWriterLoopInitFailureFailsFastWithoutDeadlock(t *testing.T) {
	cases := []struct {
		name         string
		expectNewErr bool
		setup        func(t *testing.T) Config
	}{
		{
			name: "db.Prepare fails on missing table",
			setup: func(t *testing.T) Config {
				db := openDuckDB(t)
				return Config{
					DB:              db,
					Table:           "nonexistent_table",
					BatchSize:       2,
					WriterLoop:      true,
					WriterQueueSize: 4,
				}
			},
		},
		{
			name:         "db.Conn fails on closed DB with UseAppender",
			expectNewErr: true,
			setup: func(t *testing.T) Config {
				db := openDuckDB(t)
				_ = db.Close()
				return Config{
					DB:              db,
					Table:           "events",
					BatchSize:       2,
					WriterLoop:      true,
					UseAppender:     true,
					WriterQueueSize: 4,
				}
			},
		},
		{
			name:         "NewAppenderFromConn fails on missing table",
			expectNewErr: true,
			setup: func(t *testing.T) Config {
				db := openDuckDB(t)
				return Config{
					DB:              db,
					Table:           "nonexistent_appender_table",
					BatchSize:       2,
					WriterLoop:      true,
					UseAppender:     true,
					WriterQueueSize: 4,
				}
			},
		},
		{
			name: "NewAppenderFromConn fails on view",
			setup: func(t *testing.T) Config {
				db := openDuckDB(t)
				mustExec(t, db, `CREATE TABLE base_events (raw TEXT)`)
				mustExec(t, db, `CREATE VIEW events_view AS SELECT raw FROM base_events`)
				return Config{
					DB:              db,
					Table:           "events_view",
					BatchSize:       2,
					WriterLoop:      true,
					UseAppender:     true,
					WriterQueueSize: 4,
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawSink, err := New(tc.setup(t))
			if tc.expectNewErr {
				if err == nil {
					_ = rawSink.Close(context.Background())
					t.Fatalf("expected New to fail fast")
				}
				return
			}
			if err != nil {
				t.Fatalf("new sink: %v", err)
			}
			s := rawSink.(*sink)

			// Wait for the worker to exit on init failure.
			select {
			case <-s.workerDone:
			case <-time.After(2 * time.Second):
				t.Fatal("worker did not exit after init failure")
			}

			// Multiple consecutive WriteEvent and Flush calls must all fail fast
			// with the worker error and never block.
			for i := 0; i < 5; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				writeErr := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"i":%d}`, i)), nil)
				cancel()
				if writeErr == nil {
					t.Fatalf("WriteEvent #%d unexpectedly succeeded after worker init failure", i)
				}
				if errors.Is(writeErr, context.DeadlineExceeded) {
					t.Fatalf("WriteEvent #%d blocked until deadline", i)
				}

				ctx, cancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
				flushErr := s.Flush(ctx)
				cancel()
				if flushErr == nil {
					t.Fatalf("Flush #%d unexpectedly succeeded after worker init failure", i)
				}
				if errors.Is(flushErr, context.DeadlineExceeded) {
					t.Fatalf("Flush #%d blocked until deadline", i)
				}
			}

			if closeErr := s.Close(context.Background()); closeErr == nil {
				t.Fatalf("expected Close to surface worker init error")
			}
		})
	}
}

func TestAppenderPreservesErrorsOnConstraintFailure(t *testing.T) {
	db := openDuckDB(t)
	mustExec(t, db, `CREATE TABLE events (id VARCHAR NOT NULL CHECK (id != 'bad'))`)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       10,
		WriterLoop:      true,
		UseAppender:     true,
		WriterQueueSize: 32,
		Schema: map[string]string{
			"id": "id",
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"id":"good"}`), nil); err != nil {
		t.Fatalf("write good: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"id":"bad"}`), nil); err != nil {
		t.Fatalf("write bad: %v", err)
	}

	if err := s.Flush(ctx); err == nil {
		t.Fatalf("expected Flush to return constraint error from appender")
	}

	// Close should also surface the error from the retained unflushed batch.
	if err := s.Close(ctx); err == nil {
		t.Fatalf("expected Close to surface error for retained failing batch")
	}
}

func TestConcurrentWriteEventAndCloseRaceFree(t *testing.T) {
	modes := []struct {
		name  string
		setup func(t *testing.T) (*sql.DB, Config)
	}{
		{
			name: "direct",
			setup: func(t *testing.T) (*sql.DB, Config) {
				db := openSQLiteDB(t)
				mustExec(t, db, `CREATE TABLE events (raw TEXT)`)
				return db, Config{
					DB:        db,
					Table:     "events",
					BatchSize: 1,
				}
			},
		},
		{
			name: "sync-batched",
			setup: func(t *testing.T) (*sql.DB, Config) {
				db := openSQLiteDB(t)
				mustExec(t, db, `CREATE TABLE events (raw TEXT)`)
				return db, Config{
					DB:            db,
					Table:         "events",
					BatchSize:     8,
					FlushInterval: 10 * time.Millisecond,
				}
			},
		},
		{
			name: "writer-loop-prepared",
			setup: func(t *testing.T) (*sql.DB, Config) {
				db := openSQLiteDB(t)
				mustExec(t, db, `CREATE TABLE events (raw TEXT)`)
				return db, Config{
					DB:              db,
					Table:           "events",
					BatchSize:       16,
					FlushInterval:   10 * time.Millisecond,
					WriterLoop:      true,
					WriterQueueSize: 128,
				}
			},
		},
		{
			name: "writer-loop-appender",
			setup: func(t *testing.T) (*sql.DB, Config) {
				db := openDuckDB(t)
				mustExec(t, db, `CREATE TABLE events (raw VARCHAR)`)
				return db, Config{
					DB:              db,
					Table:           "events",
					BatchSize:       16,
					FlushInterval:   10 * time.Millisecond,
					WriterLoop:      true,
					UseAppender:     true,
					WriterQueueSize: 128,
				}
			},
		},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			db, cfg := mode.setup(t)
			s, err := New(cfg)
			if err != nil {
				t.Fatalf("new sink: %v", err)
			}

			const writers = 8
			var acked atomic.Int64
			var unexpectedErr atomic.Value
			var wg sync.WaitGroup
			ctx := context.Background()

			wg.Add(writers)
			for w := 0; w < writers; w++ {
				w := w
				go func() {
					defer wg.Done()
					for i := 0; i < 100; i++ {
						err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, w, i)), nil)
						if err == nil {
							acked.Add(1)
							continue
						}
						if !strings.Contains(err.Error(), "duckdb sink closed") {
							unexpectedErr.Store(err)
						}
						return
					}
				}()
			}

			// Close concurrently while writers are active.
			time.Sleep(5 * time.Millisecond)
			if err := s.Close(ctx); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			wg.Wait()

			if v := unexpectedErr.Load(); v != nil {
				t.Fatalf("unexpected write error during concurrent Close: %v", v)
			}

			got := rowCount(t, db)
			want := int(acked.Load())
			if got != want {
				t.Fatalf("dropped acknowledged events: persisted=%d acknowledged=%d", got, want)
			}
		})
	}
}

func TestAppenderSQLFallbackSingleConnPoolNoDeadlock(t *testing.T) {
	connector, err := goduckdb.NewConnector("", nil)
	if err != nil {
		t.Fatalf("new duckdb connector: %v", err)
	}
	defer connector.Close()

	adminDB := sql.OpenDB(connector)
	defer adminDB.Close()
	mustExec(t, adminDB, `CREATE TABLE events (raw VARCHAR)`)

	sinkDB := sql.OpenDB(connector)
	defer sinkDB.Close()
	sinkDB.SetMaxOpenConns(1)
	sinkDB.SetMaxIdleConns(1)

	s, err := New(Config{
		DB:              sinkDB,
		Table:           "events",
		BatchSize:       10,
		WriterLoop:      true,
		UseAppender:     true,
		WriterQueueSize: 32,
		WriteTimeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"id":"initial"}`), nil); err != nil {
		t.Fatalf("write initial: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("initial flush: %v", err)
	}
	assertRowCount(t, adminDB, 1)

	// Buffer a row in the open 1-column Appender, then evolve the table schema
	// so appender.Flush() fails and replay AppendRow fails while connection-scoped
	// SQL fallback (INSERT INTO "events" ("raw") VALUES (?)) succeeds.
	if err := s.WriteEvent(ctx, []byte(`{"id":"fallback-1"}`), nil); err != nil {
		t.Fatalf("write fallback-1: %v", err)
	}
	mustExec(t, adminDB, `ALTER TABLE events ADD COLUMN extra VARCHAR DEFAULT 'ok'`)

	start := time.Now()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush via SQL fallback failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Fatalf("SQL fallback blocked too long (%v), possible single-conn pool deadlock", elapsed)
	}
	assertRowCount(t, adminDB, 2)

	// Subsequent writes should continue succeeding via fallback without deadlocking.
	if err := s.WriteEvent(ctx, []byte(`{"id":"fallback-2"}`), nil); err != nil {
		t.Fatalf("write fallback-2: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("second flush failed: %v", err)
	}
	assertRowCount(t, adminDB, 3)
}

func TestAppenderCloseRunsSQLFallbackOnFlushFailure(t *testing.T) {
	connector, err := goduckdb.NewConnector("", nil)
	if err != nil {
		t.Fatalf("new duckdb connector: %v", err)
	}
	defer connector.Close()

	adminDB := sql.OpenDB(connector)
	defer adminDB.Close()
	mustExec(t, adminDB, `CREATE TABLE events (raw VARCHAR)`)

	sinkDB := sql.OpenDB(connector)
	defer sinkDB.Close()
	sinkDB.SetMaxOpenConns(1)
	sinkDB.SetMaxIdleConns(1)

	s, err := New(Config{
		DB:              sinkDB,
		Table:           "events",
		BatchSize:       10,
		WriterLoop:      true,
		UseAppender:     true,
		WriterQueueSize: 32,
		WriteTimeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"id":"before-alter"}`), nil); err != nil {
		t.Fatalf("write before-alter: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("initial flush: %v", err)
	}
	assertRowCount(t, adminDB, 1)

	// Queue events that will only be flushed during Close(ctx).
	if err := s.WriteEvent(ctx, []byte(`{"id":"close-1"}`), nil); err != nil {
		t.Fatalf("write close-1: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"id":"close-2"}`), nil); err != nil {
		t.Fatalf("write close-2: %v", err)
	}

	// Alter the table so appender.Flush() fails during stopCh drain, forcing
	// Close(ctx) to fall through to connection-scoped SQL fallback.
	mustExec(t, adminDB, `ALTER TABLE events ADD COLUMN extra VARCHAR DEFAULT 'ok'`)

	closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Close(closeCtx); err != nil {
		t.Fatalf("Close failed during Appender SQL fallback drain: %v", err)
	}
	assertRowCount(t, adminDB, 3)
}

func TestCloseHonorsContextDeadlineAcrossModes(t *testing.T) {
	t.Run("sync-batch", func(t *testing.T) {
		drv := &faultDriver{
			blockExec: make(chan struct{}),
		}
		defer close(drv.blockExec)
		db := openFaultDB(t, drv)

		s, err := New(Config{
			DB:           db,
			Table:        "events",
			BatchSize:    10,
			WriteTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("new sink: %v", err)
		}
		if err := s.WriteEvent(context.Background(), []byte(`{"id":"1"}`), nil); err != nil {
			t.Fatalf("write: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}
	})

	t.Run("sync-batch-periodic", func(t *testing.T) {
		drv := &faultDriver{
			blockExec:   make(chan struct{}),
			execStarted: make(chan struct{}),
		}
		defer close(drv.blockExec)
		db := openFaultDB(t, drv)

		s, err := New(Config{
			DB:            db,
			Table:         "events",
			BatchSize:     10,
			FlushInterval: 5 * time.Millisecond,
			WriteTimeout:  5 * time.Second,
		})
		if err != nil {
			t.Fatalf("new sink: %v", err)
		}
		if err := s.WriteEvent(context.Background(), []byte(`{"id":"1"}`), nil); err != nil {
			t.Fatalf("write: %v", err)
		}

		select {
		case <-drv.execStarted:
		case <-time.After(time.Second):
			t.Fatal("periodicFlush did not start executing")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}
	})

	t.Run("writer-loop", func(t *testing.T) {
		drv := &faultDriver{
			blockExec:   make(chan struct{}),
			execStarted: make(chan struct{}),
		}
		defer close(drv.blockExec)
		db := openFaultDB(t, drv)

		rawSink, err := New(Config{
			DB:              db,
			Table:           "events",
			BatchSize:       1,
			WriterLoop:      true,
			WriterQueueSize: 8,
			WriteTimeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("new sink: %v", err)
		}
		s := rawSink.(*sink)

		if err := s.WriteEvent(context.Background(), []byte(`{"id":"1"}`), nil); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case <-drv.execStarted:
		case <-time.After(time.Second):
			t.Fatal("writerWorker did not start executing")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}

		// Lifecycle cancellation should unblock writerWorker promptly.
		select {
		case <-s.workerDone:
		case <-time.After(time.Second):
			t.Fatal("writerWorker did not exit after Close deadline cancellation")
		}
	})

	t.Run("writer-loop-appender", func(t *testing.T) {
		db := openDuckDB(t)
		db.SetMaxOpenConns(1)
		mustExec(t, db, `CREATE TABLE events (raw VARCHAR)`)

		lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
		s := &sink{
			db:              db,
			table:           `"events"`,
			rawColumn:       `"raw"`,
			rawColumnName:   "raw",
			rawQuery:        `INSERT INTO "events" ("raw") VALUES (?)`,
			insertQuery:     `INSERT INTO "events" ("raw") VALUES (?)`,
			batchSize:       10,
			batchEnabled:    true,
			writerLoop:      true,
			useAppender:     true,
			writeTimeout:    5 * time.Second,
			maxRetained:     1024,
			flushMu:         make(chan struct{}, 1),
			closingCh:       make(chan struct{}),
			stopCh:          make(chan struct{}),
			workerDone:      make(chan struct{}),
			writerCh:        make(chan []any, 8),
			flushCh:         make(chan chan error),
			lifecycleCtx:    lifecycleCtx,
			lifecycleCancel: lifecycleCancel,
		}
		if err := s.resolveAppenderMapping(context.Background()); err != nil {
			lifecycleCancel()
			t.Fatalf("resolve appender mapping: %v", err)
		}

		// Hold the single connection so writerWorkerAppender blocks in s.db.Conn(s.lifecycleCtx).
		holdConn, err := db.Conn(context.Background())
		if err != nil {
			lifecycleCancel()
			t.Fatalf("acquire hold conn: %v", err)
		}
		defer holdConn.Close()

		s.stopWG.Add(1)
		go s.writerWorker()

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}

		// Lifecycle cancellation should unblock s.db.Conn and exit writerWorkerAppender.
		select {
		case <-s.workerDone:
		case <-time.After(time.Second):
			t.Fatal("writerWorkerAppender did not exit after Close deadline cancellation")
		}
	})
}

func TestWriterLoopRetentionReportsDropsAndKeepsErrorStickyUntilRecovery(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	var (
		dropMu    sync.Mutex
		dropTotal int
		dropErrs  []error
	)
	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       6,
		WriterLoop:      true,
		WriterQueueSize: 16,
		OnDrop: func(dropped int, err error) {
			dropMu.Lock()
			dropTotal += dropped
			dropErrs = append(dropErrs, err)
			dropMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	s.maxRetained = 4
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	for i := 0; i < 6; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"id":%d}`, i)), nil); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected Flush error while DB is failing")
	}

	const wantDropped = 2
	dropMu.Lock()
	gotDropTotal := dropTotal
	gotDropErrs := len(dropErrs)
	var firstDropErr error
	if gotDropErrs > 0 {
		firstDropErr = dropErrs[0]
	}
	dropMu.Unlock()

	if gotDropTotal != wantDropped {
		t.Fatalf("OnDrop total mismatch: got=%d want=%d", gotDropTotal, wantDropped)
	}
	if got := s.DroppedEvents(); got != wantDropped {
		t.Fatalf("DroppedEvents mismatch: got=%d want=%d", got, wantDropped)
	}
	if firstDropErr == nil || !strings.Contains(firstDropErr.Error(), "dropped") {
		t.Fatalf("expected descriptive drop error in OnDrop, got %v", firstDropErr)
	}

	// Multiple consecutive WriteEvent calls must all surface the sticky error
	// rather than clearing it after the first caller.
	for i := 0; i < 3; i++ {
		err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"after_drop":%d}`, i)), nil)
		if err == nil {
			t.Fatalf("WriteEvent #%d: expected sticky error before recovery", i)
		}
		if !strings.Contains(err.Error(), "dropped") {
			t.Fatalf("WriteEvent #%d: expected drop error to remain surfaced, got %v", i, err)
		}
	}

	// Recover DB and flush; the 4 retained newest rows should commit and clear
	// the sticky error for subsequent writes.
	drv.failAllExecs.Store(false)
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush after recovery failed: %v", err)
	}
	got := drv.committedRows()
	if len(got) != 4 || got[0] != `{"id":2}` || got[3] != `{"id":5}` {
		t.Fatalf("unexpected retained rows after recovery: %v", got)
	}

	if err := s.WriteEvent(ctx, []byte(`{"id":"recovered"}`), nil); err != nil {
		t.Fatalf("WriteEvent after recovery should succeed, got %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("second Flush after recovery failed: %v", err)
	}
	if len(drv.committedRows()) != 5 {
		t.Fatalf("expected 5 total committed rows, got %d", len(drv.committedRows()))
	}
}

func TestIsPoisonRowErrorClassification(t *testing.T) {
	poisonCases := []error{
		errors.New(`Constraint Error: Duplicate key "evt-1" violates unique constraint`),
		errors.New(`Constraint Error: Duplicate key "evt-1" violates primary key constraint`),
		errors.New(`Constraint Error: NOT NULL constraint failed: events.event_id`),
		errors.New(`Constraint Error: CHECK constraint failed: events`),
		errors.New(`Constraint Error: Violates foreign key constraint`),
		errors.New(`UNIQUE constraint failed: events.event_id`),
		errors.New(`NOT NULL constraint failed: events.event_id`),
		errors.New(`CHECK constraint failed: score >= 0`),
		errors.New(`Conversion Error: Could not convert string 'abc' to INT32`),
		errors.New(`duckdb: cannot convert value to INTEGER`),
		errors.New(`datatype mismatch`),
		errors.New(`Out of Range Error: Overflow in cast`),
		errors.New(`Invalid Input Error: malformed timestamp`),
	}
	for _, err := range poisonCases {
		if !isPoisonRowError(err) {
			t.Errorf("expected isPoisonRowError(%q) == true", err)
		}
	}

	nonPoisonCases := []error{
		nil,
		context.Canceled,
		context.DeadlineExceeded,
		errors.New("permanent write failure"),
		errors.New("database is locked"),
		errors.New("database table is busy"),
		errors.New("temporary failure"),
		errors.New("i/o timeout"),
		errors.New("disk full"),
		errors.New("no space left on device"),
		errors.New("out of memory"),
		errors.New("I/O error writing database"),
		errors.New("attempt to write a readonly database"),
		errors.New("connection refused"),
		errors.New("no such table: events"),
	}
	for _, err := range nonPoisonCases {
		if isPoisonRowError(err) {
			t.Errorf("expected isPoisonRowError(%v) == false", err)
		}
	}
}

func TestWriterLoopAutoRecoversWithZeroFlushInterval(t *testing.T) {
	drv := &faultDriver{}
	drv.failAllExecs.Store(true)
	db := openFaultDB(t, drv)

	s, err := New(Config{
		DB:              db,
		Table:           "events",
		BatchSize:       2,
		FlushInterval:   0,
		WriterLoop:      true,
		WriterQueueSize: 8,
		RetryBackoff:    10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := s.WriteEvent(ctx, []byte(fmt.Sprintf(`{"id":%d}`, i)), nil); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}

	// Wait for the batch flush to fail and make the error sticky.
	deadline := time.Now().Add(2 * time.Second)
	for !s.(*sink).hasErr.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for sticky flush error")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := s.WriteEvent(ctx, []byte(`{"id":"blocked"}`), nil); err == nil || !strings.Contains(err.Error(), "permanent write failure") {
		t.Fatalf("expected sticky permanent write failure error, got: %v", err)
	}

	// Recover DB without calling Flush; the bounded retry timer must commit
	// retained rows automatically even though FlushInterval == 0.
	drv.failAllExecs.Store(false)

	deadline = time.Now().Add(2 * time.Second)
	for len(drv.committedRows()) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for automatic retry commit; got %d rows", len(drv.committedRows()))
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Subsequent writes must succeed now that retained rows committed.
	if err := s.WriteEvent(ctx, []byte(`{"id":"after-recovery"}`), nil); err != nil {
		t.Fatalf("WriteEvent after automatic recovery failed: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush after automatic recovery failed: %v", err)
	}
	if got := len(drv.committedRows()); got != 3 {
		t.Fatalf("expected 3 committed rows, got %d (%v)", got, drv.committedRows())
	}
	if got := s.(*sink).DroppedEvents(); got != 0 {
		t.Fatalf("expected 0 dropped events on transient outage recovery, got %d", got)
	}
}

func TestWriterLoopPreparedIsolatesPoisonRows(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (event_id TEXT UNIQUE NOT NULL, score INTEGER CHECK(score >= 0), raw TEXT)`)

	var (
		dropMu    sync.Mutex
		dropTotal int
		dropErrs  []error
	)
	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		StoreRaw:        true,
		RawColumn:       "raw",
		BatchSize:       3,
		FlushInterval:   0,
		WriterLoop:      true,
		WriterQueueSize: 16,
		RetryBackoff:    10 * time.Millisecond,
		Schema: map[string]string{
			"event_id": "event_id",
			"score":    "score",
		},
		OnDrop: func(dropped int, err error) {
			dropMu.Lock()
			dropTotal += dropped
			dropErrs = append(dropErrs, err)
			dropMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

	ctx := context.Background()
	// Seed a row so a duplicate triggers a UNIQUE constraint violation.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-seed","score":10}`), nil); err != nil {
		t.Fatalf("write seed: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush seed: %v", err)
	}
	assertRowCount(t, db, 1)

	// Send a full batch containing two valid rows and one duplicate poison row.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-good-1","score":1}`), nil); err != nil {
		t.Fatalf("write good-1: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-seed","score":2}`), nil); err != nil {
		t.Fatalf("write dup: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-good-2","score":3}`), nil); err != nil {
		t.Fatalf("write good-2: %v", err)
	}

	// Flush must report the poison drop error while valid rows are already committed.
	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected Flush to surface poison-row drop error")
	}
	assertRowCount(t, db, 3)

	// A second Flush with no new healthy batch must still surface lastDropErr.
	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected lastDropErr to remain visible to Flush until healthy batch commits")
	}

	// New WriteEvent calls must NOT be blocked once poison rows are evicted.
	// Also exercise CHECK constraint poison row alongside a valid row.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-bad-check","score":-5}`), nil); err != nil {
		t.Fatalf("WriteEvent should not be blocked after poison isolation: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-good-3","score":4}`), nil); err != nil {
		t.Fatalf("write good-3: %v", err)
	}
	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected Flush to surface CHECK constraint poison drop error")
	}
	assertRowCount(t, db, 4)

	dropMu.Lock()
	gotDrops := dropTotal
	gotDropErrCount := len(dropErrs)
	dropMu.Unlock()
	if gotDrops != 2 || s.DroppedEvents() != 2 || gotDropErrCount != 2 {
		t.Fatalf("expected 2 poison drops, got total=%d metric=%d callbacks=%d", gotDrops, s.DroppedEvents(), gotDropErrCount)
	}

	// A subsequent healthy batch commits and clears lastDropErr so Flush and Close return nil.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-healthy","score":9}`), nil); err != nil {
		t.Fatalf("write healthy: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush after healthy batch should succeed, got: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close after healthy batch should succeed, got: %v", err)
	}
	assertRowCount(t, db, 5)
}

func TestCloseHonorsDeadlineWithBlockedConcurrentWriters(t *testing.T) {
	t.Run("writer-loop-full-queue-and-flush", func(t *testing.T) {
		drv := &faultDriver{
			blockExec:   make(chan struct{}),
			execStarted: make(chan struct{}),
		}
		defer close(drv.blockExec)
		db := openFaultDB(t, drv)

		rawSink, err := New(Config{
			DB:              db,
			Table:           "events",
			BatchSize:       1,
			WriterLoop:      true,
			WriterQueueSize: 1,
			WriteTimeout:    5 * time.Second,
		})
		if err != nil {
			t.Fatalf("new sink: %v", err)
		}
		s := rawSink.(*sink)

		// Event 1 enters writerWorker and blocks inside execBatchPrepared.
		if err := s.WriteEvent(context.Background(), []byte(`{"id":"1"}`), nil); err != nil {
			t.Fatalf("write 1: %v", err)
		}
		select {
		case <-drv.execStarted:
		case <-time.After(time.Second):
			t.Fatal("writerWorker did not start executing")
		}

		// Event 2 fills the capacity-1 writerCh buffer.
		if err := s.WriteEvent(context.Background(), []byte(`{"id":"2"}`), nil); err != nil {
			t.Fatalf("write 2: %v", err)
		}

		// Event 3 blocks trying to send to the full writerCh, and Flush blocks on flushCh.
		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- s.WriteEvent(context.Background(), []byte(`{"id":"3"}`), nil)
		}()
		flushErrCh := make(chan error, 1)
		go func() {
			flushErrCh <- s.Flush(context.Background())
		}()

		// Give the goroutines a moment to block on writerCh and flushCh.
		time.Sleep(20 * time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}

		select {
		case err := <-writeErrCh:
			if err == nil {
				t.Fatal("expected blocked WriteEvent to return an error on Close")
			}
		case <-time.After(time.Second):
			t.Fatal("blocked WriteEvent did not unblock on Close")
		}
		select {
		case err := <-flushErrCh:
			if err == nil {
				t.Fatal("expected blocked Flush to return an error on Close")
			}
		case <-time.After(time.Second):
			t.Fatal("blocked Flush did not unblock on Close")
		}
		select {
		case <-s.workerDone:
		case <-time.After(time.Second):
			t.Fatal("writerWorker did not exit after Close deadline cancellation")
		}
	})

	t.Run("sync-batch-blocked-writer-and-flush", func(t *testing.T) {
		drv := &faultDriver{
			blockExec:   make(chan struct{}),
			execStarted: make(chan struct{}),
		}
		unblockOnce := sync.Once{}
		unblock := func() { unblockOnce.Do(func() { close(drv.blockExec) }) }
		defer unblock()
		db := openFaultDB(t, drv)

		s, err := New(Config{
			DB:           db,
			Table:        "events",
			BatchSize:    2,
			WriteTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("new sink: %v", err)
		}

		if err := s.WriteEvent(context.Background(), []byte(`{"id":"1"}`), nil); err != nil {
			t.Fatalf("write 1: %v", err)
		}

		// Second write triggers execBatch and blocks on blockExec while holding flushMu.
		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- s.WriteEvent(context.Background(), []byte(`{"id":"2"}`), nil)
		}()
		select {
		case <-drv.execStarted:
		case <-time.After(time.Second):
			t.Fatal("sync-batch WriteEvent did not start executing")
		}

		// Concurrent Flush blocks waiting for flushMu.
		flushErrCh := make(chan error, 1)
		go func() {
			flushErrCh <- s.Flush(context.Background())
		}()
		time.Sleep(20 * time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}

		// Flush must unblock immediately when closingCh closes.
		select {
		case err := <-flushErrCh:
			if err == nil {
				t.Fatal("expected blocked Flush to return error on Close")
			}
		case <-time.After(time.Second):
			t.Fatal("blocked Flush did not unblock on Close")
		}

		// Release the hung DB call and ensure the in-flight WriteEvent finishes cleanly.
		unblock()
		select {
		case <-writeErrCh:
		case <-time.After(time.Second):
			t.Fatal("blocked WriteEvent did not exit after DB unblocked")
		}
	})

	t.Run("ownsDB-defers-close-until-inFlight-and-workers-exit", func(t *testing.T) {
		drv := &faultDriver{
			blockExec:   make(chan struct{}),
			execStarted: make(chan struct{}),
		}
		unblockOnce := sync.Once{}
		unblock := func() { unblockOnce.Do(func() { close(drv.blockExec) }) }
		defer unblock()

		drvName := fmt.Sprintf("fault_duckdb_owns_%d", faultDriverSeq.Add(1))
		sql.Register(drvName, drv)

		s, err := New(Config{
			Driver:       drvName,
			DSN:          "ignored",
			Table:        "events",
			BatchSize:    1,
			WriteTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("new sink: %v", err)
		}

		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- s.WriteEvent(context.Background(), []byte(`{"id":"1"}`), nil)
		}()
		select {
		case <-drv.execStarted:
		case <-time.After(time.Second):
			t.Fatal("direct WriteEvent did not start executing")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		closeErr := s.Close(ctx)
		elapsed := time.Since(start)
		if !errors.Is(closeErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", closeErr)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close exceeded caller deadline: %v", elapsed)
		}

		unblock()
		select {
		case <-writeErrCh:
		case <-time.After(time.Second):
			t.Fatal("in-flight WriteEvent did not exit after DB unblocked")
		}
	})
}
