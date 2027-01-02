package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/marcboeker/go-duckdb"
)

func openRealDuckDB(t *testing.T, maxOpenConns int) *sql.DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.duckdb")
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	if maxOpenConns > 0 {
		db.SetMaxOpenConns(maxOpenConns)
		db.SetMaxIdleConns(maxOpenConns)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestExecBatchPreparedOnceCommitsAndRollsBackOnRowFailure(t *testing.T) {
	db := openSQLiteDB(t)
	mustExec(t, db, `CREATE TABLE events (event_id TEXT UNIQUE NOT NULL, raw TEXT)`)

	rawSink, err := New(Config{
		DB:         db,
		Table:      "events",
		StoreRaw:   true,
		RawColumn:  "raw",
		BatchSize:  2,
		WriterLoop: true,
		Schema: map[string]string{
			"event_id": "event_id",
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	defer func() { _ = s.Close(context.Background()) }()

	stmt, err := db.Prepare(s.insertQuery)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer stmt.Close()

	ctx := context.Background()
	// Batch 1: both rows succeed and commit in a single transaction.
	batch1 := [][]any{
		{"evt-1", `{"event_id":"evt-1"}`},
		{"evt-2", `{"event_id":"evt-2"}`},
	}
	if err := s.execBatchPreparedOnce(ctx, stmt, batch1); err != nil {
		t.Fatalf("batch 1 should commit cleanly: %v", err)
	}
	assertRowCount(t, db, 2)

	// Batch 2: first row is valid, second row violates UNIQUE constraint.
	// Because execBatchPreparedOnce wraps the batch in a transaction, evt-3 must be rolled back.
	batch2 := [][]any{
		{"evt-3", `{"event_id":"evt-3"}`},
		{"evt-1", `{"event_id":"evt-1"}`},
	}
	if err := s.execBatchPreparedOnce(ctx, stmt, batch2); err == nil {
		t.Fatalf("expected unique constraint error on batch 2")
	}
	assertRowCount(t, db, 2)

	var countEvt3 int
	if err := db.QueryRow(`SELECT count(*) FROM events WHERE event_id = 'evt-3'`).Scan(&countEvt3); err != nil {
		t.Fatalf("query evt-3: %v", err)
	}
	if countEvt3 != 0 {
		t.Fatalf("expected evt-3 to be rolled back, found %d rows", countEvt3)
	}
}

func TestWriterLoopAppenderReversePhysicalColumnOrderE2E(t *testing.T) {
	db := openRealDuckDB(t, 4)
	// Pre-existing table with reversed column order and an extra nullable column.
	mustExec(t, db, `CREATE TABLE events (legacy_note TEXT, raw TEXT, status_code INTEGER, service TEXT, event_id TEXT)`)

	s, err := New(Config{
		DB:            db,
		Table:         "events",
		StoreRaw:      true,
		RawColumn:     "raw",
		BatchSize:     2,
		FlushInterval: 20 * time.Millisecond,
		WriterLoop:    true,
		UseAppender:   true,
		Schema: map[string]string{
			"event_id":    "event_id",
			"service":     "service",
			"status_code": "status_code",
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}

	ctx := context.Background()
	events := []string{
		`{"event_id":"evt-1","service":"payments","status_code":200}`,
		`{"event_id":"evt-2","service":"checkout","status_code":201}`,
		`{"event_id":"evt-3","service":"auth","status_code":401}`,
	}
	for _, ev := range events {
		if err := s.WriteEvent(ctx, []byte(ev), nil); err != nil {
			t.Fatalf("write event %s: %v", ev, err)
		}
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("close sink: %v", err)
	}

	rows, err := db.Query(`SELECT event_id, service, status_code, raw, legacy_note FROM events ORDER BY event_id`)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	defer rows.Close()

	type rowData struct {
		eventID    string
		service    string
		statusCode int
		raw        string
		legacyNote sql.NullString
	}
	var got []rowData
	for rows.Next() {
		var r rowData
		if err := rows.Scan(&r.eventID, &r.service, &r.statusCode, &r.raw, &r.legacyNote); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		got = append(got, r)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(got))
	}
	if got[0].eventID != "evt-1" || got[0].service != "payments" || got[0].statusCode != 200 || got[0].raw != events[0] || got[0].legacyNote.Valid {
		t.Fatalf("row 0 mismatch: %+v", got[0])
	}
	if got[1].eventID != "evt-2" || got[1].service != "checkout" || got[1].statusCode != 201 || got[1].raw != events[1] || got[1].legacyNote.Valid {
		t.Fatalf("row 1 mismatch: %+v", got[1])
	}
	if got[2].eventID != "evt-3" || got[2].service != "auth" || got[2].statusCode != 401 || got[2].raw != events[2] || got[2].legacyNote.Valid {
		t.Fatalf("row 2 mismatch: %+v", got[2])
	}
}

func TestWriterLoopAppenderFailsFastOnSchemaMismatch(t *testing.T) {
	t.Run("missing expected column", func(t *testing.T) {
		db := openRealDuckDB(t, 4)
		mustExec(t, db, `CREATE TABLE events (event_id TEXT, raw TEXT)`)

		_, err := New(Config{
			DB:          db,
			Table:       "events",
			StoreRaw:    true,
			RawColumn:   "raw",
			BatchSize:   4,
			WriterLoop:  true,
			UseAppender: true,
			Schema: map[string]string{
				"event_id": "event_id",
				"service":  "service",
			},
		})
		if err == nil || !strings.Contains(err.Error(), "service") {
			t.Fatalf("expected missing column error for service, got: %v", err)
		}
	})

	t.Run("unmapped non-nullable column", func(t *testing.T) {
		db := openRealDuckDB(t, 4)
		mustExec(t, db, `CREATE TABLE events (event_id TEXT, required_col TEXT NOT NULL, raw TEXT)`)

		_, err := New(Config{
			DB:          db,
			Table:       "events",
			StoreRaw:    true,
			RawColumn:   "raw",
			BatchSize:   4,
			WriterLoop:  true,
			UseAppender: true,
			Schema: map[string]string{
				"event_id": "event_id",
			},
		})
		if err == nil || !strings.Contains(err.Error(), "required_col") {
			t.Fatalf("expected unmapped non-nullable column error for required_col, got: %v", err)
		}
	})
}

func TestWriterLoopAppenderCapturesShutdownDrainError(t *testing.T) {
	db := openRealDuckDB(t, 4)
	mustExec(t, db, `CREATE TABLE events (status_code INTEGER)`)

	s, err := New(Config{
		DB:          db,
		Table:       "events",
		BatchSize:   100,
		WriterLoop:  true,
		UseAppender: true,
		Schema: map[string]string{
			"status_code": "status_code",
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}

	// Send a string for an INTEGER column so Appender.AppendRow fails.
	if err := s.WriteEvent(context.Background(), []byte(`{"status_code":"not-an-int"}`), nil); err != nil {
		t.Fatalf("enqueue event: %v", err)
	}
	if err := s.Close(context.Background()); err == nil {
		t.Fatalf("expected Close to surface AppendRow error")
	}
}

func TestWriterLoopAppenderConcurrentQueriesCheckpointAndParquetExport(t *testing.T) {
	db := openRealDuckDB(t, 4)
	mustExec(t, db, `CREATE TABLE events (event_id TEXT, service TEXT, raw TEXT)`)

	s, err := New(Config{
		DB:            db,
		Table:         "events",
		StoreRaw:      true,
		RawColumn:     "raw",
		BatchSize:     32,
		FlushInterval: 10 * time.Millisecond,
		WriterLoop:    true,
		UseAppender:   true,
		Schema: map[string]string{
			"event_id": "event_id",
			"service":  "service",
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	const totalEvents = 500
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	// Active writer ingesting continuously through writerWorkerAppender.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < totalEvents; i++ {
			payload := fmt.Sprintf(`{"event_id":"evt-%d","service":"svc-%d"}`, i, i%4)
			if err := s.WriteEvent(ctx, []byte(payload), nil); err != nil {
				errCh <- fmt.Errorf("write %d: %w", i, err)
				return
			}
			if i%50 == 0 {
				time.Sleep(2 * time.Millisecond)
			}
		}
	}()

	// Concurrent read queries (simulating LQL queries).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			var count int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM events`).Scan(&count); err != nil {
				errCh <- fmt.Errorf("query %d: %w", i, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Concurrent CHECKPOINT (must not deadlock/starve on the pool) and Parquet COPY export.
	parquetPath := filepath.Join(t.TempDir(), "events.parquet")
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		if _, err := db.ExecContext(ctx, `CHECKPOINT`); err != nil && !strings.Contains(err.Error(), "other write transactions active") {
			errCh <- fmt.Errorf("checkpoint: %w", err)
			return
		}
		copyQuery := fmt.Sprintf(`COPY events TO '%s' (FORMAT PARQUET)`, strings.ReplaceAll(parquetPath, "'", "''"))
		if _, err := db.ExecContext(ctx, copyQuery); err != nil {
			errCh <- fmt.Errorf("parquet export: %w", err)
			return
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent operation failed: %v", err)
	}

	// Flush while writerWorkerAppender is still open (pinning 1 of 4 pool connections)
	// and verify CHECKPOINT succeeds on another pool connection.
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("flush sink: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CHECKPOINT`); err != nil {
		t.Fatalf("checkpoint while appender open failed: %v", err)
	}

	if err := s.Close(ctx); err != nil {
		t.Fatalf("close sink: %v", err)
	}

	if _, err := db.ExecContext(ctx, `CHECKPOINT`); err != nil {
		t.Fatalf("final checkpoint failed: %v", err)
	}

	assertRowCount(t, db, totalEvents)
	info, err := os.Stat(parquetPath)
	if err != nil {
		t.Fatalf("expected exported parquet file: %v", err)
	}
	if info.Size() == 0 {
		t.Fatalf("expected non-empty parquet file")
	}
}

func TestWriterLoopAppenderIsolatesPoisonRowsAndRecoversWithZeroFlushInterval(t *testing.T) {
	db := openRealDuckDB(t, 4)
	mustExec(t, db, `CREATE TABLE events (event_id TEXT UNIQUE NOT NULL, status_code INTEGER, raw TEXT)`)

	var (
		dropMu    sync.Mutex
		dropTotal int
	)
	rawSink, err := New(Config{
		DB:              db,
		Table:           "events",
		StoreRaw:        true,
		RawColumn:       "raw",
		BatchSize:       4,
		FlushInterval:   0,
		WriterLoop:      true,
		UseAppender:     true,
		WriterQueueSize: 16,
		RetryBackoff:    10 * time.Millisecond,
		Schema: map[string]string{
			"event_id":    "event_id",
			"status_code": "status_code",
		},
		OnDrop: func(dropped int, _ error) {
			dropMu.Lock()
			dropTotal += dropped
			dropMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("new appender sink: %v", err)
	}
	s := rawSink.(*sink)

	ctx := context.Background()
	// Write a valid row followed by a type-conversion poison row (count < batchSize
	// with FlushInterval == 0). The bounded retry timer must isolate the poison row
	// automatically and commit the valid row without wedging WriteEvent.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-1","status_code":200}`), nil); err != nil {
		t.Fatalf("write evt-1: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-bad-type","status_code":"not-an-int"}`), nil); err != nil {
		t.Fatalf("write bad-type: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		if s.DroppedEvents() >= 1 && rowCount(t, db) >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for appender poison isolation: drops=%d rows=%d", s.DroppedEvents(), rowCount(t, db))
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Flush must still surface lastDropErr until a subsequent healthy batch commits.
	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected Flush to surface poison drop error before healthy batch")
	}

	// New WriteEvent calls must not be blocked; exercise UNIQUE constraint poison
	// row alongside valid rows as well.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-2","status_code":201}`), nil); err != nil {
		t.Fatalf("WriteEvent should not be blocked after poison isolation: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-1","status_code":202}`), nil); err != nil {
		t.Fatalf("write duplicate evt-1: %v", err)
	}
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-3","status_code":203}`), nil); err != nil {
		t.Fatalf("write evt-3: %v", err)
	}
	if err := s.Flush(ctx); err == nil {
		t.Fatal("expected Flush to surface duplicate key poison drop error")
	}
	assertRowCount(t, db, 3)

	dropMu.Lock()
	gotDrops := dropTotal
	dropMu.Unlock()
	if gotDrops != 2 || s.DroppedEvents() != 2 {
		t.Fatalf("expected 2 poison drops, got callback=%d metric=%d", gotDrops, s.DroppedEvents())
	}

	// A subsequent healthy batch commits (using reopened appender) and clears lastDropErr.
	if err := s.WriteEvent(ctx, []byte(`{"event_id":"evt-4","status_code":204}`), nil); err != nil {
		t.Fatalf("write evt-4: %v", err)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush after healthy batch should succeed, got: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close after healthy batch should succeed, got: %v", err)
	}
	assertRowCount(t, db, 4)
}
