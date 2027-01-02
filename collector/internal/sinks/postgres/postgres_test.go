package postgres

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/projection"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestNewRejectsBlankEncryptionKeyWhenRawEncryptionEnabled(t *testing.T) {
	for _, key := range []string{"", "   ", "\t\n"} {
		_, err := New(context.Background(), Config{
			DSN:        "postgres://user:pass@localhost:5432/test?sslmode=disable",
			EncryptRaw: true,
			EncryptKey: key,
		})
		if err == nil || !strings.Contains(err.Error(), "encrypt_key") {
			t.Fatalf("expected blank encryption key error for key %q, got %v", key, err)
		}
	}
}

func TestNewAllowsRawEncryptionWithKey(t *testing.T) {
	sink, err := New(context.Background(), Config{
		DSN:        "postgres://user:pass@localhost:5432/test?sslmode=disable",
		EncryptRaw: true,
		EncryptKey: "a-valid-encryption-key",
	})
	if err != nil {
		t.Fatalf("expected no error with a valid encryption key, got %v", err)
	}
	if sink == nil {
		t.Fatalf("expected a non-nil sink")
	}
	t.Cleanup(func() { _ = sink.Close(context.Background()) })
}

func TestNewRejectsInvalidTableIdentifier(t *testing.T) {
	_, err := New(context.Background(), Config{
		DSN:   "postgres://user:pass@localhost:5432/test?sslmode=disable",
		Table: "public.events;DROP TABLE x",
	})
	if err == nil {
		t.Fatalf("expected invalid table identifier error")
	}
	if !strings.Contains(err.Error(), "invalid table identifier") {
		t.Fatalf("expected invalid identifier error, got: %v", err)
	}
}

func TestNewRejectsInvalidSchemaPath(t *testing.T) {
	_, err := New(context.Background(), Config{
		DSN:   "postgres://user:pass@localhost:5432/test?sslmode=disable",
		Table: "public.events",
		Schema: map[string]string{
			"status_code": "http..status",
		},
	})
	if err == nil || !strings.Contains(err.Error(), "invalid schema path") {
		t.Fatalf("expected invalid schema path error, got: %v", err)
	}
}

func TestNewRejectsRawColumnConflict(t *testing.T) {
	_, err := New(context.Background(), Config{
		DSN:       "postgres://user:pass@localhost:5432/test?sslmode=disable",
		Table:     "public.events",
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

// Regression test for MASS-0249: sink must not carry a dead "table" field.
// The quoted table name is consumed when building rawQuery/schemaQuery in New,
// so storing it separately was unused state.
func TestSinkHasNoUnusedTableField(t *testing.T) {
	if _, ok := reflect.TypeOf(sink{}).FieldByName("table"); ok {
		t.Fatalf("sink must not carry an unused 'table' field; queries use rawQuery/schemaQuery built from the quoted table name")
	}
}

// Regression test confirming removing the field did not break query
// construction: the quoted table name still flows into the raw query.
func TestNewBuildsRawQueryFromQuotedTable(t *testing.T) {
	got, err := New(context.Background(), Config{
		DSN:   "postgres://user:pass@localhost:5432/test?sslmode=disable",
		Table: "public.events",
	})
	if err != nil {
		t.Fatalf("New() unexpected error: %v", err)
	}
	s, ok := got.(*sink)
	if !ok {
		t.Fatalf("New() returned %T, want *sink", got)
	}
	defer s.Close(context.Background())

	want := `INSERT INTO "public"."events" ("raw") VALUES ($1)`
	if s.rawQuery != want {
		t.Fatalf("rawQuery = %q, want %q", s.rawQuery, want)
	}
}

type fakeBatchResults struct {
	execCalls int
	execErrAt int
	execErr   error
	closeErr  error
	closed    bool
}

func (f *fakeBatchResults) Exec() (pgconn.CommandTag, error) {
	f.execCalls++
	if f.execErr != nil && f.execCalls == f.execErrAt {
		return pgconn.CommandTag{}, f.execErr
	}
	return pgconn.CommandTag{}, nil
}

func (f *fakeBatchResults) Query() (pgx.Rows, error) { return nil, nil }
func (f *fakeBatchResults) QueryRow() pgx.Row        { return nil }
func (f *fakeBatchResults) Close() error {
	f.closed = true
	return f.closeErr
}

type fakePgxPool struct {
	sendBatchCalls int
	lastBatch      *pgx.Batch
	results        *fakeBatchResults
}

func (p *fakePgxPool) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (p *fakePgxPool) SendBatch(_ context.Context, b *pgx.Batch) pgx.BatchResults {
	p.sendBatchCalls++
	p.lastBatch = b
	if p.results == nil {
		p.results = &fakeBatchResults{}
	}
	return p.results
}

func (p *fakePgxPool) Close() {}

func TestNewSatisfiesBatchSink(t *testing.T) {
	got, err := New(context.Background(), Config{
		DSN: "postgres://user:pass@localhost:5432/test?sslmode=disable",
	})
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	t.Cleanup(func() { _ = got.Close(context.Background()) })
	if _, ok := got.(collectorevent.BatchSink); !ok {
		t.Fatalf("expected Postgres sink to satisfy collectorevent.BatchSink")
	}
}

func TestWriteBatchEmptyIsNoop(t *testing.T) {
	pool := &fakePgxPool{}
	s := &sink{
		pool:     pool,
		rawQuery: `INSERT INTO "loza_events" ("raw") VALUES ($1)`,
	}
	if err := s.WriteBatch(context.Background(), nil); err != nil {
		t.Fatalf("WriteBatch(nil) error: %v", err)
	}
	if pool.sendBatchCalls != 0 {
		t.Fatalf("expected 0 SendBatch calls for empty batch, got %d", pool.sendBatchCalls)
	}
}

func TestWriteBatchRawMode(t *testing.T) {
	pool := &fakePgxPool{}
	s := &sink{
		pool:     pool,
		rawQuery: `INSERT INTO "loza_events" ("raw") VALUES ($1)`,
	}
	events := [][]byte{
		[]byte(`{"event_id":"evt-1"}`),
		[]byte(`{"event_id":"evt-2"}`),
	}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}
	if pool.sendBatchCalls != 1 {
		t.Fatalf("expected 1 SendBatch round-trip, got %d", pool.sendBatchCalls)
	}
	if pool.lastBatch.Len() != 2 {
		t.Fatalf("expected 2 queued statements, got %d", pool.lastBatch.Len())
	}
	if pool.results.execCalls != 2 || !pool.results.closed {
		t.Fatalf("expected 2 Exec calls and Close(), got execCalls=%d closed=%v", pool.results.execCalls, pool.results.closed)
	}
	for i, qq := range pool.lastBatch.QueuedQueries {
		if qq.SQL != s.rawQuery {
			t.Fatalf("query[%d] SQL = %q, want %q", i, qq.SQL, s.rawQuery)
		}
		wantArgs := []any{string(events[i])}
		if !reflect.DeepEqual(qq.Arguments, wantArgs) {
			t.Fatalf("query[%d] args = %#v, want %#v", i, qq.Arguments, wantArgs)
		}
	}
}

func TestWriteBatchEncryptedRawMode(t *testing.T) {
	pool := &fakePgxPool{}
	s := &sink{
		pool:       pool,
		rawQuery:   `INSERT INTO "loza_events" ("raw") VALUES ($1)`,
		encryptRaw: true,
		encryptKey: "test-storage-encryption-key",
	}
	events := [][]byte{
		[]byte(`{"event_id":"evt-enc-1"}`),
		[]byte(`{"event_id":"evt-enc-2"}`),
	}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch encrypted failed: %v", err)
	}
	if pool.sendBatchCalls != 1 || pool.lastBatch.Len() != 2 {
		t.Fatalf("expected 1 SendBatch with 2 rows, got calls=%d len=%d", pool.sendBatchCalls, pool.lastBatch.Len())
	}
	for i, qq := range pool.lastBatch.QueuedQueries {
		if len(qq.Arguments) != 1 {
			t.Fatalf("query[%d] unexpected arg count: %#v", i, qq.Arguments)
		}
		val, ok := qq.Arguments[0].(string)
		if !ok || !strings.HasPrefix(val, "enc:") {
			t.Fatalf("query[%d] expected encrypted payload, got %#v", i, qq.Arguments[0])
		}
	}
}

func TestWriteBatchSchemaMode(t *testing.T) {
	schema := map[string]string{
		"status_code": "http.status",
		"event_id":    "event_id",
	}
	proj, err := projection.NewProjector(schema)
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}
	cols := proj.Columns()
	rawEvents := [][]byte{
		[]byte(`{"event_id":"evt-1","http":{"status":"200"}}`),
		[]byte(`{"event_id":"evt-2","http":{"status":"404"}}`),
	}

	t.Run("without storeRaw", func(t *testing.T) {
		pool := &fakePgxPool{}
		query := buildSchemaInsertQuery(`"loza_events"`, cols, false, `"raw"`)
		s := &sink{
			pool:        pool,
			schema:      schema,
			columns:     cols,
			projector:   proj,
			schemaQuery: query,
			storeRaw:    false,
		}
		if err := s.WriteBatch(context.Background(), rawEvents); err != nil {
			t.Fatalf("WriteBatch failed: %v", err)
		}
		if pool.sendBatchCalls != 1 || pool.lastBatch.Len() != 2 {
			t.Fatalf("expected 1 SendBatch with 2 rows, got calls=%d len=%d", pool.sendBatchCalls, pool.lastBatch.Len())
		}
		wantArgs := [][]any{{"evt-1", "200"}, {"evt-2", "404"}}
		for i, qq := range pool.lastBatch.QueuedQueries {
			if qq.SQL != query {
				t.Fatalf("query[%d] SQL = %q, want %q", i, qq.SQL, query)
			}
			if !reflect.DeepEqual(qq.Arguments, wantArgs[i]) {
				t.Fatalf("query[%d] args = %#v, want %#v", i, qq.Arguments, wantArgs[i])
			}
		}
	})

	t.Run("with storeRaw", func(t *testing.T) {
		pool := &fakePgxPool{}
		query := buildSchemaInsertQuery(`"loza_events"`, cols, true, `"raw"`)
		s := &sink{
			pool:        pool,
			schema:      schema,
			columns:     cols,
			projector:   proj,
			schemaQuery: query,
			storeRaw:    true,
		}
		if err := s.WriteBatch(context.Background(), rawEvents); err != nil {
			t.Fatalf("WriteBatch failed: %v", err)
		}
		wantArgs := [][]any{
			{"evt-1", "200", string(rawEvents[0])},
			{"evt-2", "404", string(rawEvents[1])},
		}
		for i, qq := range pool.lastBatch.QueuedQueries {
			if !reflect.DeepEqual(qq.Arguments, wantArgs[i]) {
				t.Fatalf("query[%d] args = %#v, want %#v", i, qq.Arguments, wantArgs[i])
			}
		}
	})
}

func TestWriteBatchReturnsExecErrorAndClosesBatch(t *testing.T) {
	wantErr := errors.New("insert failed")
	pool := &fakePgxPool{
		results: &fakeBatchResults{
			execErrAt: 2,
			execErr:   wantErr,
		},
	}
	s := &sink{
		pool:     pool,
		rawQuery: `INSERT INTO "loza_events" ("raw") VALUES ($1)`,
	}
	err := s.WriteBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"1"}`),
		[]byte(`{"event_id":"2"}`),
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("WriteBatch error = %v, want %v", err, wantErr)
	}
	if !pool.results.closed {
		t.Fatalf("expected BatchResults.Close() to be called on error")
	}
}

func TestDefaultCoreProjectionSchemaAndEncryptRawSafety(t *testing.T) {
	schema := DefaultCoreProjectionSchema()
	wantSchema := map[string]string{
		"collector":   "collector",
		"environment": "environment",
		"ts":          "timestamp",
		"service":     "service",
		"level":       "level",
		"trace_id":    "trace_id",
		"event_id":    "event_id",
	}
	if !reflect.DeepEqual(schema, wantSchema) {
		t.Fatalf("DefaultCoreProjectionSchema() = %#v, want %#v", schema, wantSchema)
	}
	// Mutating returned map must not affect subsequent calls.
	schema["extra"] = "extra"
	if _, exists := DefaultCoreProjectionSchema()["extra"]; exists {
		t.Fatal("DefaultCoreProjectionSchema() returned shared map reference")
	}

	proj, err := projection.NewProjector(DefaultCoreProjectionSchema())
	if err != nil {
		t.Fatalf("NewProjector: %v", err)
	}
	cols := proj.Columns()
	pool := &fakePgxPool{}
	s := &sink{
		pool:        pool,
		schema:      DefaultCoreProjectionSchema(),
		columns:     cols,
		projector:   proj,
		schemaQuery: buildSchemaInsertQuery(`"loza_events"`, cols, true, `"raw"`),
		storeRaw:    true,
		encryptRaw:  true,
		encryptKey:  "test-storage-encryption-key",
	}

	events := [][]byte{
		[]byte(`{"collector":"acme","environment":"prod","timestamp":"2026-05-01T12:34:56.789Z","service":"api","level":"error","trace_id":"tr-1","event_id":"evt-1"}`),
		[]byte(`{"collector":"acme","environment":"prod","service":"worker","event_id":"evt-2"}`),
	}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if pool.lastBatch.Len() != 2 {
		t.Fatalf("expected 2 queued queries, got %d", pool.lastBatch.Len())
	}

	// Columns are sorted: collector, environment, event_id, level, service, trace_id, ts, raw.
	q0 := pool.lastBatch.QueuedQueries[0]
	if q0.Arguments[0] != "acme" || q0.Arguments[1] != "prod" || q0.Arguments[2] != "evt-1" ||
		q0.Arguments[3] != "error" || q0.Arguments[4] != "api" || q0.Arguments[5] != "tr-1" {
		t.Fatalf("row[0] projected core fields = %#v", q0.Arguments[:6])
	}
	ts0, ok := q0.Arguments[6].(time.Time)
	if !ok || ts0.UTC().Format(time.RFC3339Nano) != "2026-05-01T12:34:56.789Z" {
		t.Fatalf("row[0] ts = %#v, want parsed UTC time.Time", q0.Arguments[6])
	}
	raw0, ok := q0.Arguments[7].(string)
	if !ok || !strings.HasPrefix(raw0, "enc:") {
		t.Fatalf("row[0] raw = %#v, want encrypted payload", q0.Arguments[7])
	}

	// Missing timestamp must default to non-zero time.Time so NOT NULL ts succeeds.
	q1 := pool.lastBatch.QueuedQueries[1]
	ts1, ok := q1.Arguments[6].(time.Time)
	if !ok || ts1.IsZero() {
		t.Fatalf("row[1] missing timestamp = %#v, want non-zero time.Time", q1.Arguments[6])
	}
}
