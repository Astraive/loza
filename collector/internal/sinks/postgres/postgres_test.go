package postgres

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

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
	execErrs  []error
	closed    bool
	closeErr  error
}

func (f *fakeBatchResults) Exec() (pgconn.CommandTag, error) {
	idx := f.execCalls
	f.execCalls++
	if idx < len(f.execErrs) && f.execErrs[idx] != nil {
		return pgconn.CommandTag{}, f.execErrs[idx]
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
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

func (p *fakePgxPool) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (p *fakePgxPool) SendBatch(_ context.Context, b *pgx.Batch) pgx.BatchResults {
	p.sendBatchCalls++
	p.lastBatch = b
	return p.results
}

func (p *fakePgxPool) Close() {}

func TestWriteBatchSendsSingleSendBatchAndPropagatesErrors(t *testing.T) {
	t.Run("raw mode", func(t *testing.T) {
		br := &fakeBatchResults{}
		pool := &fakePgxPool{results: br}
		s := &sink{
			pool:     pool,
			rawQuery: `INSERT INTO "loza_events" ("raw") VALUES ($1)`,
		}
		events := [][]byte{
			[]byte(`{"event_id":"e1"}`),
			[]byte(`{"event_id":"e2"}`),
			[]byte(`{"event_id":"e3"}`),
		}
		if err := s.WriteBatch(context.Background(), events); err != nil {
			t.Fatalf("WriteBatch failed: %v", err)
		}
		if pool.sendBatchCalls != 1 {
			t.Fatalf("SendBatch calls = %d, want 1", pool.sendBatchCalls)
		}
		if pool.lastBatch.Len() != 3 {
			t.Fatalf("batch len = %d, want 3", pool.lastBatch.Len())
		}
		if br.execCalls != 3 || !br.closed {
			t.Fatalf("expected 3 Exec calls and Close, got execCalls=%d closed=%t", br.execCalls, br.closed)
		}
	})

	t.Run("schema mode with storeRaw", func(t *testing.T) {
		br := &fakeBatchResults{}
		pool := &fakePgxPool{results: br}
		s := &sink{
			pool:        pool,
			schema:      map[string]string{"event_id": "event_id"},
			columns:     []string{"event_id"},
			schemaQuery: `INSERT INTO "loza_events" ("event_id", "raw") VALUES ($1, $2)`,
			storeRaw:    true,
		}
		events := [][]byte{
			[]byte(`{"event_id":"e1"}`),
			[]byte(`{"event_id":"e2"}`),
		}
		if err := s.WriteBatch(context.Background(), events); err != nil {
			t.Fatalf("WriteBatch schema mode failed: %v", err)
		}
		if pool.sendBatchCalls != 1 || pool.lastBatch.Len() != 2 || !br.closed {
			t.Fatalf("unexpected batch stats: calls=%d len=%d closed=%t", pool.sendBatchCalls, pool.lastBatch.Len(), br.closed)
		}
	})

	t.Run("propagates exec error", func(t *testing.T) {
		wantErr := errors.New("pg insert failed")
		br := &fakeBatchResults{execErrs: []error{nil, wantErr}}
		pool := &fakePgxPool{results: br}
		s := &sink{
			pool:     pool,
			rawQuery: `INSERT INTO "loza_events" ("raw") VALUES ($1)`,
		}
		err := s.WriteBatch(context.Background(), [][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)})
		if !errors.Is(err, wantErr) {
			t.Fatalf("WriteBatch err = %v, want %v", err, wantErr)
		}
		if !br.closed {
			t.Fatal("expected BatchResults.Close to be called on error")
		}
	})
}
