package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	collectorevent "github.com/astraive/loza/collector/internal/event"
)

func TestNewSatisfiesBatchSink(t *testing.T) {
	got, err := New(Config{
		Addrs: []string{"127.0.0.1:9000"},
	})
	if err != nil {
		t.Fatalf("New() error: %v", err)
	}
	t.Cleanup(func() { _ = got.Close(context.Background()) })
	if _, ok := got.(collectorevent.BatchSink); !ok {
		t.Fatalf("expected ClickHouse sink to satisfy collectorevent.BatchSink")
	}
}

func TestNewRejectsInvalidTableIdentifier(t *testing.T) {
	_, err := New(Config{
		Addrs: []string{"127.0.0.1:9000"},
		Table: "loza_events;DROP TABLE x",
	})
	if err == nil {
		t.Fatalf("expected invalid table identifier error")
	}
	if !strings.Contains(err.Error(), "invalid table identifier") {
		t.Fatalf("expected invalid identifier error, got: %v", err)
	}
}

func TestNewRejectsBlankEncryptionKeyWhenRawEncryptionEnabled(t *testing.T) {
	for _, key := range []string{"", "   ", "\t\n"} {
		t.Run(fmt.Sprintf("key_%q", key), func(t *testing.T) {
			_, err := New(Config{
				Addrs:      []string{"127.0.0.1:9000"},
				EncryptRaw: true,
				EncryptKey: key,
			})
			if err == nil || !strings.Contains(err.Error(), "encrypt_key") {
				t.Fatalf("expected blank encryption key error for %q, got: %v", key, err)
			}
		})
	}
}

func TestNewAcceptsEncryptionWhenKeyProvided(t *testing.T) {
	_, err := New(Config{
		Addrs:      []string{"127.0.0.1:9000"},
		EncryptRaw: true,
		EncryptKey: "test-storage-encryption-key",
	})
	if err != nil {
		t.Fatalf("expected configured encryption key to be accepted, got: %v", err)
	}
}

func TestNewRejectsInvalidSchemaPath(t *testing.T) {
	_, err := New(Config{
		Addrs: []string{"127.0.0.1:9000"},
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
		Addrs:     []string{"127.0.0.1:9000"},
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

type fakeClickHouseBatch struct {
	driver.Batch
	rows      [][]any
	sent      int
	aborted   int
	appendErr error
	sendErr   error
}

func (b *fakeClickHouseBatch) Append(v ...any) error {
	if b.appendErr != nil {
		return b.appendErr
	}
	row := append([]any(nil), v...)
	b.rows = append(b.rows, row)
	return nil
}

func (b *fakeClickHouseBatch) Send() error {
	b.sent++
	return b.sendErr
}

func (b *fakeClickHouseBatch) Abort() error {
	b.aborted++
	return nil
}

type fakeClickHouseConn struct {
	driver.Conn
	queries    []string
	batch      *fakeClickHouseBatch
	prepareErr error
}

func (c *fakeClickHouseConn) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.queries = append(c.queries, query)
	if c.prepareErr != nil {
		return nil, c.prepareErr
	}
	if c.batch == nil {
		c.batch = &fakeClickHouseBatch{}
	}
	return c.batch, nil
}

func TestWriteBatchRawOnlyMode(t *testing.T) {
	batch := &fakeClickHouseBatch{}
	conn := &fakeClickHouseConn{batch: batch}
	s := &sink{
		conn:      conn,
		table:     "`loza_events`",
		rawColumn: "`raw`",
	}

	events := [][]byte{
		[]byte(`{"event_id":"e1"}`),
		[]byte(`{"event_id":"e2"}`),
	}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch raw-only failed: %v", err)
	}
	wantSQL := "INSERT INTO `loza_events` (`raw`) VALUES"
	if len(conn.queries) != 1 || conn.queries[0] != wantSQL {
		t.Fatalf("PrepareBatch SQL = %v, want [%q]", conn.queries, wantSQL)
	}
	if batch.sent != 1 || batch.aborted != 0 {
		t.Fatalf("expected sent=1 aborted=0, got sent=%d aborted=%d", batch.sent, batch.aborted)
	}
	wantRows := [][]any{
		{`{"event_id":"e1"}`},
		{`{"event_id":"e2"}`},
	}
	if !reflect.DeepEqual(batch.rows, wantRows) {
		t.Fatalf("appended rows = %#v, want %#v", batch.rows, wantRows)
	}
}

func TestWriteBatchRawOnlyModeEncrypted(t *testing.T) {
	conn := &fakeClickHouseConn{}
	s := &sink{
		conn:       conn,
		table:      "`loza_events`",
		rawColumn:  "`raw_payload`",
		encryptRaw: true,
		encryptKey: "test-storage-encryption-key",
	}

	events := [][]byte{[]byte(`{"event_id":"evt-enc"}`)}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch encrypted failed: %v", err)
	}

	wantSQL := "INSERT INTO `loza_events` (`raw_payload`) VALUES"
	if len(conn.queries) != 1 || conn.queries[0] != wantSQL {
		t.Fatalf("PrepareBatch SQL = %v, want [%q]", conn.queries, wantSQL)
	}
	if len(conn.batch.rows) != 1 || len(conn.batch.rows[0]) != 1 {
		t.Fatalf("unexpected batch rows: %#v", conn.batch.rows)
	}
	val, ok := conn.batch.rows[0][0].(string)
	if !ok || !strings.HasPrefix(val, "enc:") {
		t.Fatalf("expected encrypted payload string, got %#v", conn.batch.rows[0][0])
	}
}

func TestWriteBatchSchemaModeWithStoreRawEnabledAndDisabled(t *testing.T) {
	schema := map[string]string{
		"event_id": "event_id",
		"service":  "service",
	}
	columns := []string{"event_id", "service"}
	events := [][]byte{
		[]byte(`{"event_id":"e1","service":"api"}`),
		[]byte(`{"event_id":"e2","service":"worker"}`),
	}

	t.Run("storeRaw=true", func(t *testing.T) {
		batch := &fakeClickHouseBatch{}
		conn := &fakeClickHouseConn{batch: batch}
		s := &sink{
			conn:      conn,
			table:     "`loza_events`",
			rawColumn: "`raw`",
			schema:    schema,
			columns:   columns,
			storeRaw:  true,
		}
		if err := s.WriteBatch(context.Background(), events); err != nil {
			t.Fatalf("WriteBatch schema+raw failed: %v", err)
		}
		wantSQL := "INSERT INTO `loza_events` (`event_id`, `service`, `raw`) VALUES"
		if len(conn.queries) != 1 || conn.queries[0] != wantSQL {
			t.Fatalf("PrepareBatch SQL = %v, want [%q]", conn.queries, wantSQL)
		}
		if batch.sent != 1 || len(batch.rows) != 2 {
			t.Fatalf("expected 1 Send and 2 rows, got sent=%d rows=%d", batch.sent, len(batch.rows))
		}
		if len(batch.rows[0]) != 3 || batch.rows[0][2] != `{"event_id":"e1","service":"api"}` {
			t.Fatalf("unexpected row[0]: %#v", batch.rows[0])
		}
	})

	t.Run("storeRaw=false", func(t *testing.T) {
		batch := &fakeClickHouseBatch{}
		conn := &fakeClickHouseConn{batch: batch}
		s := &sink{
			conn:      conn,
			table:     "`loza_events`",
			rawColumn: "`raw`",
			schema:    schema,
			columns:   columns,
			storeRaw:  false,
		}
		if err := s.WriteBatch(context.Background(), events); err != nil {
			t.Fatalf("WriteBatch schema-only failed: %v", err)
		}
		wantSQL := "INSERT INTO `loza_events` (`event_id`, `service`) VALUES"
		if len(conn.queries) != 1 || conn.queries[0] != wantSQL {
			t.Fatalf("PrepareBatch SQL = %v, want [%q]", conn.queries, wantSQL)
		}
		if batch.sent != 1 || len(batch.rows) != 2 {
			t.Fatalf("expected 1 Send and 2 rows, got sent=%d rows=%d", batch.sent, len(batch.rows))
		}
		if len(batch.rows[0]) != 2 {
			t.Fatalf("unexpected row[0] width: %#v", batch.rows[0])
		}
	})

	t.Run("append error aborts batch", func(t *testing.T) {
		wantErr := errors.New("append boom")
		batch := &fakeClickHouseBatch{appendErr: wantErr}
		conn := &fakeClickHouseConn{batch: batch}
		s := &sink{
			conn:      conn,
			table:     "`loza_events`",
			rawColumn: "`raw`",
		}
		err := s.WriteBatch(context.Background(), events)
		if !errors.Is(err, wantErr) {
			t.Fatalf("WriteBatch err = %v, want %v", err, wantErr)
		}
		if batch.aborted != 1 || batch.sent != 0 {
			t.Fatalf("expected aborted=1 sent=0, got aborted=%d sent=%d", batch.aborted, batch.sent)
		}
	})
}

func TestNewPrebuildsCipherWhenRawEncryptionEnabled(t *testing.T) {
	s, err := New(Config{
		Addrs:      []string{"127.0.0.1:9000"},
		EncryptRaw: true,
		EncryptKey: "test-storage-encryption-key",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	impl, ok := s.(*sink)
	if !ok {
		t.Fatalf("expected *sink, got %T", s)
	}
	if impl.cipher == nil {
		t.Fatal("expected clickhouse.New to pre-build and retain *atrest.Cipher")
	}
	enc, err := impl.encryptRawPayload([]byte(`{"event_id":"evt-ch"}`))
	if err != nil {
		t.Fatalf("encryptRawPayload: %v", err)
	}
	if !strings.HasPrefix(enc, "enc:v2:") {
		t.Fatalf("expected enc:v2: ciphertext, got %q", enc)
	}
}
