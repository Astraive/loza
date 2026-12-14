package clickhouse

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/atrest"
	"github.com/astraive/loza/collector/internal/sinks/internal/projection"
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
	rows    [][]any
	sent    bool
	aborted bool
}

func (b *fakeClickHouseBatch) Append(v ...any) error {
	row := make([]any, len(v))
	copy(row, v)
	b.rows = append(b.rows, row)
	return nil
}

func (b *fakeClickHouseBatch) Send() error {
	b.sent = true
	return nil
}

func (b *fakeClickHouseBatch) Abort() error {
	b.aborted = true
	return nil
}

type fakeClickHouseConn struct {
	driver.Conn
	lastQuery string
	batch     *fakeClickHouseBatch
}

func (c *fakeClickHouseConn) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.lastQuery = query
	c.batch = &fakeClickHouseBatch{}
	return c.batch, nil
}

func TestWriteBatchRawOnlyMode(t *testing.T) {
	conn := &fakeClickHouseConn{}
	s := &sink{
		conn:      conn,
		table:     "`loza_events`",
		rawColumn: "`raw`",
	}

	events := [][]byte{
		[]byte(`{"event_id":"evt-1"}`),
		[]byte(`{"event_id":"evt-2"}`),
	}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}

	wantQuery := "INSERT INTO `loza_events` (`raw`) VALUES"
	if conn.lastQuery != wantQuery {
		t.Fatalf("unexpected batch SQL:\nwant: %s\ngot:  %s", wantQuery, conn.lastQuery)
	}
	if conn.batch == nil || !conn.batch.sent || conn.batch.aborted {
		t.Fatalf("expected batch to be sent without abort, got %+v", conn.batch)
	}
	wantRows := [][]any{
		{`{"event_id":"evt-1"}`},
		{`{"event_id":"evt-2"}`},
	}
	if !reflect.DeepEqual(conn.batch.rows, wantRows) {
		t.Fatalf("unexpected batch rows:\nwant: %#v\ngot:  %#v", wantRows, conn.batch.rows)
	}
}

func TestWriteBatchRawOnlyModeEncrypted(t *testing.T) {
	conn := &fakeClickHouseConn{}
	encCipher, err := atrest.NewCipher("test-storage-encryption-key")
	if err != nil {
		t.Fatalf("atrest.NewCipher: %v", err)
	}
	s := &sink{
		conn:       conn,
		table:      "`loza_events`",
		rawColumn:  "`raw_payload`",
		encryptRaw: true,
		cipher:     encCipher,
	}

	events := [][]byte{[]byte(`{"event_id":"evt-enc"}`)}
	if err := s.WriteBatch(context.Background(), events); err != nil {
		t.Fatalf("WriteBatch encrypted failed: %v", err)
	}

	wantQuery := "INSERT INTO `loza_events` (`raw_payload`) VALUES"
	if conn.lastQuery != wantQuery {
		t.Fatalf("unexpected batch SQL:\nwant: %s\ngot:  %s", wantQuery, conn.lastQuery)
	}
	if len(conn.batch.rows) != 1 || len(conn.batch.rows[0]) != 1 {
		t.Fatalf("unexpected batch rows: %#v", conn.batch.rows)
	}
	val, ok := conn.batch.rows[0][0].(string)
	if !ok || !strings.HasPrefix(val, "enc:") {
		t.Fatalf("expected encrypted payload string, got %#v", conn.batch.rows[0][0])
	}
}

func TestWriteBatchSchemaMode(t *testing.T) {
	schema := map[string]string{
		"status_code": "http.status",
		"event_id":    "event_id",
	}
	cols := projection.SortedColumns(schema)
	rawEvent := []byte(`{"event_id":"evt-1","http":{"status":"200"}}`)

	t.Run("without storeRaw", func(t *testing.T) {
		conn := &fakeClickHouseConn{}
		s := &sink{
			conn:      conn,
			table:     "`loza_events`",
			rawColumn: "`raw`",
			schema:    schema,
			columns:   cols,
			storeRaw:  false,
		}
		if err := s.WriteBatch(context.Background(), [][]byte{rawEvent}); err != nil {
			t.Fatalf("WriteBatch failed: %v", err)
		}
		wantQuery := "INSERT INTO `loza_events` (`event_id`, `status_code`) VALUES"
		if conn.lastQuery != wantQuery {
			t.Fatalf("unexpected batch SQL:\nwant: %s\ngot:  %s", wantQuery, conn.lastQuery)
		}
		wantRows := [][]any{{"evt-1", "200"}}
		if !reflect.DeepEqual(conn.batch.rows, wantRows) {
			t.Fatalf("unexpected batch rows:\nwant: %#v\ngot:  %#v", wantRows, conn.batch.rows)
		}
	})

	t.Run("with storeRaw", func(t *testing.T) {
		conn := &fakeClickHouseConn{}
		s := &sink{
			conn:      conn,
			table:     "`loza_events`",
			rawColumn: "`raw`",
			schema:    schema,
			columns:   cols,
			storeRaw:  true,
		}
		if err := s.WriteBatch(context.Background(), [][]byte{rawEvent}); err != nil {
			t.Fatalf("WriteBatch failed: %v", err)
		}
		wantQuery := "INSERT INTO `loza_events` (`event_id`, `status_code`, `raw`) VALUES"
		if conn.lastQuery != wantQuery {
			t.Fatalf("unexpected batch SQL:\nwant: %s\ngot:  %s", wantQuery, conn.lastQuery)
		}
		wantRows := [][]any{{"evt-1", "200", string(rawEvent)}}
		if !reflect.DeepEqual(conn.batch.rows, wantRows) {
			t.Fatalf("unexpected batch rows:\nwant: %#v\ngot:  %#v", wantRows, conn.batch.rows)
		}
	})
}
