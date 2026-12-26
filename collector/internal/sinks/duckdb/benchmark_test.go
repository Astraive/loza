package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	_ "github.com/marcboeker/go-duckdb"
)

func BenchmarkDuckDBSink(b *testing.B) {
	dbPath := "bench_duckdb.db"
	defer func() {
		_ = os.Remove(dbPath)
		_ = os.Remove(dbPath + ".wal")
	}()

	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	payloads := map[string][]byte{
		"small":  []byte(`{"event":"test","val":123}`),
		"medium": []byte(`{"event":"checkout.request","service":"checkout","user":{"id":"u-123","plan":"pro"},"http":{"method":"POST","path":"/checkout","status":200},"duration_ms":42,"outcome":"success"}`),
	}
	type scenario struct {
		name      string
		cfg       Config
		batchCall int
	}
	scenarios := []scenario{
		{name: "direct", cfg: Config{}},
		{name: "batch-32", cfg: Config{BatchSize: 32}},
		{name: "batch-128", cfg: Config{BatchSize: 128}},
		{name: "writer-loop-128", cfg: Config{BatchSize: 128, WriterLoop: true, FlushInterval: 25 * time.Millisecond}},
		{name: "appender-128", cfg: Config{BatchSize: 128, WriterLoop: true, UseAppender: true, FlushInterval: 25 * time.Millisecond}},
		{name: "appender-2048", cfg: Config{BatchSize: 2048, WriterLoop: true, UseAppender: true, FlushInterval: 100 * time.Millisecond}},
		{name: "appender-writebatch-2048", cfg: Config{BatchSize: 2048, WriterLoop: true, UseAppender: true, FlushInterval: 100 * time.Millisecond}, batchCall: 2048},
	}

	for payloadName, payload := range payloads {
		for _, sc := range scenarios {
			sc := sc
			b.Run(fmt.Sprintf("%s/%s", sc.name, payloadName), func(b *testing.B) {
				table := fmt.Sprintf("events_%s_%s", sc.name, payloadName)
				table = sanitizeTableName(table)
				setupTable(b, db, table)

				cfg := sc.cfg
				cfg.DB = db
				cfg.Table = table
				sink, err := New(cfg)
				if err != nil {
					b.Fatal(err)
				}
				ctx := context.Background()
				closed := false
				defer func() {
					if !closed {
						_ = sink.Close(context.Background())
					}
				}()

				if sc.batchCall > 0 {
					bs, ok := sink.(collectorevent.BatchSink)
					if !ok {
						b.Fatalf("expected sink to implement collectorevent.BatchSink")
					}
					batch := make([][]byte, sc.batchCall)
					for i := range batch {
						batch[i] = payload
					}
					b.ResetTimer()
					for remaining := b.N; remaining > 0; {
						n := sc.batchCall
						if remaining < n {
							n = remaining
						}
						if err := bs.WriteBatch(ctx, batch[:n]); err != nil {
							b.Fatal(err)
						}
						remaining -= n
					}
				} else {
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if err := sink.WriteEvent(ctx, payload, nil); err != nil {
							b.Fatal(err)
						}
					}
				}
				if err := sink.Flush(ctx); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				closed = true
				if err := sink.Close(ctx); err != nil {
					b.Fatal(err)
				}
			})
		}
	}
}

func setupTable(b *testing.B, db *sql.DB, table string) {
	_, err := db.Exec(fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
	if err != nil {
		b.Fatal(err)
	}
	_, err = db.Exec(fmt.Sprintf("CREATE TABLE %s (raw TEXT)", table))
	if err != nil {
		b.Fatal(err)
	}
}

func sanitizeTableName(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z':
			out = append(out, r)
		case r >= '0' && r <= '9':
			out = append(out, r)
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}
