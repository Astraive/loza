package main

import (
	"context"
	"database/sql"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	serverruntime "github.com/astraive/loza/collector/internal/server"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
)

func TestParseTailFilters(t *testing.T) {
	req := httptest.NewRequest("GET", "/tail?since=2026-01-01T00:00:00Z&after_event_id=evt-1&service=checkout&kind=log&trace_id=tr-1&incident_id=inc-1&limit=25", nil)
	filters, err := serverruntime.ParseTailFilters(req)
	if err != nil {
		t.Fatalf("parse filters: %v", err)
	}
	if !filters.Since.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("unexpected since filter: %+v", filters)
	}
	if filters.AfterEventID != "evt-1" || filters.Service != "checkout" || filters.Kind != "log" || filters.TraceID != "tr-1" || filters.IncidentID != "inc-1" || filters.Limit != 25 {
		t.Fatalf("unexpected filters: %+v", filters)
	}
}

func TestRawMatchesTailFilters(t *testing.T) {
	raw := []byte(`{"id":"evt-1","service":"checkout","kind":"log","trace_id":"tr-1","incident_id":"inc-1"}`)
	if !rawMatchesTailFilters(raw, serverruntime.TailFilters{Service: "checkout", Kind: "log", TraceID: "tr-1", IncidentID: "inc-1"}) {
		t.Fatal("expected raw payload to match filters")
	}
	if rawMatchesTailFilters(raw, serverruntime.TailFilters{Service: "billing"}) {
		t.Fatal("expected service mismatch to fail")
	}
}

func TestTailMatchesAuthorizedCollectorScope(t *testing.T) {
	state := &collectorState{}
	ctx := publichttp.WithAuthorizedCollector(context.Background(), "orders", "production")
	matching := []byte(`{"collector":"orders","environment":"production","service":"checkout"}`)
	crossScope := []byte(`{"collector":"payments","environment":"production","service":"checkout"}`)

	if !state.TailMatches(ctx, matching, serverruntime.TailFilters{Service: "checkout"}) {
		t.Fatal("expected event in the authorized scope to match")
	}
	if state.TailMatches(ctx, crossScope, serverruntime.TailFilters{Service: "checkout"}) {
		t.Fatal("cross-collector event must not match an authorized stream")
	}
}

func TestQueryTailHistoryDecryptsBeforeFiltering(t *testing.T) {
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), "tail.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (raw VARCHAR, timestamp TIMESTAMP)`); err != nil {
		t.Fatal(err)
	}

	key := "tail-history-encryption-key"
	local := []byte(`{"event_id":"evt-local","timestamp":"2026-08-24T04:00:00Z","collector":"local","service":"checkout"}`)
	other := []byte(`{"event_id":"evt-other","timestamp":"2026-08-24T04:00:01Z","collector":"other","service":"checkout"}`)
	sink, err := duckdbsink.New(duckdbsink.Config{
		DB:         db,
		Table:      "events",
		Schema:     map[string]string{"timestamp": "timestamp"},
		StoreRaw:   true,
		RawColumn:  "raw",
		EncryptRaw: true,
		EncryptKey: key,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close(context.Background())
	for _, raw := range [][]byte{local, other} {
		if err := sink.WriteEvent(context.Background(), raw, nil); err != nil {
			t.Fatal(err)
		}
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable:          "events",
			duckDBRawColumn:      "raw",
			duckDBSchema:         map[string]string{"timestamp": "timestamp"},
			storageEncryptionKey: key,
		},
		queryDB: db,
	}
	rows, err := state.queryTailHistory(context.Background(), serverruntime.TailFilters{
		Collector: "local",
		Limit:     10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || string(rows[0]) != string(local) {
		t.Fatalf("encrypted tail history = %q, want %q", rows, local)
	}
}

func TestTailTimestampColumnSingleCandidate(t *testing.T) {
	state := &collectorState{
		cfg: collectorConfig{
			duckDBSchema: map[string]string{
				"event_ts": "timestamp",
				"id":       "id",
			},
		},
	}
	col, err := state.tailTimestampColumn()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if col != "event_ts" {
		t.Fatalf("timestamp column = %q, want %q", col, "event_ts")
	}
}

func TestTailTimestampColumnDefault(t *testing.T) {
	for _, schema := range []map[string]string{
		nil,
		{"id": "id"},
	} {
		state := &collectorState{cfg: collectorConfig{duckDBSchema: schema}}
		col, err := state.tailTimestampColumn()
		if err != nil {
			t.Fatalf("unexpected error for schema %v: %v", schema, err)
		}
		if col != "timestamp" {
			t.Fatalf("timestamp column = %q, want default %q", col, "timestamp")
		}
	}
}

// Regression test for MASS-0132: with more than one column mapped to the
// "timestamp" path, the old implementation returned whichever column Go's
// randomized map iteration happened to visit first. The resolved column must
// instead be deterministic; ambiguity is reported as a stable error.
func TestTailTimestampColumnAmbiguousIsDeterministic(t *testing.T) {
	const wantErr = "ambiguous timestamp column: 3 columns map to the timestamp path (alpha, mid, zeta)"

	// Build the map with different insertion orders across iterations to
	// exercise randomized map traversal.
	orders := [][]string{
		{"alpha", "mid", "zeta"},
		{"zeta", "mid", "alpha"},
		{"mid", "zeta", "alpha"},
	}
	for _, order := range orders {
		schema := map[string]string{"id": "id"}
		for _, col := range order {
			schema[col] = "timestamp"
		}
		state := &collectorState{cfg: collectorConfig{duckDBSchema: schema}}
		for i := 0; i < 50; i++ {
			col, err := state.tailTimestampColumn()
			if err == nil {
				t.Fatalf("expected ambiguity error, got column %q", col)
			}
			if err.Error() != wantErr {
				t.Fatalf("error = %q, want %q", err.Error(), wantErr)
			}
		}
	}
}

func TestQueryTailHistoryReportsAmbiguousTimestampColumn(t *testing.T) {
	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable:     "events",
			duckDBRawColumn: "raw",
			duckDBSchema: map[string]string{
				"ts_a": "timestamp",
				"ts_b": "timestamp",
			},
		},
		queryDB: new(sql.DB),
	}
	_, err := state.queryTailHistory(context.Background(), serverruntime.TailFilters{Limit: 10})
	if err == nil {
		t.Fatal("expected queryTailHistory to reject an ambiguous timestamp column")
	}
	if !strings.Contains(err.Error(), "ambiguous timestamp column") {
		t.Fatalf("error = %q, want it to mention ambiguous timestamp column", err.Error())
	}
}

func TestQueryTailHistorySkipsUndecryptableRows(t *testing.T) {
	db, err := sql.Open("duckdb", filepath.Join(t.TempDir(), "tail.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE events (raw VARCHAR, timestamp TIMESTAMP)`); err != nil {
		t.Fatal(err)
	}

	key := "tail-history-encryption-key"
	sinkCfg := func(encryptKey string) duckdbsink.Config {
		return duckdbsink.Config{
			DB:         db,
			Table:      "events",
			Schema:     map[string]string{"timestamp": "timestamp"},
			StoreRaw:   true,
			RawColumn:  "raw",
			EncryptRaw: true,
			EncryptKey: encryptKey,
		}
	}
	sink, err := duckdbsink.New(sinkCfg(key))
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close(context.Background())
	staleSink, err := duckdbsink.New(sinkCfg("stale-encryption-key"))
	if err != nil {
		t.Fatal(err)
	}
	defer staleSink.Close(context.Background())

	first := []byte(`{"event_id":"evt-first","timestamp":"2026-08-24T04:00:01Z","collector":"local","service":"checkout"}`)
	second := []byte(`{"event_id":"evt-second","timestamp":"2026-08-24T04:00:03Z","collector":"local","service":"checkout"}`)
	for _, raw := range [][]byte{first, second} {
		if err := sink.WriteEvent(context.Background(), raw, nil); err != nil {
			t.Fatal(err)
		}
	}

	// Valid ciphertext under a stale key fails authentication with the current key.
	stale := []byte(`{"event_id":"evt-stale","timestamp":"2026-08-24T04:00:04Z","collector":"local","service":"checkout"}`)
	if err := staleSink.WriteEvent(context.Background(), stale, nil); err != nil {
		t.Fatal(err)
	}

	// The encryption prefix with an invalid payload is a corrupt row.
	corrupt := "enc:not-valid-base64!!!"
	if _, err := db.Exec(`INSERT INTO events (raw, timestamp) VALUES (?, ?)`, corrupt, time.Date(2026, 8, 24, 4, 0, 2, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}

	state := &collectorState{
		cfg: collectorConfig{
			duckDBTable:          "events",
			duckDBRawColumn:      "raw",
			duckDBSchema:         map[string]string{"timestamp": "timestamp"},
			storageEncryptionKey: key,
		},
		queryDB: db,
	}
	rows, err := state.queryTailHistory(context.Background(), serverruntime.TailFilters{Limit: 10})
	if err != nil {
		t.Fatalf("query encrypted tail history: %v", err)
	}
	if len(rows) != 2 || string(rows[0]) != string(first) || string(rows[1]) != string(second) {
		t.Fatalf("encrypted tail history = %q, want [%q %q]", rows, first, second)
	}
}

func TestTailRemoveSubscriberIdempotentAndUnregistered(t *testing.T) {
	state := &collectorState{}

	// Removing from a nil subscriber map must be a safe no-op and must not close ch.
	unregistered := make(chan []byte, 1)
	state.removeTailSubscriber(unregistered)
	select {
	case unregistered <- []byte("still-open"):
	default:
		t.Fatal("expected unregistered channel to remain open")
	}

	// Registering and removing twice must close ch once without panicking.
	registered := make(chan []byte, 1)
	state.addTailSubscriber(registered)
	state.removeTailSubscriber(registered)
	if _, ok := <-registered; ok {
		t.Fatal("expected registered channel to be closed after removal")
	}
	state.removeTailSubscriber(registered)

	// Removing another unregistered channel after the map is initialized must be a no-op.
	other := make(chan []byte, 1)
	state.removeTailSubscriber(other)
	select {
	case other <- []byte("still-open"):
	default:
		t.Fatal("expected unregistered channel to remain open after map initialization")
	}
}

func TestTailBroadcastAndDisconnectConcurrent(t *testing.T) {
	state := &collectorState{}

	const (
		broadcasters = 8
		churners     = 8
		iterations   = 300
	)

	payload := []byte(`{"id":"evt-race","service":"checkout"}`)
	var wg sync.WaitGroup

	for i := 0; i < broadcasters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				state.broadcastTail(payload)
			}
		}()
	}

	for i := 0; i < churners; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				ch := make(chan []byte, 1)
				state.addTailSubscriber(ch)
				if id%2 == 0 {
					// Drain one item when available to mix active and full-buffer subscribers.
					select {
					case <-ch:
					default:
					}
				}
				state.removeTailSubscriber(ch)
				// Duplicate removal must remain a safe no-op under concurrency.
				state.removeTailSubscriber(ch)
			}
		}(i)
	}

	wg.Wait()

	state.tailMu.RLock()
	remaining := len(state.tailSubscribers)
	state.tailMu.RUnlock()
	if remaining != 0 {
		t.Fatalf("remaining tail subscribers = %d, want 0", remaining)
	}
}
