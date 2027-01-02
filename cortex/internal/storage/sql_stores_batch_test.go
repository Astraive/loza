package storage

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
)

func TestEventInsertArgsMatchesJSONMarshal(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name      string
		event     *models.Event
		lifecycle *LifecycleData
	}{
		{
			name: "all nil JSON fields",
			event: &models.Event{
				ID:        "evt-nil",
				Timestamp: now,
				Service:   "checkout",
				Kind:      models.EventKindLog,
			},
		},
		{
			name: "all empty non-nil JSON fields",
			event: &models.Event{
				ID:          "evt-empty",
				Timestamp:   now,
				Service:     "checkout",
				Kind:        models.EventKindLog,
				Raw:         map[string]interface{}{},
				Attrs:       map[string]interface{}{},
				User:        map[string]interface{}{},
				Tenant:      map[string]interface{}{},
				Checkpoints: []*models.EventCheckpoint{},
				Processes:   []*models.EventProcess{},
				Groups:      []*models.EventGroup{},
				Timers:      []*models.EventTimer{},
				Links:       []*models.EventLink{},
			},
		},
		{
			name: "populated JSON fields",
			event: &models.Event{
				ID:        "evt-pop",
				Timestamp: now,
				Service:   "checkout",
				Kind:      models.EventKindHTTP,
				HTTP:      &models.HttpContext{Method: "POST", Path: "/orders", StatusCode: 201},
				User:      map[string]interface{}{"id": "u-1"},
				Tenant:    map[string]interface{}{"org": "acme"},
				Attrs:     map[string]interface{}{"region": "us-east-1"},
				Error:     &models.EventError{Type: "timeout", Message: "db timeout"},
				Raw:       map[string]interface{}{"service": "checkout"},
			},
			lifecycle: &LifecycleData{
				Checkpoints: []*models.EventCheckpoint{{Name: "cp-1", AtMs: 10}},
				Processes:   []*models.EventProcess{{Step: 1, Name: "validate"}},
				Groups:      []*models.EventGroup{{Name: "db"}},
				Timers:      []*models.EventTimer{{Name: "query", DurationMs: 5}},
				Links:       []*models.EventLink{{Type: "causes", Target: "evt-2"}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := eventInsertArgs(tc.event, tc.lifecycle, now)
			if len(args) != eventColumnCount {
				t.Fatalf("len(args) = %d, want %d", len(args), eventColumnCount)
			}
			if gotNow, ok := args[33].(time.Time); !ok || !gotNow.Equal(now) {
				t.Fatalf("created_at arg = %v, want %v", args[33], now)
			}

			cp, pr, gr, ti, li := resolveLifecycleArrays(tc.event, tc.lifecycle)
			wantFields := map[int]any{
				17: tc.event.HTTP,
				18: tc.event.User,
				19: tc.event.Tenant,
				20: tc.event.Attrs,
				21: tc.event.Error,
				22: cp,
				23: pr,
				24: gr,
				25: ti,
				26: li,
				30: tc.event.Raw,
			}
			for col, val := range wantFields {
				wantBytes, err := json.Marshal(val)
				if err != nil {
					t.Fatalf("json.Marshal col %d: %v", col, err)
				}
				gotBytes, ok := args[col].([]byte)
				if !ok {
					t.Fatalf("col %d type = %T, want []byte", col, args[col])
				}
				if !bytes.Equal(gotBytes, wantBytes) {
					t.Errorf("col %d = %q, want %q", col, gotBytes, wantBytes)
				}
			}
		})
	}
}

func TestDuckDBEventStoreSaveBatchChunkingAndIdempotency(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "batch-events.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	// Empty batch is a no-op.
	if err := stor.Events().SaveBatch(ctx, nil, nil); err != nil {
		t.Fatalf("SaveBatch(nil): %v", err)
	}
	if err := stor.Events().SaveBatch(ctx, []*models.Event{}, nil); err != nil {
		t.Fatalf("SaveBatch(empty): %v", err)
	}

	// Multi-chunk batch (> duckDBEventBatchChunkSize=250) with an intra-batch duplicate.
	const totalUnique = 530
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	events := make([]*models.Event, 0, totalUnique+1)
	for i := 0; i < totalUnique; i++ {
		evt := &models.Event{
			ID:         fmt.Sprintf("evt-%04d", i),
			EventID:    fmt.Sprintf("ev-%04d", i),
			Timestamp:  baseTime.Add(time.Duration(i) * time.Millisecond),
			Service:    "checkout",
			Kind:       models.EventKindLog,
			Event:      "order.placed",
			Outcome:    "success",
			Provenance: "loza",
		}
		if i == 0 {
			evt.Attrs = map[string]interface{}{"version": "first"}
			evt.HTTP = &models.HttpContext{Method: "GET", Path: "/health", StatusCode: 200}
		}
		events = append(events, evt)
	}
	// Duplicate of evt-0000 with different attrs; first occurrence must win.
	events = append(events, &models.Event{
		ID:         "evt-0000",
		EventID:    "ev-0000-dup",
		Timestamp:  baseTime,
		Service:    "checkout",
		Kind:       models.EventKindLog,
		Attrs:      map[string]interface{}{"version": "second"},
		Provenance: "loza",
	})

	if err := stor.Events().SaveBatch(ctx, events, nil); err != nil {
		t.Fatalf("SaveBatch(%d events): %v", len(events), err)
	}

	// Replay the first 10 events — must remain idempotent.
	if err := stor.Events().SaveBatch(ctx, events[:10], nil); err != nil {
		t.Fatalf("SaveBatch(replay): %v", err)
	}

	listed, err := stor.Events().List(ctx, 1000, 0)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != totalUnique {
		t.Fatalf("stored %d events, want %d", len(listed), totalUnique)
	}

	got0, err := stor.Events().Get(ctx, "evt-0000")
	if err != nil {
		t.Fatalf("Get(evt-0000): %v", err)
	}
	if got0.Attrs["version"] != "first" {
		t.Errorf("evt-0000 attrs.version = %v, want %q", got0.Attrs["version"], "first")
	}
	if got0.HTTP == nil || got0.HTTP.Method != "GET" {
		t.Errorf("evt-0000 HTTP = %#v, want GET /health", got0.HTTP)
	}

	gotLast, err := stor.Events().Get(ctx, fmt.Sprintf("evt-%04d", totalUnique-1))
	if err != nil {
		t.Fatalf("Get(last): %v", err)
	}
	if gotLast.Service != "checkout" {
		t.Errorf("last event service = %q, want checkout", gotLast.Service)
	}
}

func TestPostgresEventStoreSaveBatchChunkedSQL(t *testing.T) {
	ctx := context.Background()
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("empty batch executes zero SQL statements", func(t *testing.T) {
		handler := &fakePGHandler{}
		store := &PostgresEventStore{db: newFakePGDB(t, handler)}

		if err := store.SaveBatch(ctx, nil, nil); err != nil {
			t.Fatalf("SaveBatch(nil): %v", err)
		}
		if calls := handler.recordedCalls(); len(calls) != 0 {
			t.Fatalf("recorded %d SQL calls for empty batch, want 0", len(calls))
		}
	})

	t.Run("multi-row single chunk uses numbered placeholders and ON CONFLICT DO NOTHING", func(t *testing.T) {
		handler := &fakePGHandler{}
		store := &PostgresEventStore{db: newFakePGDB(t, handler)}

		events := []*models.Event{
			{ID: "evt-1", Timestamp: baseTime, Service: "svc"},
			{ID: "evt-2", Timestamp: baseTime, Service: "svc"},
			{ID: "evt-3", Timestamp: baseTime, Service: "svc"},
		}
		if err := store.SaveBatch(ctx, events, nil); err != nil {
			t.Fatalf("SaveBatch: %v", err)
		}

		calls := handler.recordedCalls()
		if len(calls) != 1 {
			t.Fatalf("recorded %d SQL calls, want 1", len(calls))
		}
		q := calls[0].query
		if !strings.Contains(q, `http, "user", tenant`) {
			t.Errorf("query missing quoted user column: %s", q)
		}
		if !strings.Contains(q, "ON CONFLICT (id) DO NOTHING") {
			t.Errorf("query missing ON CONFLICT (id) DO NOTHING: %s", q)
		}
		if !strings.Contains(q, "$1, $2") || !strings.Contains(q, "$102)") {
			t.Errorf("query missing expected numbered placeholders $1..$102: %s", q)
		}
		if strings.Contains(q, "$103") {
			t.Errorf("query contains unexpected placeholder $103: %s", q)
		}
		if len(calls[0].args) != 3*eventColumnCount {
			t.Errorf("arg count = %d, want %d", len(calls[0].args), 3*eventColumnCount)
		}
	})

	t.Run("multi-chunk batch splits at postgres eventBatchChunkSize", func(t *testing.T) {
		handler := &fakePGHandler{}
		store := &PostgresEventStore{db: newFakePGDB(t, handler)}

		const total = eventBatchChunkSize + 5
		events := make([]*models.Event, total)
		for i := range events {
			events[i] = &models.Event{
				ID:        fmt.Sprintf("evt-%d", i),
				Timestamp: baseTime,
				Service:   "svc",
			}
		}
		if err := store.SaveBatch(ctx, events, nil); err != nil {
			t.Fatalf("SaveBatch: %v", err)
		}

		calls := handler.recordedCalls()
		if len(calls) != 2 {
			t.Fatalf("recorded %d SQL calls, want 2", len(calls))
		}
		if got := len(calls[0].args); got != eventBatchChunkSize*eventColumnCount {
			t.Errorf("chunk 0 args = %d, want %d", got, eventBatchChunkSize*eventColumnCount)
		}
		if got := len(calls[1].args); got != 5*eventColumnCount {
			t.Errorf("chunk 1 args = %d, want %d", got, 5*eventColumnCount)
		}
		if eventBatchChunkSize*eventColumnCount >= 65535 {
			t.Errorf("chunk bind params %d exceeds Postgres 65535 limit", eventBatchChunkSize*eventColumnCount)
		}
	})

	t.Run("exec error aborts remaining chunks", func(t *testing.T) {
		execErr := errors.New("write failed")
		handler := &fakePGHandler{
			onExec: func(_ string, _ []driver.Value) error {
				return execErr
			},
		}
		store := &PostgresEventStore{db: newFakePGDB(t, handler)}

		events := make([]*models.Event, eventBatchChunkSize+2)
		for i := range events {
			events[i] = &models.Event{ID: fmt.Sprintf("evt-%d", i), Timestamp: baseTime, Service: "svc"}
		}
		err := store.SaveBatch(ctx, events, nil)
		if !errors.Is(err, execErr) {
			t.Fatalf("SaveBatch error = %v, want %v", err, execErr)
		}
		if calls := handler.recordedCalls(); len(calls) != 1 {
			t.Fatalf("recorded %d SQL calls after error, want 1", len(calls))
		}
	})
}

func TestDuckDBGraphStoreEnsureNodes(t *testing.T) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(t.TempDir(), "ensure-nodes.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	ensureStore, ok := stor.Graph().(BatchGraphEnsureStore)
	if !ok {
		t.Fatal("DuckDBGraphStore must implement BatchGraphEnsureStore")
	}

	// Empty slice is a no-op.
	if err := ensureStore.EnsureNodes(ctx, nil); err != nil {
		t.Fatalf("EnsureNodes(nil): %v", err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	fullNode := &models.Node{
		ID:         "existing-full",
		Type:       models.NodeTypeService,
		Label:      "checkout-service",
		Attributes: map[string]interface{}{"real": true},
		CreatedAt:  now,
	}
	if err := stor.Graph().SaveNode(ctx, fullNode); err != nil {
		t.Fatalf("SaveNode(full): %v", err)
	}

	// Include > duckDBGraphBatchChunkSize (250) nodes plus existing node and duplicates.
	const newStubs = 260
	nodes := make([]*models.Node, 0, newStubs+2)
	nodes = append(nodes, &models.Node{
		ID:         "existing-full",
		Type:       models.NodeTypeLog,
		Label:      "placeholder-overwrite-attempt",
		Attributes: map[string]interface{}{"placeholder": true},
		CreatedAt:  now,
	})
	for i := 0; i < newStubs; i++ {
		nodes = append(nodes, &models.Node{
			ID:         fmt.Sprintf("stub-%03d", i),
			Type:       models.NodeTypeLog,
			Label:      fmt.Sprintf("stub-%03d", i),
			Attributes: map[string]interface{}{"placeholder": true},
		})
	}
	// Duplicate stub-000 with different label — first occurrence must win.
	nodes = append(nodes, &models.Node{
		ID:    "stub-000",
		Type:  models.NodeTypeLog,
		Label: "duplicate-label",
	})

	if err := ensureStore.EnsureNodes(ctx, nodes); err != nil {
		t.Fatalf("EnsureNodes: %v", err)
	}

	// Existing full node must NOT have been overwritten.
	gotFull, err := stor.Graph().GetNode(ctx, "existing-full")
	if err != nil {
		t.Fatalf("GetNode(existing-full): %v", err)
	}
	if gotFull.Type != models.NodeTypeService || gotFull.Label != "checkout-service" {
		t.Errorf("existing node overwritten: %#v", gotFull)
	}

	gotStub0, err := stor.Graph().GetNode(ctx, "stub-000")
	if err != nil {
		t.Fatalf("GetNode(stub-000): %v", err)
	}
	if gotStub0.Label != "stub-000" {
		t.Errorf("stub-000 label = %q, want stub-000", gotStub0.Label)
	}

	gotLast, err := stor.Graph().GetNode(ctx, fmt.Sprintf("stub-%03d", newStubs-1))
	if err != nil {
		t.Fatalf("GetNode(last stub): %v", err)
	}
	if placeholder, _ := gotLast.Attributes["placeholder"].(bool); !placeholder {
		t.Errorf("last stub attributes = %v, want placeholder=true", gotLast.Attributes)
	}
}

func TestPostgresGraphStoreEnsureNodesSQL(t *testing.T) {
	ctx := context.Background()
	handler := &fakePGHandler{}
	store := &PostgresGraphStore{db: newFakePGDB(t, handler)}

	var _ BatchGraphEnsureStore = store

	// Empty input -> 0 SQL calls.
	if err := store.EnsureNodes(ctx, nil); err != nil {
		t.Fatalf("EnsureNodes(nil): %v", err)
	}
	if len(handler.recordedCalls()) != 0 {
		t.Fatalf("expected 0 calls for empty EnsureNodes")
	}

	nodes := []*models.Node{
		{ID: "n-1", Type: models.NodeTypeLog, Label: "n-1", Attributes: map[string]interface{}{"placeholder": true}},
		{ID: "n-2", Type: models.NodeTypeLog, Label: "n-2"},
		{ID: "n-1", Type: models.NodeTypeLog, Label: "n-1-dup"},
	}
	if err := store.EnsureNodes(ctx, nodes); err != nil {
		t.Fatalf("EnsureNodes: %v", err)
	}

	calls := handler.recordedCalls()
	if len(calls) != 1 {
		t.Fatalf("recorded %d SQL calls, want 1", len(calls))
	}
	q := calls[0].query
	if !strings.Contains(q, "INSERT INTO graph_nodes (id, type, label, attributes, created_at, updated_at) VALUES ") {
		t.Errorf("unexpected EnsureNodes query: %s", q)
	}
	if !strings.Contains(q, "ON CONFLICT (id) DO NOTHING") {
		t.Errorf("EnsureNodes query missing ON CONFLICT (id) DO NOTHING: %s", q)
	}
	if !strings.Contains(q, "$12)") || strings.Contains(q, "$13") {
		t.Errorf("expected 12 placeholders for 2 unique nodes, got query: %s", q)
	}
	if len(calls[0].args) != 12 {
		t.Errorf("arg count = %d, want 12", len(calls[0].args))
	}
}

func BenchmarkEventInsertArgsMinimal(b *testing.B) {
	now := time.Now().UTC()
	evt := &models.Event{
		ID:         "evt-bench-1",
		Timestamp:  now,
		Service:    "checkout",
		Kind:       models.EventKindLog,
		Event:      "order.placed",
		Outcome:    "success",
		Provenance: "loza",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = eventInsertArgs(evt, nil, now)
	}
}

func BenchmarkDuckDBEventStoreSaveBatch500(b *testing.B) {
	ctx := context.Background()
	stor, err := NewDuckDBStorage(filepath.Join(b.TempDir(), "bench.duckdb"))
	if err != nil {
		b.Fatalf("open duckdb: %v", err)
	}
	b.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		b.Fatalf("init duckdb: %v", err)
	}

	now := time.Now().UTC()
	batch := make([]*models.Event, 500)
	for i := range batch {
		batch[i] = &models.Event{
			ID:         fmt.Sprintf("bench-%d", i),
			Timestamp:  now.Add(time.Duration(i) * time.Millisecond),
			Service:    "checkout",
			Kind:       models.EventKindLog,
			Event:      "order.placed",
			Outcome:    "success",
			Provenance: "loza",
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range batch {
			batch[j].ID = fmt.Sprintf("bench-%d-%d", i, j)
		}
		if err := stor.Events().SaveBatch(ctx, batch, nil); err != nil {
			b.Fatalf("SaveBatch: %v", err)
		}
	}
}
