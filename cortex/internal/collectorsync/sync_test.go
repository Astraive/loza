package collectorsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/collectorbridge"
	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/processor"
	"github.com/astraive/loza/cortex/internal/storage"
)

type fakeBatchProcessor struct {
	mu        sync.Mutex
	batches   [][]string
	err       error
	onProcess func()
}

func (f *fakeBatchProcessor) ProcessBatch(_ context.Context, events []*models.Event) error {
	if f.err != nil {
		return f.err
	}
	ids := make([]string, 0, len(events))
	for _, event := range events {
		ids = append(ids, event.ID)
	}
	f.mu.Lock()
	f.batches = append(f.batches, ids)
	f.mu.Unlock()
	if f.onProcess != nil {
		f.onProcess()
	}
	return nil
}

func (f *fakeBatchProcessor) FlattenedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for _, batch := range f.batches {
		ids = append(ids, batch...)
	}
	return ids
}

func TestRunSourceOfTruthSyncProcessesPollThenTail(t *testing.T) {
	t.Helper()
	pollEvent := map[string]any{
		"id":             "evt-1",
		"event_id":       "evt-1",
		"timestamp":      "2026-01-01T00:00:00Z",
		"kind":           "log",
		"event":          "log",
		"schema_version": "v1",
		"event_version":  "v1",
		"version":        "1",
		"service":        "checkout",
		"provenance":     "collector",
	}
	tailEvent := map[string]any{
		"id":             "evt-2",
		"event_id":       "evt-2",
		"event":          "log",
		"schema_version": "v1",
		"event_version":  "v1",
		"version":        "1",
		"timestamp":      "2026-01-01T00:00:01Z",
		"kind":           "log",
		"service":        "checkout",
		"provenance":     "collector",
	}

	var queryCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collectors/test/lql/query":
			call := queryCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if call == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"columns": []string{"raw"},
					"rows":    []map[string]any{{"raw": pollEvent}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"columns": []string{"raw"}, "rows": []map[string]any{}})
		case "/collectors/test/tail":
			w.Header().Set("Content-Type", "application/x-ndjson")
			flusher, _ := w.(http.Flusher)
			_ = json.NewEncoder(w).Encode(tailEvent)
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(20 * time.Millisecond)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	dir := t.TempDir()
	cursorPath := filepath.Join(dir, "collector.cursor")
	cfg := config.CollectorConfig{
		Collector:            "test",
		URL:                  server.URL,
		SourceOfTruth:        true,
		BatchSize:            10,
		TailEnabled:          true,
		TailBufferSize:       8,
		TailBatchSize:        1,
		TailFlushInterval:    10 * time.Millisecond,
		TailReconnectBackoff: 10 * time.Millisecond,
		QueryTable:           "events",
		RawColumn:            "raw",
		TimestampColumn:      "timestamp",
		CursorPath:           cursorPath,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	processor := &fakeBatchProcessor{}
	processor.onProcess = func() {
		if len(processor.FlattenedIDs()) >= 2 {
			cancel()
		}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		RunSourceOfTruthSync(ctx, cfg, processor)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for source-of-truth sync")
	}

	ids := processor.FlattenedIDs()
	if len(ids) < 2 || ids[0] != "evt-1" || ids[1] != "evt-2" {
		t.Fatalf("expected poll and tail events in order, got %v", ids)
	}

	client := collectorbridge.NewClient(cfg)
	cursor, err := client.LoadCursor()
	if err != nil {
		t.Fatalf("load cursor: %v", err)
	}
	if cursor.EventID != "evt-2" {
		t.Fatalf("expected cursor to advance to tail event, got %+v", cursor)
	}
}

func TestRunPollCatchupDoesNotAdvanceCursorOnFailure(t *testing.T) {
	t.Helper()
	event := map[string]any{
		"schema_version": "v1",
		"event_version":  "v1",
		"version":        "1",
		"event":          "log",
		"id":             "evt-1",
		"event_id":       "evt-1",
		"timestamp":      "2026-01-01T00:00:00Z",
		"kind":           "log",
		"service":        "checkout",
		"provenance":     "collector",
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/test/lql/query" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"columns": []string{"raw"},
			"rows":    []map[string]any{{"raw": event}},
		})
	}))
	defer server.Close()

	dir := t.TempDir()
	cursorPath := filepath.Join(dir, "collector.cursor")
	cfg := config.CollectorConfig{
		URL:             server.URL,
		Collector:       "test",
		SourceOfTruth:   true,
		BatchSize:       10,
		QueryTable:      "events",
		RawColumn:       "raw",
		TimestampColumn: "timestamp",
		CursorPath:      cursorPath,
	}

	client := collectorbridge.NewClient(cfg)
	state := &cursorState{}
	proc := &fakeBatchProcessor{err: errors.New("boom")}

	err := runPollCatchup(context.Background(), cfg, client, proc, state)
	if err == nil {
		t.Fatal("expected poll catch-up to fail")
	}
	if _, statErr := os.Stat(cursorPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected no persisted cursor on failure, got stat err=%v", statErr)
	}
	if !state.Current().Timestamp.IsZero() || state.Current().EventID != "" {
		t.Fatalf("expected in-memory cursor to remain zero, got %+v", state.Current())
	}
}

func TestRunPollCatchupOrdersEqualTimestampsByEventID(t *testing.T) {
	const timestamp = "2026-01-01T00:00:00Z"
	makeEvent := func(id string) map[string]any {
		return map[string]any{
			"schema_version": "v1",
			"event_version":  "v1",
			"version":        "1",
			"event":          "log",
			"id":             id,
			"event_id":       id,
			"timestamp":      timestamp,
			"kind":           "log",
			"service":        "checkout",
			"provenance":     "collector",
		}
	}
	// Timestamp-only ordering may return this physical order, which can split
	// the equal-timestamp group before its smallest event ID is fetched.
	events := []map[string]any{makeEvent("evt-b"), makeEvent("evt-c"), makeEvent("evt-a")}
	var queryCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/test/lql/query" {
			http.NotFound(w, r)
			return
		}
		var request struct {
			Query      string `json:"query"`
			Parameters map[string]struct {
				Value string `json:"value"`
			} `json:"parameters"`
			Limit int `json:"limit"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode query request: %v", err)
			http.Error(w, "invalid query request", http.StatusBadRequest)
			return
		}
		queryCalls++
		compositeOrder := strings.Contains(request.Query, "| sort timestamp asc, event_id asc | limit 2")
		if !compositeOrder {
			t.Errorf("query lacks stable composite order: %q", request.Query)
		}
		if request.Limit != 2 {
			t.Errorf("query limit = %d, want 2", request.Limit)
		}
		after := ""
		if binding, ok := request.Parameters["cursor_id"]; ok {
			after = binding.Value
		}
		page := make([]map[string]any, 0, len(events))
		for _, event := range events {
			if event["event_id"].(string) > after {
				page = append(page, event)
			}
		}
		if compositeOrder {
			sort.Slice(page, func(i, j int) bool {
				return page[i]["event_id"].(string) < page[j]["event_id"].(string)
			})
		}
		if len(page) > request.Limit {
			page = page[:request.Limit]
		}
		rows := make([]map[string]any, 0, len(page))
		for _, event := range page {
			rows = append(rows, map[string]any{"raw": event})
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{
			"columns": []string{"raw"},
			"rows":    rows,
		}); err != nil {
			t.Errorf("encode query response: %v", err)
		}
	}))
	defer server.Close()

	cfg := config.CollectorConfig{
		URL:             server.URL,
		Collector:       "test",
		BatchSize:       2,
		QueryTable:      "events",
		RawColumn:       "raw",
		TimestampColumn: "timestamp",
		CursorPath:      filepath.Join(t.TempDir(), "collector.cursor"),
	}
	processor := &fakeBatchProcessor{}
	state := &cursorState{}
	if err := runPollCatchup(context.Background(), cfg, collectorbridge.NewClient(cfg), processor, state); err != nil {
		t.Fatalf("run poll catch-up: %v", err)
	}
	got := processor.FlattenedIDs()
	if len(got) != 3 || got[0] != "evt-a" || got[1] != "evt-b" || got[2] != "evt-c" {
		t.Fatalf("catch-up lost or reordered equal-timestamp events: %v", got)
	}
	if queryCalls != 2 {
		t.Fatalf("query calls = %d, want two pages", queryCalls)
	}
}

func TestCursorLessZeroTimestamps(t *testing.T) {
	zero := time.Time{}
	later := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		a    collectorbridge.Cursor
		b    collectorbridge.Cursor
		want bool
	}{
		{
			name: "zero timestamps ascending ids",
			a:    collectorbridge.Cursor{Timestamp: zero, EventID: "a"},
			b:    collectorbridge.Cursor{Timestamp: zero, EventID: "b"},
			want: true,
		},
		{
			name: "zero timestamps descending ids",
			a:    collectorbridge.Cursor{Timestamp: zero, EventID: "b"},
			b:    collectorbridge.Cursor{Timestamp: zero, EventID: "a"},
			want: false,
		},
		{
			name: "zero timestamps equal ids are not less",
			a:    collectorbridge.Cursor{Timestamp: zero, EventID: "a"},
			b:    collectorbridge.Cursor{Timestamp: zero, EventID: "a"},
			want: false,
		},
		{
			name: "empty cursor precedes zero timestamp id",
			a:    collectorbridge.Cursor{Timestamp: zero},
			b:    collectorbridge.Cursor{Timestamp: zero, EventID: "a"},
			want: true,
		},
		{
			name: "zero timestamp id does not precede empty cursor",
			a:    collectorbridge.Cursor{Timestamp: zero, EventID: "a"},
			b:    collectorbridge.Cursor{Timestamp: zero},
			want: false,
		},
		{
			name: "zero timestamp precedes real timestamp",
			a:    collectorbridge.Cursor{Timestamp: zero, EventID: "z"},
			b:    collectorbridge.Cursor{Timestamp: later, EventID: "a"},
			want: true,
		},
		{
			name: "real timestamp does not precede zero timestamp",
			a:    collectorbridge.Cursor{Timestamp: later, EventID: "a"},
			b:    collectorbridge.Cursor{Timestamp: zero, EventID: "z"},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := cursorLess(tc.a, tc.b); got != tc.want {
				t.Fatalf("cursorLess(%+v, %+v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestCursorForEventsZeroTimestampsPicksGreatestID(t *testing.T) {
	events := []*models.Event{
		{ID: "c"},
		{ID: "a"},
		{ID: "b"},
	}

	got := cursorForEvents(events)
	if !got.Timestamp.IsZero() || got.EventID != "c" {
		t.Fatalf("expected zero-timestamp cursor with greatest ID c, got %+v", got)
	}
}

func TestIsEventAfterCursorZeroTimestamps(t *testing.T) {
	cursor := collectorbridge.Cursor{EventID: "b"}

	if isEventAfterCursor(&models.Event{ID: "a"}, cursor) {
		t.Fatal("event with smaller ID must not be after a zero-timestamp cursor with larger ID")
	}
	if !isEventAfterCursor(&models.Event{ID: "c"}, cursor) {
		t.Fatal("event with larger ID must be after a zero-timestamp cursor with smaller ID")
	}
}

func TestRunSourceOfTruthSyncHaltsOnUnrecoverableCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.cursor")
	if err := os.WriteFile(path, []byte(`{"timestamp":`), 0o600); err != nil {
		t.Fatal(err)
	}
	processor := &fakeBatchProcessor{}
	RunSourceOfTruthSync(context.Background(), config.CollectorConfig{
		SourceOfTruth: true,
		URL:           "http://127.0.0.1:1",
		Collector:     "test",
		CursorPath:    path,
	}, processor)
	if ids := processor.FlattenedIDs(); len(ids) != 0 {
		t.Fatalf("corrupt cursor must halt before replay, processed %v", ids)
	}
}

func TestSortAndDedupeEventsKeepsDistinctEventsWithSameID(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := &models.Event{
		ID: "shared-id", EventID: "shared-id", Timestamp: ts,
		Service: "checkout", Event: "charge", Raw: map[string]any{"seq": "one"},
	}
	second := &models.Event{
		ID: "shared-id", EventID: "shared-id", Timestamp: ts,
		Service: "payments", Event: "refund", Raw: map[string]any{"seq": "two"},
	}

	got := sortAndDedupeEvents([]*models.Event{second, first}, collectorbridge.Cursor{})
	if len(got) != 2 {
		t.Fatalf("expected both distinct events sharing an ID to be kept, got %d: %+v", len(got), got)
	}
	services := map[string]bool{}
	for _, event := range got {
		services[event.Service] = true
	}
	if !services["checkout"] || !services["payments"] {
		t.Fatalf("expected both distinct payloads to survive dedupe, got %v", services)
	}
}

func TestSortAndDedupeEventsKeepsDistinctEmptyIDEventsWithSameTimestamp(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := &models.Event{Timestamp: ts, Service: "alpha", Raw: map[string]any{"seq": "one"}}
	second := &models.Event{Timestamp: ts, Service: "beta", Raw: map[string]any{"seq": "two"}}

	got := sortAndDedupeEvents([]*models.Event{first, second}, collectorbridge.Cursor{})
	if len(got) != 2 {
		t.Fatalf("expected both empty-ID events at the same timestamp to be kept, got %d: %+v", len(got), got)
	}
}

func TestSortAndDedupeEventsStillCollapsesExactDuplicates(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	original := &models.Event{
		ID: "evt-1", EventID: "evt-1", Timestamp: ts,
		Service: "checkout", Event: "charge", Raw: map[string]any{"seq": "one"},
	}
	duplicate := &models.Event{
		ID: "evt-1", EventID: "evt-1", Timestamp: ts,
		Service: "checkout", Event: "charge", Raw: map[string]any{"seq": "one"},
	}

	got := sortAndDedupeEvents([]*models.Event{original, duplicate}, collectorbridge.Cursor{})
	if len(got) != 1 {
		t.Fatalf("expected exact duplicates to collapse to one event, got %d: %+v", len(got), got)
	}
}

func TestSortAndDedupeEventsDeterministicOrderingAcrossScenarios(t *testing.T) {
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	plusOneHour := time.FixedZone("UTC+1", 3600)

	// Helper representing the reference unconditional-hashing semantics.
	referenceSortAndDedupe := func(events []*models.Event, cursor collectorbridge.Cursor) []*models.Event {
		filtered := filterEventsAfterCursor(events, cursor)
		keys := make(map[*models.Event]string, len(filtered))
		for _, event := range filtered {
			keys[event] = eventIdentityKey(event)
		}
		sort.Slice(filtered, func(i, j int) bool {
			if !filtered[i].Timestamp.Equal(filtered[j].Timestamp) {
				return filtered[i].Timestamp.Before(filtered[j].Timestamp)
			}
			if filtered[i].ID != filtered[j].ID {
				return filtered[i].ID < filtered[j].ID
			}
			return keys[filtered[i]] < keys[filtered[j]]
		})
		unique := make([]*models.Event, 0, len(filtered))
		seen := make(map[string]struct{}, len(filtered))
		for _, event := range filtered {
			key := keys[event]
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			unique = append(unique, event)
		}
		return unique
	}

	assertMatchesReference := func(t *testing.T, events []*models.Event, cursor collectorbridge.Cursor) {
		t.Helper()
		want := referenceSortAndDedupe(events, cursor)
		got := sortAndDedupeEvents(events, cursor)
		if len(got) != len(want) {
			t.Fatalf("len(got) = %d, want %d", len(got), len(want))
		}
		for i := range want {
			if eventIdentityKey(got[i]) != eventIdentityKey(want[i]) {
				t.Fatalf("index %d mismatch: got %+v, want %+v", i, got[i], want[i])
			}
		}
	}

	t.Run("unique batch out of order", func(t *testing.T) {
		events := []*models.Event{
			{ID: "evt-3", Timestamp: base.Add(2 * time.Second), Service: "c"},
			{ID: "evt-1", Timestamp: base, Service: "a"},
			{ID: "evt-2", Timestamp: base.Add(time.Second), Service: "b"},
			{ID: "evt-0", Timestamp: base.Add(-time.Second), Service: "filtered"},
		}
		assertMatchesReference(t, events, collectorbridge.Cursor{Timestamp: base.Add(-time.Second), EventID: "evt-0"})
	})

	t.Run("exact duplicates mixed with unique events", func(t *testing.T) {
		e1 := &models.Event{ID: "evt-1", Timestamp: base, Service: "checkout", Raw: map[string]any{"k": "v1"}}
		e1Dup := &models.Event{ID: "evt-1", Timestamp: base, Service: "checkout", Raw: map[string]any{"k": "v1"}}
		e2 := &models.Event{ID: "evt-2", Timestamp: base.Add(time.Second), Service: "billing", Raw: map[string]any{"k": "v2"}}
		assertMatchesReference(t, []*models.Event{e2, e1Dup, e1, e1}, collectorbridge.Cursor{})
	})

	t.Run("empty-ID same-timestamp distinct and duplicate events", func(t *testing.T) {
		a := &models.Event{Timestamp: base, Service: "alpha", Raw: map[string]any{"seq": "1"}}
		b := &models.Event{Timestamp: base, Service: "beta", Raw: map[string]any{"seq": "2"}}
		aDup := &models.Event{Timestamp: base, Service: "alpha", Raw: map[string]any{"seq": "1"}}
		forward := sortAndDedupeEvents([]*models.Event{a, b, aDup}, collectorbridge.Cursor{})
		reverse := sortAndDedupeEvents([]*models.Event{aDup, b, a}, collectorbridge.Cursor{})
		assertMatchesReference(t, []*models.Event{a, b, aDup}, collectorbridge.Cursor{})
		if len(forward) != 2 || len(reverse) != 2 {
			t.Fatalf("expected 2 distinct empty-ID events, got forward=%d reverse=%d", len(forward), len(reverse))
		}
		if forward[0].Service != reverse[0].Service || forward[1].Service != reverse[1].Service {
			t.Fatalf("non-deterministic order for empty-ID collisions: forward=%v reverse=%v", forward, reverse)
		}
	})

	t.Run("distinct shared-ID same-timestamp events across input orders and timezones", func(t *testing.T) {
		first := &models.Event{
			ID: "shared", EventID: "shared", Timestamp: base,
			Service: "checkout", Event: "charge", Raw: map[string]any{"seq": "one"},
		}
		second := &models.Event{
			ID: "shared", EventID: "shared", Timestamp: base.In(plusOneHour),
			Service: "payments", Event: "refund", Raw: map[string]any{"seq": "two"},
		}
		firstDup := &models.Event{
			ID: "shared", EventID: "shared", Timestamp: base,
			Service: "checkout", Event: "charge", Raw: map[string]any{"seq": "one"},
		}
		before := &models.Event{ID: "aaa", Timestamp: base, Service: "before"}
		after := &models.Event{ID: "zzz", Timestamp: base, Service: "after"}

		in1 := []*models.Event{after, second, firstDup, before, first}
		in2 := []*models.Event{first, before, firstDup, second, after}
		assertMatchesReference(t, in1, collectorbridge.Cursor{})
		assertMatchesReference(t, in2, collectorbridge.Cursor{})

		got1 := sortAndDedupeEvents(in1, collectorbridge.Cursor{})
		got2 := sortAndDedupeEvents(in2, collectorbridge.Cursor{})
		if len(got1) != 4 || len(got2) != 4 {
			t.Fatalf("expected 4 events, got %d and %d", len(got1), len(got2))
		}
		for i := range got1 {
			if eventIdentityKey(got1[i]) != eventIdentityKey(got2[i]) {
				t.Fatalf("non-deterministic order at index %d", i)
			}
		}
	})
}

func makeBenchmarkEvents(n int, collisions bool) []*models.Event {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	events := make([]*models.Event, n)
	for i := 0; i < n; i++ {
		ts := base.Add(time.Duration(n-i) * time.Millisecond)
		id := fmt.Sprintf("evt-%06d", n-i)
		if collisions && i%4 == 0 && i > 0 {
			ts = events[i-1].Timestamp
			id = events[i-1].ID
		}
		events[i] = &models.Event{
			ID:         id,
			EventID:    id,
			Timestamp:  ts,
			Kind:       models.EventKindLog,
			Service:    "checkout",
			Event:      "checkout.request",
			TraceID:    fmt.Sprintf("trace-%06d", i),
			Provenance: "collector",
			Raw: map[string]any{
				"id":         id,
				"event_id":   id,
				"service":    "checkout",
				"event":      "checkout.request",
				"trace_id":   fmt.Sprintf("trace-%06d", i),
				"duration":   42.5,
				"status":     200,
				"attributes": map[string]any{"region": "us-west-2", "seq": i},
			},
		}
	}
	return events
}

func BenchmarkSortAndDedupeEvents(b *testing.B) {
	for _, size := range []int{256, 1000} {
		b.Run(fmt.Sprintf("unique_%d", size), func(b *testing.B) {
			events := makeBenchmarkEvents(size, false)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got := sortAndDedupeEvents(events, collectorbridge.Cursor{})
				if len(got) != size {
					b.Fatalf("got %d events, want %d", len(got), size)
				}
			}
		})
	}
	b.Run("collisions_256", func(b *testing.B) {
		events := makeBenchmarkEvents(256, true)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got := sortAndDedupeEvents(events, collectorbridge.Cursor{})
			if len(got) == 0 {
				b.Fatal("expected non-empty result")
			}
		}
	})
}

type aheadOfGraphEventStore struct {
	storage.EventStore
	all []*models.Event
}

func (s *aheadOfGraphEventStore) FindByTraceID(_ context.Context, traceID string) ([]*models.Event, error) {
	var out []*models.Event
	for _, e := range s.all {
		if e.TraceID == traceID {
			out = append(out, e)
		}
	}
	return out, nil
}

func (s *aheadOfGraphEventStore) FindByIncidentID(_ context.Context, incidentID string) ([]*models.Event, error) {
	var out []*models.Event
	for _, e := range s.all {
		if e.IncidentID == incidentID {
			out = append(out, e)
		}
	}
	return out, nil
}

func TestMultiBatchCollectorSyncWithRealDuckDBCrossBatchTraceAndIncident(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	stor, err := storage.NewDuckDBStorage(filepath.Join(dir, "sync-multibatch.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	ts1 := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	ts2 := ts1.Add(time.Second)
	ts3 := ts1.Add(2 * time.Second)
	ts4 := ts1.Add(3 * time.Second)

	// Collector already contains all 4 events: trace-split (evt-t1, evt-t2) and
	// incident-split (evt-i1, evt-i2) each span across batch 1 and batch 2.
	evtT1 := &models.Event{ID: "evt-t1", EventID: "evt-t1", Timestamp: ts1, Kind: models.EventKindLog, Service: "api", TraceID: "trace-split", Provenance: "collector"}
	evtI1 := &models.Event{ID: "evt-i1", EventID: "evt-i1", Timestamp: ts2, Kind: models.EventKindLog, Service: "api", IncidentID: "inc-split", Provenance: "collector"}
	evtT2 := &models.Event{ID: "evt-t2", EventID: "evt-t2", Timestamp: ts3, Kind: models.EventKindLog, Service: "db", TraceID: "trace-split", Provenance: "collector"}
	evtI2 := &models.Event{ID: "evt-i2", EventID: "evt-i2", Timestamp: ts4, Kind: models.EventKindLog, Service: "db", IncidentID: "inc-split", Provenance: "collector"}

	collectorEvents := &aheadOfGraphEventStore{
		EventStore: stor.Events(),
		all:        []*models.Event{evtT1, evtI1, evtT2, evtI2},
	}

	eventProc := processor.NewEventProcessor(collectorEvents, stor.Topology(), stor.Graph())
	batchProc := &fetchedBatchAdapter{proc: eventProc}

	cfg := config.CollectorConfig{
		Collector:       "test",
		SourceOfTruth:   true,
		CursorPath:      filepath.Join(dir, "collector.cursor"),
		BatchSize:       2,
		QueryTable:      "events",
		RawColumn:       "raw",
		TimestampColumn: "timestamp",
	}
	client := collectorbridge.NewClient(cfg)
	state := &cursorState{}

	// Batch 1 contains evt-t1 and evt-i1 while evt-t2 and evt-i2 are not yet in graph_nodes.
	if err := flushBatch(ctx, client, batchProc, state, []*models.Event{evtT1, evtI1}); err != nil {
		t.Fatalf("flushBatch(batch 1) failed: %v", err)
	}
	cur1 := state.Current()
	if cur1.EventID != "evt-i1" || !cur1.Timestamp.Equal(ts2) {
		t.Fatalf("cursor after batch 1 = %+v, want evt-i1 @ %s", cur1, ts2)
	}

	// Batch 2 delivers evt-t2 and evt-i2; cursor advances and cross-batch edges are created.
	if err := flushBatch(ctx, client, batchProc, state, []*models.Event{evtT2, evtI2}); err != nil {
		t.Fatalf("flushBatch(batch 2) failed: %v", err)
	}
	cur2 := state.Current()
	if cur2.EventID != "evt-i2" || !cur2.Timestamp.Equal(ts4) {
		t.Fatalf("cursor after batch 2 = %+v, want evt-i2 @ %s", cur2, ts4)
	}

	traceEdges, err := stor.Graph().GetEdges(ctx, "evt-t2", string(models.EdgeTypeSameTrace))
	if err != nil {
		t.Fatalf("GetEdges(same_trace): %v", err)
	}
	var foundTraceEdge bool
	for _, e := range traceEdges {
		if (e.FromNodeID == "evt-t2" && e.ToNodeID == "evt-t1") || (e.FromNodeID == "evt-t1" && e.ToNodeID == "evt-t2") {
			foundTraceEdge = true
		}
	}
	if !foundTraceEdge {
		t.Fatalf("expected cross-batch same_trace edge between evt-t1 and evt-t2, got %+v", traceEdges)
	}

	incidentEdges, err := stor.Graph().GetEdges(ctx, "evt-i2", string(models.EdgeTypeSameIncident))
	if err != nil {
		t.Fatalf("GetEdges(same_incident): %v", err)
	}
	var foundIncidentEdge bool
	for _, e := range incidentEdges {
		if (e.FromNodeID == "evt-i2" && e.ToNodeID == "evt-i1") || (e.FromNodeID == "evt-i1" && e.ToNodeID == "evt-i2") {
			foundIncidentEdge = true
		}
	}
	if !foundIncidentEdge {
		t.Fatalf("expected cross-batch same_incident edge between evt-i1 and evt-i2, got %+v", incidentEdges)
	}
}

type fetchedBatchAdapter struct {
	proc *processor.EventProcessor
}

func (a *fetchedBatchAdapter) ProcessBatch(ctx context.Context, events []*models.Event) error {
	return a.proc.ProcessFetchedBatch(ctx, events)
}
