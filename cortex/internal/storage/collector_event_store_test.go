package storage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	transportcontracts "github.com/astraive/loza/spec/transport/contracts"
)

// TestCollectorBackedEventStoreWritesAreNotSilentlyDiscarded guards against the
// regression where Save and SaveBatch logged a warning and returned nil, giving
// callers a false success while dropping their events. Writes against a
// collector-backed (SourceOfTruth) store must now report an explicit error.
func TestCollectorBackedEventStoreWritesAreNotSilentlyDiscarded(t *testing.T) {
	store := newCollectorBackedEventStore(config.CollectorConfig{})
	ctx := context.Background()

	t.Run("Save", func(t *testing.T) {
		event := &models.Event{ID: "evt-1", Service: "checkout"}

		err := store.Save(ctx, event, &LifecycleData{EventID: event.ID})
		if err == nil {
			t.Fatal("Save silently discarded the event by returning nil")
		}
		if !errors.Is(err, ErrCollectorReadOnly) {
			t.Fatalf("Save error = %v, want ErrCollectorReadOnly", err)
		}
		if !strings.Contains(err.Error(), event.ID) {
			t.Fatalf("Save error %q does not identify the dropped event", err)
		}
	})

	t.Run("SaveBatch", func(t *testing.T) {
		events := []*models.Event{
			{ID: "evt-1", Service: "checkout"},
			{ID: "evt-2", Service: "checkout"},
		}

		err := store.SaveBatch(ctx, events, []*LifecycleData{{}, {}})
		if err == nil {
			t.Fatal("SaveBatch silently discarded the events by returning nil")
		}
		if !errors.Is(err, ErrCollectorReadOnly) {
			t.Fatalf("SaveBatch error = %v, want ErrCollectorReadOnly", err)
		}
		if !strings.Contains(err.Error(), "2 events") {
			t.Fatalf("SaveBatch error %q does not report the dropped event count", err)
		}
	})
}

func TestCollectorBackedEventStoreAnchorLookupsUseLimitOne(t *testing.T) {
	var paths []string
	var limits []int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		var req transportcontracts.CollectorEventsFetchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		limits = append(limits, req.Limit)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(transportcontracts.CollectorEventsFetchResponse{
			SchemaVersion: transportcontracts.CollectorEventsFetchSchemaVersionV1,
			Events: []map[string]any{
				{
					"schema_version": "v1",
					"event_version":  "v1",
					"kind":           "event",
					"event_id":       "anchor-evt-1",
					"timestamp":      "2026-05-01T10:00:00Z",
					"service":        "checkout",
					"event":          "checkout.request",
				},
			},
			Count: 1,
		})
	}))
	defer server.Close()

	store := newCollectorBackedEventStore(config.CollectorConfig{URL: server.URL, Collector: "test-collector"})
	anchorStore, ok := store.(EventAnchorStore)
	if !ok {
		t.Fatal("collectorBackedEventStore must implement EventAnchorStore")
	}

	traceAnchors, err := anchorStore.FindTraceAnchorIDs(context.Background(), []string{"trace-1"})
	if err != nil {
		t.Fatalf("FindTraceAnchorIDs: %v", err)
	}
	if traceAnchors["trace-1"] != "anchor-evt-1" {
		t.Fatalf("FindTraceAnchorIDs = %+v, want anchor-evt-1", traceAnchors)
	}

	incAnchors, err := anchorStore.FindIncidentAnchorIDs(context.Background(), []string{"inc-1"})
	if err != nil {
		t.Fatalf("FindIncidentAnchorIDs: %v", err)
	}
	if incAnchors["inc-1"] != "anchor-evt-1" {
		t.Fatalf("FindIncidentAnchorIDs = %+v, want anchor-evt-1", incAnchors)
	}

	if len(paths) != 2 {
		t.Fatalf("expected 2 collector requests, got %d", len(paths))
	}
	for i, p := range paths {
		if p != "/collectors/test-collector/v1/events/fetch" {
			t.Fatalf("path[%d] = %q, want /collectors/test-collector/v1/events/fetch", i, p)
		}
		if limits[i] != 1 {
			t.Fatalf("limit[%d] = %d, want 1 (not 1000)", i, limits[i])
		}
	}
}
