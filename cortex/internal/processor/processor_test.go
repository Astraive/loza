package processor

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/graph"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

type fakeEventStore struct {
	saved         []*models.Event
	batchSaved    [][]*models.Event
	byTraceID     map[string][]*models.Event
	byIncident    map[string][]*models.Event
	traceCalls    int
	incidentCalls int
	traceErr      error
	incidentErr   error
}

func (f *fakeEventStore) Save(_ context.Context, event *models.Event, _ *storage.LifecycleData) error {
	f.saved = append(f.saved, event)
	return nil
}

func (f *fakeEventStore) SaveBatch(_ context.Context, events []*models.Event, _ []*storage.LifecycleData) error {
	batch := make([]*models.Event, len(events))
	copy(batch, events)
	f.batchSaved = append(f.batchSaved, batch)
	return nil
}

func (f *fakeEventStore) Get(_ context.Context, id string) (*models.Event, error) {
	return nil, errors.New("not found")
}

func (f *fakeEventStore) List(context.Context, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByTraceID(_ context.Context, traceID string) ([]*models.Event, error) {
	f.traceCalls++
	if f.traceErr != nil {
		return nil, f.traceErr
	}
	return f.byTraceID[traceID], nil
}

func (f *fakeEventStore) FindByIncidentID(_ context.Context, incidentID string) ([]*models.Event, error) {
	f.incidentCalls++
	if f.incidentErr != nil {
		return nil, f.incidentErr
	}
	return f.byIncident[incidentID], nil
}

func (f *fakeEventStore) FindByService(context.Context, string, string, string) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByEventName(context.Context, string, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByOutcome(context.Context, string, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByLevel(context.Context, string, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByDurationRange(context.Context, float64, float64, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByEnvironment(context.Context, string, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) FindByRelease(context.Context, string, int, int) ([]*models.Event, error) {
	return nil, nil
}

func (f *fakeEventStore) AverageDuration(context.Context, string, time.Time, time.Time) (float64, error) {
	return 0, nil
}

func (f *fakeEventStore) CountByEventName(context.Context, string, time.Time, time.Time) (map[string]int64, error) {
	return nil, nil
}

func (f *fakeEventStore) CountByOutcome(context.Context, string, time.Time, time.Time) (map[string]int64, error) {
	return nil, nil
}

func (f *fakeEventStore) PercentileDuration(context.Context, string, float64, time.Time, time.Time) (float64, error) {
	return 0, nil
}

func (f *fakeEventStore) DistinctServices(context.Context) ([]string, error) {
	return nil, nil
}

func (f *fakeEventStore) DistinctEventNames(context.Context) ([]string, error) {
	return nil, nil
}

func (f *fakeEventStore) ListLifecycleSummaries(context.Context, *storage.LifecycleFilter) ([]*models.LifecycleSummary, int, error) {
	return nil, 0, nil
}

type fakeTopologyStoreForProcessor struct {
	alias       *models.ServiceAlias
	getAliasErr error
}

func (f *fakeTopologyStoreForProcessor) SaveAlias(context.Context, *models.ServiceAlias) error {
	return nil
}

func (f *fakeTopologyStoreForProcessor) GetAlias(_ context.Context, alias, timestamp string) (*models.ServiceAlias, error) {
	if f.getAliasErr != nil {
		return nil, f.getAliasErr
	}
	if f.alias != nil && f.alias.Alias == alias {
		return f.alias, nil
	}
	return nil, storage.ErrNotFound
}

func (f *fakeTopologyStoreForProcessor) GetHistory(context.Context, string) ([]*models.ServiceAlias, error) {
	return nil, nil
}

type fakeGraphStoreForProcessor struct {
	nodes      []*models.Node
	edges      []*models.Edge
	saveEdgeFn func(*models.Edge) error
}

func (f *fakeGraphStoreForProcessor) SaveNode(_ context.Context, node *models.Node) error {
	f.nodes = append(f.nodes, node)
	return nil
}

func (f *fakeGraphStoreForProcessor) GetNode(context.Context, string) (*models.Node, error) {
	return nil, errors.New("not found")
}

func (f *fakeGraphStoreForProcessor) ListNodes(context.Context, string, int) ([]*models.Node, error) {
	return nil, nil
}

func (f *fakeGraphStoreForProcessor) SaveEdge(_ context.Context, edge *models.Edge) error {
	if f.saveEdgeFn != nil {
		if err := f.saveEdgeFn(edge); err != nil {
			return err
		}
	}
	f.edges = append(f.edges, edge)
	return nil
}

func (f *fakeGraphStoreForProcessor) GetEdges(context.Context, string, string) ([]*models.Edge, error) {
	return nil, nil
}

func (f *fakeGraphStoreForProcessor) Traverse(context.Context, string, models.TraversalOptions) (*models.GraphView, error) {
	return nil, nil
}

func TestNewConfiguredEventProcessorRedactsPII(t *testing.T) {
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewConfiguredEventProcessor(events, topology, graphStore, config.PIIRedactionConfig{
		Enabled: true,
		Mode:    "enforce",
	})

	event := &models.Event{
		ID:         "evt-redact",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "api",
		Provenance: "loza",
		Raw: map[string]any{
			"email":   "alice@example.com",
			"api_key": "super-secret",
			"message": "plain text",
		},
	}
	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}
	if len(events.saved) != 1 {
		t.Fatalf("expected one saved event, got %d", len(events.saved))
	}
	raw := events.saved[0].Raw
	if got := raw["email"]; got != "[REDACTED]" {
		t.Fatalf("email not redacted: %v", got)
	}
	if got := raw["api_key"]; got != "[REDACTED]" {
		t.Fatalf("api_key not redacted: %v", got)
	}
	if got := raw["message"]; got != "plain text" {
		t.Fatalf("non-sensitive value unexpectedly changed: %v", got)
	}
}

func TestNewConfiguredEventProcessorRedactsSyncBatch(t *testing.T) {
	// The collector source-of-truth sync submits pulled events through ProcessBatch.
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewConfiguredEventProcessor(events, topology, graphStore, config.PIIRedactionConfig{
		Enabled: true,
		Mode:    "enforce",
	})

	batch := []*models.Event{{
		ID:         "evt-sync",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "worker",
		Provenance: "collector",
		Raw: map[string]any{
			"email": "bob@example.com",
			"note":  "contact bob@example.com for details",
		},
	}}
	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("process batch: %v", err)
	}
	if len(events.batchSaved) != 1 || len(events.batchSaved[0]) != 1 {
		t.Fatalf("expected one saved batch event, got %+v", events.batchSaved)
	}
	raw := events.batchSaved[0][0].Raw
	if got := raw["email"]; got != "[REDACTED]" {
		t.Fatalf("sync batch email not redacted: %v", got)
	}
	if got := raw["note"]; got != "contact [REDACTED] for details" {
		t.Fatalf("sync batch pattern PII not redacted: %v", got)
	}
}

func TestNewConfiguredEventProcessorDisabledFailsClosed(t *testing.T) {
	events := &fakeEventStore{}
	p := NewConfiguredEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{}, config.PIIRedactionConfig{Enabled: false})

	event := &models.Event{
		ID: "evt-plain", Timestamp: time.Now(), Kind: models.EventKindLog,
		Service: "api", Provenance: "loza",
		Raw: map[string]any{"email": "alice@example.com"},
	}
	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}
	// Redaction has no silent pass-through: a disabled config still yields a
	// redactor built from an empty config, which fails closed to enforce mode.
	// Previously this path attached a no-op redactor that leaked PII.
	if got := events.saved[0].Raw["email"]; got != "[REDACTED]" {
		t.Fatalf("disabled redaction must fail closed and still redact: %v", got)
	}
}

func TestNewEventProcessorHasSafeDefaultRedactor(t *testing.T) {
	// The raw constructor is safe by default: redactor is never nil and is a
	// no-op, while production paths always attach one via the factory.
	p := NewEventProcessor(&fakeEventStore{}, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{})
	if p.redactor == nil {
		t.Fatal("expected a non-nil default redactor")
	}
}

func TestProcessEventCreatesGraphNodes(t *testing.T) {
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{
		alias: &models.ServiceAlias{Alias: "svc-a", Canonical: "svc-b"},
	}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	event := &models.Event{
		ID:         "evt-1",
		Timestamp:  time.Now(),
		Kind:       models.EventKindDeploy,
		Service:    "svc-a",
		Provenance: "jsonl",
		Raw: map[string]any{
			"message":  "deploy failed",
			"secret":   "should-not-be-copied",
			"version":  "1.2.3",
			"trace_id": "trace-1",
		},
	}
	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}
	if len(events.saved) != 1 || events.saved[0].CreatedAt.IsZero() {
		t.Fatalf("expected normalized saved event, got %+v", events.saved)
	}
	if len(graphStore.nodes) != 3 {
		t.Fatalf("expected service, event, and deploy nodes, got %d", len(graphStore.nodes))
	}
	if len(graphStore.edges) != 2 {
		t.Fatalf("expected event-service and deploy-service edges, got %d", len(graphStore.edges))
	}
	if _, ok := graphStore.nodes[1].Attributes["secret"]; ok {
		t.Fatalf("expected graph node attrs to avoid copying raw secrets, got %+v", graphStore.nodes[1].Attributes)
	}
	if graphStore.nodes[1].Attributes["message"] != "deploy failed" {
		t.Fatalf("expected graph node attrs to keep derived message, got %+v", graphStore.nodes[1].Attributes)
	}
}

func TestProcessJSONLDefaultsProvenance(t *testing.T) {
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	payload := bytes.NewBufferString(`{"id":"evt-2","timestamp":"2026-01-01T00:00:00Z","kind":"log","service":"svc-a"}` + "\n")
	if err := p.ProcessJSONL(context.Background(), payload); err != nil {
		t.Fatalf("process jsonl: %v", err)
	}
	if len(events.batchSaved) != 1 || len(events.batchSaved[0]) != 1 {
		t.Fatalf("expected one batch event, got %+v", events.batchSaved)
	}
	if got := events.batchSaved[0][0].Provenance; got != "jsonl" {
		t.Fatalf("expected jsonl provenance, got %s", got)
	}
}

func TestProcessEventSameTraceAndIncidentEdgeIDsAreDistinct(t *testing.T) {
	related := &models.Event{
		ID:         "evt-related",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		TraceID:    "trace-1",
		IncidentID: "incident-1",
	}
	events := &fakeEventStore{
		byTraceID:  map[string][]*models.Event{"trace-1": {related}},
		byIncident: map[string][]*models.Event{"incident-1": {related}},
	}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, graphStore)

	event := &models.Event{
		ID:         "evt-1",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		TraceID:    "trace-1",
		IncidentID: "incident-1",
	}
	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}

	var traceEdge, incidentEdge *models.Edge
	for _, edge := range graphStore.edges {
		switch edge.Type {
		case models.EdgeTypeSameTrace:
			traceEdge = edge
		case models.EdgeTypeSameIncident:
			incidentEdge = edge
		}
	}
	if traceEdge == nil {
		t.Fatalf("expected same-trace edge, got %+v", graphStore.edges)
	}
	if incidentEdge == nil {
		t.Fatalf("expected same-incident edge, got %+v", graphStore.edges)
	}
	if traceEdge.ID == incidentEdge.ID {
		t.Fatalf("same-trace and same-incident edges must have distinct IDs, both were %q", traceEdge.ID)
	}
	if want := "evt-1->evt-related:same_trace"; traceEdge.ID != want {
		t.Fatalf("expected same-trace edge ID %q, got %q", want, traceEdge.ID)
	}
	if want := "evt-1->evt-related:same_incident"; incidentEdge.ID != want {
		t.Fatalf("expected same-incident edge ID %q, got %q", want, incidentEdge.ID)
	}
}

func TestProcessEventDeduplicatesRepeatedRelatedEdges(t *testing.T) {
	related := &models.Event{
		ID:        "evt-related",
		Timestamp: time.Now(),
		Kind:      models.EventKindLog,
		Service:   "svc-a",
		TraceID:   "trace-1",
	}
	events := &fakeEventStore{
		byTraceID: map[string][]*models.Event{"trace-1": {related, related}},
	}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, graphStore)

	event := &models.Event{
		ID:        "evt-1",
		Timestamp: time.Now(),
		Kind:      models.EventKindLog,
		Service:   "svc-a",
		TraceID:   "trace-1",
	}
	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}

	traceEdgeIDs := map[string]bool{}
	for _, edge := range graphStore.edges {
		if edge.Type == models.EdgeTypeSameTrace {
			traceEdgeIDs[edge.ID] = true
		}
	}
	if len(traceEdgeIDs) != 2 {
		t.Fatalf("expected exactly two deduplicated bidirectional same-trace edges, got %d in %+v", len(traceEdgeIDs), graphStore.edges)
	}
	if !traceEdgeIDs["evt-1->evt-related:same_trace"] || !traceEdgeIDs["evt-related->evt-1:same_trace"] {
		t.Fatalf("expected bidirectional same-trace edges between evt-1 and evt-related, got %+v", traceEdgeIDs)
	}
}

func TestProcessBatchUsesCanonicalServiceForGraphNodes(t *testing.T) {
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{
		alias: &models.ServiceAlias{Alias: "svc-a", Canonical: "svc-b"},
	}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	batch := []*models.Event{
		{
			ID:         "evt-1",
			Timestamp:  time.Now(),
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			Provenance: "jsonl",
		},
		{
			ID:         "evt-2",
			Timestamp:  time.Now(),
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			Provenance: "jsonl",
		},
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("process batch: %v", err)
	}

	// The batch path must still resolve the alias to the canonical service and
	// use it for graph nodes/edges; removing the dead per-event map must not
	// drop canonicalization.
	canonicalNodes := 0
	for _, node := range graphStore.nodes {
		if node.Type == models.NodeTypeService {
			if node.ID != "svc-b" {
				t.Fatalf("expected canonical service node svc-b, got %q", node.ID)
			}
			canonicalNodes++
		}
	}
	if canonicalNodes != 1 {
		t.Fatalf("expected 1 deduplicated canonical service node per batch, got %d (nodes: %+v)", canonicalNodes, graphStore.nodes)
	}

	dependsOnEdges := 0
	for _, edge := range graphStore.edges {
		if edge.Type == models.EdgeTypeDependsOn {
			if edge.ToNodeID != "svc-b" {
				t.Fatalf("expected depends-on edge to canonical service svc-b, got %q", edge.ToNodeID)
			}
			dependsOnEdges++
		}
	}
	if dependsOnEdges != len(batch) {
		t.Fatalf("expected %d depends-on edges to canonical service, got %d", len(batch), dependsOnEdges)
	}
}

func TestProcessBatchLinksLocalTrace(t *testing.T) {
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	ts := time.Now()
	batch := []*models.Event{
		{
			ID:         "evt-1",
			Timestamp:  ts,
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			TraceID:    "trace-1",
			Provenance: "jsonl",
		},
		{
			ID:         "evt-2",
			Timestamp:  ts.Add(time.Second),
			Kind:       models.EventKindMetric,
			Service:    "svc-a",
			TraceID:    "trace-1",
			Provenance: "jsonl",
		},
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("process batch: %v", err)
	}
	// External trace events must be queried even when multiple batch events share
	// the trace, so pre-existing events connected to the trace are not omitted.
	if events.traceCalls != 1 {
		t.Fatalf("expected one trace lookup for the shared-trace group, got %d", events.traceCalls)
	}

	foundLocalTraceEdge := false
	for _, edge := range graphStore.edges {
		if edge.Type == models.EdgeTypeSameTrace &&
			((edge.FromNodeID == "evt-1" && edge.ToNodeID == "evt-2") ||
				(edge.FromNodeID == "evt-2" && edge.ToNodeID == "evt-1")) {
			foundLocalTraceEdge = true
			break
		}
	}
	if !foundLocalTraceEdge {
		t.Fatalf("expected same-trace edge between local batch events, got %+v", graphStore.edges)
	}
}

func TestProcessJSONLAcceptsLineLargerThan64KB(t *testing.T) {
	events := &fakeEventStore{}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{})

	// 128KB exceeds bufio.Scanner's default 64KB token limit. The line is also
	// intentionally not newline-terminated to cover the final-line path.
	largeMessage := strings.Repeat("x", 128*1024)
	line := fmt.Sprintf(`{"id":"evt-large","timestamp":"2026-01-01T00:00:00Z","kind":"log","service":"svc-a","message":%q}`, largeMessage)

	if err := p.ProcessJSONL(context.Background(), strings.NewReader(line)); err != nil {
		t.Fatalf("process jsonl with a large line: %v", err)
	}
	if len(events.batchSaved) != 1 || len(events.batchSaved[0]) != 1 {
		t.Fatalf("expected one event from large line, got %+v", events.batchSaved)
	}
	got, ok := events.batchSaved[0][0].Raw["message"].(string)
	if !ok || got != largeMessage {
		t.Fatalf("large raw payload was not preserved")
	}
}

func TestProcessJSONLFlushesBoundedBatches(t *testing.T) {
	events := &fakeEventStore{}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{})

	var payload bytes.Buffer
	total := jsonlBatchSize + 5
	for i := 0; i < total; i++ {
		fmt.Fprintf(&payload, "{\"id\":\"evt-%d\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"kind\":\"log\",\"service\":\"svc-a\"}\n", i)
	}

	if err := p.ProcessJSONL(context.Background(), &payload); err != nil {
		t.Fatalf("process jsonl: %v", err)
	}
	if len(events.batchSaved) != 2 {
		t.Fatalf("expected 2 bounded batches, got %d", len(events.batchSaved))
	}
	if len(events.batchSaved[0]) != jsonlBatchSize || len(events.batchSaved[1]) != 5 {
		t.Fatalf("expected batch sizes %d and 5, got %d and %d",
			jsonlBatchSize, len(events.batchSaved[0]), len(events.batchSaved[1]))
	}
}

func TestProcessBatchLinksLocalTraceWithoutStoreLookup(t *testing.T) {
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	ts := time.Now()
	batch := []*models.Event{
		{
			ID:         "evt-1",
			Timestamp:  ts,
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			TraceID:    "trace-1",
			Provenance: "jsonl",
		},
		{
			ID:         "evt-2",
			Timestamp:  ts.Add(time.Second),
			Kind:       models.EventKindMetric,
			Service:    "svc-a",
			TraceID:    "trace-1",
			Provenance: "jsonl",
		},
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("process batch: %v", err)
	}
	// External trace events must be queried even when multiple batch events share
	// the trace, so pre-existing events connected to the trace are not omitted.
	if events.traceCalls != 1 {
		t.Fatalf("expected one trace lookup for the shared-trace group, got %d", events.traceCalls)
	}

	foundLocalTraceEdge := false
	for _, edge := range graphStore.edges {
		if edge.Type == models.EdgeTypeSameTrace &&
			((edge.FromNodeID == "evt-1" && edge.ToNodeID == "evt-2") ||
				(edge.FromNodeID == "evt-2" && edge.ToNodeID == "evt-1")) {
			foundLocalTraceEdge = true
			break
		}
	}
	if !foundLocalTraceEdge {
		t.Fatalf("expected same-trace edge between local batch events, got %+v", graphStore.edges)
	}
}

func TestProcessBatchLinksExternalTraceEventsWithMultipleLocalEvents(t *testing.T) {
	external := &models.Event{
		ID:         "external-1",
		Timestamp:  time.Now().Add(-time.Hour),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		TraceID:    "trace-1",
		Provenance: "jsonl",
	}
	events := &fakeEventStore{
		byTraceID: map[string][]*models.Event{
			"trace-1": {external},
		},
	}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	ts := time.Now()
	batch := []*models.Event{
		{
			ID:         "evt-1",
			Timestamp:  ts,
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			TraceID:    "trace-1",
			Provenance: "jsonl",
		},
		{
			ID:         "evt-2",
			Timestamp:  ts.Add(time.Second),
			Kind:       models.EventKindMetric,
			Service:    "svc-a",
			TraceID:    "trace-1",
			Provenance: "jsonl",
		},
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("process batch: %v", err)
	}

	connected := map[string]bool{}
	for _, edge := range graphStore.edges {
		if edge.Type != models.EdgeTypeSameTrace {
			continue
		}
		for _, localID := range []string{"evt-1", "evt-2"} {
			if (edge.FromNodeID == localID && edge.ToNodeID == external.ID) ||
				(edge.ToNodeID == localID && edge.FromNodeID == external.ID) {
				connected[localID] = true
			}
		}
	}
	for _, localID := range []string{"evt-1", "evt-2"} {
		if !connected[localID] {
			t.Fatalf("expected external trace event to be linked to %s, got edges %+v", localID, graphStore.edges)
		}
	}
}

func TestProcessBatchLinksExternalIncidentEventsWithMultipleLocalEvents(t *testing.T) {
	external := &models.Event{
		ID:         "external-incident-1",
		Timestamp:  time.Now().Add(-time.Hour),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		IncidentID: "incident-1",
		Provenance: "jsonl",
	}
	events := &fakeEventStore{
		byIncident: map[string][]*models.Event{
			"incident-1": {external},
		},
	}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(events, topology, graphStore)

	ts := time.Now()
	batch := []*models.Event{
		{
			ID:         "evt-1",
			Timestamp:  ts,
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			IncidentID: "incident-1",
			Provenance: "jsonl",
		},
		{
			ID:         "evt-2",
			Timestamp:  ts.Add(time.Second),
			Kind:       models.EventKindMetric,
			Service:    "svc-a",
			IncidentID: "incident-1",
			Provenance: "jsonl",
		},
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("process batch: %v", err)
	}
	if events.incidentCalls != 1 {
		t.Fatalf("expected one incident lookup for the shared-incident group, got %d", events.incidentCalls)
	}

	connected := map[string]bool{}
	for _, edge := range graphStore.edges {
		if edge.Type != models.EdgeTypeSameIncident {
			continue
		}
		for _, localID := range []string{"evt-1", "evt-2"} {
			if (edge.FromNodeID == localID && edge.ToNodeID == external.ID) ||
				(edge.ToNodeID == localID && edge.FromNodeID == external.ID) {
				connected[localID] = true
			}
		}
	}
	for _, localID := range []string{"evt-1", "evt-2"} {
		if !connected[localID] {
			t.Fatalf("expected external incident event to be linked to %s, got edges %+v", localID, graphStore.edges)
		}
	}
}

func TestProcessEventReturnsAggregatedLinkEdgeSaveErrors(t *testing.T) {
	errLinkA := errors.New("link A save failed")
	errLinkB := errors.New("link B save failed")
	events := &fakeEventStore{}
	topology := &fakeTopologyStoreForProcessor{}
	graphStore := &fakeGraphStoreForProcessor{
		saveEdgeFn: func(edge *models.Edge) error {
			switch edge.ToNodeID {
			case "target-a":
				return errLinkA
			case "target-b":
				return errLinkB
			default:
				return nil
			}
		},
	}
	p := NewEventProcessor(events, topology, graphStore)

	event := &models.Event{
		ID:         "evt-links",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		Provenance: "jsonl",
		Links: []*models.EventLink{
			{Type: "co_occurred", Target: "target-a"},
			{Type: "co_occurred", Target: "target-b"},
		},
	}

	err := p.ProcessEvent(context.Background(), event)
	if err == nil {
		t.Fatal("expected ProcessEvent to fail when link edges cannot be persisted")
	}
	if !errors.Is(err, errLinkA) || !errors.Is(err, errLinkB) {
		t.Fatalf("expected both link edge failures to be reported, got %v", err)
	}
}

func TestProcessEventReturnsTraceEdgeSaveError(t *testing.T) {
	errTraceEdge := errors.New("trace edge save failed")
	events := &fakeEventStore{
		byTraceID: map[string][]*models.Event{
			"trace-1": {{ID: "evt-related", Timestamp: time.Now(), Kind: models.EventKindLog, Service: "svc-a"}},
		},
	}
	graphStore := &fakeGraphStoreForProcessor{
		saveEdgeFn: func(edge *models.Edge) error {
			if edge.Type == models.EdgeTypeSameTrace {
				return errTraceEdge
			}
			return nil
		},
	}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, graphStore)

	event := &models.Event{
		ID:         "evt-1",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		TraceID:    "trace-1",
		Provenance: "jsonl",
	}

	if err := p.ProcessEvent(context.Background(), event); !errors.Is(err, errTraceEdge) {
		t.Fatalf("expected trace edge save failure to be returned, got %v", err)
	}
}

func TestProcessEventReturnsIncidentEdgeSaveError(t *testing.T) {
	errIncidentEdge := errors.New("incident edge save failed")
	events := &fakeEventStore{
		byIncident: map[string][]*models.Event{
			"inc-1": {{ID: "evt-related", Timestamp: time.Now(), Kind: models.EventKindLog, Service: "svc-a"}},
		},
	}
	graphStore := &fakeGraphStoreForProcessor{
		saveEdgeFn: func(edge *models.Edge) error {
			if edge.Type == models.EdgeTypeSameIncident {
				return errIncidentEdge
			}
			return nil
		},
	}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, graphStore)

	event := &models.Event{
		ID:         "evt-1",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		IncidentID: "inc-1",
		Provenance: "jsonl",
	}

	if err := p.ProcessEvent(context.Background(), event); !errors.Is(err, errIncidentEdge) {
		t.Fatalf("expected incident edge save failure to be returned, got %v", err)
	}
}

func TestProcessEventReturnsTraceLookupError(t *testing.T) {
	errLookup := errors.New("trace store unavailable")
	events := &fakeEventStore{traceErr: errLookup}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{})

	event := &models.Event{
		ID:         "evt-1",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		TraceID:    "trace-1",
		Provenance: "jsonl",
	}

	if err := p.ProcessEvent(context.Background(), event); !errors.Is(err, errLookup) {
		t.Fatalf("expected trace lookup failure to be returned, got %v", err)
	}
}

func TestProcessEventReturnsIncidentLookupError(t *testing.T) {
	errLookup := errors.New("incident store unavailable")
	events := &fakeEventStore{incidentErr: errLookup}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{})

	event := &models.Event{
		ID:         "evt-1",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		IncidentID: "inc-1",
		Provenance: "jsonl",
	}

	if err := p.ProcessEvent(context.Background(), event); !errors.Is(err, errLookup) {
		t.Fatalf("expected incident lookup failure to be returned, got %v", err)
	}
}

func TestAuditProcessorReportsTopologyLookupOutage(t *testing.T) {
	lookupErr := errors.New("topology store unavailable")

	t.Run("single event", func(t *testing.T) {
		events := &fakeEventStore{}
		graphStore := &fakeGraphStoreForProcessor{}
		topology := &fakeTopologyStoreForProcessor{getAliasErr: lookupErr}
		p := NewEventProcessor(events, topology, graphStore)
		event := &models.Event{
			ID:         "evt-topology-outage",
			Timestamp:  time.Now(),
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			Provenance: "jsonl",
		}

		err := p.ProcessEvent(context.Background(), event)
		if !errors.Is(err, lookupErr) {
			t.Fatalf("expected topology lookup failure to be returned, got %v", err)
		}
		if len(events.saved) != 1 {
			t.Fatalf("expected event persistence before topology lookup, got %d saved events", len(events.saved))
		}
		if len(graphStore.nodes) != 0 {
			t.Fatalf("expected graph writes to stop after topology lookup failure, got %d nodes", len(graphStore.nodes))
		}
	})

	t.Run("batch", func(t *testing.T) {
		events := &fakeEventStore{}
		graphStore := &fakeGraphStoreForProcessor{}
		topology := &fakeTopologyStoreForProcessor{getAliasErr: lookupErr}
		p := NewEventProcessor(events, topology, graphStore)
		batch := []*models.Event{{
			ID:         "evt-batch-topology-outage",
			Timestamp:  time.Now(),
			Kind:       models.EventKindLog,
			Service:    "svc-a",
			Provenance: "jsonl",
		}}

		err := p.ProcessBatch(context.Background(), batch)
		if !errors.Is(err, lookupErr) {
			t.Fatalf("expected batch topology lookup failure to be returned, got %v", err)
		}
		if len(events.batchSaved) != 1 {
			t.Fatalf("expected batch persistence before topology lookup, got %d saved batches", len(events.batchSaved))
		}
		if len(graphStore.nodes) != 0 {
			t.Fatalf("expected graph writes to stop after topology lookup failure, got %d nodes", len(graphStore.nodes))
		}
	})
}

func TestProcessEventFallsBackForMissingTopologyAlias(t *testing.T) {
	graphStore := &fakeGraphStoreForProcessor{}
	p := NewEventProcessor(
		&fakeEventStore{},
		&fakeTopologyStoreForProcessor{getAliasErr: sql.ErrNoRows},
		graphStore,
	)
	event := &models.Event{
		ID:         "evt-missing-topology-alias",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		Provenance: "jsonl",
	}

	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("expected missing alias to fall back to the raw service name, got %v", err)
	}
	if len(graphStore.nodes) == 0 || graphStore.nodes[0].ID != "svc-a" {
		t.Fatalf("expected graph service node to use raw service name svc-a, got %+v", graphStore.nodes)
	}
}

func TestProcessBatchReturnsLinkEdgeSaveError(t *testing.T) {
	errLink := errors.New("batch link edge save failed")
	graphStore := &fakeGraphStoreForProcessor{
		saveEdgeFn: func(edge *models.Edge) error {
			if edge.Type == models.EdgeType(linkType) && edge.ToNodeID == "target-x" {
				return errLink
			}
			return nil
		},
	}
	p := NewEventProcessor(&fakeEventStore{}, &fakeTopologyStoreForProcessor{}, graphStore)

	batch := []*models.Event{{
		ID:         "evt-batch-link",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		Provenance: "jsonl",
		Links:      []*models.EventLink{{Type: linkType, Target: "target-x"}},
	}}

	if err := p.ProcessBatch(context.Background(), batch); !errors.Is(err, errLink) {
		t.Fatalf("expected batch link edge save failure to be returned, got %v", err)
	}
}

func TestProcessBatchReturnsIncidentLookupError(t *testing.T) {
	errLookup := errors.New("batch incident store unavailable")
	events := &fakeEventStore{incidentErr: errLookup}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{})

	batch := []*models.Event{{
		ID:         "evt-batch-incident",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		IncidentID: "inc-1",
		Provenance: "jsonl",
	}}

	if err := p.ProcessBatch(context.Background(), batch); !errors.Is(err, errLookup) {
		t.Fatalf("expected batch incident lookup failure to be returned, got %v", err)
	}
}

func TestProcessBatchReturnsTopologyLookupError(t *testing.T) {
	lookupErr := errors.New("batch topology store unavailable")
	events := &fakeEventStore{}
	p := NewEventProcessor(
		events,
		&fakeTopologyStoreForProcessor{getAliasErr: lookupErr},
		&fakeGraphStoreForProcessor{},
	)
	batch := []*models.Event{{
		ID:         "evt-batch-topology-error",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		Provenance: "jsonl",
	}}

	if err := p.ProcessBatch(context.Background(), batch); !errors.Is(err, lookupErr) {
		t.Fatalf("expected batch topology lookup failure to be returned, got %v", err)
	}
	if len(events.batchSaved) != 1 {
		t.Fatalf("expected batch persistence before topology lookup, got %d saved batches", len(events.batchSaved))
	}
}

const linkType = "co_occurred"

type batchCapableEventStore struct {
	fakeEventStore
	traceAnchors        map[string]string
	incidentAnchors     map[string]string
	traceAnchorCalls    int
	incidentAnchorCalls int
}

func (b *batchCapableEventStore) FindTraceAnchorIDs(_ context.Context, traceIDs []string) (map[string]string, error) {
	b.traceAnchorCalls++
	out := make(map[string]string, len(traceIDs))
	for _, id := range traceIDs {
		if anchor, ok := b.traceAnchors[id]; ok {
			out[id] = anchor
		}
	}
	return out, nil
}

func (b *batchCapableEventStore) FindIncidentAnchorIDs(_ context.Context, incidentIDs []string) (map[string]string, error) {
	b.incidentAnchorCalls++
	out := make(map[string]string, len(incidentIDs))
	for _, id := range incidentIDs {
		if anchor, ok := b.incidentAnchors[id]; ok {
			out[id] = anchor
		}
	}
	return out, nil
}

type batchCapableTopologyStore struct {
	fakeTopologyStoreForProcessor
	aliasesByService map[string][]*models.ServiceAlias
	batchCalls       int
	singleCalls      int
}

func (b *batchCapableTopologyStore) GetAlias(ctx context.Context, alias, timestamp string) (*models.ServiceAlias, error) {
	b.singleCalls++
	return b.fakeTopologyStoreForProcessor.GetAlias(ctx, alias, timestamp)
}

func (b *batchCapableTopologyStore) GetAliasesBatch(_ context.Context, aliases []string) (map[string][]*models.ServiceAlias, error) {
	b.batchCalls++
	out := make(map[string][]*models.ServiceAlias, len(aliases))
	for _, alias := range aliases {
		if records, ok := b.aliasesByService[alias]; ok {
			out[alias] = records
		}
	}
	return out, nil
}

type batchCapableGraphStore struct {
	fakeGraphStoreForProcessor
	saveBatchCalls int
	saveNodeCalls  int
	saveEdgeCalls  int
}

func (b *batchCapableGraphStore) SaveNode(ctx context.Context, node *models.Node) error {
	b.saveNodeCalls++
	return b.fakeGraphStoreForProcessor.SaveNode(ctx, node)
}

func (b *batchCapableGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	b.saveEdgeCalls++
	return b.fakeGraphStoreForProcessor.SaveEdge(ctx, edge)
}

func (b *batchCapableGraphStore) SaveBatch(_ context.Context, nodes []*models.Node, edges []*models.Edge) error {
	b.saveBatchCalls++
	b.nodes = append(b.nodes, nodes...)
	b.edges = append(b.edges, edges...)
	return nil
}

func outgoingReachableWithinHops(edges []*models.Edge, start string, maxHops int, edgeType models.EdgeType) map[string]int {
	adj := make(map[string][]string)
	for _, e := range edges {
		if e.Type == edgeType {
			adj[e.FromNodeID] = append(adj[e.FromNodeID], e.ToNodeID)
		}
	}
	dist := map[string]int{start: 0}
	queue := []string{start}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if dist[cur] >= maxHops {
			continue
		}
		for _, next := range adj[cur] {
			if _, seen := dist[next]; !seen {
				dist[next] = dist[cur] + 1
				queue = append(queue, next)
			}
		}
	}
	return dist
}

func TestProcessBatchAnchorStarLinkingLinearEdgesAndTwoHopReachability(t *testing.T) {
	const groupSize = 50
	events := &batchCapableEventStore{}
	topology := &batchCapableTopologyStore{}
	graphStore := &batchCapableGraphStore{}
	p := NewEventProcessor(events, topology, graphStore)

	baseTime := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	batch := make([]*models.Event, groupSize)
	for i := range groupSize {
		batch[i] = &models.Event{
			ID:         fmt.Sprintf("evt-%03d", i),
			Timestamp:  baseTime.Add(time.Duration(i) * time.Second),
			Kind:       models.EventKindLog,
			Service:    "checkout",
			TraceID:    "trace-star",
			IncidentID: "inc-star",
			Provenance: "jsonl",
		}
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("ProcessBatch failed: %v", err)
	}

	traceEdges := 0
	incidentEdges := 0
	for _, edge := range graphStore.edges {
		switch edge.Type {
		case models.EdgeTypeSameTrace:
			traceEdges++
		case models.EdgeTypeSameIncident:
			incidentEdges++
		}
	}

	wantEdges := 2 * (groupSize - 1)
	if traceEdges != wantEdges {
		t.Fatalf("same_trace edge count = %d, want %d (2*(G-1))", traceEdges, wantEdges)
	}
	if incidentEdges != wantEdges {
		t.Fatalf("same_incident edge count = %d, want %d (2*(G-1))", incidentEdges, wantEdges)
	}

	// Any non-anchor event must reach every other event in at most 2 outgoing hops.
	reached := outgoingReachableWithinHops(graphStore.edges, "evt-049", 2, models.EdgeTypeSameIncident)
	if len(reached) != groupSize {
		t.Fatalf("expected all %d events reachable within 2 outgoing hops from evt-049, got %d", groupSize, len(reached))
	}

	// Second batch arrives with a pre-existing persisted anchor evt-000.
	events.traceAnchors = map[string]string{"trace-star": "evt-000"}
	events.incidentAnchors = map[string]string{"inc-star": "evt-000"}
	batch2 := []*models.Event{
		{
			ID:         "evt-100",
			Timestamp:  baseTime.Add(100 * time.Second),
			Kind:       models.EventKindLog,
			Service:    "checkout",
			TraceID:    "trace-star",
			IncidentID: "inc-star",
			Provenance: "jsonl",
		},
		{
			ID:         "evt-101",
			Timestamp:  baseTime.Add(101 * time.Second),
			Kind:       models.EventKindLog,
			Service:    "checkout",
			TraceID:    "trace-star",
			IncidentID: "inc-star",
			Provenance: "jsonl",
		},
	}
	if err := p.ProcessBatch(context.Background(), batch2); err != nil {
		t.Fatalf("second ProcessBatch failed: %v", err)
	}

	// evt-101 should reach both evt-000 (1 hop) and evt-049 / evt-100 (2 hops).
	reachedAfter := outgoingReachableWithinHops(graphStore.edges, "evt-101", 2, models.EdgeTypeSameIncident)
	for _, id := range []string{"evt-000", "evt-049", "evt-100", "evt-101"} {
		if _, ok := reachedAfter[id]; !ok {
			t.Fatalf("expected %s reachable within 2 hops from evt-101", id)
		}
	}
}

func TestProcessBatchBatchedAliasesDeduplicatedServicesAndSingleGraphSaveBatch(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t0.Add(2 * time.Hour)

	events := &batchCapableEventStore{}
	topology := &batchCapableTopologyStore{
		aliasesByService: map[string][]*models.ServiceAlias{
			"legacy-api": {
				// Overlapping windows: later valid_from must win for timestamps >= t1.
				{ID: "a2", Alias: "legacy-api", Canonical: "api-v2", ValidFrom: t1, ValidTo: nil},
				{ID: "a1", Alias: "legacy-api", Canonical: "api-v1", ValidFrom: t0, ValidTo: &t2},
			},
		},
	}
	graphStore := &batchCapableGraphStore{}
	p := NewEventProcessor(events, topology, graphStore)

	batch := []*models.Event{
		{ID: "e1", Timestamp: t0.Add(10 * time.Minute), Kind: models.EventKindLog, Service: "legacy-api", IncidentID: "inc-1", Provenance: "jsonl"},
		{ID: "e2", Timestamp: t0.Add(20 * time.Minute), Kind: models.EventKindLog, Service: "legacy-api", IncidentID: "inc-1", Provenance: "jsonl"},
		{ID: "e3", Timestamp: t1.Add(10 * time.Minute), Kind: models.EventKindLog, Service: "legacy-api", IncidentID: "inc-1", Provenance: "jsonl"},
		{ID: "e4", Timestamp: t1.Add(20 * time.Minute), Kind: models.EventKindLog, Service: "legacy-api", IncidentID: "inc-1", Provenance: "jsonl"},
	}

	if err := p.ProcessBatch(context.Background(), batch); err != nil {
		t.Fatalf("ProcessBatch failed: %v", err)
	}

	if topology.batchCalls != 1 {
		t.Fatalf("expected 1 GetAliasesBatch call, got %d", topology.batchCalls)
	}
	if topology.singleCalls != 0 {
		t.Fatalf("expected 0 single GetAlias calls when BatchTopologyStore is available, got %d", topology.singleCalls)
	}
	if events.incidentAnchorCalls != 1 || events.incidentCalls != 0 {
		t.Fatalf("expected 1 FindIncidentAnchorIDs call and 0 FindByIncidentID calls, got anchor=%d full=%d", events.incidentAnchorCalls, events.incidentCalls)
	}
	if graphStore.saveBatchCalls != 1 {
		t.Fatalf("expected 1 graph SaveBatch call, got %d", graphStore.saveBatchCalls)
	}
	if graphStore.saveNodeCalls != 0 || graphStore.saveEdgeCalls != 0 {
		t.Fatalf("expected 0 single-row SaveNode/SaveEdge calls, got nodes=%d edges=%d", graphStore.saveNodeCalls, graphStore.saveEdgeCalls)
	}

	// Service nodes should be deduplicated: 1 for api-v1 and 1 for api-v2 (not 4).
	serviceNodes := map[string]int{}
	for _, n := range graphStore.nodes {
		if n.Type == models.NodeTypeService {
			serviceNodes[n.ID]++
		}
	}
	if serviceNodes["api-v1"] != 1 || serviceNodes["api-v2"] != 1 || len(serviceNodes) != 2 {
		t.Fatalf("expected deduplicated service nodes {api-v1:1, api-v2:1}, got %+v", serviceNodes)
	}
}

func TestProcessEventUsesAnchorLookupAndBidirectionalEdges(t *testing.T) {
	events := &batchCapableEventStore{
		traceAnchors:    map[string]string{"trace-1": "anchor-trace"},
		incidentAnchors: map[string]string{"inc-1": "anchor-inc"},
	}
	graphStore := &batchCapableGraphStore{}
	p := NewEventProcessor(events, &fakeTopologyStoreForProcessor{}, graphStore)

	evt := &models.Event{
		ID:         "evt-single",
		Timestamp:  time.Now().UTC(),
		Kind:       models.EventKindLog,
		Service:    "svc-a",
		TraceID:    "trace-1",
		IncidentID: "inc-1",
		Provenance: "jsonl",
	}
	if err := p.ProcessEvent(context.Background(), evt); err != nil {
		t.Fatalf("ProcessEvent failed: %v", err)
	}

	if events.traceAnchorCalls != 1 || events.traceCalls != 0 {
		t.Fatalf("expected 1 FindTraceAnchorIDs call and 0 FindByTraceID calls, got anchor=%d full=%d", events.traceAnchorCalls, events.traceCalls)
	}
	if events.incidentAnchorCalls != 1 || events.incidentCalls != 0 {
		t.Fatalf("expected 1 FindIncidentAnchorIDs call and 0 FindByIncidentID calls, got anchor=%d full=%d", events.incidentAnchorCalls, events.incidentCalls)
	}
	if graphStore.saveBatchCalls != 1 {
		t.Fatalf("expected 1 graph SaveBatch call for single event, got %d", graphStore.saveBatchCalls)
	}

	edgeIDs := map[string]bool{}
	for _, e := range graphStore.edges {
		edgeIDs[e.ID] = true
	}
	for _, want := range []string{
		"anchor-trace->evt-single:same_trace",
		"evt-single->anchor-trace:same_trace",
		"anchor-inc->evt-single:same_incident",
		"evt-single->anchor-inc:same_incident",
	} {
		if !edgeIDs[want] {
			t.Fatalf("missing expected edge %q in %+v", want, edgeIDs)
		}
	}
}

func TestProcessBatch500EventsDuckDBRegression(t *testing.T) {
	ctx := context.Background()
	stor, err := storage.NewDuckDBStorage(filepath.Join(t.TempDir(), "batch500.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	versionedGraph := graph.NewVersionedGraphStore(stor.Graph())
	builder := graph.NewBuilder(versionedGraph)
	proc := NewEventProcessor(stor.Events(), stor.Topology(), versionedGraph)

	const batchSize = 500
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	batch := make([]*models.Event, batchSize)
	for i := range batchSize {
		batch[i] = &models.Event{
			ID:         fmt.Sprintf("inc500-evt-%04d", i),
			Timestamp:  baseTime.Add(time.Duration(i) * time.Millisecond),
			Kind:       models.EventKindLog,
			Service:    "payments",
			IncidentID: "inc-burst-500",
			Provenance: "jsonl",
		}
	}

	start := time.Now()
	if err := proc.ProcessBatch(ctx, batch); err != nil {
		t.Fatalf("ProcessBatch(500) failed: %v", err)
	}
	elapsed := time.Since(start)
	t.Logf("ProcessBatch(500 events in 1 incident) on DuckDB took %s", elapsed)

	if got := versionedGraph.Version(); got != 1 {
		t.Fatalf("VersionedGraphStore.Version() = %d, want 1 (single batch lock/revision increment)", got)
	}

	// Verify linear edge count: anchor has 499 outgoing + 499 incoming = 998 same_incident edges.
	anchorEdges, err := stor.Graph().GetEdges(ctx, "inc500-evt-0000", string(models.EdgeTypeSameIncident))
	if err != nil {
		t.Fatalf("GetEdges on anchor: %v", err)
	}
	wantSameIncident := 2 * (batchSize - 1)
	if len(anchorEdges) != wantSameIncident {
		t.Fatalf("same_incident edges touching anchor = %d, want %d", len(anchorEdges), wantSameIncident)
	}

	// Non-anchor event has only 2 same_incident edges (to/from anchor), not 499+.
	leafEdges, err := stor.Graph().GetEdges(ctx, "inc500-evt-0499", string(models.EdgeTypeSameIncident))
	if err != nil {
		t.Fatalf("GetEdges on leaf: %v", err)
	}
	if len(leafEdges) != 2 {
		t.Fatalf("same_incident edges touching non-anchor leaf = %d, want 2 (quadratic regression?)", len(leafEdges))
	}

	// Verify fastDepth = 3 traversal from a non-anchor leaf reaches all 500 events.
	view, err := builder.TraverseGraph(ctx, "inc500-evt-0499", models.TraversalOptions{
		MaxDepth:  3,
		EdgeTypes: []models.EdgeType{models.EdgeTypeSameIncident},
	})
	if err != nil {
		t.Fatalf("TraverseGraph: %v", err)
	}
	if len(view.Nodes) != batchSize {
		t.Fatalf("TraverseGraph(MaxDepth=3) reached %d nodes, want all %d incident events", len(view.Nodes), batchSize)
	}
}

func BenchmarkProcessBatch500EventsDuckDB(b *testing.B) {
	ctx := context.Background()
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	for iter := range b.N {
		b.StopTimer()
		stor, err := storage.NewDuckDBStorage(filepath.Join(b.TempDir(), fmt.Sprintf("bench-%d.duckdb", iter)))
		if err != nil {
			b.Fatalf("open duckdb: %v", err)
		}
		if err := stor.Init(ctx); err != nil {
			_ = stor.Close()
			b.Fatalf("init duckdb: %v", err)
		}
		versionedGraph := graph.NewVersionedGraphStore(stor.Graph())
		proc := NewEventProcessor(stor.Events(), stor.Topology(), versionedGraph)

		batch := make([]*models.Event, 500)
		for i := range batch {
			batch[i] = &models.Event{
				ID:         fmt.Sprintf("bench-evt-%04d", i),
				Timestamp:  baseTime.Add(time.Duration(i) * time.Millisecond),
				Kind:       models.EventKindLog,
				Service:    "payments",
				IncidentID: "inc-bench-500",
				Provenance: "jsonl",
			}
		}

		b.StartTimer()
		if err := proc.ProcessBatch(ctx, batch); err != nil {
			b.StopTimer()
			_ = stor.Close()
			b.Fatalf("ProcessBatch failed: %v", err)
		}
		b.StopTimer()
		_ = stor.Close()
	}
}
