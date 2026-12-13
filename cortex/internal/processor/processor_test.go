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

func (f *fakeGraphStoreForProcessor) EnsureNode(_ context.Context, node *models.Node) error {
	for _, existing := range f.nodes {
		if existing.ID == node.ID {
			return nil
		}
	}
	f.nodes = append(f.nodes, node)
	return nil
}

func (f *fakeGraphStoreForProcessor) GetNode(context.Context, string) (*models.Node, error) {
	return nil, errors.New("not found")
}

func (f *fakeGraphStoreForProcessor) ListNodes(context.Context, string, int) ([]*models.Node, error) {
	return nil, nil
}

func (f *fakeGraphStoreForProcessor) NodesExist(_ context.Context, ids []string) (map[string]bool, error) {
	res := make(map[string]bool, len(ids))
	for _, id := range ids {
		res[id] = true
	}
	return res, nil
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

func TestNewConfiguredEventProcessorDisabledPassesThrough(t *testing.T) {
	events := &fakeEventStore{}
	p := NewConfiguredEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{}, config.PIIRedactionConfig{Enabled: false})

	event := &models.Event{
		ID: "evt-plain", Timestamp: time.Now(), Kind: models.EventKindLog,
		Service: "api", Provenance: "loza",
		User:  map[string]any{"email": "alice@example.com"},
		HTTP:  &models.HttpContext{ClientIP: "10.0.0.1", URL: "https://example.com?email=alice@example.com"},
		Error: &models.EventError{Message: "failed for alice@example.com from 10.0.0.1"},
		Raw:   map[string]any{"email": "alice@example.com"},
	}
	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}
	saved := events.saved[0]
	if got := saved.Raw["email"]; got != "alice@example.com" {
		t.Fatalf("disabled redaction should preserve raw email, got: %v", got)
	}
	if got := saved.User["email"]; got != "alice@example.com" {
		t.Fatalf("disabled redaction should preserve user email, got: %v", got)
	}
	if got := saved.HTTP.ClientIP; got != "10.0.0.1" {
		t.Fatalf("disabled redaction should preserve HTTP client_ip, got: %v", got)
	}
	if got := saved.Error.Message; got != "failed for alice@example.com from 10.0.0.1" {
		t.Fatalf("disabled redaction should preserve error message, got: %v", got)
	}
}

func TestNewConfiguredEventProcessorRedactsStructuredFieldsAndPreservesCaller(t *testing.T) {
	events := &fakeEventStore{}
	p := NewConfiguredEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{}, config.PIIRedactionConfig{
		Enabled: true,
		Mode:    "enforce",
	})

	origHTTP := &models.HttpContext{
		Method:    "POST",
		Path:      "/users/alice@example.com",
		Route:     "/users/:email",
		ClientIP:  "192.168.1.42",
		UserAgent: "client/1.0 (bob@example.com 10.0.0.5)",
		URL:       "https://api.example.com/users/alice@example.com?ip=10.0.0.5",
		Host:      "10.0.0.9",
	}
	origErr := &models.EventError{
		Type:    "AuthError",
		Message: "login failed for alice@example.com from 10.0.0.1",
		Code:    "123-45-6789",
		Cause:   "card 4111-2222-3333-4444 declined",
		Stack:   "panic at phone 555-123-4567",
	}
	origProcErr := &models.EventError{Message: "step failed for bob@example.com from 10.1.2.3"}
	origGroupErr := &models.EventError{Message: "group failed for ssn 123-45-6789"}

	event := &models.Event{
		ID:         "evt-structured",
		Timestamp:  time.Now(),
		Kind:       models.EventKindHTTP,
		Service:    "api",
		Provenance: "loza",
		User:       map[string]any{"email": "alice@example.com", "note": "ip 10.0.0.1 and bob@example.com"},
		Tenant:     map[string]any{"api_key": "tenant-secret", "contact": "admin@example.com"},
		Attrs:      map[string]any{"password": "hunter2", "detail": "alice@example.com 192.168.0.1"},
		HTTP:       origHTTP,
		Error:      origErr,
		Checkpoints: []*models.EventCheckpoint{
			{Name: "lookup alice@example.com", AtMs: 10, Attrs: map[string]any{"ssn": "123-45-6789"}},
		},
		Processes: []*models.EventProcess{
			{Step: 1, Name: "charge 4111-2222-3333-4444", Outcome: "failed for alice@example.com", Attrs: map[string]any{"token": "tok-123"}, Error: origProcErr},
		},
		Groups: []*models.EventGroup{
			{Name: "notify 555-123-4567", Outcome: "err from 10.0.0.2", Attrs: map[string]any{"secret": "grp-sec"}, Error: origGroupErr},
		},
		Timers: []*models.EventTimer{
			{Name: "db-query 10.0.0.3", DurationMs: 42, Attrs: map[string]any{"email": "db@example.com"}},
		},
		Links: []*models.EventLink{
			{Type: "caused_by", Target: "evt-target-10.0.0.4", Attrs: map[string]any{"authorization": "Bearer abc"}},
		},
		Raw: map[string]any{"message": "alice@example.com from 10.0.0.1"},
	}

	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}

	saved := events.saved[0]

	// Verify Raw multi-pattern redaction
	if got := saved.Raw["message"]; got != "[REDACTED] from [REDACTED]" {
		t.Errorf("Raw message = %q, want redacted multi-pattern", got)
	}

	// Verify User, Tenant, Attrs
	if saved.User["email"] != "[REDACTED]" || saved.User["note"] != "ip [REDACTED] and [REDACTED]" {
		t.Errorf("User not properly redacted: %#v", saved.User)
	}
	if saved.Tenant["api_key"] != "[REDACTED]" || saved.Tenant["contact"] != "[REDACTED]" {
		t.Errorf("Tenant not properly redacted: %#v", saved.Tenant)
	}
	if saved.Attrs["password"] != "[REDACTED]" || saved.Attrs["detail"] != "[REDACTED] [REDACTED]" {
		t.Errorf("Attrs not properly redacted: %#v", saved.Attrs)
	}

	// Verify HTTP
	if saved.HTTP.ClientIP != "[REDACTED]" || saved.HTTP.Host != "[REDACTED]" ||
		strings.Contains(saved.HTTP.Path, "alice@example.com") ||
		strings.Contains(saved.HTTP.UserAgent, "bob@example.com") ||
		strings.Contains(saved.HTTP.UserAgent, "10.0.0.5") ||
		strings.Contains(saved.HTTP.URL, "alice@example.com") ||
		strings.Contains(saved.HTTP.URL, "10.0.0.5") {
		t.Errorf("HTTP not properly redacted: %+v", saved.HTTP)
	}

	// Verify Error
	if strings.Contains(saved.Error.Message, "alice@example.com") ||
		strings.Contains(saved.Error.Message, "10.0.0.1") ||
		saved.Error.Code != "[REDACTED]" ||
		strings.Contains(saved.Error.Cause, "4111-2222-3333-4444") ||
		strings.Contains(saved.Error.Stack, "555-123-4567") {
		t.Errorf("Error not properly redacted: %+v", saved.Error)
	}

	// Verify lifecycle primitives
	if strings.Contains(saved.Checkpoints[0].Name, "alice@example.com") || saved.Checkpoints[0].Attrs["ssn"] != "[REDACTED]" {
		t.Errorf("Checkpoint not properly redacted: %+v", saved.Checkpoints[0])
	}
	if strings.Contains(saved.Processes[0].Name, "4111-2222-3333-4444") ||
		strings.Contains(saved.Processes[0].Outcome, "alice@example.com") ||
		saved.Processes[0].Attrs["token"] != "[REDACTED]" ||
		strings.Contains(saved.Processes[0].Error.Message, "bob@example.com") ||
		strings.Contains(saved.Processes[0].Error.Message, "10.1.2.3") {
		t.Errorf("Process not properly redacted: %+v, err=%+v", saved.Processes[0], saved.Processes[0].Error)
	}
	if strings.Contains(saved.Groups[0].Name, "555-123-4567") ||
		strings.Contains(saved.Groups[0].Outcome, "10.0.0.2") ||
		saved.Groups[0].Attrs["secret"] != "[REDACTED]" ||
		strings.Contains(saved.Groups[0].Error.Message, "123-45-6789") {
		t.Errorf("Group not properly redacted: %+v, err=%+v", saved.Groups[0], saved.Groups[0].Error)
	}
	if strings.Contains(saved.Timers[0].Name, "10.0.0.3") || saved.Timers[0].Attrs["email"] != "[REDACTED]" {
		t.Errorf("Timer not properly redacted: %+v", saved.Timers[0])
	}
	if strings.Contains(saved.Links[0].Target, "10.0.0.4") || saved.Links[0].Attrs["authorization"] != "[REDACTED]" {
		t.Errorf("Link not properly redacted: %+v", saved.Links[0])
	}

	// Verify caller-owned structs and maps were NOT mutated
	if origHTTP.ClientIP != "192.168.1.42" || origHTTP.Path != "/users/alice@example.com" {
		t.Errorf("caller HTTP struct was mutated: %+v", origHTTP)
	}
	if origErr.Message != "login failed for alice@example.com from 10.0.0.1" {
		t.Errorf("caller Error struct was mutated: %+v", origErr)
	}
	if origProcErr.Message != "step failed for bob@example.com from 10.1.2.3" {
		t.Errorf("caller Process.Error was mutated: %+v", origProcErr)
	}
	if origGroupErr.Message != "group failed for ssn 123-45-6789" {
		t.Errorf("caller Group.Error was mutated: %+v", origGroupErr)
	}
	if event.User["email"] != "alice@example.com" {
		t.Errorf("caller User map was mutated: %#v", event.User)
	}
	if event.Checkpoints[0].Name != "lookup alice@example.com" {
		t.Errorf("caller Checkpoint was mutated: %+v", event.Checkpoints[0])
	}
}

func TestNormalizeEventPreservesNilStructuredFields(t *testing.T) {
	events := &fakeEventStore{}
	p := NewConfiguredEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{}, config.PIIRedactionConfig{
		Enabled: true,
		Mode:    "enforce",
	})

	event := &models.Event{
		ID:         "evt-nils",
		Timestamp:  time.Now(),
		Kind:       models.EventKindLog,
		Service:    "api",
		Provenance: "loza",
	}

	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}

	saved := events.saved[0]
	if saved.HTTP != nil || saved.Error != nil || saved.User != nil || saved.Tenant != nil || saved.Attrs != nil {
		t.Fatalf("expected nil rich/structured fields to stay nil, got HTTP=%v Error=%v User=%v Tenant=%v Attrs=%v",
			saved.HTTP, saved.Error, saved.User, saved.Tenant, saved.Attrs)
	}
	if saved.Checkpoints != nil || saved.Processes != nil || saved.Groups != nil || saved.Timers != nil || saved.Links != nil {
		t.Fatalf("expected nil lifecycle slices to stay nil")
	}
}

func TestNewConfiguredEventProcessorLogModeObserveOnly(t *testing.T) {
	events := &fakeEventStore{}
	p := NewConfiguredEventProcessor(events, &fakeTopologyStoreForProcessor{}, &fakeGraphStoreForProcessor{}, config.PIIRedactionConfig{
		Enabled: true,
		Mode:    "log",
	})

	event := &models.Event{
		ID:         "evt-log-mode",
		Timestamp:  time.Now(),
		Kind:       models.EventKindHTTP,
		Service:    "api",
		Provenance: "loza",
		User:       map[string]any{"email": "alice@example.com"},
		HTTP:       &models.HttpContext{ClientIP: "10.0.0.1", Path: "/users/alice@example.com"},
		Error:      &models.EventError{Message: "failed for alice@example.com"},
		Raw:        map[string]any{"email": "alice@example.com", "note": "contact bob@example.com"},
	}

	if err := p.ProcessEvent(context.Background(), event); err != nil {
		t.Fatalf("process event: %v", err)
	}

	saved := events.saved[0]
	if saved.Raw["email"] != "alice@example.com" || saved.Raw["note"] != "contact bob@example.com" {
		t.Errorf("log mode mutated Raw: %#v", saved.Raw)
	}
	if saved.User["email"] != "alice@example.com" {
		t.Errorf("log mode mutated User: %#v", saved.User)
	}
	if saved.HTTP.ClientIP != "10.0.0.1" || saved.HTTP.Path != "/users/alice@example.com" {
		t.Errorf("log mode mutated HTTP: %+v", saved.HTTP)
	}
	if saved.Error.Message != "failed for alice@example.com" {
		t.Errorf("log mode mutated Error: %+v", saved.Error)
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

	traceEdges := 0
	for _, edge := range graphStore.edges {
		if edge.Type == models.EdgeTypeSameTrace {
			traceEdges++
		}
	}
	if traceEdges != 1 {
		t.Fatalf("expected exactly one deduplicated same-trace edge, got %d in %+v", traceEdges, graphStore.edges)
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
	if canonicalNodes != len(batch) {
		t.Fatalf("expected %d canonical service nodes, got %d (nodes: %+v)", len(batch), canonicalNodes, graphStore.nodes)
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

type transientFailGraphStore struct {
	storage.GraphStore
	failNextEdge bool
	edgeErr      error
}

func (s *transientFailGraphStore) SaveEdge(ctx context.Context, edge *models.Edge) error {
	if s.failNextEdge {
		s.failNextEdge = false
		return s.edgeErr
	}
	return s.GraphStore.SaveEdge(ctx, edge)
}

func TestProcessorDuckDBExternalLinksCreateAndUpgradeStubNodes(t *testing.T) {
	ctx := context.Background()
	stor, err := storage.NewDuckDBStorage(filepath.Join(t.TempDir(), "processor-links.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	p := NewEventProcessor(stor.Events(), stor.Topology(), stor.Graph())
	now := time.Now().UTC().Truncate(time.Microsecond)

	// 1. Direct ProcessEvent with an unmaterialized link target succeeds against real DuckDB FKs.
	evt1 := &models.Event{
		ID:         "evt-link-1",
		Timestamp:  now,
		Kind:       models.EventKindLog,
		Service:    "checkout",
		Provenance: "loza",
		Links: []*models.EventLink{
			{Type: string(models.EdgeTypeDependsOn), Target: "evt-future-target"},
		},
	}
	if err := p.ProcessEvent(ctx, evt1); err != nil {
		t.Fatalf("ProcessEvent with external link: %v", err)
	}

	stub, err := stor.Graph().GetNode(ctx, "evt-future-target")
	if err != nil {
		t.Fatalf("GetNode(stub): %v", err)
	}
	if err := stub.Validate(); err != nil {
		t.Fatalf("stub node Validate(): %v", err)
	}
	if placeholder, _ := stub.Attributes["placeholder"].(bool); !placeholder {
		t.Fatalf("stub node attributes = %v, want placeholder=true", stub.Attributes)
	}

	// 2. ProcessBatch with an unmaterialized link target succeeds.
	evt2 := &models.Event{
		ID:         "evt-link-2",
		Timestamp:  now.Add(time.Second),
		Kind:       models.EventKindLog,
		Service:    "checkout",
		Provenance: "loza",
		Links: []*models.EventLink{
			{Type: string(models.EdgeTypeDependsOn), Target: "evt-batch-target"},
		},
	}
	if err := p.ProcessBatch(ctx, []*models.Event{evt2}); err != nil {
		t.Fatalf("ProcessBatch with external link: %v", err)
	}

	// 3. ProcessJSONL with an unmaterialized link target succeeds.
	jsonl := `{"id":"evt-link-3","timestamp":"2026-01-01T00:00:02Z","kind":"log","service":"checkout","provenance":"jsonl","links":[{"type":"depends_on","target":"evt-jsonl-target"}]}` + "\n"
	if err := p.ProcessJSONL(ctx, strings.NewReader(jsonl)); err != nil {
		t.Fatalf("ProcessJSONL with external link: %v", err)
	}

	// 4. When the real metric event for evt-future-target arrives later, SaveNode upgrades
	// type, label, and attributes without breaking existing edges.
	realTarget := &models.Event{
		ID:         "evt-future-target",
		Timestamp:  now.Add(2 * time.Second),
		Kind:       models.EventKindMetric,
		Service:    "payments",
		Provenance: "loza",
		Raw:        map[string]any{"metric_name": "charge_latency_ms"},
	}
	if err := p.ProcessEvent(ctx, realTarget); err != nil {
		t.Fatalf("ProcessEvent(real target): %v", err)
	}

	upgraded, err := stor.Graph().GetNode(ctx, "evt-future-target")
	if err != nil {
		t.Fatalf("GetNode(upgraded): %v", err)
	}
	if upgraded.Type != models.NodeTypeMetric {
		t.Errorf("upgraded node type = %q, want %q", upgraded.Type, models.NodeTypeMetric)
	}
	if upgraded.Label != string(models.EventKindMetric) {
		t.Errorf("upgraded node label = %q, want %q", upgraded.Label, models.EventKindMetric)
	}
	if upgraded.Attributes["service"] != "payments" {
		t.Errorf("upgraded node attributes = %v, want service=payments", upgraded.Attributes)
	}
	if _, hasPlaceholder := upgraded.Attributes["placeholder"]; hasPlaceholder {
		t.Errorf("upgraded node should not retain placeholder attribute: %v", upgraded.Attributes)
	}

	edges, err := stor.Graph().GetEdges(ctx, "evt-future-target", "")
	if err != nil {
		t.Fatalf("GetEdges(evt-future-target): %v", err)
	}
	var foundLinkEdge bool
	for _, e := range edges {
		if e.FromNodeID == "evt-link-1" && e.ToNodeID == "evt-future-target" {
			foundLinkEdge = true
		}
	}
	if !foundLinkEdge {
		t.Fatalf("expected original link edge evt-link-1 -> evt-future-target to survive upgrade, got %+v", edges)
	}
}

func TestProcessorDuckDBRetriesAfterInjectedGraphFailure(t *testing.T) {
	ctx := context.Background()
	stor, err := storage.NewDuckDBStorage(filepath.Join(t.TempDir(), "processor-retry.duckdb"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("init duckdb: %v", err)
	}

	injectedErr := errors.New("transient graph write failure")
	flakyGraph := &transientFailGraphStore{
		GraphStore:   stor.Graph(),
		failNextEdge: true,
		edgeErr:      injectedErr,
	}
	p := NewEventProcessor(stor.Events(), stor.Topology(), flakyGraph)
	now := time.Now().UTC().Truncate(time.Microsecond)

	// ProcessEvent fails on graph write after committing event; retry must succeed.
	evt := &models.Event{
		ID:         "evt-retry-1",
		Timestamp:  now,
		Kind:       models.EventKindLog,
		Service:    "api",
		Provenance: "loza",
	}
	if err := p.ProcessEvent(ctx, evt); !errors.Is(err, injectedErr) {
		t.Fatalf("first ProcessEvent error = %v, want %v", err, injectedErr)
	}
	if err := p.ProcessEvent(ctx, evt); err != nil {
		t.Fatalf("retry ProcessEvent should succeed without events PK collision, got: %v", err)
	}

	// ProcessBatch fails on graph write after committing batch; retry must succeed.
	flakyGraph.failNextEdge = true
	batch := []*models.Event{
		{
			ID:         "evt-retry-batch-1",
			Timestamp:  now.Add(time.Second),
			Kind:       models.EventKindLog,
			Service:    "api",
			TraceID:    "trace-retry",
			Provenance: "loza",
		},
		{
			ID:         "evt-retry-batch-2",
			Timestamp:  now.Add(2 * time.Second),
			Kind:       models.EventKindLog,
			Service:    "db",
			TraceID:    "trace-retry",
			Provenance: "loza",
		},
	}
	if err := p.ProcessBatch(ctx, batch); !errors.Is(err, injectedErr) {
		t.Fatalf("first ProcessBatch error = %v, want %v", err, injectedErr)
	}
	if err := p.ProcessBatch(ctx, batch); err != nil {
		t.Fatalf("retry ProcessBatch should succeed without events PK collision, got: %v", err)
	}
}
