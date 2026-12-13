package processor

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/eventconv"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/redaction"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/rs/zerolog/log"
)

// ErrInvalidEvent classifies malformed event input independently from storage
// and processing failures.
var ErrInvalidEvent = errors.New("invalid event")

type EventProcessor struct {
	eventStore storage.EventStore
	topology   storage.TopologyStore
	graph      storage.GraphStore
	redactor   *redaction.Redactor
}

// defaultPIIAllowlist holds the non-sensitive event fields kept readable when
// PII redaction is enforced. Keeping it in one place makes every ingestion
// path apply identical redaction semantics.
var defaultPIIAllowlist = []string{
	"service", "level", "timestamp", "id", "event_id", "trace_id", "span_id",
	"incident_id", "environment", "release", "version", "schema_version", "event_version",
}

func NewEventProcessor(eventStore storage.EventStore, topology storage.TopologyStore, graph storage.GraphStore) *EventProcessor {
	return &EventProcessor{
		eventStore: eventStore,
		topology:   topology,
		graph:      graph,
		// A no-op redactor is the safe default: redactor is never nil, and the
		// configured redactor is always attached through NewConfiguredEventProcessor.
		redactor: redaction.NewWithConfig(redaction.Config{Mode: redaction.ModeDisabled}),
	}
}

// NewConfiguredEventProcessor is the single constructor for production event
// ingestion. It always attaches a redactor derived from cfg: when redaction is
// enabled the configured redactor is applied, and when it is disabled an
// explicit disabled (no-op) redactor is attached.
func NewConfiguredEventProcessor(eventStore storage.EventStore, topology storage.TopologyStore, graph storage.GraphStore, piiCfg config.PIIRedactionConfig) *EventProcessor {
	redactCfg := redaction.Config{Mode: redaction.ModeDisabled}
	if piiCfg.Enabled {
		redactCfg = redaction.Config{
			Mode:      redaction.Mode(piiCfg.Mode),
			Blocklist: piiCfg.Blocklist,
			Allowlist: piiCfg.Allowlist,
		}
		if redactCfg.Mode == "" && len(redactCfg.Blocklist) == 0 {
			redactCfg.Mode = redaction.ModeEnforce
		}
		if len(redactCfg.Allowlist) == 0 {
			redactCfg.Allowlist = defaultPIIAllowlist
		}
	}
	return NewEventProcessor(eventStore, topology, graph).WithConfigurableRedaction(redactCfg)
}

// WithRedactor adds PII redaction to the processor.
func (p *EventProcessor) WithRedactor(r *redaction.Redactor) *EventProcessor {
	p.redactor = r
	return p
}

// WithConfigurableRedaction creates a Redactor from config and attaches it.
func (p *EventProcessor) WithConfigurableRedaction(cfg redaction.Config) *EventProcessor {
	p.redactor = redaction.NewWithConfig(cfg)
	return p
}

func (p *EventProcessor) ProcessEvent(ctx context.Context, event *models.Event) error {
	if err := event.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidEvent, err)
	}

	normalized := p.normalizeEvent(event)

	// Extract lifecycle primitives before saving
	lifecycle := p.extractLifecycle(normalized)

	// Save event with lifecycle data
	if err := p.eventStore.Save(ctx, normalized, lifecycle); err != nil {
		return fmt.Errorf("failed to save event: %w", err)
	}

	if err := p.createGraphNodes(ctx, normalized); err != nil {
		return fmt.Errorf("failed to create graph nodes: %w", err)
	}

	return nil
}

func (p *EventProcessor) ProcessBatch(ctx context.Context, events []*models.Event) error {
	return p.processBatch(ctx, events, true)
}

// ProcessFetchedBatch processes events already fetched from the collector. The
// collector remains the event-store source of truth, so this path builds graph
// artifacts without attempting to write events back through EventStore.
func (p *EventProcessor) ProcessFetchedBatch(ctx context.Context, events []*models.Event) error {
	return p.processBatch(ctx, events, false)
}

func (p *EventProcessor) processBatch(ctx context.Context, events []*models.Event, persist bool) error {
	var validEvents []*models.Event
	var lifecycles []*storage.LifecycleData

	for _, e := range events {
		if err := e.Validate(); err != nil {
			return fmt.Errorf("%w %s: %w", ErrInvalidEvent, e.ID, err)
		}
		normalized := p.normalizeEvent(e)
		validEvents = append(validEvents, normalized)
		if persist {
			lifecycles = append(lifecycles, p.extractLifecycle(normalized))
		}
	}

	if persist {
		if err := p.eventStore.SaveBatch(ctx, validEvents, lifecycles); err != nil {
			return fmt.Errorf("failed to save batch: %w", err)
		}
	}

	if err := p.createGraphNodesBatch(ctx, validEvents); err != nil {
		return fmt.Errorf("failed to create graph nodes: %w", err)
	}

	return nil
}

// jsonlBatchSize bounds the number of parsed events kept in memory before a
// JSONL batch is written, so ingestion memory does not scale with input size.
const jsonlBatchSize = 500

func (p *EventProcessor) ProcessJSONL(ctx context.Context, reader io.Reader) error {
	// bufio.Reader grows its buffer as needed, avoiding bufio.Scanner's default
	// 64KB token limit while still parsing one JSON object at a time.
	bufReader := bufio.NewReaderSize(reader, 64*1024)
	lineNum := 0
	batch := make([]*models.Event, 0, jsonlBatchSize)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := p.ProcessBatch(ctx, batch); err != nil {
			return err
		}
		batch = make([]*models.Event, 0, jsonlBatchSize)
		return nil
	}

	for {
		line, readErr := bufReader.ReadBytes('\n')
		if len(line) > 0 {
			lineNum++
			line = bytes.TrimSuffix(line, []byte{'\n'})
			line = bytes.TrimSuffix(line, []byte{'\r'})
			if len(line) > 0 {
				var rawEvent map[string]interface{}
				if err := json.Unmarshal(line, &rawEvent); err != nil {
					return fmt.Errorf("%w at line %d: failed to parse JSON: %w", ErrInvalidEvent, lineNum, err)
				}

				event, err := eventconv.FromRawMap(rawEvent, "jsonl")
				if err != nil {
					return fmt.Errorf("%w at line %d: %w", ErrInvalidEvent, lineNum, err)
				}

				batch = append(batch, event)
				if len(batch) == jsonlBatchSize {
					if err := flush(); err != nil {
						return err
					}
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return fmt.Errorf("failed to read jsonl input: %w", readErr)
		}
	}

	return flush()
}

func (p *EventProcessor) normalizeEvent(event *models.Event) *models.Event {
	normalized := *event
	if normalized.CreatedAt.IsZero() {
		normalized.CreatedAt = time.Now()
	}
	if normalized.Raw == nil {
		normalized.Raw = make(map[string]interface{})
	}
	if p.redactor != nil {
		normalized.Raw = p.redactor.RedactMap(normalized.Raw)
		if normalized.User != nil {
			normalized.User = p.redactor.RedactMap(normalized.User)
		}
		if normalized.Tenant != nil {
			normalized.Tenant = p.redactor.RedactMap(normalized.Tenant)
		}
		if normalized.Attrs != nil {
			normalized.Attrs = p.redactor.RedactMap(normalized.Attrs)
		}
		normalized.HTTP = p.redactHTTP(normalized.HTTP)
		normalized.Error = p.redactError(normalized.Error)
		normalized.Checkpoints = p.redactCheckpoints(normalized.Checkpoints)
		normalized.Processes = p.redactProcesses(normalized.Processes)
		normalized.Groups = p.redactGroups(normalized.Groups)
		normalized.Timers = p.redactTimers(normalized.Timers)
		normalized.Links = p.redactLinks(normalized.Links)
	}
	return &normalized
}

func (p *EventProcessor) redactStringField(key, value string) string {
	if value == "" {
		return ""
	}
	return p.redactor.RedactString(key, value)
}

func (p *EventProcessor) redactHTTP(h *models.HttpContext) *models.HttpContext {
	if h == nil {
		return nil
	}
	cloned := *h
	cloned.Method = p.redactStringField("method", cloned.Method)
	cloned.Path = p.redactStringField("path", cloned.Path)
	cloned.Route = p.redactStringField("route", cloned.Route)
	cloned.ClientIP = p.redactStringField("client_ip", cloned.ClientIP)
	cloned.UserAgent = p.redactStringField("user_agent", cloned.UserAgent)
	cloned.URL = p.redactStringField("url", cloned.URL)
	cloned.Host = p.redactStringField("host", cloned.Host)
	return &cloned
}

func (p *EventProcessor) redactError(e *models.EventError) *models.EventError {
	if e == nil {
		return nil
	}
	cloned := *e
	cloned.Type = p.redactStringField("type", cloned.Type)
	cloned.Message = p.redactStringField("message", cloned.Message)
	cloned.Code = p.redactStringField("code", cloned.Code)
	cloned.Cause = p.redactStringField("cause", cloned.Cause)
	cloned.Stack = p.redactStringField("stack", cloned.Stack)
	return &cloned
}

func (p *EventProcessor) redactCheckpoints(checkpoints []*models.EventCheckpoint) []*models.EventCheckpoint {
	if checkpoints == nil {
		return nil
	}
	result := make([]*models.EventCheckpoint, len(checkpoints))
	for i, cp := range checkpoints {
		if cp == nil {
			continue
		}
		cloned := *cp
		cloned.Name = p.redactStringField("name", cloned.Name)
		if cloned.Attrs != nil {
			cloned.Attrs = p.redactor.RedactMap(cloned.Attrs)
		}
		result[i] = &cloned
	}
	return result
}

func (p *EventProcessor) redactProcesses(processes []*models.EventProcess) []*models.EventProcess {
	if processes == nil {
		return nil
	}
	result := make([]*models.EventProcess, len(processes))
	for i, proc := range processes {
		if proc == nil {
			continue
		}
		cloned := *proc
		cloned.Name = p.redactStringField("name", cloned.Name)
		cloned.Outcome = p.redactStringField("outcome", cloned.Outcome)
		if cloned.Attrs != nil {
			cloned.Attrs = p.redactor.RedactMap(cloned.Attrs)
		}
		cloned.Error = p.redactError(cloned.Error)
		result[i] = &cloned
	}
	return result
}

func (p *EventProcessor) redactGroups(groups []*models.EventGroup) []*models.EventGroup {
	if groups == nil {
		return nil
	}
	result := make([]*models.EventGroup, len(groups))
	for i, g := range groups {
		if g == nil {
			continue
		}
		cloned := *g
		cloned.Name = p.redactStringField("name", cloned.Name)
		cloned.Outcome = p.redactStringField("outcome", cloned.Outcome)
		if cloned.Attrs != nil {
			cloned.Attrs = p.redactor.RedactMap(cloned.Attrs)
		}
		cloned.Error = p.redactError(cloned.Error)
		result[i] = &cloned
	}
	return result
}

func (p *EventProcessor) redactTimers(timers []*models.EventTimer) []*models.EventTimer {
	if timers == nil {
		return nil
	}
	result := make([]*models.EventTimer, len(timers))
	for i, t := range timers {
		if t == nil {
			continue
		}
		cloned := *t
		cloned.Name = p.redactStringField("name", cloned.Name)
		if cloned.Attrs != nil {
			cloned.Attrs = p.redactor.RedactMap(cloned.Attrs)
		}
		result[i] = &cloned
	}
	return result
}

func (p *EventProcessor) redactLinks(links []*models.EventLink) []*models.EventLink {
	if links == nil {
		return nil
	}
	result := make([]*models.EventLink, len(links))
	for i, l := range links {
		if l == nil {
			continue
		}
		cloned := *l
		cloned.Type = p.redactStringField("type", cloned.Type)
		cloned.Target = p.redactStringField("target", cloned.Target)
		if cloned.Attrs != nil {
			cloned.Attrs = p.redactor.RedactMap(cloned.Attrs)
		}
		result[i] = &cloned
	}
	return result
}

// extractLifecycle extracts lifecycle primitives from the event for indexing
func (p *EventProcessor) extractLifecycle(event *models.Event) *storage.LifecycleData {
	return &storage.LifecycleData{
		EventID:         event.ID,
		EventName:       event.Event,
		Service:         event.Service,
		Outcome:         event.Outcome,
		DurationMs:      event.DurationMs,
		TraceID:         event.TraceID,
		SpanID:          event.SpanID,
		Level:           event.Level,
		Environment:     event.Environment,
		Release:         event.Release,
		CheckpointCount: len(event.Checkpoints),
		ProcessCount:    len(event.Processes),
		GroupCount:      len(event.Groups),
		TimerCount:      len(event.Timers),
		LinkCount:       len(event.Links),
		Checkpoints:     event.Checkpoints,
		Processes:       event.Processes,
		Groups:          event.Groups,
		Timers:          event.Timers,
		Links:           event.Links,
		Attrs:           event.Attrs,
	}
}

func (p *EventProcessor) createLinkEdges(ctx context.Context, event *models.Event) error {
	var errs []error
	for _, link := range event.Links {
		if link == nil || link.Target == "" {
			continue
		}
		now := time.Now()
		stubNode := &models.Node{
			ID:    link.Target,
			Type:  models.NodeTypeLog,
			Label: link.Target,
			Attributes: map[string]interface{}{
				"placeholder": true,
				"link_type":   link.Type,
			},
			CreatedAt: now,
		}
		if ensureErr := p.graph.EnsureNode(ctx, stubNode); ensureErr != nil {
			log.Warn().Err(ensureErr).Str("node_id", stubNode.ID).Msg("failed to ensure link target node")
			errs = append(errs, fmt.Errorf("failed to ensure link target node %s: %w", stubNode.ID, ensureErr))
			continue
		}
		edge := &models.Edge{
			ID:         fmt.Sprintf("%s->%s:%s", event.ID, link.Target, link.Type),
			FromNodeID: event.ID,
			ToNodeID:   link.Target,
			Type:       models.EdgeType(link.Type),
			Weight:     1.0,
			CreatedAt:  now,
		}
		if saveErr := p.graph.SaveEdge(ctx, edge); saveErr != nil {
			log.Warn().Err(saveErr).Str("edge_id", edge.ID).Msg("failed to save link edge")
			errs = append(errs, fmt.Errorf("failed to save link edge %s: %w", edge.ID, saveErr))
		}
	}
	return errors.Join(errs...)
}

func (p *EventProcessor) resolveCanonicalService(ctx context.Context, event *models.Event) (string, error) {
	alias, err := p.topology.GetAlias(ctx, event.Service, event.Timestamp.Format(time.RFC3339Nano))
	if err == nil {
		return alias.Canonical, nil
	}
	if errors.Is(err, storage.ErrNotFound) || errors.Is(err, sql.ErrNoRows) {
		return event.Service, nil
	}
	return "", fmt.Errorf("failed to resolve service alias %q: %w", event.Service, err)
}

func (p *EventProcessor) createGraphNodes(ctx context.Context, event *models.Event) error {
	canonicalService, err := p.resolveCanonicalService(ctx, event)
	if err != nil {
		return err
	}

	if err := p.saveCoreGraphArtifacts(ctx, event, canonicalService); err != nil {
		return err
	}

	seen := make(map[string]struct{})
	if event.TraceID != "" {
		relatedEvents, err := p.eventStore.FindByTraceID(ctx, event.TraceID)
		if err != nil {
			return fmt.Errorf("failed to find events for trace %s: %w", event.TraceID, err)
		}
		existingRelated, err := p.filterExistingEvents(ctx, relatedEvents, event.ID)
		if err != nil {
			return err
		}
		var errs []error
		for _, related := range existingRelated {
			edgeID := fmt.Sprintf("%s->%s:%s", event.ID, related.ID, models.EdgeTypeSameTrace)
			if _, ok := seen[edgeID]; ok {
				continue
			}
			seen[edgeID] = struct{}{}
			edge := &models.Edge{
				ID:         edgeID,
				FromNodeID: event.ID,
				ToNodeID:   related.ID,
				Type:       models.EdgeTypeSameTrace,
				Weight:     1.0,
				CreatedAt:  time.Now(),
			}
			if saveErr := p.graph.SaveEdge(ctx, edge); saveErr != nil {
				log.Warn().Err(saveErr).Str("edge_id", edge.ID).Msg("failed to save trace edge")
				errs = append(errs, fmt.Errorf("failed to save trace edge %s: %w", edge.ID, saveErr))
			}
		}
		if err := errors.Join(errs...); err != nil {
			return err
		}
	}

	if event.IncidentID != "" {
		relatedEvents, err := p.eventStore.FindByIncidentID(ctx, event.IncidentID)
		if err != nil {
			return fmt.Errorf("failed to find events for incident %s: %w", event.IncidentID, err)
		}
		existingRelated, err := p.filterExistingEvents(ctx, relatedEvents, event.ID)
		if err != nil {
			return err
		}
		var errs []error
		for _, related := range existingRelated {
			edgeID := fmt.Sprintf("%s->%s:%s", event.ID, related.ID, models.EdgeTypeSameIncident)
			if _, ok := seen[edgeID]; ok {
				continue
			}
			seen[edgeID] = struct{}{}
			edge := &models.Edge{
				ID:         edgeID,
				FromNodeID: event.ID,
				ToNodeID:   related.ID,
				Type:       models.EdgeTypeSameIncident,
				Weight:     1.0,
				CreatedAt:  time.Now(),
			}
			if saveErr := p.graph.SaveEdge(ctx, edge); saveErr != nil {
				log.Warn().Err(saveErr).Str("edge_id", edge.ID).Msg("failed to save incident edge")
				errs = append(errs, fmt.Errorf("failed to save incident edge %s: %w", edge.ID, saveErr))
			}
		}
		if err := errors.Join(errs...); err != nil {
			return err
		}
	}

	if event.Links != nil {
		if err := p.createLinkEdges(ctx, event); err != nil {
			return err
		}
	}

	return nil
}

func (p *EventProcessor) createGraphNodesBatch(ctx context.Context, events []*models.Event) error {
	traceGroups := make(map[string][]*models.Event)
	incidentGroups := make(map[string][]*models.Event)
	seenEdges := make(map[string]struct{})

	for _, event := range events {
		canonicalService, err := p.resolveCanonicalService(ctx, event)
		if err != nil {
			return err
		}

		if err := p.saveCoreGraphArtifacts(ctx, event, canonicalService); err != nil {
			return err
		}

		if event.TraceID != "" {
			traceGroups[event.TraceID] = append(traceGroups[event.TraceID], event)
		}
		if event.IncidentID != "" {
			incidentGroups[event.IncidentID] = append(incidentGroups[event.IncidentID], event)
		}

		if event.Links != nil {
			if err := p.createLinkEdges(ctx, event); err != nil {
				return err
			}
		}
	}

	for traceID, group := range traceGroups {
		if err := p.linkGroupedEvents(ctx, group, seenEdges, models.EdgeTypeSameTrace); err != nil {
			return err
		}
		relatedEvents, err := p.eventStore.FindByTraceID(ctx, traceID)
		if err != nil {
			return fmt.Errorf("failed to find events for trace %s: %w", traceID, err)
		}
		existingRelated, err := p.filterExistingEvents(ctx, relatedEvents, "")
		if err != nil {
			return err
		}
		for _, event := range group {
			if err := p.linkExternalEvents(ctx, event, existingRelated, seenEdges, models.EdgeTypeSameTrace); err != nil {
				return err
			}
		}
	}

	for incidentID, group := range incidentGroups {
		if err := p.linkGroupedEvents(ctx, group, seenEdges, models.EdgeTypeSameIncident); err != nil {
			return err
		}
		relatedEvents, err := p.eventStore.FindByIncidentID(ctx, incidentID)
		if err != nil {
			return fmt.Errorf("failed to find events for incident %s: %w", incidentID, err)
		}
		existingRelated, err := p.filterExistingEvents(ctx, relatedEvents, "")
		if err != nil {
			return err
		}
		for _, event := range group {
			if err := p.linkExternalEvents(ctx, event, existingRelated, seenEdges, models.EdgeTypeSameIncident); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *EventProcessor) saveCoreGraphArtifacts(ctx context.Context, event *models.Event, canonicalService string) error {
	serviceNode := &models.Node{
		ID:        canonicalService,
		Type:      models.NodeTypeService,
		Label:     canonicalService,
		CreatedAt: time.Now(),
	}
	if err := p.graph.SaveNode(ctx, serviceNode); err != nil {
		return fmt.Errorf("failed to save service node: %w", err)
	}

	nodeType := models.NodeTypeLog
	if event.Kind == models.EventKindMetric {
		nodeType = models.NodeTypeMetric
	} else if event.Kind == models.EventKindDeploy {
		nodeType = models.NodeTypeDeployment
	}

	eventNode := &models.Node{
		ID:         event.ID,
		Type:       nodeType,
		Label:      string(event.Kind),
		Attributes: graphAttributesForEvent(event),
		CreatedAt:  event.Timestamp,
	}
	if err := p.graph.SaveNode(ctx, eventNode); err != nil {
		return fmt.Errorf("failed to save event node: %w", err)
	}

	if err := p.graph.SaveEdge(ctx, &models.Edge{
		ID:         fmt.Sprintf("%s->%s", event.ID, canonicalService),
		FromNodeID: event.ID,
		ToNodeID:   canonicalService,
		Type:       models.EdgeTypeDependsOn,
		Weight:     1.0,
		CreatedAt:  time.Now(),
	}); err != nil {
		return fmt.Errorf("failed to save event-service edge: %w", err)
	}

	if event.Kind == models.EventKindDeploy {
		deployNode := &models.Node{
			ID:         fmt.Sprintf("%s-deploy", event.ID),
			Type:       models.NodeTypeDeployment,
			Label:      "deployment",
			Attributes: graphAttributesForEvent(event),
			CreatedAt:  event.Timestamp,
		}
		if err := p.graph.SaveNode(ctx, deployNode); err != nil {
			return fmt.Errorf("failed to save deployment node: %w", err)
		}

		if err := p.graph.SaveEdge(ctx, &models.Edge{
			ID:         fmt.Sprintf("%s->%s", deployNode.ID, canonicalService),
			FromNodeID: deployNode.ID,
			ToNodeID:   canonicalService,
			Type:       models.EdgeTypeDeployedBefore,
			Weight:     1.0,
			CreatedAt:  time.Now(),
		}); err != nil {
			return fmt.Errorf("failed to save deployment edge: %w", err)
		}
	}

	return nil
}

func graphAttributesForEvent(event *models.Event) map[string]any {
	attrs := map[string]any{
		"service": event.Service,
	}
	if event.TraceID != "" {
		attrs["trace_id"] = event.TraceID
	}
	if event.IncidentID != "" {
		attrs["incident_id"] = event.IncidentID
	}
	if event.Event != "" {
		attrs["event"] = event.Event
	}
	if event.Outcome != "" {
		attrs["outcome"] = event.Outcome
	}
	if event.DurationMs > 0 {
		attrs["duration_ms"] = event.DurationMs
	}
	if event.Level != "" {
		attrs["level"] = event.Level
	}

	for _, key := range []string{"message", "error", "severity", "metric_name", "anomaly", "is_anomaly", "value", "status_code", "route", "method", "deployment_id", "version"} {
		if value, ok := event.Raw[key]; ok {
			attrs[key] = value
		}
	}
	return attrs
}

func (p *EventProcessor) linkGroupedEvents(ctx context.Context, events []*models.Event, seen map[string]struct{}, edgeType models.EdgeType) error {
	if len(events) < 2 {
		return nil
	}

	sorted := append([]*models.Event(nil), events...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Timestamp.Before(sorted[j].Timestamp)
	})

	for i := range sorted {
		for j := i + 1; j < len(sorted); j++ {
			edgeID := fmt.Sprintf("%s->%s:%s", sorted[i].ID, sorted[j].ID, edgeType)
			if _, ok := seen[edgeID]; ok {
				continue
			}
			seen[edgeID] = struct{}{}
			if err := p.graph.SaveEdge(ctx, &models.Edge{
				ID:         edgeID,
				FromNodeID: sorted[i].ID,
				ToNodeID:   sorted[j].ID,
				Type:       edgeType,
				Weight:     1.0,
				CreatedAt:  time.Now(),
			}); err != nil {
				return fmt.Errorf("failed to save grouped edge: %w", err)
			}
		}
	}
	return nil
}

func (p *EventProcessor) filterExistingEvents(ctx context.Context, related []*models.Event, excludeID string) ([]*models.Event, error) {
	candidateIDs := make([]string, 0, len(related))
	for _, other := range related {
		if other == nil || other.ID == "" || other.ID == excludeID {
			continue
		}
		candidateIDs = append(candidateIDs, other.ID)
	}
	if len(candidateIDs) == 0 {
		return nil, nil
	}
	existing, err := p.graph.NodesExist(ctx, candidateIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to check existing graph nodes: %w", err)
	}
	filtered := make([]*models.Event, 0, len(candidateIDs))
	for _, other := range related {
		if other == nil || other.ID == "" || other.ID == excludeID {
			continue
		}
		if existing[other.ID] {
			filtered = append(filtered, other)
		}
	}
	return filtered, nil
}

func (p *EventProcessor) linkExternalEvents(ctx context.Context, event *models.Event, related []*models.Event, seen map[string]struct{}, edgeType models.EdgeType) error {
	for _, other := range related {
		if other == nil || other.ID == event.ID {
			continue
		}
		edgeID := fmt.Sprintf("%s->%s:%s", event.ID, other.ID, edgeType)
		if _, ok := seen[edgeID]; ok {
			continue
		}
		seen[edgeID] = struct{}{}
		if err := p.graph.SaveEdge(ctx, &models.Edge{
			ID:         edgeID,
			FromNodeID: event.ID,
			ToNodeID:   other.ID,
			Type:       edgeType,
			Weight:     1.0,
			CreatedAt:  time.Now(),
		}); err != nil {
			return fmt.Errorf("failed to save external edge: %w", err)
		}
	}
	return nil
}
