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

func matchServiceAlias(records []*models.ServiceAlias, ts time.Time) (string, bool) {
	if len(records) == 0 {
		return "", false
	}
	normalized := ts.UTC().Round(time.Microsecond)
	var best *models.ServiceAlias
	for _, a := range records {
		if a == nil {
			continue
		}
		validFrom := a.ValidFrom.UTC()
		if normalized.Before(validFrom) {
			continue
		}
		if a.ValidTo != nil && !normalized.Before(a.ValidTo.UTC()) {
			continue
		}
		if best == nil || validFrom.After(best.ValidFrom.UTC()) {
			best = a
		}
	}
	if best == nil {
		return "", false
	}
	return best.Canonical, true
}

func (p *EventProcessor) resolveCanonicalServicesBatch(ctx context.Context, events []*models.Event) ([]string, error) {
	resolved := make([]string, len(events))
	if len(events) == 0 {
		return resolved, nil
	}

	if batchTopo, ok := p.topology.(storage.BatchTopologyStore); ok {
		seen := make(map[string]struct{}, len(events))
		services := make([]string, 0, len(events))
		for _, event := range events {
			if event.Service == "" {
				continue
			}
			if _, exists := seen[event.Service]; exists {
				continue
			}
			seen[event.Service] = struct{}{}
			services = append(services, event.Service)
		}

		aliasesByService, err := batchTopo.GetAliasesBatch(ctx, services)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve service aliases: %w", err)
		}

		for i, event := range events {
			if canonical, found := matchServiceAlias(aliasesByService[event.Service], event.Timestamp); found {
				resolved[i] = canonical
			} else {
				resolved[i] = event.Service
			}
		}
		return resolved, nil
	}

	type aliasKey struct {
		service string
		ts      time.Time
	}
	cache := make(map[aliasKey]string, len(events))
	for i, event := range events {
		key := aliasKey{
			service: event.Service,
			ts:      event.Timestamp.UTC().Round(time.Microsecond),
		}
		if canonical, ok := cache[key]; ok {
			resolved[i] = canonical
			continue
		}
		canonical, err := p.resolveCanonicalService(ctx, event)
		if err != nil {
			return nil, err
		}
		cache[key] = canonical
		resolved[i] = canonical
	}
	return resolved, nil
}

func earliestEventID(events []*models.Event) string {
	var best *models.Event
	for _, e := range events {
		if e == nil || e.ID == "" {
			continue
		}
		if best == nil || e.Timestamp.Before(best.Timestamp) || (e.Timestamp.Equal(best.Timestamp) && e.ID < best.ID) {
			best = e
		}
	}
	if best == nil {
		return ""
	}
	return best.ID
}

func (p *EventProcessor) findTraceAnchorIDs(ctx context.Context, traceIDs []string) (map[string]string, error) {
	if len(traceIDs) == 0 {
		return map[string]string{}, nil
	}
	if anchorStore, ok := p.eventStore.(storage.EventAnchorStore); ok {
		return anchorStore.FindTraceAnchorIDs(ctx, traceIDs)
	}
	anchors := make(map[string]string, len(traceIDs))
	for _, traceID := range traceIDs {
		relatedEvents, err := p.eventStore.FindByTraceID(ctx, traceID)
		if err != nil {
			return nil, fmt.Errorf("failed to find events for trace %s: %w", traceID, err)
		}
		if anchorID := earliestEventID(relatedEvents); anchorID != "" {
			anchors[traceID] = anchorID
		}
	}
	return anchors, nil
}

func (p *EventProcessor) findIncidentAnchorIDs(ctx context.Context, incidentIDs []string) (map[string]string, error) {
	if len(incidentIDs) == 0 {
		return map[string]string{}, nil
	}
	if anchorStore, ok := p.eventStore.(storage.EventAnchorStore); ok {
		return anchorStore.FindIncidentAnchorIDs(ctx, incidentIDs)
	}
	anchors := make(map[string]string, len(incidentIDs))
	for _, incidentID := range incidentIDs {
		relatedEvents, err := p.eventStore.FindByIncidentID(ctx, incidentID)
		if err != nil {
			return nil, fmt.Errorf("failed to find events for incident %s: %w", incidentID, err)
		}
		if anchorID := earliestEventID(relatedEvents); anchorID != "" {
			anchors[incidentID] = anchorID
		}
	}
	return anchors, nil
}

func appendCoreGraphArtifacts(
	event *models.Event,
	canonicalService string,
	now time.Time,
	seenServices map[string]struct{},
	seenEdges map[string]struct{},
	nodes *[]*models.Node,
	edges *[]*models.Edge,
) {
	if _, ok := seenServices[canonicalService]; !ok {
		seenServices[canonicalService] = struct{}{}
		*nodes = append(*nodes, &models.Node{
			ID:        canonicalService,
			Type:      models.NodeTypeService,
			Label:     canonicalService,
			CreatedAt: now,
		})
	}

	nodeType := models.NodeTypeLog
	switch event.Kind {
	case models.EventKindMetric:
		nodeType = models.NodeTypeMetric
	case models.EventKindDeploy:
		nodeType = models.NodeTypeDeployment
	}

	*nodes = append(*nodes, &models.Node{
		ID:         event.ID,
		Type:       nodeType,
		Label:      string(event.Kind),
		Attributes: graphAttributesForEvent(event),
		CreatedAt:  event.Timestamp,
	})

	appendUniqueEdge(seenEdges, edges, &models.Edge{
		ID:         fmt.Sprintf("%s->%s", event.ID, canonicalService),
		FromNodeID: event.ID,
		ToNodeID:   canonicalService,
		Type:       models.EdgeTypeDependsOn,
		Weight:     1.0,
		CreatedAt:  now,
	})

	if event.Kind == models.EventKindDeploy {
		deployNodeID := fmt.Sprintf("%s-deploy", event.ID)
		*nodes = append(*nodes, &models.Node{
			ID:         deployNodeID,
			Type:       models.NodeTypeDeployment,
			Label:      "deployment",
			Attributes: graphAttributesForEvent(event),
			CreatedAt:  event.Timestamp,
		})

		appendUniqueEdge(seenEdges, edges, &models.Edge{
			ID:         fmt.Sprintf("%s->%s", deployNodeID, canonicalService),
			FromNodeID: deployNodeID,
			ToNodeID:   canonicalService,
			Type:       models.EdgeTypeDeployedBefore,
			Weight:     1.0,
			CreatedAt:  now,
		})
	}

	for _, link := range event.Links {
		if link == nil || link.Target == "" {
			continue
		}
		appendUniqueEdge(seenEdges, edges, &models.Edge{
			ID:         fmt.Sprintf("%s->%s:%s", event.ID, link.Target, link.Type),
			FromNodeID: event.ID,
			ToNodeID:   link.Target,
			Type:       models.EdgeType(link.Type),
			Weight:     1.0,
			CreatedAt:  now,
		})
	}
}

func appendUniqueEdge(seen map[string]struct{}, edges *[]*models.Edge, edge *models.Edge) {
	if _, ok := seen[edge.ID]; ok {
		return
	}
	seen[edge.ID] = struct{}{}
	*edges = append(*edges, edge)
}

func appendAnchorStarEdges(
	group []*models.Event,
	persistedAnchorID string,
	edgeType models.EdgeType,
	seen map[string]struct{},
	now time.Time,
	edges *[]*models.Edge,
) {
	anchorID := persistedAnchorID
	if anchorID == "" {
		anchorID = earliestEventID(group)
	}
	if anchorID == "" {
		return
	}

	for _, event := range group {
		if event == nil || event.ID == "" || event.ID == anchorID {
			continue
		}
		appendUniqueEdge(seen, edges, &models.Edge{
			ID:         fmt.Sprintf("%s->%s:%s", anchorID, event.ID, edgeType),
			FromNodeID: anchorID,
			ToNodeID:   event.ID,
			Type:       edgeType,
			Weight:     1.0,
			CreatedAt:  now,
		})
		appendUniqueEdge(seen, edges, &models.Edge{
			ID:         fmt.Sprintf("%s->%s:%s", event.ID, anchorID, edgeType),
			FromNodeID: event.ID,
			ToNodeID:   anchorID,
			Type:       edgeType,
			Weight:     1.0,
			CreatedAt:  now,
		})
	}
}

func (p *EventProcessor) saveGraphBatch(ctx context.Context, nodes []*models.Node, edges []*models.Edge) error {
	if len(nodes) == 0 && len(edges) == 0 {
		return nil
	}
	if batchGraph, ok := p.graph.(storage.BatchGraphWriteStore); ok {
		return batchGraph.SaveBatch(ctx, nodes, edges)
	}
	for _, node := range nodes {
		if err := p.graph.SaveNode(ctx, node); err != nil {
			return fmt.Errorf("failed to save graph node %s: %w", node.ID, err)
		}
	}
	var edgeErrs []error
	for _, edge := range edges {
		if err := p.graph.SaveEdge(ctx, edge); err != nil {
			log.Warn().Err(err).Str("edge_id", edge.ID).Msg("failed to save graph edge")
			edgeErrs = append(edgeErrs, fmt.Errorf("failed to save graph edge %s: %w", edge.ID, err))
		}
	}
	return errors.Join(edgeErrs...)
}

func (p *EventProcessor) createGraphNodes(ctx context.Context, event *models.Event) error {
	canonicalService, err := p.resolveCanonicalService(ctx, event)
	if err != nil {
		return err
	}

	now := time.Now()
	seenServices := make(map[string]struct{}, 1)
	seenEdges := make(map[string]struct{})
	var nodes []*models.Node
	var edges []*models.Edge

	appendCoreGraphArtifacts(event, canonicalService, now, seenServices, seenEdges, &nodes, &edges)

	batchNodeIDs := collectNodeIDs(nodes)
	var linkErrs error
	edges, linkErrs = p.ensureLinkTargetsForEdges(ctx, []*models.Event{event}, batchNodeIDs, now, edges)

	if event.TraceID != "" {
		traceAnchors, err := p.findTraceAnchorIDs(ctx, []string{event.TraceID})
		if err != nil {
			return fmt.Errorf("failed to find events for trace %s: %w", event.TraceID, err)
		}
		traceAnchors, err = p.filterExistingAnchors(ctx, traceAnchors, batchNodeIDs)
		if err != nil {
			return err
		}
		appendAnchorStarEdges([]*models.Event{event}, traceAnchors[event.TraceID], models.EdgeTypeSameTrace, seenEdges, now, &edges)
	}

	if event.IncidentID != "" {
		incidentAnchors, err := p.findIncidentAnchorIDs(ctx, []string{event.IncidentID})
		if err != nil {
			return fmt.Errorf("failed to find events for incident %s: %w", event.IncidentID, err)
		}
		incidentAnchors, err = p.filterExistingAnchors(ctx, incidentAnchors, batchNodeIDs)
		if err != nil {
			return err
		}
		appendAnchorStarEdges([]*models.Event{event}, incidentAnchors[event.IncidentID], models.EdgeTypeSameIncident, seenEdges, now, &edges)
	}

	if err := p.saveGraphBatch(ctx, nodes, edges); err != nil {
		return errors.Join(linkErrs, err)
	}
	return linkErrs
}

func (p *EventProcessor) createGraphNodesBatch(ctx context.Context, events []*models.Event) error {
	if len(events) == 0 {
		return nil
	}

	canonicalServices, err := p.resolveCanonicalServicesBatch(ctx, events)
	if err != nil {
		return err
	}

	now := time.Now()
	seenServices := make(map[string]struct{})
	seenEdges := make(map[string]struct{})
	nodes := make([]*models.Node, 0, len(events)+8)
	edges := make([]*models.Edge, 0, len(events)*3)

	traceGroups := make(map[string][]*models.Event)
	incidentGroups := make(map[string][]*models.Event)
	var traceIDs []string
	var incidentIDs []string

	for i, event := range events {
		appendCoreGraphArtifacts(event, canonicalServices[i], now, seenServices, seenEdges, &nodes, &edges)

		if event.TraceID != "" {
			if _, exists := traceGroups[event.TraceID]; !exists {
				traceIDs = append(traceIDs, event.TraceID)
			}
			traceGroups[event.TraceID] = append(traceGroups[event.TraceID], event)
		}
		if event.IncidentID != "" {
			if _, exists := incidentGroups[event.IncidentID]; !exists {
				incidentIDs = append(incidentIDs, event.IncidentID)
			}
			incidentGroups[event.IncidentID] = append(incidentGroups[event.IncidentID], event)
		}
	}

	batchNodeIDs := collectNodeIDs(nodes)
	var linkErrs error
	edges, linkErrs = p.ensureLinkTargetsForEdges(ctx, events, batchNodeIDs, now, edges)

	traceAnchors, err := p.findTraceAnchorIDs(ctx, traceIDs)
	if err != nil {
		return err
	}
	traceAnchors, err = p.filterExistingAnchors(ctx, traceAnchors, batchNodeIDs)
	if err != nil {
		return err
	}
	for _, traceID := range traceIDs {
		appendAnchorStarEdges(traceGroups[traceID], traceAnchors[traceID], models.EdgeTypeSameTrace, seenEdges, now, &edges)
	}

	incidentAnchors, err := p.findIncidentAnchorIDs(ctx, incidentIDs)
	if err != nil {
		return err
	}
	incidentAnchors, err = p.filterExistingAnchors(ctx, incidentAnchors, batchNodeIDs)
	if err != nil {
		return err
	}
	for _, incidentID := range incidentIDs {
		appendAnchorStarEdges(incidentGroups[incidentID], incidentAnchors[incidentID], models.EdgeTypeSameIncident, seenEdges, now, &edges)
	}

	if err := p.saveGraphBatch(ctx, nodes, edges); err != nil {
		return errors.Join(linkErrs, err)
	}
	return linkErrs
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

func collectNodeIDs(nodes []*models.Node) map[string]struct{} {
	ids := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		if n != nil && n.ID != "" {
			ids[n.ID] = struct{}{}
		}
	}
	return ids
}

// ensureLinkTargetsForEdges materializes placeholder stub nodes for external
// link targets not already present in the current batch's node set, so
// graph_edges foreign keys are satisfied without overwriting existing full
// nodes. When the graph store implements BatchGraphEnsureStore, stubs are
// inserted in batched SQL statements; otherwise it falls back to per-target
// EnsureNode calls. If ensuring targets fails, edges pointing to failed
// targets are omitted from the returned slice and the error is returned to the
// caller.
func (p *EventProcessor) ensureLinkTargetsForEdges(
	ctx context.Context,
	events []*models.Event,
	batchNodeIDs map[string]struct{},
	now time.Time,
	edges []*models.Edge,
) ([]*models.Edge, error) {
	seenTargets := make(map[string]struct{})
	var stubNodes []*models.Node

	for _, event := range events {
		if event == nil {
			continue
		}
		for _, link := range event.Links {
			if link == nil || link.Target == "" {
				continue
			}
			if _, inBatch := batchNodeIDs[link.Target]; inBatch {
				continue
			}
			if _, alreadyChecked := seenTargets[link.Target]; alreadyChecked {
				continue
			}
			seenTargets[link.Target] = struct{}{}

			stubNodes = append(stubNodes, &models.Node{
				ID:    link.Target,
				Type:  models.NodeTypeLog,
				Label: link.Target,
				Attributes: map[string]interface{}{
					"placeholder": true,
					"link_type":   link.Type,
				},
				CreatedAt: now,
			})
		}
	}

	if len(stubNodes) == 0 {
		return edges, nil
	}

	failedTargets := make(map[string]struct{})
	var errs []error

	if ensureStore, ok := p.graph.(storage.BatchGraphEnsureStore); ok {
		if err := ensureStore.EnsureNodes(ctx, stubNodes); err != nil {
			log.Warn().Err(err).Int("count", len(stubNodes)).Msg("failed to ensure link target nodes in batch")
			errs = append(errs, fmt.Errorf("failed to ensure %d link target nodes: %w", len(stubNodes), err))
			for _, stubNode := range stubNodes {
				failedTargets[stubNode.ID] = struct{}{}
			}
		}
	} else {
		for _, stubNode := range stubNodes {
			if err := p.graph.EnsureNode(ctx, stubNode); err != nil {
				log.Warn().Err(err).Str("node_id", stubNode.ID).Msg("failed to ensure link target node")
				errs = append(errs, fmt.Errorf("failed to ensure link target node %s: %w", stubNode.ID, err))
				failedTargets[stubNode.ID] = struct{}{}
			}
		}
	}

	if len(failedTargets) == 0 {
		return edges, nil
	}

	filtered := make([]*models.Edge, 0, len(edges))
	for _, edge := range edges {
		if _, failed := failedTargets[edge.ToNodeID]; failed {
			continue
		}
		filtered = append(filtered, edge)
	}
	return filtered, errors.Join(errs...)
}

// filterExistingAnchors ensures that persisted anchor IDs returned by
// EventStore actually exist in graph_nodes (or are being written in the current
// batch) before edges referencing them are emitted.
func (p *EventProcessor) filterExistingAnchors(
	ctx context.Context,
	anchors map[string]string,
	batchNodeIDs map[string]struct{},
) (map[string]string, error) {
	if len(anchors) == 0 {
		return anchors, nil
	}
	var externalIDs []string
	for _, anchorID := range anchors {
		if anchorID == "" {
			continue
		}
		if _, inBatch := batchNodeIDs[anchorID]; inBatch {
			continue
		}
		externalIDs = append(externalIDs, anchorID)
	}
	if len(externalIDs) == 0 {
		return anchors, nil
	}

	existing, err := p.graph.NodesExist(ctx, externalIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to check existing graph nodes: %w", err)
	}

	filtered := make(map[string]string, len(anchors))
	for groupID, anchorID := range anchors {
		if anchorID == "" {
			continue
		}
		if _, inBatch := batchNodeIDs[anchorID]; inBatch || existing[anchorID] {
			filtered[groupID] = anchorID
		}
	}
	return filtered, nil
}
