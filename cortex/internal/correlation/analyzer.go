package correlation

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/rs/zerolog/log"
)

const (
	// defaultListPageSize is the number of events fetched per EventStore.List call
	// when the configured page size is not positive.
	defaultListPageSize = 1000
	// defaultMaxEvents bounds the number of events scanned in a single analysis
	// run when the configured maximum is not positive. It is deliberately well
	// above the old hard-coded 10,000 single-page cap.
	defaultMaxEvents = 100000
)

// State describes the lifecycle state of the correlation analyzer.
type State string

const (
	// StateDisabled means correlation analysis is turned off by configuration.
	StateDisabled State = "disabled"
	// StateStopped means the analyzer is enabled but not currently running.
	StateStopped State = "stopped"
	// StateRunning means the analyzer background loop is active.
	StateRunning State = "running"
)

// Config holds correlation analysis parameters.
type Config struct {
	Enabled                   bool          `yaml:"enabled"`
	AnalysisInterval          time.Duration `yaml:"analysis_interval"`
	CoOccurrenceWindow        time.Duration `yaml:"co_occurrence_window"`
	DeploymentAdjacencyWindow time.Duration `yaml:"deployment_adjacency_window"`
	// MinCoOccurrenceCount is the minimum number of qualifying event pairs for
	// an unordered service pair before co-occurrence edges are persisted.
	MinCoOccurrenceCount int `yaml:"min_co_occurrence_count"`
	ListPageSize         int `yaml:"list_page_size"`
	MaxEvents            int `yaml:"max_events"`
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		Enabled:                   true,
		AnalysisInterval:          time.Minute,
		CoOccurrenceWindow:        5 * time.Minute,
		DeploymentAdjacencyWindow: 30 * time.Minute,
		MinCoOccurrenceCount:      3,
		ListPageSize:              defaultListPageSize,
		MaxEvents:                 defaultMaxEvents,
	}
}

// FromConfig creates a Config from the cortex config file values.
func FromConfig(enabled bool, analysisInterval, coOccurrenceWindow, deploymentAdjacencyWindow time.Duration, minCoOccurrenceCount, listPageSize, maxEvents int) Config {
	return Config{
		Enabled:                   enabled,
		AnalysisInterval:          analysisInterval,
		CoOccurrenceWindow:        coOccurrenceWindow,
		DeploymentAdjacencyWindow: deploymentAdjacencyWindow,
		MinCoOccurrenceCount:      minCoOccurrenceCount,
		ListPageSize:              listPageSize,
		MaxEvents:                 maxEvents,
	}
}

// Analyzer runs as a background goroutine that periodically scans recent events
// and synthesizes dynamic relationship edges.
type Analyzer struct {
	cfg        Config
	eventStore storage.EventStore
	graphStore storage.GraphStore
	state      atomic.Value
}

// NewAnalyzer creates a new CorrelationAnalyzer.
func NewAnalyzer(cfg Config, eventStore storage.EventStore, graphStore storage.GraphStore) *Analyzer {
	a := &Analyzer{
		cfg:        cfg,
		eventStore: eventStore,
		graphStore: graphStore,
	}
	if cfg.Enabled {
		a.state.Store(StateStopped)
	} else {
		a.state.Store(StateDisabled)
	}
	return a
}

// Enabled reports whether correlation analysis is configured on.
func (a *Analyzer) Enabled() bool { return a.cfg.Enabled }

// State returns the current lifecycle state of the analyzer.
func (a *Analyzer) State() State {
	v := a.state.Load()
	if v == nil {
		if a.cfg.Enabled {
			return StateStopped
		}
		return StateDisabled
	}
	state, _ := v.(State)
	return state
}

// Run starts the background analysis loop. Blocks until ctx is cancelled.
func (a *Analyzer) Run(ctx context.Context) {
	if !a.cfg.Enabled {
		a.state.Store(StateDisabled)
		return
	}

	a.state.Store(StateRunning)
	defer a.state.Store(StateStopped)

	log.Info().Dur("interval", a.cfg.AnalysisInterval).Msg("Starting correlation analyzer")
	ticker := time.NewTicker(a.cfg.AnalysisInterval)
	defer ticker.Stop()

	// Run once on startup.
	a.runAnalysis(ctx)

	for {
		select {
		case <-ctx.Done():
			log.Info().Msg("Correlation analyzer stopped")
			return
		case <-ticker.C:
			a.runAnalysis(ctx)
		}
	}
}

func (a *Analyzer) runAnalysis(ctx context.Context) {
	startedAt := time.Now()
	err := a.analyze(ctx)
	event := log.Info().
		Str("event.name", "cortex.correlation.analysis").
		Str("event.kind", "job").
		Dur("duration", time.Since(startedAt))
	if err != nil {
		event = event.Err(err).Str("event.outcome", "error")
	} else {
		event = event.Str("event.outcome", "success")
	}
	event.Msg("Correlation analysis completed")
}

func (a *Analyzer) analyze(ctx context.Context) error {
	recent, err := a.listRecentEvents(ctx)
	if err != nil {
		return fmt.Errorf("list events for correlation analysis: %w", err)
	}

	if len(recent) == 0 {
		return nil
	}

	return errors.Join(
		a.synthesizeCoOccurrence(ctx, recent),
		a.synthesizeDeploymentAdjacency(ctx, recent),
	)
}

// listRecentEvents pages through the event store so that events beyond a single
// page are not silently dropped. The page size and the overall scan bound are
// configurable; non-positive values fall back to the package defaults so that
// an older configuration file cannot reintroduce a tiny, hard-coded cap.
func (a *Analyzer) listRecentEvents(ctx context.Context) ([]*models.Event, error) {
	pageSize := a.cfg.ListPageSize
	if pageSize <= 0 {
		pageSize = defaultListPageSize
	}
	maxEvents := a.cfg.MaxEvents
	if maxEvents <= 0 {
		maxEvents = defaultMaxEvents
	}

	// Both synthesis passes consume the same event slice but operate on
	// different lookback windows. Filter with the larger of the two so that
	// deploy-to-anomaly pairs inside DeploymentAdjacencyWindow are not
	// discarded by the shorter co-occurrence window before they are examined.
	lookback := max(a.cfg.CoOccurrenceWindow*2, a.cfg.DeploymentAdjacencyWindow)
	cutoff := time.Now().Add(-lookback)
	var recent []*models.Event
	for offset := 0; offset < maxEvents; {
		limit := pageSize
		if remaining := maxEvents - offset; limit > remaining {
			limit = remaining
		}

		page, err := a.eventStore.List(ctx, limit, offset)
		if err != nil {
			return nil, fmt.Errorf("list events for correlation analysis (offset %d): %w", offset, err)
		}
		if len(page) == 0 {
			break
		}
		for _, e := range page {
			if e.Timestamp.After(cutoff) {
				recent = append(recent, e)
			}
		}

		offset += len(page)
		// A short page means the store has no more events to return.
		if len(page) < limit {
			break
		}
	}
	return recent, nil
}

// synthesizeCoOccurrence creates co_occurred edges between anomalous events from
// different services within a sliding time window. It emits edges only after
// the minimum qualifying pair count for that unordered service pair is met.
func (a *Analyzer) synthesizeCoOccurrence(ctx context.Context, events []*models.Event) error {
	window := a.cfg.CoOccurrenceWindow
	windowSeconds := window.Seconds()
	now := time.Now()

	// Collect all anomalous events. A co-occurrence is decided by the actual
	// timestamps of the pair, not by a fixed 1-minute bucket: two signals that
	// fall within the sliding window must be correlated even if they sit on
	// opposite sides of a minute (or any other arbitrary bucket) boundary.
	var anomalies []*models.Event
	for _, event := range events {
		if isAnomaly(event) {
			anomalies = append(anomalies, event)
		}
	}
	if len(anomalies) < 2 {
		return nil
	}

	existing, err := a.existingNodeIDs(ctx, anomalies)
	if err != nil {
		return err
	}
	materialized := make([]*models.Event, 0, len(anomalies))
	for _, event := range anomalies {
		if existing[event.ID] {
			materialized = append(materialized, event)
		}
	}
	anomalies = materialized
	if len(anomalies) < 2 {
		return nil
	}

	minimum := a.cfg.MinCoOccurrenceCount
	if minimum < 1 {
		minimum = 1
	}

	type servicePair struct {
		first  string
		second string
	}
	var pairCounts map[servicePair]int
	if minimum > 1 && len(anomalies) > 1 {
		pairCounts = make(map[servicePair]int)
		for i, e1 := range anomalies {
			for _, e2 := range anomalies[i+1:] {
				if e1.Service == e2.Service {
					continue
				}
				if math.Abs(e1.Timestamp.Sub(e2.Timestamp).Seconds()) > windowSeconds {
					continue
				}

				first, second := e1.Service, e2.Service
				if first > second {
					first, second = second, first
				}
				pairCounts[servicePair{first: first, second: second}]++
			}
		}
	}

	// Persist qualifying anomalous event pairs only when their service pair has
	// enough in-window evidence in this synthesis pass.
	seen := make(map[string]bool)
	var edges []*models.Edge
	for i, e1 := range anomalies {
		for _, e2 := range anomalies[i+1:] {
			if e1.Service == e2.Service {
				continue
			}

			timeDelta := math.Abs(e1.Timestamp.Sub(e2.Timestamp).Seconds())
			if timeDelta > windowSeconds {
				continue
			}
			if minimum > 1 {
				first, second := e1.Service, e2.Service
				if first > second {
					first, second = second, first
				}
				if pairCounts[servicePair{first: first, second: second}] < minimum {
					continue
				}
			}

			// Order endpoints by ID so the edge ID is deterministic regardless
			// of the order in which events were supplied.
			from, to := e1, e2
			if from.ID > to.ID {
				from, to = to, from
			}

			edgeID := fmt.Sprintf("co_%s_%s", from.ID, to.ID)
			if seen[edgeID] {
				continue
			}
			seen[edgeID] = true

			weight := 1.0 / (1.0 + timeDelta/windowSeconds)

			edges = append(edges, &models.Edge{
				ID:         edgeID,
				FromNodeID: from.ID,
				ToNodeID:   to.ID,
				Type:       models.EdgeTypeCoOccurred,
				Weight:     weight,
				Attributes: map[string]interface{}{
					"time_delta_seconds": timeDelta,
					"window_seconds":     windowSeconds,
				},
				CreatedAt: now,
			})
		}
	}
	return a.saveEdges(ctx, edges)
}

// synthesizeDeploymentAdjacency creates deployment_adjacent edges when a deployment
// on service A is followed by anomalous events on service B within 30 minutes.
func (a *Analyzer) synthesizeDeploymentAdjacency(ctx context.Context, events []*models.Event) error {
	window := a.cfg.DeploymentAdjacencyWindow
	now := time.Now()

	// Find deployment events and anomalous candidate events
	var deploys []*models.Event
	var candidates []*models.Event
	for _, e := range events {
		if e.Kind == models.EventKindDeploy {
			deploys = append(deploys, e)
			candidates = append(candidates, e)
		} else if isAnomaly(e) {
			candidates = append(candidates, e)
		}
	}
	if len(deploys) == 0 {
		return nil
	}

	existing, err := a.existingNodeIDs(ctx, candidates)
	if err != nil {
		return err
	}

	// For each deploy, find anomalous events on other services within the window
	seen := make(map[string]bool)
	var edges []*models.Edge
	for _, deploy := range deploys {
		if !existing[deploy.ID] {
			continue
		}
		for _, event := range events {
			if event.Service == deploy.Service {
				continue
			}
			if event.Kind == models.EventKindDeploy {
				continue
			}
			if !isAnomaly(event) {
				continue
			}
			if !existing[event.ID] {
				continue
			}

			timeSinceDeploy := event.Timestamp.Sub(deploy.Timestamp)
			if timeSinceDeploy < 0 || timeSinceDeploy > window {
				continue
			}

			edgeID := fmt.Sprintf("dadj_%s_%s", deploy.ID, event.ID)
			if seen[edgeID] {
				continue
			}
			seen[edgeID] = true

			// Weight decays with time since deploy
			decay := 1.0 - float64(timeSinceDeploy)/float64(window)
			weight := math.Max(0.1, decay)

			edges = append(edges, &models.Edge{
				ID:         edgeID,
				FromNodeID: deploy.ID,
				ToNodeID:   event.ID,
				Type:       models.EdgeTypeDeploymentAdjacent,
				Weight:     weight,
				Attributes: map[string]interface{}{
					"deploy_service":   deploy.Service,
					"affected_service": event.Service,
					"seconds_after":    int(timeSinceDeploy.Seconds()),
				},
				CreatedAt: now,
			})
		}
	}
	return a.saveEdges(ctx, edges)
}

func (a *Analyzer) existingNodeIDs(ctx context.Context, events []*models.Event) (map[string]bool, error) {
	ids := make([]string, 0, len(events))
	for _, e := range events {
		if e != nil && e.ID != "" {
			ids = append(ids, e.ID)
		}
	}
	if len(ids) == 0 {
		return map[string]bool{}, nil
	}
	existing, err := a.graphStore.NodesExist(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("check existing graph nodes for correlation: %w", err)
	}
	return existing, nil
}

func (a *Analyzer) saveEdges(ctx context.Context, edges []*models.Edge) error {
	if len(edges) == 0 {
		return nil
	}
	if batchStore, ok := a.graphStore.(storage.BatchGraphWriteStore); ok {
		var err error
		for attempt := 1; attempt <= 3; attempt++ {
			if err = batchStore.SaveBatch(ctx, nil, edges); err == nil {
				return nil
			}
			if attempt == 3 {
				break
			}
			timer := time.NewTimer(time.Duration(attempt) * 10 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return errors.Join(ctx.Err(), err)
			case <-timer.C:
			}
		}
		return fmt.Errorf("save %d correlation edges after 3 attempts: %w", len(edges), err)
	}

	var persistenceErrors []error
	for _, edge := range edges {
		if err := a.saveEdge(ctx, edge); err != nil {
			persistenceErrors = append(persistenceErrors, err)
			if ctx.Err() != nil {
				return errors.Join(persistenceErrors...)
			}
		}
	}
	return errors.Join(persistenceErrors...)
}

func (a *Analyzer) saveEdge(ctx context.Context, edge *models.Edge) error {
	var err error
	for attempt := 1; attempt <= 3; attempt++ {
		if err = a.graphStore.SaveEdge(ctx, edge); err == nil {
			return nil
		}
		if attempt == 3 {
			break
		}
		timer := time.NewTimer(time.Duration(attempt) * 10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(ctx.Err(), err)
		case <-timer.C:
		}
	}
	return fmt.Errorf("save correlation edge %q after 3 attempts: %w", edge.ID, err)
}

// isAnomaly returns true if an event represents an anomalous condition.
func isAnomaly(event *models.Event) bool {
	if event.Kind == models.EventKindIncidentSignal {
		return true
	}

	// Check for error-level logs. The typed field is canonical; Raw is a
	// fallback for legacy events.
	if event.Kind == models.EventKindLog || event.Kind == models.EventKindLozaEvent {
		level := event.Level
		if level == "" {
			level, _ = event.Raw["level"].(string)
		}
		if level == "error" || level == "fatal" {
			return true
		}
	}

	// Check for anomalous metric values
	if event.Kind == models.EventKindMetric {
		if anomaly, ok := event.Raw["anomaly"].(bool); ok && anomaly {
			return true
		}
		// Check for threshold breaches
		if value, ok := event.Raw["value"].(float64); ok {
			if threshold, ok := event.Raw["threshold"].(float64); ok {
				if value > threshold {
					return true
				}
			}
		}
	}

	return false
}
