package alerts

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/rs/zerolog/log"
)

type SchedulerState string

const (
	SchedulerStateIdle    SchedulerState = "idle"
	SchedulerStateRunning SchedulerState = "running"
	SchedulerStateStopped SchedulerState = "stopped"
)

// Scheduler runs enabled alert monitors on their configured intervals with
// bounded concurrency so alerting never starves Collector ingest or queries.
type Scheduler struct {
	cfg       config.AlertsConfig
	store     storage.AlertStore
	evaluator *Evaluator
	state     atomic.Value
	inFlight  sync.Map
}

func NewScheduler(cfg config.AlertsConfig, store storage.AlertStore, evaluator *Evaluator) *Scheduler {
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 5 * time.Second
	}
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 4
	}
	s := &Scheduler{
		cfg:       cfg,
		store:     store,
		evaluator: evaluator,
	}
	s.state.Store(SchedulerStateIdle)
	return s
}

func (s *Scheduler) Enabled() bool {
	return s != nil && s.cfg.Enabled && s.store != nil && s.evaluator != nil
}

func (s *Scheduler) State() SchedulerState {
	if v := s.state.Load(); v != nil {
		if st, ok := v.(SchedulerState); ok {
			return st
		}
	}
	return SchedulerStateIdle
}

// Run ticks until ctx is cancelled, evaluating due monitors with bounded concurrency.
func (s *Scheduler) Run(ctx context.Context) {
	if !s.Enabled() {
		s.state.Store(SchedulerStateStopped)
		return
	}
	s.state.Store(SchedulerStateRunning)
	defer s.state.Store(SchedulerStateStopped)

	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()

	// Run an initial pass shortly after startup.
	s.RunOnce(ctx, time.Now().UTC())

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.RunOnce(ctx, now.UTC())
		}
	}
}

// RunOnce evaluates all enabled monitors that are due at `now`, respecting MaxConcurrency.
func (s *Scheduler) RunOnce(ctx context.Context, now time.Time) {
	if !s.Enabled() {
		return
	}
	monitors, err := s.store.ListMonitors(ctx)
	if err != nil {
		log.Warn().Err(err).Msg("alert scheduler failed to list monitors")
		return
	}

	due := make([]*models.AlertMonitor, 0, len(monitors))
	for _, m := range monitors {
		if m == nil || !m.Enabled {
			continue
		}
		interval := time.Duration(m.IntervalSeconds) * time.Second
		if interval <= 0 {
			interval = 60 * time.Second
		}
		if m.LastEvaluatedAt != nil && now.Sub(*m.LastEvaluatedAt) < interval {
			continue
		}
		due = append(due, m)
	}
	if len(due) == 0 {
		return
	}

	sem := make(chan struct{}, s.cfg.MaxConcurrency)
	var wg sync.WaitGroup
	for _, monitor := range due {
		if ctx.Err() != nil {
			break
		}
		if _, alreadyRunning := s.inFlight.LoadOrStore(monitor.ID, struct{}{}); alreadyRunning {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(m *models.AlertMonitor) {
			defer wg.Done()
			defer func() { <-sem }()
			defer s.inFlight.Delete(m.ID)
			s.evaluator.EvaluateMonitor(ctx, m, now, false)
		}(monitor)
	}
	wg.Wait()
}
