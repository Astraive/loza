package collectorsync

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/astraive/loza/cortex/internal/collectorbridge"
	"github.com/astraive/loza/cortex/internal/config"
	cortexmetrics "github.com/astraive/loza/cortex/internal/metrics"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/rs/zerolog/log"
)

type BatchProcessor interface {
	ProcessBatch(ctx context.Context, events []*models.Event) error
}

type cursorState struct {
	mu     sync.RWMutex
	cursor collectorbridge.Cursor
}

func (s *cursorState) Current() collectorbridge.Cursor {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cursor
}

func (s *cursorState) Update(cur collectorbridge.Cursor) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cursor = cur
}

func RunSourceOfTruthSync(ctx context.Context, cfg config.CollectorConfig, proc BatchProcessor) {
	client := collectorbridge.NewClient(cfg)
	cursor, err := client.LoadCursor()
	if err != nil {
		if errors.Is(err, collectorbridge.ErrCursorRecovered) {
			log.Error().Err(err).Str("cursor_path", cfg.CursorPath).Msg("Collector cursor was corrupt; recovered from backup")
		} else {
			log.Error().Err(err).Str("cursor_path", cfg.CursorPath).Msg("Collector cursor is unreadable; source-of-truth sync halted")
			return
		}
	}
	state := &cursorState{cursor: cursor}

	for {
		if ctx.Err() != nil {
			return
		}

		if err := runPollCatchup(ctx, cfg, client, proc, state); err != nil {
			if ctx.Err() != nil {
				return
			}
			cortexmetrics.CollectorBridgeReconnects.WithLabelValues(normalizedTailTransport(cfg), "poll_error").Inc()
			log.Warn().Err(err).Str("collector_url", cfg.URL).Msg("Collector catch-up poll failed")
			if !sleepWithContext(ctx, normalizedReconnectBackoff(cfg)) {
				return
			}
			continue
		}

		if !cfg.TailEnabled {
			if !sleepWithContext(ctx, normalizedPollInterval(cfg)) {
				return
			}
			continue
		}

		err := runTailSession(ctx, cfg, client, proc, state)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			cortexmetrics.CollectorBridgeReconnects.WithLabelValues(normalizedTailTransport(cfg), "tail_error").Inc()
			log.Warn().Err(err).Str("collector_url", cfg.URL).Msg("Collector tail stream interrupted; reverting to poll catch-up")
		} else {
			cortexmetrics.CollectorBridgeReconnects.WithLabelValues(normalizedTailTransport(cfg), "tail_closed").Inc()
			log.Warn().Str("collector_url", cfg.URL).Msg("Collector tail stream closed; reverting to poll catch-up")
		}
		if !sleepWithContext(ctx, normalizedReconnectBackoff(cfg)) {
			return
		}
	}
}

func runPollCatchup(ctx context.Context, cfg config.CollectorConfig, client *collectorbridge.Client, proc BatchProcessor, state *cursorState) error {
	limit := cfg.BatchSize
	if limit <= 0 {
		limit = 1000
	}

	for {
		current := state.Current()
		events, next, err := client.FetchEventsSince(ctx, current, limit)
		if err != nil {
			return err
		}
		events = filterEventsAfterCursor(events, current)
		if len(events) == 0 {
			return nil
		}
		if err := flushBatch(ctx, client, proc, state, events); err != nil {
			return err
		}
		if sameCursor(next, current) || len(events) < limit {
			return nil
		}
	}
}

func runTailSession(ctx context.Context, cfg config.CollectorConfig, client *collectorbridge.Client, proc BatchProcessor, state *cursorState) error {
	batchSize := normalizedTailBatchSize(cfg)
	flushInterval := normalizedTailFlushInterval(cfg)
	bufferSize := normalizedTailBufferSize(cfg)

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	eventsCh := make(chan *models.Event, bufferSize)
	errCh := make(chan error, 1)

	go func() {
		errCh <- client.StreamTail(streamCtx, func(event *models.Event) error {
			if !isEventAfterCursor(event, state.Current()) {
				return nil
			}
			select {
			case eventsCh <- event:
				return nil
			default:
				cortexmetrics.CollectorBridgeBackpressure.Inc()
			}
			select {
			case eventsCh <- event:
				return nil
			case <-streamCtx.Done():
				return streamCtx.Err()
			}
		})
	}()

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	var batch []*models.Event
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event := <-eventsCh:
			if event == nil {
				continue
			}
			batch = append(batch, event)
			if len(batch) >= batchSize {
				if err := flushBatch(ctx, client, proc, state, batch); err != nil {
					return err
				}
				batch = nil
			}
		case <-ticker.C:
			if len(batch) == 0 {
				continue
			}
			if err := flushBatch(ctx, client, proc, state, batch); err != nil {
				return err
			}
			batch = nil
		case err := <-errCh:
			if len(batch) > 0 {
				if flushErr := flushBatch(ctx, client, proc, state, batch); flushErr != nil {
					return flushErr
				}
			}
			if err == nil {
				return fmt.Errorf("collector tail stream closed")
			}
			return err
		}
	}
}

func flushBatch(ctx context.Context, client *collectorbridge.Client, proc BatchProcessor, state *cursorState, events []*models.Event) error {
	ordered := sortAndDedupeEvents(events, state.Current())
	if len(ordered) == 0 {
		return nil
	}
	cortexmetrics.CollectorBridgeBatchSize.Observe(float64(len(ordered)))
	if err := proc.ProcessBatch(ctx, ordered); err != nil {
		cortexmetrics.CollectorBridgeFlushes.WithLabelValues("error").Inc()
		return err
	}
	next := cursorForEvents(ordered)
	if err := client.SaveCursor(next); err != nil {
		cortexmetrics.CollectorBridgeFlushes.WithLabelValues("cursor_error").Inc()
		return fmt.Errorf("save collector cursor: %w", err)
	}
	state.Update(next)
	cortexmetrics.CollectorBridgeFlushes.WithLabelValues("success").Inc()
	if !next.Timestamp.IsZero() {
		cortexmetrics.CollectorBridgeLagSeconds.Set(time.Since(next.Timestamp).Seconds())
	}
	return nil
}

func filterEventsAfterCursor(events []*models.Event, cursor collectorbridge.Cursor) []*models.Event {
	filtered := make([]*models.Event, 0, len(events))
	for _, event := range events {
		if isEventAfterCursor(event, cursor) {
			filtered = append(filtered, event)
		}
	}
	return filtered
}

// eventIdentityKey returns a stable key that captures the full identity of an
// event. Deduplicating on event.ID alone is unsafe: distinct events can reuse an
// ID (or share an empty ID and timestamp), and collapsing them silently drops
// data. Hashing the whole event keeps genuinely distinct events while still
// collapsing exact duplicates delivered more than once.
func eventIdentityKey(event *models.Event) string {
	payload, err := json.Marshal(event)
	if err != nil {
		// Well-formed events always marshal (all maps use string keys), but fall
		// back to a composite of the available identity fields just in case.
		return "raw:" + event.ID + "|" + event.EventID + "|" +
			event.Timestamp.UTC().Format(time.RFC3339Nano) + "|" +
			event.Service + "|" + event.Event
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func sortAndDedupeEvents(events []*models.Event, cursor collectorbridge.Cursor) []*models.Event {
	filtered := filterEventsAfterCursor(events, cursor)
	if len(filtered) <= 1 {
		return filtered
	}
	slices.SortFunc(filtered, func(a, b *models.Event) int {
		if c := a.Timestamp.Compare(b.Timestamp); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	type keyedEvent struct {
		event *models.Event
		key   string
	}

	writeIdx := 0
	for i := 0; i < len(filtered); {
		j := i + 1
		for j < len(filtered) && filtered[j].Timestamp.Equal(filtered[i].Timestamp) && filtered[j].ID == filtered[i].ID {
			j++
		}
		if j == i+1 {
			filtered[writeIdx] = filtered[i]
			writeIdx++
			i = j
			continue
		}

		// Distinct events may share both a timestamp and an ID; hash only the
		// colliding run so ordering (and thus the cursor) is deterministic and
		// exact duplicates collapse without hashing unique events.
		run := make([]keyedEvent, j-i)
		for k := i; k < j; k++ {
			run[k-i] = keyedEvent{
				event: filtered[k],
				key:   eventIdentityKey(filtered[k]),
			}
		}
		slices.SortFunc(run, func(a, b keyedEvent) int {
			return cmp.Compare(a.key, b.key)
		})
		for k, item := range run {
			if k > 0 && item.key == run[k-1].key {
				continue
			}
			filtered[writeIdx] = item.event
			writeIdx++
		}
		i = j
	}
	for k := writeIdx; k < len(filtered); k++ {
		filtered[k] = nil
	}
	return filtered[:writeIdx]
}

func cursorForEvents(events []*models.Event) collectorbridge.Cursor {
	var current collectorbridge.Cursor
	for _, event := range events {
		if event == nil {
			continue
		}
		candidate := collectorbridge.Cursor{Timestamp: event.Timestamp, EventID: event.ID}
		if cursorLess(current, candidate) {
			current = candidate
		}
	}
	return current
}

func isEventAfterCursor(event *models.Event, cursor collectorbridge.Cursor) bool {
	if event == nil {
		return false
	}
	candidate := collectorbridge.Cursor{Timestamp: event.Timestamp, EventID: event.ID}
	return cursorLess(cursor, candidate)
}

func cursorLess(a, b collectorbridge.Cursor) bool {
	if a.Timestamp.IsZero() {
		if b.Timestamp.IsZero() {
			return a.EventID < b.EventID
		}
		return true
	}
	if b.Timestamp.IsZero() {
		return false
	}
	if a.Timestamp.Before(b.Timestamp) {
		return true
	}
	if a.Timestamp.After(b.Timestamp) {
		return false
	}
	return a.EventID < b.EventID
}

func sameCursor(a, b collectorbridge.Cursor) bool {
	return a.Timestamp.Equal(b.Timestamp) && a.EventID == b.EventID
}

func normalizedPollInterval(cfg config.CollectorConfig) time.Duration {
	if cfg.PollInterval > 0 {
		return cfg.PollInterval
	}
	return 30 * time.Second
}

func normalizedTailBufferSize(cfg config.CollectorConfig) int {
	if cfg.TailBufferSize > 0 {
		return cfg.TailBufferSize
	}
	return 1
}

func normalizedTailBatchSize(cfg config.CollectorConfig) int {
	if cfg.TailBatchSize > 0 {
		return cfg.TailBatchSize
	}
	if cfg.BatchSize > 0 {
		return cfg.BatchSize
	}
	return 1
}

func normalizedTailFlushInterval(cfg config.CollectorConfig) time.Duration {
	if cfg.TailFlushInterval > 0 {
		return cfg.TailFlushInterval
	}
	return 500 * time.Millisecond
}

func normalizedReconnectBackoff(cfg config.CollectorConfig) time.Duration {
	if cfg.TailReconnectBackoff > 0 {
		return cfg.TailReconnectBackoff
	}
	return 2 * time.Second
}

func normalizedTailTransport(cfg config.CollectorConfig) string {
	if cfg.TailTransport == "websocket" {
		return "websocket"
	}
	return "http"
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
