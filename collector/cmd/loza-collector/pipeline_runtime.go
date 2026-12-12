package main

import (
	"strings"
)

func (c *collectorConfig) processorEnabled(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return false
	}
	for _, candidate := range c.processorRegistry {
		if strings.EqualFold(strings.TrimSpace(candidate), name) {
			return true
		}
	}
	return false
}

func (c *collectorConfig) schemaValidationEnabled() bool {
	return c.processorEnabled("validate")
}

func (c *collectorConfig) redactionEnabled() bool {
	return c.processorEnabled("redact")
}

func (c *collectorConfig) identityEnabled() bool {
	return c.processorEnabled("identity") || c.processorEnabled("tenant_resolve") || c.processorEnabled("enrich")
}

func (c *collectorConfig) isDedupeEnabled() bool {
	return c.dedupeEnabled && c.processorEnabled("dedupe")
}

func (c *collectorConfig) limitsEnabled() bool {
	return c.processorEnabled("size_limit") || c.processorEnabled("cardinality_limit")
}

func (s *collectorState) processorEnabled(name string) bool {
	return s.config().processorEnabled(name)
}

func (s *collectorState) schemaValidationEnabled() bool {
	return s.config().schemaValidationEnabled()
}

func (s *collectorState) redactionEnabled() bool {
	return s.config().redactionEnabled()
}

func (s *collectorState) identityEnabled() bool {
	return s.config().identityEnabled()
}

func (s *collectorState) dedupeEnabled() bool {
	return s.config().isDedupeEnabled()
}

func (s *collectorState) limitsEnabled() bool {
	return s.config().limitsEnabled()
}

func (s *collectorState) acquireIngestCapacity(eventCount int, totalBytes int64) (*governanceError, func()) {
	return s.acquireIngestCapacityWithConfig(s.config(), eventCount, totalBytes)
}

func (s *collectorState) acquireIngestCapacityWithConfig(cfg *collectorConfig, eventCount int, totalBytes int64) (*governanceError, func()) {
	// The limits.* values are independent, explicitly configured settings. Enforce
	// them whenever they are configured (> 0), regardless of whether the
	// memory_limiter processor is listed in components.processors.
	//
	// Check and reserve the inflight capacity under one lock; otherwise two
	// concurrent ingests can both observe a free slot and both reserve it.
	s.inflightMu.Lock()
	defer s.inflightMu.Unlock()

	if cfg.maxInflightRequests > 0 && s.metrics.inflightRequests.Load() >= int64(cfg.maxInflightRequests) {
		return &governanceError{
			Code:      "backpressure",
			Message:   "collector max_inflight_requests exceeded",
			Retryable: true,
		}, nil
	}
	if cfg.maxInflightEvents > 0 && s.metrics.inflightEvents.Load()+int64(eventCount) > int64(cfg.maxInflightEvents) {
		return &governanceError{
			Code:      "backpressure",
			Message:   "collector max_inflight_events exceeded",
			Retryable: true,
		}, nil
	}
	if cfg.maxQueueBytes > 0 && s.metrics.queueBytes.Load()+totalBytes > cfg.maxQueueBytes {
		return &governanceError{
			Code:      "queue_full",
			Message:   "collector max_queue_bytes exceeded",
			Retryable: true,
		}, nil
	}

	s.metrics.inflightRequests.Add(1)
	s.metrics.inflightEvents.Add(int64(eventCount))
	return nil, func() {
		s.metrics.inflightRequests.Add(-1)
		s.metrics.inflightEvents.Add(-int64(eventCount))
	}
}
