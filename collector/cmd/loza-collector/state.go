package main

import (
	"context"
	"math/rand"
	"strings"
	"time"

	processing "github.com/astraive/loza/collector/internal/processing"
)

// config returns a consistent snapshot of the runtime configuration.
// A SIGHUP reload swaps cfg concurrently with request handling, so callers
// must never read s.cfg directly. The returned value shares the config's
// backing slices/maps, which are treated as immutable after publication.
func (s *collectorState) config() collectorConfig {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

// setConfig atomically publishes a new runtime configuration snapshot.
func (s *collectorState) setConfig(cfg collectorConfig) {
	if cfg.privacyBlocklistSet == nil && len(cfg.privacyBlocklist) > 0 {
		cfg.privacyBlocklistSet = buildPrivacyBlocklistSet(cfg.privacyBlocklist)
	}
	s.cfgMu.Lock()
	s.cfg = cfg
	s.cfgMu.Unlock()
}

func (s *collectorState) isReady() bool {
	return s.ready.Load() && s.effectiveSinkHealthy() && s.effectiveSpoolHealthy() && s.effectiveDiskHealthy()
}

func (s *collectorState) effectiveSinkHealthy() bool {
	if s.sinkHealthy.Load() {
		return true
	}
	return s.metrics.sinkWriteErrors.Load() == 0
}

func (s *collectorState) effectiveSpoolHealthy() bool {
	cfg := s.config()
	if cfg.reliabilityMode != "spool" && cfg.reliabilityMode != "hybrid" {
		return true
	}
	if s.spoolHealthy.Load() {
		return true
	}
	return s.metrics.spoolBytes.Load() == 0
}

func (s *collectorState) effectiveDiskHealthy() bool {
	// diskHealthy is driven exclusively by disk-full signals (the OnDiskFull
	// callbacks and spool-write disk-full errors). A sink/DLQ write error is a
	// separate condition and must not be used to infer disk health: a disk-full
	// signal that does not also increment sinkWriteErrors would otherwise be
	// reported as healthy, keeping isReady() and the readiness metric green.
	return s.diskHealthy.Load()
}

func (s *collectorState) buildProcessorConfig() processing.Config {
	cfg := s.config()
	return processing.Config{
		DeliveryPolicy:          cfg.deliveryPolicy,
		ConcurrentFanout:        true,
		RetryEnabled:            cfg.retryEnabled,
		RetryMaxAttempts:        cfg.retryMaxAttempts,
		RetryInitialBackoff:     cfg.retryInitialBackoff,
		RetryMaxBackoff:         cfg.retryMaxBackoff,
		RetryJitter:             cfg.retryJitter,
		FallbackEnabled:         cfg.fallbackEnabled,
		FallbackOnPrimaryFail:   cfg.fallbackOnPrimaryFail,
		FallbackOnSecondaryFail: cfg.fallbackOnSecondaryFail,
		FallbackOnPolicyFail:    cfg.fallbackOnPolicyFail,
		DLQEnabled:              cfg.dlqEnabled,
		DLQPath:                 cfg.dlqPath,
		DLQOnPrimaryFail:        cfg.dlqOnPrimaryFail,
		DLQOnSecondaryFail:      cfg.dlqOnSecondaryFail,
		DLQOnFallbackFail:       cfg.dlqOnFallbackFail,
		DLQOnPolicyFail:         cfg.dlqOnPolicyFail,
		DedupeEnabled:           s.dedupeEnabled(),
		DedupeKey:               cfg.dedupeKey,
		DedupeWindow:            cfg.dedupeWindow,
		DedupeLeaseTTL:          cfg.dedupeLeaseTTL,
		DedupeBackend:           cfg.dedupeBackend,
		DedupeRedisAddr:         cfg.dedupeRedisAddr,
		DedupeRedisPassword:     cfg.dedupeRedisPassword,
		DedupeRedisDB:           cfg.dedupeRedisDB,
		DedupeRedisPrefix:       cfg.dedupeRedisPrefix,
		OnDiskFull: func() {
			s.diskHealthy.Store(false)
		},
		OnDLQWriteFail: func(n int64) {
			s.metrics.sinkWriteErrors.Add(n)
		},
		OnSchemaWarn: func(err error) {
			logJSON("warn", "schema_validation_warning", map[string]any{"error": err.Error()})
		},
		Schema: processing.SchemaConfig{
			Mode:           schemaModeForProcessor(s),
			SchemaVersion:  cfg.schemaSchemaVersion,
			EventVersion:   cfg.schemaEventVersion,
			QuarantinePath: cfg.schemaQuarantinePath,
			Registry:       s.convertSchemaRegistry(),
		},
		Privacy: processing.PrivacyConfig{
			Mode:       cfg.privacyMode,
			Blocklist:  append([]string(nil), cfg.privacyBlocklist...),
			Allowlist:  append([]string(nil), cfg.privacyAllowlist...),
			SecretScan: cfg.secretScan,
		},
		LogFunc: func(level string, message string, fields map[string]any) {
			logJSON(level, message, fields)
		},
	}
}

func (s *collectorState) newProcessorLocked() (*processing.Processor, error) {
	if s.rng == nil {
		s.rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	dedupeStore, err := s.sharedDedupeStore()
	if err != nil {
		return nil, err
	}
	procCfg := s.buildProcessorConfig()
	procCfg.DedupeStore = dedupeStore
	return processing.New(procCfg, s.ingestSink, s.secondarySinks, s.fallbackSink, s.rng)
}

func (s *collectorState) ensureProcessor() error {
	s.processorMu.RLock()
	if s.processorClosed {
		s.processorMu.RUnlock()
		return errProcessorClosed
	}
	if s.processor != nil {
		s.processorMu.RUnlock()
		return nil
	}
	s.processorMu.RUnlock()

	s.processorMu.Lock()
	defer s.processorMu.Unlock()
	if s.processorClosed {
		return errProcessorClosed
	}
	if s.processor != nil {
		return nil
	}
	processor, err := s.newProcessorLocked()
	if err != nil {
		return err
	}
	s.processor = processor
	return nil
}

// processWithProcessor processes a single event under a shared processorMu read
// lock on the steady-state path. If the processor has not yet been initialized
// (or was cleared by a concurrent reload or schema publish), it initializes the
// processor and retries until either processing runs or teardown marks the
// processor closed.
func (s *collectorState) processWithProcessor(ctx context.Context, raw []byte) (processing.Result, error) {
	for {
		result, ok, err := s.tryProcessWithProcessor(ctx, raw)
		if err != nil {
			return processing.Result{}, err
		}
		if ok {
			return result, nil
		}
		if err := s.ensureProcessor(); err != nil {
			return processing.Result{}, err
		}
	}
}

func (s *collectorState) tryProcessWithProcessor(ctx context.Context, raw []byte) (processing.Result, bool, error) {
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed {
		return processing.Result{}, false, errProcessorClosed
	}
	if s.processor == nil {
		return processing.Result{}, false, nil
	}
	return s.processor.Process(ctx, raw), true, nil
}

// processParsedWithProcessor processes a pre-decoded event under a shared
// processorMu read lock on the steady-state path, retrying initialization if
// the processor was cleared by a concurrent reload or schema publish.
func (s *collectorState) processParsedWithProcessor(ctx context.Context, ev *processing.ParsedEvent) (processing.Result, error) {
	for {
		result, ok, err := s.tryProcessParsedWithProcessor(ctx, ev)
		if err != nil {
			return processing.Result{}, err
		}
		if ok {
			return result, nil
		}
		if err := s.ensureProcessor(); err != nil {
			return processing.Result{}, err
		}
	}
}

func (s *collectorState) tryProcessParsedWithProcessor(ctx context.Context, ev *processing.ParsedEvent) (processing.Result, bool, error) {
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed {
		return processing.Result{}, false, errProcessorClosed
	}
	if s.processor == nil {
		return processing.Result{}, false, nil
	}
	return s.processor.ProcessParsed(ctx, ev), true, nil
}

// processBatchWithProcessor processes a batch of events under a shared
// processorMu read lock on the steady-state path, initializing the processor if
// needed and stopping cleanly if teardown has closed it.
func (s *collectorState) processBatchWithProcessor(ctx context.Context, raws [][]byte) ([]processing.Result, error) {
	if len(raws) == 0 {
		return nil, nil
	}
	for {
		results, ok, err := s.tryProcessBatchWithProcessor(ctx, raws)
		if err != nil {
			return nil, err
		}
		if ok {
			return results, nil
		}
		if err := s.ensureProcessor(); err != nil {
			return nil, err
		}
	}
}

func (s *collectorState) tryProcessBatchWithProcessor(ctx context.Context, raws [][]byte) ([]processing.Result, bool, error) {
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed {
		return nil, false, errProcessorClosed
	}
	if s.processor == nil {
		return nil, false, nil
	}
	return s.processor.ProcessBatch(ctx, raws), true, nil
}

// processParsedBatchWithProcessor processes a batch of pre-decoded events under
// a shared processorMu read lock on the steady-state path, initializing the
// processor if needed and stopping cleanly if teardown has closed it.
func (s *collectorState) processParsedBatchWithProcessor(ctx context.Context, events []*processing.ParsedEvent) ([]processing.Result, error) {
	if len(events) == 0 {
		return nil, nil
	}
	for {
		results, ok, err := s.tryProcessParsedBatchWithProcessor(ctx, events)
		if err != nil {
			return nil, err
		}
		if ok {
			return results, nil
		}
		if err := s.ensureProcessor(); err != nil {
			return nil, err
		}
	}
}

func (s *collectorState) tryProcessParsedBatchWithProcessor(ctx context.Context, events []*processing.ParsedEvent) ([]processing.Result, bool, error) {
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed {
		return nil, false, errProcessorClosed
	}
	if s.processor == nil {
		return nil, false, nil
	}
	return s.processor.ProcessParsedBatch(ctx, events), true, nil
}

func schemaModeForProcessor(s *collectorState) string {
	if !s.schemaValidationEnabled() {
		return "off"
	}
	return s.config().schemaMode
}

func (s *collectorState) convertSchemaRegistry() []processing.SchemaRegistryEntry {
	// Take a locked snapshot: ensureProcessor can call this while other HTTP
	// handlers are publishing schema updates. schemaRegistrySnapshot also
	// reads via config(), so a concurrent SIGHUP reload cannot tear the read.
	registry := s.schemaRegistrySnapshot()
	if len(registry) == 0 {
		return nil
	}
	out := make([]processing.SchemaRegistryEntry, len(registry))
	for i, e := range registry {
		out[i] = processing.SchemaRegistryEntry{
			SchemaVersion:  e.SchemaVersion,
			EventVersion:   e.EventVersion,
			RequiredFields: e.RequiredFields,
		}
	}
	return out
}

func (s *collectorState) getDedupeCache() *processing.MemoryDedupeCache {
	s.dedupeCacheOnce.Do(func() {
		if s.dedupeCache == nil {
			s.dedupeCache = processing.NewMemoryDedupeCache(processing.DefaultMaxDedupeEntries)
		}
	})
	return s.dedupeCache
}

// sharedDedupeStore returns the single DedupeStore instance shared between
// collectorState ingest handlers and Processor.
func (s *collectorState) sharedDedupeStore() (processing.DedupeStore, error) {
	s.dedupeStoreMu.Lock()
	defer s.dedupeStoreMu.Unlock()
	if s.dedupeStore != nil {
		return s.dedupeStore, nil
	}
	cfg := s.config()
	if s.dedupeEnabled() && strings.EqualFold(strings.TrimSpace(cfg.dedupeBackend), "redis") {
		store, err := newRedisDedupeStore(cfg)
		if err != nil {
			return nil, err
		}
		s.dedupeStore = store
		return s.dedupeStore, nil
	}
	return s.getDedupeCache(), nil
}

func (s *collectorState) reserveDedupe(ctx context.Context, value string) (processing.DedupeStatus, string, error) {
	if strings.TrimSpace(value) == "" {
		return processing.DedupeReserved, "", nil
	}
	store, err := s.sharedDedupeStore()
	if err != nil {
		return processing.DedupeReserved, "", err
	}
	cfg := s.config()
	if ctx == nil {
		ctx = context.Background()
	}
	dedupeCtx, cancel := context.WithTimeout(ctx, processing.DefaultRedisDedupeTimeout)
	defer cancel()
	token := processing.NewDedupeToken()
	status, err := store.Reserve(dedupeCtx, value, token, cfg.dedupeWindow, cfg.dedupeLeaseTTL)
	if err != nil {
		return processing.DedupeReserved, "", err
	}
	if status != processing.DedupeReserved {
		return status, "", nil
	}
	return processing.DedupeReserved, token, nil
}

func (s *collectorState) commitDedupe(ctx context.Context, value, token string) {
	if strings.TrimSpace(value) == "" || token == "" {
		return
	}
	store, err := s.sharedDedupeStore()
	if err != nil {
		logJSON("warn", "collector_dedupe_commit_failed", map[string]any{"error": err.Error()})
		return
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	dedupeCtx, cancel := context.WithTimeout(baseCtx, processing.DefaultRedisDedupeTimeout)
	defer cancel()
	if err := store.Commit(dedupeCtx, value, token, s.config().dedupeWindow); err != nil {
		logJSON("warn", "collector_dedupe_commit_failed", map[string]any{"error": err.Error()})
	}
}

func (s *collectorState) releaseDedupe(ctx context.Context, value, token string) {
	if strings.TrimSpace(value) == "" || token == "" {
		return
	}
	store, err := s.sharedDedupeStore()
	if err != nil {
		logJSON("warn", "collector_dedupe_release_failed", map[string]any{"error": err.Error()})
		return
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	dedupeCtx, cancel := context.WithTimeout(baseCtx, processing.DefaultRedisDedupeTimeout)
	defer cancel()
	if err := store.Release(dedupeCtx, value, token); err != nil {
		logJSON("warn", "collector_dedupe_release_failed", map[string]any{"error": err.Error()})
	}
}

func (s *collectorState) isDuplicate(value string) (bool, error) {
	if strings.TrimSpace(value) == "" {
		return false, nil
	}
	window := s.config().dedupeWindow
	if s.dedupeStore != nil {
		dedupeCtx, cancel := context.WithTimeout(context.Background(), processing.DefaultRedisDedupeTimeout)
		defer cancel()
		token := processing.NewDedupeToken()
		status, err := s.dedupeStore.Reserve(dedupeCtx, value, token, window, s.config().dedupeLeaseTTL)
		if err != nil {
			return false, err
		}
		if status == processing.DedupeReserved {
			if err := s.dedupeStore.Commit(dedupeCtx, value, token, window); err != nil {
				return false, err
			}
			return false, nil
		}
		return true, nil
	}
	return s.getDedupeCache().SeenBefore(value, window), nil
}
