package main

import (
	"database/sql"

	"github.com/astraive/loza/collector/internal/fanout"
	processing "github.com/astraive/loza/collector/internal/processing"
)

const (
	deliveryPolicyBestEffort     = "best_effort"
	deliveryPolicyRequirePrimary = "require_primary"
	deliveryPolicyRequireAll     = "require_all"
)

type namedSink = processing.NamedSink

func collectorFanoutRuntimeConfig(cfg collectorConfig) fanout.RuntimeConfig {
	return fanout.RuntimeConfig{
		StorageEncryptionKey:  cfg.storageEncryptionKey,
		DuckDBDriver:          cfg.duckDBDriver,
		DuckDBTable:           cfg.duckDBTable,
		DuckDBRawColumn:       cfg.duckDBRawColumn,
		DuckDBStoreRaw:        cfg.duckDBStoreRaw,
		DuckDBMaxOpenConns:    cfg.duckDBMaxOpenConns,
		DuckDBMaxIdleConns:    cfg.duckDBMaxIdleConns,
		DuckDBSchema:          cfg.duckDBSchema,
		DuckDBBatchSize:       cfg.duckDBBatchSize,
		DuckDBFlushInterval:   cfg.duckDBFlushInterval,
		DuckDBWriterLoop:      cfg.duckDBWriterLoop,
		DuckDBWriterQueueSize: cfg.duckDBWriterQueueSize,
		DuckDBUseAppender:     cfg.duckDBUseAppender,
		DuckDBWriteTimeout:    cfg.duckDBWriteTimeout,
		DuckDBRetryAttempts:   cfg.duckDBRetryAttempts,
		DuckDBRetryBackoff:    cfg.duckDBRetryBackoff,
		Outputs:               cfg.fanoutOutputs,
		EnsureSchema: func(db *sql.DB, table, rawColumn string, storeRaw bool) error {
			schemaCfg := cfg
			schemaCfg.duckDBTable = table
			schemaCfg.duckDBRawColumn = rawColumn
			schemaCfg.duckDBStoreRaw = storeRaw
			return ensureSchema(db, schemaCfg)
		},
		ResolveConnection: func(output *fanout.Output) error {
			return applyFanoutConnection(output, cfg)
		},
	}
}

func createFanoutSinks(cfg collectorConfig) ([]namedSink, *namedSink, []*sql.DB, error) {
	return createFanoutSinksWithFactories(cfg, fanout.DefaultFactories())
}

func createFanoutSinksWithFactories(cfg collectorConfig, factories fanout.Factories) ([]namedSink, *namedSink, []*sql.DB, error) {
	return fanout.CreateSinks(collectorFanoutRuntimeConfig(cfg), factories)
}

func (s *collectorState) sinksForShutdown() []namedSink {
	secondary := s.secondarySinks
	if s.hybridQueueSink != nil {
		secondary = make([]namedSink, 0, len(s.secondarySinks)+1)
		secondary = append(secondary, namedSink{Name: "hybrid_queue", Sink: s.hybridQueueSink})
		secondary = append(secondary, s.secondarySinks...)
	}
	return fanout.SinksForShutdown(s.ingestSink, secondary, s.fallbackSink)
}
