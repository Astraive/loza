package main

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/astraive/loza/collector/internal/fanout"
	processing "github.com/astraive/loza/collector/internal/processing"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
)

func workerFanoutRuntimeConfig(cfg workerConfig) fanout.RuntimeConfig {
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
	}
}

func createFanoutSinks(cfg workerConfig) ([]processing.NamedSink, *processing.NamedSink, []*sql.DB, error) {
	return createFanoutSinksWithFactories(cfg, fanout.DefaultFactories())
}

func createFanoutSinksWithFactories(cfg workerConfig, factories fanout.Factories) ([]processing.NamedSink, *processing.NamedSink, []*sql.DB, error) {
	return fanout.CreateSinks(workerFanoutRuntimeConfig(cfg), factories)
}

var workerBaselineEventIndexColumns = []string{"timestamp", "service", "event_id"}

func buildWorkerDuckDBSinkConfig(db *sql.DB, cfg workerConfig, table, rawColumn string, storeRaw bool) duckdb.Config {
	return duckdb.Config{
		DB:              db,
		Driver:          cfg.duckDBDriver,
		Table:           table,
		StoreRaw:        storeRaw,
		RawColumn:       rawColumn,
		Schema:          cfg.duckDBSchema,
		BatchSize:       cfg.duckDBBatchSize,
		FlushInterval:   cfg.duckDBFlushInterval,
		WriterLoop:      cfg.duckDBWriterLoop,
		WriterQueueSize: cfg.duckDBWriterQueueSize,
		UseAppender:     cfg.duckDBUseAppender,
		WriteTimeout:    cfg.duckDBWriteTimeout,
		RetryAttempts:   cfg.duckDBRetryAttempts,
		RetryBackoff:    cfg.duckDBRetryBackoff,
		EncryptRaw:      true,
		EncryptKey:      cfg.storageEncryptionKey,
	}
}

func ensureSchema(db *sql.DB, cfg workerConfig) error {
	sortedCols := duckdb.SortedSchemaColumns(cfg.duckDBSchema)
	columns := make([]string, 0, len(sortedCols)+1)
	for _, col := range sortedCols {
		path := cfg.duckDBSchema[col]
		colIdent, err := quoteWorkerSQLIdent(col)
		if err != nil {
			return err
		}
		if typ, ok := cfg.duckDBColumnTypes[path]; ok {
			typ, err = validateWorkerSQLType(typ)
			if err != nil {
				return err
			}
			columns = append(columns, fmt.Sprintf("%s %s", colIdent, typ))
		} else {
			columns = append(columns, fmt.Sprintf("%s TEXT", colIdent))
		}
	}
	if cfg.duckDBStoreRaw {
		rawIdent, err := quoteWorkerSQLIdent(cfg.duckDBRawColumn)
		if err != nil {
			return err
		}
		columns = append(columns, fmt.Sprintf("%s TEXT", rawIdent))
	}
	tableIdent, err := quoteWorkerSQLTableName(cfg.duckDBTable)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", tableIdent, strings.Join(columns, ", "))
	if _, err := db.Exec(query); err != nil {
		return err
	}

	tablePrefix := strings.ReplaceAll(strings.TrimSpace(cfg.duckDBTable), ".", "_")
	for _, col := range workerBaselineEventIndexColumns {
		if _, ok := cfg.duckDBSchema[col]; !ok {
			continue
		}
		idxIdent, err := quoteWorkerSQLIdent("idx_" + tablePrefix + "_" + col)
		if err != nil {
			return err
		}
		colIdent, err := quoteWorkerSQLIdent(col)
		if err != nil {
			return err
		}
		idxQuery := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s)", idxIdent, tableIdent, colIdent)
		if _, err := db.Exec(idxQuery); err != nil {
			return err
		}
	}
	return nil
}

func quoteWorkerSQLIdent(ident string) (string, error) {
	ident = strings.TrimSpace(ident)
	if ident == "" {
		return "", fmt.Errorf("sql identifier cannot be empty")
	}
	if !workerConfigIdentPattern.MatchString(ident) {
		return "", fmt.Errorf("invalid sql identifier %q", ident)
	}
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`, nil
}

// quoteWorkerSQLTableName quotes a (possibly qualified) table name by quoting
// each dot-separated part individually. This mirrors the DuckDB sink's
// quoteTableName so that names accepted by validWorkerTableName do not fail
// when ensureSchema creates the table at startup. Column identifiers still use
// quoteWorkerSQLIdent, which correctly rejects qualification.
func quoteWorkerSQLTableName(table string) (string, error) {
	table = strings.TrimSpace(table)
	if table == "" {
		return "", fmt.Errorf("sql table name cannot be empty")
	}
	parts := strings.Split(table, ".")
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		ident, err := quoteWorkerSQLIdent(part)
		if err != nil {
			return "", fmt.Errorf("invalid sql table name %q: %w", table, err)
		}
		quoted = append(quoted, ident)
	}
	return strings.Join(quoted, "."), nil
}

func validateWorkerSQLType(typ string) (string, error) {
	typ = strings.TrimSpace(typ)
	if typ == "" {
		return "", fmt.Errorf("sql type cannot be empty")
	}
	for _, forbidden := range []string{";", "--", "/*", "*/"} {
		if strings.Contains(typ, forbidden) {
			return "", fmt.Errorf("invalid sql type %q", typ)
		}
	}
	for _, r := range typ {
		if !(r >= 'A' && r <= 'Z') && !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9') &&
			r != '_' && r != ' ' && r != '(' && r != ')' && r != ',' {
			return "", fmt.Errorf("invalid sql type %q", typ)
		}
	}
	return typ, nil
}
