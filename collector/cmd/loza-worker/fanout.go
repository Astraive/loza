package main

import (
	"database/sql"
	"fmt"
	"sort"
	"strings"

	"github.com/astraive/loza/collector/internal/fanout"
	processing "github.com/astraive/loza/collector/internal/processing"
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

func ensureSchema(db *sql.DB, cfg workerConfig) error {
	schemaCols := make([]string, 0, len(cfg.duckDBSchema))
	for col := range cfg.duckDBSchema {
		schemaCols = append(schemaCols, col)
	}
	sort.Strings(schemaCols)

	columns := make([]string, 0, len(schemaCols)+1)
	for _, col := range schemaCols {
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
	_, err = db.Exec(query)
	return err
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
