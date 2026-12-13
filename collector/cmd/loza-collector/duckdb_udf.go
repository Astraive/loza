package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"

	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	goduckdb "github.com/marcboeker/go-duckdb"
)

const duckDBRawDecryptFunctionName = "loza_decrypt_raw"

// duckDBRawDecryptUDF is a deterministic DuckDB scalar UDF that decrypts
// at-rest encrypted events.raw payloads in process memory without ever placing
// the encryption key in SQL text, query parameters, logs, or error responses.
type duckDBRawDecryptUDF struct {
	key         string
	varcharType goduckdb.TypeInfo
	onInvoke    func()
}

func newDuckDBRawDecryptUDF(key string, onInvoke func()) (*duckDBRawDecryptUDF, error) {
	varcharType, err := goduckdb.NewTypeInfo(goduckdb.TYPE_VARCHAR)
	if err != nil {
		return nil, fmt.Errorf("duckdb varchar type info: %w", err)
	}
	return &duckDBRawDecryptUDF{
		key:         key,
		varcharType: varcharType,
		onInvoke:    onInvoke,
	}, nil
}

func (u *duckDBRawDecryptUDF) Config() goduckdb.ScalarFuncConfig {
	return goduckdb.ScalarFuncConfig{
		InputTypeInfos:      []goduckdb.TypeInfo{u.varcharType},
		ResultTypeInfo:      u.varcharType,
		Volatile:            false,
		SpecialNullHandling: false,
	}
}

func (u *duckDBRawDecryptUDF) Executor() goduckdb.ScalarFuncExecutor {
	return goduckdb.ScalarFuncExecutor{
		RowExecutor: func(values []driver.Value) (any, error) {
			if u.onInvoke != nil {
				u.onInvoke()
			}
			if len(values) == 0 || values[0] == nil {
				return nil, nil
			}
			var rawBytes []byte
			switch v := values[0].(type) {
			case string:
				rawBytes = []byte(v)
			case []byte:
				rawBytes = v
			default:
				return nil, nil
			}
			plain, err := duckdbsink.DecryptRaw(rawBytes, u.key)
			if err != nil {
				// Return NULL rather than failing the query or crashing DuckDB
				// when encountering corrupt or stale-key rows.
				return nil, nil
			}
			return string(plain), nil
		},
	}
}

func openDuckDBWithDecryptUDF(ctx context.Context, driverName, dsn, encryptKey string) (*sql.DB, error) {
	return openDuckDBWithDecryptUDFHook(ctx, driverName, dsn, encryptKey, nil)
}

func openDuckDBWithDecryptUDFHook(ctx context.Context, driverName, dsn, encryptKey string, onInvoke func()) (*sql.DB, error) {
	effectiveDriver := strings.TrimSpace(driverName)
	if effectiveDriver == "" {
		effectiveDriver = "duckdb"
	}
	if effectiveDriver != "duckdb" {
		return sql.Open(effectiveDriver, dsn)
	}
	connector, err := goduckdb.NewConnector(dsn, nil)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	if strings.TrimSpace(encryptKey) != "" {
		if err := registerDuckDBDecryptUDF(ctx, db, encryptKey, onInvoke); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}

func registerDuckDBDecryptUDF(ctx context.Context, db *sql.DB, encryptKey string, onInvoke func()) error {
	udf, err := newDuckDBRawDecryptUDF(encryptKey, onInvoke)
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return goduckdb.RegisterScalarUDF(conn, duckDBRawDecryptFunctionName, udf)
}
