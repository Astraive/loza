package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	"github.com/rs/zerolog/log"
)

// QueryValue is a typed value supplied to an LQL compiler. The compiler owns
// conversion to driver values; the Collector never interpolates these values
// into SQL.
type QueryValue struct {
	Type  string `json:"type"`
	Value any    `json:"value"`
}

// LQLRequest is the source-oriented body for POST /lql/query.
type LQLRequest struct {
	Query      string                `json:"query"`
	Connection string                `json:"connection,omitempty"`
	Parameters map[string]QueryValue `json:"parameters,omitempty"`
	Limit      int                   `json:"limit,omitempty"`
	Cursor     string                `json:"cursor,omitempty"`
}

// LQLScope is server-owned authorization context. It is never read from the
// request body and is passed to the compiler for mandatory ownership filters.
type LQLScope struct {
	Collector   string `json:"collector"`
	Environment string `json:"environment"`
}

// LQLCompileRequest is the only input accepted by the Collector compiler
// boundary. Callers cannot provide a target table or SQL.
type LQLCompileRequest struct {
	Source     string                `json:"source"`
	Parameters map[string]QueryValue `json:"parameters,omitempty"`
	Limit      int                   `json:"limit"`
	Offset     int                   `json:"offset,omitempty"`
	Target     string                `json:"target"`
	Schema     map[string]any        `json:"schema,omitempty"`
	Scope      LQLScope              `json:"scope"`
}

// ParameterizedPlan is the compiler output executed by DuckDB.
type ParameterizedPlan struct {
	SQL          string      `json:"sql"`
	Args         []any       `json:"-"`
	OutputSchema []LQLColumn `json:"output_schema,omitempty"`
	// Limit is the compiler-enforced maximum result row count. It is threaded
	// into the row collector so the driver stops materializing rows at the
	// bound even when the generated SQL has no LIMIT clause.
	Limit int `json:"limit,omitempty"`
}

// planRowLimit returns the compiler's row bound, falling back to the request's
// already-clamped limit for compilers that do not populate ParameterizedPlan.Limit.
func planRowLimit(plan ParameterizedPlan, requestLimit int) int {
	if plan.Limit > 0 {
		return plan.Limit
	}
	return requestLimit
}

type LQLColumn struct {
	Name      string `json:"name"`
	Type      string `json:"type"`
	FieldType string `json:"field_type,omitempty"`
	Nullable  bool   `json:"nullable"`
}

// LQLCompiler is small so tests can inject a fake while the production
// process adapter is developed independently.
type LQLCompiler interface {
	Compile(context.Context, LQLCompileRequest) (ParameterizedPlan, error)
	Close(context.Context) error
}

// LQLDiagnostic is a structured compiler diagnostic safe to return to clients.
type LQLDiagnostic struct {
	Code        string            `json:"code"`
	Severity    string            `json:"severity,omitempty"`
	Message     string            `json:"message"`
	PrimarySpan json.RawMessage   `json:"primary_span,omitempty"`
	Labels      []json.RawMessage `json:"labels,omitempty"`
}

// LQLCompileError distinguishes source diagnostics from compiler outages.
type LQLCompileError struct {
	Diagnostics []LQLDiagnostic
	Unavailable bool
	Err         error
}

func (e *LQLCompileError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	if len(e.Diagnostics) > 0 {
		return e.Diagnostics[0].Message
	}
	return "lql compiler failed"
}

func (e *LQLCompileError) Unwrap() error { return e.Err }

func NewLQLCompileError(diagnostics ...LQLDiagnostic) error {
	return &LQLCompileError{Diagnostics: diagnostics}
}

func NewLQLCompilerUnavailable(err error) error {
	return &LQLCompileError{Unavailable: true, Err: err}
}

func writeLQLCompileError(w http.ResponseWriter, requestID string, err error) {
	var compileErr *LQLCompileError
	if errors.As(err, &compileErr) && !compileErr.Unavailable {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error":       "lql_compile_failed",
			"diagnostics": compileErr.Diagnostics,
		})
		return
	}
	log.Error().Err(err).Str("request_id", requestID).Msg("lql compiler unavailable")
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_unavailable"})
}

// HandleLQLQuery handles source-only POST /lql/query. It never executes the
// caller's source as SQL; only a plan returned by LQLCompiler reaches DuckDB.
func (s *collectorState) HandleLQLQuery(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok || strings.TrimSpace(scope.Name) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	requestID := fmt.Sprintf("lql_%d", time.Now().UTC().UnixNano())
	var req LQLRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "payload_too_large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request", "message": err.Error()})
		return
	}
	query := strings.TrimSpace(req.Query)
	if query == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "query_required"})
		return
	}
	connection, queryTimeout, err := s.databaseConnection(req.Connection)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
		return
	}
	lqlScope := LQLScope{
		Collector:   scope.Name,
		Environment: scope.Environment,
	}
	effectiveConnection := connection.Metadata().Name
	if effectiveConnection == "" {
		effectiveConnection = strings.TrimSpace(req.Connection)
	}
	fingerprint, err := queryCursorFingerprint(query, req.Parameters, lqlScope, effectiveConnection)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request", "message": "failed to fingerprint query parameters"})
		return
	}
	offset := 0
	pageLimit := req.Limit
	if strings.TrimSpace(req.Cursor) != "" {
		cursor, err := decodeQueryCursor(req.Cursor, fingerprint)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_cursor", "message": err.Error()})
			return
		}
		offset = cursor.Offset
		if pageLimit <= 0 {
			pageLimit = cursor.Limit
		}
	}
	if pageLimit <= 0 || pageLimit > maxQueryPageLimit {
		pageLimit = maxQueryPageLimit
	}
	ctx, cancel := database.BoundedContext(r.Context(), queryTimeout)
	defer cancel()
	if s.lqlCompiler == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_unavailable"})
		return
	}
	plan, err := s.lqlCompiler.Compile(ctx, LQLCompileRequest{
		Source:     query,
		Parameters: req.Parameters,
		Limit:      pageLimit,
		Offset:     offset,
		Target:     connection.Backend(),
		Schema:     s.lqlSchemaForConnection(connection),
		Scope:      lqlScope,
	})
	if err != nil {
		writeLQLCompileError(w, requestID, err)
		return
	}
	if strings.TrimSpace(plan.SQL) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "lql_compile_failed",
			"diagnostics": []LQLDiagnostic{{
				Code:     "empty_plan",
				Severity: "error",
				Message:  "compiler returned an empty parameterized plan",
			}},
		})
		return
	}
	if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "lql_compile_failed",
			"diagnostics": []LQLDiagnostic{{
				Code:     "invalid_plan",
				Severity: "error",
				Message:  "compiler returned a query that violates the parameterized-query contract",
			}},
		})
		return
	}
	effectiveLimit := planRowLimit(plan, pageLimit)
	if effectiveLimit > pageLimit {
		effectiveLimit = pageLimit
	}
	start := time.Now()
	queryResult, err := s.executeLQLPlan(ctx, connection, scope, plan, effectiveLimit+1)
	if err != nil {
		log.Error().Err(err).Str("request_id", requestID).Msg("lql query failed")
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "query_failed", "request_id": requestID})
		return
	}
	truncated := len(queryResult.Rows) > effectiveLimit
	hasMore := truncated
	if truncated {
		queryResult.Rows = queryResult.Rows[:effectiveLimit]
	}
	result := make([]map[string]any, 0, len(queryResult.Rows))
	for _, values := range queryResult.Rows {
		row := make(map[string]any, len(queryResult.Columns))
		for i, column := range queryResult.Columns {
			if i < len(values) {
				row[column] = values[i]
			}
		}
		result = append(result, row)
	}
	response := map[string]any{
		"connection":  connection.Metadata().Name,
		"backend":     connection.Backend(),
		"columns":     queryResult.Columns,
		"rows":        result,
		"duration_ms": time.Since(start).Milliseconds(),
		"row_count":   len(result),
		"truncated":   truncated,
		"has_more":    hasMore,
	}
	if hasMore {
		if nextCursor, err := encodeQueryCursor(offset+len(result), effectiveLimit, fingerprint); err == nil {
			response["next_cursor"] = nextCursor
		}
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *collectorState) executeLQLPlan(
	ctx context.Context,
	connection database.Connection,
	scope publichttp.AuthorizedCollector,
	plan ParameterizedPlan,
	rowLimit int,
) (database.Result, error) {
	cfg := s.config()
	if connection.Backend() == "duckdb" &&
		connection.Metadata().Primary &&
		cfg.duckDBStoreRaw &&
		strings.TrimSpace(cfg.storageEncryptionKey) != "" &&
		s.queryDB != nil {
		return s.queryEncryptedPrimaryDuckDB(ctx, connection.Metadata(), scope, plan, rowLimit)
	}
	return connection.QueryWithLimit(ctx, rowLimit, plan.SQL, plan.Args...)
}

func (s *collectorState) queryEncryptedPrimaryDuckDB(
	ctx context.Context,
	meta database.Metadata,
	scope publichttp.AuthorizedCollector,
	plan ParameterizedPlan,
	rowLimit int,
) (database.Result, error) {
	cfg := s.config()
	tableIdent, err := quoteSQLIdent(cfg.duckDBTable)
	if err != nil {
		return database.Result{}, err
	}
	rawIdent, err := quoteSQLIdent(cfg.duckDBRawColumn)
	if err != nil {
		return database.Result{}, err
	}

	memDB, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		return database.Result{}, err
	}
	defer memDB.Close()
	if _, err := memDB.ExecContext(ctx, "SET enable_external_access=false"); err != nil {
		return database.Result{}, err
	}
	if err := ensureSchemaContext(ctx, memDB, cfg); err != nil {
		return database.Result{}, err
	}

	readSQL := fmt.Sprintf(
		"SELECT * FROM %s WHERE %s = ? AND %s = ?",
		tableIdent,
		collectorOwnershipColumn,
		environmentOwnershipColumn,
	)
	rows, err := s.queryDB.QueryContext(ctx, readSQL, scope.Name, scope.Environment)
	if err != nil {
		return database.Result{}, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return database.Result{}, err
	}
	rawColIdx := -1
	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	for i, col := range cols {
		if col == cfg.duckDBRawColumn {
			rawColIdx = i
		}
		ident, err := quoteSQLIdent(col)
		if err != nil {
			return database.Result{}, err
		}
		quotedCols[i] = ident
		placeholders[i] = "?"
	}
	insertSQL := fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s)",
		tableIdent,
		strings.Join(quotedCols, ", "),
		strings.Join(placeholders, ", "),
	)
	_ = rawIdent

	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return database.Result{}, err
		}
		if rawColIdx >= 0 && vals[rawColIdx] != nil {
			var encrypted []byte
			switch v := vals[rawColIdx].(type) {
			case string:
				encrypted = []byte(v)
			case []byte:
				encrypted = v
			}
			if len(encrypted) > 0 {
				decrypted, err := duckdbsink.DecryptRaw(encrypted, cfg.storageEncryptionKey)
				if err != nil {
					continue
				}
				vals[rawColIdx] = string(decrypted)
			}
		}
		if _, err := memDB.ExecContext(ctx, insertSQL, vals...); err != nil {
			return database.Result{}, err
		}
	}
	if err := rows.Err(); err != nil {
		return database.Result{}, err
	}

	memConn := &database.SQL{DB: memDB, Info: meta}
	return memConn.QueryWithLimit(ctx, rowLimit, plan.SQL, plan.Args...)
}
