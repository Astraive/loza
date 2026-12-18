package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	"github.com/rs/zerolog/log"
)

const (
	defaultLQLPageSize     = 1000
	maxLQLPageSize         = 1000
	maxLQLCursorOffset     = 100000
	maxLQLPaginationWindow = maxLQLCursorOffset + maxLQLPageSize + 1
	lqlCursorVersion       = 1
)

var (
	ephemeralCursorKeyOnce sync.Once
	ephemeralCursorKey     []byte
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
	PageSize   int                   `json:"page_size,omitempty"`
	Cursor     string                `json:"cursor,omitempty"`
}

type lqlCursorPayload struct {
	Version     int    `json:"v"`
	Offset      int    `json:"o"`
	Fingerprint string `json:"f"`
	Collector   string `json:"c"`
	Environment string `json:"e"`
	Connection  string `json:"conn,omitempty"`
}

func (s *collectorState) cursorSigningKey() []byte {
	if s != nil && len(s.serverSecret) > 0 {
		return s.serverSecret
	}
	ephemeralCursorKeyOnce.Do(func() {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			sum := sha256.Sum256([]byte("loza-lql-cursor-fallback"))
			ephemeralCursorKey = sum[:]
			return
		}
		ephemeralCursorKey = buf
	})
	return ephemeralCursorKey
}

func resolveLQLPageSize(req LQLRequest) int {
	size := req.PageSize
	if size <= 0 {
		size = req.Limit
	}
	if size <= 0 || size > maxLQLPageSize {
		return defaultLQLPageSize
	}
	return size
}

func lqlQueryFingerprint(query, connection string, parameters map[string]QueryValue) string {
	canonical := struct {
		Query      string                `json:"query"`
		Connection string                `json:"connection"`
		Parameters map[string]QueryValue `json:"parameters,omitempty"`
	}{
		Query:      query,
		Connection: connection,
		Parameters: parameters,
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		raw = []byte(query + "\x00" + connection)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func signLQLCursor(secret, payload []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte("loza-lql-cursor-v1:"))
	mac.Write(payload)
	return mac.Sum(nil)
}

func encodeLQLCursor(secret []byte, offset int, fingerprint string, scope LQLScope, connection string) (string, error) {
	payload, err := json.Marshal(lqlCursorPayload{
		Version:     lqlCursorVersion,
		Offset:      offset,
		Fingerprint: fingerprint,
		Collector:   scope.Collector,
		Environment: scope.Environment,
		Connection:  connection,
	})
	if err != nil {
		return "", err
	}
	sig := signLQLCursor(secret, payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func decodeLQLCursor(secret []byte, rawCursor string, expectedFingerprint string, scope LQLScope, connection string) (int, error) {
	parts := strings.Split(rawCursor, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, errors.New("malformed cursor")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return 0, errors.New("invalid cursor encoding")
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return 0, errors.New("invalid cursor signature encoding")
	}
	expectedSig := signLQLCursor(secret, payloadBytes)
	if !hmac.Equal(sigBytes, expectedSig) {
		return 0, errors.New("invalid cursor signature")
	}
	var payload lqlCursorPayload
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return 0, errors.New("invalid cursor payload")
	}
	if payload.Version != lqlCursorVersion {
		return 0, errors.New("unsupported cursor version")
	}
	if payload.Offset <= 0 || payload.Offset > maxLQLCursorOffset {
		return 0, errors.New("cursor offset out of bounds")
	}
	if payload.Fingerprint != expectedFingerprint {
		return 0, errors.New("cursor does not match query")
	}
	if payload.Collector != scope.Collector || payload.Environment != scope.Environment {
		return 0, errors.New("cursor does not match collector scope")
	}
	if payload.Connection != connection {
		return 0, errors.New("cursor does not match connection")
	}
	return payload.Offset, nil
}

// LQLScope is server-owned authorization context. It is never read from the
// request body and is passed to the compiler for mandatory ownership filters.
type LQLScope struct {
	Collector   string `json:"collector"`
	Environment string `json:"environment,omitempty"`
}

// LQLCompileRequest is the only input accepted by the Collector compiler
// boundary. Callers cannot provide a target table or SQL.
type LQLCompileRequest struct {
	Source     string                `json:"source"`
	Parameters map[string]QueryValue `json:"parameters,omitempty"`
	Limit      int                   `json:"limit"`
	Target     string                `json:"target"`
	Schema     *LQLSchemaDocument    `json:"schema,omitempty"`
	Scope      LQLScope              `json:"scope"`
}

// LQLCheckRequest is the input accepted by dry-run LQL validation.
type LQLCheckRequest struct {
	Source     string                `json:"source"`
	Parameters map[string]QueryValue `json:"parameters,omitempty"`
	Limit      int                   `json:"limit"`
	Target     string                `json:"target"`
	Schema     *LQLSchemaDocument    `json:"schema,omitempty"`
	Scope      LQLScope              `json:"scope"`
}

// LQLCheckResult is the structured output of dry-run LQL validation.
type LQLCheckResult struct {
	OK          bool            `json:"ok"`
	Diagnostics []LQLDiagnostic `json:"diagnostics"`
}

// ErrLQLCompilerBusy is returned by Check when the single stdio compiler slot
// is currently occupied by another request (e.g. POST /lql/query).
var ErrLQLCompilerBusy = errors.New("lql compiler is busy")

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
	Check(context.Context, LQLCheckRequest) (LQLCheckResult, error)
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
	pageSize := resolveLQLPageSize(req)
	connection, queryTimeout, err := s.databaseConnection(req.Connection)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
		return
	}
	lqlScope := LQLScope{
		Collector:   strings.TrimSpace(scope.Name),
		Environment: strings.TrimSpace(scope.Environment),
	}
	connectionName := connection.Metadata().Name
	fingerprint := lqlQueryFingerprint(query, connectionName, req.Parameters)
	offset := 0
	if rawCursor := strings.TrimSpace(req.Cursor); rawCursor != "" {
		decodedOffset, err := decodeLQLCursor(s.cursorSigningKey(), rawCursor, fingerprint, lqlScope, connectionName)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_cursor", "message": err.Error()})
			return
		}
		offset = decodedOffset
	}
	ctx, cancel := database.BoundedContext(r.Context(), queryTimeout)
	defer cancel()
	if s.lqlCompiler == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_unavailable"})
		return
	}
	schemaDoc, err := s.lqlSchemaForConnection(req.Connection, connection)
	if err != nil {
		log.Error().Err(err).Str("request_id", requestID).Msg("failed to synthesize lql schema")
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "invalid_schema_config"})
		return
	}
	probeLimit := offset + pageSize + 1
	plan, err := s.lqlCompiler.Compile(ctx, LQLCompileRequest{
		Source:     query,
		Parameters: req.Parameters,
		Limit:      probeLimit,
		Target:     connection.Backend(),
		Schema:     schemaDoc,
		Scope:      lqlScope,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
			return
		}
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
	start := time.Now()
	queryResult, err := s.executeLQLPlan(ctx, connection, scope, plan, probeLimit)
	if err != nil {
		if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
			return
		}
		log.Error().Err(err).Str("request_id", requestID).Msg("lql query failed")
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "query_failed", "request_id": requestID})
		return
	}
	var pageRows [][]any
	hasMore := false
	if offset < len(queryResult.Rows) {
		remaining := queryResult.Rows[offset:]
		if len(remaining) > pageSize {
			hasMore = true
			pageRows = remaining[:pageSize]
		} else {
			pageRows = remaining
		}
	}
	truncated := hasMore
	nextCursor := ""
	if hasMore {
		nextOffset := offset + len(pageRows)
		if nextOffset <= maxLQLCursorOffset {
			encoded, err := encodeLQLCursor(s.cursorSigningKey(), nextOffset, fingerprint, lqlScope, connectionName)
			if err != nil {
				log.Error().Err(err).Str("request_id", requestID).Msg("failed to encode lql cursor")
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "cursor_encode_failed", "request_id": requestID})
				return
			}
			nextCursor = encoded
		}
	}

	result := make([]map[string]any, 0, len(pageRows))
	for _, values := range pageRows {
		row := make(map[string]any, len(queryResult.Columns))
		for i, column := range queryResult.Columns {
			if i < len(values) {
				row[column] = values[i]
			}
		}
		result = append(result, row)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"connection":    connectionName,
		"backend":       connection.Backend(),
		"columns":       queryResult.Columns,
		"rows":          result,
		"duration_ms":   time.Since(start).Milliseconds(),
		"row_count":     len(result),
		"has_more":      hasMore,
		"truncated":     truncated,
		"limit_applied": pageSize,
		"next_cursor":   nextCursor,
	})
}

// HandleLQLCheck handles dry-run POST /lql/check. It enforces the same auth,
// collector scope, and server-owned QueryPolicy as POST /lql/query, and never
// executes SQL against DuckDB or any connected database.
func (s *collectorState) HandleLQLCheck(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok || strings.TrimSpace(scope.Name) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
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
	if strings.TrimSpace(req.Query) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "query_required"})
		return
	}
	if req.Limit <= 0 || req.Limit > 1000 {
		req.Limit = 1000
	}
	connection, queryTimeout, err := s.databaseConnection(req.Connection)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
		return
	}
	if s.lqlCompiler == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_unavailable"})
		return
	}
	schemaDoc, err := s.lqlSchemaForConnection(req.Connection, connection)
	if err != nil {
		log.Error().Err(err).Msg("failed to synthesize lql schema")
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "invalid_schema_config"})
		return
	}
	checkTimeout := 2 * time.Second
	if queryTimeout > 0 && queryTimeout < checkTimeout {
		checkTimeout = queryTimeout
	}
	ctx, cancel := database.BoundedContext(r.Context(), checkTimeout)
	defer cancel()

	result, err := s.lqlCompiler.Check(ctx, LQLCheckRequest{
		Source:     req.Query,
		Parameters: req.Parameters,
		Limit:      req.Limit,
		Target:     connection.Backend(),
		Schema:     schemaDoc,
		Scope: LQLScope{
			Collector:   strings.TrimSpace(scope.Name),
			Environment: strings.TrimSpace(scope.Environment),
		},
	})
	if err != nil {
		if errors.Is(err, ErrLQLCompilerBusy) {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_busy"})
			return
		}
		var compileErr *LQLCompileError
		if errors.As(err, &compileErr) && !compileErr.Unavailable {
			diags := compileErr.Diagnostics
			if diags == nil {
				diags = []LQLDiagnostic{}
			}
			writeJSON(w, http.StatusOK, LQLCheckResult{
				OK:          false,
				Diagnostics: diags,
			})
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_unavailable"})
		return
	}
	if result.Diagnostics == nil {
		result.Diagnostics = []LQLDiagnostic{}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *collectorState) executeLQLPlan(
	ctx context.Context,
	connection database.Connection,
	scope publichttp.AuthorizedCollector,
	plan ParameterizedPlan,
	requestLimit int,
) (database.Result, error) {
	cfg := s.config()
	if connection.Backend() == "duckdb" &&
		connection.Metadata().Primary &&
		cfg.duckDBStoreRaw &&
		strings.TrimSpace(cfg.storageEncryptionKey) != "" &&
		s.queryDB != nil {
		return s.queryEncryptedPrimaryDuckDB(ctx, connection.Metadata(), scope, plan, requestLimit)
	}
	return connection.QueryWithLimit(ctx, planRowLimit(plan, requestLimit), plan.SQL, plan.Args...)
}

func (s *collectorState) queryEncryptedPrimaryDuckDB(
	ctx context.Context,
	meta database.Metadata,
	scope publichttp.AuthorizedCollector,
	plan ParameterizedPlan,
	requestLimit int,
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

	var (
		readSQL  string
		readArgs []any
	)
	if env := strings.TrimSpace(scope.Environment); env != "" {
		readSQL = fmt.Sprintf(
			"SELECT * FROM %s WHERE %s = ? AND %s = ?",
			tableIdent,
			collectorOwnershipColumn,
			environmentOwnershipColumn,
		)
		readArgs = []any{strings.TrimSpace(scope.Name), env}
	} else {
		readSQL = fmt.Sprintf(
			"SELECT * FROM %s WHERE %s = ?",
			tableIdent,
			collectorOwnershipColumn,
		)
		readArgs = []any{strings.TrimSpace(scope.Name)}
	}
	rows, err := s.queryDB.QueryContext(ctx, readSQL, readArgs...)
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
	return memConn.QueryWithLimit(ctx, planRowLimit(plan, requestLimit), plan.SQL, plan.Args...)
}
