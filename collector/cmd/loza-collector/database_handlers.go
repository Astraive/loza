package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	publichttp "github.com/astraive/loza/collector/server/http"
	"github.com/rs/zerolog/log"
)

type databaseConnectionResponse struct {
	database.Metadata
	Health      string `json:"health"`
	LastTestAt  string `json:"last_test_at,omitempty"`
	LastTestErr string `json:"last_test_error,omitempty"`
}

type databaseQueryRequest struct {
	Connection string                `json:"connection"`
	Query      string                `json:"query"`
	Parameters map[string]QueryValue `json:"parameters,omitempty"`
	Limit      int                   `json:"limit,omitempty"`
	Cursor     string                `json:"cursor,omitempty"`
}

func (s *collectorState) databaseConnection(name string) (database.Connection, time.Duration, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		if s.config().storageConnection != "" {
			name = s.config().storageConnection
		} else if s.queryConnection != nil {
			return s.queryConnection, 10 * time.Second, nil
		}
	}
	connection := s.databaseConnections[name]
	if connection == nil {
		if name == "primary" && s.queryConnection != nil && !s.queryConnectionAlreadyListed() {
			return s.queryConnection, 10 * time.Second, nil
		}
		return nil, 0, fmt.Errorf("database connection %q not found", name)
	}
	for _, configured := range s.config().databaseConnections {
		if configured.name == name {
			return connection, configured.queryTimeout, nil
		}
	}
	return connection, 10 * time.Second, nil
}

func (s *collectorState) databaseScope(w http.ResponseWriter, r *http.Request) bool {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return false
	}
	if scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context()); !ok || strings.TrimSpace(scope.Name) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return false
	}
	return true
}

func (s *collectorState) HandleDatabaseConnections(w http.ResponseWriter, r *http.Request) {
	if !s.databaseScope(w, r) {
		return
	}
	result := make([]databaseConnectionResponse, 0, len(s.databaseMetadata)+1)
	for _, info := range s.databaseMetadata {
		entry := databaseConnectionResponse{Metadata: info, Health: "unknown"}
		ctx, cancel := database.BoundedContext(r.Context(), 2*time.Second)
		if connection := s.databaseConnections[info.Name]; connection != nil {
			if err := connection.Ping(ctx); err == nil {
				entry.Health = "healthy"
			} else {
				entry.Health = "unhealthy"
				entry.LastTestErr = "connection health check failed"
			}
		}
		cancel()
		result = append(result, entry)
	}
	if s.queryConnection != nil && !s.queryConnectionAlreadyListed() {
		info := s.queryConnection.Metadata()
		info.Name = "primary"
		info.Primary = true
		result = append(result, databaseConnectionResponse{Metadata: info, Health: "healthy"})
	}
	writeJSON(w, http.StatusOK, map[string]any{"connections": result})
}

// queryConnectionAlreadyListed reports whether the legacy query connection is
// already represented by one of the named connections in databaseMetadata.
// When storage.connection points at a named connection, queryConnection is that
// same connection, so it must not be appended a second time as "primary".
func (s *collectorState) queryConnectionAlreadyListed() bool {
	if s.queryConnection == nil {
		return false
	}
	name := s.queryConnection.Metadata().Name
	for _, info := range s.databaseMetadata {
		if info.Name == name {
			return true
		}
	}
	return false
}

func (s *collectorState) HandleDatabaseConnectionTest(w http.ResponseWriter, r *http.Request) {
	if !s.databaseScope(w, r) {
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	connection, timeout, err := s.databaseConnection(name)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
		return
	}
	effectiveName := connection.Metadata().Name
	if effectiveName == "" {
		effectiveName = name
	}
	start := time.Now()
	// Give each health probe its own timeout budget. Sharing one context meant a
	// Ping that consumed most of the budget could leave the follow-up SELECT 1
	// with an already-expired deadline, causing a healthy connection to be
	// reported as unhealthy (HTTP 503).
	pingCtx, pingCancel := database.BoundedContext(r.Context(), timeout)
	err = connection.Ping(pingCtx)
	pingCancel()
	if err == nil {
		queryCtx, queryCancel := database.BoundedContext(r.Context(), timeout)
		defer queryCancel()
		_, err = connection.Query(queryCtx, "SELECT 1")
	}
	response := map[string]any{
		"connection":  effectiveName,
		"backend":     connection.Backend(),
		"healthy":     err == nil,
		"duration_ms": time.Since(start).Milliseconds(),
	}
	if err != nil {
		response["error"] = "connection_test_failed"
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *collectorState) HandleDatabaseQuery(w http.ResponseWriter, r *http.Request) {
	if !s.databaseScope(w, r) {
		return
	}
	var req databaseQueryRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request"})
		return
	}
	query := strings.TrimSpace(req.Query)
	if query == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "query_required"})
		return
	}
	connection, timeout, err := s.databaseConnection(req.Connection)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
		return
	}
	effectiveName := connection.Metadata().Name
	if effectiveName == "" {
		effectiveName = req.Connection
	}
	scope, _ := publichttp.AuthorizedCollectorFromContext(r.Context())
	lqlScope := LQLScope{Collector: strings.TrimSpace(scope.Name), Environment: strings.TrimSpace(scope.Environment)}
	fingerprint, err := queryCursorFingerprint(query, req.Parameters, lqlScope, effectiveName)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request"})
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
	if s.lqlCompiler == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "lql_compiler_unavailable"})
		return
	}
	ctx, cancel := database.BoundedContext(r.Context(), timeout)
	defer cancel()
	requestID := fmt.Sprintf("dbq_%d", time.Now().UTC().UnixNano())
	schemaDoc, err := s.lqlSchemaForConnection(req.Connection, connection)
	if err != nil {
		log.Error().Err(err).Str("request_id", requestID).Str("connection", effectiveName).Msg("failed to synthesize lql schema")
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "invalid_schema_config"})
		return
	}
	plan, err := s.lqlCompiler.Compile(ctx, LQLCompileRequest{
		Source: query, Parameters: req.Parameters, Limit: pageLimit + 1, Offset: offset,
		Target: connection.Backend(), Schema: schemaDoc,
		Scope: lqlScope,
	})
	if err != nil {
		writeLQLCompileError(w, requestID, err)
		return
	}
	if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_query_plan"})
		return
	}
	effectiveLimit := planRowLimit(plan, pageLimit)
	if effectiveLimit > pageLimit {
		effectiveLimit = pageLimit
	}
	start := time.Now()
	result, err := connection.QueryWithLimit(ctx, effectiveLimit+1, plan.SQL, plan.Args...)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "query_failed"})
		return
	}
	truncated := len(result.Rows) > effectiveLimit
	hasMore := truncated
	if truncated {
		result.Rows = result.Rows[:effectiveLimit]
	}
	rows := make([]map[string]any, 0, len(result.Rows))
	for _, values := range result.Rows {
		row := make(map[string]any, len(result.Columns))
		for i, column := range result.Columns {
			if i < len(values) {
				row[column] = values[i]
			}
		}
		rows = append(rows, row)
	}
	response := map[string]any{
		"connection": effectiveName, "backend": connection.Backend(),
		"columns": result.Columns, "rows": rows, "row_count": len(rows),
		"duration_ms": time.Since(start).Milliseconds(),
		"truncated":   truncated,
		"has_more":    hasMore,
	}
	if hasMore {
		if nextCursor, err := encodeQueryCursor(offset+len(rows), effectiveLimit, fingerprint); err == nil {
			response["next_cursor"] = nextCursor
		}
	}
	writeJSON(w, http.StatusOK, response)
}
