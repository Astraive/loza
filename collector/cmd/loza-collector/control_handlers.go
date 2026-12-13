package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/processing"
	publichttp "github.com/astraive/loza/collector/server/http"
	"github.com/rs/zerolog/log"
)

func (s *collectorState) handleVersion(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version":            collectorVersion,
		"ingest_api_version": "v1",
		"schema_version":     s.config().schemaSchemaVersion,
		"event_version":      s.config().schemaEventVersion,
	})
}

func (s *collectorState) handleStatus(w http.ResponseWriter, r *http.Request) {
	// Auth is handled by the multi-key middleware in BuildMux.
	writeJSON(w, http.StatusOK, map[string]any{
		"status":           statusString(s.isReady()),
		"version":          collectorVersion,
		"uptime_seconds":   s.uptimeSeconds(time.Now()),
		"reliability_mode": s.config().reliabilityMode,
		"ingest": map[string]any{
			"accepted":   s.metrics.eventsAccepted.Load(),
			"rejected":   s.metrics.eventsRejected.Load(),
			"invalid":    s.metrics.eventsInvalid.Load(),
			"duplicates": s.metrics.eventsDeduped.Load(),
		},
		"queue": map[string]any{
			"mode":        s.config().reliabilityMode,
			"depth":       deliveryQueueDepth(s.deliveryQueue),
			"spool_bytes": s.metrics.spoolBytes.Load(),
			"queue_bytes": s.metrics.queueBytes.Load(),
		},
		"inflight": map[string]any{
			"requests": s.metrics.inflightRequests.Load(),
			"events":   s.metrics.inflightEvents.Load(),
		},
		"limits": map[string]any{
			"max_event_bytes":       s.config().maxEventBytes,
			"max_attr_count":        s.config().maxAttrCount,
			"max_attr_depth":        s.config().maxAttrDepth,
			"max_string_length":     s.config().maxStringLength,
			"max_inflight_requests": s.config().maxInflightRequests,
			"max_inflight_events":   s.config().maxInflightEvents,
			"max_queue_bytes":       s.config().maxQueueBytes,
		},
		"sinks": s.collectSinkStatuses(),
	})
}

func (s *collectorState) handleSinks(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sinks": s.collectSinkStatuses()})
}

func (s *collectorState) handleSink(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	name := r.PathValue("name")
	if sink, ok := s.findSinkByName(name); ok {
		writeJSON(w, http.StatusOK, s.sinkStatusFor(sink.Name, s.effectiveSinkHealthy(), ""))
		return
	}
	writeJSON(w, http.StatusNotFound, map[string]any{"error": "sink_not_found"})
}

func (s *collectorState) handleSinkTest(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	if rejectUnsupportedScopedOperation(w, r) {
		return
	}
	name := r.PathValue("name")
	sink, ok := s.findSinkByName(name)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "sink_not_found"})
		return
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	payload := []byte(`{"event":"collector.sink.test","service":"loza.collector","attributes":{"kind":"sink_test","source":"collector"}}`)
	err := sink.Sink.WriteEvent(ctx, payload, nil)
	if err == nil {
		err = sink.Sink.Flush(ctx)
	}
	if err != nil {
		s.sinkHealthy.Store(false)
		s.metrics.sinkWriteErrors.Add(1)
		result := s.sinkStatusFor(sink.Name, false, err.Error())
		result["latency_ms"] = time.Since(start).Milliseconds()
		result["tested_at"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["check"] = "writeability"
		writeJSON(w, http.StatusServiceUnavailable, result)
		return
	}
	s.sinkHealthy.Store(true)
	result := s.sinkStatusFor(sink.Name, true, "")
	result["latency_ms"] = time.Since(start).Milliseconds()
	result["tested_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	result["check"] = "writeability"
	writeJSON(w, http.StatusOK, result)
}

func (s *collectorState) findSinkByName(name string) (namedSink, bool) {
	for _, sink := range s.sinksForShutdown() {
		if sink.Name == name || sink.Sink.Name() == name {
			return sink, true
		}
	}
	return namedSink{}, false
}

func (s *collectorState) uptimeSeconds(now time.Time) int64 {
	if s.startedAt.IsZero() || now.Before(s.startedAt) {
		return 0
	}
	return int64(now.Sub(s.startedAt) / time.Second)
}

func (s *collectorState) sinkStatusFor(name string, healthy bool, lastErr string) map[string]any {
	result := sinkStatus(name, healthy, lastErr)
	result["events_written"] = s.metrics.eventsAccepted.Load()
	result["errors"] = s.metrics.sinkWriteErrors.Load()
	return result
}

func (s *collectorState) collectSinkStatuses() []map[string]any {
	sinks := s.sinksForShutdown()
	out := make([]map[string]any, 0, len(sinks))
	for _, sink := range sinks {
		out = append(out, s.sinkStatusFor(sink.Name, s.effectiveSinkHealthy(), ""))
	}
	if len(out) == 0 && s.ingestSink != nil {
		out = append(out, s.sinkStatusFor(s.ingestSink.Name(), s.effectiveSinkHealthy(), ""))
	}
	return out
}

func sinkStatus(name string, healthy bool, lastErr string) map[string]any {
	status := "healthy"
	if !healthy {
		status = "down"
	}
	result := map[string]any{
		"name":           name,
		"status":         status,
		"circuit_state":  "not_configured",
		"events_written": int64(0),
		"errors":         int64(0),
	}
	if lastErr != "" {
		result["last_error"] = lastErr
	}
	return result
}

type queryRequest struct {
	Engine  string `json:"engine"`
	Query   string `json:"query"`
	SQL     string `json:"sql"`
	EventID string `json:"event_id"`
	Limit   int    `json:"limit"`
}

func (s *collectorState) handleQuery(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	// isAuthorized only proves authentication; require the read permission here
	// as defense in depth for direct handler calls. Collector-scoped credentials
	// must satisfy AuthorizesCollector for the resolved scope rather than
	// short-circuiting on role permissions, while unscoped legacy role
	// credentials continue to use HasPermission.
	if s.config().authEnabled {
		ac := auth.GetAuthContext(r.Context())
		scope, hasScope := publichttp.AuthorizedCollectorFromContext(r.Context())
		var allowed bool
		if ac != nil {
			if len(ac.CollectorGrants) > 0 {
				allowed = hasScope && ac.AuthorizesCollector(scope.Name, scope.Environment, auth.PermEventsRead)
			} else {
				allowed = ac.HasPermission(auth.PermEventsRead)
			}
		}
		if !allowed {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "query_permission_required"})
			return
		}
	}
	// Client-supplied SQL cannot prove collector/environment ownership. The
	// router binds both canonical routes and legacy default-collector routes to
	// an authorized collector scope, so every query uses the fixed,
	// parameterized, ownership-filtered query rather than arbitrary SQL.
	s.handleScopedQuery(w, r)
}

// handleScopedQuery exposes a fixed, parameterized event-listing query. Raw
// client SQL cannot prove collector ownership and is deliberately unavailable
// on canonical collector routes.
func (s *collectorState) handleScopedQuery(w http.ResponseWriter, r *http.Request) {
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	var req queryRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_query_request", "message": err.Error()})
		return
	}
	if strings.TrimSpace(req.Query) != "" || strings.TrimSpace(req.SQL) != "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "scoped_raw_sql_unsupported"})
		return
	}
	if req.Limit <= 0 || req.Limit > 1000 {
		req.Limit = 1000
	}
	table, err := quoteSQLIdent(s.config().duckDBTable)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "query_unavailable"})
		return
	}
	db := s.queryDB
	var closeDB func()
	if db == nil {
		db, err = sql.Open(s.config().duckDBDriver, s.config().duckDBPath)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "query_unavailable"})
			return
		}
		closeDB = func() { _ = db.Close() }
	}
	if closeDB != nil {
		defer closeDB()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	eventID := strings.TrimSpace(req.EventID)
	var (
		query string
		args  []any
	)
	if eventID != "" {
		query = fmt.Sprintf("SELECT * FROM %s WHERE %s = ? AND %s = ? AND event_id = ? LIMIT ?", table, collectorOwnershipColumn, environmentOwnershipColumn)
		args = []any{scope.Name, scope.Environment, eventID, req.Limit}
	} else {
		query = fmt.Sprintf("SELECT * FROM %s WHERE %s = ? AND %s = ? LIMIT ?", table, collectorOwnershipColumn, environmentOwnershipColumn)
		args = []any{scope.Name, scope.Environment, req.Limit}
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		log.Error().Err(err).Msg("scoped query failed")
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "query_failed"})
		return
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "query_failed"})
		return
	}
	result := make([]map[string]any, 0)
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "query_failed"})
			return
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			if value, isBytes := values[i].([]byte); isBytes {
				row[column] = string(value)
			} else {
				row[column] = values[i]
			}
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "query_failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"columns": columns, "rows": result, "row_count": len(result)})
}

func (s *collectorState) handleReplay(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := resolveDLQScope(r)
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	var req struct {
		Events []json.RawMessage `json:"events"`
		Filter json.RawMessage   `json:"filter"`
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 10<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "read_failed", "message": err.Error()})
		return
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_replay_request", "message": err.Error()})
		return
	}
	filter, err := parseReplayFilter(req.Filter)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "unsupported_filter", "message": err.Error()})
		return
	}
	if len(req.Events) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "empty_events", "message": "events array required"})
		return
	}
	rawEvents, err := parseReplayEvents(req.Events)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_replay_request", "message": err.Error()})
		return
	}
	matched := make([][]byte, 0, len(rawEvents))
	for _, raw := range rawEvents {
		if filter.matchesEvent(raw) {
			matched = append(matched, raw)
		}
	}
	report, err := s.handleIngestBatchDetailed(r.Context(), matched, scope)
	if err != nil {
		var gerr *governanceError
		if errors.As(err, &gerr) && gerr.Code == "ownership_conflict" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": gerr.Code, "message": gerr.Message})
			return
		}
		statusCode := http.StatusServiceUnavailable
		if ingest.IsThrottledError(err) {
			statusCode = http.StatusTooManyRequests
		}
		writeJSON(w, statusCode, map[string]any{
			"error":    "replay_failed",
			"message":  err.Error(),
			"accepted": report.Response.Accepted,
			"rejected": report.Response.Rejected,
			"invalid":  report.Response.Invalid,
			"matched":  len(matched),
			"replayed": len(matched),
		})
		return
	}
	writeJSON(w, ingestStatus(report.Response), map[string]any{
		"accepted":    report.Response.Accepted,
		"deduped":     report.Deduped,
		"rejected":    report.Response.Rejected,
		"failed":      report.Failed,
		"invalid":     report.Invalid,
		"quarantined": report.Quarantined,
		"matched":     len(matched),
		"replayed":    len(matched),
	})
}

func (s *collectorState) handleDLQList(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := resolveDLQScope(r)
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	filter, err := parseDLQFilterFromRequest(r, false, defaultDLQListLimit, maxDLQListLimit)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_dlq_filter", "message": err.Error()})
		return
	}
	records, hasMore, err := s.scanDLQRecords(scope, filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"events": []any{}, "error": err.Error()})
		return
	}
	events := make([]map[string]any, 0, len(records))
	for _, rec := range records {
		events = append(events, rec.Data)
	}
	resp := map[string]any{
		"events":   events,
		"count":    len(events),
		"limit":    filter.Limit,
		"offset":   filter.Offset,
		"has_more": hasMore,
	}
	if hasMore {
		resp["next_cursor"] = encodeDLQCursor(filter.Offset + len(events))
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *collectorState) handleDLQShow(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := resolveDLQScope(r)
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	id := r.PathValue("id")
	rec, found, err := s.findDLQRecordByID(scope, id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "dlq_event_not_found"})
		return
	}
	writeJSON(w, http.StatusOK, rec.Data)
}

func (s *collectorState) handleDLQReplay(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := resolveDLQScope(r)
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	opts, err := parseDLQFilterFromRequest(r, true, 0, 0)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_dlq_replay_request", "message": err.Error()})
		return
	}
	id := r.PathValue("id")
	rec, found, err := s.findDLQRecordByID(scope, id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "dlq_event_not_found"})
		return
	}
	if opts.DryRun {
		writeJSON(w, http.StatusOK, map[string]any{
			"dry_run":      true,
			"keep":         opts.Keep,
			"matched":      1,
			"would_replay": 1,
			"replayed":     0,
			"accepted":     0,
			"deduped":      0,
			"failed":       0,
			"invalid":      0,
			"quarantined":  0,
			"removed":      0,
			"remaining":    1,
		})
		return
	}

	replayCtx := processing.WithSuppressDLQ(r.Context())
	report, err := s.handleIngestBatchDetailed(replayCtx, [][]byte{[]byte(rec.RawEvent)}, scope)
	if err != nil {
		var gerr *governanceError
		if errors.As(err, &gerr) && gerr.Code == "ownership_conflict" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": gerr.Code, "message": gerr.Message})
			return
		}
		statusCode := http.StatusServiceUnavailable
		if ingest.IsThrottledError(err) {
			statusCode = http.StatusTooManyRequests
		}
		writeJSON(w, statusCode, map[string]any{
			"error":    "replay_failed",
			"message":  err.Error(),
			"accepted": report.Response.Accepted,
			"rejected": report.Response.Rejected,
			"invalid":  report.Response.Invalid,
			"replayed": 1,
		})
		return
	}

	removed := 0
	if !opts.Keep && len(report.Outcomes) == 1 && (report.Outcomes[0].Status == batchEventAccepted || report.Outcomes[0].Status == batchEventDeduped) {
		removedOnce := false
		remCount, _, rewriteErr := s.removeDLQRecordsAtomic(scope, func(candidate parsedDLQRecord) bool {
			if removedOnce {
				return false
			}
			if rec.HasPersistedID {
				if candidate.HasPersistedID && candidate.DLQID == rec.DLQID {
					removedOnce = true
					return true
				}
				return false
			}
			if !candidate.HasPersistedID && candidate.RawLine == rec.RawLine {
				removedOnce = true
				return true
			}
			return false
		})
		if rewriteErr != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "dlq_rewrite_failed", "message": rewriteErr.Error()})
			return
		}
		removed = remCount
	}

	resp := map[string]any{
		"accepted":    report.Response.Accepted,
		"deduped":     report.Deduped,
		"rejected":    report.Response.Rejected,
		"failed":      report.Failed,
		"invalid":     report.Invalid,
		"quarantined": report.Quarantined,
		"matched":     1,
		"replayed":    1,
		"removed":     removed,
		"remaining":   1 - removed,
	}
	if opts.Keep {
		resp["keep"] = true
	}
	writeJSON(w, ingestStatus(report.Response), resp)
}

func (s *collectorState) handleDLQReplayAll(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := resolveDLQScope(r)
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	filter, err := parseDLQFilterFromRequest(r, true, 0, 0)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_dlq_filter", "message": err.Error()})
		return
	}
	records, hasMore, err := s.scanDLQRecords(scope, filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"accepted": 0, "replayed": 0, "error": err.Error()})
		return
	}
	if filter.DryRun {
		resp := map[string]any{
			"dry_run":      true,
			"keep":         filter.Keep,
			"matched":      len(records),
			"would_replay": len(records),
			"replayed":     0,
			"accepted":     0,
			"deduped":      0,
			"failed":       0,
			"invalid":      0,
			"quarantined":  0,
			"removed":      0,
			"remaining":    len(records),
			"has_more":     hasMore,
		}
		if hasMore {
			resp["next_cursor"] = encodeDLQCursor(filter.Offset + len(records))
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}
	rawEvents := make([][]byte, len(records))
	for i, rec := range records {
		rawEvents[i] = []byte(rec.RawEvent)
	}
	replayCtx := processing.WithSuppressDLQ(r.Context())
	report, err := s.handleIngestBatchDetailed(replayCtx, rawEvents, scope)
	if err != nil {
		statusCode := http.StatusServiceUnavailable
		if ingest.IsThrottledError(err) {
			statusCode = http.StatusTooManyRequests
		}
		writeJSON(w, statusCode, map[string]any{
			"error":    "replay_failed",
			"message":  err.Error(),
			"accepted": report.Response.Accepted,
			"rejected": report.Response.Rejected,
			"invalid":  report.Response.Invalid,
			"replayed": len(rawEvents),
		})
		return
	}

	removed := 0
	if !filter.Keep && len(records) > 0 {
		removeByID := make(map[string]bool)
		removeLegacyLines := make(map[string]int)
		for i, outcome := range report.Outcomes {
			if outcome.Status != batchEventAccepted && outcome.Status != batchEventDeduped {
				continue
			}
			rec := records[i]
			if rec.HasPersistedID {
				removeByID[rec.DLQID] = true
			} else {
				removeLegacyLines[rec.RawLine]++
			}
		}
		if len(removeByID) > 0 || len(removeLegacyLines) > 0 {
			remCount, _, rewriteErr := s.removeDLQRecordsAtomic(scope, func(candidate parsedDLQRecord) bool {
				if candidate.HasPersistedID {
					if removeByID[candidate.DLQID] {
						delete(removeByID, candidate.DLQID)
						return true
					}
					return false
				}
				if count := removeLegacyLines[candidate.RawLine]; count > 0 {
					removeLegacyLines[candidate.RawLine] = count - 1
					return true
				}
				return false
			})
			if rewriteErr != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "dlq_rewrite_failed", "message": rewriteErr.Error()})
				return
			}
			removed = remCount
		}
	}

	resp := map[string]any{
		"accepted":    report.Response.Accepted,
		"deduped":     report.Deduped,
		"rejected":    report.Response.Rejected,
		"failed":      report.Failed,
		"invalid":     report.Invalid,
		"quarantined": report.Quarantined,
		"matched":     len(records),
		"replayed":    len(records),
		"removed":     removed,
		"remaining":   len(records) - removed,
		"has_more":    hasMore,
	}
	if filter.Keep {
		resp["keep"] = true
	}
	if hasMore {
		resp["next_cursor"] = encodeDLQCursor(filter.Offset + len(records))
	}
	writeJSON(w, ingestStatus(report.Response), resp)
}

func (s *collectorState) handleDLQDelete(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := resolveDLQScope(r)
	if !ok {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	id := r.PathValue("id")
	deleted, readErr, rewriteErr := s.removeDLQRecordsAtomic(scope, func(candidate parsedDLQRecord) bool {
		return candidate.matchesID(id)
	})
	if readErr != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": readErr.Error()})
		return
	}
	if rewriteErr != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "dlq_delete_failed", "message": rewriteErr.Error()})
		return
	}
	if deleted == 0 {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "dlq_event_not_found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

func (s *collectorState) readDLQRecords() ([]map[string]any, error) {
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()
	return s.readDLQRecordsLocked()
}

// readDLQRecordsLocked reads DLQ records; the caller must hold s.dlqMu.
func (s *collectorState) readDLQRecordsLocked() ([]map[string]any, error) {
	if strings.TrimSpace(s.config().dlqPath) == "" {
		return nil, os.ErrNotExist
	}
	file, err := os.Open(s.config().dlqPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	out := []map[string]any{}
	sc := bufio.NewScanner(file)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	i := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			record = map[string]any{"raw_event": line, "error": "dlq_record_invalid_json"}
		}
		if _, ok := record["dlq_id"]; !ok {
			record["dlq_id"] = fmt.Sprintf("dlq_%d", i)
		}
		if raw, ok := record["raw"].(string); ok {
			record["raw_event"] = raw
		}
		out = append(out, record)
		i++
	}
	return out, sc.Err()
}

func (s *collectorState) writeDLQRecords(records []map[string]any) error {
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()
	return s.writeDLQRecordsLocked(records)
}

// writeDLQRecordsLocked atomically rewrites the DLQ; the caller must hold s.dlqMu.
// A unique temp file is used so concurrent writers can never race on a shared
// path, and it is always cleaned up whether the rename succeeds or fails.
func (s *collectorState) writeDLQRecordsLocked(records []map[string]any) error {
	if strings.TrimSpace(s.config().dlqPath) == "" {
		return os.ErrNotExist
	}
	dir := filepath.Dir(s.config().dlqPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, filepath.Base(s.config().dlqPath)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := file.Name()
	defer os.Remove(tmpName)

	for _, record := range records {
		raw, err := json.Marshal(record)
		if err != nil {
			_ = file.Close()
			return err
		}
		if _, err := file.Write(append(raw, '\n')); err != nil {
			_ = file.Close()
			return err
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, s.config().dlqPath)
}

func deliveryQueueDepth(ch chan spoolDelivery) int {
	if ch == nil {
		return 0
	}
	return len(ch)
}

func statusString(ok bool) string {
	if ok {
		return "ok"
	}
	return "degraded"
}
