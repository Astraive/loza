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

	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
)

const (
	maxDeletionBodyBytes  = 1 << 20
	deleteEventIDBatchCap = 500
)

// escapeLIKE escapes LIKE metacharacters to prevent wildcard injection.
func escapeLIKE(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

// DeletionRequest represents a request to delete data
type DeletionRequest struct {
	Reason string `json:"reason,omitempty"`
}

// DeletionResponse represents the response to a deletion request
type DeletionResponse struct {
	Deleted   int64     `json:"deleted"`
	Reason    string    `json:"reason,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

func ownershipDeletePredicate(scope *publichttp.AuthorizedCollector) (string, []any) {
	if scope == nil {
		return "", nil
	}
	return ` AND collector = ? AND environment = ?`, []any{scope.Name, scope.Environment}
}

// handleDeleteEvents deletes events based on query parameters.
// Supports: /events/by-tenant/{tenant_id}, /events/by-user/{user_id}, /events/{event_id}.
func (s *collectorState) handleDeleteEvents(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		logJSON("warn", "collector_auth_failed", map[string]any{
			"path":        r.URL.Path,
			"method":      r.Method,
			"remote_addr": r.RemoteAddr,
		})
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"error": "unauthorized",
		})
		return
	}

	if r.Method != http.MethodDelete {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{
			"error": "method_not_allowed",
		})
		return
	}

	authorizedScope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok || strings.TrimSpace(authorizedScope.Name) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}
	scope := &authorizedScope

	// Verify that queryDB is available
	if s.queryDB == nil {
		logJSON("error", "deletion_unavailable", map[string]any{
			"reason": "duckdb_not_available",
		})
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error": "database_unavailable",
		})
		return
	}

	// Read the request body BEFORE executing the DELETE for audit logging.
	var req DeletionRequest
	bodyRead := false
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxDeletionBodyBytes)
		if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
			bodyRead = true
		} else {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{
					"error": "payload_too_large",
				})
				return
			}
		}
	}

	// Get path parameters relative to the canonical /events prefix.
	path := strings.TrimPrefix(r.URL.Path, "/events")
	pathParts := strings.Split(path, "/")

	var (
		deletionType string
		targetID     string
	)

	switch {
	case strings.Contains(r.URL.Path, "/by-tenant/"):
		// DELETE /events/by-tenant/{tenant_id}
		targetID = getTenantIDFromPath(r.URL.Path)
		if targetID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "missing_tenant_id",
			})
			return
		}
		deletionType = "by_tenant"

	case strings.Contains(r.URL.Path, "/by-user/"):
		// DELETE /events/by-user/{user_id}
		targetID = getUserIDFromPath(r.URL.Path)
		if targetID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "missing_user_id",
			})
			return
		}
		deletionType = "by_user"

	default:
		// DELETE /events/{event_id}
		if len(pathParts) > 1 && pathParts[len(pathParts)-1] != "" {
			targetID = pathParts[len(pathParts)-1]
			deletionType = "by_event_id"
		} else {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid_path",
			})
			return
		}
	}

	// Flush any buffered writes in the ingest sink before executing DELETE so
	// recently ingested events are visible to the deletion query.
	if s.ingestSink != nil {
		if err := s.ingestSink.Flush(r.Context()); err != nil {
			logJSON("error", "deletion_flush_failed", map[string]any{
				"type":  deletionType,
				"error": err.Error(),
			})
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"error": "deletion_flush_failed",
			})
			return
		}
	}

	var deletedCount int64
	var err error
	switch deletionType {
	case "by_tenant":
		deletedCount, err = s.deleteEventsByTenant(r.Context(), targetID, scope)
	case "by_user":
		deletedCount, err = s.deleteEventsByUser(r.Context(), targetID, scope)
	default:
		deletedCount, err = s.deleteEvent(r.Context(), targetID, scope)
	}

	if err != nil {
		logJSON("error", "deletion_failed", map[string]any{
			"type":  deletionType,
			"error": err.Error(),
		})
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "deletion_failed",
		})
		return
	}

	// Log the deletion for audit trail
	if bodyRead && req.Reason != "" {
		logJSON("info", "deletion_executed", map[string]any{
			"type":    deletionType,
			"deleted": deletedCount,
			"reason":  req.Reason,
		})
	} else {
		logJSON("info", "deletion_executed", map[string]any{
			"type":    deletionType,
			"deleted": deletedCount,
		})
	}

	writeJSON(w, http.StatusOK, DeletionResponse{
		Deleted:   deletedCount,
		Timestamp: time.Now().UTC(),
	})
}

// deleteEventsByTenant deletes all events for a specific tenant.
func (s *collectorState) deleteEventsByTenant(ctx context.Context, tenantID string, scope *publichttp.AuthorizedCollector) (int64, error) {
	tableIdent, err := quoteSQLIdent(s.config().duckDBTable)
	if err != nil {
		return 0, err
	}
	predicate, ownershipArgs := ownershipDeletePredicate(scope)
	query := fmt.Sprintf(`DELETE FROM %s WHERE tenant_id = ?%s`, tableIdent, predicate)
	args := append([]any{tenantID}, ownershipArgs...)

	result, err := s.queryDB.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}

	return rowsAffected, nil
}

// deleteEventsByUser deletes all events for a specific user.
func (s *collectorState) deleteEventsByUser(ctx context.Context, userID string, scope *publichttp.AuthorizedCollector) (int64, error) {
	cfg := s.config()
	tableIdent, err := quoteSQLIdent(cfg.duckDBTable)
	if err != nil {
		return 0, err
	}
	rawIdent, err := quoteSQLIdent(cfg.duckDBRawColumn)
	if err != nil {
		rawIdent, err = quoteSQLIdent("raw")
		if err != nil {
			return 0, err
		}
	}
	predicate, ownershipArgs := ownershipDeletePredicate(scope)

	if !encryptionEnabled(cfg.storageEncryptionKey) {
		query := fmt.Sprintf(`DELETE FROM %s WHERE (user_id = ? OR %s LIKE ? ESCAPE '\')%s`, tableIdent, rawIdent, predicate)
		args := append([]any{userID, fmt.Sprintf("%%\"user_id\":\"%s\"%%", escapeLIKE(userID))}, ownershipArgs...)

		result, err := s.queryDB.ExecContext(ctx, query, args...)
		if err != nil {
			return 0, err
		}

		rowsAffected, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}

		return rowsAffected, nil
	}

	// 1. Delete rows matching the projected user_id column directly within scope.
	projectedQuery := fmt.Sprintf(`DELETE FROM %s WHERE user_id = ?%s`, tableIdent, predicate)
	projectedArgs := append([]any{userID}, ownershipArgs...)
	projectedRes, err := s.queryDB.ExecContext(ctx, projectedQuery, projectedArgs...)
	if err != nil {
		return 0, err
	}
	totalDeleted, err := projectedRes.RowsAffected()
	if err != nil {
		return 0, err
	}

	// 2. Scan legacy/unprojected encrypted rows within scope where user_id is null
	// or empty, decrypt raw payloads in memory, and collect matching event_ids.
	selectQuery := fmt.Sprintf(
		`SELECT event_id, %s FROM %s WHERE (user_id IS NULL OR user_id = '') AND %s IS NOT NULL%s`,
		rawIdent, tableIdent, rawIdent, predicate,
	)
	rows, err := s.queryDB.QueryContext(ctx, selectQuery, ownershipArgs...)
	if err != nil {
		return totalDeleted, err
	}

	seen := make(map[string]struct{})
	var matchingEventIDs []string
	for rows.Next() {
		var eventID sql.NullString
		var rawValue any
		if err := rows.Scan(&eventID, &rawValue); err != nil {
			_ = rows.Close()
			return totalDeleted, err
		}
		if !eventID.Valid || eventID.String == "" {
			continue
		}
		var rawBytes []byte
		switch typed := rawValue.(type) {
		case string:
			rawBytes = []byte(typed)
		case []byte:
			rawBytes = append([]byte(nil), typed...)
		default:
			continue
		}
		plain, err := duckdbsink.DecryptRaw(rawBytes, cfg.storageEncryptionKey)
		if err != nil {
			logJSON("warn", "deletion_raw_decrypt_failed", map[string]any{
				"error": err.Error(),
			})
			continue
		}
		if !rawPayloadMatchesUserID(plain, userID) {
			continue
		}
		if _, dup := seen[eventID.String]; !dup {
			seen[eventID.String] = struct{}{}
			matchingEventIDs = append(matchingEventIDs, eventID.String)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return totalDeleted, err
	}
	// Explicitly close rows before issuing DELETEs so single-connection DuckDB
	// pools (max_open_conns=1) cannot deadlock.
	if err := rows.Close(); err != nil {
		return totalDeleted, err
	}

	// 3. Delete matched encrypted rows by event_id within the authorized scope.
	for start := 0; start < len(matchingEventIDs); start += deleteEventIDBatchCap {
		end := start + deleteEventIDBatchCap
		if end > len(matchingEventIDs) {
			end = len(matchingEventIDs)
		}
		batch := matchingEventIDs[start:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")
		deleteQuery := fmt.Sprintf(`DELETE FROM %s WHERE event_id IN (%s)%s`, tableIdent, placeholders, predicate)
		deleteArgs := make([]any, 0, len(batch)+len(ownershipArgs))
		for _, id := range batch {
			deleteArgs = append(deleteArgs, id)
		}
		deleteArgs = append(deleteArgs, ownershipArgs...)
		res, err := s.queryDB.ExecContext(ctx, deleteQuery, deleteArgs...)
		if err != nil {
			return totalDeleted, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return totalDeleted, err
		}
		totalDeleted += affected
	}

	return totalDeleted, nil
}

func rawPayloadMatchesUserID(raw []byte, userID string) bool {
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return false
	}
	if v, ok := payload["user_id"].(string); ok && v == userID {
		return true
	}
	if attrs, ok := payload["attributes"].(map[string]any); ok {
		if v, ok := attrs["user_id"].(string); ok && v == userID {
			return true
		}
	}
	return false
}

// deleteEvent deletes a specific event by ID.
func (s *collectorState) deleteEvent(ctx context.Context, eventID string, scope *publichttp.AuthorizedCollector) (int64, error) {
	tableIdent, err := quoteSQLIdent(s.config().duckDBTable)
	if err != nil {
		return 0, err
	}
	predicate, ownershipArgs := ownershipDeletePredicate(scope)
	query := fmt.Sprintf(`DELETE FROM %s WHERE event_id = ?%s`, tableIdent, predicate)
	args := append([]any{eventID}, ownershipArgs...)

	result, err := s.queryDB.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}

	return rowsAffected, nil
}

// getTenantIDFromPath extracts the tenant ID from the URL path
func getTenantIDFromPath(path string) string {
	parts := strings.Split(path, "/by-tenant/")
	if len(parts) == 2 {
		return strings.TrimSpace(parts[1])
	}
	return ""
}

// getUserIDFromPath extracts the user ID from the URL path
func getUserIDFromPath(path string) string {
	parts := strings.Split(path, "/by-user/")
	if len(parts) == 2 {
		return strings.TrimSpace(parts[1])
	}
	return ""
}
