package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	serverruntime "github.com/astraive/loza/collector/internal/server"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
)

func (s *collectorState) queryTailHistory(ctx context.Context, filters serverruntime.TailFilters) ([][]byte, error) {
	filters = tailFiltersWithAuthorizedScope(ctx, filters)
	if s.queryDB == nil {
		return nil, nil
	}
	rawIdent, err := quoteSQLIdent(s.config().duckDBRawColumn)
	if err != nil {
		return nil, err
	}
	tableIdent, err := quoteSQLIdent(s.config().duckDBTable)
	if err != nil {
		return nil, err
	}
	tsColumn, err := s.tailTimestampColumn()
	if err != nil {
		return nil, err
	}
	tsIdent, err := quoteSQLIdent(tsColumn)
	if err != nil {
		return nil, err
	}
	if encryptionEnabled(s.config().storageEncryptionKey) {
		return s.queryEncryptedTailHistory(ctx, filters, rawIdent, tableIdent, tsIdent)
	}
	idExpr := fmt.Sprintf("coalesce(json_extract_string(%s, '$.event_id'), json_extract_string(%s, '$.id'), '')", rawIdent, rawIdent)
	conds := make([]string, 0, 8)
	if !filters.Since.IsZero() {
		since := quoteSQLString(filters.Since.UTC().Format(time.RFC3339Nano))
		if filters.AfterEventID != "" {
			conds = append(conds, fmt.Sprintf("(%s > TIMESTAMP %s OR (%s = TIMESTAMP %s AND %s > %s))", tsIdent, since, tsIdent, since, idExpr, quoteSQLString(filters.AfterEventID)))
		} else {
			conds = append(conds, fmt.Sprintf("%s >= TIMESTAMP %s", tsIdent, since))
		}
	} else if filters.AfterEventID != "" {
		conds = append(conds, fmt.Sprintf("%s > %s", idExpr, quoteSQLString(filters.AfterEventID)))
	}
	if filters.Collector != "" {
		conds = append(conds, fmt.Sprintf("json_extract_string(%s, '$.collector') = %s", rawIdent, quoteSQLString(filters.Collector)))
	}
	if filters.Environment != "" {
		conds = append(conds, fmt.Sprintf("json_extract_string(%s, '$.environment') = %s", rawIdent, quoteSQLString(filters.Environment)))
	}
	if filters.Service != "" {
		conds = append(conds, fmt.Sprintf("json_extract_string(%s, '$.service') = %s", rawIdent, quoteSQLString(filters.Service)))
	}
	if filters.Kind != "" {
		conds = append(conds, fmt.Sprintf("json_extract_string(%s, '$.kind') = %s", rawIdent, quoteSQLString(filters.Kind)))
	}
	if filters.Level != "" {
		conds = append(conds, fmt.Sprintf("lower(json_extract_string(%s, '$.level')) = %s", rawIdent, quoteSQLString(strings.ToLower(filters.Level))))
	}
	if filters.TraceID != "" {
		conds = append(conds, fmt.Sprintf("json_extract_string(%s, '$.trace_id') = %s", rawIdent, quoteSQLString(filters.TraceID)))
	}
	if filters.IncidentID != "" {
		conds = append(conds, fmt.Sprintf("json_extract_string(%s, '$.incident_id') = %s", rawIdent, quoteSQLString(filters.IncidentID)))
	}

	query := fmt.Sprintf("SELECT %s FROM %s", rawIdent, tableIdent)
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += fmt.Sprintf(" ORDER BY %s ASC, %s ASC LIMIT %d", tsIdent, idExpr, filters.Limit)

	rows, err := s.queryDB.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out [][]byte
	for rows.Next() {
		raw, err := scanRawRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return out, rows.Err()
}

func tailSchemaColumn(schema map[string]string, targetPath string) (string, bool) {
	var candidates []string
	for col, path := range schema {
		if path == targetPath {
			candidates = append(candidates, col)
		}
	}
	if len(candidates) == 0 {
		return "", false
	}
	sort.Strings(candidates)
	return candidates[0], true
}

func buildEncryptedTailHistoryQuery(
	cfg collectorConfig,
	filters serverruntime.TailFilters,
	rawIdent string,
	tableIdent string,
	tsIdent string,
) (string, error) {
	conds := make([]string, 0, 3)
	if !filters.Since.IsZero() {
		since := quoteSQLString(filters.Since.UTC().Format(time.RFC3339Nano))
		conds = append(conds, fmt.Sprintf("%s >= TIMESTAMP %s", tsIdent, since))
	}
	if filters.Collector != "" {
		if col, ok := tailSchemaColumn(cfg.duckDBSchema, collectorOwnershipColumn); ok {
			colIdent, err := quoteSQLIdent(col)
			if err != nil {
				return "", err
			}
			conds = append(conds, fmt.Sprintf("%s = %s", colIdent, quoteSQLString(filters.Collector)))
		}
	}
	if filters.Environment != "" {
		if col, ok := tailSchemaColumn(cfg.duckDBSchema, environmentOwnershipColumn); ok {
			colIdent, err := quoteSQLIdent(col)
			if err != nil {
				return "", err
			}
			conds = append(conds, fmt.Sprintf("%s = %s", colIdent, quoteSQLString(filters.Environment)))
		}
	}

	query := fmt.Sprintf("SELECT %s FROM %s", rawIdent, tableIdent)
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += fmt.Sprintf(" ORDER BY %s ASC", tsIdent)
	return query, nil
}

func (s *collectorState) queryEncryptedTailHistory(
	ctx context.Context,
	filters serverruntime.TailFilters,
	rawIdent string,
	tableIdent string,
	tsIdent string,
) ([][]byte, error) {
	cfg := s.config()
	query, err := buildEncryptedTailHistoryQuery(cfg, filters, rawIdent, tableIdent, tsIdent)
	if err != nil {
		return nil, err
	}
	rows, err := s.queryDB.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([][]byte, 0, filters.Limit)
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		encrypted, err := scanRawRow(rows)
		if err != nil {
			return nil, err
		}
		raw, err := duckdbsink.DecryptRaw(encrypted, cfg.storageEncryptionKey)
		if err != nil {
			// One corrupt row or a row encrypted with a stale key must not make
			// the whole tail history unavailable. Log and skip it.
			logJSON("warn", "tail_history_decrypt_failed", map[string]any{
				"error": err.Error(),
			})
			continue
		}
		if !rawMatchesTailCursor(raw, filters) || !rawMatchesTailFilters(raw, filters) {
			continue
		}
		out = append(out, raw)
		if len(out) == filters.Limit {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, rows.Err()
}

func rawMatchesTailCursor(raw []byte, filters serverruntime.TailFilters) bool {
	if filters.Since.IsZero() && filters.AfterEventID == "" {
		return true
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return false
	}
	eventID := stringValue(payload["event_id"])
	if eventID == "" {
		eventID = stringValue(payload["id"])
	}
	if filters.Since.IsZero() {
		return eventID > filters.AfterEventID
	}
	eventTime, err := time.Parse(time.RFC3339Nano, stringValue(payload["timestamp"]))
	if err != nil || eventTime.Before(filters.Since) {
		return false
	}
	return !eventTime.Equal(filters.Since) || filters.AfterEventID == "" || eventID > filters.AfterEventID
}

// tailTimestampColumn resolves the single column projected from the "timestamp"
// path. Map iteration order in Go is randomized, so returning the first match
// makes ORDER BY/WHERE selection nondeterministic when a (mis)configuration maps
// more than one column to that path. Resolve deterministically and surface the
// ambiguity as an error instead of silently picking a varying column.
func (s *collectorState) tailTimestampColumn() (string, error) {
	var candidates []string
	for col, path := range s.config().duckDBSchema {
		if path == "timestamp" {
			candidates = append(candidates, col)
		}
	}
	switch len(candidates) {
	case 0:
		return "timestamp", nil
	case 1:
		return candidates[0], nil
	default:
		sort.Strings(candidates)
		return "", fmt.Errorf("ambiguous timestamp column: %d columns map to the timestamp path (%s)", len(candidates), strings.Join(candidates, ", "))
	}
}

func scanRawRow(rows *sql.Rows) ([]byte, error) {
	var rawValue any
	if err := rows.Scan(&rawValue); err != nil {
		return nil, err
	}
	switch typed := rawValue.(type) {
	case string:
		return []byte(typed), nil
	case []byte:
		return append([]byte(nil), typed...), nil
	default:
		return nil, fmt.Errorf("unsupported raw row type %T", rawValue)
	}
}

func rawMatchesTailFilters(raw []byte, filters serverruntime.TailFilters) bool {
	return serverruntime.RawMatchesTailFilters(raw, filters)
}

func writeNDJSONFrame(w *bufio.Writer, raw []byte) error {
	if _, err := w.Write(raw); err != nil {
		return err
	}
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		if err := w.WriteByte('\n'); err != nil {
			return err
		}
	}
	return w.Flush()
}

func streamHistoryToWriter(ctx context.Context, writer io.Writer, rows [][]byte) error {
	bw := bufio.NewWriter(writer)
	for _, raw := range rows {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if err := writeNDJSONFrame(bw, raw); err != nil {
			return err
		}
	}
	return nil
}

func (s *collectorState) TailHistory(ctx context.Context, filters serverruntime.TailFilters) ([][]byte, error) {
	return s.queryTailHistory(ctx, filters)
}

func (s *collectorState) TailMatches(ctx context.Context, raw []byte, filters serverruntime.TailFilters) bool {
	return rawMatchesTailFilters(raw, tailFiltersWithAuthorizedScope(ctx, filters))
}

func tailFiltersWithAuthorizedScope(ctx context.Context, filters serverruntime.TailFilters) serverruntime.TailFilters {
	if scope, ok := publichttp.AuthorizedCollectorFromContext(ctx); ok {
		filters.Collector = scope.Name
		filters.Environment = scope.Environment
	}
	return filters
}

func (s *collectorState) AddTailSubscriber(ch chan []byte) {
	s.addTailSubscriber(ch)
}

func (s *collectorState) RemoveTailSubscriber(ch chan []byte) {
	s.removeTailSubscriber(ch)
}
