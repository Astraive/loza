package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	transportcontracts "github.com/astraive/loza/spec/transport/contracts"
	"github.com/rs/zerolog/log"
)

type eventsFetchStorageConfig struct {
	ConnectionName string
	Backend        string
	Table          string
	RawColumn      string
	StoreRaw       bool
	EncryptRaw     bool
	EncryptKey     string
	Schema         map[string]string
	ColumnTypes    map[string]string
}

type eventsFetchQueryPlan struct {
	SQL              string
	Args             []any
	ProjectedColumns []string
	ColumnToPath     map[string]string
	StorageMode      string
}

// HandleEventsFetch handles POST /v1/events/fetch (and scoped
// /collectors/{collector}/v1/events/fetch) for canonical wide-event catch-up
// and filtered lookups.
func (s *collectorState) HandleEventsFetch(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok || strings.TrimSpace(scope.Name) == "" {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}

	requestID := fmt.Sprintf("evt_%d", time.Now().UTC().UnixNano())
	var req transportcontracts.CollectorEventsFetchRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "payload_too_large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request", "message": err.Error()})
		return
	}
	if err := req.Validate(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_request", "message": err.Error()})
		return
	}

	scopeCollector := strings.TrimSpace(scope.Name)
	scopeEnv := strings.TrimSpace(scope.Environment)
	reqEnv := strings.TrimSpace(req.Environment)
	if scopeEnv != "" && reqEnv != "" && reqEnv != scopeEnv {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "environment_scope_mismatch"})
		return
	}
	effectiveEnv := scopeEnv
	if effectiveEnv == "" {
		effectiveEnv = reqEnv
	}

	connection, queryTimeout, err := s.databaseConnection(req.Connection)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "connection_not_found"})
		return
	}

	storageCfg := s.resolveEventsFetchStorage(req.Connection, connection)
	limit := req.Limit
	if limit <= 0 {
		limit = transportcontracts.DefaultCollectorEventsFetchLimit
	}
	if limit > transportcontracts.MaxCollectorEventsFetchLimit {
		limit = transportcontracts.MaxCollectorEventsFetchLimit
	}

	plan, err := buildEventsFetchQuery(storageCfg, req, scopeCollector, effectiveEnv, limit)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_fetch_query", "message": err.Error()})
		return
	}
	if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
		log.Error().Err(err).Str("request_id", requestID).Msg("events fetch query failed validation")
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_query_plan"})
		return
	}

	ctx, cancel := database.BoundedContext(r.Context(), queryTimeout)
	defer cancel()

	start := time.Now()
	probeLimit := limit + 1
	queryResult, err := connection.QueryWithLimit(ctx, probeLimit, plan.SQL, plan.Args...)
	if err != nil {
		if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
			return
		}
		log.Error().Err(err).Str("request_id", requestID).Msg("events fetch query failed")
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "query_failed", "request_id": requestID})
		return
	}

	hasMore := false
	rows := queryResult.Rows
	if len(rows) > limit {
		hasMore = true
		rows = rows[:limit]
	}

	events, err := materializeCanonicalEvents(storageCfg, plan, queryResult.Columns, rows)
	if err != nil {
		log.Error().Err(err).Str("request_id", requestID).Msg("events fetch materialization failed")
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "event_decode_failed", "request_id": requestID})
		return
	}

	var nextCursor *transportcontracts.CollectorEventCursor
	if len(events) > 0 {
		last := events[len(events)-1]
		ts := stringValue(last["timestamp"])
		id := stringValue(last["event_id"])
		if id == "" {
			id = stringValue(last["id"])
		}
		if ts != "" || id != "" {
			nextCursor = &transportcontracts.CollectorEventCursor{
				Timestamp: ts,
				EventID:   id,
			}
		}
	}

	resp := transportcontracts.CollectorEventsFetchResponse{
		SchemaVersion: transportcontracts.CollectorEventsFetchSchemaVersionV1,
		Connection:    storageCfg.ConnectionName,
		Backend:       storageCfg.Backend,
		StorageMode:   plan.StorageMode,
		Events:        events,
		Count:         len(events),
		HasMore:       hasMore,
		NextCursor:    nextCursor,
		DurationMS:    time.Since(start).Milliseconds(),
	}
	if err := resp.Validate(); err != nil {
		log.Error().Err(err).Str("request_id", requestID).Msg("events fetch response contract validation failed")
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "invalid_response_contract", "request_id": requestID})
		return
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *collectorState) resolveEventsFetchStorage(requestedName string, connection database.Connection) eventsFetchStorageConfig {
	cfg := s.config()
	name := strings.TrimSpace(requestedName)
	if name == "" && cfg.storageConnection != "" {
		name = cfg.storageConnection
	}
	if name == "" && connection != nil {
		name = strings.TrimSpace(connection.Metadata().Name)
	}

	for _, configured := range cfg.databaseConnections {
		if configured.name != name {
			continue
		}
		backend := strings.ToLower(strings.TrimSpace(configured.backend))
		if backend == "" && connection != nil {
			backend = strings.ToLower(strings.TrimSpace(connection.Backend()))
		}
		table := strings.TrimSpace(configured.table)
		if table == "" && connection != nil {
			table = strings.TrimSpace(connection.Metadata().Table)
		}
		if table == "" {
			table = defaultTableForBackend(backend)
		}
		rawColumn := strings.TrimSpace(configured.rawColumn)
		if rawColumn == "" {
			rawColumn = "raw"
		}
		schema := copyStringMap(configured.schema)
		colTypes := copyStringMap(configured.columnTypes)
		if backend == "duckdb" && len(schema) == 0 {
			schema = copyStringMap(defaultIdentityDuckDBSchema)
			colTypes = copyStringMap(defaultIdentityDuckDBColumnTypes)
		}
		encryptRaw := backend == "duckdb" && configured.storeRaw && encryptionEnabled(cfg.storageEncryptionKey)
		return eventsFetchStorageConfig{
			ConnectionName: name,
			Backend:        backend,
			Table:          table,
			RawColumn:      rawColumn,
			StoreRaw:       configured.storeRaw,
			EncryptRaw:     encryptRaw,
			EncryptKey:     cfg.storageEncryptionKey,
			Schema:         schema,
			ColumnTypes:    colTypes,
		}
	}

	backend := "duckdb"
	table := strings.TrimSpace(cfg.duckDBTable)
	connName := name
	if connection != nil {
		if b := strings.ToLower(strings.TrimSpace(connection.Backend())); b != "" {
			backend = b
		}
		if table == "" {
			table = strings.TrimSpace(connection.Metadata().Table)
		}
		if connName == "" {
			connName = strings.TrimSpace(connection.Metadata().Name)
		}
	}
	if table == "" {
		table = defaultTableForBackend(backend)
	}
	rawColumn := strings.TrimSpace(cfg.duckDBRawColumn)
	if rawColumn == "" {
		rawColumn = "raw"
	}

	projectedCfg := withOwnershipProjections(cfg)
	schema := copyStringMap(projectedCfg.duckDBSchema)
	colTypes := copyStringMap(projectedCfg.duckDBColumnTypes)
	if backend == "duckdb" && len(cfg.duckDBSchema) == 0 {
		schema = copyStringMap(defaultIdentityDuckDBSchema)
		colTypes = copyStringMap(defaultIdentityDuckDBColumnTypes)
	}

	return eventsFetchStorageConfig{
		ConnectionName: connName,
		Backend:        backend,
		Table:          table,
		RawColumn:      rawColumn,
		StoreRaw:       cfg.duckDBStoreRaw,
		EncryptRaw:     backend == "duckdb" && cfg.duckDBStoreRaw && encryptionEnabled(cfg.storageEncryptionKey),
		EncryptKey:     cfg.storageEncryptionKey,
		Schema:         schema,
		ColumnTypes:    colTypes,
	}
}

func buildEventsFetchQuery(
	cfg eventsFetchStorageConfig,
	req transportcontracts.CollectorEventsFetchRequest,
	scopeCollector string,
	effectiveEnv string,
	limit int,
) (eventsFetchQueryPlan, error) {
	tableIdent, err := quoteQualifiedSQLIdent(cfg.Table)
	if err != nil {
		return eventsFetchQueryPlan{}, fmt.Errorf("invalid table name: %w", err)
	}

	logicalToPhysical := make(map[string]string, len(cfg.Schema))
	physicalCols := make([]string, 0, len(cfg.Schema))
	for col := range cfg.Schema {
		physicalCols = append(physicalCols, col)
	}
	slices.Sort(physicalCols)
	for _, col := range physicalCols {
		logical := strings.TrimSpace(cfg.Schema[col])
		if logical == "" {
			continue
		}
		if _, exists := logicalToPhysical[logical]; !exists {
			logicalToPhysical[logical] = col
		}
	}

	rawIdent := ""
	if cfg.StoreRaw {
		rawIdent, err = quoteSQLIdent(cfg.RawColumn)
		if err != nil {
			return eventsFetchQueryPlan{}, fmt.Errorf("invalid raw column name: %w", err)
		}
	}

	fieldExpr := func(logical string, fieldKind string) (string, error) {
		if phys, ok := logicalToPhysical[logical]; ok {
			return quoteSQLIdent(phys)
		}
		if logical == "timestamp" && (cfg.Backend == "postgres" || cfg.Backend == "postgresql" || cfg.Backend == "clickhouse") {
			return quoteSQLIdent("ts")
		}
		if cfg.StoreRaw && !cfg.EncryptRaw {
			if !isValidLQLFieldName(logical) {
				return "", fmt.Errorf("invalid logical field %q", logical)
			}
			switch cfg.Backend {
			case "postgres", "postgresql":
				if fieldKind == "float" {
					return fmt.Sprintf("NULLIF((%s->>%s), '')::DOUBLE PRECISION", rawIdent, quoteSQLString(logical)), nil
				}
				return fmt.Sprintf("(%s->>%s)", rawIdent, quoteSQLString(logical)), nil
			case "clickhouse":
				if fieldKind == "float" {
					return fmt.Sprintf("JSONExtractFloat(%s, %s)", rawIdent, quoteSQLString(logical)), nil
				}
				return fmt.Sprintf("JSONExtractString(%s, %s)", rawIdent, quoteSQLString(logical)), nil
			default:
				if fieldKind == "float" {
					return fmt.Sprintf("CAST(json_extract(%s, %s) AS DOUBLE)", rawIdent, quoteSQLString("$."+logical)), nil
				}
				return fmt.Sprintf("json_extract_string(%s, %s)", rawIdent, quoteSQLString("$."+logical)), nil
			}
		}
		return "", fmt.Errorf("filter field %q is not projected on connection %q", logical, cfg.ConnectionName)
	}

	var args []any
	bind := func(val any, chType string) string {
		idx := len(args)
		args = append(args, val)
		switch cfg.Backend {
		case "postgres", "postgresql":
			return fmt.Sprintf("$%d", idx+1)
		case "clickhouse":
			return fmt.Sprintf("{p%d:%s}", idx, chType)
		default:
			return "?"
		}
	}

	tsIsTimestamp := true
	if tsType, ok := cfg.ColumnTypes["timestamp"]; ok && strings.TrimSpace(tsType) != "" {
		tsIsTimestamp = sqlTypeToLQLFieldType(tsType) == "timestamp"
	} else if phys, ok := logicalToPhysical["timestamp"]; ok {
		if tsType, ok := cfg.ColumnTypes[phys]; ok && strings.TrimSpace(tsType) != "" {
			tsIsTimestamp = sqlTypeToLQLFieldType(tsType) == "timestamp"
		}
	}
	bindTimestamp := func(raw string) (string, error) {
		parsed, err := parseFetchTimestamp(raw)
		if err != nil {
			return "", err
		}
		if !tsIsTimestamp {
			return bind(parsed.UTC().Format(time.RFC3339Nano), "String"), nil
		}
		return bind(parsed.UTC(), "DateTime64(3)"), nil
	}

	var conditions []string

	// Mandatory collector ownership scope predicate.
	collectorExpr, err := fieldExpr(collectorOwnershipColumn, "string")
	if err != nil {
		return eventsFetchQueryPlan{}, err
	}
	conditions = append(conditions, fmt.Sprintf("%s = %s", collectorExpr, bind(scopeCollector, "String")))

	// Mandatory environment scope predicate when X-Loza-Env or explicit filter is set.
	if effectiveEnv != "" {
		envExpr, err := fieldExpr(environmentOwnershipColumn, "string")
		if err != nil {
			return eventsFetchQueryPlan{}, err
		}
		conditions = append(conditions, fmt.Sprintf("%s = %s", envExpr, bind(effectiveEnv, "String")))
	}

	stringFilters := []struct {
		field string
		value string
	}{
		{field: "event_id", value: strings.TrimSpace(req.EventID)},
		{field: "trace_id", value: strings.TrimSpace(req.TraceID)},
		{field: "incident_id", value: strings.TrimSpace(req.IncidentID)},
		{field: "service", value: strings.TrimSpace(req.Service)},
		{field: "event", value: strings.TrimSpace(req.Event)},
		{field: "outcome", value: strings.TrimSpace(req.Outcome)},
		{field: "level", value: strings.TrimSpace(req.Level)},
		{field: "release", value: strings.TrimSpace(req.Release)},
	}
	for _, f := range stringFilters {
		if f.value == "" {
			continue
		}
		expr, err := fieldExpr(f.field, "string")
		if err != nil {
			return eventsFetchQueryPlan{}, err
		}
		conditions = append(conditions, fmt.Sprintf("%s = %s", expr, bind(f.value, "String")))
	}

	if req.MinDurationMs != nil {
		expr, err := fieldExpr("duration_ms", "float")
		if err != nil {
			return eventsFetchQueryPlan{}, err
		}
		conditions = append(conditions, fmt.Sprintf("%s >= %s", expr, bind(*req.MinDurationMs, "Float64")))
	}
	if req.MaxDurationMs != nil {
		expr, err := fieldExpr("duration_ms", "float")
		if err != nil {
			return eventsFetchQueryPlan{}, err
		}
		conditions = append(conditions, fmt.Sprintf("%s <= %s", expr, bind(*req.MaxDurationMs, "Float64")))
	}

	tsExpr, err := fieldExpr("timestamp", "timestamp")
	if err != nil {
		return eventsFetchQueryPlan{}, err
	}
	eventIDExpr, err := fieldExpr("event_id", "string")
	if err != nil {
		return eventsFetchQueryPlan{}, err
	}

	if from := strings.TrimSpace(req.From); from != "" {
		p, err := bindTimestamp(from)
		if err != nil {
			return eventsFetchQueryPlan{}, fmt.Errorf("invalid from timestamp: %w", err)
		}
		conditions = append(conditions, fmt.Sprintf("%s >= %s", tsExpr, p))
	}
	if to := strings.TrimSpace(req.To); to != "" {
		p, err := bindTimestamp(to)
		if err != nil {
			return eventsFetchQueryPlan{}, fmt.Errorf("invalid to timestamp: %w", err)
		}
		conditions = append(conditions, fmt.Sprintf("%s <= %s", tsExpr, p))
	}

	if req.After != nil && strings.TrimSpace(req.After.Timestamp) != "" {
		afterTS := strings.TrimSpace(req.After.Timestamp)
		afterID := strings.TrimSpace(req.After.EventID)
		pTS1, err := bindTimestamp(afterTS)
		if err != nil {
			return eventsFetchQueryPlan{}, fmt.Errorf("invalid after.timestamp: %w", err)
		}
		if afterID != "" {
			pTS2, err := bindTimestamp(afterTS)
			if err != nil {
				return eventsFetchQueryPlan{}, fmt.Errorf("invalid after.timestamp: %w", err)
			}
			pID := bind(afterID, "String")
			conditions = append(conditions, fmt.Sprintf("(%s > %s OR (%s = %s AND %s > %s))", tsExpr, pTS1, tsExpr, pTS2, eventIDExpr, pID))
		} else {
			conditions = append(conditions, fmt.Sprintf("%s > %s", tsExpr, pTS1))
		}
	}

	orderDir := "ASC"
	if strings.EqualFold(strings.TrimSpace(req.Order), transportcontracts.CollectorEventsOrderDesc) {
		orderDir = "DESC"
	}

	plan := eventsFetchQueryPlan{}
	var selectExprs []string
	if cfg.StoreRaw {
		plan.StorageMode = transportcontracts.CollectorEventsStorageModeRaw
		selectExprs = []string{rawIdent}
	} else {
		plan.StorageMode = transportcontracts.CollectorEventsStorageModeProjected
		if len(physicalCols) == 0 {
			return eventsFetchQueryPlan{}, fmt.Errorf("connection %q has no projected columns configured", cfg.ConnectionName)
		}
		plan.ProjectedColumns = make([]string, 0, len(physicalCols))
		plan.ColumnToPath = make(map[string]string, len(physicalCols))
		for _, col := range physicalCols {
			quoted, err := quoteSQLIdent(col)
			if err != nil {
				return eventsFetchQueryPlan{}, fmt.Errorf("invalid projected column %q: %w", col, err)
			}
			selectExprs = append(selectExprs, quoted)
			plan.ProjectedColumns = append(plan.ProjectedColumns, col)
			plan.ColumnToPath[col] = strings.TrimSpace(cfg.Schema[col])
		}
	}

	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(strings.Join(selectExprs, ", "))
	b.WriteString(" FROM ")
	b.WriteString(tableIdent)
	if len(conditions) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(conditions, " AND "))
	}
	b.WriteString(fmt.Sprintf(" ORDER BY %s %s, %s %s", tsExpr, orderDir, eventIDExpr, orderDir))
	b.WriteString(" LIMIT ")
	b.WriteString(strconv.Itoa(limit + 1))
	if req.Offset > 0 {
		b.WriteString(" OFFSET ")
		b.WriteString(strconv.Itoa(req.Offset))
	}

	plan.SQL = b.String()
	plan.Args = args
	return plan, nil
}

func materializeCanonicalEvents(
	cfg eventsFetchStorageConfig,
	plan eventsFetchQueryPlan,
	columns []string,
	rows [][]any,
) ([]map[string]any, error) {
	events := make([]map[string]any, 0, len(rows))
	if plan.StorageMode == transportcontracts.CollectorEventsStorageModeRaw {
		for _, row := range rows {
			if len(row) == 0 || row[0] == nil {
				return nil, fmt.Errorf("raw column value is null")
			}
			rawBytes, err := rawColumnBytes(row[0])
			if err != nil {
				return nil, err
			}
			if cfg.EncryptRaw {
				rawBytes, err = duckdbsink.DecryptRaw(rawBytes, cfg.EncryptKey)
				if err != nil {
					return nil, fmt.Errorf("decrypt raw event: %w", err)
				}
			}
			var payload map[string]any
			if err := json.Unmarshal(rawBytes, &payload); err != nil {
				return nil, fmt.Errorf("decode raw event json: %w", err)
			}
			normalizeCanonicalEventMap(payload)
			events = append(events, payload)
		}
		return events, nil
	}

	for _, row := range rows {
		payload := synthesizeCanonicalEventFromProjection(columns, row, plan.ColumnToPath)
		events = append(events, payload)
	}
	return events, nil
}

func rawColumnBytes(value any) ([]byte, error) {
	switch typed := value.(type) {
	case string:
		return []byte(typed), nil
	case []byte:
		return typed, nil
	case map[string]any:
		return json.Marshal(typed)
	default:
		return nil, fmt.Errorf("unsupported raw column value type %T", value)
	}
}

func normalizeCanonicalEventMap(payload map[string]any) {
	if payload == nil {
		return
	}
	if strings.TrimSpace(stringValue(payload["schema_version"])) == "" {
		payload["schema_version"] = "v1"
	}
	if strings.TrimSpace(stringValue(payload["event_version"])) == "" {
		payload["event_version"] = "v1"
	}
	if strings.TrimSpace(stringValue(payload["version"])) == "" {
		payload["version"] = "1"
	}
	if strings.TrimSpace(stringValue(payload["kind"])) == "" {
		payload["kind"] = "event"
	}
	if strings.TrimSpace(stringValue(payload["id"])) == "" {
		if eventID := strings.TrimSpace(stringValue(payload["event_id"])); eventID != "" {
			payload["id"] = eventID
		}
	}
	if strings.TrimSpace(stringValue(payload["event_id"])) == "" {
		if id := strings.TrimSpace(stringValue(payload["id"])); id != "" {
			payload["event_id"] = id
		}
	}
	if ts, ok := payload["timestamp"].(time.Time); ok {
		payload["timestamp"] = ts.UTC().Format(time.RFC3339Nano)
	}
}

func synthesizeCanonicalEventFromProjection(columns []string, values []any, columnToPath map[string]string) map[string]any {
	payload := make(map[string]any, len(columns)+4)
	for i, col := range columns {
		if i >= len(values) || values[i] == nil {
			continue
		}
		path := columnToPath[col]
		if path == "" {
			path = col
		}
		val := normalizeProjectedValue(path, values[i])
		if val == nil {
			continue
		}
		setNestedField(payload, path, val)
	}

	// Mirror flat HTTP shorthands into nested http object when projected flat.
	mirrorHTTPField(payload, "method", "method")
	mirrorHTTPField(payload, "path", "path")
	mirrorHTTPField(payload, "status_code", "status_code")

	normalizeCanonicalEventMap(payload)
	if strings.TrimSpace(stringValue(payload["event"])) == "" {
		payload["event"] = "event"
	}
	if strings.TrimSpace(stringValue(payload["service"])) == "" {
		payload["service"] = "unknown"
	}
	return payload
}

func normalizeProjectedValue(path string, value any) any {
	switch typed := value.(type) {
	case time.Time:
		return typed.UTC().Format(time.RFC3339Nano)
	case string:
		trimmed := strings.TrimSpace(typed)
		switch path {
		case "level", "outcome", "partial_reason", "event_state":
			if trimmed == "" {
				return nil
			}
		}
		return typed
	case int:
		if path == "status_code" || path == "http.status_code" {
			if typed < 100 || typed > 599 {
				return nil
			}
		}
		return typed
	case int32:
		if path == "status_code" || path == "http.status_code" {
			if typed < 100 || typed > 599 {
				return nil
			}
		}
		return int64(typed)
	case int64:
		if path == "status_code" || path == "http.status_code" {
			if typed < 100 || typed > 599 {
				return nil
			}
		}
		return typed
	case float64:
		if path == "status_code" || path == "http.status_code" {
			if typed < 100 || typed > 599 {
				return nil
			}
			return int64(typed)
		}
		return typed
	default:
		return value
	}
}

func setNestedField(dst map[string]any, dottedPath string, value any) {
	parts := strings.Split(dottedPath, ".")
	if len(parts) == 1 {
		dst[dottedPath] = value
		return
	}
	current := dst
	for i := 0; i < len(parts)-1; i++ {
		seg := parts[i]
		next, ok := current[seg].(map[string]any)
		if !ok {
			next = make(map[string]any)
			current[seg] = next
		}
		current = next
	}
	current[parts[len(parts)-1]] = value
}

func mirrorHTTPField(payload map[string]any, flatKey, httpKey string) {
	val, exists := payload[flatKey]
	if !exists || val == nil {
		return
	}
	if s, ok := val.(string); ok && strings.TrimSpace(s) == "" {
		return
	}
	httpMap, ok := payload["http"].(map[string]any)
	if !ok {
		httpMap = make(map[string]any)
		payload["http"] = httpMap
	}
	if _, already := httpMap[httpKey]; !already {
		httpMap[httpKey] = val
	}
}

func quoteQualifiedSQLIdent(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", fmt.Errorf("sql identifier cannot be empty")
	}
	parts := strings.Split(name, ".")
	quoted := make([]string, len(parts))
	for i, part := range parts {
		q, err := quoteSQLIdent(part)
		if err != nil {
			return "", err
		}
		quoted[i] = q
	}
	return strings.Join(quoted, "."), nil
}

func copyStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return make(map[string]string)
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func parseFetchTimestamp(value string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse("2006-01-02T15:04:05", value); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, fmt.Errorf("invalid timestamp %q", value)
}
