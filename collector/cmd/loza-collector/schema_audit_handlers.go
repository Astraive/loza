package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	publichttp "github.com/astraive/loza/collector/server/http"
)

type schemaEntryRequest struct {
	SchemaVersion  string   `json:"schema_version"`
	EventVersion   string   `json:"event_version"`
	RequiredFields []string `json:"required_fields"`
}

type piiFindingKey struct {
	Path           string
	Classification string
}

func (s *collectorState) handleSchemaList(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	cfg := s.config()
	writeJSON(w, http.StatusOK, map[string]any{
		"mode":            cfg.schemaMode,
		"schema_version":  cfg.schemaSchemaVersion,
		"event_version":   cfg.schemaEventVersion,
		"registry":        s.schemaRegistrySnapshot(),
		"quarantine_path": cfg.schemaQuarantinePath,
	})
}

func (s *collectorState) handleSchemaDiff(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	entry, ok := decodeSchemaEntryRequest(w, r)
	if !ok {
		return
	}
	current := s.findSchemaRegistryEntry(entry.SchemaVersion, entry.EventVersion)
	currentFields := []string(nil)
	if current != nil {
		currentFields = append(currentFields, current.RequiredFields...)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"schema_version": entry.SchemaVersion,
		"event_version":  entry.EventVersion,
		"current":        currentFields,
		"proposed":       entry.RequiredFields,
		"added":          setDifference(entry.RequiredFields, currentFields),
		"removed":        setDifference(currentFields, entry.RequiredFields),
		"unchanged":      intersection(entry.RequiredFields, currentFields),
	})
}

func (s *collectorState) handleSchemaPublish(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	if !s.requireAdminMutationPermission(w, r, auth.PermSchemaWrite) {
		return
	}
	entry, ok := decodeSchemaEntryRequest(w, r)
	if !ok {
		return
	}

	// Serialize publishes with the reader paths (list, diff and processor
	// setup) under the registry lock, and read/commit the config through the
	// snapshot accessors so a concurrent SIGHUP reload cannot be lost. Mutate
	// only a private deep copy so readers never observe a half-written slice
	// header or a concurrently modified element, and so a failed save leaves
	// both the in-memory registry and disk unchanged (no partial publishes).
	s.schemaRegistryMu.Lock()
	cfg := s.config()
	registry := cloneSchemaRegistry(cfg.schemaRegistry)
	updated := false
	for i := range registry {
		current := &registry[i]
		if current.SchemaVersion == entry.SchemaVersion && current.EventVersion == entry.EventVersion {
			current.RequiredFields = append([]string(nil), entry.RequiredFields...)
			updated = true
			break
		}
	}
	if !updated {
		registry = append(registry, collectorconfig.SchemaRegistryEntry{
			SchemaVersion:  entry.SchemaVersion,
			EventVersion:   entry.EventVersion,
			RequiredFields: append([]string(nil), entry.RequiredFields...),
		})
	}
	if err := saveSchemaRegistryFile(cfg.schemaRegistryFile, registry, cfg.storageEncryptionKey); err != nil {
		s.schemaRegistryMu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "schema_registry_save_failed", "message": err.Error()})
		return
	}
	// Commit only after persistence succeeds, publishing a fresh config
	// snapshot so concurrent readers never see a partial update. Release the
	// registry lock before taking processorMu (processor setup also reads the
	// registry) to keep a consistent lock order with ensureProcessor.
	cfg.schemaRegistry = registry
	s.setConfig(cfg)
	s.schemaRegistryMu.Unlock()

	s.processorMu.Lock()
	if s.processor != nil {
		_ = s.processor.Close()
		s.processor = nil
	}
	s.processorMu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"published":       true,
		"updated":         updated,
		"schema_version":  entry.SchemaVersion,
		"event_version":   entry.EventVersion,
		"required_fields": entry.RequiredFields,
	})
}

func decodeSchemaEntryRequest(w http.ResponseWriter, r *http.Request) (schemaEntryRequest, bool) {
	var entry schemaEntryRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&entry); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_schema_request", "message": err.Error()})
		return schemaEntryRequest{}, false
	}
	entry.SchemaVersion = strings.TrimSpace(entry.SchemaVersion)
	entry.EventVersion = strings.TrimSpace(entry.EventVersion)
	entry.RequiredFields = normalizeFields(entry.RequiredFields)
	if entry.SchemaVersion == "" || entry.EventVersion == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "schema_version_and_event_version_required"})
		return schemaEntryRequest{}, false
	}
	return entry, true
}

func (s *collectorState) findSchemaRegistryEntry(schemaVersion, eventVersion string) *collectorconfig.SchemaRegistryEntry {
	s.schemaRegistryMu.RLock()
	defer s.schemaRegistryMu.RUnlock()
	cfg := s.config()
	for i := range cfg.schemaRegistry {
		entry := &cfg.schemaRegistry[i]
		if entry.SchemaVersion == schemaVersion && entry.EventVersion == eventVersion {
			// Return a copy so callers can use the result after the lock is
			// released without racing with a concurrent publish.
			found := *entry
			found.RequiredFields = append([]string(nil), entry.RequiredFields...)
			return &found
		}
	}
	return nil
}

// schemaRegistrySnapshot returns a deep copy of the schema registry taken
// under the registry lock, so callers can read it without holding the lock.
func (s *collectorState) schemaRegistrySnapshot() []collectorconfig.SchemaRegistryEntry {
	s.schemaRegistryMu.RLock()
	defer s.schemaRegistryMu.RUnlock()
	// Read via config() so a concurrent SIGHUP reload swapping s.cfg cannot
	// race with this snapshot.
	return cloneSchemaRegistry(s.config().schemaRegistry)
}

// cloneSchemaRegistry deep-copies a registry slice, including each entry's
// RequiredFields backing array.
func cloneSchemaRegistry(entries []collectorconfig.SchemaRegistryEntry) []collectorconfig.SchemaRegistryEntry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]collectorconfig.SchemaRegistryEntry, len(entries))
	for i, entry := range entries {
		out[i] = entry
		out[i].RequiredFields = append([]string(nil), entry.RequiredFields...)
	}
	return out
}

type piiAuditRequest struct {
	Limit int `json:"limit"`
}

func (s *collectorState) handlePIIAudit(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	scope, scoped := requestCollectorScope(r)
	if scoped && (scope.Name == "" || scope.Environment == "") {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_required"})
		return
	}

	var req piiAuditRequest
	_ = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req)
	if req.Limit <= 0 || req.Limit > 5000 {
		req.Limit = 500
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	var scopePtr *publichttp.AuthorizedCollector
	if scoped {
		scopePtr = &scope
	}
	findings, scanned, err := s.auditPII(ctx, req.Limit, scopePtr)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "pii_audit_failed", "message": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"scanned":  scanned,
		"findings": findings,
		"count":    len(findings),
	})
}

func (s *collectorState) auditPII(ctx context.Context, limit int, scope *publichttp.AuthorizedCollector) ([]map[string]any, int, error) {
	db := s.queryDB
	var closeDB func()
	if db == nil {
		var err error
		db, err = sql.Open(s.config().duckDBDriver, s.config().duckDBPath)
		if err != nil {
			return nil, 0, err
		}
		closeDB = func() { _ = db.Close() }
	}
	if closeDB != nil {
		defer closeDB()
	}

	var (
		query string
		args  []any
	)
	if scope != nil {
		query = fmt.Sprintf(
			"SELECT %s FROM %s WHERE %s = ? AND %s = ? LIMIT ?",
			mustQuoteSQLIdent(s.config().duckDBRawColumn),
			mustQuoteSQLIdent(s.config().duckDBTable),
			collectorOwnershipColumn,
			environmentOwnershipColumn,
		)
		args = []any{scope.Name, scope.Environment, limit}
	} else {
		query = fmt.Sprintf("SELECT %s FROM %s LIMIT ?", mustQuoteSQLIdent(s.config().duckDBRawColumn), mustQuoteSQLIdent(s.config().duckDBTable))
		args = []any{limit}
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	cfg := s.config()
	blocked := cfg.privacyBlocklistSet
	if blocked == nil && len(cfg.privacyBlocklist) > 0 {
		blocked = buildPrivacyBlocklistSet(cfg.privacyBlocklist)
	}

	agg := map[piiFindingKey]int{}
	scanned := 0
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, scanned, err
		}
		scanned++
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var payload any
		if err := json.Unmarshal([]byte(raw), &payload); err != nil {
			continue
		}
		walkPII(payload, "", blocked, agg)
	}
	if err := rows.Err(); err != nil {
		return nil, scanned, err
	}

	findings := make([]map[string]any, 0, len(agg))
	for key, count := range agg {
		findings = append(findings, map[string]any{
			"path":           key.Path,
			"classification": key.Classification,
			"count":          count,
		})
	}
	slices.SortFunc(findings, func(a, b map[string]any) int {
		return strings.Compare(fmt.Sprint(a["path"]), fmt.Sprint(b["path"]))
	})
	return findings, scanned, nil
}

func walkPII(value any, path string, blocked map[string]struct{}, agg map[piiFindingKey]int) {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			nextPath := key
			if path != "" {
				nextPath = path + "." + key
			}
			if _, ok := blocked[normalizeSensitiveKey(key)]; ok {
				agg[piiFindingKey{Path: nextPath, Classification: "restricted"}]++
			}
			if text, ok := child.(string); ok && secretValuePattern.MatchString(text) {
				agg[piiFindingKey{Path: nextPath, Classification: "confidential"}]++
			}
			walkPII(child, nextPath, blocked, agg)
		}
	case []any:
		for i, child := range typed {
			walkPII(child, fmt.Sprintf("%s[%d]", path, i), blocked, agg)
		}
	}
}

func normalizeFields(fields []string) []string {
	if len(fields) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		if _, ok := seen[field]; ok {
			continue
		}
		seen[field] = struct{}{}
		out = append(out, field)
	}
	slices.Sort(out)
	return out
}

func setDifference(left, right []string) []string {
	rightSet := map[string]struct{}{}
	for _, item := range right {
		rightSet[item] = struct{}{}
	}
	out := make([]string, 0, len(left))
	for _, item := range left {
		if _, ok := rightSet[item]; !ok {
			out = append(out, item)
		}
	}
	return out
}

func intersection(left, right []string) []string {
	rightSet := map[string]struct{}{}
	for _, item := range right {
		rightSet[item] = struct{}{}
	}
	out := make([]string, 0, len(left))
	for _, item := range left {
		if _, ok := rightSet[item]; ok {
			out = append(out, item)
		}
	}
	return out
}

func mustQuoteSQLIdent(value string) string {
	quoted, err := quoteSQLIdent(value)
	if err != nil {
		return `""`
	}
	return quoted
}

// Blueprint represents a user-defined schema blueprint
type Blueprint struct {
	Name    string                     `json:"name"`
	Columns map[string]BlueprintColumn `json:"columns"`
}

// BlueprintColumn defines a single column in a blueprint
type BlueprintColumn struct {
	JSONPath   string `json:"json_path"`
	DuckDBType string `json:"duckdb_type"`
}

func (s *collectorState) handleBlueprintPublish(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	if !s.requireAdminMutationPermission(w, r, auth.PermSchemaWrite) {
		return
	}
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
		return
	}

	var bp Blueprint
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&bp); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_json", "message": err.Error()})
		return
	}
	if bp.Name == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "name_required"})
		return
	}
	if len(bp.Columns) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "columns_required"})
		return
	}

	// Apply blueprint columns to the database
	if err := s.applyBlueprint(bp); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "apply_failed", "message": err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "accepted",
		"name":    bp.Name,
		"columns": len(bp.Columns),
	})
}

func (s *collectorState) handleBlueprintList(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}

	db := s.queryDB
	if db == nil {
		var err error
		db, err = sql.Open(s.config().duckDBDriver, s.config().duckDBPath)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "db_open_failed", "message": err.Error()})
			return
		}
		defer db.Close()
	}

	rows, err := db.Query("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ? ORDER BY ordinal_position", s.config().duckDBTable)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "query_failed", "message": err.Error()})
		return
	}
	defer rows.Close()

	columns := []map[string]string{}
	for rows.Next() {
		var name, dataType string
		if err := rows.Scan(&name, &dataType); err != nil {
			continue
		}
		columns = append(columns, map[string]string{"name": name, "type": dataType})
	}

	writeJSON(w, http.StatusOK, map[string]any{"columns": columns})
}

func (s *collectorState) applyBlueprint(bp Blueprint) error {
	db := s.queryDB
	if db == nil {
		var err error
		db, err = sql.Open(s.config().duckDBDriver, s.config().duckDBPath)
		if err != nil {
			return fmt.Errorf("open db: %w", err)
		}
		defer db.Close()
	}

	allowedDuckDBTypes := map[string]bool{
		"TEXT": true, "VARCHAR": true, "STRING": true,
		"INTEGER": true, "INT": true, "BIGINT": true, "SMALLINT": true, "TINYINT": true, "HUGEINT": true,
		"DOUBLE": true, "FLOAT": true, "REAL": true,
		"BOOLEAN": true, "BOOL": true,
		"TIMESTAMP": true, "DATE": true, "TIME": true, "INTERVAL": true,
		"BLOB": true, "BYTEA": true,
		"JSON": true, "UUID": true, "BIT": true, "NULL": true,
		"DECIMAL": true, "NUMERIC": true,
	}

	tableIdent, err := quoteSQLIdent(s.config().duckDBTable)
	if err != nil {
		return fmt.Errorf("invalid table name %q: %w", s.config().duckDBTable, err)
	}

	// Apply every column in a single transaction so that a failure partway
	// through the loop rolls back the columns that were already added. Without
	// this, an error returns 500 (apply_failed) but leaves a partially applied
	// blueprint in the table.
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("begin blueprint transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	for colName, colDef := range bp.Columns {
		colIdent, err := quoteSQLIdent(colName)
		if err != nil {
			return fmt.Errorf("invalid column name %q: %w", colName, err)
		}
		typ := colDef.DuckDBType
		if typ == "" {
			typ = "TEXT"
		}
		// Validate the COMPLETE DuckDB type string against the allowlist.
		// Only the base type (before parentheses) is in the allowlist, but
		// we must also validate that any parameters contain only safe chars
		// (digits, commas, whitespace) to prevent SQL injection via types
		// like "DECIMAL(10); DROP TABLE events--".
		baseType := strings.ToUpper(typ)
		params := ""
		if idx := strings.Index(baseType, "("); idx > 0 {
			baseType = baseType[:idx]
			params = typ[idx:] // keep original case for params
		}
		if !allowedDuckDBTypes[baseType] {
			return fmt.Errorf("unsupported DuckDB type %q for column %q", colDef.DuckDBType, colName)
		}
		// If there are parameters, validate they contain only safe chars
		if params != "" {
			safeParams := true
			for _, c := range params {
				if (c < '0' || c > '9') && c != '(' && c != ')' && c != ',' && c != ' ' {
					safeParams = false
					break
				}
			}
			if !safeParams {
				return fmt.Errorf("invalid characters in DuckDB type parameters %q for column %q", colDef.DuckDBType, colName)
			}
		}
		query := fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", tableIdent, colIdent, typ)
		if _, err := tx.Exec(query); err != nil {
			return fmt.Errorf("add column %s: %w", colName, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit blueprint transaction: %w", err)
	}
	committed = true
	return nil
}
