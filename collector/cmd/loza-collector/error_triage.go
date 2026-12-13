package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	publichttp "github.com/astraive/loza/collector/server/http"
)

const (
	errorTriageMaxBodyBytes        = 16 * 1024
	errorTriageMaxFingerprintBytes = 512
	errorTriageMaxAssigneeBytes    = 128
)

// ErrorGroupTriageStatus represents the triage lifecycle state of an error group.
type ErrorGroupTriageStatus string

const (
	ErrorTriageUnresolved ErrorGroupTriageStatus = "unresolved"
	ErrorTriageResolved   ErrorGroupTriageStatus = "resolved"
	ErrorTriageIgnored    ErrorGroupTriageStatus = "ignored"
)

// ErrorGroupTriageRecord stores shared triage state for one error group fingerprint.
type ErrorGroupTriageRecord struct {
	Fingerprint string                 `json:"fingerprint"`
	Status      ErrorGroupTriageStatus `json:"status"`
	Assignee    string                 `json:"assignee,omitempty"`
	ResolvedAt  string                 `json:"resolved_at,omitempty"`
	UpdatedAt   string                 `json:"updated_at"`
}

type errorGroupTriageListResponse struct {
	Triage map[string]ErrorGroupTriageRecord `json:"triage"`
}

type errorGroupTriageUpsertRequest struct {
	Status   *string `json:"status,omitempty"`
	Assignee *string `json:"assignee,omitempty"`
}

func isValidErrorTriageStatus(status ErrorGroupTriageStatus) bool {
	switch status {
	case ErrorTriageUnresolved, ErrorTriageResolved, ErrorTriageIgnored:
		return true
	default:
		return false
	}
}

func containsControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func errorTriageScopeKey(r *http.Request) string {
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok {
		return "|"
	}
	return strings.TrimSpace(scope.Name) + "|" + strings.TrimSpace(scope.Environment)
}

func (s *collectorState) errorTriageFilePath() string {
	cfg := s.config()
	if path := strings.TrimSpace(cfg.errorTriageFile); path != "" {
		return path
	}
	duckPath := strings.TrimSpace(cfg.duckDBPath)
	if duckPath == "" || duckPath == ":memory:" || strings.HasPrefix(duckPath, ":memory:") {
		return ""
	}
	return filepath.Join(filepath.Dir(duckPath), "error-triage.json")
}

func saveErrorTriageFile(path string, scopes map[string]map[string]ErrorGroupTriageRecord, encryptionKey string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	data, err := json.MarshalIndent(scopes, "", "  ")
	if err != nil {
		return err
	}
	if strings.TrimSpace(encryptionKey) != "" {
		data, err = encryptBlob(data, encryptionKey)
		if err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	// Use a unique temporary file per save so concurrent writers never share
	// (truncate or rename away) each other's staging file.
	tmp, err := os.CreateTemp(filepath.Dir(path), ".error-triage-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpPath, path)
}

func loadErrorTriageFile(path, encryptionKey string) (map[string]map[string]ErrorGroupTriageRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(encryptionKey) != "" {
		raw, err = decryptBlob(raw, encryptionKey)
		if err != nil {
			return nil, err
		}
	}
	var scopes map[string]map[string]ErrorGroupTriageRecord
	if err := json.Unmarshal(raw, &scopes); err != nil {
		return nil, err
	}
	if scopes == nil {
		scopes = make(map[string]map[string]ErrorGroupTriageRecord)
	}
	return scopes, nil
}

// ensureErrorTriageLoadedLocked loads persisted triage records on first access.
// Caller must hold s.errorTriageMu write lock.
func (s *collectorState) ensureErrorTriageLoadedLocked() error {
	if s.errorTriageLoaded {
		if s.errorTriage == nil {
			s.errorTriage = make(map[string]map[string]ErrorGroupTriageRecord)
		}
		return nil
	}
	path := s.errorTriageFilePath()
	if path != "" {
		loaded, err := loadErrorTriageFile(path, s.config().storageEncryptionKey)
		if err != nil {
			if !os.IsNotExist(err) {
				return err
			}
		} else {
			s.errorTriage = loaded
			s.errorTriageLoaded = true
			return nil
		}
	}
	if s.errorTriage == nil {
		s.errorTriage = make(map[string]map[string]ErrorGroupTriageRecord)
	}
	s.errorTriageLoaded = true
	return nil
}

func (s *collectorState) handleErrorGroupsTriageList(w http.ResponseWriter, r *http.Request) {
	scopeKey := errorTriageScopeKey(r)

	s.errorTriageMu.Lock()
	err := s.ensureErrorTriageLoadedLocked()
	var result map[string]ErrorGroupTriageRecord
	if err == nil {
		scoped := s.errorTriage[scopeKey]
		result = make(map[string]ErrorGroupTriageRecord, len(scoped))
		for fp, rec := range scoped {
			result[fp] = rec
		}
	}
	s.errorTriageMu.Unlock()

	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to load error triage state"})
		return
	}

	writeJSON(w, http.StatusOK, errorGroupTriageListResponse{Triage: result})
}

func (s *collectorState) handleErrorGroupTriageUpsert(w http.ResponseWriter, r *http.Request) {
	fingerprint := strings.TrimSpace(r.PathValue("fingerprint"))
	if fingerprint == "" || len(fingerprint) > errorTriageMaxFingerprintBytes || containsControlChars(fingerprint) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid error group fingerprint"})
		return
	}

	limited := io.LimitReader(r.Body, errorTriageMaxBodyBytes+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "failed to read request body"})
		return
	}
	if len(body) > errorTriageMaxBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": "request body too large"})
		return
	}

	var req errorGroupTriageUpsertRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON request body"})
		return
	}
	if req.Status == nil && req.Assignee == nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "at least one of status or assignee is required"})
		return
	}

	var requestedStatus ErrorGroupTriageStatus
	if req.Status != nil {
		requestedStatus = ErrorGroupTriageStatus(strings.ToLower(strings.TrimSpace(*req.Status)))
		if !isValidErrorTriageStatus(requestedStatus) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "status must be one of unresolved, resolved, ignored"})
			return
		}
	}

	var requestedAssignee string
	if req.Assignee != nil {
		requestedAssignee = strings.TrimSpace(*req.Assignee)
		if len(requestedAssignee) > errorTriageMaxAssigneeBytes || containsControlChars(requestedAssignee) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid assignee"})
			return
		}
	}

	scopeKey := errorTriageScopeKey(r)
	now := time.Now().UTC().Format(time.RFC3339Nano)

	s.errorTriageMu.Lock()
	if err := s.ensureErrorTriageLoadedLocked(); err != nil {
		s.errorTriageMu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to load error triage state"})
		return
	}

	scoped := s.errorTriage[scopeKey]
	if scoped == nil {
		scoped = make(map[string]ErrorGroupTriageRecord)
		s.errorTriage[scopeKey] = scoped
	}

	prev, existed := scoped[fingerprint]
	next := prev
	next.Fingerprint = fingerprint
	if !existed || next.Status == "" {
		next.Status = ErrorTriageUnresolved
	}
	if req.Status != nil {
		next.Status = requestedStatus
		if requestedStatus == ErrorTriageResolved {
			next.ResolvedAt = now
		} else {
			next.ResolvedAt = ""
		}
	}
	if req.Assignee != nil {
		next.Assignee = requestedAssignee
	}
	next.UpdatedAt = now
	scoped[fingerprint] = next

	// Persist under the lock so disk state stays ordered with memory state.
	path := s.errorTriageFilePath()
	encKey := s.config().storageEncryptionKey
	saveErr := saveErrorTriageFile(path, s.errorTriage, encKey)
	if saveErr != nil {
		// Roll back in-memory mutation if persistence fails.
		if existed {
			scoped[fingerprint] = prev
		} else {
			delete(scoped, fingerprint)
		}
	}
	s.errorTriageMu.Unlock()

	if saveErr != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to persist error triage state"})
		return
	}

	writeJSON(w, http.StatusOK, next)
}
