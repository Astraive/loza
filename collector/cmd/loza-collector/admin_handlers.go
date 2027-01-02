package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	publichttp "github.com/astraive/loza/collector/server/http"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

// adminKeyStore is the subset of key-store operations needed by the admin
// handlers. Keeping it as an interface lets tests exercise store failure paths.
// It satisfies auth.KeyStore because FindByKeyID is part of its method set.
type adminKeyStore interface {
	FindByKeyID(ctx context.Context, keyID string) (*auth.KeyRecord, error)
	CreateKey(rec *auth.KeyRecord) error
	RevokeKey(keyID string) error
}

func (s *collectorState) handleValidate(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	payload, ok := decodeJSONMap(w, r, "invalid_validate_request")
	if !ok {
		return
	}
	if err := validateCollectorPayload(payload, false); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"valid": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"valid": true})
}

func (s *collectorState) handleSchemaCheck(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	payload, ok := decodeJSONMap(w, r, "invalid_schema_check_request")
	if !ok {
		return
	}
	if err := validateCollectorPayload(payload, false); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"valid": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":          true,
		"schema_version": s.config().schemaSchemaVersion,
		"event_version":  s.config().schemaEventVersion,
	})
}

func (s *collectorState) handlePolicyValidate(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	policy, ok := decodeJSONMap(w, r, "invalid_policy_request")
	if !ok {
		return
	}
	errors := validatePolicyMap(policy)
	writeJSON(w, statusForValidation(errors), map[string]any{
		"valid":  len(errors) == 0,
		"errors": errors,
	})
}

func (s *collectorState) handleRetentionApply(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	if rejectUnsupportedScopedOperation(w, r) {
		return
	}
	if err := s.executeRetention(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"applied": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied": true})
}

func (s *collectorState) handleKeyCreate(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	req, ok := decodeJSONMap(w, r, "invalid_key_create_request")
	if !ok {
		return
	}
	kind := strings.TrimSpace(asString(req["kind"]))
	if kind == "" {
		kind = "sec"
	}
	if kind != "sec" && kind != "pub" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_kind", "message": "kind must be 'sec' or 'pub'"})
		return
	}
	env := strings.TrimSpace(asString(req["env"]))
	if env == "" {
		env = "live"
	}
	if env != "live" && env != "test" && env != "dev" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_env", "message": "env must be 'live', 'test', or 'dev'"})
		return
	}
	scope, scoped := keyManagementScope(r)
	if scoped && (scope.Name == "" || scope.Environment == "" || env != scope.Environment) {
		writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_mismatch"})
		return
	}
	keyID, err := generateKeyID()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "token_generation_failed"})
		return
	}
	secret, err := randomToken(24)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "token_generation_failed"})
		return
	}
	key := "lz_" + kind + "_" + env + "_" + keyID + "_" + secret

	// Store the new key in the key store so it can authenticate requests
	if s.keyStore != nil {
		secretHash := auth.HashSecret(secret, s.serverSecret)
		keyKind := auth.KeyKindSecret
		if kind == "pub" {
			keyKind = auth.KeyKindPublic
		}
		newKey := &auth.KeyRecord{
			ID:          keyID,
			KeyID:       keyID,
			SecretHash:  secretHash,
			Kind:        keyKind,
			AllowedEnvs: []string{env},
		}
		if scoped {
			newKey.CollectorGrants = []auth.CollectorGrant{{
				Collector:    scope.Name,
				Environments: []string{scope.Environment},
				Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
			}}
		} else {
			newKey.Roles = []auth.Role{auth.RoleIngestServer}
		}
		if err := s.keyStore.CreateKey(newKey); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "key_store_error"})
			return
		}
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"id":     keyID,
		"key_id": keyID,
		"key":    key,
		"kind":   kind,
		"env":    env,
		"name":   asString(req["name"]),
	})
}

func (s *collectorState) handleKeyRevoke(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	keyID := r.PathValue("id")
	if s.keyStore == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "key_store_not_configured"})
		return
	}
	if scope, scoped := keyManagementScope(r); scoped {
		record, err := s.keyStore.FindByKeyID(r.Context(), keyID)
		if err != nil || !keyBelongsExclusivelyToScope(record, scope) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "key_not_found", "id": keyID})
			return
		}
	}
	if err := s.keyStore.RevokeKey(keyID); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "key_not_found", "id": keyID})
		return
	}
	if s.keyCache != nil {
		s.keyCache.Invalidate(keyID)
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": keyID, "revoked": true})
}

func (s *collectorState) handleKeyRotate(w http.ResponseWriter, r *http.Request) {
	if !s.isAuthorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "auth_failed"})
		return
	}
	oldKeyID := r.PathValue("id")
	if strings.TrimSpace(oldKeyID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "missing_key_id"})
		return
	}
	if s.keyStore == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "key_store_not_configured"})
		return
	}

	// Look up old key to preserve kind/env
	oldRecord, err := s.keyStore.FindByKeyID(r.Context(), oldKeyID)
	if err != nil || oldRecord == nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "key_not_found", "id": oldKeyID})
		return
	}
	if scope, scoped := keyManagementScope(r); scoped {
		if !keyBelongsExclusivelyToScope(oldRecord, scope) {
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "key_not_found", "id": oldKeyID})
			return
		}
		if !callerCanRotateScopedKey(auth.GetAuthContext(r.Context()), oldRecord, scope) {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "insufficient_permissions", "id": oldKeyID})
			return
		}
	}
	if oldRecord.RevokedAt != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "key_revoked", "id": oldKeyID})
		return
	}
	if oldRecord.ExpiresAt != nil && time.Now().After(*oldRecord.ExpiresAt) {
		writeJSON(w, http.StatusConflict, map[string]any{"error": "key_expired", "id": oldKeyID})
		return
	}
	kind := string(oldRecord.Kind)
	env := "live"
	if len(oldRecord.AllowedEnvs) > 0 {
		env = oldRecord.AllowedEnvs[0]
	}

	// Generate a NEW keyID for the rotated key
	newKeyID, err := generateKeyID()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "token_generation_failed"})
		return
	}
	newSecret, err := randomToken(24)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "token_generation_failed"})
		return
	}
	// Store the NEW key FIRST, then revoke old (order matters: never leave zero keys)
	secretHash := auth.HashSecret(newSecret, s.serverSecret)
	newKey := oldRecord.Clone()
	newKey.ID = newKeyID
	newKey.KeyID = newKeyID
	newKey.SecretHash = secretHash
	newKey.RevokedAt = nil
	if err := s.keyStore.CreateKey(newKey); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "key_store_error"})
		return
	}
	// Revoke old key AFTER new key is stored. A failed revocation means the old
	// (potentially compromised) key is still active, so this is not a successful
	// rotation and must not be reported as one.
	if err := s.keyStore.RevokeKey(oldKeyID); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error":          "old_key_revocation_failed",
			"message":        "new key was created but the old key could not be revoked and is still active",
			"rotated":        false,
			"old_key_id":     oldKeyID,
			"new_key_id":     newKeyID,
			"old_key_active": true,
		})
		return
	}

	// Invalidate cache for old key
	if s.keyCache != nil {
		s.keyCache.Invalidate(oldKeyID)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"id":         newKeyID,
		"key_id":     newKeyID,
		"key":        "lz_" + kind + "_" + env + "_" + newKeyID + "_" + newSecret,
		"rotated":    true,
		"old_key_id": oldKeyID,
	})
}

func keyManagementScope(r *http.Request) (publichttp.AuthorizedCollector, bool) {
	ac := auth.GetAuthContext(r.Context())
	if strings.TrimSpace(r.PathValue("collector")) == "" && (ac == nil || len(ac.CollectorGrants) == 0) {
		return publichttp.AuthorizedCollector{}, false
	}
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok {
		return publichttp.AuthorizedCollector{}, true
	}
	scope.Name = strings.TrimSpace(scope.Name)
	scope.Environment = strings.TrimSpace(scope.Environment)
	if scope.Name == "" || scope.Environment == "" {
		return publichttp.AuthorizedCollector{}, true
	}
	return scope, true
}

func keyBelongsExclusivelyToScope(record *auth.KeyRecord, scope publichttp.AuthorizedCollector) bool {
	if record == nil || scope.Name == "" || scope.Environment == "" ||
		len(record.Roles) > 0 || record.Kind == auth.KeyKindToken || record.Kind == auth.KeyKindLocal ||
		len(record.CollectorGrants) == 0 {
		return false
	}
	for _, env := range record.AllowedEnvs {
		if env != scope.Environment {
			return false
		}
	}
	for _, grant := range record.CollectorGrants {
		if grant.Collector != scope.Name || len(grant.Environments) == 0 {
			return false
		}
		for _, environment := range grant.Environments {
			if environment != scope.Environment {
				return false
			}
		}
	}
	return true
}

func callerCanRotateScopedKey(ac *auth.AuthContext, record *auth.KeyRecord, scope publichttp.AuthorizedCollector) bool {
	if ac == nil || record == nil {
		return false
	}
	canMintIngest := ac.AuthorizesCollector(scope.Name, scope.Environment, auth.PermProjectAdmin)
	for _, grant := range record.CollectorGrants {
		for perm, allowed := range grant.Permissions {
			if !allowed {
				continue
			}
			if ac.AuthorizesCollector(scope.Name, scope.Environment, perm) {
				continue
			}
			// Scoped project:admin callers can already mint events:write keys
			// in their scope via handleKeyCreate, so rotating an events:write
			// permission does not escalate privileges.
			if perm == auth.PermEventsWrite && canMintIngest {
				continue
			}
			return false
		}
	}
	return true
}

func decodeJSONMap(w http.ResponseWriter, r *http.Request, code string) (map[string]any, bool) {
	var payload map[string]any
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": code, "message": err.Error()})
		return nil, false
	}
	return payload, true
}

func validateCollectorPayload(payload map[string]any, strict bool) error {
	if _, ok := payload["events"]; ok {
		return speccontract.ValidateIngestEnvelopeMap(payload, strict)
	}
	return speccontract.ValidateEventMap(payload, strict)
}

func validatePolicyMap(policy map[string]any) []string {
	var errors []string
	for _, key := range []string{"max_attr_length", "max_event_bytes", "max_attrs"} {
		value, ok := policy[key]
		if !ok {
			continue
		}
		n, isNumeric := numeric(value)
		if !isNumeric {
			errors = append(errors, key+" must be a number")
			continue
		}
		if n < 0 {
			errors = append(errors, key+" must be non-negative")
		}
	}
	if rate, ok := policy["sample_rate"]; ok {
		value, isNumeric := numeric(rate)
		if !isNumeric {
			errors = append(errors, "sample_rate must be a number")
		} else if value < 0 || value > 1 {
			errors = append(errors, "sample_rate must be between 0 and 1")
		}
	}
	return errors
}

func statusForValidation(errors []string) int {
	if len(errors) == 0 {
		return http.StatusOK
	}
	return http.StatusBadRequest
}

// numeric reports the numeric value of v and whether v was actually a
// supported numeric type. Callers must check the boolean: treating an
// unsupported type as zero would let wrong-typed policy values pass range
// validation (e.g. sample_rate: "9" becoming 0).
func numeric(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case int:
		return float64(v), true
	default:
		return 0, false
	}
}

func asString(value any) string {
	if s, ok := value.(string); ok {
		return s
	}
	return ""
}

func randomToken(size int) (string, error) {
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("crypto/rand.Read failed: %w", err)
	}
	// Use base64 RawStdEncoding (uses + and /, not _) to avoid
	// conflicts with the _ separator in the key format lz_{kind}_{env}_{keyID}_{secret}.
	return strings.TrimRight(base64.RawStdEncoding.EncodeToString(buf), "="), nil
}

// generateKeyID returns a key identifier that is safe to use as a single path
// segment in the /keys/{id}, /keys/{id}/revoke and /keys/{id}/rotate routes.
// The random component is hex encoded: unlike base64's standard alphabet it
// never contains '/', and unlike base64's URL alphabet it never contains '_'
// (the separator in lz_{kind}_{env}_{keyID}_{secret}).
func generateKeyID() (string, error) {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("crypto/rand.Read failed: %w", err)
	}
	return "k" + hex.EncodeToString(buf), nil
}
