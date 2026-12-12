package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
)

func newTestCollectorState() *collectorState {
	serverSecret := []byte("test-server-secret-32bytes!!!!!")
	store := &memoryKeyStore{keys: make(map[string]*auth.KeyRecord)}
	return &collectorState{
		cfg: collectorConfig{
			authEnabled: false, // bypass auth for handler tests
		},
		keyStore:     store,
		serverSecret: serverSecret,
	}
}

// failingRevokeKeyStore wraps a real store but fails revocation for one key,
// simulating a key store that cannot revoke the key being rotated out.
type failingRevokeKeyStore struct {
	*memoryKeyStore
	failKeyID string
	err       error
}

func (s *failingRevokeKeyStore) RevokeKey(keyID string) error {
	if keyID == s.failKeyID {
		return s.err
	}
	return s.memoryKeyStore.RevokeKey(keyID)
}

func TestHandleKeyCreate_StoresKeyWithCorrectHash(t *testing.T) {
	state := newTestCollectorState()

	body := map[string]any{
		"kind": "sec",
		"env":  "live",
		"name": "test-key",
	}
	payload, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	state.handleKeyCreate(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}

	keyID, _ := resp["key_id"].(string)
	if keyID == "" {
		t.Fatal("expected key_id in response")
	}

	// Verify the key was stored with a valid SecretHash
	stored, err := state.keyStore.FindByKeyID(context.Background(), keyID)
	if err != nil {
		t.Fatalf("find key: %v", err)
	}
	if stored == nil {
		t.Fatal("key not found in store")
	}
	if stored.SecretHash == nil {
		t.Fatal("SecretHash is nil")
	}
	if stored.Kind != auth.KeyKindSecret {
		t.Errorf("kind = %q, want %q", stored.Kind, auth.KeyKindSecret)
	}
}

func TestHandleKeyCreate_CreatedKeyCanAuthenticate(t *testing.T) {
	state := newTestCollectorState()

	// Create a key
	body := map[string]any{"kind": "sec", "env": "live"}
	payload, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	state.handleKeyCreate(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("create key: expected 201, got %d", rec.Code)
	}

	var resp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	fullKey, _ := resp["key"].(string)
	keyID, _ := resp["key_id"].(string)

	if fullKey == "" || keyID == "" {
		t.Fatal("expected key and key_id in response")
	}

	// Extract the secret from the key: format is lz_{kind}_{env}_{keyID}_{secret}
	// The secret is the last underscore-separated segment
	keyParts := strings.Split(fullKey, "_")
	if len(keyParts) < 5 {
		t.Fatalf("unexpected key format: %s (parts: %d)", fullKey, len(keyParts))
	}
	rawSecret := keyParts[len(keyParts)-1] // the actual secret token

	stored, _ := state.keyStore.FindByKeyID(context.Background(), keyID)
	if stored == nil {
		t.Fatal("key not in store")
	}

	// Verify the stored hash was created from the raw secret
	computedHash := auth.HashSecret(rawSecret, state.serverSecret)
	if !auth.CompareSecret(computedHash, stored.SecretHash) {
		t.Fatal("stored hash does not match computed hash from key secret")
	}
}

func TestHandleKeyRevoke_InvalidatesKey(t *testing.T) {
	state := newTestCollectorState()

	// Create a key first
	body := map[string]any{"kind": "sec", "env": "live"}
	payload, _ := json.Marshal(body)
	createReq := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	state.handleKeyCreate(createRec, createReq)

	var createResp map[string]any
	_ = json.Unmarshal(createRec.Body.Bytes(), &createResp)
	keyID, _ := createResp["key_id"].(string)

	// Revoke it
	revokeReq := httptest.NewRequest(http.MethodDelete, "/admin/keys/"+keyID, nil)
	revokeReq.SetPathValue("id", keyID)
	revokeRec := httptest.NewRecorder()
	state.handleKeyRevoke(revokeRec, revokeReq)

	if revokeRec.Code != http.StatusOK {
		t.Fatalf("revoke: expected 200, got %d", revokeRec.Code)
	}

	// Verify key is revoked
	stored, _ := state.keyStore.FindByKeyID(context.Background(), keyID)
	if stored == nil {
		t.Fatal("key should still exist in store after revoke")
	}
	if stored.RevokedAt == nil {
		t.Fatal("expected RevokedAt to be set")
	}
}

func TestHandleKeyRotate_CreatesNewAndRevokesOld(t *testing.T) {
	state := newTestCollectorState()

	// Create initial key
	body := map[string]any{"kind": "sec", "env": "live"}
	payload, _ := json.Marshal(body)
	createReq := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	state.handleKeyCreate(createRec, createReq)

	var createResp map[string]any
	_ = json.Unmarshal(createRec.Body.Bytes(), &createResp)
	oldKeyID, _ := createResp["key_id"].(string)

	// Rotate it
	rotateReq := httptest.NewRequest(http.MethodPost, "/admin/keys/"+oldKeyID+"/rotate", nil)
	rotateReq.SetPathValue("id", oldKeyID)
	rotateRec := httptest.NewRecorder()
	state.handleKeyRotate(rotateRec, rotateReq)

	if rotateRec.Code != http.StatusOK {
		t.Fatalf("rotate: expected 200, got %d: %s", rotateRec.Code, rotateRec.Body.String())
	}

	var rotateResp map[string]any
	_ = json.Unmarshal(rotateRec.Body.Bytes(), &rotateResp)

	newKeyID, _ := rotateResp["key_id"].(string)
	if newKeyID == "" {
		t.Fatal("expected new key_id in rotate response")
	}
	if newKeyID == oldKeyID {
		t.Fatal("rotated key_id should differ from original")
	}

	// Old key should be revoked
	oldRec, _ := state.keyStore.FindByKeyID(context.Background(), oldKeyID)
	if oldRec == nil {
		t.Fatal("old key should still exist")
	}
	if oldRec.RevokedAt == nil {
		t.Fatal("old key should be revoked after rotation")
	}

	// New key should exist and not be revoked
	newRec, _ := state.keyStore.FindByKeyID(context.Background(), newKeyID)
	if newRec == nil {
		t.Fatal("new key should exist in store")
	}
	if newRec.RevokedAt != nil {
		t.Fatal("new key should not be revoked")
	}
}

func TestHandleKeyRotate_RevocationFailureIsReported(t *testing.T) {
	state := newTestCollectorState()

	// Create initial key
	body := map[string]any{"kind": "sec", "env": "live"}
	payload, _ := json.Marshal(body)
	createReq := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	state.handleKeyCreate(createRec, createReq)

	var createResp map[string]any
	_ = json.Unmarshal(createRec.Body.Bytes(), &createResp)
	oldKeyID, _ := createResp["key_id"].(string)
	if oldKeyID == "" {
		t.Fatal("create key: expected key_id")
	}

	// Make revocation of the old key fail during rotation.
	store := &failingRevokeKeyStore{
		memoryKeyStore: state.keyStore.(*memoryKeyStore),
		failKeyID:      oldKeyID,
		err:            errors.New("revocation backend unavailable"),
	}
	state.keyStore = store

	rotateReq := httptest.NewRequest(http.MethodPost, "/admin/keys/"+oldKeyID+"/rotate", nil)
	rotateReq.SetPathValue("id", oldKeyID)
	rotateRec := httptest.NewRecorder()
	state.handleKeyRotate(rotateRec, rotateReq)

	if rotateRec.Code != http.StatusInternalServerError {
		t.Fatalf("rotate: expected 500 when revocation fails, got %d: %s", rotateRec.Code, rotateRec.Body.String())
	}

	var rotateResp map[string]any
	if err := json.Unmarshal(rotateRec.Body.Bytes(), &rotateResp); err != nil {
		t.Fatalf("decode rotate response: %v", err)
	}
	if rotateResp["error"] != "old_key_revocation_failed" {
		t.Errorf("error = %v, want old_key_revocation_failed", rotateResp["error"])
	}
	if rotated, ok := rotateResp["rotated"].(bool); !ok || rotated {
		t.Errorf("rotated = %v, want false", rotateResp["rotated"])
	}
	if active, ok := rotateResp["old_key_active"].(bool); !ok || !active {
		t.Errorf("old_key_active = %v, want true", rotateResp["old_key_active"])
	}

	// The old key must still be active in the store (it was not revoked).
	oldRec, _ := store.FindByKeyID(context.Background(), oldKeyID)
	if oldRec == nil {
		t.Fatal("old key should still exist")
	}
	if oldRec.RevokedAt != nil {
		t.Fatal("old key must remain active when its revocation failed")
	}

	// The new key was created first (never leave zero keys) and is reported.
	newKeyID, _ := rotateResp["new_key_id"].(string)
	if newKeyID == "" || newKeyID == oldKeyID {
		t.Fatalf("new_key_id = %q, want a distinct key id", newKeyID)
	}
	newRec, _ := store.FindByKeyID(context.Background(), newKeyID)
	if newRec == nil {
		t.Fatal("new key should exist in store")
	}
	if newRec.RevokedAt != nil {
		t.Fatal("new key should be active")
	}
}

func TestHandleKeyCreate_InvalidKindDefaultsToSec(t *testing.T) {
	state := newTestCollectorState()

	body := map[string]any{"kind": "", "env": "live"}
	payload, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	state.handleKeyCreate(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rec.Code)
	}

	var resp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["kind"] != "sec" {
		t.Errorf("default kind = %q, want %q", resp["kind"], "sec")
	}
}

func TestHandleKeyCreate_InvalidEnvDefaultsToLive(t *testing.T) {
	state := newTestCollectorState()

	body := map[string]any{"kind": "sec", "env": ""}
	payload, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	state.handleKeyCreate(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", rec.Code)
	}

	var resp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["env"] != "live" {
		t.Errorf("default env = %q, want %q", resp["env"], "live")
	}
}

func TestHandleKeyRevoke_NotFound(t *testing.T) {
	state := newTestCollectorState()

	req := httptest.NewRequest(http.MethodDelete, "/admin/keys/nonexistent", nil)
	req.SetPathValue("id", "nonexistent")
	rec := httptest.NewRecorder()
	state.handleKeyRevoke(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", rec.Code)
	}
}

func TestValidatePolicyMap_RejectsNonNumericValues(t *testing.T) {
	tests := []struct {
		name    string
		policy  map[string]any
		wantErr string
	}{
		{"sample_rate_string_out_of_range", map[string]any{"sample_rate": "9"}, "sample_rate must be a number"},
		{"max_attrs_negative_string", map[string]any{"max_attrs": "-1"}, "max_attrs must be a number"},
		{"sample_rate_bool", map[string]any{"sample_rate": true}, "sample_rate must be a number"},
		{"max_event_bytes_nil", map[string]any{"max_event_bytes": nil}, "max_event_bytes must be a number"},
		{"max_attr_length_slice", map[string]any{"max_attr_length": []any{float64(1)}}, "max_attr_length must be a number"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errs := validatePolicyMap(tt.policy)
			for _, err := range errs {
				if err == tt.wantErr {
					return
				}
			}
			t.Fatalf("expected error %q, got %v", tt.wantErr, errs)
		})
	}
}

func TestValidatePolicyMap_AcceptsValidNumericValues(t *testing.T) {
	policy := map[string]any{
		"max_attr_length": float64(128),
		"max_event_bytes": float64(1024),
		"max_attrs":       int(10),
		"sample_rate":     float64(0.5),
	}
	if errs := validatePolicyMap(policy); len(errs) != 0 {
		t.Fatalf("expected no errors for valid numeric policy, got %v", errs)
	}

	outOfRange := map[string]any{
		"max_attrs":   float64(-1),
		"sample_rate": float64(9),
	}
	errs := validatePolicyMap(outOfRange)
	if len(errs) != 2 {
		t.Fatalf("expected 2 errors for out-of-range numeric values, got %v", errs)
	}
}

func TestHandlePolicyValidate_RejectsWrongTypedValue(t *testing.T) {
	state := newTestCollectorState()

	payload, _ := json.Marshal(map[string]any{"sample_rate": "9"})
	req := httptest.NewRequest(http.MethodPost, "/admin/policy/validate", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	state.handlePolicyValidate(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for wrong-typed sample_rate, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if valid, _ := resp["valid"].(bool); valid {
		t.Fatal("expected valid=false for wrong-typed sample_rate")
	}
}

// TestGeneratedKeyIDIsSinglePathSegment is a regression test for generated key
// IDs containing '/', which made them unusable with the path-based
// /keys/{id}, /keys/{id}/revoke and /keys/{id}/rotate routes.
func TestGeneratedKeyIDIsSinglePathSegment(t *testing.T) {
	state := newTestCollectorState()

	// Mirror the single-segment patterns registered by the HTTP server. Clients
	// such as the CLI put the key ID directly in the path, so a generated ID
	// must be a valid single path segment with no escaping.
	var capturedID string
	mux := http.NewServeMux()
	capture := func(w http.ResponseWriter, r *http.Request) {
		capturedID = r.PathValue("id")
		w.WriteHeader(http.StatusOK)
	}
	mux.HandleFunc("DELETE /keys/{id}", capture)
	mux.HandleFunc("POST /keys/{id}/revoke", capture)
	mux.HandleFunc("POST /keys/{id}/rotate", capture)

	assertPathSafe := func(keyID string) {
		t.Helper()
		if keyID == "" {
			t.Fatal("empty key_id")
		}
		if strings.Contains(keyID, "/") {
			t.Fatalf("key_id %q contains '/', so it cannot be used as a single path segment", keyID)
		}
		if strings.Contains(keyID, "_") {
			t.Fatalf("key_id %q contains '_', which breaks lz_{kind}_{env}_{keyID}_{secret} parsing", keyID)
		}
		for _, route := range []struct{ method, path string }{
			{http.MethodDelete, "/keys/" + keyID},
			{http.MethodPost, "/keys/" + keyID + "/revoke"},
			{http.MethodPost, "/keys/" + keyID + "/rotate"},
		} {
			routeReq := httptest.NewRequest(route.method, route.path, nil)
			routeRec := httptest.NewRecorder()
			mux.ServeHTTP(routeRec, routeReq)
			if routeRec.Code != http.StatusOK {
				t.Fatalf("route %q did not resolve (status %d) for key_id %q", route.path, routeRec.Code, keyID)
			}
			if capturedID != keyID {
				t.Fatalf("route %q: PathValue(id) = %q, want %q", route.path, capturedID, keyID)
			}
		}
	}

	// A large batch makes the old base64 RawStdEncoding defect (~16% of the
	// 11-character IDs contain '/') reproducible with overwhelming probability.
	var lastKeyID string
	const keyCount = 256
	for i := 0; i < keyCount; i++ {
		body, _ := json.Marshal(map[string]any{"kind": "sec", "env": "live"})
		req := httptest.NewRequest(http.MethodPost, "/admin/keys", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		state.handleKeyCreate(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create key %d: expected 201, got %d: %s", i, rec.Code, rec.Body.String())
		}

		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode create response %d: %v", i, err)
		}
		keyID, _ := resp["key_id"].(string)
		assertPathSafe(keyID)
		lastKeyID = keyID
	}

	// Rotation generates a fresh ID via the same helper; cover that call site too.
	rotateReq := httptest.NewRequest(http.MethodPost, "/keys/"+lastKeyID+"/rotate", nil)
	rotateReq.SetPathValue("id", lastKeyID)
	rotateRec := httptest.NewRecorder()
	state.handleKeyRotate(rotateRec, rotateReq)
	if rotateRec.Code != http.StatusOK {
		t.Fatalf("rotate: expected 200, got %d: %s", rotateRec.Code, rotateRec.Body.String())
	}
	var rotateResp map[string]any
	if err := json.Unmarshal(rotateRec.Body.Bytes(), &rotateResp); err != nil {
		t.Fatalf("decode rotate response: %v", err)
	}
	newKeyID, _ := rotateResp["key_id"].(string)
	assertPathSafe(newKeyID)
}

func TestScopedKeyManagementEnforcesCollectorOwnership(t *testing.T) {
	state := newTestCollectorState()

	create := func(collector string) (string, *auth.KeyRecord) {
		t.Helper()
		req := scopedRequest(http.MethodPost, "/collectors/"+collector+"/keys", collector, "live", `{"kind":"sec","env":"live"}`)
		rec := httptest.NewRecorder()
		state.handleKeyCreate(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create scoped key for %s: got %d: %s", collector, rec.Code, rec.Body.String())
		}
		var response map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &response)
		keyID, _ := response["key_id"].(string)
		record, _ := state.keyStore.FindByKeyID(context.Background(), keyID)
		return keyID, record
	}

	keyID, record := create("collector-b")
	if record == nil || len(record.CollectorGrants) != 1 || record.CollectorGrants[0].Collector != "collector-b" {
		t.Fatalf("created key grants = %#v, want collector-b grant", record)
	}
	if !record.CollectorGrants[0].Permissions[auth.PermEventsWrite] {
		t.Fatal("created scoped key does not grant events:write")
	}

	for _, operation := range []struct {
		name   string
		path   string
		handle func(http.ResponseWriter, *http.Request)
	}{
		{name: "revoke", path: "/collectors/collector-a/keys/" + keyID + "/revoke", handle: state.handleKeyRevoke},
		{name: "rotate", path: "/collectors/collector-a/keys/" + keyID + "/rotate", handle: state.handleKeyRotate},
	} {
		t.Run(operation.name, func(t *testing.T) {
			req := scopedRequest(http.MethodPost, operation.path, "collector-a", "live", "")
			req.SetPathValue("id", keyID)
			rec := httptest.NewRecorder()
			operation.handle(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("cross-collector %s: got %d, want 404: %s", operation.name, rec.Code, rec.Body.String())
			}
		})
	}

	record, _ = state.keyStore.FindByKeyID(context.Background(), keyID)
	if record.RevokedAt != nil {
		t.Fatal("cross-collector key operation revoked the target key")
	}
}

func TestScopedKeyCreateRejectsEnvironmentOutsideRouteScope(t *testing.T) {
	state := newTestCollectorState()
	req := scopedRequest(http.MethodPost, "/collectors/collector-a/keys", "collector-a", "test", `{"kind":"sec","env":"live"}`)
	rec := httptest.NewRecorder()

	state.handleKeyCreate(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("got %d, want 403: %s", rec.Code, rec.Body.String())
	}
}

func TestHandleKeyRotate_PreservesAllPolicyFields(t *testing.T) {
	state := newTestCollectorState()
	store := state.keyStore.(*memoryKeyStore)

	revokedAt := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	expiresAt := time.Date(2027, 6, 15, 0, 0, 0, 0, time.UTC)
	oldKeyID := "origkey1234"
	oldSecretHash := auth.HashSecret("old-secret-value", state.serverSecret)
	oldRecord := &auth.KeyRecord{
		ID:         oldKeyID,
		OrgID:      "org-42",
		ProjectID:  "proj-99",
		KeyID:      oldKeyID,
		SecretHash: oldSecretHash,
		Kind:       auth.KeyKindSecret,
		Mode:       auth.AccessMode("write"),
		Roles:      []auth.Role{auth.RoleIngestServer, auth.RoleProjectReadonly},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"live", "test"},
			Permissions: map[auth.Permission]bool{
				auth.PermEventsWrite: true,
				auth.PermEventsRead:  true,
			},
		}},
		AllowedEnvs:          []string{"live", "test"},
		AllowedServices:      []string{"checkout", "billing"},
		AllowedOrigins:       []string{"https://app.example.com"},
		AllowedIPs:           []string{"10.0.0.0/8", "192.168.1.10"},
		MaxPayloadBytes:      65536,
		MaxRequestsPerMinute: 120,
		MaxEventsPerMinute:   1200,
		SamplingRate:         0.25,
		AllowPII:             true,
		AllowAttachments:     true,
		RevokedAt:            &revokedAt,
		ExpiresAt:            &expiresAt,
	}

	// Ensure every field on auth.KeyRecord is populated with a non-zero value
	// so any future field added to auth.KeyRecord cannot silently slip past
	// this test as zero == zero.
	oldVal := reflect.ValueOf(*oldRecord)
	recType := oldVal.Type()
	for i := 0; i < recType.NumField(); i++ {
		if oldVal.Field(i).IsZero() {
			t.Fatalf("test fixture left auth.KeyRecord.%s zero; populate it so rotation preservation is verified", recType.Field(i).Name)
		}
	}

	if err := store.CreateKey(oldRecord); err != nil {
		t.Fatalf("seed old key: %v", err)
	}

	rotateReq := httptest.NewRequest(http.MethodPost, "/keys/"+oldKeyID+"/rotate", nil)
	rotateReq.SetPathValue("id", oldKeyID)
	rotateRec := httptest.NewRecorder()
	state.handleKeyRotate(rotateRec, rotateReq)

	if rotateRec.Code != http.StatusOK {
		t.Fatalf("rotate: expected 200, got %d: %s", rotateRec.Code, rotateRec.Body.String())
	}

	var resp map[string]any
	if err := json.Unmarshal(rotateRec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode rotate response: %v", err)
	}
	newKeyID, _ := resp["key_id"].(string)
	if newKeyID == "" || newKeyID == oldKeyID {
		t.Fatalf("new key_id = %q, want distinct non-empty id", newKeyID)
	}

	newRecord, err := store.FindByKeyID(context.Background(), newKeyID)
	if err != nil || newRecord == nil {
		t.Fatalf("find rotated key: rec=%v err=%v", newRecord, err)
	}

	newVal := reflect.ValueOf(*newRecord)
	for i := 0; i < recType.NumField(); i++ {
		field := recType.Field(i)
		oldField := oldVal.Field(i).Interface()
		newField := newVal.Field(i).Interface()
		switch field.Name {
		case "ID", "KeyID":
			if newField != newKeyID {
				t.Errorf("field %s = %v, want %q", field.Name, newField, newKeyID)
			}
		case "SecretHash":
			if reflect.DeepEqual(newField, oldField) || len(newRecord.SecretHash) == 0 {
				t.Errorf("field SecretHash was not rotated to a fresh non-empty hash")
			}
		case "RevokedAt":
			if newRecord.RevokedAt != nil {
				t.Errorf("field RevokedAt = %v, want nil", newRecord.RevokedAt)
			}
		default:
			if !reflect.DeepEqual(newField, oldField) {
				t.Errorf("field %s = %#v, want %#v", field.Name, newField, oldField)
			}
		}
	}

	// Verify slices and pointers are deep-copied (mutating old record does not affect rotated record).
	oldRecord.AllowedIPs[0] = "0.0.0.0/0"
	oldRecord.AllowedServices[0] = "mutated"
	oldRecord.AllowedOrigins[0] = "https://evil.example.com"
	oldRecord.AllowedEnvs[0] = "dev"
	oldRecord.Roles[0] = auth.RoleAdmin
	oldRecord.CollectorGrants[0].Permissions[auth.PermEventsDelete] = true
	*oldRecord.ExpiresAt = time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)

	if newRecord.AllowedIPs[0] != "10.0.0.0/8" {
		t.Fatalf("AllowedIPs aliased old record: %v", newRecord.AllowedIPs)
	}
	if newRecord.AllowedServices[0] != "checkout" {
		t.Fatalf("AllowedServices aliased old record: %v", newRecord.AllowedServices)
	}
	if newRecord.AllowedOrigins[0] != "https://app.example.com" {
		t.Fatalf("AllowedOrigins aliased old record: %v", newRecord.AllowedOrigins)
	}
	if newRecord.AllowedEnvs[0] != "live" {
		t.Fatalf("AllowedEnvs aliased old record: %v", newRecord.AllowedEnvs)
	}
	if newRecord.Roles[0] != auth.RoleIngestServer {
		t.Fatalf("Roles aliased old record: %v", newRecord.Roles)
	}
	if newRecord.CollectorGrants[0].Permissions[auth.PermEventsDelete] {
		t.Fatalf("CollectorGrants aliased old record: %#v", newRecord.CollectorGrants)
	}
	if !newRecord.ExpiresAt.Equal(time.Date(2027, 6, 15, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("ExpiresAt aliased old record: %v", newRecord.ExpiresAt)
	}
}
