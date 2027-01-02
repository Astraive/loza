package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	publichttp "github.com/astraive/loza/collector/server/http"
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
		RevokedAt:            nil,
		ExpiresAt:            &expiresAt,
	}

	// Ensure every field on auth.KeyRecord (except RevokedAt, since revoked keys
	// are rejected by handleKeyRotate) is populated with a non-zero value so any
	// future field added to auth.KeyRecord cannot silently slip past this test.
	oldVal := reflect.ValueOf(*oldRecord)
	recType := oldVal.Type()
	for i := 0; i < recType.NumField(); i++ {
		if recType.Field(i).Name == "RevokedAt" {
			continue
		}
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

func TestHandleKeyRotate_PreservesAllPolicyAndMetadataFields(t *testing.T) {
	state := newTestCollectorState()
	store := state.keyStore.(*memoryKeyStore)

	expiresAt := time.Now().Add(2 * time.Hour).UTC().Truncate(time.Second)
	oldKeyID := "krestr01"
	oldSecret := "old-secret-token-value"
	oldRecord := &auth.KeyRecord{
		ID:         oldKeyID,
		OrgID:      "org_tenant_42",
		ProjectID:  "proj_billing_7",
		KeyID:      oldKeyID,
		SecretHash: auth.HashSecret(oldSecret, state.serverSecret),
		Kind:       auth.KeyKindSecret,
		Mode:       auth.ModePrivate,
		Roles:      []auth.Role{auth.RoleIngestServer},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"live"},
			Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
		}},
		AllowedEnvs:          []string{"live"},
		AllowedServices:      []string{"billing-api"},
		AllowedOrigins:       []string{"https://allowed.example"},
		AllowedIPs:           []string{"203.0.113.10/32"},
		MaxPayloadBytes:      32,
		MaxRequestsPerMinute: 2,
		MaxEventsPerMinute:   50,
		SamplingRate:         0.5,
		AllowPII:             true,
		AllowAttachments:     true,
		ExpiresAt:            &expiresAt,
	}
	if err := store.CreateKey(oldRecord); err != nil {
		t.Fatalf("create restricted key: %v", err)
	}

	rotateReq := httptest.NewRequest(http.MethodPost, "/keys/"+oldKeyID+"/rotate", nil)
	rotateReq.SetPathValue("id", oldKeyID)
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
	newFullKey, _ := rotateResp["key"].(string)
	if newKeyID == "" || newKeyID == oldKeyID || newFullKey == "" {
		t.Fatalf("unexpected rotate response: %#v", rotateResp)
	}

	newRec, err := store.FindByKeyID(context.Background(), newKeyID)
	if err != nil || newRec == nil {
		t.Fatalf("find rotated key: rec=%v err=%v", newRec, err)
	}

	// Verify every policy and metadata field is preserved on the rotated record.
	if newRec.ID != newKeyID || newRec.KeyID != newKeyID {
		t.Errorf("identity = (%q, %q), want (%q, %q)", newRec.ID, newRec.KeyID, newKeyID, newKeyID)
	}
	if newRec.OrgID != oldRecord.OrgID {
		t.Errorf("OrgID = %q, want %q", newRec.OrgID, oldRecord.OrgID)
	}
	if newRec.ProjectID != oldRecord.ProjectID {
		t.Errorf("ProjectID = %q, want %q", newRec.ProjectID, oldRecord.ProjectID)
	}
	if newRec.Kind != oldRecord.Kind {
		t.Errorf("Kind = %q, want %q", newRec.Kind, oldRecord.Kind)
	}
	if newRec.Mode != oldRecord.Mode {
		t.Errorf("Mode = %q, want %q", newRec.Mode, oldRecord.Mode)
	}
	if !reflect.DeepEqual(newRec.Roles, oldRecord.Roles) {
		t.Errorf("Roles = %#v, want %#v", newRec.Roles, oldRecord.Roles)
	}
	if !reflect.DeepEqual(newRec.CollectorGrants, oldRecord.CollectorGrants) {
		t.Errorf("CollectorGrants = %#v, want %#v", newRec.CollectorGrants, oldRecord.CollectorGrants)
	}
	if !reflect.DeepEqual(newRec.AllowedEnvs, oldRecord.AllowedEnvs) {
		t.Errorf("AllowedEnvs = %#v, want %#v", newRec.AllowedEnvs, oldRecord.AllowedEnvs)
	}
	if !reflect.DeepEqual(newRec.AllowedServices, oldRecord.AllowedServices) {
		t.Errorf("AllowedServices = %#v, want %#v", newRec.AllowedServices, oldRecord.AllowedServices)
	}
	if !reflect.DeepEqual(newRec.AllowedOrigins, oldRecord.AllowedOrigins) {
		t.Errorf("AllowedOrigins = %#v, want %#v", newRec.AllowedOrigins, oldRecord.AllowedOrigins)
	}
	if !reflect.DeepEqual(newRec.AllowedIPs, oldRecord.AllowedIPs) {
		t.Errorf("AllowedIPs = %#v, want %#v", newRec.AllowedIPs, oldRecord.AllowedIPs)
	}
	if newRec.MaxPayloadBytes != oldRecord.MaxPayloadBytes {
		t.Errorf("MaxPayloadBytes = %d, want %d", newRec.MaxPayloadBytes, oldRecord.MaxPayloadBytes)
	}
	if newRec.MaxRequestsPerMinute != oldRecord.MaxRequestsPerMinute {
		t.Errorf("MaxRequestsPerMinute = %d, want %d", newRec.MaxRequestsPerMinute, oldRecord.MaxRequestsPerMinute)
	}
	if newRec.MaxEventsPerMinute != oldRecord.MaxEventsPerMinute {
		t.Errorf("MaxEventsPerMinute = %d, want %d", newRec.MaxEventsPerMinute, oldRecord.MaxEventsPerMinute)
	}
	if newRec.SamplingRate != oldRecord.SamplingRate {
		t.Errorf("SamplingRate = %v, want %v", newRec.SamplingRate, oldRecord.SamplingRate)
	}
	if newRec.AllowPII != oldRecord.AllowPII {
		t.Errorf("AllowPII = %v, want %v", newRec.AllowPII, oldRecord.AllowPII)
	}
	if newRec.AllowAttachments != oldRecord.AllowAttachments {
		t.Errorf("AllowAttachments = %v, want %v", newRec.AllowAttachments, oldRecord.AllowAttachments)
	}
	if newRec.RevokedAt != nil {
		t.Errorf("RevokedAt = %v, want nil", newRec.RevokedAt)
	}
	if newRec.ExpiresAt == nil || !newRec.ExpiresAt.Equal(expiresAt) {
		t.Errorf("ExpiresAt = %v, want %v", newRec.ExpiresAt, expiresAt)
	}
	if newRec.ExpiresAt == oldRecord.ExpiresAt {
		t.Error("ExpiresAt pointer must not be shared between old and new records")
	}

	// Verify auth.Middleware enforces all preserved policies on the rotated key.
	var lastAuthCtx *auth.AuthContext
	var bodyReadErr error
	rl := auth.NewKeyRateLimiter()
	defer rl.Close()
	nextHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastAuthCtx = auth.GetAuthContext(r.Context())
		_, bodyReadErr = io.ReadAll(r.Body)
		if bodyReadErr != nil {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	handler := auth.Middleware(store, nil, state.serverSecret, auth.WithRateLimiter(rl))(nextHandler)

	makeReq := func(h http.Handler, key, service, origin, remoteAddr, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("X-API-Key", key)
		req.Header.Set("X-Loza-Env", "live")
		req.Header.Set("X-Loza-Service", service)
		req.Header.Set("Origin", origin)
		req.RemoteAddr = remoteAddr
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Old key must be rejected because it was revoked.
	oldFullKey := "lz_sec_live_" + oldKeyID + "_" + oldSecret
	if rec := makeReq(handler, oldFullKey, "billing-api", "https://allowed.example", "203.0.113.10:1234", `{"ok":1}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("old revoked key: got %d, want 401", rec.Code)
	}

	// Disallowed service must be rejected.
	if rec := makeReq(handler, newFullKey, "unauthorized-service", "https://allowed.example", "203.0.113.10:1234", `{"ok":1}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("disallowed service: got %d, want 401", rec.Code)
	}

	// Disallowed origin must be rejected.
	if rec := makeReq(handler, newFullKey, "billing-api", "https://disallowed.example", "203.0.113.10:1234", `{"ok":1}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("disallowed origin: got %d, want 401", rec.Code)
	}

	// Disallowed IP must be rejected.
	if rec := makeReq(handler, newFullKey, "billing-api", "https://allowed.example", "198.51.100.99:1234", `{"ok":1}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("disallowed IP: got %d, want 401", rec.Code)
	}

	// Valid request 1 succeeds and carries tenant metadata and policy fields in AuthContext.
	if rec := makeReq(handler, newFullKey, "billing-api", "https://allowed.example", "203.0.113.10:1234", `{"ok":1}`); rec.Code != http.StatusOK {
		t.Fatalf("allowed request 1: got %d, want 200", rec.Code)
	}
	if lastAuthCtx == nil {
		t.Fatal("expected AuthContext on allowed request")
	}
	if lastAuthCtx.OrgID != "org_tenant_42" || lastAuthCtx.ProjectID != "proj_billing_7" {
		t.Errorf("AuthContext tenant = (%q, %q), want (org_tenant_42, proj_billing_7)", lastAuthCtx.OrgID, lastAuthCtx.ProjectID)
	}
	if lastAuthCtx.MaxEventsPerMinute != 50 || lastAuthCtx.SamplingRate != 0.5 || !lastAuthCtx.AllowPII || !lastAuthCtx.AllowAttachments {
		t.Errorf("AuthContext policy mismatch: %#v", lastAuthCtx)
	}

	// Immediate follow-up request exceeds MaxRequestsPerMinute (2 rpm -> burst 1) and must be rejected.
	if rec := makeReq(handler, newFullKey, "billing-api", "https://allowed.example", "203.0.113.10:1234", `{"ok":1}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("rate-limited request 2: got %d, want 401", rec.Code)
	}

	// With a fresh rate limiter, an oversized payload hits MaxPayloadBytes (32 bytes).
	payloadRL := auth.NewKeyRateLimiter()
	defer payloadRL.Close()
	payloadHandler := auth.Middleware(store, nil, state.serverSecret, auth.WithRateLimiter(payloadRL))(nextHandler)
	if rec := makeReq(payloadHandler, newFullKey, "billing-api", "https://allowed.example", "203.0.113.10:1234", strings.Repeat("a", 64)); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized payload: got %d, want 413", rec.Code)
	}
	var maxBytesErr *http.MaxBytesError
	if !errors.As(bodyReadErr, &maxBytesErr) {
		t.Fatalf("expected *http.MaxBytesError, got %v", bodyReadErr)
	}
}

func TestHandleKeyRotate_RejectsRevokedKey(t *testing.T) {
	state := newTestCollectorState()
	store := state.keyStore.(*memoryKeyStore)

	revokedAt := time.Now().Add(-5 * time.Minute)
	if err := store.CreateKey(&auth.KeyRecord{
		ID:          "krevoked1",
		KeyID:       "krevoked1",
		SecretHash:  auth.HashSecret("secret", state.serverSecret),
		Kind:        auth.KeyKindSecret,
		Roles:       []auth.Role{auth.RoleIngestServer},
		AllowedEnvs: []string{"live"},
		RevokedAt:   &revokedAt,
	}); err != nil {
		t.Fatalf("create key: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/keys/krevoked1/rotate", nil)
	req.SetPathValue("id", "krevoked1")
	rec := httptest.NewRecorder()
	state.handleKeyRotate(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("rotate revoked key: got %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["error"] != "key_revoked" {
		t.Errorf("error = %v, want key_revoked", resp["error"])
	}
	if len(store.keys) != 1 {
		t.Errorf("store key count = %d, want 1 (no new key created)", len(store.keys))
	}
}

func TestHandleKeyRotate_RejectsExpiredKey(t *testing.T) {
	state := newTestCollectorState()
	store := state.keyStore.(*memoryKeyStore)

	expiredAt := time.Now().Add(-5 * time.Minute)
	if err := store.CreateKey(&auth.KeyRecord{
		ID:          "kexpired1",
		KeyID:       "kexpired1",
		SecretHash:  auth.HashSecret("secret", state.serverSecret),
		Kind:        auth.KeyKindSecret,
		Roles:       []auth.Role{auth.RoleIngestServer},
		AllowedEnvs: []string{"live"},
		ExpiresAt:   &expiredAt,
	}); err != nil {
		t.Fatalf("create key: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/keys/kexpired1/rotate", nil)
	req.SetPathValue("id", "kexpired1")
	rec := httptest.NewRecorder()
	state.handleKeyRotate(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("rotate expired key: got %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["error"] != "key_expired" {
		t.Errorf("error = %v, want key_expired", resp["error"])
	}
	if len(store.keys) != 1 {
		t.Errorf("store key count = %d, want 1 (no new key created)", len(store.keys))
	}
}

func TestKeyManagementScope(t *testing.T) {
	scopedAuthCtx := &auth.AuthContext{
		Roles: []auth.Role{auth.RoleProjectAdmin},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"dev"},
			Permissions:  map[auth.Permission]bool{auth.PermProjectAdmin: true},
		}},
	}
	unscopedAuthCtx := &auth.AuthContext{
		Roles: []auth.Role{auth.RoleProjectAdmin},
	}

	tests := []struct {
		name       string
		path       string
		pathCol    string
		authCtx    *auth.AuthContext
		scope      *publichttp.AuthorizedCollector
		wantScoped bool
		wantScope  publichttp.AuthorizedCollector
	}{
		{
			name:       "legacy_without_auth_context_is_unscoped",
			path:       "/keys",
			wantScoped: false,
		},
		{
			name:       "legacy_with_unscoped_principal_is_unscoped",
			path:       "/keys",
			authCtx:    unscopedAuthCtx,
			scope:      &publichttp.AuthorizedCollector{Name: "collector-a", Environment: "dev"},
			wantScoped: false,
		},
		{
			name:       "legacy_with_scoped_principal_uses_authorized_collector",
			path:       "/keys",
			authCtx:    scopedAuthCtx,
			scope:      &publichttp.AuthorizedCollector{Name: "collector-a", Environment: "dev"},
			wantScoped: true,
			wantScope:  publichttp.AuthorizedCollector{Name: "collector-a", Environment: "dev"},
		},
		{
			name:       "legacy_with_scoped_principal_missing_context_fails_closed",
			path:       "/keys",
			authCtx:    scopedAuthCtx,
			wantScoped: true,
			wantScope:  publichttp.AuthorizedCollector{},
		},
		{
			name:       "legacy_with_scoped_principal_empty_env_fails_closed",
			path:       "/keys",
			authCtx:    scopedAuthCtx,
			scope:      &publichttp.AuthorizedCollector{Name: "collector-a", Environment: "   "},
			wantScoped: true,
			wantScope:  publichttp.AuthorizedCollector{},
		},
		{
			name:       "legacy_with_scoped_principal_empty_collector_fails_closed",
			path:       "/keys",
			authCtx:    scopedAuthCtx,
			scope:      &publichttp.AuthorizedCollector{Name: "   ", Environment: "dev"},
			wantScoped: true,
			wantScope:  publichttp.AuthorizedCollector{},
		},
		{
			name:       "canonical_route_without_auth_context_uses_authorized_collector",
			path:       "/collectors/collector-a/keys",
			pathCol:    "collector-a",
			scope:      &publichttp.AuthorizedCollector{Name: "collector-a", Environment: "dev"},
			wantScoped: true,
			wantScope:  publichttp.AuthorizedCollector{Name: "collector-a", Environment: "dev"},
		},
		{
			name:       "canonical_route_missing_context_fails_closed",
			path:       "/collectors/collector-a/keys",
			pathCol:    "collector-a",
			wantScoped: true,
			wantScope:  publichttp.AuthorizedCollector{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tt.path, nil)
			if tt.pathCol != "" {
				req.SetPathValue("collector", tt.pathCol)
			}
			ctx := req.Context()
			if tt.authCtx != nil {
				ctx = auth.WithAuthContext(ctx, tt.authCtx)
			}
			if tt.scope != nil {
				ctx = publichttp.WithAuthorizedCollector(ctx, tt.scope.Name, tt.scope.Environment)
			}
			req = req.WithContext(ctx)

			gotScope, gotScoped := keyManagementScope(req)
			if gotScoped != tt.wantScoped {
				t.Fatalf("scoped = %v, want %v", gotScoped, tt.wantScoped)
			}
			if gotScope != tt.wantScope {
				t.Fatalf("scope = %+v, want %+v", gotScope, tt.wantScope)
			}
		})
	}
}

func TestScopedPrincipalKeyHandlersFailClosedWithoutResolvedScope(t *testing.T) {
	state := newTestCollectorState()
	store := state.keyStore.(*memoryKeyStore)

	targetKeyID := "ktarget01"
	if err := store.CreateKey(&auth.KeyRecord{
		ID:          targetKeyID,
		KeyID:       targetKeyID,
		SecretHash:  auth.HashSecret("secret", state.serverSecret),
		Kind:        auth.KeyKindSecret,
		Roles:       []auth.Role{auth.RoleIngestServer},
		AllowedEnvs: []string{"dev"},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"dev"},
			Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
		}},
	}); err != nil {
		t.Fatalf("create target key: %v", err)
	}

	scopedAuthCtx := &auth.AuthContext{
		Roles: []auth.Role{auth.RoleProjectAdmin},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"dev"},
			Permissions:  map[auth.Permission]bool{auth.PermProjectAdmin: true},
		}},
	}

	incompleteScopes := []struct {
		name  string
		scope *publichttp.AuthorizedCollector
	}{
		{name: "missing_authorized_collector", scope: nil},
		{name: "empty_collector_name", scope: &publichttp.AuthorizedCollector{Name: "", Environment: "dev"}},
		{name: "empty_environment", scope: &publichttp.AuthorizedCollector{Name: "collector-a", Environment: ""}},
	}

	for _, tc := range incompleteScopes {
		t.Run(tc.name, func(t *testing.T) {
			withCtx := func(req *http.Request) *http.Request {
				ctx := auth.WithAuthContext(req.Context(), scopedAuthCtx)
				if tc.scope != nil {
					ctx = publichttp.WithAuthorizedCollector(ctx, tc.scope.Name, tc.scope.Environment)
				}
				return req.WithContext(ctx)
			}

			// Create must fail closed with 403 collector_scope_mismatch.
			createReq := withCtx(httptest.NewRequest(http.MethodPost, "/keys", strings.NewReader(`{"kind":"sec","env":"dev"}`)))
			createReq.Header.Set("Content-Type", "application/json")
			createRec := httptest.NewRecorder()
			state.handleKeyCreate(createRec, createReq)
			if createRec.Code != http.StatusForbidden {
				t.Fatalf("create: got %d, want 403: %s", createRec.Code, createRec.Body.String())
			}

			// Revoke must fail closed with 404 key_not_found.
			revokeReq := withCtx(httptest.NewRequest(http.MethodPost, "/keys/"+targetKeyID+"/revoke", nil))
			revokeReq.SetPathValue("id", targetKeyID)
			revokeRec := httptest.NewRecorder()
			state.handleKeyRevoke(revokeRec, revokeReq)
			if revokeRec.Code != http.StatusNotFound {
				t.Fatalf("revoke: got %d, want 404: %s", revokeRec.Code, revokeRec.Body.String())
			}

			// Rotate must fail closed with 404 key_not_found.
			rotateReq := withCtx(httptest.NewRequest(http.MethodPost, "/keys/"+targetKeyID+"/rotate", nil))
			rotateReq.SetPathValue("id", targetKeyID)
			rotateRec := httptest.NewRecorder()
			state.handleKeyRotate(rotateRec, rotateReq)
			if rotateRec.Code != http.StatusNotFound {
				t.Fatalf("rotate: got %d, want 404: %s", rotateRec.Code, rotateRec.Body.String())
			}
		})
	}

	// Target key must remain active and no extra keys should have been created.
	rec, _ := store.FindByKeyID(context.Background(), targetKeyID)
	if rec == nil || rec.RevokedAt != nil {
		t.Fatalf("target key was unexpectedly modified: %#v", rec)
	}
	if len(store.keys) != 1 {
		t.Fatalf("store key count = %d, want 1", len(store.keys))
	}
}

func TestLegacyKeyManagementEnforcesPrincipalCollectorScope(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-server-secret-for-key-scope-32bytes!"
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a", "collector-b"}
	cfg.authKeys = []collectorAuthKey{
		{
			name:   "global-admin",
			keyID:  "kadmin",
			secret: "adminsecretvalue12345678",
			kind:   auth.KeyKindSecret,
			mode:   auth.ModePrivate,
			roles:  []auth.Role{auth.RoleProjectAdmin},
		},
		{
			name:        "victim-collector-b",
			keyID:       "kvictimb",
			secret:      "victimsecretvalue1234567",
			kind:        auth.KeyKindSecret,
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleIngestServer},
			collector:   "collector-b",
			permissions: []auth.Permission{auth.PermEventsWrite},
			allowedEnvs: []string{"dev"},
		},
	}
	cfg.authTokens = []collectorAuthToken{
		{
			name:        "admin-collector-a-dev",
			token:       "tok-admin-a-dev",
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectAdmin},
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"dev"},
		},
	}

	state := &collectorState{cfg: cfg}
	state.ready.Store(true)
	mux := buildMux(state)

	// Also seed a multi-grant key spanning both collector-a/dev and collector-b/dev
	// to verify keyBelongsExclusivelyToScope remains strict on legacy routes.
	store := state.keyStore.(*memoryKeyStore)
	if err := store.CreateKey(&auth.KeyRecord{
		ID:          "kmulti",
		KeyID:       "kmulti",
		SecretHash:  auth.HashSecret("multisecretvalue12345678", state.serverSecret),
		Kind:        auth.KeyKindSecret,
		Roles:       []auth.Role{auth.RoleIngestServer},
		AllowedEnvs: []string{"dev"},
		CollectorGrants: []auth.CollectorGrant{
			{
				Collector:    "collector-a",
				Environments: []string{"dev"},
				Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
			},
			{
				Collector:    "collector-b",
				Environments: []string{"dev"},
				Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
			},
		},
	}); err != nil {
		t.Fatalf("seed multi-grant key: %v", err)
	}

	doReq := func(method, path, bearer, env, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	assertErrorCode := func(rec *httptest.ResponseRecorder, wantStatus int, wantErr string) {
		t.Helper()
		if rec.Code != wantStatus {
			t.Fatalf("status = %d, want %d: %s", rec.Code, wantStatus, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode error response: %v (%s)", err, rec.Body.String())
		}
		if resp["error"] != wantErr {
			t.Fatalf("error = %v, want %q", resp["error"], wantErr)
		}
	}

	// Baseline canonical route blocks global kadmin rotation with 404 key_not_found.
	assertErrorCode(
		doReq(http.MethodPost, "/collectors/collector-a/keys/kadmin/rotate", "tok-admin-a-dev", "dev", ""),
		http.StatusNotFound,
		"key_not_found",
	)

	// Legacy rotate/revoke with collector-a/dev token must block global kadmin,
	// cross-collector kvictimb, and multi-grant kmulti with 404 key_not_found.
	for _, tc := range []struct {
		name   string
		method string
		path   string
	}{
		{name: "legacy_rotate_global_kadmin", method: http.MethodPost, path: "/keys/kadmin/rotate"},
		{name: "legacy_revoke_global_kadmin", method: http.MethodPost, path: "/keys/kadmin/revoke"},
		{name: "legacy_delete_global_kadmin", method: http.MethodDelete, path: "/keys/kadmin"},
		{name: "legacy_revoke_victim_b", method: http.MethodPost, path: "/keys/kvictimb/revoke"},
		{name: "legacy_delete_victim_b", method: http.MethodDelete, path: "/keys/kvictimb"},
		{name: "legacy_rotate_victim_b", method: http.MethodPost, path: "/keys/kvictimb/rotate"},
		{name: "legacy_revoke_multi_grant", method: http.MethodPost, path: "/keys/kmulti/revoke"},
		{name: "legacy_rotate_multi_grant", method: http.MethodPost, path: "/keys/kmulti/rotate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(tc.method, tc.path, "tok-admin-a-dev", "dev", "")
			assertErrorCode(rec, http.StatusNotFound, "key_not_found")
		})
	}

	// Verify none of the protected keys were revoked.
	for _, id := range []string{"kadmin", "kvictimb", "kmulti"} {
		rec, _ := store.FindByKeyID(context.Background(), id)
		if rec == nil || rec.RevokedAt != nil {
			t.Fatalf("key %q should remain active, got %#v", id, rec)
		}
	}

	// Legacy create for env=live with collector-a/dev token must return 403 collector_scope_mismatch.
	assertErrorCode(
		doReq(http.MethodPost, "/keys", "tok-admin-a-dev", "dev", `{"kind":"sec","env":"live","name":"unscoped-live-key"}`),
		http.StatusForbidden,
		"collector_scope_mismatch",
	)

	// Legacy create for env=dev with collector-a/dev token must succeed and attach collector-a/dev CollectorGrants.
	createRec := doReq(http.MethodPost, "/keys", "tok-admin-a-dev", "dev", `{"kind":"sec","env":"dev","name":"scoped-dev-key"}`)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("legacy scoped create: status = %d, want 201: %s", createRec.Code, createRec.Body.String())
	}
	var createResp map[string]any
	if err := json.Unmarshal(createRec.Body.Bytes(), &createResp); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	createdID, _ := createResp["key_id"].(string)
	if createdID == "" {
		t.Fatal("expected created key_id")
	}
	createdKey, _ := store.FindByKeyID(context.Background(), createdID)
	if createdKey == nil {
		t.Fatalf("created key %q not found in store", createdID)
	}
	wantGrants := []auth.CollectorGrant{{
		Collector:    "collector-a",
		Environments: []string{"dev"},
		Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
	}}
	if !reflect.DeepEqual(createdKey.CollectorGrants, wantGrants) {
		t.Fatalf("created key CollectorGrants = %#v, want %#v", createdKey.CollectorGrants, wantGrants)
	}

	// Scoped token can rotate and revoke its own collector-a/dev key on legacy routes.
	rotateOwnRec := doReq(http.MethodPost, "/keys/"+createdID+"/rotate", "tok-admin-a-dev", "dev", "")
	if rotateOwnRec.Code != http.StatusOK {
		t.Fatalf("legacy scoped rotate own key: status = %d, want 200: %s", rotateOwnRec.Code, rotateOwnRec.Body.String())
	}
	var rotateOwnResp map[string]any
	if err := json.Unmarshal(rotateOwnRec.Body.Bytes(), &rotateOwnResp); err != nil {
		t.Fatalf("decode rotate response: %v", err)
	}
	rotatedID, _ := rotateOwnResp["key_id"].(string)
	if rotatedID == "" || rotatedID == createdID {
		t.Fatalf("unexpected rotated key_id: %q", rotatedID)
	}
	rotatedKey, _ := store.FindByKeyID(context.Background(), rotatedID)
	if rotatedKey == nil || !reflect.DeepEqual(rotatedKey.CollectorGrants, wantGrants) {
		t.Fatalf("rotated key CollectorGrants = %#v, want %#v", rotatedKey, wantGrants)
	}
	revokeOwnRec := doReq(http.MethodPost, "/keys/"+rotatedID+"/revoke", "tok-admin-a-dev", "dev", "")
	if revokeOwnRec.Code != http.StatusOK {
		t.Fatalf("legacy scoped revoke own key: status = %d, want 200: %s", revokeOwnRec.Code, revokeOwnRec.Body.String())
	}

	// Unscoped global admin key continues to create and rotate unscoped keys on legacy routes.
	globalAdminKey := "lz_sec_live_kadmin_adminsecretvalue12345678"
	globalCreateRec := doReq(http.MethodPost, "/keys", globalAdminKey, "", `{"kind":"sec","env":"live","name":"global-live-key"}`)
	if globalCreateRec.Code != http.StatusCreated {
		t.Fatalf("legacy global admin create: status = %d, want 201: %s", globalCreateRec.Code, globalCreateRec.Body.String())
	}
	var globalCreateResp map[string]any
	if err := json.Unmarshal(globalCreateRec.Body.Bytes(), &globalCreateResp); err != nil {
		t.Fatalf("decode global create response: %v", err)
	}
	globalKeyID, _ := globalCreateResp["key_id"].(string)
	globalKeyRecord, _ := store.FindByKeyID(context.Background(), globalKeyID)
	if globalKeyRecord == nil {
		t.Fatalf("global key %q not found in store", globalKeyID)
	}
	if len(globalKeyRecord.CollectorGrants) != 0 {
		t.Fatalf("global admin created key unexpectedly has CollectorGrants: %#v", globalKeyRecord.CollectorGrants)
	}

	globalRotateRec := doReq(http.MethodPost, "/keys/"+globalKeyID+"/rotate", globalAdminKey, "", "")
	if globalRotateRec.Code != http.StatusOK {
		t.Fatalf("legacy global admin rotate: status = %d, want 200: %s", globalRotateRec.Code, globalRotateRec.Body.String())
	}
}

func TestKeyBelongsExclusivelyToScope(t *testing.T) {
	scope := publichttp.AuthorizedCollector{Name: "collector-a", Environment: "live"}
	singleGrant := []auth.CollectorGrant{{
		Collector:    "collector-a",
		Environments: []string{"live"},
		Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
	}}

	tests := []struct {
		name   string
		record *auth.KeyRecord
		scope  publichttp.AuthorizedCollector
		want   bool
	}{
		{
			name: "pure_scoped_secret_key_with_matching_allowed_envs",
			record: &auth.KeyRecord{
				KeyID:           "kscoped",
				Kind:            auth.KeyKindSecret,
				AllowedEnvs:     []string{"live"},
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  true,
		},
		{
			name: "pure_scoped_public_key_with_empty_allowed_envs",
			record: &auth.KeyRecord{
				KeyID:           "kpub",
				Kind:            auth.KeyKindPublic,
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  true,
		},
		{
			name: "rejects_single_grant_record_with_global_roles",
			record: &auth.KeyRecord{
				KeyID:           "kglobalrole",
				Kind:            auth.KeyKindSecret,
				Roles:           []auth.Role{auth.RoleProjectAdmin},
				AllowedEnvs:     []string{"live"},
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  false,
		},
		{
			name: "rejects_hybrid_auth_token_with_roles_and_grants",
			record: &auth.KeyRecord{
				KeyID:           "tokhash",
				Kind:            auth.KeyKindToken,
				Roles:           []auth.Role{auth.RoleProjectAdmin},
				AllowedEnvs:     []string{"live"},
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  false,
		},
		{
			name: "rejects_roleless_token_kind",
			record: &auth.KeyRecord{
				KeyID:           "tokroleless",
				Kind:            auth.KeyKindToken,
				AllowedEnvs:     []string{"live"},
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  false,
		},
		{
			name: "rejects_local_dev_kind",
			record: &auth.KeyRecord{
				KeyID:           "klocal",
				Kind:            auth.KeyKindLocal,
				AllowedEnvs:     []string{"live"},
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  false,
		},
		{
			name: "rejects_extra_allowed_envs_outside_scope",
			record: &auth.KeyRecord{
				KeyID:           "kmultienv",
				Kind:            auth.KeyKindSecret,
				AllowedEnvs:     []string{"live", "test"},
				CollectorGrants: singleGrant,
			},
			scope: scope,
			want:  false,
		},
		{
			name: "rejects_wrong_collector_grant",
			record: &auth.KeyRecord{
				KeyID:       "kother",
				Kind:        auth.KeyKindSecret,
				AllowedEnvs: []string{"live"},
				CollectorGrants: []auth.CollectorGrant{{
					Collector:    "collector-b",
					Environments: []string{"live"},
					Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
				}},
			},
			scope: scope,
			want:  false,
		},
		{
			name: "rejects_multi_grant_record",
			record: &auth.KeyRecord{
				KeyID:       "kmulti",
				Kind:        auth.KeyKindSecret,
				AllowedEnvs: []string{"live"},
				CollectorGrants: []auth.CollectorGrant{
					{
						Collector:    "collector-a",
						Environments: []string{"live"},
						Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
					},
					{
						Collector:    "collector-b",
						Environments: []string{"live"},
						Permissions:  map[auth.Permission]bool{auth.PermEventsWrite: true},
					},
				},
			},
			scope: scope,
			want:  false,
		},
		{
			name:   "rejects_nil_record",
			record: nil,
			scope:  scope,
			want:   false,
		},
		{
			name: "rejects_empty_scope",
			record: &auth.KeyRecord{
				KeyID:           "kscoped",
				Kind:            auth.KeyKindSecret,
				AllowedEnvs:     []string{"live"},
				CollectorGrants: singleGrant,
			},
			scope: publichttp.AuthorizedCollector{},
			want:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := keyBelongsExclusivelyToScope(tc.record, tc.scope); got != tc.want {
				t.Fatalf("keyBelongsExclusivelyToScope() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestScopedKeyManagementPreventsPrivilegeEscalation(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-server-secret-for-privesc-guard-32b!"
	cfg.authDefaultCollector = "collector-a"
	cfg.authCollectors = []string{"collector-a", "collector-b"}
	cfg.authKeys = []collectorAuthKey{
		{
			name:   "global-admin",
			keyID:  "kglobaladmin",
			secret: "globaladminsecret1234567",
			kind:   auth.KeyKindSecret,
			mode:   auth.ModePrivate,
			roles:  []auth.Role{auth.RoleProjectAdmin},
		},
		{
			name:        "hybrid-key",
			keyID:       "khybridkey",
			secret:      "hybridkeysecret123456789",
			kind:        auth.KeyKindSecret,
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectAdmin},
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"live"},
		},
	}
	cfg.authGrants = []collectorAuthGrant{
		{
			name:        "scope-admin",
			keyID:       "kscopeadmin",
			secret:      "scopeadminsecret12345678",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"live"},
		},
		{
			name:        "scope-admin-with-read",
			keyID:       "kadminread",
			secret:      "adminreadsecret123456789",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin, auth.PermEventsRead},
			allowedEnvs: []string{"live"},
		},
		{
			name:        "events-privileged",
			keyID:       "keventspriv",
			secret:      "eventsprivsecret12345678",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsRead, auth.PermEventsWrite, auth.PermEventsDelete},
			allowedEnvs: []string{"live"},
		},
		{
			name:        "peer-admin",
			keyID:       "kpeeradmin",
			secret:      "peeradminsecret123456789",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"live"},
		},
		{
			name:        "ingest-only",
			keyID:       "kingestonly",
			secret:      "ingestonlysecret12345678",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsWrite},
			allowedEnvs: []string{"live"},
		},
		{
			name:        "read-write",
			keyID:       "kreadwrite",
			secret:      "readwritesecret123456789",
			kind:        auth.KeyKindSecret,
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermEventsRead, auth.PermEventsWrite},
			allowedEnvs: []string{"live"},
		},
	}
	cfg.authTokens = []collectorAuthToken{
		{
			name:        "hybrid-token",
			token:       "tok-hybrid-a-live",
			mode:        auth.ModePrivate,
			roles:       []auth.Role{auth.RoleProjectAdmin},
			collector:   "collector-a",
			permissions: []auth.Permission{auth.PermProjectAdmin},
			allowedEnvs: []string{"live"},
		},
	}

	state := &collectorState{cfg: cfg}
	state.ready.Store(true)
	mux := buildMux(state)

	store := state.keyStore.(*memoryKeyStore)
	hybridTokenID := auth.TokenLookupID("tok-hybrid-a-live", state.serverSecret)

	scopeAdminBearer := "lz_sec_live_kscopeadmin_scopeadminsecret12345678"
	adminReadBearer := "lz_sec_live_kadminread_adminreadsecret123456789"
	hybridTokenBearer := "tok-hybrid-a-live"
	globalAdminBearer := "lz_sec_live_kglobaladmin_globaladminsecret1234567"

	doReq := func(method, path, bearer, env string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("Authorization", "Bearer "+bearer)
		if env != "" {
			req.Header.Set("X-Loza-Env", env)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	assertErr := func(t *testing.T, rec *httptest.ResponseRecorder, wantStatus int, wantErr string) {
		t.Helper()
		if rec.Code != wantStatus {
			t.Fatalf("status = %d, want %d: %s", rec.Code, wantStatus, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v (%s)", err, rec.Body.String())
		}
		if resp["error"] != wantErr {
			t.Fatalf("error = %v, want %q", resp["error"], wantErr)
		}
	}

	// 1. Scoped project:admin cannot rotate a peer key with unheld permissions (events:read, events:delete).
	for _, tc := range []struct {
		name   string
		bearer string
		path   string
	}{
		{name: "canonical_roleless_scope_admin", bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/keventspriv/rotate"},
		{name: "legacy_role_bound_scoped_token", bearer: hybridTokenBearer, path: "/keys/keventspriv/rotate"},
	} {
		t.Run("reject_higher_privilege_peer_"+tc.name, func(t *testing.T) {
			assertErr(t, doReq(http.MethodPost, tc.path, tc.bearer, "live"), http.StatusForbidden, "insufficient_permissions")
		})
	}

	// 2. Scoped project:admin cannot rotate or revoke hybrid keys or hybrid tokens carrying global roles.
	for _, tc := range []struct {
		name   string
		method string
		bearer string
		path   string
	}{
		{name: "canonical_rotate_hybrid_key", method: http.MethodPost, bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/khybridkey/rotate"},
		{name: "canonical_revoke_hybrid_key", method: http.MethodPost, bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/khybridkey/revoke"},
		{name: "legacy_rotate_hybrid_key", method: http.MethodPost, bearer: hybridTokenBearer, path: "/keys/khybridkey/rotate"},
		{name: "legacy_revoke_hybrid_key", method: http.MethodPost, bearer: hybridTokenBearer, path: "/keys/khybridkey/revoke"},
		{name: "canonical_rotate_hybrid_token", method: http.MethodPost, bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/" + hybridTokenID + "/rotate"},
		{name: "canonical_revoke_hybrid_token", method: http.MethodPost, bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/" + hybridTokenID + "/revoke"},
		{name: "legacy_rotate_hybrid_token", method: http.MethodPost, bearer: hybridTokenBearer, path: "/keys/" + hybridTokenID + "/rotate"},
		{name: "legacy_revoke_hybrid_token", method: http.MethodPost, bearer: hybridTokenBearer, path: "/keys/" + hybridTokenID + "/revoke"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertErr(t, doReq(tc.method, tc.path, tc.bearer, "live"), http.StatusNotFound, "key_not_found")
		})
	}

	// 3. Scoped admin holding project:admin + events:read still cannot rotate keventspriv (lacks events:delete).
	assertErr(
		t,
		doReq(http.MethodPost, "/collectors/collector-a/keys/keventspriv/rotate", adminReadBearer, "live"),
		http.StatusForbidden,
		"insufficient_permissions",
	)

	// Verify all protected targets remain active.
	for _, id := range []string{"keventspriv", "khybridkey", hybridTokenID} {
		rec, _ := store.FindByKeyID(context.Background(), id)
		if rec == nil || rec.RevokedAt != nil {
			t.Fatalf("protected key %q should remain active, got %#v", id, rec)
		}
	}

	// 4. Scoped project:admin can rotate a peer key whose permissions it holds (project:admin) and an ingest-only key (events:write).
	for _, tc := range []struct {
		name   string
		bearer string
		path   string
	}{
		{name: "peer_same_permissions", bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/kpeeradmin/rotate"},
		{name: "ingest_only_key", bearer: scopeAdminBearer, path: "/collectors/collector-a/keys/kingestonly/rotate"},
		{name: "admin_with_read_rotates_read_write", bearer: adminReadBearer, path: "/collectors/collector-a/keys/kreadwrite/rotate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(http.MethodPost, tc.path, tc.bearer, "live")
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
			}
		})
	}

	// 5. Global unscoped admin retains full ability to rotate hybrid keys on legacy routes.
	globalRotate := doReq(http.MethodPost, "/keys/khybridkey/rotate", globalAdminBearer, "")
	if globalRotate.Code != http.StatusOK {
		t.Fatalf("global admin rotate hybrid key: status = %d, want 200: %s", globalRotate.Code, globalRotate.Body.String())
	}
}
