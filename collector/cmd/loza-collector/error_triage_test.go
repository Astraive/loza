package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
)

func newTestTriageState(t *testing.T, encryptionKey string) (*collectorState, string) {
	t.Helper()
	triagePath := filepath.Join(t.TempDir(), "error-triage.json")
	state := &collectorState{
		cfg: collectorConfig{
			authDefaultCollector: "default",
			errorTriageFile:      triagePath,
			storageEncryptionKey: encryptionKey,
		},
	}
	return state, triagePath
}

func TestErrorTriageRoundTripAndPersistence(t *testing.T) {
	for _, tc := range []struct {
		name          string
		encryptionKey string
	}{
		{name: "plaintext", encryptionKey: ""},
		{name: "encrypted", encryptionKey: "test-triage-encryption-key-32bytes!"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, triagePath := newTestTriageState(t, tc.encryptionKey)
			mux := buildMux(state)

			// Initial GET returns empty map.
			getReq := httptest.NewRequest(http.MethodGet, "/error-groups/triage", nil)
			getRec := httptest.NewRecorder()
			mux.ServeHTTP(getRec, getReq)
			if getRec.Code != http.StatusOK {
				t.Fatalf("GET initial status = %d, want 200; body=%s", getRec.Code, getRec.Body.String())
			}
			var listResp errorGroupTriageListResponse
			if err := json.Unmarshal(getRec.Body.Bytes(), &listResp); err != nil {
				t.Fatalf("decode initial list: %v", err)
			}
			if len(listResp.Triage) != 0 {
				t.Fatalf("expected empty triage map, got %+v", listResp.Triage)
			}

			fp := "checkout-api::DatabaseTimeoutError::ERR_504"
			putURL := "/error-groups/" + url.PathEscape(fp) + "/triage"
			putReq := httptest.NewRequest(http.MethodPut, putURL, bytes.NewBufferString(`{"status":"resolved","assignee":"@maya"}`))
			putReq.Header.Set("Content-Type", "application/json")
			putRec := httptest.NewRecorder()
			mux.ServeHTTP(putRec, putReq)
			if putRec.Code != http.StatusOK {
				t.Fatalf("PUT status = %d, want 200; body=%s", putRec.Code, putRec.Body.String())
			}

			var saved ErrorGroupTriageRecord
			if err := json.Unmarshal(putRec.Body.Bytes(), &saved); err != nil {
				t.Fatalf("decode PUT response: %v", err)
			}
			if saved.Fingerprint != fp || saved.Status != ErrorTriageResolved || saved.Assignee != "@maya" {
				t.Fatalf("unexpected saved record: %+v", saved)
			}
			if saved.ResolvedAt == "" || saved.UpdatedAt == "" {
				t.Fatalf("expected resolved_at and updated_at to be populated: %+v", saved)
			}

			// Verify encrypted file is not raw JSON when key is configured.
			rawFile, err := os.ReadFile(triagePath)
			if err != nil {
				t.Fatalf("read persisted triage file: %v", err)
			}
			if tc.encryptionKey != "" && bytes.Contains(rawFile, []byte("DatabaseTimeoutError")) {
				t.Fatalf("expected encrypted file contents, found plaintext fingerprint")
			}

			// Simulate a fresh collector restart (new collectorState pointing to same file).
			restarted := &collectorState{
				cfg: collectorConfig{
					authDefaultCollector: "default",
					errorTriageFile:      triagePath,
					storageEncryptionKey: tc.encryptionKey,
				},
			}
			restartedMux := buildMux(restarted)

			reloadReq := httptest.NewRequest(http.MethodGet, "/error-groups/triage", nil)
			reloadRec := httptest.NewRecorder()
			restartedMux.ServeHTTP(reloadRec, reloadReq)
			if reloadRec.Code != http.StatusOK {
				t.Fatalf("GET after restart status = %d, want 200", reloadRec.Code)
			}
			var reloaded errorGroupTriageListResponse
			if err := json.Unmarshal(reloadRec.Body.Bytes(), &reloaded); err != nil {
				t.Fatalf("decode reloaded list: %v", err)
			}
			got, ok := reloaded.Triage[fp]
			if !ok {
				t.Fatalf("missing fingerprint %q after restart: %+v", fp, reloaded.Triage)
			}
			if got.Status != ErrorTriageResolved || got.Assignee != "@maya" || got.ResolvedAt != saved.ResolvedAt {
				t.Fatalf("reloaded record mismatch: got=%+v want=%+v", got, saved)
			}

			// Partial update: change status to ignored without clearing assignee, clears resolved_at.
			patchReq := httptest.NewRequest(http.MethodPut, putURL, bytes.NewBufferString(`{"status":"ignored"}`))
			patchReq.Header.Set("Content-Type", "application/json")
			patchRec := httptest.NewRecorder()
			restartedMux.ServeHTTP(patchRec, patchReq)
			if patchRec.Code != http.StatusOK {
				t.Fatalf("PUT status-only = %d, want 200", patchRec.Code)
			}
			var updated ErrorGroupTriageRecord
			if err := json.Unmarshal(patchRec.Body.Bytes(), &updated); err != nil {
				t.Fatalf("decode updated record: %v", err)
			}
			if updated.Status != ErrorTriageIgnored || updated.Assignee != "@maya" || updated.ResolvedAt != "" {
				t.Fatalf("expected ignored status, preserved assignee, cleared resolved_at; got %+v", updated)
			}
		})
	}
}

func TestErrorTriageValidationAndAuthProtection(t *testing.T) {
	serverSecret := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	readSecret := "read-secret-value-for-triage-test-1234"
	writeSecret := "write-secret-value-for-triage-test-1234"

	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:          true,
			authServerSecret:     serverSecret,
			authCacheTTL:         time.Minute,
			authNegativeCacheTTL: time.Minute,
			authDefaultCollector: "default",
			authCollectors:       []string{"default", "payments"},
			errorTriageFile:      filepath.Join(t.TempDir(), "triage.json"),
			authKeys: []collectorAuthKey{
				{
					name:        "reader",
					keyID:       "kread",
					secret:      readSecret,
					kind:        auth.KeyKindSecret,
					mode:        auth.ModePrivate,
					roles:       []auth.Role{auth.RoleProjectReadonly},
					collector:   "default",
					permissions: []auth.Permission{auth.PermEventsRead},
					allowedEnvs: []string{"prod"},
				},
				{
					name:        "writer",
					keyID:       "kwrite",
					secret:      writeSecret,
					kind:        auth.KeyKindSecret,
					mode:        auth.ModePrivate,
					roles:       []auth.Role{auth.RoleProjectAdmin},
					collector:   "default",
					permissions: []auth.Permission{auth.PermEventsRead, auth.PermProjectAdmin},
					allowedEnvs: []string{"prod"},
				},
			},
		},
	}
	mux := buildMux(state)

	readToken := "lz_sec_live_kread_" + readSecret
	writeToken := "lz_sec_live_kwrite_" + writeSecret

	// Unauthenticated GET is rejected with 401.
	unauthReq := httptest.NewRequest(http.MethodGet, "/error-groups/triage", nil)
	unauthRec := httptest.NewRecorder()
	mux.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET status = %d, want 401", unauthRec.Code)
	}

	// Read-only token can GET but cannot PUT (403).
	readGetReq := httptest.NewRequest(http.MethodGet, "/error-groups/triage", nil)
	readGetReq.Header.Set("Authorization", "Bearer "+readToken)
	readGetReq.Header.Set("X-Loza-Env", "prod")
	readGetRec := httptest.NewRecorder()
	mux.ServeHTTP(readGetRec, readGetReq)
	if readGetRec.Code != http.StatusOK {
		t.Fatalf("read token GET status = %d, want 200; body=%s", readGetRec.Code, readGetRec.Body.String())
	}

	readPutReq := httptest.NewRequest(http.MethodPut, "/error-groups/svc::Err::500/triage", bytes.NewBufferString(`{"status":"resolved"}`))
	readPutReq.Header.Set("Authorization", "Bearer "+readToken)
	readPutReq.Header.Set("X-Loza-Env", "prod")
	readPutRec := httptest.NewRecorder()
	mux.ServeHTTP(readPutRec, readPutReq)
	if readPutRec.Code != http.StatusForbidden {
		t.Fatalf("read token PUT status = %d, want 403", readPutRec.Code)
	}

	// Write token can PUT on default collector, and invalid status returns 400.
	badStatusReq := httptest.NewRequest(http.MethodPut, "/error-groups/svc::Err::500/triage", bytes.NewBufferString(`{"status":"archived"}`))
	badStatusReq.Header.Set("Authorization", "Bearer "+writeToken)
	badStatusReq.Header.Set("X-Loza-Env", "prod")
	badStatusRec := httptest.NewRecorder()
	mux.ServeHTTP(badStatusRec, badStatusReq)
	if badStatusRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid status PUT = %d, want 400", badStatusRec.Code)
	}

	okPutReq := httptest.NewRequest(http.MethodPut, "/collectors/default/error-groups/svc::Err::500/triage", bytes.NewBufferString(`{"status":"resolved"}`))
	okPutReq.Header.Set("Authorization", "Bearer "+writeToken)
	okPutReq.Header.Set("X-Loza-Env", "prod")
	okPutRec := httptest.NewRecorder()
	mux.ServeHTTP(okPutRec, okPutReq)
	if okPutRec.Code != http.StatusOK {
		t.Fatalf("write token canonical PUT = %d, want 200; body=%s", okPutRec.Code, okPutRec.Body.String())
	}

	// Cross-collector access is forbidden.
	crossReq := httptest.NewRequest(http.MethodGet, "/collectors/payments/error-groups/triage", nil)
	crossReq.Header.Set("Authorization", "Bearer "+writeToken)
	crossReq.Header.Set("X-Loza-Env", "prod")
	crossRec := httptest.NewRecorder()
	mux.ServeHTTP(crossRec, crossReq)
	if crossRec.Code != http.StatusForbidden {
		t.Fatalf("cross-collector GET = %d, want 403", crossRec.Code)
	}
}

func TestErrorTriageConcurrentSaves(t *testing.T) {
	state, triagePath := newTestTriageState(t, "concurrent-triage-key-32bytes!!")
	mux := buildMux(state)

	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				fp := fmt.Sprintf("svc-%d::Err::%d", worker, i)
				req := httptest.NewRequest(
					http.MethodPut,
					"/error-groups/"+url.PathEscape(fp)+"/triage",
					strings.NewReader(`{"status":"resolved","assignee":"@oncall"}`),
				)
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					errCh <- fmt.Errorf("worker %d iter %d: status=%d body=%s", worker, i, rec.Code, rec.Body.String())
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}

	loaded, err := loadErrorTriageFile(triagePath, "concurrent-triage-key-32bytes!!")
	if err != nil {
		t.Fatalf("load persisted triage file after concurrent saves: %v", err)
	}
	if got := len(loaded["default|"]); got != workers*perWorker {
		t.Fatalf("expected %d persisted records, got %d", workers*perWorker, got)
	}
}
