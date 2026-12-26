package commands

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/cli/internal/config"
)

// Regression for MASS-0028: DoctorCommand accepted ctx but every client call
// used its own context.Background(), so canceling the caller's context could
// not stop an in-flight health check.
func TestDoctorCommandStopsHealthChecksOnCanceledContext(t *testing.T) {
	entered := make(chan struct{})
	var enteredOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			enteredOnce.Do(func() { close(entered) })
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := config.Config{
		CollectorRepoPath: t.TempDir(),
		SpecRepoPath:      t.TempDir(),
		CollectorURL:      srv.URL,
		DuckDBPath:        filepath.Join(t.TempDir(), "doctor.db"),
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type result struct {
		err error
	}
	done := make(chan result, 1)
	go func() {
		done <- result{err: DoctorCommand(ctx, cfg, []string{"--metrics=false"})}
	}()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("doctor never reached the blocking health check")
	}
	cancel()

	select {
	case res := <-done:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("expected canceled context error, got %v", res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("DoctorCommand did not stop after the caller canceled the context")
	}
}

func TestDoctorReadOnlyCollectorOnlySkipsCortexAndAvoidsWrites(t *testing.T) {
	t.Setenv("LOZA_CORTEX_URL", "")

	var (
		mu             sync.Mutex
		pathsHit       = map[string]int{}
		queryBody      map[string]any
		validateCalled bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		pathsHit[r.URL.Path]++
		mu.Unlock()

		switch r.URL.Path {
		case "/health", "/ready":
			w.WriteHeader(http.StatusOK)
		case "/collectors/default/status":
			if r.Header.Get("X-Loza-Env") != "default" {
				t.Errorf("status missing X-Loza-Env=default, got %q", r.Header.Get("X-Loza-Env"))
			}
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/validate":
			mu.Lock()
			validateCalled = true
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"valid":true}`))
		case "/collectors/default/query":
			var req map[string]any
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			queryBody = req
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
		case "/metrics":
			_, _ = w.Write([]byte("loza_collector_events_accepted_total 0\n"))
		case "/collectors/default/events":
			t.Errorf("default doctor must not write synthetic events to POST /collectors/default/events")
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected collector path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Point DuckDBPath at a non-existent directory path that would fail if
	// doctor tried to open DuckDB directly.
	cfg := config.Config{
		CollectorRepoPath: t.TempDir(),
		SpecRepoPath:      t.TempDir(),
		CollectorURL:      srv.URL,
		DuckDBPath:        filepath.Join(t.TempDir(), "nonexistent-dir", "locked.db"),
	}

	out, err := captureStdout(t, func() error {
		return DoctorCommand(context.Background(), cfg, nil)
	})
	if err != nil {
		t.Fatalf("DoctorCommand failed on collector-only workspace: %v\noutput:\n%s", err, out)
	}
	if !validateCalled {
		t.Fatal("expected doctor to call POST /collectors/default/validate")
	}
	if _, hasQuery := queryBody["query"]; hasQuery {
		t.Fatalf("doctor query must not send raw query field: %#v", queryBody)
	}
	if _, hasSQL := queryBody["sql"]; hasSQL {
		t.Fatalf("doctor query must not send raw sql field: %#v", queryBody)
	}
	if queryBody["limit"] != float64(1) {
		t.Fatalf("doctor query body = %#v, want limit=1", queryBody)
	}
	if pathsHit["/collectors/default/events"] != 0 {
		t.Fatalf("expected zero POST /collectors/default/events calls, got %d", pathsHit["/collectors/default/events"])
	}
	if !strings.Contains(out, "SKIP  cortex health") || !strings.Contains(out, "SKIP  cortex ready") {
		t.Fatalf("expected SKIP output for unconfigured Cortex checks, got:\n%s", out)
	}
}

func TestDoctorProbeIngestFlagSendsSyntheticEvent(t *testing.T) {
	t.Setenv("LOZA_CORTEX_URL", "")

	var ingestHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health", "/ready":
			w.WriteHeader(http.StatusOK)
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/validate":
			_, _ = w.Write([]byte(`{"valid":true}`))
		case "/collectors/default/query":
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
		case "/collectors/default/events":
			ingestHits++
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"accepted"}`))
		case "/metrics":
			_, _ = w.Write([]byte("loza_collector_events_accepted_total 1\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		CollectorRepoPath: t.TempDir(),
		SpecRepoPath:      t.TempDir(),
		CollectorURL:      srv.URL,
	}

	if _, err := captureStdout(t, func() error {
		return DoctorCommand(context.Background(), cfg, []string{"--probe-ingest"})
	}); err != nil {
		t.Fatalf("DoctorCommand --probe-ingest: %v", err)
	}
	if ingestHits != 1 {
		t.Fatalf("expected 1 POST /events call with --probe-ingest, got %d", ingestHits)
	}
}

func TestDoctorCortexFlagForcesCortexChecks(t *testing.T) {
	collectorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health", "/ready":
			w.WriteHeader(http.StatusOK)
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/validate":
			_, _ = w.Write([]byte(`{"valid":true}`))
		case "/collectors/default/query":
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
		case "/metrics":
			_, _ = w.Write([]byte("loza_collector_events_accepted_total 0\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer collectorSrv.Close()

	var cortexHits int
	cortexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cortexHits++
		switch r.URL.Path {
		case "/healthz", "/readyz":
			w.WriteHeader(http.StatusOK)
		case "/metrics":
			_, _ = w.Write([]byte("loza_cortex_events_total 0\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer cortexSrv.Close()

	// Set LOZA_CORTEX_URL so getCortexURL resolves to our mock server while
	// cfg.Cortex remains nil.
	t.Setenv("LOZA_CORTEX_URL", cortexSrv.URL)
	cfg := config.Config{
		CollectorRepoPath: t.TempDir(),
		SpecRepoPath:      t.TempDir(),
		CollectorURL:      collectorSrv.URL,
	}

	out, err := captureStdout(t, func() error {
		return DoctorCommand(context.Background(), cfg, []string{"--cortex"})
	})
	if err != nil {
		t.Fatalf("DoctorCommand --cortex: %v\noutput:\n%s", err, out)
	}
	if cortexHits != 3 {
		t.Fatalf("expected 3 Cortex requests (healthz, readyz, metrics), got %d", cortexHits)
	}
	if strings.Contains(out, "SKIP  cortex") {
		t.Fatalf("did not expect SKIP for Cortex checks when --cortex is passed, got:\n%s", out)
	}
}

func TestDoctorStandaloneModeSkipsRepoChecks(t *testing.T) {
	t.Setenv("LOZA_CORTEX_URL", "")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health", "/ready":
			w.WriteHeader(http.StatusOK)
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/validate":
			_, _ = w.Write([]byte(`{"valid":true}`))
		case "/collectors/default/query":
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
		case "/collectors/default/events":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"accepted"}`))
		case "/metrics":
			_, _ = w.Write([]byte("loza_collector_events_accepted_total 1\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.Config{
		CollectorRepoPath: "",
		SpecRepoPath:      "",
		CollectorURL:      srv.URL,
	}

	out, err := captureStdout(t, func() error {
		return DoctorCommand(context.Background(), cfg, []string{"--probe-ingest"})
	})
	if err != nil {
		t.Fatalf("DoctorCommand in standalone mode failed: %v\noutput:\n%s", err, out)
	}
	if !strings.Contains(out, "SKIP  collector repo (standalone mode)") {
		t.Fatalf("expected collector repo skip in standalone mode, got:\n%s", out)
	}
	if !strings.Contains(out, "SKIP  spec repo (standalone mode)") {
		t.Fatalf("expected spec repo skip in standalone mode, got:\n%s", out)
	}
}

func TestDoctorMonorepoFlagForcesRepoChecks(t *testing.T) {
	t.Setenv("LOZA_CORTEX_URL", "")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health", "/ready":
			w.WriteHeader(http.StatusOK)
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/validate":
			_, _ = w.Write([]byte(`{"valid":true}`))
		case "/collectors/default/query":
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
		case "/metrics":
			_, _ = w.Write([]byte("loza_collector_events_accepted_total 0\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Empty repo paths in a temp directory without ./collector or ./spec.
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	tmpDir := t.TempDir()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	cfg := config.Config{
		CollectorRepoPath: "",
		SpecRepoPath:      "",
		CollectorURL:      srv.URL,
	}

	out, err := captureStdout(t, func() error {
		return DoctorCommand(context.Background(), cfg, []string{"--monorepo"})
	})
	if err == nil {
		t.Fatalf("expected DoctorCommand --monorepo to fail when repos are missing, output:\n%s", out)
	}
	if !strings.Contains(out, "FAIL  collector repo") || !strings.Contains(out, "FAIL  spec repo") {
		t.Fatalf("expected FAIL for collector repo and spec repo with --monorepo, got:\n%s", out)
	}
}
