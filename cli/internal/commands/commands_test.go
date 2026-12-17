package commands

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
	"github.com/astraive/loza/cli/internal/output"
)

func captureStdout(t *testing.T, run func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = old }()

	err := run()
	_ = w.Close()
	buf := make([]byte, 8192)
	n, _ := r.Read(buf)
	return string(buf[:n]), err
}

func captureStderr(t *testing.T, run func() error) (string, error) {
	t.Helper()
	old := os.Stderr
	r, w, _ := os.Pipe()
	os.Stderr = w
	defer func() { os.Stderr = old }()

	err := run()
	_ = w.Close()
	buf := make([]byte, 8192)
	n, _ := r.Read(buf)
	return string(buf[:n]), err
}

func TestEmitSamplePrintsEnvelope(t *testing.T) {
	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = old }()

	err := EmitCommand(cfg, []string{
		"sample", "--service", "payment-service", "--event", "payment.failed",
		"--kind", "http_request", "--outcome", "error", "--level", "error",
		"--print", "--attrs", `{"status_code":500,"path":"/api/charge","latency_ms":4500}`,
	})
	_ = w.Close()
	if err != nil {
		t.Fatalf("emit sample: %v", err)
	}
	buf := make([]byte, 8192)
	n, _ := r.Read(buf)
	out := string(buf[:n])
	for _, expected := range []string{
		`"event": "payment.failed"`,
		`"kind": "http_request"`,
		`"status_code": 500`,
		`"path": "/api/charge"`,
		`"latency_ms": 4500`,
	} {
		if !strings.Contains(out, expected) {
			t.Errorf("expected printed sample to contain %s, got %s", expected, out)
		}
	}
}

func TestEmitSampleWritesOutputFile(t *testing.T) {
	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	path := filepath.Join(t.TempDir(), "sample.json")
	if err := EmitCommand(cfg, []string{"sample", "--output", path, "--print"}); err != nil {
		t.Fatalf("emit sample: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	if !strings.Contains(string(raw), `"api_version": "v1"`) {
		t.Fatalf("unexpected output file: %s", string(raw))
	}
}

func TestDLQListHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/dlq" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("X-Loza-Env") != "default" {
			t.Fatalf("X-Loza-Env = %q, want default", r.Header.Get("X-Loza-Env"))
		}
		_, _ = w.Write([]byte(`{"events":[],"count":0}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := DLQCommand(context.Background(), cfg, []string{"list"}); err != nil {
		t.Fatalf("dlq list: %v", err)
	}
}

func TestDLQCommandsEscapeIDInRequestPath(t *testing.T) {
	tests := []struct {
		subcommand string
		method     string
		suffix     string
	}{
		{"show", http.MethodGet, ""},
		{"delete", http.MethodDelete, ""},
		{"replay", http.MethodPost, "/replay"},
	}
	id := "../../events/by-tenant/x"

	for _, tc := range tests {
		t.Run(tc.subcommand, func(t *testing.T) {
			var gotPath string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath = r.URL.EscapedPath()
				if r.Method != tc.method {
					t.Errorf("method = %s, want %s", r.Method, tc.method)
				}
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer srv.Close()

			cfg := config.Config{CollectorURL: srv.URL}
			if _, err := captureStdout(t, func() error {
				return DLQCommand(context.Background(), cfg, []string{tc.subcommand, id})
			}); err != nil {
				t.Fatalf("dlq %s: %v", tc.subcommand, err)
			}

			want := "/collectors/default/dlq/" + url.PathEscape(id) + tc.suffix
			if gotPath != want {
				t.Fatalf("path = %q, want %q", gotPath, want)
			}
		})
	}
}

func TestReplayCommandUsesCollectorDLQAPIWithoutLocalDLQFile(t *testing.T) {
	var gotPath, gotMethod string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotMethod = r.Method
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":3,"deduped":0,"removed":3,"remaining":0}`))
	}))
	defer srv.Close()

	cfg := config.Config{
		CollectorURL: srv.URL,
		DLQPath:      filepath.Join(t.TempDir(), "does-not-exist-dlq.ndjson"),
	}
	out, err := captureStdout(t, func() error {
		return ReplayCommand(cfg, []string{"--service", "checkout", "--limit", "50", "--dry-run", "--keep"})
	})
	if err != nil {
		t.Fatalf("replay command failed when local DLQPath missing: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/collectors/default/dlq/replay" {
		t.Fatalf("request = %s %s, want POST /collectors/default/dlq/replay", gotMethod, gotPath)
	}
	if gotBody["service"] != "checkout" || gotBody["limit"] != float64(50) || gotBody["dry_run"] != true || gotBody["keep"] != true {
		t.Fatalf("unexpected replay request body: %#v", gotBody)
	}
	if !strings.Contains(out, `"accepted":3`) {
		t.Fatalf("expected collector response in output, got %s", out)
	}
}

func TestReplayCommandSourceFlagReadsLocalNDJSON(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted","accepted":1}`))
	}))
	defer srv.Close()

	srcPath := filepath.Join(t.TempDir(), "events.ndjson")
	if err := os.WriteFile(srcPath, []byte(`{"event":"order.created","service":"checkout"}`+"\n"), 0o600); err != nil {
		t.Fatalf("write source file: %v", err)
	}

	cfg := config.Config{CollectorURL: srv.URL}
	if _, err := captureStdout(t, func() error {
		return ReplayCommand(cfg, []string{"--source", srcPath})
	}); err != nil {
		t.Fatalf("replay --source: %v", err)
	}
	if gotPath != "/collectors/default/events" {
		t.Fatalf("expected --source replay to hit /collectors/default/events, got %s", gotPath)
	}
}

func TestDLQCommandFlagsForListReplayAndReplayAll(t *testing.T) {
	t.Run("list sends filter and pagination query params", func(t *testing.T) {
		var gotQuery url.Values
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/collectors/default/dlq" {
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
			gotQuery = r.URL.Query()
			_, _ = w.Write([]byte(`{"events":[{"dlq_id":"dlq_1","event_id":"e1","error":"timeout","service":"checkout"}],"count":1,"has_more":true,"next_cursor":"tok123"}`))
		}))
		defer srv.Close()

		cfg := config.Config{CollectorURL: srv.URL}
		out, err := captureStdout(t, func() error {
			return DLQCommand(context.Background(), cfg, []string{
				"list", "--service", "checkout", "--limit", "25", "--cursor", "prev", "--error", "timeout", "--event-id", "e1",
			})
		})
		if err != nil {
			t.Fatalf("dlq list: %v", err)
		}
		if gotQuery.Get("service") != "checkout" || gotQuery.Get("limit") != "25" || gotQuery.Get("cursor") != "prev" || gotQuery.Get("error") != "timeout" || gotQuery.Get("event_id") != "e1" {
			t.Fatalf("unexpected query params: %v", gotQuery)
		}
		if !strings.Contains(out, "Next cursor: tok123") {
			t.Fatalf("expected next cursor in table output, got %s", out)
		}
	})

	t.Run("replay item sends dry-run and keep", func(t *testing.T) {
		var gotPath string
		var gotBody map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
			_, _ = w.Write([]byte(`{"dry_run":true,"matched":1}`))
		}))
		defer srv.Close()

		cfg := config.Config{CollectorURL: srv.URL}
		if _, err := captureStdout(t, func() error {
			return DLQCommand(context.Background(), cfg, []string{"replay", "dlq_9", "--dry-run", "--keep"})
		}); err != nil {
			t.Fatalf("dlq replay: %v", err)
		}
		if gotPath != "/collectors/default/dlq/dlq_9/replay" {
			t.Fatalf("path = %s, want /collectors/default/dlq/dlq_9/replay", gotPath)
		}
		if gotBody["dry_run"] != true || gotBody["keep"] != true {
			t.Fatalf("unexpected replay item body: %#v", gotBody)
		}
	})

	t.Run("replay-all sends filters dry-run and keep", func(t *testing.T) {
		var gotBody map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/collectors/default/dlq/replay" {
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
			_ = json.NewDecoder(r.Body).Decode(&gotBody)
			_, _ = w.Write([]byte(`{"accepted":1,"removed":0}`))
		}))
		defer srv.Close()

		cfg := config.Config{CollectorURL: srv.URL}
		if _, err := captureStdout(t, func() error {
			return DLQCommand(context.Background(), cfg, []string{
				"replay-all", "--service", "checkout", "--error", "timeout", "--limit", "10", "--keep", "--dry-run",
			})
		}); err != nil {
			t.Fatalf("dlq replay-all: %v", err)
		}
		if gotBody["service"] != "checkout" || gotBody["error"] != "timeout" || gotBody["limit"] != float64(10) || gotBody["keep"] != true || gotBody["dry_run"] != true {
			t.Fatalf("unexpected replay-all body: %#v", gotBody)
		}
	})
}

func TestEmitSampleSendsAPIKeyFromEnv(t *testing.T) {
	t.Setenv("LOZA_API_KEY", "test-key")

	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/events" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("X-Loza-Env") != "default" {
			t.Fatalf("X-Loza-Env = %q, want default", r.Header.Get("X-Loza-Env"))
		}
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	}))
	defer srv.Close()
	client.SetAllowedOrigins(srv.URL)
	t.Cleanup(func() { client.SetAllowedOrigins() })

	cfg := config.Config{CollectorURL: srv.URL}
	if err := EmitCommand(cfg, []string{"sample", "--service", "checkout", "--event", "payment.completed"}); err != nil {
		t.Fatalf("emit sample: %v", err)
	}
	if gotAuth != "Bearer test-key" {
		t.Fatalf("expected Authorization: Bearer header, got %q", gotAuth)
	}
}

func TestSchemaListHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/schema" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"registry":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := SchemaCommand(cfg, []string{"list"}); err != nil {
		t.Fatalf("schema list: %v", err)
	}
}

func TestSchemaFetchValidatesLocalSpecRepo(t *testing.T) {
	specRepo, err := filepath.Abs(filepath.Join("..", "..", "..", "spec"))
	if err != nil {
		t.Fatalf("resolve spec repo path: %v", err)
	}
	if err := SchemaCommand(config.Config{SpecRepoPath: specRepo}, []string{"fetch"}); err != nil {
		t.Fatalf("schema fetch on a complete spec repo: %v", err)
	}
	if err := SchemaCommand(config.Config{SpecRepoPath: t.TempDir()}, []string{"fetch"}); err == nil {
		t.Fatal("expected schema fetch to reject a spec repo with no assets")
	}
}

func TestAuditPIIHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/audit/pii" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method %s", r.Method)
		}
		_, _ = w.Write([]byte(`{"count":0,"findings":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := AuditCommand(context.Background(), cfg, []string{"pii"}); err != nil {
		t.Fatalf("audit pii: %v", err)
	}
}

func TestDeployComposeCopiesCollectorAssets(t *testing.T) {
	collectorRepo := filepath.Join(t.TempDir(), "collector")
	deployDir := filepath.Join(collectorRepo, "deploy")
	if err := os.MkdirAll(deployDir, 0o755); err != nil {
		t.Fatalf("mkdir deploy dir: %v", err)
	}
	src := filepath.Join(deployDir, "docker-compose.yml")
	if err := os.WriteFile(src, []byte("services: {}\n"), 0o644); err != nil {
		t.Fatalf("write compose asset: %v", err)
	}

	outDir := filepath.Join(t.TempDir(), "out")
	cfg := config.Config{CollectorRepoPath: collectorRepo}
	if err := DeployCommand(cfg, []string{"compose", "--out", outDir}); err != nil {
		t.Fatalf("deploy compose: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "docker-compose.yml")); err != nil {
		t.Fatalf("expected copied compose file: %v", err)
	}
}

func TestDashboardInstallCopiesCollectorAssets(t *testing.T) {
	collectorRepo := filepath.Join(t.TempDir(), "collector")
	dashboardDir := filepath.Join(collectorRepo, "deploy", "observability", "grafana", "provisioning", "dashboards")
	if err := os.MkdirAll(dashboardDir, 0o755); err != nil {
		t.Fatalf("mkdir dashboard dir: %v", err)
	}
	src := filepath.Join(dashboardDir, "loza-collector.json")
	if err := os.WriteFile(src, []byte(`{"title":"LOZA Collector"}`), 0o644); err != nil {
		t.Fatalf("write dashboard asset: %v", err)
	}

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	tmp := t.TempDir()
	if err := os.Chdir(tmp); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	defer func() { _ = os.Chdir(wd) }()

	cfg := config.Config{CollectorRepoPath: collectorRepo, CollectorURL: "http://127.0.0.1:65535"}
	if err := DashboardCommand(cfg, []string{"install"}); err != nil {
		t.Fatalf("dashboard install: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tmp, ".loza-dashboard", "dashboards", "loza-collector.json")); err != nil {
		t.Fatalf("expected copied dashboard asset: %v", err)
	}
}

func TestDoctorChecksCortexWhenConfigured(t *testing.T) {
	collectorRepo := t.TempDir()
	specRepo := t.TempDir()
	cortexRepo := t.TempDir()

	collectorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health", "/ready":
			w.WriteHeader(http.StatusOK)
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/validate":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"valid":true}`))
		case "/collectors/default/query":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
		case "/metrics":
			_, _ = w.Write([]byte("loza_collector_events_accepted_total 1\n"))
		default:
			t.Fatalf("unexpected collector path %s", r.URL.Path)
		}
	}))
	defer collectorSrv.Close()

	cortexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz":
			w.WriteHeader(http.StatusOK)
		case "/metrics":
			_, _ = w.Write([]byte("loza_cortex_events_ingested_total 1\n"))
		default:
			t.Fatalf("unexpected cortex path %s", r.URL.Path)
		}
	}))
	defer cortexSrv.Close()

	dbPath := filepath.Join(t.TempDir(), "doctor.db")
	cfg := config.Config{
		CollectorRepoPath: collectorRepo,
		CortexRepoPath:    cortexRepo,
		SpecRepoPath:      specRepo,
		CollectorURL:      collectorSrv.URL,
		DuckDBPath:        dbPath,
		Cortex:            &config.CortexConfig{URL: cortexSrv.URL},
	}
	if err := DoctorCommand(context.Background(), cfg, nil); err != nil {
		t.Fatalf("doctor: %v", err)
	}
}

func TestRunCortexServerRequiresConfiguredRepo(t *testing.T) {
	cfg := config.Config{}
	err := RunCortexServer(context.Background(), cfg, nil)
	if err == nil || !strings.Contains(err.Error(), "cortex_repo_path") {
		t.Fatalf("expected cortex repo path error, got %v", err)
	}
}

func TestRunCortexIngestRejectsBothFileAndURL(t *testing.T) {
	filePath := filepath.Join(t.TempDir(), "events.ndjson")
	if err := os.WriteFile(filePath, []byte(`{"event":"from.file"}`+"\n"), 0o644); err != nil {
		t.Fatalf("write events file: %v", err)
	}

	var urlHits atomic.Int32
	urlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		urlHits.Add(1)
		_, _ = w.Write([]byte(`[{"event":"from.url"}]`))
	}))
	defer urlSrv.Close()

	var ingested atomic.Int32
	cortexSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/events/batch" {
			ingested.Add(1)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer cortexSrv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: cortexSrv.URL}}
	err := RunCortexIngest(context.Background(), cfg, []string{"--file", filePath, "--url", urlSrv.URL})
	if err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("expected mutually exclusive error, got %v", err)
	}
	if urlHits.Load() != 0 {
		t.Fatalf("URL should not be fetched when both sources are given, got %d hits", urlHits.Load())
	}
	if ingested.Load() != 0 {
		t.Fatalf("no events should be ingested when both sources are given, got %d", ingested.Load())
	}
}

func TestFetchEventsFromURLDecodesSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"id":"evt_1"},{"id":"evt_2"}]`))
	}))
	defer srv.Close()

	events, err := fetchEventsFromURL(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("fetch events: %v", err)
	}
	if len(events) != 2 || events[0]["id"] != "evt_1" || events[1]["id"] != "evt_2" {
		t.Fatalf("unexpected events: %#v", events)
	}
}

func TestFetchEventsFromURLRejectsNon2xx(t *testing.T) {
	// A 500 response whose body still decodes as a JSON array must not be
	// accepted as events; the non-2xx status has to be surfaced to the caller.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`[{"error":"upstream failure"}]`))
	}))
	defer srv.Close()

	events, err := fetchEventsFromURL(context.Background(), srv.URL)
	if err == nil {
		t.Fatalf("expected error for 500 response, got events %#v", events)
	}
	if len(events) != 0 {
		t.Fatalf("expected no events on error, got %#v", events)
	}
	if !strings.Contains(err.Error(), "500") {
		t.Fatalf("expected status 500 in error, got %v", err)
	}
}

func TestFetchEventsFromURLRejectsErrorPage(t *testing.T) {
	// An HTML error page on a 404 must not be silently decoded (or dropped)
	// as if it were a valid event stream.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`<html><body>not found</body></html>`))
	}))
	defer srv.Close()

	events, err := fetchEventsFromURL(context.Background(), srv.URL)
	if err == nil {
		t.Fatalf("expected error for 404 response, got events %#v", events)
	}
	if !strings.Contains(err.Error(), "404") {
		t.Fatalf("expected status 404 in error, got %v", err)
	}
}

func TestFetchEventsFromURLTimesOut(t *testing.T) {
	oldTimeout := fetchEventsTimeout
	fetchEventsTimeout = 50 * time.Millisecond
	defer func() { fetchEventsTimeout = oldTimeout }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	start := time.Now()
	_, err := fetchEventsFromURL(context.Background(), srv.URL)
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("fetch did not time out promptly: %s", elapsed)
	}
}

func TestRunCortexIngestSurfacesFetchStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"bad gateway"}`))
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: "http://127.0.0.1:9312"}}
	err := RunCortexIngest(context.Background(), cfg, []string{"--url", srv.URL})
	if err == nil {
		t.Fatal("expected ingest to fail with the fetch status")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Fatalf("expected status 502 in error, got %v", err)
	}
}

func TestRunCortexReconstructHitsSharedClientPath(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/reconstruct" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method %s", r.Method)
		}
		_, _ = w.Write([]byte(`{"incident_id":"inc_1","timestamp":"2026-05-17T00:00:00Z","confidence":0.9,"causal_chain":[],"similar_incidents":[],"symptoms":[],"suggested_actions":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	if err := RunCortexReconstruct(context.Background(), cfg, []string{"--incident", "inc_1"}); err != nil {
		t.Fatalf("reconstruct: %v", err)
	}
}

func TestRunCortexGraphHitsSharedClientPath(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/service/checkout") {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"nodes":[{"id":"n1"}],"edges":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	if err := RunCortexGraph(context.Background(), cfg, []string{"--service", "checkout"}); err != nil {
		t.Fatalf("graph: %v", err)
	}
}

func TestRunCortexGraphMalformedResponseReturnsError(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "error shape",
			body: `{"error":"something went wrong"}`,
			want: "'nodes'",
		},
		{
			name: "missing fields",
			body: `{}`,
			want: "'nodes'",
		},
		{
			name: "nodes not an array",
			body: `{"nodes":{"id":"n1"},"edges":[]}`,
			want: "'nodes'",
		},
		{
			name: "edges not an array",
			body: `{"nodes":[],"edges":"bad"}`,
			want: "'edges'",
		},
		{
			name: "missing edges",
			body: `{"nodes":[]}`,
			want: "'edges'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()

			cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
			err := RunCortexGraph(context.Background(), cfg, []string{"--service", "checkout"})
			if err == nil {
				t.Fatalf("expected an error for body %s, got nil", tt.body)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tt.want)
			}
		})
	}
}

func TestStatusHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/status" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("X-Loza-Env") != "default" {
			t.Fatalf("X-Loza-Env = %q, want default", r.Header.Get("X-Loza-Env"))
		}
		_, _ = w.Write([]byte(`{"status":"ok","uptime":"5m","events_accepted":100}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := StatusCommand(context.Background(), cfg, nil); err != nil {
		t.Fatalf("status: %v", err)
	}
}

func TestSinksListHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/sinks" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"sinks":[{"name":"duckdb","type":"primary","health":"ok"}]}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := SinksCommand(context.Background(), cfg, []string{"list"}); err != nil {
		t.Fatalf("sinks list: %v", err)
	}
}

func TestSinksEmptyFirstArgumentDoesNotPanic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/sinks" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"sinks":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	// An empty first argument must not panic on args[0][0]; it falls through to
	// the default "list" subcommand just like a leading flag does.
	if err := SinksCommand(context.Background(), cfg, []string{""}); err != nil {
		t.Fatalf("sinks with empty first argument: %v", err)
	}
}

func TestSinksTestHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/sinks/duckdb/test" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method %s", r.Method)
		}
		_, _ = w.Write([]byte(`{"status":"ok","message":"sink test passed"}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := SinksCommand(context.Background(), cfg, []string{"test", "duckdb"}); err != nil {
		t.Fatalf("sinks test: %v", err)
	}
}

func TestSinksTestJSONOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","message":"sink test passed"}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	ctx := output.WithFormat(context.Background(), "json")
	out, err := captureStdout(t, func() error {
		return SinksCommand(ctx, cfg, []string{"test", "duckdb"})
	})
	if err != nil {
		t.Fatalf("sinks test json: %v", err)
	}
	if !strings.Contains(out, `"status":"ok"`) {
		t.Fatalf("expected raw json output, got %s", out)
	}
}

func TestSinksTestTextOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","message":"sink test passed"}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	out, err := captureStdout(t, func() error {
		return SinksCommand(context.Background(), cfg, []string{"test", "duckdb"})
	})
	if err != nil {
		t.Fatalf("sinks test text: %v", err)
	}
	if !strings.Contains(out, "Sink test: duckdb") {
		t.Fatalf("expected sink test section, got %s", out)
	}
	if !strings.Contains(out, "sink test passed") {
		t.Fatalf("expected readable sink test output, got %s", out)
	}
}

func TestIncidentCommandWarnsWhenGraphFetchFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/reconstruct":
			_, _ = w.Write([]byte(`{"incident_id":"inc_1","timestamp":"2026-05-17T00:00:00Z","confidence":0.9,"primary_service":"checkout","severity":"high","related_services":[],"causal_chain":[],"symptoms":[],"suggested_remediations":[]}`))
		case strings.HasPrefix(r.URL.Path, "/graph/incident/"):
			http.Error(w, "graph backend unavailable", http.StatusInternalServerError)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	stderr, err := captureStderr(t, func() error {
		return IncidentCommand(context.Background(), cfg, []string{"inc_1"})
	})
	if err != nil {
		t.Fatalf("incident command should still succeed when only the graph fetch fails: %v", err)
	}
	if !strings.Contains(stderr, "warning") || !strings.Contains(stderr, "graph") {
		t.Fatalf("expected a stderr warning about the missing dependency graph, got %q", stderr)
	}
	if !strings.Contains(stderr, "500") {
		t.Fatalf("expected the underlying fetch error to be surfaced, got %q", stderr)
	}
}

func TestIncidentCommandRendersGraphOnSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/reconstruct":
			_, _ = w.Write([]byte(`{"incident_id":"inc_1","timestamp":"2026-05-17T00:00:00Z","confidence":0.9,"primary_service":"checkout","severity":"high","related_services":[],"causal_chain":[],"symptoms":[],"suggested_remediations":[]}`))
		case strings.HasPrefix(r.URL.Path, "/graph/incident/"):
			_, _ = w.Write([]byte(`{"nodes":[{"id":"n1","label":"checkout","type":"service"}],"edges":[]}`))
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	var stderr string
	out, err := captureStdout(t, func() error {
		var captureErr error
		stderr, captureErr = captureStderr(t, func() error {
			return IncidentCommand(context.Background(), cfg, []string{"inc_1"})
		})
		return captureErr
	})
	if err != nil {
		t.Fatalf("incident command: %v", err)
	}
	if !strings.Contains(out, "Dependency Graph:") || !strings.Contains(out, "checkout") {
		t.Fatalf("expected rendered dependency graph, got %s", out)
	}
	if stderr != "" {
		t.Fatalf("unexpected stderr warning on successful graph fetch: %q", stderr)
	}
}

func TestIncidentCommandParsesFlagsAroundID(t *testing.T) {
	tests := []struct {
		name      string
		args      []string
		wantMode  string
		wantDepth string
		wantErr   bool
	}{
		{name: "ID before mode", args: []string{"inc_1", "--mode", "deep"}, wantMode: "deep", wantDepth: "3"},
		{name: "invalid mode after ID", args: []string{"inc_1", "--mode", "invalid"}, wantErr: true},
		{name: "depth after ID", args: []string{"inc_1", "--depth", "5"}, wantMode: "fast", wantDepth: "5"},
		{name: "flags before ID", args: []string{"--mode", "deep", "--depth", "4", "inc_1"}, wantMode: "deep", wantDepth: "4"},
		{name: "unknown trailing argument", args: []string{"inc_1", "--mode", "deep", "extra"}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requested := false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requested = true
				switch r.URL.Path {
				case "/reconstruct":
					var body map[string]any
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode reconstruction request: %v", err)
					}
					if body["incident_id"] != "inc_1" || body["mode"] != tt.wantMode {
						t.Errorf("unexpected reconstruction payload: %#v", body)
					}
					_, _ = w.Write([]byte(`{"incident_id":"inc_1","related_services":[],"causal_chain":[],"symptoms":[],"suggested_remediations":[]}`))
				case "/graph/incident/inc_1":
					if got := r.URL.Query().Get("depth"); got != tt.wantDepth {
						t.Errorf("graph depth = %q, want %q", got, tt.wantDepth)
					}
					_, _ = w.Write([]byte(`{"nodes":[],"edges":[]}`))
				default:
					t.Errorf("unexpected request path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
			err := IncidentCommand(context.Background(), cfg, tt.args)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected argument validation error")
				}
				if requested {
					t.Fatal("invalid arguments must be rejected before any request")
				}
				return
			}
			if err != nil {
				t.Fatalf("incident command: %v", err)
			}
			if !requested {
				t.Fatal("expected incident request")
			}
		})
	}
}

func TestSinksShowHitsCollectorAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/sinks/duckdb" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Method != http.MethodGet {
			t.Fatalf("unexpected method %s", r.Method)
		}
		_, _ = w.Write([]byte(`{"name":"duckdb","status":"healthy"}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := SinksCommand(context.Background(), cfg, []string{"show", "duckdb"}); err != nil {
		t.Fatalf("sinks show: %v", err)
	}
}

func TestSinksRejectsUnsafeNames(t *testing.T) {
	requested := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requested = true
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	unsafeNames := []string{
		"../admin",
		"a/b",
		"..",
		"duckdb?verbose=1",
		"duckdb#fragment",
		"duckdb extra",
		"duckdb%2Fadmin",
		"",
	}
	for _, name := range unsafeNames {
		for _, sub := range []string{"show", "test"} {
			err := SinksCommand(context.Background(), cfg, []string{sub, name})
			if err == nil {
				t.Errorf("expected %s %q to be rejected", sub, name)
				continue
			}
			if !strings.Contains(err.Error(), "invalid sink name") {
				t.Errorf("expected invalid sink name error for %s %q, got %v", sub, name, err)
			}
		}
	}
	if requested {
		t.Fatal("no collector request should be made for an invalid sink name")
	}
}

func TestSinksAcceptsSafeNames(t *testing.T) {
	for _, name := range []string{"duckdb", "primary-1", "sink_v2", "sink.v2"} {
		if err := validateSinkName(name); err != nil {
			t.Errorf("expected %q to be a valid sink name, got %v", name, err)
		}
	}
}

func TestGraphServiceHitsCortexAPI(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/service/") {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"nodes":[{"id":"n1","label":"checkout","type":"service"}],"edges":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	if err := GraphCommand(context.Background(), cfg, []string{"service", "checkout"}); err != nil {
		t.Fatalf("graph: %v", err)
	}
}

func TestDebugEventQueriesCollector(t *testing.T) {
	var gotBody map[string]any
	var gotEnv string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/lql/query" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		gotEnv = r.Header.Get("X-Loza-Env")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		_, _ = w.Write([]byte(`{"columns":["event_id","event"],"rows":[{"event_id":"evt_1","event":"test.event"}],"row_count":1}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := DebugCommand(context.Background(), cfg, []string{"event", "evt_1"}); err != nil {
		t.Fatalf("debug event: %v", err)
	}
	if gotEnv != "default" {
		t.Fatalf("X-Loza-Env = %q, want default", gotEnv)
	}
	if gotBody["query"] != "from events | where event_id = $event_id | limit 1" {
		t.Fatalf("unexpected debug event LQL query: %#v", gotBody["query"])
	}
	if gotBody["limit"] != float64(1) {
		t.Fatalf("unexpected debug event limit: %#v", gotBody["limit"])
	}
	params, _ := gotBody["parameters"].(map[string]any)
	evtParam, _ := params["event_id"].(map[string]any)
	if evtParam["type"] != "string" || evtParam["value"] != "evt_1" {
		t.Fatalf("unexpected debug event parameters: %#v", params)
	}
}

func TestDebugPipelineShowsStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/sinks":
			_, _ = w.Write([]byte(`{"sinks":[]}`))
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := DebugCommand(context.Background(), cfg, []string{"pipeline"}); err != nil {
		t.Fatalf("debug pipeline: %v", err)
	}
}

func TestExportAcceptsOutputFlag(t *testing.T) {
	var gotBody map[string]any
	var gotEnv string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/query" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		gotEnv = r.Header.Get("X-Loza-Env")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[{"event_id":"evt_1"},{"event_id":"evt_2"}],"row_count":2}`))
	}))
	defer srv.Close()

	path := filepath.Join(t.TempDir(), "events.ndjson")
	cfg := config.Config{CollectorURL: srv.URL}
	if err := ExportCommand(cfg, []string{"--output", path, "--limit", "50"}); err != nil {
		t.Fatalf("export: %v", err)
	}
	if gotEnv != "default" {
		t.Fatalf("X-Loza-Env = %q, want default", gotEnv)
	}
	if _, hasQuery := gotBody["query"]; hasQuery {
		t.Fatalf("export must not send raw query field: %#v", gotBody)
	}
	if _, hasSQL := gotBody["sql"]; hasSQL {
		t.Fatalf("export must not send raw sql field: %#v", gotBody)
	}
	if gotBody["limit"] != float64(50) {
		t.Fatalf("unexpected export request body: %#v", gotBody)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("expected export output file at %s: %v", path, err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 NDJSON lines, got %d: %q", len(lines), string(raw))
	}
	for i, wantID := range []string{"evt_1", "evt_2"} {
		var row map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &row); err != nil {
			t.Fatalf("line %d is not valid JSON %q: %v", i, lines[i], err)
		}
		if row["event_id"] != wantID {
			t.Fatalf("line %d event_id = %#v, want %q", i, row["event_id"], wantID)
		}
	}
}

func TestCollectorHealthURLUsesConfiguredEndpoint(t *testing.T) {
	tests := []struct {
		name         string
		collectorURL string
		want         string
	}{
		{
			name:         "non-default port",
			collectorURL: "http://127.0.0.1:9451",
			want:         "http://127.0.0.1:9451/health",
		},
		{
			name:         "custom host and port",
			collectorURL: "http://collector.internal:8080",
			want:         "http://collector.internal:8080/health",
		},
		{
			name:         "trailing slash is normalized",
			collectorURL: "http://127.0.0.1:9451/",
			want:         "http://127.0.0.1:9451/health",
		},
		{
			name:         "empty URL falls back to default port",
			collectorURL: "",
			want:         "http://localhost:9308/health",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := collectorHealthURL(config.Config{CollectorURL: tt.collectorURL})
			if got != tt.want {
				t.Fatalf("collectorHealthURL() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSchemaValidateStrictRequiresFileArgument(t *testing.T) {
	cfg := config.Config{SpecRepoPath: t.TempDir()}

	_, err := captureStdout(t, func() error {
		return SchemaCommand(cfg, []string{"validate", "--strict"})
	})
	if err == nil {
		t.Fatal("expected --strict with no file argument to fail")
	}
	if !strings.Contains(err.Error(), "--strict") || !strings.Contains(err.Error(), "file argument") {
		t.Fatalf("expected error explaining --strict requires a file argument, got %v", err)
	}
}

func TestSchemaValidateNoPathWithoutStrictChecksSpecAssets(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	cfg := config.Config{SpecRepoPath: filepath.Clean(filepath.Join(wd, "..", "..", "..", "spec"))}

	out, err := captureStdout(t, func() error {
		return SchemaCommand(cfg, []string{"validate"})
	})
	if err != nil {
		t.Fatalf("schema validate without strict: %v", err)
	}
	if !strings.Contains(out, "Spec assets validated successfully") {
		t.Fatalf("expected spec-asset validation success message, got %s", out)
	}
}

// TestCommandsRejectPathInjectionIDs verifies the call sites named in
// MASS-0035 reject IDs that could inject URL path segments or a query string,
// and that no request is sent for such input.
func TestCommandsRejectPathInjectionIDs(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	ctx := context.Background()
	const maliciousID = "x/../../keys?force=true"

	tests := []struct {
		name string
		run  func() error
	}{
		{"keys revoke", func() error { return KeysCommand(ctx, cfg, []string{"revoke", maliciousID}) }},
		{"keys rotate", func() error { return KeysCommand(ctx, cfg, []string{"rotate", maliciousID}) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run()
			if err == nil || !strings.Contains(err.Error(), "invalid id") {
				t.Fatalf("expected invalid id error, got %v", err)
			}
		})
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("expected no HTTP requests for injected IDs, got %d", got)
	}
}

func TestDebugPipelineReportsFetchSinksError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/collectors/default/status":
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/collectors/default/sinks":
			http.Error(w, "sinks unavailable", http.StatusInternalServerError)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	_, err := captureStdout(t, func() error {
		return DebugCommand(context.Background(), cfg, []string{"pipeline"})
	})
	if err == nil {
		t.Fatal("debug pipeline: expected an error when the sinks fetch fails, got nil")
	}
	if !strings.Contains(err.Error(), "fetch sinks") {
		t.Fatalf("debug pipeline: expected a fetch sinks error, got %v", err)
	}
}

func TestEmitWithCustomKindAndOutcome(t *testing.T) {
	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	defer func() { os.Stdout = old }()

	err := EmitCommand(cfg, []string{"sample", "--kind", "http", "--outcome", "error", "--level", "warn", "--print"})
	_ = w.Close()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	buf := make([]byte, 8192)
	n, _ := r.Read(buf)
	out := string(buf[:n])
	if !strings.Contains(out, `"kind": "http"`) {
		t.Fatalf("expected kind=http in output, got %s", out)
	}
	if !strings.Contains(out, `"outcome": "error"`) {
		t.Fatalf("expected outcome=error in output, got %s", out)
	}
}

func TestSignaturesCommandHandlesUnexpectedJSONShape(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{"data_missing", `{"other":1}`, ""},
		{"data_null", `{"data":null}`, ""},
		{"data_not_object", `{"data":[]}`, ""},
		{"data_string", `{"data":"unexpected"}`, ""},
		{"null_body", `null`, ""},
		{"signatures_missing", `{"data":{}}`, "signatures response: missing or invalid 'signatures' array"},
		{"signatures_not_array", `{"data":{"signatures":"unexpected"}}`, "signatures response: missing or invalid 'signatures' array"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tt.body))
			}))
			defer srv.Close()

			cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
			var out string
			var err error
			func() {
				defer func() {
					if rec := recover(); rec != nil {
						t.Fatalf("SignaturesCommand panicked on %s: %v", tt.body, rec)
					}
				}()
				out, err = captureStdout(t, func() error {
					return SignaturesCommand(context.Background(), cfg, nil)
				})
			}()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("signatures: %v", err)
				}
			} else {
				if err == nil {
					t.Fatalf("signatures: expected error containing %q, got nil", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("signatures: error = %q, want containing %q", err.Error(), tt.wantErr)
				}
			}
			if !strings.Contains(out, tt.body) {
				t.Fatalf("expected raw body %q in output, got %q", tt.body, out)
			}
		})
	}
}

func TestOutputIncidentContextPrintsValidSuccessRate(t *testing.T) {
	ctx := map[string]interface{}{
		"suggested_actions": []interface{}{
			map[string]interface{}{"action": "restart", "success_rate": 0.85},
		},
	}
	out, err := captureStdout(t, func() error {
		return outputIncidentContext(ctx)
	})
	if err != nil {
		t.Fatalf("outputIncidentContext: %v", err)
	}
	if !strings.Contains(out, "  - restart (success rate: 85.0%)") {
		t.Fatalf("expected formatted success rate in output, got %q", out)
	}
}

func TestOutputIncidentContextHandlesMissingOrInvalidSuccessRate(t *testing.T) {
	tests := []struct {
		name   string
		action map[string]interface{}
	}{
		{
			name:   "missing success_rate",
			action: map[string]interface{}{"action": "restart"},
		},
		{
			name:   "string success_rate",
			action: map[string]interface{}{"action": "restart", "success_rate": "0.85"},
		},
		{
			name:   "null success_rate",
			action: map[string]interface{}{"action": "restart", "success_rate": nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := map[string]interface{}{
				"suggested_actions": []interface{}{tt.action},
			}
			out, err := captureStdout(t, func() error {
				return outputIncidentContext(ctx)
			})
			if err == nil {
				t.Fatal("expected an error for a missing or invalid success_rate, got nil")
			}
			if !strings.Contains(err.Error(), "missing or invalid success_rate") {
				t.Fatalf("unexpected error: %v", err)
			}
			if strings.Contains(out, "  - restart") {
				t.Fatalf("action must not be printed when success_rate is missing or invalid, got %q", out)
			}
		})
	}
}

func TestSignaturesCommandRendersValidShape(t *testing.T) {
	body := `{"data":{"signatures":[{"id":"sig_1","pattern":"pay.*fail","count":3,"lastSeen":"2026-01-01"}]}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	out, err := captureStdout(t, func() error {
		return SignaturesCommand(context.Background(), cfg, nil)
	})
	if err != nil {
		t.Fatalf("signatures: %v", err)
	}
	if !strings.Contains(out, "Incident Signatures") {
		t.Fatalf("expected section header in output, got %q", out)
	}
	if !strings.Contains(out, "sig_1") {
		t.Fatalf("expected signature id in output, got %q", out)
	}
}

// errReader emits data first, then fails with err on a later read. This
// reproduces a stream truncated mid-read, the condition bufio.Scanner
// reports through Scanner.Err().
type errReader struct {
	data []byte
	err  error
	sent bool
}

func (r *errReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	if !r.sent {
		r.sent = true
		return 0, r.err
	}
	return 0, io.EOF
}

func TestStreamLinesReturnsScannerError(t *testing.T) {
	wantErr := errors.New("stream truncated")
	r := &errReader{data: []byte(`{"level":"info","event":"test.event"}` + "\n"), err: wantErr}

	_, gotErr := captureStdout(t, func() error {
		return streamLines(context.Background(), r)
	})
	if !errors.Is(gotErr, wantErr) {
		t.Fatalf("streamLines error = %v, want %v", gotErr, wantErr)
	}
}

func TestStreamLinesCleanEOFReturnsNil(t *testing.T) {
	r := strings.NewReader(`{"level":"info","event":"test.event"}` + "\n")
	_, gotErr := captureStdout(t, func() error {
		return streamLines(context.Background(), r)
	})
	if gotErr != nil {
		t.Fatalf("streamLines error = %v, want nil", gotErr)
	}
}

func TestTailCommandPropagatesStreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/tail" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		// Declaring more bytes than we write makes the connection close
		// early, so the client body read fails with io.ErrUnexpectedEOF.
		w.Header().Set("Content-Length", "1024")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"level":"info","event":"test.event"}` + "\n"))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	_, err := captureStdout(t, func() error {
		return TailCommand(context.Background(), cfg, nil)
	})
	if err == nil {
		t.Fatal("TailCommand returned nil for a truncated stream, want an error")
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("TailCommand error = %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestBenchCommandRejectsNonPositiveNumericFlags(t *testing.T) {
	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"negative rate", []string{"--rate", "-1"}, "--rate must be positive"},
		{"zero rate", []string{"--rate", "0"}, "--rate must be positive"},
		{"negative size", []string{"--size", "-1"}, "--size must be positive"},
		{"zero size", []string{"--size", "0"}, "--size must be positive"},
		{"negative batch size", []string{"--batch-size", "-1"}, "--batch-size must be positive"},
		{"zero batch size", []string{"--batch-size", "0"}, "--batch-size must be positive"},
		{"negative duration", []string{"--duration", "-1s"}, "--duration must be positive"},
		{"zero duration", []string{"--duration", "0s"}, "--duration must be positive"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := BenchCommand(context.Background(), cfg, tc.args)
			if err == nil {
				t.Fatalf("BenchCommand(%v) succeeded; expected validation error", tc.args)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("BenchCommand(%v) error = %q; want it to contain %q", tc.args, err, tc.want)
			}
		})
	}
}

func TestEventStringField(t *testing.T) {
	tests := []struct {
		name     string
		ev       map[string]any
		key      string
		fallback string
		want     string
	}{
		{name: "missing key", ev: map[string]any{}, key: "level", fallback: "unknown", want: "unknown"},
		{name: "explicit null", ev: map[string]any{"level": nil}, key: "level", fallback: "unknown", want: "unknown"},
		{name: "string value", ev: map[string]any{"level": "warn"}, key: "level", fallback: "unknown", want: "warn"},
		{name: "empty string is preserved", ev: map[string]any{"event": ""}, key: "event", fallback: "-", want: ""},
		{name: "non-string value is preserved", ev: map[string]any{"level": float64(3)}, key: "level", fallback: "unknown", want: "3"},
		{name: "missing text field", ev: map[string]any{}, key: "service", fallback: "", want: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := eventStringField(tc.ev, tc.key, tc.fallback); got != tc.want {
				t.Fatalf("eventStringField() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestStreamLinesMissingFieldsDoNotRenderNil(t *testing.T) {
	input := strings.Join([]string{
		`{"event":"checkout.completed"}`,
		`{"level":null,"timestamp":null,"service":null,"event":null}`,
		`{"level":"error","timestamp":"2026-01-01T00:00:00Z","service":"checkout","event":"payment.failed"}`,
	}, "\n")

	out, err := captureStdout(t, func() error {
		return streamLines(context.Background(), strings.NewReader(input))
	})
	if err != nil {
		t.Fatalf("streamLines: %v", err)
	}
	if strings.Contains(out, "<nil>") {
		t.Fatalf("missing fields rendered as <nil>: %s", out)
	}
	if !strings.Contains(out, "unknown") {
		t.Fatalf("missing level should render a placeholder, got %s", out)
	}
	if !strings.Contains(out, "checkout.completed") || !strings.Contains(out, "payment.failed") {
		t.Fatalf("expected both events in output, got %s", out)
	}
}

func TestWatchCommandMissingFieldsDoNotRenderNil(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/tail" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"event":"watch.event"}` + "\n"))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	out, err := captureStdout(t, func() error {
		return WatchCommand(context.Background(), cfg, nil)
	})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	if strings.Contains(out, "<nil>") {
		t.Fatalf("missing fields rendered as <nil>: %s", out)
	}
	if !strings.Contains(out, "unknown") || !strings.Contains(out, "watch.event") {
		t.Fatalf("expected sanitized event output, got %s", out)
	}
}

func TestParseBlueprintColumnsTrimsComponents(t *testing.T) {
	cols, err := parseBlueprintColumns("name : int : path")
	if err != nil {
		t.Fatalf("parse columns: %v", err)
	}
	col, ok := cols["name"].(map[string]string)
	if !ok {
		t.Fatalf("expected column map, got %T", cols["name"])
	}
	if col["duckdb_type"] != "int" || col["json_path"] != "path" {
		t.Fatalf("expected trimmed components, got %#v", col)
	}
	if _, exists := cols["name "]; exists {
		t.Fatalf("untrimmed column name key present: %#v", cols)
	}
}

func TestParseBlueprintColumnsMultiple(t *testing.T) {
	cols, err := parseBlueprintColumns("id:INTEGER:$.id, user_name:TEXT:$.user.name")
	if err != nil {
		t.Fatalf("parse columns: %v", err)
	}
	if len(cols) != 2 {
		t.Fatalf("expected 2 columns, got %d: %#v", len(cols), cols)
	}
	col, ok := cols["user_name"].(map[string]string)
	if !ok || col["duckdb_type"] != "TEXT" || col["json_path"] != "$.user.name" {
		t.Fatalf("unexpected user_name column: %#v", cols["user_name"])
	}
}

func TestParseBlueprintColumnsRejectsInvalidColumns(t *testing.T) {
	tests := []struct {
		name    string
		columns string
	}{
		{"empty name", ":int:path"},
		{"empty type", "name::path"},
		{"empty path", "name:int:"},
		{"whitespace name", "   :int:path"},
		{"invalid identifier", "bad-name:int:path"},
		{"too few parts", "name:int"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseBlueprintColumns(tt.columns); err == nil {
				t.Fatalf("expected error for %q", tt.columns)
			}
		})
	}
}

func TestBlueprintAddSendsTrimmedColumns(t *testing.T) {
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/schema/blueprint" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		gotBody = string(body)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := SchemaCommand(cfg, []string{"blueprint", "add", "--name", "bp", "--columns", "name : int : path"}); err != nil {
		t.Fatalf("blueprint add: %v", err)
	}
	if !strings.Contains(gotBody, `"name":{"duckdb_type":"int","json_path":"path"}`) {
		t.Fatalf("expected trimmed column values in payload, got %s", gotBody)
	}
}

func TestBlueprintAddRejectsMalformedColumns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("collector should not be called for malformed columns")
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if err := SchemaCommand(cfg, []string{"blueprint", "add", "--name", "bp", "--columns", ":int:path"}); err == nil {
		t.Fatalf("expected error for empty column name")
	}
}

func TestExportHelpDoesNotAdvertiseParquet(t *testing.T) {
	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	help, err := captureStderr(t, func() error {
		return ExportCommand(cfg, []string{"-h"})
	})
	if err != flag.ErrHelp {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
	if !strings.Contains(help, "ndjson") {
		t.Fatalf("expected ndjson to be advertised in export help, got %s", help)
	}
	if strings.Contains(help, "parquet") {
		t.Fatalf("export help must not advertise unsupported parquet format, got %s", help)
	}
}

func TestValidateReconstructionMode(t *testing.T) {
	for _, mode := range []string{"", "fast", "deep"} {
		if err := validateReconstructionMode(mode); err != nil {
			t.Errorf("expected mode %q to be accepted, got %v", mode, err)
		}
	}
	for _, mode := range []string{"typo", "FAST", "fast ", "invalid"} {
		if err := validateReconstructionMode(mode); err == nil {
			t.Errorf("expected mode %q to be rejected", mode)
		}
	}
}

func TestIncidentCommandRejectsInvalidMode(t *testing.T) {
	cfg := config.Config{Cortex: &config.CortexConfig{URL: "http://127.0.0.1:1"}}
	err := IncidentCommand(context.Background(), cfg, []string{"--mode", "typo", "inc_1"})
	if err == nil {
		t.Fatal("expected an error for an invalid --mode value")
	}
	if !strings.Contains(err.Error(), "--mode") {
		t.Fatalf("expected a usage error naming --mode, got %v", err)
	}
}

func TestRunCortexReconstructRejectsInvalidMode(t *testing.T) {
	cfg := config.Config{Cortex: &config.CortexConfig{URL: "http://127.0.0.1:1"}}
	err := RunCortexReconstruct(context.Background(), cfg, []string{"--incident", "inc_1", "--mode", "typo"})
	if err == nil {
		t.Fatal("expected an error for an invalid --mode value")
	}
	if !strings.Contains(err.Error(), "--mode") {
		t.Fatalf("expected a usage error naming --mode, got %v", err)
	}
}

func TestDebugCortexReportsMetricsFetchError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz":
			w.WriteHeader(http.StatusOK)
		case "/metrics":
			http.Error(w, "metrics temporarily unavailable", http.StatusInternalServerError)
		default:
			t.Errorf("unexpected cortex path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	out, err := captureStdout(t, func() error {
		return DebugCommand(context.Background(), cfg, []string{"cortex"})
	})
	if err != nil {
		t.Fatalf("debug cortex: %v", err)
	}
	if !strings.Contains(out, "Key Metrics unavailable") {
		t.Fatalf("expected metrics fetch warning in output, got %s", out)
	}
	if !strings.Contains(out, "cortex returned 500") {
		t.Fatalf("expected underlying error detail in output, got %s", out)
	}
}

func TestDebugCortexShowsMetricsOnSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz":
			w.WriteHeader(http.StatusOK)
		case "/metrics":
			_, _ = w.Write([]byte("# HELP cortex_events_total total events\nloza_cortex_events_total 42\n"))
		default:
			t.Errorf("unexpected cortex path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	cfg := config.Config{Cortex: &config.CortexConfig{URL: srv.URL}}
	out, err := captureStdout(t, func() error {
		return DebugCommand(context.Background(), cfg, []string{"cortex"})
	})
	if err != nil {
		t.Fatalf("debug cortex: %v", err)
	}
	if !strings.Contains(out, "Key Metrics") {
		t.Fatalf("expected Key Metrics section in output, got %s", out)
	}
	if !strings.Contains(out, "loza_cortex_events_total 42") {
		t.Fatalf("expected metric line in output, got %s", out)
	}
	if strings.Contains(out, "Key Metrics unavailable") {
		t.Fatalf("did not expect metrics warning on success, got %s", out)
	}
}
