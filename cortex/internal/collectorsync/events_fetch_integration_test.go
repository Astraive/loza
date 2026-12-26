//go:build integration

package collectorsync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/astraive/loza/cortex/internal/collectorbridge"
	"github.com/astraive/loza/cortex/internal/config"
)

func buildLiveCollectorBinary(t *testing.T) (string, string) {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", ".."))
	collectorDir := filepath.Join(repoRoot, "collector")
	collectorBin := filepath.Join(t.TempDir(), "loza-collector-test")
	buildCmd := exec.Command("go", "build", "-o", collectorBin, "./cmd/loza-collector")
	buildCmd.Dir = collectorDir
	buildCmd.Stdout = os.Stdout
	buildCmd.Stderr = os.Stderr
	if err := buildCmd.Run(); err != nil {
		t.Fatalf("build live collector binary: %v", err)
	}
	return collectorBin, collectorDir
}

func startLiveCollectorWithConfig(
	t *testing.T,
	collectorBin string,
	collectorDir string,
	configPath string,
	extraEnv []string,
) (string, func()) {
	t.Helper()
	var baseURL string
	var stopCollector func()
	if err := retryOnPortConflict(collectorStartAttempts, func(attempt int) (bool, error) {
		port := freePort(t)
		candidateURL := fmt.Sprintf("http://127.0.0.1:%d", port)
		exited, stop, err := startManagedProcess(collectorBin,
			[]string{"run", "-c", configPath, "--addr", fmt.Sprintf("127.0.0.1:%d", port)},
			func(cmd *exec.Cmd) {
				cmd.Dir = collectorDir
				cmd.Env = append(os.Environ(), extraEnv...)
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
			})
		if err != nil {
			return false, fmt.Errorf("start live collector: %w", err)
		}
		healthy, err := waitForCollectorOrExit(t, candidateURL+"/health", exited)
		if err != nil {
			stop()
			return false, err
		}
		if !healthy {
			stop()
			t.Logf("collector exited before binding port %d (attempt %d/%d); retrying", port, attempt, collectorStartAttempts)
			return false, nil
		}
		stopCollector, baseURL = stop, candidateURL
		return true, nil
	}); err != nil {
		t.Fatalf("live collector failed to start: %v", err)
	}
	return baseURL, stopCollector
}

func writeCollectorYAML(t *testing.T, duckdbPath string, storeRaw bool, allowUnencrypted bool, lqlBinary string, authEnabled bool) string {
	t.Helper()
	lqlEnabled := lqlBinary != ""
	lqlSection := "lql:\n  enabled: false\n"
	if lqlEnabled {
		lqlSection = fmt.Sprintf(`lql:
  enabled: true
  binary: %q
  expected_protocol_version: 1
  expected_compiler_version: 0.5.1
  expected_language_version: 0.1
  startup_timeout: 5s
  compile_timeout: 5s
  max_concurrent_requests: 2
`, lqlBinary)
	}

	authSection := `auth:
  enabled: false
  default_collector: orders
`
	if authEnabled {
		authSection = `auth:
  enabled: true
  server_secret: "test-collector-server-secret-32-bytes!"
  cache_ttl: 1m
  negative_cache_ttl: 5s
  collectors:
    - slug: orders
    - slug: payments
  grants:
    - name: orders-prod
      collector: orders
      username: kordersprod
      password_env: TEST_ORDERS_PROD_SECRET
      allowed_envs: ["prod"]
      permissions: ["events:write", "events:read"]
    - name: orders-staging
      collector: orders
      username: kordersstaging
      password_env: TEST_ORDERS_STAGING_SECRET
      allowed_envs: ["staging"]
      permissions: ["events:write", "events:read"]
    - name: payments-prod
      collector: payments
      username: kpaymentsprod
      password_env: TEST_PAYMENTS_PROD_SECRET
      allowed_envs: ["prod"]
      permissions: ["events:write", "events:read"]
`
	}

	cfgYAML := fmt.Sprintf(`collector:
  addr: "127.0.0.1:0"
  read_header_timeout: 5s
  shutdown_timeout: 5s
  max_body_bytes: 10485760
  max_events_per_request: 1000
  server:
    http:
      enabled: true
      idle_timeout: 30s
%s
rate_limit:
  enabled: false
storage:
  primary: duckdb
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY
  allow_unencrypted: %t
duckdb:
  path: %q
  driver: duckdb
  table: events
  raw_column: raw
  store_raw: %t
  batch_size: 1
  flush_interval: 10ms
  writer_loop: false
  schema:
    event_id: event_id
    timestamp: timestamp
    event_name: event
    level: level
    status_code: status_code
    outcome: outcome
    service: service
    user_id: user_id
    trace_id: trace_id
    span_id: span_id
    request_id: request_id
    duration_ms: duration_ms
    http_method: method
    http_path: path
    http_status: http.status_code
    error_type: error.type
    error_stack: error.stack
    incident_id: incident_id
    region: deployment.region
    host: http.host
  column_types:
    status_code: INTEGER
    http.status_code: INTEGER
    duration_ms: DOUBLE
    timestamp: TIMESTAMP
%s`, authSection, allowUnencrypted, duckdbPath, storeRaw, lqlSection)

	path := filepath.Join(t.TempDir(), "collector.yaml")
	if err := os.WriteFile(path, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write collector yaml: %v", err)
	}
	return path
}

func postScopedEvent(t *testing.T, baseURL, collector, env, username, password string, event map[string]any) {
	t.Helper()
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	endpoint := baseURL + "/collectors/" + collector + "/events"
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new ingest request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if env != "" {
		req.Header.Set("X-Loza-Env", env)
	}
	if username != "" {
		req.SetBasicAuth(username, password)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post scoped event: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("ingest %s status = %d, want 202", endpoint, resp.StatusCode)
	}
}

func wideIntegrationEvent(id, ts, service, eventName, traceID, incidentID string) map[string]any {
	return map[string]any{
		"schema_version": "v1",
		"event_version":  "v1",
		"version":        "1",
		"kind":           "event",
		"id":             id,
		"event_id":       id,
		"timestamp":      ts,
		"service":        service,
		"event":          eventName,
		"trace_id":       traceID,
		"incident_id":    incidentID,
		"outcome":        "error",
		"level":          "error",
		"duration_ms":    125,
		"method":         "POST",
		"path":           "/api/checkout",
		"status_code":    502,
		"http": map[string]any{
			"method":      "POST",
			"path":        "/api/checkout",
			"route":       "/api/checkout",
			"status_code": 502,
			"host":        "api.example.com",
		},
		"deployment": map[string]any{"region": "us-east-1"},
		"attrs":      map[string]any{"currency": "USD", "cart_items": 3},
		"error": map[string]any{
			"type":    "GatewayTimeout",
			"message": "upstream timed out",
			"code":    "GW_504",
			"stack":   "checkout.go:42",
		},
		"checkpoints": []map[string]any{
			{"name": "validated", "at_ms": 10},
		},
		"processes": []map[string]any{
			{"name": "stripe.charge", "duration_ms": 95, "outcome": "error", "status_code": 502},
		},
	}
}

func TestLiveCollectorEventsFetchAcrossStorageModesAndScopeIsolation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live collector integration test in short mode")
	}

	collectorBin, collectorDir := buildLiveCollectorBinary(t)
	lqlBin := strings.TrimSpace(os.Getenv("LQL_BIN"))
	if lqlBin == "" {
		if found, err := exec.LookPath("lql"); err == nil {
			lqlBin = found
		}
	}

	storageModes := []struct {
		name       string
		storeRaw   bool
		encryptKey string
	}{
		{name: "store_raw_plaintext", storeRaw: true, encryptKey: ""},
		{name: "store_raw_encrypted", storeRaw: true, encryptKey: "0123456789abcdef0123456789abcdef"},
		{name: "store_raw_disabled_projected", storeRaw: false, encryptKey: ""},
	}

	for _, mode := range storageModes {
		t.Run(mode.name, func(t *testing.T) {
			duckdbPath := filepath.Join(t.TempDir(), mode.name+".duckdb")
			cfgPath := writeCollectorYAML(t, duckdbPath, mode.storeRaw, mode.encryptKey == "", lqlBin, true)
			env := []string{
				"COLLECTOR_INGEST_KEY_SECRET=test-default-ingest-secret",
				"COLLECTOR_ADMIN_KEY_SECRET=test-default-admin-secret",
				"TEST_ORDERS_PROD_SECRET=orders-prod-secret",
				"TEST_ORDERS_STAGING_SECRET=orders-staging-secret",
				"TEST_PAYMENTS_PROD_SECRET=payments-prod-secret",
			}
			if mode.encryptKey != "" {
				env = append(env, "LOZA_STORAGE_ENCRYPTION_KEY="+mode.encryptKey)
			} else {
				env = append(env, "LOZA_STORAGE_ENCRYPTION_KEY=")
			}

			baseURL, stop := startLiveCollectorWithConfig(t, collectorBin, collectorDir, cfgPath, env)
			defer stop()

			// Ingest events into orders/prod, orders/staging, and payments/prod.
			postScopedEvent(t, baseURL, "orders", "prod", "kordersprod", "orders-prod-secret",
				wideIntegrationEvent("evt-1", "2026-01-01T00:00:01Z", "checkout", "checkout.request", "tr-1", "inc-1"))
			postScopedEvent(t, baseURL, "orders", "prod", "kordersprod", "orders-prod-secret",
				wideIntegrationEvent("evt-2", "2026-01-01T00:00:02Z", "billing", "invoice.created", "tr-1", "inc-1"))
			postScopedEvent(t, baseURL, "orders", "staging", "kordersstaging", "orders-staging-secret",
				wideIntegrationEvent("evt-staging", "2026-01-01T00:00:01Z", "checkout", "checkout.request", "tr-1", "inc-1"))
			postScopedEvent(t, baseURL, "payments", "prod", "kpaymentsprod", "payments-prod-secret",
				wideIntegrationEvent("evt-payments", "2026-01-01T00:00:01Z", "checkout", "checkout.request", "tr-1", "inc-1"))

			client := collectorbridge.NewClient(config.CollectorConfig{
				URL:         baseURL,
				Collector:   "orders",
				Environment: "prod",
				Username:    "kordersprod",
				Password:    "orders-prod-secret",
				BatchSize:   10,
			})

			ctx := context.Background()
			// 1. FetchEventsSince cursor catch-up
			page1, cursor1, err := client.FetchEventsSince(ctx, collectorbridge.Cursor{}, 1)
			if err != nil {
				t.Fatalf("FetchEventsSince page 1: %v", err)
			}
			if len(page1) != 1 || page1[0].ID != "evt-1" {
				t.Fatalf("FetchEventsSince page 1 = %+v, want [evt-1]", page1)
			}
			if mode.storeRaw {
				ev := page1[0]
				if ev.Attrs["currency"] != "USD" {
					t.Fatalf("attrs missing: %+v", ev.Attrs)
				}
				if ev.Error == nil || ev.Error.Type != "GatewayTimeout" || ev.Error.Code != "GW_504" {
					t.Fatalf("error missing: %+v", ev.Error)
				}
				if ev.HTTP == nil || ev.HTTP.Method != "POST" || ev.HTTP.Route != "/api/checkout" || ev.HTTP.StatusCode != 502 {
					t.Fatalf("http missing: %+v", ev.HTTP)
				}
				if len(ev.Checkpoints) != 1 || ev.Checkpoints[0].Name != "validated" {
					t.Fatalf("checkpoints missing: %+v", ev.Checkpoints)
				}
				if len(ev.Processes) != 1 || ev.Processes[0].Name != "stripe.charge" {
					t.Fatalf("processes missing: %+v", ev.Processes)
				}
			} else {
				ev := page1[0]
				if ev.Service != "checkout" || ev.Event != "checkout.request" || ev.TraceID != "tr-1" || ev.IncidentID != "inc-1" {
					t.Fatalf("projected fields missing: %+v", ev)
				}
				if ev.HTTP == nil || ev.HTTP.Method != "POST" || ev.HTTP.Path != "/api/checkout" {
					t.Fatalf("projected http fields missing: %+v", ev.HTTP)
				}
			}

			page2, cursor2, err := client.FetchEventsSince(ctx, cursor1, 10)
			if err != nil {
				t.Fatalf("FetchEventsSince page 2: %v", err)
			}
			if len(page2) != 1 || page2[0].ID != "evt-2" || cursor2.EventID != "evt-2" {
				t.Fatalf("FetchEventsSince page 2 = %+v cursor=%+v, want [evt-2]", page2, cursor2)
			}

			// 2. GetByID
			gotByID, err := client.GetByID(ctx, "evt-1")
			if err != nil || gotByID == nil || gotByID.ID != "evt-1" {
				t.Fatalf("GetByID(evt-1) = %+v, err=%v", gotByID, err)
			}

			// 3. FindByTraceIDPage
			byTrace, err := client.FindByTraceIDPage(ctx, "tr-1", 10, 0)
			if err != nil || len(byTrace) != 2 {
				t.Fatalf("FindByTraceIDPage(tr-1) len=%d err=%v, want 2 (isolated to orders/prod)", len(byTrace), err)
			}

			// 4. FindByIncidentIDPage
			byIncident, err := client.FindByIncidentIDPage(ctx, "inc-1", 1, 1)
			if err != nil || len(byIncident) != 1 || byIncident[0].ID != "evt-2" {
				t.Fatalf("FindByIncidentIDPage(inc-1, 1, 1) = %+v err=%v, want [evt-2]", byIncident, err)
			}

			// 5. FindByServicePage
			byService, err := client.FindByServicePage(ctx, "billing", "2026-01-01T00:00:01Z", "2026-01-01T00:00:03Z", 10, 0)
			if err != nil || len(byService) != 1 || byService[0].ID != "evt-2" {
				t.Fatalf("FindByServicePage(billing) = %+v err=%v, want [evt-2]", byService, err)
			}

			// 6. Cross-tenant isolation: orders-prod key cannot read payments collector
			crossTenant := collectorbridge.NewClient(config.CollectorConfig{
				URL:         baseURL,
				Collector:   "payments",
				Environment: "prod",
				Username:    "kordersprod",
				Password:    "orders-prod-secret",
			})
			if _, _, err := crossTenant.FetchEventsSince(ctx, collectorbridge.Cursor{}, 10); err == nil {
				t.Fatal("expected cross-tenant FetchEventsSince to fail with 403")
			}

			// 7. Cross-environment isolation: orders-prod key cannot read staging environment
			crossEnv := collectorbridge.NewClient(config.CollectorConfig{
				URL:         baseURL,
				Collector:   "orders",
				Environment: "staging",
				Username:    "kordersprod",
				Password:    "orders-prod-secret",
			})
			if _, _, err := crossEnv.FetchEventsSince(ctx, collectorbridge.Cursor{}, 10); err == nil {
				t.Fatal("expected cross-environment FetchEventsSince to fail with 403")
			}
			// Also cannot smuggle environment="staging" in request body under X-Loza-Env: prod
			if _, err := client.FindByEnvironment(ctx, "staging", 10); err == nil {
				t.Fatal("expected FindByEnvironment(staging) under prod scope to fail with 403")
			}

			// 8. Analytical LQL queries remain on /lql/query when lql binary is present
			if lqlBin != "" {
				services, err := client.DistinctServices(ctx)
				if err != nil {
					t.Fatalf("DistinctServices with real lql binary: %v", err)
				}
				if len(services) != 2 || services[0] != "billing" || services[1] != "checkout" {
					t.Fatalf("DistinctServices = %v, want [billing checkout]", services)
				}
			}
		})
	}
}
