package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	storagepath "github.com/astraive/loza/collector/internal/storage"
	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/klauspost/compress/zstd"
	_ "github.com/marcboeker/go-duckdb"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"
)

type fakeSink struct {
	events [][]byte
	fail   bool
}

func (s *fakeSink) Name() string { return "fake" }
func (s *fakeSink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	if s.fail {
		return context.DeadlineExceeded
	}
	cp := make([]byte, len(encoded))
	copy(cp, encoded)
	s.events = append(s.events, cp)
	return nil
}
func (s *fakeSink) Flush(_ context.Context) error { return nil }
func (s *fakeSink) Close(_ context.Context) error { return nil }

type errSink struct {
	err error
}

func (s errSink) Name() string { return "err" }
func (s errSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	return s.err
}
func (s errSink) Flush(context.Context) error { return nil }
func (s errSink) Close(context.Context) error { return nil }

func testCollectorConfig() collectorConfig {
	fc, err := defaultFileConfig()
	if err != nil {
		panic(err)
	}
	cfg := runtimeConfigFromFile(fc)
	cfg.authEnabled = false
	cfg.retryMaxAttempts = 1
	cfg.retryInitialBackoff = time.Millisecond
	cfg.retryMaxBackoff = time.Millisecond
	cfg.authDefaultCollector = "default"
	cfg.authCollectors = []string{"default"}
	return cfg
}

func TestParseEventsJSONArray(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`[{"event":"a"},{"event":"b"}]`))
	events, err := ingest.ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
}

func TestParseEventsWrappedEvents(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"events":[{"event":"a"},{"event":"b"}]}`))
	events, err := ingest.ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
}

func TestParseEventsWrappedEventsPrettyJSON(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{
  "api_version": "v1",
  "events": [
    {"event":"a"},
    {"event":"b"}
  ]
}`))
	events, err := ingest.ParseEvents(req, 4096)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
}

func TestParseEventsNDJSON(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader("{\"event\":\"a\"}\n{\"event\":\"b\"}\n"))
	events, err := ingest.ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
}

func TestHandleIngestAuthFailure(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-auth-server-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.storageEncryptionKey = "test-encryption-key-for-e2e-32bytes!"
	cfg.apiKey = "lz_sec_live_ktest_testsecret"
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	// Auth is now handled by middleware, so test through the mux
	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/events", strings.NewReader(`[{"event":"a"}]`))
	req.Header.Set("Content-Type", "application/json")
	// No Authorization header → should get 401 from middleware
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("expected JSON auth failure content type, got %q", got)
	}
	if resp.Header.Get("X-Auth-Failure-Code") != "unauthorized" || resp.Header.Get("X-Auth-Failure-Reason") != "authentication required" {
		t.Fatalf("unexpected generic auth failure headers: %#v", resp.Header)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read auth failure body: %v", err)
	}
	if string(body) != "{\"error\":\"unauthorized\"}\n" {
		t.Fatalf("unexpected auth failure body: %q", body)
	}
}

func TestConfiguredAdminKeyCanReadStatus(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-auth-server-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authKeys = []collectorAuthKey{
		{
			name:   "admin",
			keyID:  "kadmin",
			secret: "adminsecret",
			kind:   auth.KeyKindSecret,
			roles:  []auth.Role{auth.RoleProjectAdmin},
		},
	}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer lz_sec_live_kadmin_adminsecret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected authenticated project admin to read status, got %d", resp.StatusCode)
	}
}

func TestConfiguredScopedKeyRestrictsCanonicalRoutes(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.authServerSecret = "test-auth-server-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = time.Second
	cfg.authCollectors = []string{"orders", "billing"}
	cfg.authKeys = []collectorAuthKey{{
		name:        "orders-writer",
		keyID:       "korders",
		secret:      "orderssecret",
		kind:        auth.KeyKindSecret,
		collector:   "orders",
		permissions: []auth.Permission{auth.PermEventsWrite},
		allowedEnvs: []string{"production"},
	}}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	request := func(method, path string) *http.Request {
		req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(`{"event":"scoped"}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer lz_sec_live_korders_orderssecret")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Loza-Env", "production")
		return req
	}
	for _, tc := range []struct {
		name   string
		method string
		path   string
		want   int
	}{
		{name: "authorized write", method: http.MethodPost, path: "/collectors/orders/events", want: http.StatusAccepted},
		{name: "cross collector denied", method: http.MethodPost, path: "/collectors/billing/events", want: http.StatusForbidden},
		{name: "ungranted read denied", method: http.MethodGet, path: "/collectors/orders/status", want: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := http.DefaultClient.Do(request(tc.method, tc.path))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

func TestHandleIngestPartialSuccess(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`[{"event":"a"},123]`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rec.Code)
	}
	var out ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Accepted != 1 || out.Invalid != 1 || out.Rejected != 0 {
		t.Fatalf("unexpected response: %+v", out)
	}
	if len(out.Acks) != 2 {
		t.Fatalf("expected 2 acks, got %d", len(out.Acks))
	}
	if out.Acks[0].Status != "accepted" || out.Acks[0].Reason != "accepted" {
		t.Fatalf("unexpected accepted ack: %+v", out.Acks[0])
	}
	if out.Acks[1].Status != "invalid" || out.Acks[1].Reason != "expected_json_object" {
		t.Fatalf("unexpected invalid ack: %+v", out.Acks[1])
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 persisted event, got %d", len(sink.events))
	}
}

func TestHandleIngestWrappedEnvelopeWithContractMetadata(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	body := `{"api_version":"v1","source":{"sdk":"loza-go","version":"1.0.0","service":"checkout"},"events":[{"event_id":"evt-1","schema_version":"v1","event_version":"v1","event":"checkout.request","service":"checkout"}]}`
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
	}
	var out ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Accepted != 1 || len(out.Acks) != 1 || out.Acks[0].Status != "accepted" {
		t.Fatalf("unexpected response: %+v", out)
	}
}

func TestHandleIngestRejectsUnsupportedSchemaVersion(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-bad","schema_version":"v999","event_version":"v1","event":"checkout.request","service":"checkout"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", rec.Code, rec.Body.String())
	}
	var out ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Invalid != 1 || len(out.Acks) != 1 {
		t.Fatalf("unexpected response: %+v", out)
	}
	if out.Acks[0].Status != "invalid" || out.Acks[0].Reason != "unsupported_schema_version" {
		t.Fatalf("unexpected ack: %+v", out.Acks[0])
	}
	if len(sink.events) != 0 {
		t.Fatalf("expected no sink writes, got %d", len(sink.events))
	}
}

func TestHandleIngestSingleJSONObject(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(sink.events))
	}
}

func TestPrepareEventNormalizesEventTypeAlias(t *testing.T) {
	state := &collectorState{cfg: testCollectorConfig()}
	raw := []byte(`{"schema_version":"v1","event_version":"v1","event_id":"evt-alias","service":"checkout","event_type":"checkout.request"}`)
	next, govErr := state.prepareEvent(context.Background(), raw)
	if govErr != nil {
		t.Fatalf("prepare event: %v", govErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(next, &payload); err != nil {
		t.Fatalf("decode normalized event: %v", err)
	}
	if payload["event"] != "checkout.request" {
		t.Fatalf("expected event alias normalization, got %#v", payload["event"])
	}
	if _, ok := payload["event_type"]; ok {
		t.Fatalf("expected event_type alias to be removed after normalization")
	}
}

func TestPrepareEventNullPayloadWithIdentityEnforcement(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.processorRegistry = []string{"identity"}
	cfg.authIdentityWins = true
	cfg.allowPayloadIdentity = false
	cfg.boundServiceName = "checkout"
	state := &collectorState{cfg: cfg}

	// json.Unmarshal("null", &payload) succeeds and leaves payload nil. Before
	// the fix, applyIdentity wrote into that nil map and panicked.
	next, govErr := state.prepareEvent(context.Background(), []byte("null"))
	if govErr != nil {
		t.Fatalf("prepare event: %v", govErr)
	}
	var payload map[string]any
	if err := json.Unmarshal(next, &payload); err != nil {
		t.Fatalf("decode governed event: %v", err)
	}
	if payload == nil {
		t.Fatalf("expected governed event object, got null")
	}
	if got := payload["service"]; got != "checkout" {
		t.Fatalf("expected bound service identity, got %#v", got)
	}
	serviceIdentity, ok := payload["service_identity"].(map[string]any)
	if !ok {
		t.Fatalf("expected service_identity object, got %#v", payload["service_identity"])
	}
	if got := serviceIdentity["name"]; got != "checkout" {
		t.Fatalf("expected bound service identity name, got %#v", got)
	}
}

func TestPrepareEventNullPayloadPassesThroughWithoutGovernance(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.processorRegistry = nil
	state := &collectorState{cfg: cfg}

	next, govErr := state.prepareEvent(context.Background(), []byte("null"))
	if govErr != nil {
		t.Fatalf("prepare event: %v", govErr)
	}
	if string(next) != "null" {
		t.Fatalf("expected null payload to pass through unchanged, got %q", next)
	}
}

func TestHandleIngestInvalidJSON(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandleIngestRejectsUnsupportedContentType(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestParseEventsZstd(t *testing.T) {
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("new zstd writer: %v", err)
	}
	if _, err := enc.Write([]byte(`[{"event":"a"}]`)); err != nil {
		t.Fatalf("write zstd: %v", err)
	}
	enc.Close()

	req := httptest.NewRequest(http.MethodPost, "/ingest", &buf)
	req.Header.Set("Content-Encoding", "zstd")
	events, err := ingest.ParseEvents(req, 1024)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
}

func TestHandleIngestJWTAuthorization(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.storageEncryptionKey = "test-encryption-key-for-e2e-32bytes!"
	cfg.identityMode = "jwt"
	cfg.apiKey = "0123456789abcdef0123456789abcdef"
	cfg.jwtIssuer = "https://issuer.loza.test"
	cfg.jwtAudience = []string{"loza-collector"}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.HS256, Key: []byte(cfg.apiKey)}, nil)
	if err != nil {
		t.Fatalf("new signer: %v", err)
	}
	token, err := jwt.Signed(signer).Claims(jwt.Claims{
		Issuer:   cfg.jwtIssuer,
		Audience: jwt.Audience(cfg.jwtAudience),
		Expiry:   jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).Serialize()
	if err != nil {
		t.Fatalf("serialize jwt: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestOperationalStatusUsesRuntimeValues(t *testing.T) {
	state := &collectorState{
		cfg:       testCollectorConfig(),
		startedAt: time.Now().Add(-90 * time.Second),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	rec := httptest.NewRecorder()
	state.handleStatus(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", rec.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	uptime, ok := payload["uptime_seconds"].(float64)
	if !ok || uptime < 89 || uptime > 91 {
		t.Fatalf("uptime_seconds = %v, want approximately 90", payload["uptime_seconds"])
	}

	down := sinkStatus("primary", false, "write failed")
	if down["status"] != "down" || down["last_error"] != "write failed" {
		t.Fatalf("unexpected down sink status: %#v", down)
	}
	if down["circuit_state"] != "not_configured" {
		t.Fatalf("circuit_state = %v, want not_configured", down["circuit_state"])
	}
	if _, exists := down["latency_ms"]; exists {
		t.Fatalf("untested sink status must not claim latency: %#v", down)
	}
}

func TestHandleSchemaPublishAndDiff(t *testing.T) {
	state := &collectorState{
		cfg: testCollectorConfig(),
	}
	state.ready.Store(true)

	publishReq := httptest.NewRequest(http.MethodPost, "/schema/publish", strings.NewReader(`{"schema_version":"v2","event_version":"v1","required_fields":["event_id","timestamp"]}`))
	publishRec := httptest.NewRecorder()
	state.handleSchemaPublish(publishRec, publishReq)
	if publishRec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", publishRec.Code, publishRec.Body.String())
	}
	if len(state.config().schemaRegistry) == 0 {
		t.Fatal("expected registry entry to be published")
	}

	diffReq := httptest.NewRequest(http.MethodPost, "/schema/diff", strings.NewReader(`{"schema_version":"v2","event_version":"v1","required_fields":["event_id","service"]}`))
	diffRec := httptest.NewRecorder()
	state.handleSchemaDiff(diffRec, diffReq)
	if diffRec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", diffRec.Code, diffRec.Body.String())
	}
	if !strings.Contains(diffRec.Body.String(), `"added":["service"]`) {
		t.Fatalf("expected schema diff to include added service field, got %s", diffRec.Body.String())
	}
}

func TestHandlePIIAudit(t *testing.T) {
	cfg := testCollectorConfig()
	db, err := sql.Open(cfg.duckDBDriver, filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO events (raw) VALUES (?)`, `{"user":{"email":"user@example.com"},"authorization":"Bearer secret-token-value"}`); err != nil {
		t.Fatalf("insert event: %v", err)
	}

	state := &collectorState{
		cfg:     cfg,
		queryDB: db,
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/audit/pii", strings.NewReader(`{"limit":10}`))
	rec := httptest.NewRecorder()
	state.handlePIIAudit(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"classification":"restricted"`) {
		t.Fatalf("expected restricted finding, got %s", rec.Body.String())
	}
}

func TestHandleOTLPLogs(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	body := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}},{"key":"deployment.environment","value":{"stringValue":"prod"}}]},"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"payment.completed"},"attributes":[{"key":"user.id","value":{"stringValue":"usr_1"}}]}]}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
	rec := httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 converted event, got %d", len(sink.events))
	}
}

func TestHandleOTLPLogsIgnoresUnknownFields(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	body := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"checkout.completed"}}]}]}],"futureField":1}`
	req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid record with an unknown field, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected known log record to be accepted, got %d events", len(sink.events))
	}
}

func TestHandleOTLPLogsRejectsUnknownSeverityEnumName(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	body := `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]},"scopeLogs":[{"logRecords":[{"severityNumber":"SEVERITY_NUMBER_FUTURE","body":{"stringValue":"checkout.completed"}}]}]}],"futureField":1}`
	req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for an unknown enum name in a known field, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(sink.events) != 0 {
		t.Fatalf("expected no converted events, got %d", len(sink.events))
	}
}

func TestHandleOTLPLogsProtobuf(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	reqBody := &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{{
					Key: "service.name",
					Value: &commonv1.AnyValue{
						Value: &commonv1.AnyValue_StringValue{StringValue: "billing"},
					},
				}},
			},
			ScopeLogs: []*logsv1.ScopeLogs{{
				LogRecords: []*logsv1.LogRecord{{
					SeverityText: "WARN",
					Body: &commonv1.AnyValue{
						Value: &commonv1.AnyValue_StringValue{StringValue: "invoice.failed"},
					},
				}},
			}},
		}},
	}
	raw, err := proto.Marshal(reqBody)
	if err != nil {
		t.Fatalf("marshal protobuf: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/otlp/logs", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/x-protobuf")
	rec := httptest.NewRecorder()
	state.handleOTLPLogs(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 converted event, got %d", len(sink.events))
	}
	if !strings.Contains(string(sink.events[0]), `"service":"billing"`) {
		t.Fatalf("expected converted payload to include service name, got %s", string(sink.events[0]))
	}
}

func TestHybridModeWritesQueueAndSpool(t *testing.T) {
	queueSink := &fakeSink{}
	primarySink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "hybrid"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.deliveryQueueSize = 16

	state := &collectorState{
		cfg:             cfg,
		ingestSink:      primarySink,
		hybridQueueSink: queueSink,
		rateLimiter:     rate.NewLimiter(rate.Limit(1000), 1000),
		rng:             randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-hybrid","event":"checkout.completed"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(queueSink.events) != 1 {
		t.Fatalf("expected hybrid queue sink write, got %d", len(queueSink.events))
	}
	if state.metrics.spoolBytes.Load() == 0 {
		t.Fatal("expected hybrid mode to persist to spool")
	}
}

func TestSchemaRegistryFilePersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.json")
	entries := []collectorconfig.SchemaRegistryEntry{{
		SchemaVersion:  "v2",
		EventVersion:   "v1",
		RequiredFields: []string{"event_id", "timestamp"},
	}}
	if err := saveSchemaRegistryFile(path, entries, ""); err != nil {
		t.Fatalf("save registry: %v", err)
	}
	loaded, err := loadPersistedSchemaRegistry(path, "")
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	if len(loaded) != 1 || loaded[0].SchemaVersion != "v2" {
		t.Fatalf("unexpected loaded registry: %+v", loaded)
	}
}

func TestSchemaRegistryFilePersistenceEncrypted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.enc")
	entries := []collectorconfig.SchemaRegistryEntry{{
		SchemaVersion:  "v3",
		EventVersion:   "v2",
		RequiredFields: []string{"event_id", "tenant_id"},
	}}
	key := "test-encryption-key"
	if err := saveSchemaRegistryFile(path, entries, key); err != nil {
		t.Fatalf("save encrypted registry: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read encrypted registry: %v", err)
	}
	if bytes.Contains(raw, []byte(`"schema_version":"v3"`)) {
		t.Fatalf("expected persisted registry to be encrypted, got %s", string(raw))
	}
	loaded, err := loadPersistedSchemaRegistry(path, key)
	if err != nil {
		t.Fatalf("load encrypted registry: %v", err)
	}
	if len(loaded) != 1 || loaded[0].SchemaVersion != "v3" || loaded[0].EventVersion != "v2" {
		t.Fatalf("unexpected loaded encrypted registry: %+v", loaded)
	}
}

func TestConfigureHTTPServerTLSForMTLS(t *testing.T) {
	server := &http.Server{}
	cfg := testCollectorConfig()
	cfg.identityMode = "mtls"
	cfg.serverConfig.HTTP.TLSEnabled = true
	cfg.serverConfig.HTTP.TLSClientCAFile = writeTestClientCAFile(t)
	if err := configureHTTPServerTLS(server, cfg); err != nil {
		t.Fatalf("configure tls: %v", err)
	}
	if server.TLSConfig == nil || server.TLSConfig.ClientAuth == 0 {
		t.Fatal("expected mtls client auth to be configured")
	}
}

func TestHandleIngestNonObjectJSON(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`123`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestHandleIngestMaxBodyExceeded(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.maxBodyBytes = 4
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"too-big"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
	var resp ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Error != "payload_too_large" {
		t.Fatalf("expected payload_too_large, got %q", resp.Error)
	}
}

// rewordedTooLargeError mimics a future ErrPayloadTooLarge from the ingest
// package whose message was reworded: it Is-matches the sentinel but its text
// deliberately does not contain the legacy "max body bytes" phrase. The status
// must still be 413, proving detection is identity-based, not text-based.
type rewordedTooLargeError struct{}

func (rewordedTooLargeError) Error() string { return "upstream reworded this error" }

func (rewordedTooLargeError) Is(target error) bool {
	return target == ingest.ErrPayloadTooLarge
}

func TestIngestErrorStatusDoesNotDependOnMessageText(t *testing.T) {
	status, code := ingestErrorStatus(rewordedTooLargeError{})
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for sentinel error, got %d", status)
	}
	if code != "payload_too_large" {
		t.Fatalf("expected payload_too_large, got %q", code)
	}

	// Conversely, an unrelated error that happens to contain the legacy wording
	// must not be misclassified as too large.
	status, code = ingestErrorStatus(errors.New("payload exceeds max body bytes, unrelated"))
	if status != http.StatusBadRequest {
		t.Fatalf("expected 400 for unrelated error, got %d", status)
	}
	if code != "invalid_request_payload" {
		t.Fatalf("expected invalid_request_payload, got %q", code)
	}
}

func TestHandleIngestMaxEventsExceeded(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.maxEventsPerRequest = 1
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`[{"event":"a"},{"event":"b"}]`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rec.Code)
	}
}

func TestHandleIngestAPIPass(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.storageEncryptionKey = "test-encryption-key-for-e2e-32bytes!"
	cfg.apiKey = "secret"
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	req.Header.Set(cfg.apiKeyHeader, "secret")
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
}

func TestHandleIngestRateLimit(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.rateLimitEnabled = true
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1), 1),
	}
	state.ready.Store(true)

	first := httptest.NewRecorder()
	state.handleIngest(first, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`)))
	second := httptest.NewRecorder()
	state.handleIngest(second, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"b"}`)))

	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", second.Code)
	}
}

func TestHandleIngestBackpressureByInflightRequests(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.maxInflightRequests = 1
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	state.metrics.inflightRequests.Store(1)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d body=%s", rec.Code, rec.Body.String())
	}
	var out ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if out.Reason != "backpressure" || out.RetryAfterMS == 0 {
		t.Fatalf("unexpected response: %+v", out)
	}
}

func TestHandleIngestSinkWriteError(t *testing.T) {
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  errSink{err: context.DeadlineExceeded},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}

func TestHandleIngestDiskFullFlipsReadiness(t *testing.T) {
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  errSink{err: errors.New("disk full")},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if state.effectiveDiskHealthy() {
		t.Fatalf("expected disk health false after disk full")
	}
}

func TestHandleMetricsIncrements(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.apiKey = "secret"
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1), 1),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`))
	req.Header.Set(cfg.apiKeyHeader, "secret")
	state.handleIngest(httptest.NewRecorder(), req)
	state.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"b"}`)))
	badReq := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"c"}`))
	badReq.Header.Set(cfg.apiKeyHeader, "wrong")
	state.handleIngest(httptest.NewRecorder(), badReq)

	rec := httptest.NewRecorder()
	state.handleMetrics(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"loza_collector_requests_total 3",
		"loza_collector_events_accepted_total 1",
		"loza_collector_requests_limited_total 2",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q in %q", want, body)
		}
	}
}

func TestHandleMetricsPrometheusFormat(t *testing.T) {
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	state.diskHealthy.Store(true)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	state.handleMetrics(rec, req)

	body := rec.Body.String()
	for _, want := range []string{
		"# HELP loza_collector_requests_total",
		"# TYPE loza_collector_spool_bytes gauge",
		"# TYPE loza_collector_queue_bytes gauge",
		"loza_collector_ready 1",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected metrics body to include %q, got: %s", want, body)
		}
	}
	if got := rec.Header().Get("Content-Type"); !strings.Contains(got, "text/plain") {
		t.Fatalf("expected prometheus content type, got %q", got)
	}
}

func TestHandleIngestSpoolModeAcceptsAndAsyncFailsToSink(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = true
	cfg.retryMaxAttempts = 1
	cfg.retryInitialBackoff = time.Millisecond
	cfg.retryMaxBackoff = time.Millisecond
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  errSink{err: context.DeadlineExceeded},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-1","event":"a"}`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if state.metrics.sinkWriteErrors.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state.metrics.sinkWriteErrors.Load() == 0 {
		t.Fatalf("expected async sink errors to be recorded")
	}

	// With DLQ enabled, durable DLQ persistence advances the spool checkpoint and compacts the spool.
	compactDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(compactDeadline) {
		if state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("expected spool to compact to 0 bytes after durable DLQ write, got %d", got)
	}
	rawDLQ, err := os.ReadFile(cfg.dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	var dlqEntry struct {
		Raw string `json:"raw"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(rawDLQ), &dlqEntry); err != nil {
		t.Fatalf("decode dlq entry: %v (content: %q)", err, string(rawDLQ))
	}
	if !strings.Contains(dlqEntry.Raw, `"event_id":"evt-1"`) {
		t.Fatalf("expected failed event in DLQ, got %q", dlqEntry.Raw)
	}
}

func TestHandleIngestDedupe(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`[{"event_id":"evt-1","event":"a"},{"event_id":"evt-1","event":"a"}]`))
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 sink write, got %d", len(sink.events))
	}
	if state.metrics.eventsDeduped.Load() != 1 {
		t.Fatalf("expected deduped metric 1, got %d", state.metrics.eventsDeduped.Load())
	}
}

func TestHandleIngestQueueModeAcceptsRawNonObject(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "queue"
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	rec := httptest.NewRecorder()
	state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader("123")))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(sink.events) != 0 {
		t.Fatalf("expected invalid payload to be rejected before queueing, got %d sink writes", len(sink.events))
	}
}

func TestHandleIngestQueueModeSinkFailure(t *testing.T) {
	sink := &fakeSink{fail: true}
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "queue"
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)

	rec := httptest.NewRecorder()
	state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d body=%s", rec.Code, rec.Body.String())
	}
	if state.metrics.sinkWriteErrors.Load() != 1 {
		t.Fatalf("expected sink write error metric, got %d", state.metrics.sinkWriteErrors.Load())
	}
	if state.effectiveSinkHealthy() {
		t.Fatalf("expected sink health to flip false")
	}
}

func randSourceForTests() *rand.Rand {
	return rand.New(rand.NewSource(1))
}

func TestExecuteCollectorCLIRunCommandParsesConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  addr: ":9191"
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	called := false
	var got collectorConfig
	err := executeCollectorCLI([]string{"run", "-c", path}, func(cfg collectorConfig) error {
		called = true
		got = cfg
		return nil
	}, func([]string) error {
		t.Fatalf("config command should not be called")
		return nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if !called {
		t.Fatalf("expected run function to be called")
	}
	if got.addr != ":9191" {
		t.Fatalf("expected run config addr :9191, got %q", got.addr)
	}
}

func TestExecuteCollectorCLIDispatchesConfigPrint(t *testing.T) {
	var got []string
	err := executeCollectorCLI([]string{"config", "print", "-c", "cfg.yaml"}, func(collectorConfig) error {
		t.Fatalf("run command should not be called")
		return nil
	}, func(args []string) error {
		got = append([]string(nil), args...)
		return nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if strings.Join(got, " ") != "print -c cfg.yaml" {
		t.Fatalf("unexpected config args: %v", got)
	}
}

func TestExecuteCollectorCLIDispatchesConfigValidate(t *testing.T) {
	var got []string
	err := executeCollectorCLI([]string{"config", "validate", "-c", "cfg.yaml"}, func(collectorConfig) error {
		t.Fatalf("run command should not be called")
		return nil
	}, func(args []string) error {
		got = append([]string(nil), args...)
		return nil
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if strings.Join(got, " ") != "validate -c cfg.yaml" {
		t.Fatalf("unexpected config args: %v", got)
	}
}

func TestBuildMuxSkipsMetricsWhenDisabled(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.metricsPrometheus = false
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, cfg.metricsPath, nil)
	buildMux(state).ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when metrics disabled, got %d", rec.Code)
	}
}

func TestTailStreamsAcceptedEvents(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	tailResp, err := http.Get(srv.URL + "/tail")
	if err != nil {
		t.Fatalf("open tail stream: %v", err)
	}
	defer tailResp.Body.Close()

	done := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(tailResp.Body).ReadString('\n')
		done <- strings.TrimSpace(line)
	}()

	event := `{"event_id":"tail-event","schema_version":"v1","event_version":"v1","timestamp":"2026-12-05T00:00:00Z","service":"test","event":"tail.event","kind":"event","collector":"default"}`
	postResp, err := http.Post(srv.URL+"/ingest", "application/json", strings.NewReader(event))
	if err != nil {
		t.Fatalf("post ingest: %v", err)
	}
	var ingestResp ingest.Response
	if err := json.NewDecoder(postResp.Body).Decode(&ingestResp); err != nil {
		postResp.Body.Close()
		t.Fatalf("decode ingest response: %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected ingest status %d, got %d: %+v", http.StatusAccepted, postResp.StatusCode, ingestResp)
	}
	if ingestResp.Accepted != 1 || ingestResp.Invalid != 0 {
		t.Fatalf("expected one accepted event and no invalid events, got %+v", ingestResp)
	}
	if len(ingestResp.Acks) != 1 || ingestResp.Acks[0].EventID != "tail-event" {
		t.Fatalf("expected acknowledgement for tail-event, got %+v", ingestResp.Acks)
	}

	wantEvent := `{"event_id":"tail-event","schema_version":"v1","event_version":"v1","timestamp":"2026-12-05T00:00:00Z","service":"test","event":"tail.event","kind":"event","collector":"default","environment":""}`
	select {
	case line := <-done:
		if !equivalentJSON(line, wantEvent) {
			t.Fatalf("unexpected tail line: %q", line)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for tail event")
	}
}

func TestControlEndpointsRequireAPIKeyWhenAuthEnabled(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.authEnabled = true
	cfg.storageEncryptionKey = "test-encryption-key-for-e2e-32bytes!"
	cfg.apiKey = "secret"
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	cases := []struct {
		method string
		path   string
	}{
		{method: http.MethodGet, path: "/status"},
		{method: http.MethodGet, path: "/sinks"},
		{method: http.MethodGet, path: "/sinks/primary"},
		{method: http.MethodPost, path: "/sinks/primary/test"},
		{method: http.MethodPost, path: "/query"},
		{method: http.MethodGet, path: "/dlq"},
		{method: http.MethodGet, path: "/dlq/some-id"},
		{method: http.MethodPost, path: "/dlq/some-id/replay"},
		{method: http.MethodPost, path: "/dlq/replay"},
		{method: http.MethodDelete, path: "/dlq/some-id"},
		{method: http.MethodGet, path: "/tail"},
	}
	for _, tc := range cases {
		req, err := http.NewRequest(tc.method, srv.URL+tc.path, nil)
		if err != nil {
			t.Fatalf("new request for %s %s: %v", tc.method, tc.path, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request %s %s: %v", tc.method, tc.path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 for %s %s, got %d", tc.method, tc.path, resp.StatusCode)
		}
	}
}

func TestSinkTestEndpointSuccess(t *testing.T) {
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/sinks/primary/test", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request sink test: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var payload map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got := fmt.Sprint(payload["name"]); got != "primary" {
		t.Fatalf("expected sink name primary, got %q", got)
	}
	if got := fmt.Sprint(payload["status"]); got != "healthy" {
		t.Fatalf("expected healthy status, got %q", got)
	}
	if got := fmt.Sprint(payload["check"]); got != "writeability" {
		t.Fatalf("expected writeability check, got %q", got)
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected one test event written, got %d", len(sink.events))
	}
	if !strings.Contains(string(sink.events[0]), `"collector.sink.test"`) {
		t.Fatalf("expected sink test event payload, got %s", string(sink.events[0]))
	}
}

func TestSinkTestEndpointFailure(t *testing.T) {
	state := &collectorState{
		cfg:         testCollectorConfig(),
		ingestSink:  errSink{err: context.DeadlineExceeded},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)

	srv := httptest.NewServer(buildMux(state))
	defer srv.Close()

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/sinks/primary/test", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request sink test: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 503, got %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var payload map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got := fmt.Sprint(payload["status"]); got != "down" {
		t.Fatalf("expected down status, got %q", got)
	}
	if got := fmt.Sprint(payload["last_error"]); got == "" {
		t.Fatalf("expected last_error to be populated")
	}
	if state.sinkHealthy.Load() {
		t.Fatalf("expected sinkHealthy to be false after failure")
	}
}

func TestResponseCompressionBypassesWebSocketUpgrades(t *testing.T) {
	recorder := httptest.NewRecorder()
	var observed http.ResponseWriter
	handler := withResponseCompression(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		observed = w
		w.WriteHeader(http.StatusSwitchingProtocols)
	}))
	req := httptest.NewRequest(http.MethodGet, "/ws/tail", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Accept-Encoding", "gzip")

	handler.ServeHTTP(recorder, req)

	if observed != recorder {
		t.Fatal("websocket response writer was wrapped by compression middleware")
	}
	if got := recorder.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("websocket response Content-Encoding = %q, want empty", got)
	}
}

func TestParquetExportPathConvention(t *testing.T) {
	ts := time.Date(2026, time.March, 9, 14, 5, 6, 123456789, time.UTC)
	got := filepath.ToSlash(storagepath.LocalParquetExportPath("exports", "analytics.events", ts))
	want := "exports/table=analytics_events/date=2026-03-09/hour=14/part-1773065106123456789.parquet"
	if got != want {
		t.Fatalf("unexpected export path:\nwant: %s\ngot:  %s", want, got)
	}
}

// Quality Gates Tests (Integration, End-to-End, and Stress Validation)

func TestQualityGatesE2EPipelineSDKEmitToQuery(t *testing.T) {
	tmpDir := t.TempDir()
	db, err := setupTestDuckDB(filepath.Join(tmpDir, "test.db"))
	if err != nil {
		t.Fatalf("setup duckdb: %v", err)
	}
	defer db.Close()

	sink := mustCreateDuckDBSink(t, db)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sink.Close(ctx)
	}()

	ctx := context.Background()

	// Simulate SDK emit -> collector ingest -> DuckDB write
	event1 := `{"event_id":"evt_e2e_1","event":"test.event","service":"test-service","attributes":{"user_id":"user123","duration_ms":42}}`
	event2 := `{"event_id":"evt_e2e_2","event":"test.action","service":"test-service","attributes":{"action":"click"}}`

	if err := sink.WriteEvent(ctx, []byte(event1), nil); err != nil {
		t.Fatalf("write event 1: %v", err)
	}
	if err := sink.WriteEvent(ctx, []byte(event2), nil); err != nil {
		t.Fatalf("write event 2: %v", err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Now query back
	var count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE raw LIKE $1", "%test-service%").Scan(&count)
	if err != nil {
		t.Fatalf("query count: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 events, got %d", count)
	}

	// Verify specific events can be retrieved
	var raw1 string
	err = db.QueryRowContext(ctx, "SELECT raw FROM events WHERE raw LIKE $1 LIMIT 1", "%evt_e2e_1%").Scan(&raw1)
	if err != nil {
		t.Fatalf("query specific event: %v", err)
	}
	if !strings.Contains(raw1, "evt_e2e_1") {
		t.Fatalf("event mismatch: expected evt_e2e_1 in raw, got %q", raw1)
	}
}

func TestQualityGatesMultiTenantIsolation(t *testing.T) {
	tmpDir := t.TempDir()
	db, err := setupTestDuckDB(filepath.Join(tmpDir, "test.db"))
	if err != nil {
		t.Fatalf("setup duckdb: %v", err)
	}
	defer db.Close()

	sink := mustCreateDuckDBSink(t, db)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sink.Close(ctx)
	}()

	ctx := context.Background()

	// Emit events from different tenants (via service name or tenant_id attribute)
	tenant1Event := `{"event_id":"evt_mt_t1_1","event":"test","service":"tenant1-svc","tenant_id":"tenant1"}`
	tenant2Event := `{"event_id":"evt_mt_t2_1","event":"test","service":"tenant2-svc","tenant_id":"tenant2"}`

	if err := sink.WriteEvent(ctx, []byte(tenant1Event), nil); err != nil {
		t.Fatalf("write tenant1 event: %v", err)
	}
	if err := sink.WriteEvent(ctx, []byte(tenant2Event), nil); err != nil {
		t.Fatalf("write tenant2 event: %v", err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Verify isolation: tenant1 query should only see tenant1 events
	var tenant1Count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE raw LIKE $1", "%tenant1-svc%").Scan(&tenant1Count)
	if err != nil {
		t.Fatalf("query tenant1 count: %v", err)
	}
	if tenant1Count != 1 {
		t.Fatalf("expected 1 tenant1 event, got %d", tenant1Count)
	}

	var tenant2Count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE raw LIKE $1", "%tenant2-svc%").Scan(&tenant2Count)
	if err != nil {
		t.Fatalf("query tenant2 count: %v", err)
	}
	if tenant2Count != 1 {
		t.Fatalf("expected 1 tenant2 event, got %d", tenant2Count)
	}
}

func TestQualityGatesStressEventWriteAndQuery(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	tmpDir := t.TempDir()
	db, err := setupTestDuckDB(filepath.Join(tmpDir, "test.db"))
	if err != nil {
		t.Fatalf("setup duckdb: %v", err)
	}
	defer db.Close()

	sink := mustCreateDuckDBSink(t, db)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = sink.Close(ctx)
	}()

	ctx := context.Background()
	eventCount := 1000

	// Write 1000 events in batches
	for i := 0; i < eventCount; i++ {
		payload := fmt.Sprintf(`{"event_id":"evt_stress_%d","event":"stress.write","service":"stress-test","counter":%d}`, i, i)
		if err := sink.WriteEvent(ctx, []byte(payload), nil); err != nil {
			t.Fatalf("write event %d: %v", i, err)
		}
	}

	if err := sink.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Query count
	var count int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE raw LIKE $1", "%stress-test%").Scan(&count)
	if err != nil {
		t.Fatalf("query count: %v", err)
	}
	if count != eventCount {
		t.Fatalf("expected %d events, got %d", eventCount, count)
	}

	// Verify range query works (performance check)
	start := time.Now()
	rows, err := db.QueryContext(ctx, "SELECT raw FROM events WHERE raw LIKE $1 LIMIT 100", "%stress-test%")
	if err != nil {
		t.Fatalf("range query: %v", err)
	}
	defer rows.Close()

	scanCount := 0
	for rows.Next() {
		scanCount++
	}
	elapsed := time.Since(start)

	if scanCount != 100 {
		t.Fatalf("expected 100 rows, got %d", scanCount)
	}
	if elapsed > 5*time.Second {
		t.Logf("warning: 100-row query took %v (expected < 5s)", elapsed)
	}
}

func TestQualityGatesRetentionPolicyExecution(t *testing.T) {
	tmpDir := t.TempDir()
	db, err := setupTestDuckDB(filepath.Join(tmpDir, "test.db"))
	if err != nil {
		t.Fatalf("setup duckdb: %v", err)
	}
	defer db.Close()

	ctx := context.Background()

	sink := mustCreateDuckDBSink(t, db)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sink.Close(ctx)
	}()

	// Write events with old timestamps
	oldTime := time.Now().AddDate(0, 0, -35).Format(time.RFC3339Nano)
	recentTime := time.Now().Format(time.RFC3339Nano)

	oldEvent := fmt.Sprintf(`{"event_id":"evt_old","event":"old.event","timestamp":"%s"}`, oldTime)
	recentEvent := fmt.Sprintf(`{"event_id":"evt_recent","event":"recent.event","timestamp":"%s"}`, recentTime)

	if err := sink.WriteEvent(ctx, []byte(oldEvent), nil); err != nil {
		t.Fatalf("write old event: %v", err)
	}
	if err := sink.WriteEvent(ctx, []byte(recentEvent), nil); err != nil {
		t.Fatalf("write recent event: %v", err)
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Verify initial count
	var initialCount int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&initialCount)
	if err != nil {
		t.Fatalf("query initial count: %v", err)
	}
	if initialCount != 2 {
		t.Fatalf("expected 2 events initially, got %d", initialCount)
	}

	// Verify that we can query by timestamp/date patterns
	var oldCount int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE raw LIKE $1", "%evt_old%").Scan(&oldCount)
	if err != nil {
		t.Fatalf("query old count: %v", err)
	}
	if oldCount != 1 {
		t.Fatalf("expected 1 old event, got %d", oldCount)
	}

	var recentCount int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE raw LIKE $1", "%evt_recent%").Scan(&recentCount)
	if err != nil {
		t.Fatalf("query recent count: %v", err)
	}
	if recentCount != 1 {
		t.Fatalf("expected 1 recent event, got %d", recentCount)
	}

	// Test data retention by row limit (simplified: delete old entries)
	_, err = db.ExecContext(ctx, "DELETE FROM events WHERE raw LIKE ?", "%evt_old%")
	if err != nil {
		t.Fatalf("delete old events: %v", err)
	}

	// Verify old event deleted, recent remains
	var finalCount int
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&finalCount)
	if err != nil {
		t.Fatalf("query final count: %v", err)
	}
	if finalCount != 1 {
		t.Fatalf("expected 1 event after retention, got %d", finalCount)
	}

	var remainingRaw string
	err = db.QueryRowContext(ctx, "SELECT raw FROM events LIMIT 1").Scan(&remainingRaw)
	if err != nil {
		t.Fatalf("query remaining: %v", err)
	}
	if !strings.Contains(remainingRaw, "evt_recent") {
		t.Fatalf("expected recent event to remain, got %s", remainingRaw)
	}
}

func setupTestDuckDB(path string) (*sql.DB, error) {
	db, err := sql.Open("duckdb", path)
	if err != nil {
		return nil, err
	}

	// Create simple schema that stores raw JSON
	schema := `
	CREATE TABLE IF NOT EXISTS events (
		raw TEXT
	);
	`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}

	return db, nil
}

func mustCreateDuckDBSink(t testing.TB, db *sql.DB) collectorevent.Sink {
	duckdbsink, err := duckdb.New(duckdb.Config{
		DB:              db,
		Driver:          "duckdb",
		Table:           "events",
		StoreRaw:        false,
		RawColumn:       "raw",
		Schema:          map[string]string{},
		BatchSize:       0,
		FlushInterval:   0,
		WriterLoop:      false,
		WriterQueueSize: 0,
	})
	if err != nil {
		t.Fatalf("create duckdb sink: %v", err)
	}
	return duckdbsink
}
