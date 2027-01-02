package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/matcher"
	"github.com/astraive/loza/cortex/internal/middleware"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/processor"
	"github.com/astraive/loza/cortex/internal/reconstructor"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/go-chi/chi/v5"
)

func TestServerHealthAndReadiness(t *testing.T) {
	srv := &Server{config: &config.Config{}, ready: true}

	rec := httptest.NewRecorder()
	srv.Healthz(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected healthz ok, got %d", rec.Code)
	}

	// With nil graph/processor/incidents, readyz should return not_ready
	rec = httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected not ready (nil deps), got %d", rec.Code)
	}

	srv.ready = false
	rec = httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected not ready, got %d", rec.Code)
	}
}

func TestReadyzHonorsReadyFlag(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "readiness-cortex.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stor.Close()

	srv := NewServer(cfg, stor)

	// All dependencies are healthy, so an explicitly ready server reports ready.
	rec := httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected ready with healthy deps, got %d: %s", rec.Code, rec.Body.String())
	}

	// Flipping the explicit ready flag must drain readiness even though every
	// dependency is still healthy.
	srv.ready = false
	rec = httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected not ready when ready flag is false, got %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Status != "not_ready" {
		t.Fatalf("status = %q, want not_ready", body.Status)
	}
	if body.Checks["ready"] != "not_ready" {
		t.Fatalf("checks[ready] = %q, want not_ready: %v", body.Checks["ready"], body.Checks)
	}

	// Restoring the flag makes the server ready again.
	srv.ready = true
	rec = httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected ready after restoring flag, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestRouterServesHealthz(t *testing.T) {
	srv := &Server{config: &config.Config{}, ready: true}
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected router healthz ok, got %d", rec.Code)
	}
}

func TestRouterRecordsRemediationPayload(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "remediation-cortex.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stor.Close()

	ctx := context.Background()
	if err := stor.Incidents().Save(ctx, &models.Incident{
		ID: "inc-001", Timestamp: time.Now(), Status: "active", Severity: "high", PrimaryService: "payment-service",
	}); err != nil {
		t.Fatalf("seed incident: %v", err)
	}

	body := readRemediationRequestExample(t)
	var example models.Remediation
	if err := json.Unmarshal(body, &example); err != nil {
		t.Fatalf("decode README remediation request: %v", err)
	}
	if example.RemediationID == "" || example.IncidentID == "" || example.Action == "" {
		t.Fatalf("README remediation request is missing required remediation fields: %+v", example)
	}
	req := httptest.NewRequest(http.MethodPost, "/feedback/remediation", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	NewServer(cfg, stor).Router().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected remediation to be recorded, got %d: %s", rec.Code, rec.Body.String())
	}

	remediation, err := stor.Remediations().Get(ctx, example.RemediationID)
	if err != nil {
		t.Fatalf("load recorded remediation: %v", err)
	}
	if remediation.RemediationID != example.RemediationID ||
		remediation.IncidentID != example.IncidentID ||
		remediation.Action != example.Action ||
		remediation.Operator != example.Operator ||
		remediation.Attributes["source"] != example.Attributes["source"] {
		t.Fatalf("recorded remediation does not match README request: got %+v, want %+v", remediation, example)
	}
}

func readRemediationRequestExample(t *testing.T) []byte {
	t.Helper()
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate API test source")
	}
	readme, err := os.ReadFile(filepath.Join(filepath.Dir(sourceFile), "..", "..", "README.md"))
	if err != nil {
		t.Fatalf("read Cortex README: %v", err)
	}

	const commandMarker = "curl -X POST http://localhost:9312/feedback/remediation"
	readmeText := string(readme)
	commandStart := strings.Index(readmeText, commandMarker)
	if commandStart < 0 {
		t.Fatalf("could not find remediation request example in Cortex README")
	}
	command := readmeText[commandStart:]
	commandEnd := strings.Index(command, "\n```")
	if commandEnd < 0 {
		t.Fatal("could not find end of README remediation request example")
	}
	command = command[:commandEnd]

	const payloadFlag = "-d '"
	payloadStart := strings.Index(command, payloadFlag)
	if payloadStart < 0 {
		t.Fatal("could not find JSON payload in README remediation request example")
	}
	payloadStart += len(payloadFlag)
	payloadEnd := strings.Index(command[payloadStart:], "'")
	if payloadEnd < 0 {
		t.Fatal("could not find end of JSON payload in README remediation request example")
	}
	return []byte(command[payloadStart : payloadStart+payloadEnd])
}

// TestRouterRateLimitIgnoresSpoofedForwardedFor guards against reintroducing
// chi's global RealIP middleware. RealIP overwrites r.RemoteAddr from the
// client-controlled X-Forwarded-For header with no trust check; the rate
// limiter then reads that forged address and hands every request a fresh
// bucket, defeating per-IP throttling. With RealIP absent, all requests share
// the single bucket keyed by the real socket RemoteAddr and get throttled.
func TestRouterRateLimitIgnoresSpoofedForwardedFor(t *testing.T) {
	// perIPRPM=10 gives a burst of 10/10+1 = 2, so a shared bucket is
	// exhausted after two requests from the same socket address.
	srv := &Server{
		config:    &config.Config{},
		rateLimit: middleware.NewRateLimiter(100, 10),
		ready:     true,
	}
	router := srv.Router()

	const socketRemoteAddr = "198.51.100.7:40000"
	const requests = 6
	limited := 0
	for i := range requests {
		req := httptest.NewRequest(http.MethodPost, "/events", nil)
		req.RemoteAddr = socketRemoteAddr
		// A different forged client address on every request. If RealIP were
		// installed globally, each value would create a fresh limiter bucket.
		req.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i+1))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code == http.StatusTooManyRequests {
			limited++
		}
	}
	if limited == 0 {
		t.Fatal("rotating X-Forwarded-For headers bypassed the per-IP rate limiter")
	}
}

func TestNewServerDoesNotStartUnownedWorkers(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "cortex.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stor.Close()

	before := runtime.NumGoroutine()
	for range 3 {
		_ = NewServer(cfg, stor)
	}
	time.Sleep(20 * time.Millisecond)
	if delta := runtime.NumGoroutine() - before; delta > 2 {
		t.Fatalf("server construction leaked %d background workers", delta)
	}
}

func TestReadyzDoesNotExposeStorageErrors(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "private-cortex.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(cfg, stor)
	if err := stor.Close(); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected not ready after storage close, got %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "private-cortex.duckdb") || strings.Contains(strings.ToLower(body), "closed") {
		t.Fatalf("readiness response exposed storage details: %s", body)
	}
	if !strings.Contains(body, `"storage":"unavailable"`) {
		t.Fatalf("readiness response omitted stable storage status: %s", body)
	}
}

func TestGraphLookupStatusDistinguishesNotFoundFromStorageFailure(t *testing.T) {
	if got := graphLookupStatus(fmt.Errorf("lookup: %w", storage.ErrNotFound)); got != http.StatusNotFound {
		t.Fatalf("not-found status = %d, want 404", got)
	}
	if got := graphLookupStatus(errors.New("database unavailable")); got != http.StatusInternalServerError {
		t.Fatalf("storage failure status = %d, want 500", got)
	}
}

// reconstructIncidentStore is an incident store whose Get returns a configured
// error, letting tests drive the reconstruction handlers' error classification.
type reconstructIncidentStore struct {
	getErr error
}

func (*reconstructIncidentStore) Save(context.Context, *models.Incident) error { return nil }
func (s *reconstructIncidentStore) Get(context.Context, string) (*models.Incident, error) {
	return nil, s.getErr
}
func (*reconstructIncidentStore) GetBySignature(context.Context, string) (*models.Incident, error) {
	return nil, storage.ErrNotFound
}
func (*reconstructIncidentStore) List(context.Context, int, int) ([]*models.Incident, error) {
	return nil, nil
}
func (*reconstructIncidentStore) ListFiltered(context.Context, storage.IncidentFilter) ([]*models.Incident, int, error) {
	return nil, 0, nil
}

func newReconstructTestServer(getErr error) *Server {
	recon := reconstructor.NewIncidentReconstructor(nil, nil, nil, &reconstructIncidentStore{getErr: getErr})
	return &Server{recon: recon}
}

func TestReconstructHandlersClassifyStorageFailureAsServerError(t *testing.T) {
	tests := []struct {
		name       string
		getErr     error
		wantStatus int
	}{
		{
			name:       "not found",
			getErr:     fmt.Errorf("store get: %w", storage.ErrNotFound),
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "storage failure",
			getErr:     errors.New("database unavailable"),
			wantStatus: http.StatusInternalServerError,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			srv := newReconstructTestServer(test.getErr)

			rec := httptest.NewRecorder()
			body := strings.NewReader(`{"incident_id":"inc-1","mode":"fast"}`)
			srv.Reconstruct(rec, httptest.NewRequest(http.MethodPost, "/reconstruct", body))
			if rec.Code != test.wantStatus {
				t.Errorf("Reconstruct status = %d, want %d: %s", rec.Code, test.wantStatus, rec.Body.String())
			}

			req := httptest.NewRequest(http.MethodGet, "/incidents/inc-1/reconstruct", nil)
			routeCtx := chi.NewRouteContext()
			routeCtx.URLParams.Add("incident_id", "inc-1")
			req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, routeCtx))
			rec = httptest.NewRecorder()
			srv.ReconstructIncident(rec, req)
			if rec.Code != test.wantStatus {
				t.Errorf("ReconstructIncident status = %d, want %d: %s", rec.Code, test.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestGraphDepthValidatesInclusiveRange(t *testing.T) {
	tests := []struct {
		query string
		want  int
		ok    bool
	}{
		{query: "", want: 3, ok: true},
		{query: "?depth=1", want: 1, ok: true},
		{query: fmt.Sprintf("?depth=%d", maxGraphDepth), want: maxGraphDepth, ok: true},
		{query: "?depth=0"},
		{query: "?depth=-1"},
		{query: fmt.Sprintf("?depth=%d", maxGraphDepth+1)},
		{query: "?depth=invalid"},
	}
	for _, test := range tests {
		req := httptest.NewRequest(http.MethodGet, "/graphs/service"+test.query, nil)
		got, err := graphDepth(req)
		if test.ok {
			if err != nil || got != test.want {
				t.Errorf("query %q: depth=%d err=%v, want %d", test.query, got, err, test.want)
			}
		} else if err == nil {
			t.Errorf("query %q: expected validation error, got depth %d", test.query, got)
		}
	}
}

func TestIngestEventClassifiesStorageFailuresAsServerErrors(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "cortex.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	eventProcessor := processor.NewEventProcessor(stor.Events(), stor.Topology(), stor.Graph())
	if err := stor.Close(); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(models.Event{
		ID: "evt-storage", Timestamp: time.Now(), Service: "api",
		Kind: models.EventKindLog, Provenance: "loza",
	})
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	(&Server{processor: eventProcessor}).IngestEvent(
		rec,
		httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(body)),
	)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected storage failure to return 500, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestIngestBatchClassifiesValidationFailuresAsClientErrors(t *testing.T) {
	rec := httptest.NewRecorder()
	(&Server{processor: processor.NewEventProcessor(nil, nil, nil)}).IngestBatch(
		rec,
		httptest.NewRequest(http.MethodPost, "/events/batch", strings.NewReader(`{"events":[{}]}`)),
	)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected validation failure to return 400, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestIngestEndpointsAcceptExternalLinksWithRealDuckDB(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "ingest-links.duckdb")
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	if err := stor.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	srv := &Server{
		processor: processor.NewEventProcessor(stor.Events(), stor.Topology(), stor.Graph()),
	}
	now := time.Now().UTC().Truncate(time.Microsecond)

	// 1. IngestEvent with external link returns 202 Accepted.
	singleBody, err := json.Marshal(models.Event{
		ID:         "http-evt-1",
		Timestamp:  now,
		Kind:       models.EventKindLog,
		Service:    "checkout",
		Provenance: "loza",
		Links:      []*models.EventLink{{Type: string(models.EdgeTypeDependsOn), Target: "external-target-1"}},
	})
	if err != nil {
		t.Fatalf("marshal single event: %v", err)
	}
	rec1 := httptest.NewRecorder()
	srv.IngestEvent(rec1, httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(singleBody)))
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("IngestEvent status = %d, want 202: %s", rec1.Code, rec1.Body.String())
	}

	// 2. IngestBatch with external link returns 202 Accepted.
	batchBody, err := json.Marshal(map[string]any{
		"events": []models.Event{{
			ID:         "http-evt-2",
			Timestamp:  now.Add(time.Second),
			Kind:       models.EventKindLog,
			Service:    "checkout",
			Provenance: "loza",
			Links:      []*models.EventLink{{Type: string(models.EdgeTypeDependsOn), Target: "external-target-2"}},
		}},
	})
	if err != nil {
		t.Fatalf("marshal batch: %v", err)
	}
	rec2 := httptest.NewRecorder()
	srv.IngestBatch(rec2, httptest.NewRequest(http.MethodPost, "/events/batch", bytes.NewReader(batchBody)))
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("IngestBatch status = %d, want 202: %s", rec2.Code, rec2.Body.String())
	}

	// 3. IngestJSONL with external link returns 202 Accepted.
	jsonlBody := `{"id":"http-evt-3","timestamp":"2026-01-01T00:00:02Z","kind":"log","service":"checkout","provenance":"jsonl","links":[{"type":"depends_on","target":"external-target-3"}]}` + "\n"
	rec3 := httptest.NewRecorder()
	srv.IngestJSONL(rec3, httptest.NewRequest(http.MethodPost, "/events/jsonl", strings.NewReader(jsonlBody)))
	if rec3.Code != http.StatusAccepted {
		t.Fatalf("IngestJSONL status = %d, want 202: %s", rec3.Code, rec3.Body.String())
	}
}

type graphQLSignatureStore struct {
	signatures map[string]*models.IncidentSignature
	getErr     error
}

func (*graphQLSignatureStore) Save(context.Context, *models.IncidentSignature) error { return nil }
func (s *graphQLSignatureStore) Get(_ context.Context, id string) (*models.IncidentSignature, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	signature := s.signatures[id]
	if signature == nil {
		return nil, storage.ErrNotFound
	}
	return signature, nil
}
func (s *graphQLSignatureStore) List(context.Context, int) ([]*models.IncidentSignature, error) {
	result := make([]*models.IncidentSignature, 0, len(s.signatures))
	for _, signature := range s.signatures {
		result = append(result, signature)
	}
	return result, nil
}
func (*graphQLSignatureStore) FindSimilar(context.Context, *models.IncidentSignature, int) ([]*models.SimilarIncident, error) {
	return nil, nil
}
func (*graphQLSignatureStore) FindByBehavioralHash(context.Context, string) ([]*models.IncidentSignature, error) {
	return nil, nil
}
func (*graphQLSignatureStore) UpdateDecay(context.Context, string, float64) error { return nil }
func (*graphQLSignatureStore) ArchiveStale(context.Context, float64) (int, error) {
	return 0, nil
}
func (*graphQLSignatureStore) UpdateLastMatched(context.Context, string) error { return nil }

func testGraphQLServer(t *testing.T) *GraphQLServer {
	t.Helper()
	server := &GraphQLServer{
		signatures: &graphQLSignatureStore{signatures: map[string]*models.IncidentSignature{
			"sig-1": {SignatureID: "sig-1", Shape: "first"},
			"sig-2": {SignatureID: "sig-2", Shape: "second"},
		}},
	}
	if err := server.initSchema(); err != nil {
		t.Fatal(err)
	}
	return server
}

func TestGraphQLExecutesNamedOperationAliasesAndSelectionSets(t *testing.T) {
	result := testGraphQLServer(t).executeQuery(
		context.Background(),
		`query First { ignored: signature(id: "sig-1") { signature_id shape } }
		 query Second { chosen: signature(id: "sig-2") { shape } }`,
		nil,
		"Second",
	)
	if len(result.Errors) != 0 {
		t.Fatalf("unexpected GraphQL errors: %+v", result.Errors)
	}
	data, ok := result.Data.(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected GraphQL data: %#v", result.Data)
	}
	chosen, ok := data["chosen"].(map[string]interface{})
	if !ok || chosen["shape"] != "second" {
		t.Fatalf("unexpected aliased selection: %#v", data)
	}
	if _, exists := chosen["signature_id"]; exists {
		t.Fatalf("executor returned an unrequested field: %#v", chosen)
	}
	if _, exists := data["ignored"]; exists {
		t.Fatalf("executor ran an unselected operation: %#v", data)
	}
}

func TestGraphQLDoesNotDispatchFromStringArguments(t *testing.T) {
	result := testGraphQLServer(t).executeQuery(
		context.Background(),
		`query { signature(id: "ingestEvent") { shape } }`,
		nil,
		"",
	)
	if len(result.Errors) == 0 || !strings.Contains(result.Errors[0].Message, "not found") {
		t.Fatalf("expected signature lookup error, got %+v", result.Errors)
	}
}

func TestGraphQLDoesNotExposeResolverErrors(t *testing.T) {
	server := testGraphQLServer(t)
	server.signatures.(*graphQLSignatureStore).getErr = errors.New("duckdb /srv/private/cortex.duckdb is locked")
	result := server.executeQuery(
		context.Background(),
		`query { signature(id: "sig-1") { shape } }`,
		nil,
		"",
	)
	if len(result.Errors) != 1 || result.Errors[0].Message != "internal error" {
		t.Fatalf("expected stable internal error, got %+v", result.Errors)
	}
	if strings.Contains(result.Errors[0].Message, "duckdb") || strings.Contains(result.Errors[0].Message, "private") {
		t.Fatalf("GraphQL exposed resolver details: %+v", result.Errors)
	}
}

func TestGraphQLRejectsReaderIngestMutations(t *testing.T) {
	ctx := middleware.WithAuthResult(context.Background(), &middleware.AuthResult{
		Authorized: true,
		Role:       "reader",
	})
	result := testGraphQLServer(t).executeQuery(
		ctx,
		`mutation { ingestEvent(event: {id: "evt", timestamp: "2026-01-01T12:00:00Z", service: "api", kind: "log"}) { status } }`,
		nil,
		"",
	)
	if len(result.Errors) == 0 || !strings.Contains(result.Errors[0].Message, "writer role required") {
		t.Fatalf("expected writer authorization error, got %+v", result.Errors)
	}
}

// remediationIncidentStore and remediationMatcher are focused fakes that record
// which signature the suggestion path scopes its similar-search to.
type remediationIncidentStore struct {
	incidents map[string]*models.Incident
}

func (*remediationIncidentStore) Save(context.Context, *models.Incident) error { return nil }
func (s *remediationIncidentStore) Get(_ context.Context, id string) (*models.Incident, error) {
	incident := s.incidents[id]
	if incident == nil {
		return nil, storage.ErrNotFound
	}
	return incident, nil
}
func (*remediationIncidentStore) GetBySignature(context.Context, string) (*models.Incident, error) {
	return nil, storage.ErrNotFound
}
func (*remediationIncidentStore) List(context.Context, int, int) ([]*models.Incident, error) {
	return nil, nil
}
func (*remediationIncidentStore) ListFiltered(context.Context, storage.IncidentFilter) ([]*models.Incident, int, error) {
	return nil, 0, nil
}

type remediationMatcher struct {
	queriedSignatures []string
	similar           map[string][]*models.SimilarIncident
}

func (*remediationMatcher) Score(*models.IncidentSignature, *models.IncidentSignature) (float64, error) {
	return 0, nil
}
func (*remediationMatcher) TopK(*models.IncidentSignature, []*models.IncidentSignature, int) ([]matcher.Match, error) {
	return nil, nil
}
func (*remediationMatcher) ExtractSignature(context.Context, *models.IncidentContext) (*models.IncidentSignature, error) {
	return nil, nil
}
func (m *remediationMatcher) FindSimilar(_ context.Context, sig *models.IncidentSignature, _ int) ([]*models.SimilarIncident, error) {
	m.queriedSignatures = append(m.queriedSignatures, sig.SignatureID)
	return m.similar[sig.SignatureID], nil
}
func (*remediationMatcher) RegisterSignature(context.Context, *models.IncidentSignature) error {
	return nil
}
func (*remediationMatcher) UpdateSignature(context.Context, string, *models.SignatureUpdate) error {
	return nil
}

func newRemediationTestServer(t *testing.T) (*GraphQLServer, *remediationMatcher) {
	t.Helper()
	signatures := &graphQLSignatureStore{signatures: map[string]*models.IncidentSignature{
		"sig-1": {
			SignatureID: "sig-1", Shape: "first",
			Symptoms:    []models.SymptomType{models.SymptomTypeLatencySpike},
			Remediation: []string{"restart-cache"},
		},
		"sig-2": {
			SignatureID: "sig-2", Shape: "second",
			Symptoms:    []models.SymptomType{models.SymptomTypeErrorRate},
			Remediation: []string{"rollback-deploy"},
		},
	}}
	match := &remediationMatcher{similar: map[string][]*models.SimilarIncident{
		"sig-1": {{IncidentID: "sig-2", Similarity: 0.9, Resolution: "rollback-deploy"}},
		"sig-2": {{IncidentID: "sig-1", Similarity: 0.7, Resolution: "restart-cache"}},
	}}
	server := &GraphQLServer{
		incidents: &remediationIncidentStore{incidents: map[string]*models.Incident{
			"inc-1": {ID: "inc-1", SignatureID: "sig-1", Status: "active", Severity: "high", PrimaryService: "api"},
			"inc-2": {ID: "inc-2", SignatureID: "sig-2", Status: "active", Severity: "high", PrimaryService: "api"},
		}},
		signatures: signatures,
		match:      match,
	}
	if err := server.initSchema(); err != nil {
		t.Fatal(err)
	}
	return server, match
}

func TestRemediationSuggestionsScopeSearchToIncidentSignature(t *testing.T) {
	server, match := newRemediationTestServer(t)

	suggestions, err := server.handleRemediationSuggestions(context.Background(), map[string]interface{}{
		"incidentId": "inc-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	// The similar-search must use only the queried incident's signature, never a
	// global signature listing.
	if len(match.queriedSignatures) != 1 || match.queriedSignatures[0] != "sig-1" {
		t.Fatalf("FindSimilar scoped to %v, want [sig-1]", match.queriedSignatures)
	}

	got, ok := suggestions.([]map[string]interface{})
	if !ok || len(got) != 1 {
		t.Fatalf("unexpected suggestions: %#v", suggestions)
	}
	if action := got[0]["action"]; action != "rollback-deploy" {
		t.Fatalf("action = %v, want the matched signature's remediation %q (not a symptom)", action, "rollback-deploy")
	}
	sig, ok := got[0]["signature"].(*models.IncidentSignature)
	if !ok || sig.SignatureID != "sig-1" {
		t.Fatalf("suggestion signature = %#v, want sig-1", got[0]["signature"])
	}
}

func TestRemediationSuggestionsAreIncidentSpecific(t *testing.T) {
	server, _ := newRemediationTestServer(t)

	first, err := server.handleRemediationSuggestions(context.Background(), map[string]interface{}{"incidentId": "inc-1"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := server.handleRemediationSuggestions(context.Background(), map[string]interface{}{"incidentId": "inc-2"})
	if err != nil {
		t.Fatal(err)
	}
	firstAction := first.([]map[string]interface{})[0]["action"]
	secondAction := second.([]map[string]interface{})[0]["action"]
	if firstAction == secondAction {
		t.Fatalf("distinct incidents returned identical action %q", firstAction)
	}
	if firstAction != "rollback-deploy" || secondAction != "restart-cache" {
		t.Fatalf("incident-specific actions = (%v, %v), want (rollback-deploy, restart-cache)", firstAction, secondAction)
	}
}

func TestGraphQLRemediationSuggestionsReturnIncidentSpecificAction(t *testing.T) {
	server, _ := newRemediationTestServer(t)
	result := server.executeQuery(
		context.Background(),
		`query { remediationSuggestions(incidentId: "inc-1") { action confidence signature { signature_id } } }`,
		nil,
		"",
	)
	if len(result.Errors) != 0 {
		t.Fatalf("unexpected GraphQL errors: %+v", result.Errors)
	}
	data := result.Data.(map[string]interface{})
	suggestions := data["remediationSuggestions"].([]interface{})
	if len(suggestions) != 1 {
		t.Fatalf("unexpected suggestions: %#v", suggestions)
	}
	suggestion := suggestions[0].(map[string]interface{})
	if suggestion["action"] != "rollback-deploy" {
		t.Fatalf("action = %v, want rollback-deploy", suggestion["action"])
	}
	signature := suggestion["signature"].(map[string]interface{})
	if signature["signature_id"] != "sig-1" {
		t.Fatalf("signature_id = %v, want sig-1", signature["signature_id"])
	}
}

type similarIncidentIncidentStore struct {
	incidents map[string]*models.Incident
}

func (*similarIncidentIncidentStore) Save(context.Context, *models.Incident) error { return nil }
func (s *similarIncidentIncidentStore) Get(_ context.Context, id string) (*models.Incident, error) {
	inc := s.incidents[id]
	if inc == nil {
		return nil, storage.ErrNotFound
	}
	return inc, nil
}
func (s *similarIncidentIncidentStore) GetBySignature(_ context.Context, signatureID string) (*models.Incident, error) {
	for _, inc := range s.incidents {
		if inc.SignatureID == signatureID {
			return inc, nil
		}
	}
	return nil, storage.ErrNotFound
}
func (*similarIncidentIncidentStore) List(context.Context, int, int) ([]*models.Incident, error) {
	return nil, nil
}
func (*similarIncidentIncidentStore) ListFiltered(context.Context, storage.IncidentFilter) ([]*models.Incident, int, error) {
	return nil, 0, nil
}

type similarIncidentMatcher struct {
	querySig  *models.IncidentSignature
	callCount int
	similar   []*models.SimilarIncident
}

func (*similarIncidentMatcher) Score(*models.IncidentSignature, *models.IncidentSignature) (float64, error) {
	return 0, nil
}
func (*similarIncidentMatcher) TopK(*models.IncidentSignature, []*models.IncidentSignature, int) ([]matcher.Match, error) {
	return nil, nil
}
func (*similarIncidentMatcher) ExtractSignature(context.Context, *models.IncidentContext) (*models.IncidentSignature, error) {
	return nil, nil
}
func (m *similarIncidentMatcher) FindSimilar(_ context.Context, sig *models.IncidentSignature, _ int) ([]*models.SimilarIncident, error) {
	m.callCount++
	m.querySig = sig
	return m.similar, nil
}
func (*similarIncidentMatcher) RegisterSignature(context.Context, *models.IncidentSignature) error {
	return nil
}
func (*similarIncidentMatcher) UpdateSignature(context.Context, string, *models.SignatureUpdate) error {
	return nil
}

func TestHandleSimilarIncidentsRanksBySimilarityToTarget(t *testing.T) {
	server := &GraphQLServer{
		incidents: &similarIncidentIncidentStore{incidents: map[string]*models.Incident{
			"inc-target": {ID: "inc-target", SignatureID: "sig-target"},
			"inc-low":    {ID: "inc-low", SignatureID: "sig-low"},
			"inc-high":   {ID: "inc-high", SignatureID: "sig-high"},
			"inc-mid":    {ID: "inc-mid", SignatureID: "sig-mid"},
		}},
		signatures: &graphQLSignatureStore{signatures: map[string]*models.IncidentSignature{
			"sig-target": {SignatureID: "sig-target", Shape: "target"},
			"sig-high":   {SignatureID: "sig-high"},
			"sig-mid":    {SignatureID: "sig-mid"},
			"sig-low":    {SignatureID: "sig-low"},
		}},
		// Deliberately unsorted: FindSimilar does not guarantee ranking.
		match: &similarIncidentMatcher{similar: []*models.SimilarIncident{
			{IncidentID: "sig-mid", Similarity: 0.7},
			{IncidentID: "sig-high", Similarity: 0.95},
			{IncidentID: "sig-low", Similarity: 0.55},
		}},
	}

	got, err := server.handleSimilarIncidents(context.Background(), map[string]interface{}{"incidentId": "inc-target"})
	if err != nil {
		t.Fatal(err)
	}
	result, ok := got.([]*models.Incident)
	if !ok {
		t.Fatalf("unexpected result type %T", got)
	}

	matchSvc := server.match.(*similarIncidentMatcher)
	if matchSvc.callCount != 1 {
		t.Fatalf("FindSimilar called %d times, want 1", matchSvc.callCount)
	}
	if matchSvc.querySig == nil || matchSvc.querySig.SignatureID != "sig-target" {
		t.Fatalf("FindSimilar queried with %#v, want the target incident's signature", matchSvc.querySig)
	}

	want := []string{"inc-high", "inc-mid", "inc-low"}
	if len(result) != len(want) {
		t.Fatalf("got %d incidents, want %d: %#v", len(result), len(want), result)
	}
	for i, id := range want {
		if result[i].ID != id {
			t.Errorf("result[%d] = %q, want %q", i, result[i].ID, id)
		}
	}
}

func TestHandleSimilarIncidentsWithoutSignatureReturnsEmpty(t *testing.T) {
	server := &GraphQLServer{
		incidents:  &similarIncidentIncidentStore{incidents: map[string]*models.Incident{"inc-target": {ID: "inc-target"}}},
		signatures: &graphQLSignatureStore{signatures: map[string]*models.IncidentSignature{}},
		match:      &similarIncidentMatcher{},
	}

	got, err := server.handleSimilarIncidents(context.Background(), map[string]interface{}{"incidentId": "inc-target"})
	if err != nil {
		t.Fatal(err)
	}
	result, ok := got.([]*models.Incident)
	if !ok || len(result) != 0 {
		t.Fatalf("expected empty incident list, got %#v", got)
	}
	if calls := server.match.(*similarIncidentMatcher).callCount; calls != 0 {
		t.Fatalf("FindSimilar called %d times, want 0", calls)
	}
}

func readinessCorrelationState(t *testing.T, srv *Server) string {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Readyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var payload struct {
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode readyz response: %v (%s)", err, rec.Body.String())
	}
	return payload.Checks["correlation_analyzer"]
}

func TestReadyzReportsAnalyzerNotConfigured(t *testing.T) {
	srv := &Server{config: &config.Config{}, ready: true}
	if got := readinessCorrelationState(t, srv); got != "not configured" {
		t.Fatalf("correlation_analyzer = %q, want %q", got, "not configured")
	}
}

func TestStartAnalyzerRunsWithManagedContextAndReportsState(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "cortex.duckdb")
	cfg.Correlation.Enabled = true
	cfg.Correlation.AnalysisInterval = time.Minute
	cfg.Correlation.CoOccurrenceWindow = 5 * time.Minute
	cfg.Correlation.DeploymentAdjacencyWindow = 30 * time.Minute
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stor.Close()

	srv := NewServer(cfg, stor)
	if got := readinessCorrelationState(t, srv); got != "stopped" {
		t.Fatalf("correlation_analyzer before start = %q, want %q", got, "stopped")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := srv.StartAnalyzer(ctx)

	deadline := time.Now().Add(time.Second)
	for srv.analyzer.State() != "running" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := readinessCorrelationState(t, srv); got != "running" {
		t.Fatalf("correlation_analyzer while running = %q, want %q", got, "running")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("analyzer did not stop after context cancellation")
	}
	if got := readinessCorrelationState(t, srv); got != "stopped" {
		t.Fatalf("correlation_analyzer after stop = %q, want %q", got, "stopped")
	}
}

func TestStartAnalyzerDisabledReturnsClosedDone(t *testing.T) {
	cfg, err := config.Default()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "cortex.duckdb")
	cfg.Correlation.Enabled = false
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer stor.Close()

	srv := NewServer(cfg, stor)
	done := srv.StartAnalyzer(context.Background())
	select {
	case <-done:
	default:
		t.Fatal("expected already-closed done channel for disabled analyzer")
	}
	if got := readinessCorrelationState(t, srv); got != "disabled" {
		t.Fatalf("correlation_analyzer = %q, want %q", got, "disabled")
	}
}

func newTestCortexServer(t *testing.T, mutateCfg func(*config.Config)) (*Server, storage.Storage) {
	t.Helper()
	cfg, err := config.Default()
	if err != nil {
		t.Fatalf("Default: %v", err)
	}
	cfg.Storage.DuckDB.Path = filepath.Join(t.TempDir(), "cortex.duckdb")
	if mutateCfg != nil {
		mutateCfg(cfg)
	}
	stor, err := storage.NewStorage(cfg)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	t.Cleanup(func() { _ = stor.Close() })
	srv := NewServer(cfg, stor)
	t.Cleanup(srv.Stop)
	return srv, stor
}

func TestRouterCORSPreflightAndOriginPolicy(t *testing.T) {
	srv, _ := newTestCortexServer(t, func(cfg *config.Config) {
		cfg.Server.AllowedOrigins = []string{"https://lozana.example.com", "*"}
		cfg.Authentication.Enabled = true
		cfg.Authentication.APIKeys = []config.APIKey{
			{Key: "reader-key", Name: "reader", Role: "reader"},
		}
	})
	router := srv.Router()

	t.Run("preflight allowed origin bypasses auth and returns 200", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodOptions, "/incidents?limit=20", nil)
		req.Header.Set("Origin", "https://lozana.example.com")
		req.Header.Set("Access-Control-Request-Method", "GET")
		req.Header.Set("Access-Control-Request-Headers", "Authorization, Content-Type, X-Request-Id")
		rec := httptest.NewRecorder()

		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("preflight status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://lozana.example.com" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want exact origin", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, "GET") || !strings.Contains(got, "POST") || !strings.Contains(got, "OPTIONS") {
			t.Fatalf("Access-Control-Allow-Methods = %q, want GET, POST, OPTIONS", got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Headers"); !strings.Contains(got, "Authorization") || !strings.Contains(got, "Content-Type") || !strings.Contains(got, "X-Request-Id") {
			t.Fatalf("Access-Control-Allow-Headers = %q, want Authorization, Content-Type, X-Request-Id", got)
		}
	})

	t.Run("loopback origins rejected when dev_allow_localhost_origins is false", func(t *testing.T) {
		for _, loopbackOrigin := range []string{
			"http://localhost",
			"http://localhost:5173",
			"http://127.0.0.1:9999",
			"http://[::1]:3000",
		} {
			req := httptest.NewRequest(http.MethodGet, "/incidents?limit=20", nil)
			req.Header.Set("Origin", loopbackOrigin)
			req.Header.Set("Authorization", "Bearer reader-key")
			rec := httptest.NewRecorder()

			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("origin %q: status = %d, want 403: %s", loopbackOrigin, rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("origin %q: unexpected Access-Control-Allow-Origin = %q", loopbackOrigin, got)
			}
		}
	})

	t.Run("development loopback origin allowed when dev_allow_localhost_origins is true", func(t *testing.T) {
		devSrv, _ := newTestCortexServer(t, func(cfg *config.Config) {
			cfg.Server.AllowedOrigins = []string{"https://lozana.example.com", "*"}
			cfg.Server.DevAllowLocalhostOrigins = true
			cfg.Authentication.Enabled = true
			cfg.Authentication.APIKeys = []config.APIKey{
				{Key: "reader-key", Name: "reader", Role: "reader"},
			}
		})
		devRouter := devSrv.Router()

		req := httptest.NewRequest(http.MethodGet, "/incidents?limit=20", nil)
		req.Header.Set("Origin", "http://localhost:5173")
		req.Header.Set("Authorization", "Bearer reader-key")
		rec := httptest.NewRecorder()

		devRouter.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want http://localhost:5173", got)
		}
	})

	t.Run("explicitly listed loopback origin allowed when dev_allow_localhost_origins is false", func(t *testing.T) {
		explicitSrv, _ := newTestCortexServer(t, func(cfg *config.Config) {
			cfg.Server.AllowedOrigins = []string{"http://localhost:5173"}
			cfg.Server.DevAllowLocalhostOrigins = false
			cfg.Authentication.Enabled = true
			cfg.Authentication.APIKeys = []config.APIKey{
				{Key: "reader-key", Name: "reader", Role: "reader"},
			}
		})
		explicitRouter := explicitSrv.Router()

		req := httptest.NewRequest(http.MethodGet, "/incidents?limit=20", nil)
		req.Header.Set("Origin", "http://localhost:5173")
		req.Header.Set("Authorization", "Bearer reader-key")
		rec := httptest.NewRecorder()

		explicitRouter.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:5173" {
			t.Fatalf("Access-Control-Allow-Origin = %q, want http://localhost:5173", got)
		}
	})

	t.Run("untrusted origin rejected even if wildcard in config", func(t *testing.T) {
		for _, badOrigin := range []string{
			"https://evil.example.com",
			"http://localhost:80@evil.com",
			"http://localhost:evil.com",
		} {
			req := httptest.NewRequest(http.MethodOptions, "/incidents", nil)
			req.Header.Set("Origin", badOrigin)
			rec := httptest.NewRecorder()

			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusForbidden {
				t.Fatalf("origin %q: status = %d, want 403", badOrigin, rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("origin %q: unexpected Access-Control-Allow-Origin = %q", badOrigin, got)
			}
		}
	})
}

func TestRouterListIncidents(t *testing.T) {
	srv, stor := newTestCortexServer(t, nil)
	router := srv.Router()

	t.Run("empty store returns non-null incidents array", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/incidents?limit=20", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"incidents":[]`) {
			t.Fatalf("expected non-null empty incidents array, got: %s", rec.Body.String())
		}
	})

	ctx := context.Background()
	now := time.Now().UTC()
	for i := range 3 {
		err := stor.Incidents().Save(ctx, &models.Incident{
			ID:               fmt.Sprintf("inc-%03d", i+1),
			Timestamp:        now.Add(time.Duration(i) * time.Minute),
			Status:           "active",
			Severity:         "high",
			PrimaryService:   "checkout",
			AffectedServices: []string{"checkout", "payments"},
		})
		if err != nil {
			t.Fatalf("seed incident: %v", err)
		}
	}

	t.Run("clamps limit and returns seeded incidents", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/incidents?limit=0", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var payload struct {
			Incidents []models.Incident `json:"incidents"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(payload.Incidents) != 1 {
			t.Fatalf("len(incidents) = %d, want 1 (clamped from 0)", len(payload.Incidents))
		}

		req = httptest.NewRequest(http.MethodGet, "/incidents?limit=500", nil)
		rec = httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(payload.Incidents) != 3 {
			t.Fatalf("len(incidents) = %d, want 3", len(payload.Incidents))
		}
	})

	t.Run("invalid limit returns 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/incidents?limit=notanumber", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})
}

func TestRouterEmptyGraphSerializesEmptyArrays(t *testing.T) {
	srv, stor := newTestCortexServer(t, nil)
	ctx := context.Background()

	if err := stor.Graph().SaveNode(ctx, &models.Node{
		ID:        "isolated-svc",
		Type:      models.NodeTypeService,
		Label:     "isolated-svc",
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveNode service: %v", err)
	}
	if err := stor.Graph().SaveNode(ctx, &models.Node{
		ID:        "inc-isolated",
		Type:      models.NodeTypeIncident,
		Label:     "inc-isolated",
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveNode incident: %v", err)
	}

	router := srv.Router()

	for _, path := range []string{"/graph/service/isolated-svc?depth=2", "/graph/incident/inc-isolated?depth=2"} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200: %s", path, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if !strings.Contains(body, `"edges":[]`) {
			t.Fatalf("%s expected non-null empty edges array, got: %s", path, body)
		}
		if strings.Contains(body, `"nodes":null`) {
			t.Fatalf("%s returned null nodes: %s", path, body)
		}
	}
}

func TestRouterFeedbackEndpointsAcceptLozanaAndCanonicalPayloads(t *testing.T) {
	srv, stor := newTestCortexServer(t, nil)
	ctx := context.Background()
	if err := stor.Incidents().Save(ctx, &models.Incident{
		ID: "inc-fb-1", Timestamp: time.Now().UTC(), Status: "active", Severity: "high", PrimaryService: "api",
	}); err != nil {
		t.Fatalf("seed incident: %v", err)
	}

	router := srv.Router()

	t.Run("POST /feedback/remediation accepts Lozana helpful and unhelpful votes", func(t *testing.T) {
		for _, tc := range []struct {
			vote     string
			wantCode int
		}{
			{vote: "helpful", wantCode: 200},
			{vote: "unhelpful", wantCode: 500},
		} {
			body := fmt.Sprintf(`{"remediation_id":"inc-fb-1-action-0","incident_id":"inc-fb-1","vote":%q,"comment":"operator vote"}`, tc.vote)
			req := httptest.NewRequest(http.MethodPost, "/feedback/remediation", strings.NewReader(body))
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("vote=%q status = %d, want 200: %s", tc.vote, rec.Code, rec.Body.String())
			}
			var resp struct {
				Status  string `json:"status"`
				Success bool   `json:"success"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if resp.Status != "recorded" || !resp.Success {
				t.Fatalf("unexpected response: %+v", resp)
			}
		}

		fbs, err := stor.Feedback().GetByRemediation(ctx, "inc-fb-1-action-0")
		if err != nil {
			t.Fatalf("GetByRemediation: %v", err)
		}
		if len(fbs) != 2 {
			t.Fatalf("len(feedback) = %d, want 2", len(fbs))
		}
		if fbs[0].OutcomeCode != 200 || fbs[1].OutcomeCode != 500 {
			t.Fatalf("outcome codes = [%d, %d], want [200, 500]", fbs[0].OutcomeCode, fbs[1].OutcomeCode)
		}
	})

	t.Run("POST /feedback/remediation rejects invalid vote with 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/feedback/remediation", strings.NewReader(`{"remediation_id":"rem-1","incident_id":"inc-fb-1","vote":"maybe"}`))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("POST /feedback/incident accepts Lozana accuracy payload without remediation_id", func(t *testing.T) {
		body := `{"incident_id":"inc-fb-1","accurate":false,"actual_root_cause":"redis timeout","notes":"wrong culprit"}`
		req := httptest.NewRequest(http.MethodPost, "/feedback/incident", strings.NewReader(body))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Status  string `json:"status"`
			Success bool   `json:"success"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.Status != "recorded" || !resp.Success {
			t.Fatalf("unexpected response: %+v", resp)
		}
	})

	t.Run("POST /feedback/incident rejects invalid outcome_code and missing incident_id with 400", func(t *testing.T) {
		for _, body := range []string{
			`{"incident_id":"","accurate":true}`,
			`{"incident_id":"inc-fb-1","outcome_code":999}`,
		} {
			req := httptest.NewRequest(http.MethodPost, "/feedback/incident", strings.NewReader(body))
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body=%s status = %d, want 400: %s", body, rec.Code, rec.Body.String())
			}
		}
	})
}
