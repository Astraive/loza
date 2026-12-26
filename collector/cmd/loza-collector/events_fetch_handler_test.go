package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	duckdbsink "github.com/astraive/loza/collector/internal/sinks/duckdb"
	publichttp "github.com/astraive/loza/collector/server/http"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
	transportcontracts "github.com/astraive/loza/spec/transport/contracts"
	_ "github.com/marcboeker/go-duckdb"
)

func newTestEventsFetchState(t *testing.T, storeRaw bool, encryptKey string) (*collectorState, collectorevent.Sink) {
	t.Helper()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	cfg := testCollectorConfig()
	cfg.duckDBTable = "events"
	cfg.duckDBRawColumn = "raw"
	cfg.duckDBStoreRaw = storeRaw
	cfg.storageEncryptionKey = encryptKey
	cfg.duckDBSchema = map[string]string{
		"event_id":    "event_id",
		"timestamp":   "timestamp",
		"event_name":  "event",
		"level":       "level",
		"status_code": "status_code",
		"outcome":     "outcome",
		"service":     "service",
		"user_id":     "user_id",
		"trace_id":    "trace_id",
		"span_id":     "span_id",
		"request_id":  "request_id",
		"duration_ms": "duration_ms",
		"http_method": "method",
		"http_path":   "path",
		"http_status": "http.status_code",
		"error_type":  "error.type",
		"error_stack": "error.stack",
		"incident_id": "incident_id",
		"region":      "deployment.region",
		"host":        "http.host",
	}
	cfg.duckDBColumnTypes = map[string]string{
		"status_code":      "INTEGER",
		"http.status_code": "INTEGER",
		"duration_ms":      "DOUBLE",
		"timestamp":        "TIMESTAMP",
	}
	cfg = withOwnershipProjections(cfg)

	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}

	sink, err := duckdbsink.New(buildDuckDBSinkConfig(db, cfg, cfg.duckDBTable, cfg.duckDBRawColumn, cfg.duckDBStoreRaw))
	if err != nil {
		t.Fatalf("create duckdb sink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close(context.Background()) })

	conn := &database.SQL{
		DB: db,
		Info: database.Metadata{
			Name:    "primary",
			Backend: "duckdb",
			Table:   cfg.duckDBTable,
			Enabled: true,
			Primary: true,
		},
	}

	state := &collectorState{
		cfg:             cfg,
		queryDB:         db,
		queryConnection: conn,
		ingestSink:      sink,
	}
	return state, sink
}

func writeTestEvents(t *testing.T, sink collectorevent.Sink, events ...map[string]any) {
	t.Helper()
	for _, ev := range events {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		if err := sink.WriteEvent(context.Background(), raw, nil); err != nil {
			t.Fatalf("write event: %v", err)
		}
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatalf("flush sink: %v", err)
	}
}

func postEventsFetch(
	t *testing.T,
	state *collectorState,
	reqBody any,
	scope *publichttp.AuthorizedCollector,
) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(reqBody)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, transportcontracts.CollectorEventsFetchPathV1, bytes.NewReader(raw))
	if scope != nil {
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), scope.Name, scope.Environment))
	}
	rec := httptest.NewRecorder()
	state.HandleEventsFetch(rec, req)
	return rec
}

func sampleWideEvent(id, ts, collector, env, service, eventName, traceID, incidentID, outcome, level string, durationMs int) map[string]any {
	return map[string]any{
		"schema_version": "v1",
		"event_version":  "v1",
		"version":        "1",
		"kind":           "event",
		"id":             id,
		"event_id":       id,
		"timestamp":      ts,
		"collector":      collector,
		"environment":    env,
		"service":        service,
		"event":          eventName,
		"trace_id":       traceID,
		"incident_id":    incidentID,
		"outcome":        outcome,
		"level":          level,
		"duration_ms":    durationMs,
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
		"deployment": map[string]any{
			"region": "us-east-1",
		},
		"attrs": map[string]any{
			"cart_items": 3,
			"currency":   "USD",
		},
		"error": map[string]any{
			"type":    "UpstreamTimeoutError",
			"message": "payment gateway timed out",
			"code":    "GATEWAY_TIMEOUT",
			"stack":   "at chargeCard (checkout.go:42)",
		},
		"checkpoints": []map[string]any{
			{"name": "cart.validated", "at_ms": 12},
		},
		"processes": []map[string]any{
			{"name": "stripe.charge", "duration_ms": 120, "outcome": "error", "status_code": 502},
		},
	}
}

func TestHandleEventsFetch_PlaintextAndEncryptedStoreRawPreservesWideEventFields(t *testing.T) {
	modes := []struct {
		name       string
		encryptKey string
	}{
		{name: "plaintext", encryptKey: ""},
		{name: "encrypted", encryptKey: "0123456789abcdef0123456789abcdef"},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			state, sink := newTestEventsFetchState(t, true, mode.encryptKey)
			writeTestEvents(t, sink,
				sampleWideEvent("evt-1", "2026-01-01T00:00:01Z", "orders", "prod", "checkout", "checkout.request", "tr-1", "inc-1", "error", "error", 150),
				sampleWideEvent("evt-2", "2026-01-01T00:00:01Z", "orders", "prod", "checkout", "checkout.retry", "tr-1", "inc-1", "success", "info", 45),
				sampleWideEvent("evt-3", "2026-01-01T00:00:02Z", "orders", "prod", "billing", "invoice.created", "tr-2", "inc-2", "success", "info", 20),
				// Other tenant and other environment rows that must never leak.
				sampleWideEvent("evt-other-tenant", "2026-01-01T00:00:01Z", "payments", "prod", "checkout", "checkout.request", "tr-1", "inc-1", "error", "error", 10),
				sampleWideEvent("evt-other-env", "2026-01-01T00:00:01Z", "orders", "staging", "checkout", "checkout.request", "tr-1", "inc-1", "error", "error", 10),
			)

			scope := &publichttp.AuthorizedCollector{Name: "orders", Environment: "prod"}

			// Page 1: cursor catch-up with limit=1
			rec1 := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{
				Order: transportcontracts.CollectorEventsOrderAsc,
				Limit: 1,
			}, scope)
			if rec1.Code != http.StatusOK {
				t.Fatalf("page 1 status = %d, body = %s", rec1.Code, rec1.Body.String())
			}
			var page1 transportcontracts.CollectorEventsFetchResponse
			if err := json.Unmarshal(rec1.Body.Bytes(), &page1); err != nil {
				t.Fatalf("decode page 1: %v", err)
			}
			if err := page1.Validate(); err != nil {
				t.Fatalf("page 1 contract invalid: %v", err)
			}
			if page1.StorageMode != transportcontracts.CollectorEventsStorageModeRaw {
				t.Fatalf("storage_mode = %q, want %q", page1.StorageMode, transportcontracts.CollectorEventsStorageModeRaw)
			}
			if !page1.HasMore || len(page1.Events) != 1 || page1.Events[0]["event_id"] != "evt-1" {
				t.Fatalf("unexpected page 1: has_more=%v count=%d events=%#v", page1.HasMore, len(page1.Events), page1.Events)
			}

			// Verify full wide-event fields survived.
			ev := page1.Events[0]
			if attrs, ok := ev["attrs"].(map[string]any); !ok || attrs["currency"] != "USD" {
				t.Fatalf("attrs did not survive: %#v", ev["attrs"])
			}
			if errObj, ok := ev["error"].(map[string]any); !ok || errObj["code"] != "GATEWAY_TIMEOUT" {
				t.Fatalf("error did not survive: %#v", ev["error"])
			}
			if httpObj, ok := ev["http"].(map[string]any); !ok || httpObj["route"] != "/api/checkout" {
				t.Fatalf("http did not survive: %#v", ev["http"])
			}
			if cps, ok := ev["checkpoints"].([]any); !ok || len(cps) != 1 {
				t.Fatalf("checkpoints did not survive: %#v", ev["checkpoints"])
			}
			if procs, ok := ev["processes"].([]any); !ok || len(procs) != 1 {
				t.Fatalf("processes did not survive: %#v", ev["processes"])
			}

			// Page 2: same timestamp tie-breaking using next_cursor (evt-1 -> evt-2, evt-3)
			rec2 := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{
				After: page1.NextCursor,
				Order: transportcontracts.CollectorEventsOrderAsc,
				Limit: 10,
			}, scope)
			if rec2.Code != http.StatusOK {
				t.Fatalf("page 2 status = %d, body = %s", rec2.Code, rec2.Body.String())
			}
			var page2 transportcontracts.CollectorEventsFetchResponse
			if err := json.Unmarshal(rec2.Body.Bytes(), &page2); err != nil {
				t.Fatalf("decode page 2: %v", err)
			}
			if page2.HasMore || len(page2.Events) != 2 {
				t.Fatalf("unexpected page 2: has_more=%v count=%d", page2.HasMore, len(page2.Events))
			}
			if page2.Events[0]["event_id"] != "evt-2" || page2.Events[1]["event_id"] != "evt-3" {
				t.Fatalf("unexpected page 2 order: %v, %v", page2.Events[0]["event_id"], page2.Events[1]["event_id"])
			}

			// Filtered lookups: trace_id, incident_id, event_id, service + time bounds, outcome, level, event
			recTrace := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{
				TraceID: "tr-1",
				Limit:   1,
				Offset:  1,
			}, scope)
			if recTrace.Code != http.StatusOK {
				t.Fatalf("trace lookup status = %d, body = %s", recTrace.Code, recTrace.Body.String())
			}
			var traceResp transportcontracts.CollectorEventsFetchResponse
			if err := json.Unmarshal(recTrace.Body.Bytes(), &traceResp); err != nil {
				t.Fatalf("decode trace resp: %v", err)
			}
			if len(traceResp.Events) != 1 || traceResp.Events[0]["event_id"] != "evt-2" {
				t.Fatalf("unexpected trace page: %#v", traceResp.Events)
			}

			recSvc := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{
				Service: "billing",
				From:    "2026-01-01T00:00:02Z",
				To:      "2026-01-01T00:00:03Z",
			}, scope)
			if recSvc.Code != http.StatusOK {
				t.Fatalf("service lookup status = %d, body = %s", recSvc.Code, recSvc.Body.String())
			}
			var svcResp transportcontracts.CollectorEventsFetchResponse
			if err := json.Unmarshal(recSvc.Body.Bytes(), &svcResp); err != nil {
				t.Fatalf("decode service resp: %v", err)
			}
			if len(svcResp.Events) != 1 || svcResp.Events[0]["event_id"] != "evt-3" {
				t.Fatalf("unexpected service resp: %#v", svcResp.Events)
			}
		})
	}
}

func TestHandleEventsFetch_StoreRawDisabledSynthesizesCanonicalV1Events(t *testing.T) {
	state, sink := newTestEventsFetchState(t, false, "")
	writeTestEvents(t, sink,
		sampleWideEvent("evt-proj-1", "2026-01-01T00:00:01Z", "orders", "prod", "checkout", "checkout.request", "tr-proj-1", "inc-proj-1", "error", "error", 88),
	)

	scope := &publichttp.AuthorizedCollector{Name: "orders", Environment: "prod"}
	rec := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{
		EventID: "evt-proj-1",
	}, scope)
	if rec.Code != http.StatusOK {
		t.Fatalf("projected fetch status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var resp transportcontracts.CollectorEventsFetchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if err := resp.Validate(); err != nil {
		t.Fatalf("response contract invalid: %v", err)
	}
	if resp.StorageMode != transportcontracts.CollectorEventsStorageModeProjected {
		t.Fatalf("storage_mode = %q, want %q", resp.StorageMode, transportcontracts.CollectorEventsStorageModeProjected)
	}
	if len(resp.Events) != 1 {
		t.Fatalf("expected 1 projected event, got %d", len(resp.Events))
	}

	ev := resp.Events[0]
	if err := speccontract.ValidateEventMap(ev, false); err != nil {
		t.Fatalf("synthesized event failed canonical v1 contract validation: %v\nevent=%#v", err, ev)
	}
	if ev["event_id"] != "evt-proj-1" || ev["service"] != "checkout" || ev["event"] != "checkout.request" || ev["trace_id"] != "tr-proj-1" || ev["incident_id"] != "inc-proj-1" {
		t.Fatalf("unexpected projected fields: %#v", ev)
	}
	httpObj, ok := ev["http"].(map[string]any)
	if !ok || httpObj["method"] != "POST" || httpObj["path"] != "/api/checkout" || httpObj["host"] != "api.example.com" {
		t.Fatalf("expected reconstructed http object, got %#v", ev["http"])
	}
	errObj, ok := ev["error"].(map[string]any)
	if !ok || errObj["type"] != "UpstreamTimeoutError" {
		t.Fatalf("expected reconstructed error object, got %#v", ev["error"])
	}
}

func TestHandleEventsFetch_AuthAndScopeIsolation(t *testing.T) {
	state, sink := newTestEventsFetchState(t, true, "")
	writeTestEvents(t, sink,
		sampleWideEvent("evt-a-prod", "2026-01-01T00:00:01Z", "tenant-a", "prod", "checkout", "checkout.request", "tr-1", "", "success", "info", 10),
		sampleWideEvent("evt-a-staging", "2026-01-01T00:00:01Z", "tenant-a", "staging", "checkout", "checkout.request", "tr-1", "", "success", "info", 10),
		sampleWideEvent("evt-b-prod", "2026-01-01T00:00:01Z", "tenant-b", "prod", "checkout", "checkout.request", "tr-1", "", "success", "info", 10),
	)

	// Missing collector scope -> 403
	recNoScope := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{}, nil)
	if recNoScope.Code != http.StatusForbidden {
		t.Fatalf("missing scope status = %d, want 403", recNoScope.Code)
	}

	// Conflicting request environment vs X-Loza-Env scope -> 403
	recEnvConflict := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{
		Environment: "staging",
	}, &publichttp.AuthorizedCollector{Name: "tenant-a", Environment: "prod"})
	if recEnvConflict.Code != http.StatusForbidden {
		t.Fatalf("conflicting env status = %d, want 403", recEnvConflict.Code)
	}

	// Tenant A in prod only sees evt-a-prod
	recA := postEventsFetch(t, state, transportcontracts.CollectorEventsFetchRequest{}, &publichttp.AuthorizedCollector{Name: "tenant-a", Environment: "prod"})
	if recA.Code != http.StatusOK {
		t.Fatalf("tenant-a status = %d, body = %s", recA.Code, recA.Body.String())
	}
	var respA transportcontracts.CollectorEventsFetchResponse
	if err := json.Unmarshal(recA.Body.Bytes(), &respA); err != nil {
		t.Fatalf("decode respA: %v", err)
	}
	if len(respA.Events) != 1 || respA.Events[0]["event_id"] != "evt-a-prod" {
		t.Fatalf("tenant-a prod leaked or missed events: %#v", respA.Events)
	}
}

func TestBuildEventsFetchQuery_MultiBackendParameterizedValidation(t *testing.T) {
	minDur := 5.0
	maxDur := 50.0
	req := transportcontracts.CollectorEventsFetchRequest{
		TraceID:       "tr-1",
		Service:       "checkout",
		MinDurationMs: &minDur,
		MaxDurationMs: &maxDur,
		From:          time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339),
		After: &transportcontracts.CollectorEventCursor{
			Timestamp: "2026-01-01T00:00:01Z",
			EventID:   "evt-1",
		},
		Limit: 25,
	}

	backends := []struct {
		name        string
		cfg         eventsFetchStorageConfig
		wantContain string
	}{
		{
			name: "duckdb",
			cfg: eventsFetchStorageConfig{
				ConnectionName: "primary",
				Backend:        "duckdb",
				Table:          "events",
				RawColumn:      "raw",
				StoreRaw:       true,
				Schema:         defaultIdentityDuckDBSchema,
				ColumnTypes:    defaultIdentityDuckDBColumnTypes,
			},
			wantContain: `"collector" = ?`,
		},
		{
			name: "postgres",
			cfg: eventsFetchStorageConfig{
				ConnectionName: "pg-main",
				Backend:        "postgres",
				Table:          "loza_events",
				RawColumn:      "raw",
				StoreRaw:       true,
			},
			wantContain: `("raw"->>'collector') = $1`,
		},
		{
			name: "clickhouse",
			cfg: eventsFetchStorageConfig{
				ConnectionName: "ch-main",
				Backend:        "clickhouse",
				Table:          "loza_events",
				RawColumn:      "raw",
				StoreRaw:       true,
			},
			wantContain: `JSONExtractString("raw", 'collector') = {p0:String}`,
		},
	}

	for _, tc := range backends {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := buildEventsFetchQuery(tc.cfg, req, "orders", "prod", 25)
			if err != nil {
				t.Fatalf("buildEventsFetchQuery(%s): %v", tc.name, err)
			}
			if !strings.Contains(plan.SQL, tc.wantContain) {
				t.Fatalf("sql = %q, want substring %q", plan.SQL, tc.wantContain)
			}
			if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
				t.Fatalf("ValidateQuery(%s) failed: %v\nsql=%s", tc.name, err, plan.SQL)
			}
		})
	}
}
