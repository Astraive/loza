package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
	processing "github.com/astraive/loza/collector/internal/processing"
	serverruntime "github.com/astraive/loza/collector/internal/server"
	lozav1 "github.com/astraive/loza/gen/go/loza/core"
	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type toggleableSink struct {
	mu          sync.Mutex
	fail        bool
	failErr     error
	writes      [][]byte
	entered     chan struct{}
	block       chan struct{}
	enteredOnce sync.Once
}

func (s *toggleableSink) Name() string { return "toggleable" }

func (s *toggleableSink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	s.mu.Lock()
	entered := s.entered
	block := s.block
	s.mu.Unlock()
	if entered != nil {
		s.enteredOnce.Do(func() { close(entered) })
	}
	if block != nil {
		<-block
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		if s.failErr != nil {
			return s.failErr
		}
		return errors.New("sink outage")
	}
	s.writes = append(s.writes, append([]byte(nil), encoded...))
	return nil
}

func (s *toggleableSink) Flush(context.Context) error { return nil }
func (s *toggleableSink) Close(context.Context) error { return nil }

func (s *toggleableSink) setFail(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
}

func (s *toggleableSink) setBlocking(entered, block chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entered = entered
	s.block = block
	s.enteredOnce = sync.Once{}
}

func (s *toggleableSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.writes)
}

type dedupeBackendFixture struct {
	name    string
	backend string
	setup   func(t *testing.T, cfg *collectorConfig) (*miniredis.Miniredis, dedupeStore)
}

func dedupeBackendFixtures() []dedupeBackendFixture {
	return []dedupeBackendFixture{
		{
			name:    "memory",
			backend: "memory",
			setup: func(t *testing.T, cfg *collectorConfig) (*miniredis.Miniredis, dedupeStore) {
				cfg.dedupeBackend = "memory"
				return nil, nil
			},
		},
		{
			name:    "redis",
			backend: "redis",
			setup: func(t *testing.T, cfg *collectorConfig) (*miniredis.Miniredis, dedupeStore) {
				mr := miniredis.RunT(t)
				cfg.dedupeBackend = "redis"
				cfg.dedupeRedisAddr = mr.Addr()
				cfg.dedupeRedisPrefix = "loza:test:"
				store, err := newRedisDedupeStore(*cfg)
				if err != nil {
					t.Fatalf("newRedisDedupeStore: %v", err)
				}
				t.Cleanup(func() { _ = store.Close() })
				return mr, store
			},
		},
	}
}

func newDedupeTestState(t *testing.T, cfg collectorConfig, sink collectorevent.Sink, store dedupeStore) *collectorState {
	t.Helper()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Inf, 0),
		dedupeStore: store,
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	t.Cleanup(func() {
		state.closeReliability()
	})
	return state
}

func sendIngestJSON(t *testing.T, state *collectorState, body string) (int, ingest.Response) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	state.handleIngest(rec, req)
	var resp ingest.Response
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode ingest response (status=%d body=%s): %v", rec.Code, rec.Body.String(), err)
	}
	return rec.Code, resp
}

func TestDirectModeFailedSinkReleasesReservationAndRetryDelivers(t *testing.T) {
	for _, fx := range dedupeBackendFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			cfg := testCollectorConfig()
			cfg.reliabilityMode = "direct"
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			cfg.retryEnabled = false
			_, store := fx.setup(t, &cfg)

			sink := &toggleableSink{fail: true}
			state := newDedupeTestState(t, cfg, sink, store)
			payload := `{"event_id":"evt-direct-retry-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`

			// 1. First attempt fails sink write -> HTTP 503, reservation released.
			code, resp := sendIngestJSON(t, state, payload)
			if code != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 on sink failure, got %d body=%+v", code, resp)
			}
			if resp.Rejected != 1 || resp.Accepted != 0 || resp.Duplicates != 0 {
				t.Fatalf("unexpected response on sink failure: %+v", resp)
			}
			if sink.count() != 0 {
				t.Fatalf("expected 0 sink writes, got %d", sink.count())
			}

			// 2. Sink recovers -> retry within DedupeWindow succeeds and commits key.
			sink.setFail(false)
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted {
				t.Fatalf("expected 202 on retry, got %d body=%+v", code, resp)
			}
			if resp.Accepted != 1 || resp.Duplicates != 0 || resp.Rejected != 0 {
				t.Fatalf("unexpected response on retry: %+v", resp)
			}
			if sink.count() != 1 {
				t.Fatalf("expected 1 sink write after retry, got %d", sink.count())
			}

			// 3. Subsequent retry sees committed key -> HTTP 202 confirmed duplicate schema.
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted {
				t.Fatalf("expected 202 on confirmed duplicate, got %d body=%+v", code, resp)
			}
			if resp.Status != ingest.StatusAccepted || resp.Accepted != 1 || resp.Duplicates != 1 || resp.Rejected != 0 {
				t.Fatalf("unexpected confirmed duplicate response schema: %+v", resp)
			}
			if sink.count() != 1 {
				t.Fatalf("expected sink count to stay 1 on duplicate, got %d", sink.count())
			}
		})
	}
}

func TestSpoolModeFailedAppendReleasesAndWorkerDeliversWithoutDropping(t *testing.T) {
	for _, fx := range dedupeBackendFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := testCollectorConfig()
			cfg.reliabilityMode = "spool"
			cfg.spoolDir = dir
			cfg.spoolFile = "events.spool"
			cfg.maxSpoolBytes = 10 // too small for first attempt
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			_, store := fx.setup(t, &cfg)

			sink := &toggleableSink{}
			state := newDedupeTestState(t, cfg, sink, store)
			if err := state.initReliability(); err != nil {
				t.Fatalf("initReliability: %v", err)
			}

			payload := `{"event_id":"evt-spool-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`

			// 1. Spool append fails -> HTTP 503 and reservation released.
			code, resp := sendIngestJSON(t, state, payload)
			if code != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 on spool failure, got %d body=%+v", code, resp)
			}
			if len(resp.Errors) == 0 || resp.Errors[0].Code != "spool_write_failed" {
				t.Fatalf("expected spool_write_failed, got %+v", resp)
			}

			// 2. Increase spool capacity -> retry persists and commits.
			updated := state.config()
			updated.maxSpoolBytes = 10 * 1024 * 1024
			state.setConfig(updated)

			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted {
				t.Fatalf("expected 202 on spool retry, got %d body=%+v", code, resp)
			}
			if resp.Accepted != 1 || resp.Duplicates != 0 {
				t.Fatalf("expected fresh accept on spool retry, got %+v", resp)
			}

			// 3. Background spool delivery worker must deliver event to sink (not drop as duplicate).
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) && sink.count() < 1 {
				time.Sleep(10 * time.Millisecond)
			}
			if sink.count() != 1 {
				t.Fatalf("expected spool worker to deliver event to sink once, got %d", sink.count())
			}

			// 4. Subsequent duplicate request returns HTTP 202 duplicate without re-delivering.
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted || resp.Duplicates != 1 {
				t.Fatalf("expected 202 duplicate, got status=%d resp=%+v", code, resp)
			}
			time.Sleep(50 * time.Millisecond)
			if sink.count() != 1 {
				t.Fatalf("expected sink count to stay 1 after duplicate, got %d", sink.count())
			}
		})
	}
}

func TestHybridModeFailedQueueReleasesAndRetryPersists(t *testing.T) {
	for _, fx := range dedupeBackendFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := testCollectorConfig()
			cfg.reliabilityMode = "hybrid"
			cfg.spoolDir = dir
			cfg.spoolFile = "events.spool"
			cfg.maxSpoolBytes = 10 * 1024 * 1024
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			_, store := fx.setup(t, &cfg)

			primarySink := &toggleableSink{}
			hybridSink := &toggleableSink{fail: true}
			state := newDedupeTestState(t, cfg, primarySink, store)
			state.hybridQueueSink = hybridSink
			if err := state.initReliability(); err != nil {
				t.Fatalf("initReliability: %v", err)
			}

			payload := `{"event_id":"evt-hybrid-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`

			// 1. Hybrid queue fails -> HTTP 503 and reservation released.
			code, resp := sendIngestJSON(t, state, payload)
			if code != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 on hybrid queue failure, got %d body=%+v", code, resp)
			}
			if len(resp.Errors) == 0 || resp.Errors[0].Code != "hybrid_queue_failed" {
				t.Fatalf("expected hybrid_queue_failed, got %+v", resp)
			}

			// 2. Hybrid queue recovers -> retry persists and commits.
			hybridSink.setFail(false)
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted || resp.Accepted != 1 || resp.Duplicates != 0 {
				t.Fatalf("expected 202 fresh accept on hybrid retry, got status=%d resp=%+v", code, resp)
			}
			if hybridSink.count() != 1 {
				t.Fatalf("expected 1 hybrid queue write, got %d", hybridSink.count())
			}

			// 3. Duplicate is now deduplicated.
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted || resp.Duplicates != 1 {
				t.Fatalf("expected 202 duplicate, got status=%d resp=%+v", code, resp)
			}
		})
	}
}

func TestConcurrentInFlightReturns503DedupeInFlight(t *testing.T) {
	for _, fx := range dedupeBackendFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			cfg := testCollectorConfig()
			cfg.reliabilityMode = "direct"
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			_, store := fx.setup(t, &cfg)

			entered := make(chan struct{})
			block := make(chan struct{})
			sink := &toggleableSink{}
			sink.setBlocking(entered, block)
			state := newDedupeTestState(t, cfg, sink, store)

			payload := `{"event_id":"evt-concurrent-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`

			type result struct {
				code int
				resp ingest.Response
			}
			firstCh := make(chan result, 1)
			go func() {
				c, r := sendIngestJSON(t, state, payload)
				firstCh <- result{code: c, resp: r}
			}()
			<-entered

			// Concurrent duplicate request while first is in-flight must get HTTP 503 dedupe_in_flight.
			code, resp := sendIngestJSON(t, state, payload)
			if code != http.StatusServiceUnavailable {
				t.Fatalf("expected HTTP 503 for concurrent in-flight duplicate, got %d body=%+v", code, resp)
			}
			if len(resp.Errors) != 1 || resp.Errors[0].Code != "dedupe_in_flight" || !resp.Errors[0].Retryable {
				t.Fatalf("expected retryable dedupe_in_flight error, got %+v", resp)
			}
			if !state.sinkHealthy.Load() {
				t.Fatal("dedupe_in_flight must not mark sinkHealthy=false")
			}

			// Allow first attempt to complete and commit.
			close(block)
			first := <-firstCh
			if first.code != http.StatusAccepted || first.resp.Accepted != 1 || first.resp.Duplicates != 0 {
				t.Fatalf("expected first request to succeed with 202, got %d %+v", first.code, first.resp)
			}

			// Now retry sees committed key and returns HTTP 202 duplicate.
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted || resp.Duplicates != 1 {
				t.Fatalf("expected 202 duplicate after commit, got %d %+v", code, resp)
			}
		})
	}
}

func TestLeaseExpiryRecoveryAfterSimulatedCrash(t *testing.T) {
	for _, fx := range dedupeBackendFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			cfg := testCollectorConfig()
			cfg.reliabilityMode = "direct"
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			cfg.dedupeLeaseTTL = 80 * time.Millisecond
			mr, store := fx.setup(t, &cfg)

			sink := &toggleableSink{}
			state := newDedupeTestState(t, cfg, sink, store)

			// Simulate a crashed collector holding an active in-flight lease.
			shared, err := state.sharedDedupeStore()
			if err != nil {
				t.Fatalf("sharedDedupeStore: %v", err)
			}
			st, err := shared.Reserve(context.Background(), "evt-crashed-1", "crashed-token", cfg.dedupeWindow, cfg.dedupeLeaseTTL)
			if err != nil || st != processing.DedupeReserved {
				t.Fatalf("seed crash reservation = (%v, %v)", st, err)
			}

			payload := `{"event_id":"evt-crashed-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`

			// Before lease expiry -> HTTP 503 dedupe_in_flight.
			code, resp := sendIngestJSON(t, state, payload)
			if code != http.StatusServiceUnavailable || len(resp.Errors) == 0 || resp.Errors[0].Code != "dedupe_in_flight" {
				t.Fatalf("expected 503 dedupe_in_flight before lease expiry, got %d %+v", code, resp)
			}

			// Expire the short lease TTL.
			if mr != nil {
				mr.FastForward(cfg.dedupeLeaseTTL + 50*time.Millisecond)
			} else {
				time.Sleep(cfg.dedupeLeaseTTL + 30*time.Millisecond)
			}

			// Retry after lease expiry succeeds and delivers.
			code, resp = sendIngestJSON(t, state, payload)
			if code != http.StatusAccepted || resp.Accepted != 1 || resp.Duplicates != 0 {
				t.Fatalf("expected 202 accept after lease expiry, got %d %+v", code, resp)
			}
			if sink.count() != 1 {
				t.Fatalf("expected 1 sink write after crash recovery, got %d", sink.count())
			}
		})
	}
}

func TestDLQReplayWithinDedupeWindowDeliversAndDeduplicatesSecondReplay(t *testing.T) {
	for _, fx := range dedupeBackendFixtures() {
		t.Run(fx.name, func(t *testing.T) {
			dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
			cfg := testCollectorConfig()
			cfg.reliabilityMode = "direct"
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			cfg.dlqEnabled = true
			cfg.dlqPath = dlqPath
			cfg.dlqOnPrimaryFail = true
			cfg.dlqOnPolicyFail = true
			cfg.retryEnabled = false
			_, store := fx.setup(t, &cfg)

			sink := &toggleableSink{fail: true}
			state := newDedupeTestState(t, cfg, sink, store)

			payload := `{"event_id":"evt-dlq-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`

			// 1. Ingest fails -> written to DLQ, reservation released.
			code, _ := sendIngestJSON(t, state, payload)
			if code != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 on initial failed ingest, got %d", code)
			}
			if sink.count() != 0 {
				t.Fatalf("expected 0 sink writes, got %d", sink.count())
			}

			// 2. Sink recovers -> operator replays single event from DLQ within DedupeWindow.
			sink.setFail(false)
			replayReq := httptest.NewRequest(http.MethodPost, "/v1/dlq/dlq_0/replay", nil)
			replayReq.SetPathValue("id", "dlq_0")
			replayRec := httptest.NewRecorder()
			state.handleDLQReplay(replayRec, replayReq)

			if replayRec.Code != http.StatusAccepted {
				t.Fatalf("expected 202 on DLQ replay, got %d body=%s", replayRec.Code, replayRec.Body.String())
			}
			if sink.count() != 1 {
				t.Fatalf("expected DLQ replay to deliver event to sink, got %d", sink.count())
			}

			// 3. Second DLQ replay (via replay-all) sees committed key and deduplicates it.
			replayAllReq := httptest.NewRequest(http.MethodPost, "/v1/dlq/replay", nil)
			replayAllRec := httptest.NewRecorder()
			state.handleDLQReplayAll(replayAllRec, replayAllReq)

			if replayAllRec.Code != http.StatusAccepted {
				t.Fatalf("expected 202 on second DLQ replay, got %d body=%s", replayAllRec.Code, replayAllRec.Body.String())
			}
			if sink.count() != 1 {
				t.Fatalf("expected second DLQ replay to be deduplicated (sink count=1), got %d", sink.count())
			}
			if state.metrics.eventsDeduped.Load() != 1 {
				t.Fatalf("expected eventsDeduped=1 after second replay, got %d", state.metrics.eventsDeduped.Load())
			}
		})
	}
}

func TestOTLPAndGRPCRetryAndInFlightBehavior(t *testing.T) {
	t.Run("OTLP retry after failure and concurrent in-flight", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "direct"
		cfg.dedupeEnabled = true
		cfg.dedupeKey = "event"
		cfg.dedupeWindow = time.Minute
		cfg.retryEnabled = false

		sink := &toggleableSink{fail: true}
		state := newDedupeTestState(t, cfg, sink, nil)
		body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"otlp.order.created"}}]}]}]}`

		// 1. Failed sink write releases reservation.
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body))
		state.handleOTLPLogs(rec, req)
		if sink.count() != 0 {
			t.Fatalf("expected 0 writes on failed OTLP ingest, got %d", sink.count())
		}

		// 2. Sink recovers and blocks -> concurrent OTLP gets 503.
		sink.setFail(false)
		entered := make(chan struct{})
		block := make(chan struct{})
		sink.setBlocking(entered, block)

		var firstCode atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			r := httptest.NewRecorder()
			state.handleOTLPLogs(r, httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body)))
			firstCode.Store(int32(r.Code))
		}()
		<-entered

		rec2 := httptest.NewRecorder()
		state.handleOTLPLogs(rec2, httptest.NewRequest(http.MethodPost, "/otlp/logs", strings.NewReader(body)))
		if rec2.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 for concurrent in-flight OTLP request, got %d body=%s", rec2.Code, rec2.Body.String())
		}

		close(block)
		<-done
		if firstCode.Load() != http.StatusAccepted {
			t.Fatalf("expected 202 for retried OTLP request, got %d", firstCode.Load())
		}
		if sink.count() != 1 {
			t.Fatalf("expected 1 sink write after OTLP retry, got %d", sink.count())
		}
	})

	t.Run("gRPC retry after failure and concurrent in-flight returns Unavailable", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "direct"
		cfg.dedupeEnabled = true
		cfg.dedupeKey = "event_id"
		cfg.dedupeWindow = time.Minute
		cfg.retryEnabled = false

		sink := &toggleableSink{fail: true}
		state := newDedupeTestState(t, cfg, sink, nil)

		// Find an ephemeral port for the gRPC server.
		probe, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen probe: %v", err)
		}
		addr := probe.Addr().String()
		_ = probe.Close()

		grpcSrv := serverruntime.NewGRPCServer(serverruntime.GRPCConfig{
			Enabled:              true,
			Port:                 addr,
			MaxConcurrentStreams: 100,
			MaxRecvMsgSize:       4 * 1024 * 1024,
			MaxSendMsgSize:       4 * 1024 * 1024,
		}, state)

		srvCtx, srvCancel := context.WithCancel(context.Background())
		defer srvCancel()
		go func() {
			_ = grpcSrv.Start(srvCtx)
		}()
		t.Cleanup(func() { _ = grpcSrv.Stop(context.Background()) })

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && !grpcSrv.IsReady() {
			time.Sleep(10 * time.Millisecond)
		}

		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient: %v", err)
		}
		defer func() { _ = conn.Close() }()
		client := lozav1.NewLogIngestClient(conn)

		batch := &lozav1.RawEventBatch{
			Events: []*lozav1.RawEvent{{
				RawJson: `{"event_id":"evt-grpc-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`,
			}},
		}

		// 1. Failed sink write -> accepted=0, reservation released.
		pushResp, err := client.Push(context.Background(), batch)
		if err != nil {
			t.Fatalf("Push(fail): %v", err)
		}
		if pushResp.Accepted != 0 {
			t.Fatalf("expected 0 accepted on sink failure, got %+v", pushResp)
		}

		// 2. Sink recovers and blocks -> concurrent gRPC Push receives codes.Unavailable.
		sink.setFail(false)
		entered := make(chan struct{})
		block := make(chan struct{})
		sink.setBlocking(entered, block)

		firstDone := make(chan *lozav1.PushResponse, 1)
		go func() {
			r, _ := client.Push(context.Background(), batch)
			firstDone <- r
		}()
		<-entered

		_, err = client.Push(context.Background(), batch)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable for concurrent in-flight gRPC push, got %v", err)
		}

		close(block)
		r := <-firstDone
		if r == nil || r.Accepted != 1 {
			t.Fatalf("expected 1 accepted on gRPC retry, got %+v", r)
		}
		if sink.count() != 1 {
			t.Fatalf("expected 1 sink write, got %d", sink.count())
		}
	})
}

func TestHungRedisTimesOutOnBothHandlerAndProcessorPaths(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()

	for _, mode := range []string{"direct", "spool"} {
		t.Run(mode, func(t *testing.T) {
			client := redis.NewClient(&redis.Options{
				Addr:                  ln.Addr().String(),
				DialTimeout:           time.Second,
				ReadTimeout:           30 * time.Second,
				WriteTimeout:          time.Second,
				MaxRetries:            -1,
				ContextTimeoutEnabled: true,
			})
			defer func() { _ = client.Close() }()

			cfg := testCollectorConfig()
			cfg.reliabilityMode = mode
			cfg.dedupeEnabled = true
			cfg.dedupeKey = "event_id"
			cfg.dedupeWindow = time.Minute
			if mode == "spool" {
				dir := t.TempDir()
				cfg.spoolDir = dir
				cfg.spoolFile = "events.spool"
				cfg.maxSpoolBytes = 10 * 1024 * 1024
			}

			store := processing.NewRedisDedupeStoreWithClient(client, "loza:hung:")
			state := newDedupeTestState(t, cfg, &toggleableSink{}, store)
			if mode == "spool" {
				if err := state.initReliability(); err != nil {
					t.Fatalf("initReliability: %v", err)
				}
			}

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()

			payload := `{"event_id":"evt-hung-1","schema_version":"v1","event_version":"v1","timestamp":"2026-06-01T00:00:00Z","service":"checkout","event":"order.created","kind":"http"}`
			req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(payload)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			start := time.Now()
			state.handleIngest(rec, req)
			elapsed := time.Since(start)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("expected 503 on hung Redis, got %d body=%s", rec.Code, rec.Body.String())
			}
			if elapsed > 2*time.Second {
				t.Fatalf("handleIngest(%s) blocked for %v despite 200ms request deadline", mode, elapsed)
			}
			var resp ingest.Response
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if len(resp.Errors) == 0 || resp.Errors[0].Code != "dedupe_unavailable" {
				t.Fatalf("expected dedupe_unavailable error, got %+v", resp)
			}
		})
	}
}
