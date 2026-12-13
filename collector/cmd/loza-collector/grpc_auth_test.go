package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	serverruntime "github.com/astraive/loza/collector/internal/server"
	lozav1 "github.com/astraive/loza/gen/go/loza/core"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func reserveLocalPort(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve local port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func startTestAuthGRPCServer(t *testing.T, state *collectorState) (*grpc.ClientConn, func()) {
	t.Helper()
	if err := initializeAuthState(state); err != nil {
		t.Fatalf("initializeAuthState: %v", err)
	}
	addr := reserveLocalPort(t)
	grpcSrv := serverruntime.NewGRPCServer(serverruntime.GRPCConfig{
		Enabled:              true,
		Port:                 addr,
		MaxConcurrentStreams: 100,
		MaxRecvMsgSize:       4 * 1024 * 1024,
		MaxSendMsgSize:       4 * 1024 * 1024,
	}, state)
	grpcSrv.WithAuth(state.keyStore, state.keyCache, state.serverSecret)
	grpcSrv.WithDefaultCollector(state.config().authDefaultCollector)
	grpcSrv.WithCollectors(state.config().authCollectors)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_ = grpcSrv.Start(ctx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for !grpcSrv.IsReady() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("gRPC server did not become ready in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		t.Fatalf("grpc.NewClient: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		cancel()
		_ = grpcSrv.Stop(context.Background())
		if state.keyCache != nil {
			state.keyCache.Close()
		}
		if state.keyRateLimiter != nil {
			state.keyRateLimiter.Close()
		}
	}
	return conn, cleanup
}

func grpcCallCtx(token, collector, env string) context.Context {
	pairs := []string{"authorization", "Bearer " + token}
	if collector != "" {
		pairs = append(pairs, "x-loza-collector", collector)
	}
	if env != "" {
		pairs = append(pairs, "x-loza-env", env)
	}
	return metadata.NewOutgoingContext(context.Background(), metadata.Pairs(pairs...))
}

func testOTLPExportRequest() *collectorlogsv1.ExportLogsServiceRequest {
	return &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: &resourcev1.Resource{
				Attributes: []*commonv1.KeyValue{{
					Key:   "service.name",
					Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}},
				}},
			},
			ScopeLogs: []*logsv1.ScopeLogs{{
				LogRecords: []*logsv1.LogRecord{{
					Body: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order placed"}},
				}},
			}},
		}},
	}
}

func TestGRPCAuthEnforcesRBACScopeAndOwnershipStamping(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.rateLimitEnabled = false
	cfg.authEnabled = true
	cfg.authServerSecret = "test-grpc-server-secret"
	cfg.authCacheTTL = time.Minute
	cfg.authNegativeCacheTTL = 10 * time.Second
	cfg.authDefaultCollector = "orders"
	cfg.authCollectors = []string{"orders", "billing"}
	cfg.authKeys = []collectorAuthKey{
		{
			name:   "readonly-key",
			keyID:  "kreadonly",
			secret: "readonly-secret",
			kind:   auth.KeyKindSecret,
			roles:  []auth.Role{auth.RoleProjectReadonly},
		},
		{
			name:        "orders-writer",
			keyID:       "korders",
			secret:      "orders-secret",
			kind:        auth.KeyKindSecret,
			roles:       []auth.Role{auth.RoleIngestServer},
			collector:   "orders",
			permissions: []auth.Permission{auth.PermEventsWrite, auth.PermLogsWrite},
			allowedEnvs: []string{"production"},
		},
	}

	sink := &fakeSink{}
	state := &collectorState{
		cfg:        cfg,
		ingestSink: sink,
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.diskHealthy.Store(true)

	conn, cleanup := startTestAuthGRPCServer(t, state)
	defer cleanup()

	readonlyToken := "lz_sec_live_kreadonly_readonly-secret"
	scopedToken := "lz_sec_live_korders_orders-secret"

	collectorSvc := lozav1.NewCollectorServiceClient(conn)
	logIngest := lozav1.NewLogIngestClient(conn)
	lozaIngest := lozav1.NewLozaIngestClient(conn)
	collectorIngest := lozav1.NewCollectorIngestClient(conn)
	otlpLogs := collectorlogsv1.NewLogsServiceClient(conn)

	// 1. Health, Ready, and Ping remain available for a valid read-only key.
	t.Run("health ready ping allowed for readonly key", func(t *testing.T) {
		ctx := grpcCallCtx(readonlyToken, "", "")
		if resp, err := collectorSvc.Health(ctx, &lozav1.CollectorStatusRequest{}); err != nil || resp.Status != "ok" {
			t.Fatalf("Health() = %v, %v; want ok, nil", resp, err)
		}
		if resp, err := collectorSvc.Ready(ctx, &lozav1.CollectorStatusRequest{}); err != nil || resp.Status != "ready" {
			t.Fatalf("Ready() = %v, %v; want ready, nil", resp, err)
		}
		if resp, err := collectorIngest.Ping(ctx, &lozav1.PingRequest{}); err != nil || resp.Status != "ok" {
			t.Fatalf("Ping() = %v, %v; want ok, nil", resp, err)
		}
	})

	// 2. Read-only key is rejected with PermissionDenied across all 4 ingestion services.
	t.Run("readonly key rejected across all ingest RPCs", func(t *testing.T) {
		ctx := grpcCallCtx(readonlyToken, "orders", "production")

		if _, err := logIngest.Push(ctx, &lozav1.RawEventBatch{Events: []*lozav1.RawEvent{{RawJson: `{"event":"a"}`}}}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("LogIngest.Push code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
		}
		if _, err := lozaIngest.Ingest(ctx, &lozav1.RawEventBatch{Events: []*lozav1.RawEvent{{RawJson: `{"event":"b"}`}}}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("LozaIngest.Ingest code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
		}
		if stream, err := lozaIngest.IngestStream(ctx); err == nil {
			_ = stream.Send(&lozav1.RawEventBatch{Events: []*lozav1.RawEvent{{RawJson: `{"event":"bs"}`}}})
			if _, closeErr := stream.CloseAndRecv(); status.Code(closeErr) != codes.PermissionDenied {
				t.Fatalf("LozaIngest.IngestStream code = %v, want PermissionDenied (err=%v)", status.Code(closeErr), closeErr)
			}
		} else if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("LozaIngest.IngestStream open code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
		}
		if _, err := otlpLogs.Export(ctx, testOTLPExportRequest()); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("LogsService.Export code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
		}
		if _, err := collectorIngest.Ingest(ctx, &lozav1.IngestBatch{Events: []*lozav1.Event{{EventId: "e1", Event: "c"}}}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("CollectorIngest.Ingest code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
		}
		if stream, err := collectorIngest.IngestStream(ctx); err == nil {
			_ = stream.Send(&lozav1.Event{EventId: "e2", Event: "cs"})
			if _, closeErr := stream.CloseAndRecv(); status.Code(closeErr) != codes.PermissionDenied {
				t.Fatalf("CollectorIngest.IngestStream code = %v, want PermissionDenied (err=%v)", status.Code(closeErr), closeErr)
			}
		} else if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("CollectorIngest.IngestStream open code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
		}
		if len(sink.events) != 0 {
			t.Fatalf("read-only key stored %d events, want 0", len(sink.events))
		}
	})

	// 3. Collector-scoped key is rejected for unauthorized collector or unauthorized environment.
	t.Run("scoped key rejected for unauthorized collector or environment", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			collector string
			env       string
		}{
			{name: "wrong collector", collector: "billing", env: "production"},
			{name: "wrong environment", collector: "orders", env: "staging"},
			{name: "missing environment", collector: "orders", env: ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := grpcCallCtx(scopedToken, tc.collector, tc.env)
				if _, err := logIngest.Push(ctx, &lozav1.RawEventBatch{Events: []*lozav1.RawEvent{{RawJson: `{"event":"denied"}`}}}); status.Code(err) != codes.PermissionDenied {
					t.Fatalf("LogIngest.Push(%s) code = %v, want PermissionDenied", tc.name, status.Code(err))
				}
				if _, err := lozaIngest.Ingest(ctx, &lozav1.RawEventBatch{Events: []*lozav1.RawEvent{{RawJson: `{"event":"denied"}`}}}); status.Code(err) != codes.PermissionDenied {
					t.Fatalf("LozaIngest.Ingest(%s) code = %v, want PermissionDenied", tc.name, status.Code(err))
				}
				if _, err := otlpLogs.Export(ctx, testOTLPExportRequest()); status.Code(err) != codes.PermissionDenied {
					t.Fatalf("LogsService.Export(%s) code = %v, want PermissionDenied", tc.name, status.Code(err))
				}
				if _, err := collectorIngest.Ingest(ctx, &lozav1.IngestBatch{Events: []*lozav1.Event{{EventId: "e-denied", Event: "denied"}}}); status.Code(err) != codes.PermissionDenied {
					t.Fatalf("CollectorIngest.Ingest(%s) code = %v, want PermissionDenied", tc.name, status.Code(err))
				}
			})
		}
		if len(sink.events) != 0 {
			t.Fatalf("unauthorized scoped calls stored %d events, want 0", len(sink.events))
		}
	})

	// 4. Scoped key succeeds for authorized scope and stamps collector & environment;
	// conflicting client-supplied ownership fields are rejected and never stored.
	t.Run("scoped key stamps ownership and rejects conflicting ownership fields", func(t *testing.T) {
		ctx := grpcCallCtx(scopedToken, "orders", "production")

		resp, err := logIngest.Push(ctx, &lozav1.RawEventBatch{
			Events: []*lozav1.RawEvent{
				{RawJson: `{"event":"log_push_ok"}`},
				{RawJson: `{"event":"forged_collector","collector":"billing"}`},
				{RawJson: `{"event":"forged_env","environment":"staging"}`},
			},
		})
		if err != nil {
			t.Fatalf("LogIngest.Push authorized: %v", err)
		}
		if resp.Accepted != 1 || resp.Invalid != 2 || resp.Rejected != 0 {
			t.Fatalf("LogIngest.Push accepted=%d invalid=%d rejected=%d, want 1, 2, 0", resp.Accepted, resp.Invalid, resp.Rejected)
		}

		if _, err := lozaIngest.Ingest(ctx, &lozav1.RawEventBatch{
			Events: []*lozav1.RawEvent{{RawJson: `{"event":"loza_ingest_ok"}`}},
		}); err != nil {
			t.Fatalf("LozaIngest.Ingest authorized: %v", err)
		}

		if _, err := otlpLogs.Export(ctx, testOTLPExportRequest()); err != nil {
			t.Fatalf("LogsService.Export authorized: %v", err)
		}

		ciResp, err := collectorIngest.Ingest(ctx, &lozav1.IngestBatch{
			Events: []*lozav1.Event{
				{EventId: "ci-ok", Event: "collector_ingest_ok"},
				{EventId: "ci-forged", Event: "collector_ingest_forged", Environment: "staging"},
			},
		})
		if err != nil {
			t.Fatalf("CollectorIngest.Ingest authorized: %v", err)
		}
		if ciResp.Accepted != 1 || ciResp.Invalid != 1 || ciResp.Rejected != 0 {
			t.Fatalf("CollectorIngest.Ingest accepted=%d invalid=%d rejected=%d, want 1, 1, 0", ciResp.Accepted, ciResp.Invalid, ciResp.Rejected)
		}

		if len(sink.events) != 4 {
			t.Fatalf("stored events = %d, want 4", len(sink.events))
		}
		for i, raw := range sink.events {
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("unmarshal stored event %d: %v", i, err)
			}
			if doc[collectorOwnershipColumn] != "orders" || doc[environmentOwnershipColumn] != "production" {
				t.Fatalf("stored event %d ownership = (%v, %v), want (orders, production)", i, doc[collectorOwnershipColumn], doc[environmentOwnershipColumn])
			}
		}
	})
}
