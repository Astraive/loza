package server

import (
	"context"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	lozav1 "github.com/astraive/loza/gen/go/loza/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type grpcAuthTestKeyStore struct {
	keys map[string]*auth.KeyRecord
}

func (s *grpcAuthTestKeyStore) FindByKeyID(_ context.Context, keyID string) (*auth.KeyRecord, error) {
	rec := s.keys[keyID]
	if rec == nil {
		return nil, nil
	}
	cp := *rec
	return &cp, nil
}

func startAuthedTestGRPCServer(
	t *testing.T,
	state State,
	store auth.KeyStore,
	serverSecret []byte,
	defaultCollector string,
	collectors []string,
) (*grpc.ClientConn, func()) {
	t.Helper()

	cache := auth.NewMemoryKeyCache(10*time.Second, 5*time.Second)
	srv := NewGRPCServer(GRPCConfig{
		Enabled:              true,
		Port:                 "127.0.0.1:0",
		MaxConcurrentStreams: 100,
		MaxRecvMsgSize:       1 << 20,
		MaxSendMsgSize:       1 << 20,
	}, state)
	srv.shutdownGracePeriod = 200 * time.Millisecond
	srv.WithAuth(store, cache, serverSecret)
	if defaultCollector != "" {
		srv.WithDefaultCollector(defaultCollector)
	}
	if len(collectors) > 0 {
		srv.WithCollectors(collectors)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Start(ctx)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for !srv.IsReady() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	require.True(t, srv.IsReady(), "gRPC server did not become ready")

	conn, err := grpc.NewClient(srv.lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	cleanup := func() {
		_ = conn.Close()
		cancel()
		_ = srv.Stop(context.Background())
		if err := <-errCh; err != nil {
			t.Logf("gRPC server stopped with error: %v", err)
		}
		cache.Close()
	}
	return conn, cleanup
}

func TestGRPCServerRBACEnforcedOnAllIngestRPCs(t *testing.T) {
	serverSecret := []byte("test-grpc-server-secret")
	const keySecret = "testsecretvalue"
	secretHash := auth.HashSecret(keySecret, serverSecret)

	store := &grpcAuthTestKeyStore{
		keys: map[string]*auth.KeyRecord{
			"kreadonly": {
				ID:         "id_readonly",
				KeyID:      "kreadonly",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectReadonly},
			},
			"kuser": {
				ID:         "id_user",
				KeyID:      "kuser",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleUser},
			},
			"kadmin": {
				ID:         "id_admin",
				KeyID:      "kadmin",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleProjectAdmin},
			},
			"kingest": {
				ID:         "id_ingest",
				KeyID:      "kingest",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestServer},
			},
			"kpub": {
				ID:         "id_pub",
				KeyID:      "kpub",
				SecretHash: secretHash,
				Kind:       auth.KeyKindPublic,
				Roles:      []auth.Role{auth.RoleIngestPublic},
			},
			"kent": {
				ID:         "id_ent",
				KeyID:      "kent",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestEnterprise},
			},
		},
	}

	state := &mockState{ready: true, healthy: true}
	conn, cleanup := startAuthedTestGRPCServer(t, state, store, serverSecret, "default", nil)
	defer cleanup()

	readonlyAPIKey := "lz_sec_live_kreadonly_" + keySecret
	userAPIKey := "lz_sec_live_kuser_" + keySecret
	adminAPIKey := "lz_sec_live_kadmin_" + keySecret
	ingestServerKey := "lz_sec_live_kingest_" + keySecret
	ingestPublicKey := "lz_pub_live_kpub_" + keySecret
	ingestEnterpriseKey := "lz_sec_live_kent_" + keySecret

	callAllIngestRPCs := func(t *testing.T, apiKey string, wantCode codes.Code) {
		t.Helper()
		baseCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+apiKey)

		t.Run("LogIngest.Push", func(t *testing.T) {
			_, err := lozav1.NewLogIngestClient(conn).Push(baseCtx, &lozav1.RawEventBatch{
				Events: []*lozav1.RawEvent{{RawJson: `{"event_id":"push-1","event":"test.ping","service":"demo"}`}},
			})
			assert.Equal(t, wantCode, status.Code(err), "err=%v", err)
		})

		t.Run("LozaIngest.Ingest", func(t *testing.T) {
			_, err := lozav1.NewLozaIngestClient(conn).Ingest(baseCtx, &lozav1.RawEventBatch{
				Events: []*lozav1.RawEvent{{RawJson: `{"event_id":"rbac-test-1","event":"test.ping","service":"demo"}`}},
			})
			assert.Equal(t, wantCode, status.Code(err), "err=%v", err)
		})

		t.Run("LozaIngest.IngestStream", func(t *testing.T) {
			stream, err := lozav1.NewLozaIngestClient(conn).IngestStream(baseCtx)
			require.NoError(t, err)
			_ = stream.Send(&lozav1.RawEventBatch{
				Events: []*lozav1.RawEvent{{RawJson: `{"event_id":"stream-1","event":"test.ping","service":"demo"}`}},
			})
			_, err = stream.CloseAndRecv()
			assert.Equal(t, wantCode, status.Code(err), "err=%v", err)
		})

		t.Run("CollectorIngest.Ingest", func(t *testing.T) {
			_, err := lozav1.NewCollectorIngestClient(conn).Ingest(baseCtx, &lozav1.IngestBatch{
				Events: []*lozav1.Event{{EventId: "ci-1", Event: "test.ping", Service: "demo"}},
			})
			assert.Equal(t, wantCode, status.Code(err), "err=%v", err)
		})

		t.Run("CollectorIngest.IngestStream", func(t *testing.T) {
			stream, err := lozav1.NewCollectorIngestClient(conn).IngestStream(baseCtx)
			require.NoError(t, err)
			_ = stream.Send(&lozav1.Event{EventId: "cis-1", Event: "test.ping", Service: "demo"})
			_, err = stream.CloseAndRecv()
			assert.Equal(t, wantCode, status.Code(err), "err=%v", err)
		})

		t.Run("OTLP.LogsService.Export", func(t *testing.T) {
			_, err := collectorlogsv1.NewLogsServiceClient(conn).Export(baseCtx, &collectorlogsv1.ExportLogsServiceRequest{
				ResourceLogs: []*logsv1.ResourceLogs{{
					ScopeLogs: []*logsv1.ScopeLogs{{
						LogRecords: []*logsv1.LogRecord{{}},
					}},
				}},
			})
			assert.Equal(t, wantCode, status.Code(err), "err=%v", err)
		})
	}

	for _, denied := range []struct {
		name string
		key  string
	}{
		{name: "project_readonly", key: readonlyAPIKey},
		{name: "user", key: userAPIKey},
		{name: "project_admin", key: adminAPIKey},
	} {
		t.Run("denied/"+denied.name, func(t *testing.T) {
			before := state.metrics.EventsAccepted
			callAllIngestRPCs(t, denied.key, codes.PermissionDenied)
			assert.Equal(t, before, state.metrics.EventsAccepted, "denied caller must never reach state.Ingest")
		})
	}

	t.Run("health_ready_ping_allowed_for_readonly", func(t *testing.T) {
		ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+readonlyAPIKey)

		healthResp, err := lozav1.NewCollectorServiceClient(conn).Health(ctx, &lozav1.CollectorStatusRequest{})
		require.NoError(t, err)
		assert.Equal(t, "ok", healthResp.Status)

		readyResp, err := lozav1.NewCollectorServiceClient(conn).Ready(ctx, &lozav1.CollectorStatusRequest{})
		require.NoError(t, err)
		assert.Equal(t, "ready", readyResp.Status)

		pingResp, err := lozav1.NewCollectorIngestClient(conn).Ping(ctx, &lozav1.PingRequest{})
		require.NoError(t, err)
		assert.Equal(t, "ok", pingResp.Status)
	})

	for _, allowed := range []struct {
		name string
		key  string
	}{
		{name: "collector_ingest_server", key: ingestServerKey},
		{name: "collector_ingest_public", key: ingestPublicKey},
		{name: "collector_ingest_enterprise", key: ingestEnterpriseKey},
	} {
		t.Run("allowed/"+allowed.name, func(t *testing.T) {
			before := state.metrics.EventsAccepted
			callAllIngestRPCs(t, allowed.key, codes.OK)
			assert.Greater(t, state.metrics.EventsAccepted, before)
		})
	}
}

func TestGRPCServerCollectorGrantsEnforced(t *testing.T) {
	serverSecret := []byte("test-grpc-collector-secret")
	const keySecret = "testsecretvalue"
	secretHash := auth.HashSecret(keySecret, serverSecret)

	store := &grpcAuthTestKeyStore{
		keys: map[string]*auth.KeyRecord{
			"korders": {
				ID:         "id_orders",
				KeyID:      "korders",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestServer},
				CollectorGrants: []auth.CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"prod"},
					Permissions: map[auth.Permission]bool{
						auth.PermEventsWrite: true,
						auth.PermLogsWrite:   true,
					},
				}},
			},
			"knogrant": {
				ID:         "id_nogrant",
				KeyID:      "knogrant",
				SecretHash: secretHash,
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestServer},
			},
		},
	}

	state := &mockState{ready: true, healthy: true}
	conn, cleanup := startAuthedTestGRPCServer(
		t,
		state,
		store,
		serverSecret,
		"orders",
		[]string{"orders", "billing"},
	)
	defer cleanup()

	ordersKey := "lz_sec_live_korders_" + keySecret
	noGrantKey := "lz_sec_live_knogrant_" + keySecret
	client := lozav1.NewLozaIngestClient(conn)
	batch := &lozav1.RawEventBatch{
		Events: []*lozav1.RawEvent{{RawJson: `{"event_id":"grant-1","event":"order.created","service":"orders"}`}},
	}

	t.Run("matching collector via metadata and env allowed", func(t *testing.T) {
		ctx := metadata.AppendToOutgoingContext(
			context.Background(),
			"authorization", "Bearer "+ordersKey,
			"x-loza-collector", "orders",
			"x-loza-env", "prod",
		)
		resp, err := client.Ingest(ctx, batch)
		require.NoError(t, err)
		assert.Equal(t, int64(1), resp.Accepted)
	})

	t.Run("default collector fallback with matching env allowed", func(t *testing.T) {
		ctx := metadata.AppendToOutgoingContext(
			context.Background(),
			"authorization", "Bearer "+ordersKey,
			"x-loza-env", "prod",
		)
		resp, err := client.Ingest(ctx, batch)
		require.NoError(t, err)
		assert.Equal(t, int64(1), resp.Accepted)
	})

	t.Run("cross-collector write denied", func(t *testing.T) {
		before := state.metrics.EventsAccepted
		ctx := metadata.AppendToOutgoingContext(
			context.Background(),
			"authorization", "Bearer "+ordersKey,
			"x-loza-collector", "billing",
			"x-loza-env", "prod",
		)
		_, err := client.Ingest(ctx, batch)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
		assert.Equal(t, before, state.metrics.EventsAccepted)
	})

	t.Run("unauthorized environment denied", func(t *testing.T) {
		before := state.metrics.EventsAccepted
		ctx := metadata.AppendToOutgoingContext(
			context.Background(),
			"authorization", "Bearer "+ordersKey,
			"x-loza-collector", "orders",
			"x-loza-env", "staging",
		)
		_, err := client.Ingest(ctx, batch)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
		assert.Equal(t, before, state.metrics.EventsAccepted)
	})

	t.Run("missing environment denied", func(t *testing.T) {
		before := state.metrics.EventsAccepted
		ctx := metadata.AppendToOutgoingContext(
			context.Background(),
			"authorization", "Bearer "+ordersKey,
			"x-loza-collector", "orders",
		)
		_, err := client.Ingest(ctx, batch)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
		assert.Equal(t, before, state.metrics.EventsAccepted)
	})

	t.Run("key without collector grant denied in multi-collector deployment", func(t *testing.T) {
		before := state.metrics.EventsAccepted
		ctx := metadata.AppendToOutgoingContext(
			context.Background(),
			"authorization", "Bearer "+noGrantKey,
			"x-loza-collector", "orders",
			"x-loza-env", "prod",
		)
		_, err := client.Ingest(ctx, batch)
		assert.Equal(t, codes.PermissionDenied, status.Code(err))
		assert.Equal(t, before, state.metrics.EventsAccepted)
	})
}
