package server

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/astraive/loza/collector/internal/ingest"
	lozav1 "github.com/astraive/loza/gen/go/loza/core"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type panickingState struct {
	*mockState
	panicIngest atomic.Bool
}

func (s *panickingState) Ingest(ctx context.Context, events [][]byte) (int, error) {
	res, err := s.IngestBatch(ctx, events)
	return res.Accepted, err
}

func (s *panickingState) IngestBatch(ctx context.Context, events [][]byte) (ingest.Response, error) {
	if s.panicIngest.Load() {
		panic("unexpected ingest panic")
	}
	return ingest.Response{Accepted: len(events)}, nil
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type stubKeyStore struct{}

func (stubKeyStore) FindByKeyID(_ context.Context, _ string) (*auth.KeyRecord, error) {
	return nil, nil
}

func TestGRPCServerPanicRecoveryUnaryAndStream(t *testing.T) {
	cases := []struct {
		name        string
		authEnabled bool
	}{
		{name: "auth_disabled", authEnabled: false},
		{name: "auth_enabled", authEnabled: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			originalLogger := log.Logger
			logs := &syncBuffer{}
			log.Logger = zerolog.New(logs)
			t.Cleanup(func() { log.Logger = originalLogger })

			state := &panickingState{
				mockState: &mockState{ready: true, healthy: true},
			}
			state.panicIngest.Store(true)

			srv := NewGRPCServer(GRPCConfig{
				Enabled:              true,
				Port:                 "127.0.0.1:0",
				MaxConcurrentStreams: 100,
				MaxRecvMsgSize:       1 << 20,
				MaxSendMsgSize:       1 << 20,
			}, state)
			srv.shutdownGracePeriod = 200 * time.Millisecond

			var callCtx context.Context
			if tc.authEnabled {
				cache := auth.NewMemoryKeyCache(time.Minute, time.Minute)
				t.Cleanup(cache.Close)
				srv.WithAuth(stubKeyStore{}, cache, []byte("test-server-secret")).
					WithAllowLocalDevKeys(true)
				callCtx = metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
					"x-api-key", "lz_local_dev_testkey",
				))
			} else {
				callCtx = context.Background()
			}

			startCtx, startCancel := context.WithCancel(context.Background())
			t.Cleanup(startCancel)
			startErr := make(chan error, 1)
			go func() { startErr <- srv.Start(startCtx) }()

			require.Eventually(t, func() bool {
				return srv.IsReady() && srv.lis != nil
			}, 2*time.Second, 10*time.Millisecond)

			conn, err := grpc.NewClient(srv.lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			ingestClient := lozav1.NewLozaIngestClient(conn)
			collectorClient := lozav1.NewCollectorServiceClient(conn)

			batch := &lozav1.RawEventBatch{
				Events: []*lozav1.RawEvent{{RawJson: `{"event_id":"evt-1"}`}},
			}

			// Unary RPC panic must be recovered and mapped to codes.Internal.
			_, err = ingestClient.Ingest(callCtx, batch)
			require.Error(t, err)
			assert.Equal(t, codes.Internal, status.Code(err))
			assert.Equal(t, "internal server error", status.Convert(err).Message())

			// Stream RPC panic must be recovered and mapped to codes.Internal.
			stream, err := ingestClient.IngestStream(callCtx)
			require.NoError(t, err)
			require.NoError(t, stream.Send(batch))
			_, err = stream.CloseAndRecv()
			require.Error(t, err)
			assert.Equal(t, codes.Internal, status.Code(err))
			assert.Equal(t, "internal server error", status.Convert(err).Message())

			// Structured error logs must capture both recovered panics.
			logOutput := logs.String()
			assert.Contains(t, logOutput, "grpc unary handler panicked")
			assert.Contains(t, logOutput, "grpc stream handler panicked")
			assert.Contains(t, logOutput, "unexpected ingest panic")

			// The server must remain alive and serve subsequent requests cleanly.
			state.panicIngest.Store(false)

			healthResp, err := collectorClient.Health(callCtx, &lozav1.CollectorStatusRequest{})
			require.NoError(t, err)
			assert.Equal(t, "ok", healthResp.Status)

			ingestResp, err := ingestClient.Ingest(callCtx, batch)
			require.NoError(t, err)
			assert.Equal(t, int64(1), ingestResp.Accepted)

			require.NoError(t, srv.Stop(context.Background()))
			select {
			case err := <-startErr:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("gRPC server did not stop cleanly")
			}
		})
	}
}
