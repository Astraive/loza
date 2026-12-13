package auth

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// grpcAuthContext builds an incoming gRPC context with a bearer credential and
// a peer whose remote address is the given IP.
func grpcAuthContext(remoteIP, token string) context.Context {
	ctx := peer.NewContext(context.Background(), &peer.Peer{
		Addr: &net.TCPAddr{IP: net.ParseIP(remoteIP), Port: 12345},
	})
	return metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "bearer "+token))
}

func grpcIPAllowlistStore(serverSecret []byte) *testKeyStore {
	return &testKeyStore{keys: map[string]*KeyRecord{
		"kip1": {
			ID:         "id_ip1",
			OrgID:      "org_1",
			ProjectID:  "proj_1",
			KeyID:      "kip1",
			SecretHash: HashSecret("testsecret", serverSecret),
			Kind:       KeyKindSecret,
			Roles:      []Role{RoleIngestServer},
			AllowedIPs: []string{"203.0.113.0/24"},
		},
	}}
}

// TestGRPCAuthenticate_AllowedIPsEnforced is a regression test for the defect
// where the gRPC AuthContext literal omitted AllowedIPs, leaving the IP check
// dead and letting any IP use a per-key IP-allowlisted credential over gRPC.
func TestGRPCAuthenticate_AllowedIPsEnforced(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := grpcIPAllowlistStore(serverSecret)
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()
	rateLimiter := NewKeyRateLimiter()

	t.Run("disallowed IP rejected", func(t *testing.T) {
		ctx := grpcAuthContext("198.51.100.7", "lz_sec_live_kip1_testsecret")
		ac, err := grpcAuthenticate(ctx, store, cache, serverSecret, rateLimiter, false, nil)
		if ac != nil || status.Code(err) != codes.PermissionDenied {
			t.Fatalf("ac=%v err=%v; want nil context and PermissionDenied", ac, err)
		}
	})

	t.Run("allowed IP accepted and allowlist propagated", func(t *testing.T) {
		ctx := grpcAuthContext("203.0.113.42", "lz_sec_live_kip1_testsecret")
		ac, err := grpcAuthenticate(ctx, store, cache, serverSecret, rateLimiter, false, nil)
		if err != nil || ac == nil {
			t.Fatalf("want authenticated context, got ac=%v err=%v", ac, err)
		}
		if len(ac.AllowedIPs) == 0 {
			t.Fatal("AuthContext did not carry AllowedIPs from the key record")
		}
	})
}

func TestGRPCAuthenticatePropagatesCollectorGrants(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	keyID := "kgrpc1"
	store := &testKeyStore{
		keys: map[string]*KeyRecord{
			keyID: {
				ID:         "id_grpc1",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      keyID,
				SecretHash: HashSecret("testsecret", serverSecret),
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleIngestServer},
				CollectorGrants: []CollectorGrant{{
					Collector:    "payments",
					Environments: []string{"prod"},
					Permissions:  map[Permission]bool{PermEventsWrite: true},
				}},
			},
		},
	}

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_"+keyID+"_testsecret",
	))
	ac, err := grpcAuthenticate(ctx, store, nil, serverSecret, nil, false, nil)
	if err != nil {
		t.Fatalf("grpcAuthenticate() unexpected error: %v", err)
	}
	if ac == nil {
		t.Fatal("grpcAuthenticate() returned nil auth context")
	}

	if !ac.AuthorizesCollector("payments", "prod", PermEventsWrite) {
		t.Fatal("gRPC auth context must authorize the configured collector grant")
	}
	if ac.AuthorizesCollector("analytics", "prod", PermEventsWrite) {
		t.Fatal("gRPC auth context must deny a different collector")
	}
	if ac.AuthorizesCollector("payments", "prod", PermEventsRead) {
		t.Fatal("gRPC auth context must deny an ungranted permission")
	}

	// Grants must be defensively cloned, matching the HTTP middleware path,
	// so mutating the stored record cannot change authorization decisions.
	store.keys[keyID].CollectorGrants[0].Permissions[PermEventsWrite] = false
	if !ac.AuthorizesCollector("payments", "prod", PermEventsWrite) {
		t.Fatal("gRPC auth context must not alias the stored collector grant")
	}
}

// TestGRPCAuthenticate_RejectedLocalDevKeyNotLogged verifies that rejecting a
// local dev key does not write any of the raw credential (including the secret
// component) to the logs. Only the rejection reason should be emitted, matching
// the HTTP middleware path.
func TestGRPCAuthenticate_RejectedLocalDevKeyNotLogged(t *testing.T) {
	const localKey = "lz_local_dev_LEAKMEsecretmaterial"
	// The raw key's first 20 chars are "lz_local_dev_LEAKMEs",
	// which previously leaked the "LEAKMEs" secret fragment to logs.

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	previous := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(previous) })

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer "+localKey,
	))

	_, err := grpcAuthenticate(ctx, &testKeyStore{}, nil, []byte("test-server-secret"), NewKeyRateLimiter(), false, nil)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("error code = %v, want %v (err=%v)", status.Code(err), codes.PermissionDenied, err)
	}

	output := logs.String()
	if !strings.Contains(output, "local dev key rejected") {
		t.Fatalf("expected rejection reason in logs, got %q", output)
	}
	// No portion of the raw credential or its secret may be logged.
	for _, leaked := range []string{localKey, "LEAKMEsecretmaterial", "LEAKMEs", "key="} {
		if strings.Contains(output, leaked) {
			t.Errorf("log output contains key material %q: %q", leaked, output)
		}
	}
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *fakeServerStream) Context() context.Context { return f.ctx }

func TestGRPCAuthInterceptors_EnforceWritePermissionsOnIngestMethods(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := &testKeyStore{
		keys: map[string]*KeyRecord{
			"kro1": {
				ID:         "id_ro1",
				KeyID:      "kro1",
				SecretHash: HashSecret("rosecret", serverSecret),
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleProjectReadonly},
			},
			"kw1": {
				ID:         "id_w1",
				KeyID:      "kw1",
				SecretHash: HashSecret("wsecret", serverSecret),
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleIngestServer},
			},
			"kgrantw": {
				ID:         "id_gw",
				KeyID:      "kgrantw",
				SecretHash: HashSecret("gwsecret", serverSecret),
				Kind:       KeyKindSecret,
				CollectorGrants: []CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"production"},
					Permissions:  map[Permission]bool{PermEventsWrite: true},
				}},
			},
			"kgrantr": {
				ID:         "id_gr",
				KeyID:      "kgrantr",
				SecretHash: HashSecret("grsecret", serverSecret),
				Kind:       KeyKindSecret,
				CollectorGrants: []CollectorGrant{{
					Collector:    "orders",
					Environments: []string{"production"},
					Permissions:  map[Permission]bool{PermEventsRead: true},
				}},
			},
		},
	}

	unary := UnaryAuthInterceptor(store, nil, serverSecret)
	stream := StreamAuthInterceptor(store, nil, serverSecret)

	unaryIngestMethods := []string{
		"/loza.core.LogIngest/Push",
		"/loza.core.LozaIngest/Ingest",
		"/loza.core.CollectorIngest/Ingest",
		"/opentelemetry.proto.collector.logs.v1.LogsService/Export",
	}
	healthMethods := []string{
		"/loza.core.CollectorService/Health",
		"/loza.core.CollectorService/Ready",
		"/loza.core.CollectorIngest/Ping",
	}
	streamIngestMethods := []string{
		"/loza.core.LozaIngest/IngestStream",
		"/loza.core.CollectorIngest/IngestStream",
	}

	for _, method := range unaryIngestMethods {
		t.Run("unary readonly rejected "+method, func(t *testing.T) {
			called := false
			ctx := grpcAuthContext("127.0.0.1", "lz_sec_live_kro1_rosecret")
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, interface{}) (interface{}, error) {
				called = true
				return "ok", nil
			})
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("method %s: code = %v, want PermissionDenied (err=%v)", method, status.Code(err), err)
			}
			if called {
				t.Fatalf("method %s: handler was invoked for read-only key", method)
			}
		})

		t.Run("unary roleless read-only grant rejected "+method, func(t *testing.T) {
			ctx := grpcAuthContext("127.0.0.1", "lz_sec_live_kgrantr_grsecret")
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, interface{}) (interface{}, error) {
				return "ok", nil
			})
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("method %s: code = %v, want PermissionDenied (err=%v)", method, status.Code(err), err)
			}
		})

		t.Run("unary write key allowed "+method, func(t *testing.T) {
			ctx := grpcAuthContext("127.0.0.1", "lz_sec_live_kw1_wsecret")
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, interface{}) (interface{}, error) {
				return "ok", nil
			})
			if err != nil {
				t.Fatalf("method %s: unexpected error for write key: %v", method, err)
			}
		})

		t.Run("unary roleless write grant allowed "+method, func(t *testing.T) {
			ctx := grpcAuthContext("127.0.0.1", "lz_sec_live_kgrantw_gwsecret")
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, interface{}) (interface{}, error) {
				return "ok", nil
			})
			if err != nil {
				t.Fatalf("method %s: unexpected error for write grant key: %v", method, err)
			}
		})
	}

	for _, method := range healthMethods {
		t.Run("unary readonly allowed on health/ping "+method, func(t *testing.T) {
			ctx := grpcAuthContext("127.0.0.1", "lz_sec_live_kro1_rosecret")
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, interface{}) (interface{}, error) {
				return "ok", nil
			})
			if err != nil {
				t.Fatalf("method %s: expected health/ping to succeed for read-only key, got %v", method, err)
			}
		})
	}

	for _, method := range streamIngestMethods {
		t.Run("stream readonly rejected "+method, func(t *testing.T) {
			called := false
			ss := &fakeServerStream{ctx: grpcAuthContext("127.0.0.1", "lz_sec_live_kro1_rosecret")}
			err := stream(nil, ss, &grpc.StreamServerInfo{FullMethod: method}, func(interface{}, grpc.ServerStream) error {
				called = true
				return nil
			})
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("method %s: code = %v, want PermissionDenied (err=%v)", method, status.Code(err), err)
			}
			if called {
				t.Fatalf("method %s: stream handler was invoked for read-only key", method)
			}
		})

		t.Run("stream write key allowed "+method, func(t *testing.T) {
			ss := &fakeServerStream{ctx: grpcAuthContext("127.0.0.1", "lz_sec_live_kw1_wsecret")}
			err := stream(nil, ss, &grpc.StreamServerInfo{FullMethod: method}, func(interface{}, grpc.ServerStream) error {
				return nil
			})
			if err != nil {
				t.Fatalf("method %s: unexpected error for write key: %v", method, err)
			}
		})
	}
}

func TestUnaryAuthInterceptor_OTLPRBACPermissions(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := &testKeyStore{
		keys: map[string]*KeyRecord{
			"kserver": {
				ID:         "id_server",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kserver",
				SecretHash: HashSecret("secret", serverSecret),
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleIngestServer},
			},
			"kclient": {
				ID:         "id_client",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kclient",
				SecretHash: HashSecret("secret", serverSecret),
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleClient},
			},
			"kreadonly": {
				ID:         "id_ro",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kreadonly",
				SecretHash: HashSecret("secret", serverSecret),
				Kind:       KeyKindSecret,
				Roles:      []Role{RoleProjectReadonly},
			},
		},
	}

	interceptor := UnaryAuthInterceptor(store, nil, serverSecret)
	okHandler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return "ok", nil
	}

	methods := []string{
		"/opentelemetry.proto.collector.logs.v1.LogsService/Export",
		"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
		"/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
	}

	tests := []struct {
		name     string
		keyID    string
		method   string
		wantCode codes.Code
	}{
		{name: "ingest_server logs allowed", keyID: "kserver", method: methods[0], wantCode: codes.OK},
		{name: "ingest_server traces allowed", keyID: "kserver", method: methods[1], wantCode: codes.OK},
		{name: "ingest_server metrics allowed", keyID: "kserver", method: methods[2], wantCode: codes.OK},
		{name: "client logs allowed", keyID: "kclient", method: methods[0], wantCode: codes.OK},
		{name: "client traces denied", keyID: "kclient", method: methods[1], wantCode: codes.PermissionDenied},
		{name: "client metrics denied", keyID: "kclient", method: methods[2], wantCode: codes.PermissionDenied},
		{name: "readonly logs denied", keyID: "kreadonly", method: methods[0], wantCode: codes.PermissionDenied},
		{name: "readonly traces denied", keyID: "kreadonly", method: methods[1], wantCode: codes.PermissionDenied},
		{name: "readonly metrics denied", keyID: "kreadonly", method: methods[2], wantCode: codes.PermissionDenied},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
				"authorization", "Bearer lz_sec_live_"+tc.keyID+"_secret",
			))
			_, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: tc.method}, okHandler)
			if status.Code(err) != tc.wantCode {
				t.Fatalf("method %s with key %s: code = %v, want %v (err=%v)", tc.method, tc.keyID, status.Code(err), tc.wantCode, err)
			}
		})
	}
}
