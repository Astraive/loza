package auth

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// TestExtractIPFromPeer_XRealIPValidatedAndCanonicalized is a regression test
// for the same X-Real-IP allowlist bypass in the gRPC path: the x-real-ip
// metadata value must be validated and canonicalized, never returned verbatim.
func TestExtractIPFromPeer_XRealIPValidatedAndCanonicalized(t *testing.T) {
	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}

	newCtx := func(peerIP, xri string) context.Context {
		ctx := peer.NewContext(context.Background(), &peer.Peer{
			Addr: &net.TCPAddr{IP: net.ParseIP(peerIP), Port: 1234},
		})
		md := metadata.Pairs("x-real-ip", xri)
		return metadata.NewIncomingContext(ctx, md)
	}

	tests := []struct {
		name   string
		peerIP string
		xri    string
		want   string
	}{
		{"valid x-real-ip is returned", "10.0.0.1", "203.0.113.5", "203.0.113.5"},
		{"valid x-real-ip is canonicalized", "10.0.0.1", "2001:0db8:0000::1", "2001:db8::1"},
		{"malformed x-real-ip falls back to peer", "10.0.0.1", "not-an-ip", "10.0.0.1"},
		{"x-real-ip ignored for untrusted peer", "192.0.2.10", "203.0.113.5", "192.0.2.10"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := extractIPFromPeer(newCtx(tt.peerIP, tt.xri), trusted); got != tt.want {
				t.Errorf("extractIPFromPeer() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestExtractIPFromPeer_PrefersRightmostUntrustedXFF verifies that gRPC
// x-forwarded-for metadata is scanned right-to-left across all metadata
// headers, matching HTTP extractIP so a client cannot spoof AllowedIPs by
// prepending an allowlisted address.
func TestExtractIPFromPeer_PrefersRightmostUntrustedXFF(t *testing.T) {
	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}

	tests := []struct {
		name   string
		peerIP string
		xff    []string
		xri    string
		want   string
	}{
		{
			name:   "spoofed allowed IP prepended is ignored",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10, 198.51.100.20"},
			want:   "198.51.100.20",
		},
		{
			name:   "several spoofed entries prepended are ignored",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10, 203.0.113.11, 198.51.100.20"},
			want:   "198.51.100.20",
		},
		{
			name:   "single trusted proxy hop on the right is skipped",
			peerIP: "10.0.0.2",
			xff:    []string{"198.51.100.20, 10.0.0.5"},
			want:   "198.51.100.20",
		},
		{
			name:   "multiple trusted proxy hops on the right are skipped",
			peerIP: "10.0.0.2",
			xff:    []string{"203.0.113.10, 198.51.100.20, 10.0.0.5, 10.0.0.6"},
			want:   "198.51.100.20",
		},
		{
			name:   "repeated x-forwarded-for metadata headers preserve right-to-left order",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10", "198.51.100.20"},
			want:   "198.51.100.20",
		},
		{
			name:   "repeated x-forwarded-for headers with trailing trusted proxy hops",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10, 198.51.100.20", "10.0.0.5, 10.0.0.6"},
			want:   "198.51.100.20",
		},
		{
			name:   "invalid rightmost entry is skipped",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10, not-an-ip"},
			want:   "203.0.113.10",
		},
		{
			name:   "all trusted proxy entries fall through to x-real-ip",
			peerIP: "10.0.0.1",
			xff:    []string{"10.0.0.5, 10.0.0.6"},
			xri:    "198.51.100.99",
			want:   "198.51.100.99",
		},
		{
			name:   "all malformed entries without x-real-ip fall back to peer",
			peerIP: "10.0.0.1",
			xff:    []string{"not-an-ip, also-bad"},
			want:   "10.0.0.1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := peer.NewContext(context.Background(), &peer.Peer{
				Addr: &net.TCPAddr{IP: net.ParseIP(tt.peerIP), Port: 1234},
			})
			md := metadata.MD{}
			if len(tt.xff) > 0 {
				md.Append("x-forwarded-for", tt.xff...)
			}
			if tt.xri != "" {
				md.Set("x-real-ip", tt.xri)
			}
			ctx = metadata.NewIncomingContext(ctx, md)

			if got := extractIPFromPeer(ctx, trusted); got != tt.want {
				t.Fatalf("extractIPFromPeer() = %q, want %q (xff=%v)", got, tt.want, tt.xff)
			}
		})
	}
}

func TestExtractIPFromPeer_XFFIgnoredFromUntrustedPeer(t *testing.T) {
	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}
	ctx := peer.NewContext(context.Background(), &peer.Peer{
		Addr: &net.TCPAddr{IP: net.ParseIP("198.51.100.20"), Port: 1234},
	})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-forwarded-for", "203.0.113.10"))

	if got := extractIPFromPeer(ctx, trusted); got != "198.51.100.20" {
		t.Fatalf("extractIPFromPeer() = %q, want direct peer 198.51.100.20", got)
	}
}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f *fakeServerStream) Context() context.Context {
	return f.ctx
}

// TestGRPCInterceptors_AllowedIPsRejectsSpoofedXFF verifies both unary and
// stream gRPC auth interceptors reject spoofed x-forwarded-for prefixes with
// codes.PermissionDenied while allowing genuine allowlisted clients.
func TestGRPCInterceptors_AllowedIPsRejectsSpoofedXFF(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := &ipOnlyStore{record: &KeyRecord{
		ID:         "id_ip1",
		KeyID:      "kip1",
		Kind:       KeyKindSecret,
		Roles:      []Role{RoleIngestServer},
		SecretHash: HashSecret("ipsecret", serverSecret),
		AllowedIPs: []string{"203.0.113.10"},
	}}
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()

	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}
	unary := UnaryAuthInterceptor(store, cache, serverSecret, GRPCWithTrustedProxies(trusted))
	stream := StreamAuthInterceptor(store, cache, serverSecret, GRPCWithTrustedProxies(trusted))

	buildCtx := func(xff ...string) context.Context {
		ctx := peer.NewContext(context.Background(), &peer.Peer{
			Addr: &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 1234},
		})
		md := metadata.Pairs("authorization", "Bearer lz_sec_live_kip1_ipsecret")
		md.Append("x-forwarded-for", xff...)
		return metadata.NewIncomingContext(ctx, md)
	}

	tests := []struct {
		name     string
		xff      []string
		wantCode codes.Code
	}{
		{
			name:     "spoofed allowed IP prepended in single header is rejected",
			xff:      []string{"203.0.113.10, 198.51.100.20"},
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "spoofed allowed IP in first repeated header is rejected",
			xff:      []string{"203.0.113.10", "198.51.100.20"},
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "spoofed allowed IP with trailing trusted proxy hops is rejected",
			xff:      []string{"203.0.113.10, 198.51.100.20, 10.0.0.5"},
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "rightmost untrusted IP in allowlist is accepted",
			xff:      []string{"198.51.100.20, 203.0.113.10, 10.0.0.5"},
			wantCode: codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run("unary/"+tt.name, func(t *testing.T) {
			called := false
			_, err := unary(buildCtx(tt.xff...), nil, &grpc.UnaryServerInfo{FullMethod: "/loza.core.LozaIngest/Ingest"}, func(context.Context, any) (any, error) {
				called = true
				return "ok", nil
			})
			if status.Code(err) != tt.wantCode {
				t.Fatalf("unary error code = %v, want %v (err=%v)", status.Code(err), tt.wantCode, err)
			}
			if wantCalled := tt.wantCode == codes.OK; called != wantCalled {
				t.Fatalf("unary handler called = %v, want %v", called, wantCalled)
			}
		})

		t.Run("stream/"+tt.name, func(t *testing.T) {
			called := false
			ss := &fakeServerStream{ctx: buildCtx(tt.xff...)}
			err := stream(nil, ss, &grpc.StreamServerInfo{FullMethod: "/loza.core.LozaIngest/IngestStream"}, func(any, grpc.ServerStream) error {
				called = true
				return nil
			})
			if status.Code(err) != tt.wantCode {
				t.Fatalf("stream error code = %v, want %v (err=%v)", status.Code(err), tt.wantCode, err)
			}
			if wantCalled := tt.wantCode == codes.OK; called != wantCalled {
				t.Fatalf("stream handler called = %v, want %v", called, wantCalled)
			}
		})
	}
}
