package auth

import (
	"context"
	"net"
	"testing"
	"time"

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

func TestExtractIPFromPeer_PrefersRightmostUntrustedXFF(t *testing.T) {
	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}

	newCtx := func(peerIP string, xffValues ...string) context.Context {
		ctx := peer.NewContext(context.Background(), &peer.Peer{
			Addr: &net.TCPAddr{IP: net.ParseIP(peerIP), Port: 1234},
		})
		md := metadata.New(nil)
		md.Append("x-forwarded-for", xffValues...)
		return metadata.NewIncomingContext(ctx, md)
	}

	tests := []struct {
		name   string
		peerIP string
		xff    []string
		want   string
	}{
		{
			name:   "spoofed allowed IP prepended in single header is ignored",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10, 198.51.100.20"},
			want:   "198.51.100.20",
		},
		{
			name:   "multiple x-forwarded-for metadata values scanned right to left",
			peerIP: "10.0.0.1",
			xff:    []string{"203.0.113.10", "198.51.100.20"},
			want:   "198.51.100.20",
		},
		{
			name:   "trusted proxy hops on the right are skipped across metadata entries",
			peerIP: "10.0.0.2",
			xff:    []string{"203.0.113.10, 198.51.100.20", "10.0.0.5, 10.0.0.6"},
			want:   "198.51.100.20",
		},
		{
			name:   "x-forwarded-for ignored from untrusted peer",
			peerIP: "198.51.100.20",
			xff:    []string{"203.0.113.10"},
			want:   "198.51.100.20",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := extractIPFromPeer(newCtx(tt.peerIP, tt.xff...), trusted); got != tt.want {
				t.Fatalf("extractIPFromPeer() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestGRPCAuthenticate_AllowedIPsRejectsSpoofedXFF(t *testing.T) {
	serverSecret := []byte("test-server-secret")
	store := grpcIPAllowlistStore(serverSecret) // allows 203.0.113.0/24
	cache := NewMemoryKeyCache(10*time.Second, 5*time.Second)
	defer cache.Close()
	trusted := []*net.IPNet{mustParseCIDR(t, "10.0.0.0/8")}

	makeCtx := func(xffValues ...string) context.Context {
		ctx := peer.NewContext(context.Background(), &peer.Peer{
			Addr: &net.TCPAddr{IP: net.ParseIP("10.0.0.1"), Port: 12345},
		})
		md := metadata.Pairs("authorization", "bearer lz_sec_live_kip1_testsecret")
		md.Append("x-forwarded-for", xffValues...)
		return metadata.NewIncomingContext(ctx, md)
	}

	t.Run("spoofed left-hand IP in single header rejected", func(t *testing.T) {
		ac, err := grpcAuthenticate(makeCtx("203.0.113.10, 198.51.100.20"), store, cache, serverSecret, NewKeyRateLimiter(), false, trusted)
		if ac != nil || status.Code(err) != codes.PermissionDenied {
			t.Fatalf("ac=%v err=%v; want nil context and PermissionDenied", ac, err)
		}
	})

	t.Run("spoofed earlier metadata value rejected", func(t *testing.T) {
		ac, err := grpcAuthenticate(makeCtx("203.0.113.10", "198.51.100.20"), store, cache, serverSecret, NewKeyRateLimiter(), false, trusted)
		if ac != nil || status.Code(err) != codes.PermissionDenied {
			t.Fatalf("ac=%v err=%v; want nil context and PermissionDenied", ac, err)
		}
	})

	t.Run("allowlisted rightmost untrusted IP accepted", func(t *testing.T) {
		ac, err := grpcAuthenticate(makeCtx("198.51.100.20", "203.0.113.42, 10.0.0.9"), store, cache, serverSecret, NewKeyRateLimiter(), false, trusted)
		if err != nil || ac == nil {
			t.Fatalf("want authenticated context, got ac=%v err=%v", ac, err)
		}
	})
}
