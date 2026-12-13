package commands

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/astraive/loza/cli/internal/config"
)

func TestQuarantineCommandFailsFastWithoutHTTPRequests(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	ctx := context.Background()

	cases := []struct {
		name string
		args []string
	}{
		{name: "list", args: []string{"list"}},
		{name: "replay", args: []string{"replay", "evt_123"}},
		{name: "delete", args: []string{"delete", "evt_123"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := QuarantineCommand(ctx, cfg, tc.args)
			if err == nil {
				t.Fatalf("expected unsupported error for quarantine %s, got nil", tc.name)
			}
			msg := err.Error()
			if !strings.Contains(msg, "not supported over HTTP") {
				t.Fatalf("expected unsupported HTTP message, got %q", msg)
			}
			if !strings.Contains(msg, "schema.quarantine_path") {
				t.Fatalf("expected guidance pointing to schema.quarantine_path, got %q", msg)
			}
		})
	}

	if got := hits.Load(); got != 0 {
		t.Fatalf("expected 0 HTTP requests from quarantine commands, got %d", got)
	}
}

func TestQuarantineCommandValidatesSubcommandsAndUsage(t *testing.T) {
	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	ctx := context.Background()

	if err := QuarantineCommand(ctx, cfg, nil); err == nil || !strings.Contains(err.Error(), "expected subcommand") {
		t.Fatalf("expected missing subcommand error, got %v", err)
	}
	if err := QuarantineCommand(ctx, cfg, []string{"replay"}); err == nil || !strings.Contains(err.Error(), "usage: loza quarantine replay <id>") {
		t.Fatalf("expected replay usage error, got %v", err)
	}
	if err := QuarantineCommand(ctx, cfg, []string{"delete"}); err == nil || !strings.Contains(err.Error(), "usage: loza quarantine delete <id>") {
		t.Fatalf("expected delete usage error, got %v", err)
	}
	if err := QuarantineCommand(ctx, cfg, []string{"bogus"}); err == nil || !strings.Contains(err.Error(), "unknown quarantine subcommand") {
		t.Fatalf("expected unknown subcommand error, got %v", err)
	}
}
