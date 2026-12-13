package commands

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/astraive/loza/cli/internal/config"
)

func TestCollectorConfigForwardsExtraFlags(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantArgs []string
	}{
		{
			name:     "validate forwards -c flag",
			args:     []string{"config", "validate", "-c", "configs/loza.local.yaml"},
			wantArgs: []string{"config", "validate", "-c", "configs/loza.local.yaml"},
		},
		{
			name:     "print forwards -c flag",
			args:     []string{"config", "print", "-c", "configs/loza.local.yaml"},
			wantArgs: []string{"config", "print", "-c", "configs/loza.local.yaml"},
		},
		{
			name:     "validate without extra flags",
			args:     []string{"config", "validate"},
			wantArgs: []string{"config", "validate"},
		},
		{
			name:     "print without extra flags",
			args:     []string{"config", "print"},
			wantArgs: []string{"config", "print"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotRepo string
			var gotArgs []string
			orig := runCollectorCommand
			runCollectorCommand = func(_ context.Context, repoPath string, args []string) error {
				gotRepo = repoPath
				gotArgs = append([]string(nil), args...)
				return nil
			}
			defer func() { runCollectorCommand = orig }()

			cfg := config.Config{CollectorRepoPath: "./collector"}
			if err := CollectorCommand(context.Background(), cfg, tc.args); err != nil {
				t.Fatalf("CollectorCommand(%v) returned error: %v", tc.args, err)
			}
			if gotRepo != "./collector" {
				t.Fatalf("repoPath = %q, want %q", gotRepo, "./collector")
			}
			if !reflect.DeepEqual(gotArgs, tc.wantArgs) {
				t.Fatalf("args = %v, want %v", gotArgs, tc.wantArgs)
			}
		})
	}
}

func TestCollectorConfigRejectsMissingAndUnknownSubcommands(t *testing.T) {
	cfg := config.Config{CollectorRepoPath: "./collector"}

	if err := CollectorCommand(context.Background(), cfg, []string{"config"}); err == nil || !strings.Contains(err.Error(), "print") {
		t.Fatalf("expected missing subcommand error, got %v", err)
	}
	if err := CollectorCommand(context.Background(), cfg, []string{"config", "bogus"}); err == nil || !strings.Contains(err.Error(), "unknown config subcommand") {
		t.Fatalf("expected unknown subcommand error, got %v", err)
	}
}
