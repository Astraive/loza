package commands

import (
	"context"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/cli/internal/config"
)

func TestCollectorDevCmdUsesRelativePackageAndConfigPaths(t *testing.T) {
	cfg := config.Config{CollectorRepoPath: "./collector"}
	cmd := collectorDevCmd(context.Background(), cfg)

	if cmd.Dir != "./collector" {
		t.Fatalf("cmd.Dir = %q, want %q", cmd.Dir, "./collector")
	}
	wantArgs := []string{"go", "run", "./cmd/loza-collector", "run", "-c", filepath.Join("configs", "loza.local.yaml")}
	if !reflect.DeepEqual(cmd.Args, wantArgs) {
		t.Fatalf("cmd.Args = %v, want %v", cmd.Args, wantArgs)
	}
}

func TestCortexDevCmdUsesRelativePackageAndConfigPaths(t *testing.T) {
	cfg := config.Config{CortexRepoPath: "./cortex"}
	cmd := cortexDevCmd(context.Background(), cfg)

	if cmd.Dir != "./cortex" {
		t.Fatalf("cmd.Dir = %q, want %q", cmd.Dir, "./cortex")
	}
	wantArgs := []string{"go", "run", "./cmd/server", "--config", filepath.Join("configs", "local", "config.yaml")}
	if !reflect.DeepEqual(cmd.Args, wantArgs) {
		t.Fatalf("cmd.Args = %v, want %v", cmd.Args, wantArgs)
	}
}

func TestBuildCortexServerArgsDefaultsToLocalConfig(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want []string
	}{
		{
			name: "no args injects local config",
			args: nil,
			want: []string{"--config", filepath.Join("configs", "local", "config.yaml")},
		},
		{
			name: "extra non-config flags preserve args after local config",
			args: []string{"--log-level", "debug"},
			want: []string{"--config", filepath.Join("configs", "local", "config.yaml"), "--log-level", "debug"},
		},
		{
			name: "explicit --config is honored",
			args: []string{"--config", "configs/loza-cortex.defaults.yaml"},
			want: []string{"--config", "configs/loza-cortex.defaults.yaml"},
		},
		{
			name: "explicit -config is honored",
			args: []string{"-config", "configs/loza-cortex.defaults.yaml"},
			want: []string{"-config", "configs/loza-cortex.defaults.yaml"},
		},
		{
			name: "explicit --config= is honored",
			args: []string{"--config=custom.yaml"},
			want: []string{"--config=custom.yaml"},
		},
		{
			name: "explicit --dev is honored without injecting config",
			args: []string{"--dev"},
			want: []string{"--dev"},
		},
		{
			name: "explicit -dev is honored without injecting config",
			args: []string{"-dev"},
			want: []string{"-dev"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildCortexServerArgs(tc.args)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("buildCortexServerArgs(%v) = %v, want %v", tc.args, got, tc.want)
			}
		})
	}
}

// startLongRunningCollector starts a stand-in for the collector server: a
// single process that never exits on its own and ignores SIGTERM/INT, so only
// an explicit Kill (before Wait) can make Wait return.
func startLongRunningCollector(t *testing.T) *exec.Cmd {
	t.Helper()
	cmd := exec.Command("sh", "-c", "trap '' TERM INT; exec sleep 600")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start long-running collector: %v", err)
	}
	return cmd
}

// TestSuperviseDevStopsCollectorAfterCortexExits reproduces MASS-0025: after
// cortex exits, a long-running collector used to be left blocked in Wait with
// an unreachable kill defer, so the command hung and leaked the process.
func TestSuperviseDevStopsCollectorAfterCortexExits(t *testing.T) {
	collector := startLongRunningCollector(t)
	cortex := exec.Command("sh", "-c", "exit 0")

	done := make(chan error, 1)
	go func() { done <- superviseDev(collector, cortex) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("superviseDev returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("superviseDev hung: collector was not killed after cortex exited")
	}

	if collector.ProcessState == nil {
		t.Fatal("collector was not reaped by Cmd.Wait")
	}
}

// TestSuperviseDevStopsCollectorWhenCortexFails verifies the error path also
// tears down and reaps the collector exactly once.
func TestSuperviseDevStopsCollectorWhenCortexFails(t *testing.T) {
	collector := startLongRunningCollector(t)
	cortex := exec.Command("sh", "-c", "echo cortex failed >&2; exit 7")

	done := make(chan error, 1)
	go func() { done <- superviseDev(collector, cortex) }()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "run cortex") {
			t.Fatalf("expected cortex error, got %v", err)
		}
		for _, hint := range []string{"configs/local/config.yaml", "--dev", "CORTEX_API_KEYS"} {
			if !strings.Contains(err.Error(), hint) {
				t.Fatalf("superviseDev error %q missing remediation hint %q", err.Error(), hint)
			}
		}
	case <-time.After(10 * time.Second):
		t.Fatal("superviseDev hung on the cortex error path")
	}

	if collector.ProcessState == nil {
		t.Fatal("collector was not reaped by Cmd.Wait on the cortex error path")
	}
}
