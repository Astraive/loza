package commands

import (
	"context"
	"errors"
	"os"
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

func TestResolveCollectorCommandPrefersSourceCheckout(t *testing.T) {
	repoDir := t.TempDir()
	mainPath := filepath.Join(repoDir, "cmd", "loza-collector", "main.go")
	if err := os.MkdirAll(filepath.Dir(mainPath), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(mainPath, []byte("package main\n"), 0o600); err != nil {
		t.Fatalf("write main.go: %v", err)
	}

	lookPathCalled := false
	cmd, err := resolveCollectorCommand(
		context.Background(),
		config.Config{CollectorRepoPath: repoDir},
		func(string) (string, error) {
			lookPathCalled = true
			return "/usr/local/bin/loza-collector", nil
		},
	)
	if err != nil {
		t.Fatalf("resolveCollectorCommand: %v", err)
	}
	if lookPathCalled {
		t.Fatal("expected source checkout to take precedence over PATH lookup")
	}
	if cmd.Dir != repoDir {
		t.Fatalf("cmd.Dir = %q, want %q", cmd.Dir, repoDir)
	}
	wantArgs := []string{"go", "run", "./cmd/loza-collector", "--dev"}
	if len(cmd.Args) != len(wantArgs) {
		t.Fatalf("cmd.Args = %v, want %v", cmd.Args, wantArgs)
	}
	for i := range wantArgs {
		if cmd.Args[i] != wantArgs[i] {
			t.Fatalf("cmd.Args[%d] = %q, want %q (full: %v)", i, cmd.Args[i], wantArgs[i], cmd.Args)
		}
	}
}

func TestResolveCollectorCommandFallsBackToPathBinary(t *testing.T) {
	cmd, err := resolveCollectorCommand(
		context.Background(),
		config.Config{CollectorRepoPath: filepath.Join(t.TempDir(), "missing")},
		func(name string) (string, error) {
			if name != "loza-collector" {
				t.Fatalf("lookPath called with %q, want loza-collector", name)
			}
			return "/usr/local/bin/loza-collector", nil
		},
	)
	if err != nil {
		t.Fatalf("resolveCollectorCommand: %v", err)
	}
	if cmd.Dir != "" {
		t.Fatalf("cmd.Dir = %q, want empty", cmd.Dir)
	}
	wantArgs := []string{"/usr/local/bin/loza-collector", "run", "--dev"}
	if len(cmd.Args) != len(wantArgs) {
		t.Fatalf("cmd.Args = %v, want %v", cmd.Args, wantArgs)
	}
	for i := range wantArgs {
		if cmd.Args[i] != wantArgs[i] {
			t.Fatalf("cmd.Args[%d] = %q, want %q (full: %v)", i, cmd.Args[i], wantArgs[i], cmd.Args)
		}
	}
}

func TestResolveCollectorCommandReturnsActionableErrorWhenMissing(t *testing.T) {
	_, err := resolveCollectorCommand(
		context.Background(),
		config.Config{CollectorRepoPath: filepath.Join(t.TempDir(), "missing")},
		func(string) (string, error) {
			return "", errors.New("not found")
		},
	)
	if err == nil {
		t.Fatal("expected error when neither source checkout nor PATH binary exists")
	}
	msg := err.Error()
	if !strings.Contains(msg, "loza-collector") || !strings.Contains(msg, "docker run") {
		t.Fatalf("expected actionable error mentioning loza-collector and docker run, got: %s", msg)
	}
}
