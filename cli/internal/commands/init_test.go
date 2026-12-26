package commands

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/astraive/loza/cli/internal/config"
	"gopkg.in/yaml.v3"
)

func validInitConfig() config.Config {
	return config.Config{
		CollectorRepoPath: "/collector",
		SpecRepoPath:      "/spec",
		CollectorURL:      "http://127.0.0.1:9308",
	}
}

// TestInitCommandRejectsInvalidValidationMode reproduces the reported defect:
// an invalid mode used to be written to the generated config, which the CLI
// later refused to load. It must now fail before any file is written.
func TestInitCommandRejectsInvalidValidationMode(t *testing.T) {
	target := filepath.Join(t.TempDir(), "config.yaml")

	err := InitCommand(validInitConfig(), []string{"--validation-mode", "bogus", target})
	if err == nil {
		t.Fatal("expected an error for an invalid validation mode")
	}
	if !strings.Contains(err.Error(), "validation_mode") {
		t.Fatalf("expected validation_mode error, got %v", err)
	}
	if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
		t.Fatalf("expected no config file to be written, got stat error %v", statErr)
	}
}

// TestInitCommandWritesValidValidationMode verifies that supported modes are
// normalized and persisted in a config that passes the same validation the
// loader applies.
func TestInitCommandWritesValidValidationMode(t *testing.T) {
	cases := []struct {
		flag string
		want string
	}{
		{"off", "off"},
		{"warn", "warn"},
		{"enforce", "enforce"},
		{"quarantine", "quarantine"},
		{"WARN", "warn"},
		{" quarantine ", "quarantine"},
	}

	for _, tc := range cases {
		t.Run(tc.flag, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "config.yaml")
			if err := InitCommand(validInitConfig(), []string{"--validation-mode", tc.flag, target}); err != nil {
				t.Fatalf("init with mode %q: %v", tc.flag, err)
			}

			raw, err := os.ReadFile(target)
			if err != nil {
				t.Fatalf("read generated config: %v", err)
			}
			var got config.Config
			if err := yaml.Unmarshal(raw, &got); err != nil {
				t.Fatalf("unmarshal generated config: %v", err)
			}
			if got.ValidationMode != tc.want {
				t.Fatalf("validation_mode = %q, want %q", got.ValidationMode, tc.want)
			}
			if err := config.Validate(got); err != nil {
				t.Fatalf("generated config fails validation: %v", err)
			}
		})
	}
}

func TestInitCommandRefusesToOverwriteExistingFile(t *testing.T) {
	target := filepath.Join(t.TempDir(), ".loza-cli.yaml")
	sentinel := "cortex:\n  api_key: super-secret-token\n"
	if err := os.WriteFile(target, []byte(sentinel), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}

	_, err := captureStdout(t, func() error {
		return InitCommand(config.Config{}, []string{target})
	})
	if err == nil {
		t.Fatalf("expected an error when target already exists")
	}
	if !strings.Contains(err.Error(), "--force") {
		t.Fatalf("expected error to mention --force, got %v", err)
	}

	raw, readErr := os.ReadFile(target)
	if readErr != nil {
		t.Fatalf("read target: %v", readErr)
	}
	if string(raw) != sentinel {
		t.Fatalf("target was modified without --force: got %q", string(raw))
	}
}

func TestInitCommandForceOverwritesExistingFile(t *testing.T) {
	target := filepath.Join(t.TempDir(), ".loza-cli.yaml")
	if err := os.WriteFile(target, []byte("old contents\n"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}

	_, err := captureStdout(t, func() error {
		return InitCommand(config.Config{CollectorURL: "http://127.0.0.1:9308"}, []string{"--force", target})
	})
	if err != nil {
		t.Fatalf("init with --force: %v", err)
	}

	raw, readErr := os.ReadFile(target)
	if readErr != nil {
		t.Fatalf("read target: %v", readErr)
	}
	if !strings.Contains(string(raw), "collector_url: http://127.0.0.1:9308") {
		t.Fatalf("target was not regenerated with --force: got %q", string(raw))
	}
}

func TestInitCommandCreatesNewFile(t *testing.T) {
	target := filepath.Join(t.TempDir(), ".loza-cli.yaml")

	_, err := captureStdout(t, func() error {
		return InitCommand(config.Config{CollectorURL: "http://127.0.0.1:9308"}, []string{target})
	})
	if err != nil {
		t.Fatalf("init new target: %v", err)
	}

	if _, statErr := os.Stat(target); statErr != nil {
		t.Fatalf("expected new target file: %v", statErr)
	}
}

func TestInitCommandStandaloneModeWithPythonSDK(t *testing.T) {
	dir := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	seedCfg := config.Config{
		CollectorRepoPath: "./collector",
		SpecRepoPath:      "./spec",
		CollectorURL:      "http://127.0.0.1:9308",
	}

	out, err := captureStdout(t, func() error {
		return InitCommand(seedCfg, []string{"--sdk", "py"})
	})
	if err != nil {
		t.Fatalf("InitCommand --sdk py: %v", err)
	}

	cliRaw, err := os.ReadFile(filepath.Join(dir, ".loza-cli.yaml"))
	if err != nil {
		t.Fatalf("read .loza-cli.yaml: %v", err)
	}
	var got config.Config
	if err := yaml.Unmarshal(cliRaw, &got); err != nil {
		t.Fatalf("unmarshal .loza-cli.yaml: %v", err)
	}
	if got.CollectorRepoPath != "" || got.SpecRepoPath != "" {
		t.Fatalf("expected empty repo paths in standalone mode, got collector=%q spec=%q", got.CollectorRepoPath, got.SpecRepoPath)
	}

	// Verify reloading via config.Load preserves empty repo paths (overrides defaults).
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, ".loza-cli.yaml"))
	t.Setenv("LOZA_CLI_DEFAULTS", "")
	loaded, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load() on standalone .loza-cli.yaml: %v", err)
	}
	if loaded.CollectorRepoPath != "" || loaded.SpecRepoPath != "" {
		t.Fatalf("config.Load() did not preserve empty standalone repo paths: collector=%q spec=%q", loaded.CollectorRepoPath, loaded.SpecRepoPath)
	}

	// Verify loza.local.yaml was scaffolded with loopback bind and ephemeral key warning.
	localRaw, err := os.ReadFile(filepath.Join(dir, "loza.local.yaml"))
	if err != nil {
		t.Fatalf("read loza.local.yaml: %v", err)
	}
	localText := string(localRaw)
	for _, want := range []string{
		"127.0.0.1:9308",
		"allow_ephemeral_key: true",
		"local development only",
		"enabled: false",
	} {
		if !strings.Contains(localText, want) {
			t.Fatalf("loza.local.yaml missing %q:\n%s", want, localText)
		}
	}

	// Verify stdout includes Python snippet and next steps.
	for _, want := range []string{
		"Python SDK quickstart",
		"import loza",
		"loza dev",
		"loza doctor --probe-ingest",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestInitCommandSDKOptionsAndValidation(t *testing.T) {
	cases := []struct {
		sdk  string
		want string
	}{
		{"go", "Go SDK quickstart"},
		{"python", "Python SDK quickstart"},
		{"py", "Python SDK quickstart"},
		{"rust", "Rust SDK quickstart"},
		{"js", "JavaScript/TypeScript SDK quickstart"},
	}
	for _, tc := range cases {
		t.Run(tc.sdk, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), ".loza-cli.yaml")
			out, err := captureStdout(t, func() error {
				return InitCommand(validInitConfig(), []string{"--sdk", tc.sdk, target})
			})
			if err != nil {
				t.Fatalf("InitCommand --sdk %s: %v", tc.sdk, err)
			}
			if !strings.Contains(out, tc.want) {
				t.Fatalf("stdout missing %q for --sdk %s:\n%s", tc.want, tc.sdk, out)
			}
		})
	}

	t.Run("invalid sdk", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, ".loza-cli.yaml")
		err := InitCommand(validInitConfig(), []string{"--sdk", "cobol", target})
		if err == nil || !strings.Contains(err.Error(), "unsupported --sdk") {
			t.Fatalf("expected unsupported --sdk error, got %v", err)
		}
		if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
			t.Fatalf("expected no config file on invalid --sdk, stat err = %v", statErr)
		}
	})

	t.Run("collector-config none skips scaffold", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, ".loza-cli.yaml")
		if _, err := captureStdout(t, func() error {
			return InitCommand(validInitConfig(), []string{"--collector-config", "none", target})
		}); err != nil {
			t.Fatalf("InitCommand --collector-config none: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "loza.local.yaml")); !os.IsNotExist(statErr) {
			t.Fatalf("expected loza.local.yaml to be skipped when --collector-config=none, stat err = %v", statErr)
		}
	})
}

func TestInitCommandMonorepoModePreservesRepoPaths(t *testing.T) {
	dir := t.TempDir()
	collectorDir := filepath.Join(dir, "collector", "cmd", "loza-collector")
	if err := os.MkdirAll(collectorDir, 0o755); err != nil {
		t.Fatalf("mkdir collector: %v", err)
	}
	if err := os.WriteFile(filepath.Join(collectorDir, "main.go"), []byte("package main\n"), 0o600); err != nil {
		t.Fatalf("write main.go: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "spec"), 0o755); err != nil {
		t.Fatalf("mkdir spec: %v", err)
	}

	target := filepath.Join(dir, ".loza-cli.yaml")
	seedCfg := config.Config{
		CollectorRepoPath: "collector",
		SpecRepoPath:      "spec",
		CollectorURL:      "http://127.0.0.1:9308",
	}

	if _, err := captureStdout(t, func() error {
		return InitCommand(seedCfg, []string{target})
	}); err != nil {
		t.Fatalf("InitCommand in monorepo dir: %v", err)
	}

	raw, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read .loza-cli.yaml: %v", err)
	}
	var got config.Config
	if err := yaml.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal .loza-cli.yaml: %v", err)
	}
	if got.CollectorRepoPath != "./collector" {
		t.Fatalf("collector_repo_path = %q, want ./collector", got.CollectorRepoPath)
	}
	if got.SpecRepoPath != "./spec" {
		t.Fatalf("spec_repo_path = %q, want ./spec", got.SpecRepoPath)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "loza.local.yaml")); !os.IsNotExist(statErr) {
		t.Fatalf("expected monorepo init not to scaffold loza.local.yaml by default, stat err = %v", statErr)
	}
}
