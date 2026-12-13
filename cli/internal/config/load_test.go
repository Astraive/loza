package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultReturnsErrorOnMissingDefaults(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
	t.Setenv("LOZA_CLI_DEFAULTS", missing)

	cfg, err := Default()
	if err == nil {
		t.Fatalf("Default() with missing defaults file: expected error, got nil (cfg=%+v)", cfg)
	}
}

func TestDefaultReturnsErrorOnMalformedDefaults(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	if err := os.WriteFile(defaultsPath, []byte("collector_url: [unterminated\n"), 0o600); err != nil {
		t.Fatalf("write malformed defaults: %v", err)
	}
	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)

	cfg, err := Default()
	if err == nil {
		t.Fatalf("Default() with malformed defaults file: expected error, got nil (cfg=%+v)", cfg)
	}
}

func TestDefaultLoadsDefaults(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: defaults-collector\n"+
		"spec_repo_path: defaults-spec\n"+
		"collector_url: http://defaults:9308\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)

	cfg, err := Default()
	if err != nil {
		t.Fatalf("Default(): %v", err)
	}
	if cfg.CollectorRepoPath != "defaults-collector" {
		t.Fatalf("collector repo path = %q, want defaults-collector", cfg.CollectorRepoPath)
	}
	if cfg.SpecRepoPath != "defaults-spec" {
		t.Fatalf("spec repo path = %q, want defaults-spec", cfg.SpecRepoPath)
	}
}

func TestLoadUsesDefaultsThenUserConfig(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	userPath := filepath.Join(dir, ".loza-cli.yaml")

	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: defaults-collector\n"+
		"spec_repo_path: defaults-spec\n"+
		"collector_url: http://defaults:9308\n"+
		"duckdb_path: defaults.db\n"+
		"spool_dir: defaults-spool\n"+
		"spool_file: defaults.ndjson\n"+
		"dlq_path: defaults-dlq.ndjson\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	if err := os.WriteFile(userPath, []byte("collector_url: http://user:9308\n"), 0o600); err != nil {
		t.Fatalf("write user config: %v", err)
	}

	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", userPath)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.CollectorURL != "http://user:9308" {
		t.Fatalf("collector url = %q, want user override", cfg.CollectorURL)
	}
	if cfg.DuckDBPath != "defaults.db" {
		t.Fatalf("duckdb path = %q, want defaults fallback", cfg.DuckDBPath)
	}
}

func TestLoadAllowsEmptyRepoPathsWhenCollectorURLSet(t *testing.T) {
	tests := []struct {
		name   string
		config string
	}{
		{
			name: "empty collector repo path",
			config: "" +
				"collector_repo_path: \"\"\n" +
				"spec_repo_path: defaults-spec\n" +
				"collector_url: http://defaults:9308\n",
		},
		{
			name: "empty spec repo path",
			config: "" +
				"collector_repo_path: defaults-collector\n" +
				"spec_repo_path: \"\"\n" +
				"collector_url: http://defaults:9308\n",
		},
		{
			name: "both repo paths empty",
			config: "" +
				"collector_repo_path: \"\"\n" +
				"spec_repo_path: \"\"\n" +
				"collector_url: http://defaults:9308\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")

			if err := os.WriteFile(defaultsPath, []byte(tt.config), 0o600); err != nil {
				t.Fatalf("write defaults: %v", err)
			}

			t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
			t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, ".loza-cli.yaml"))

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load() unexpected error for standalone config: %v", err)
			}
			if cfg.CollectorURL != "http://defaults:9308" {
				t.Fatalf("collector url = %q, want http://defaults:9308", cfg.CollectorURL)
			}
		})
	}
}

func TestLoadRejectsEmptyCollectorURL(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	if err := os.WriteFile(defaultsPath, []byte("collector_url: \"\"\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, ".loza-cli.yaml"))

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "collector_url must not be empty") {
		t.Fatalf("Load() error = %v, want collector_url validation error", err)
	}
}

func TestDefaultFallsBackToEmbeddedWhenNoFileOnDisk(t *testing.T) {
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	tmpDir := t.TempDir()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	t.Setenv("LOZA_CLI_DEFAULTS", "")
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(tmpDir, ".loza-cli.yaml"))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() from temp dir without defaults file: %v", err)
	}
	if cfg.CollectorURL != "http://127.0.0.1:9308" {
		t.Fatalf("collector url = %q, want embedded default http://127.0.0.1:9308", cfg.CollectorURL)
	}
}

func TestLoadNormalizesValidationMode(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	userPath := filepath.Join(dir, ".loza-cli.yaml")

	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: defaults-collector\n"+
		"spec_repo_path: defaults-spec\n"+
		"collector_url: http://defaults:9308\n"+
		"validation_mode: enforce\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	if err := os.WriteFile(userPath, []byte("validation_mode: \"  ENFORCE  \"\n"), 0o600); err != nil {
		t.Fatalf("write user config: %v", err)
	}

	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", userPath)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.ValidationMode != "enforce" {
		t.Fatalf("validation mode = %q, want normalized %q", cfg.ValidationMode, "enforce")
	}
}

func TestLoadReturnsNonNotExistStatErrors(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")

	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: defaults-collector\n"+
		"spec_repo_path: defaults-spec\n"+
		"collector_url: http://defaults:9308\n"+
		"duckdb_path: defaults.db\n"+
		"spool_dir: defaults-spool\n"+
		"spool_file: defaults.ndjson\n"+
		"dlq_path: defaults-dlq.ndjson\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}

	// Using a regular file as a directory component makes os.Stat fail with
	// ENOTDIR ("not a directory"), which is not an os.IsNotExist error. A
	// correct Load must surface this instead of silently using defaults.
	notDir := filepath.Join(dir, "not-a-directory")
	if err := os.WriteFile(notDir, []byte("data"), 0o600); err != nil {
		t.Fatalf("write regular file: %v", err)
	}
	userPath := filepath.Join(notDir, ".loza-cli.yaml")

	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", userPath)

	_, err := Load()
	if err == nil {
		t.Fatal("Load returned nil; want the non-not-exist stat error surfaced")
	}
	if os.IsNotExist(err) {
		t.Fatalf("Load returned a not-exist error; want a non-not-exist error: %v", err)
	}
}

func TestLoadAllowsGenuinelyAbsentUserConfig(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")

	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: defaults-collector\n"+
		"spec_repo_path: defaults-spec\n"+
		"collector_url: http://defaults:9308\n"+
		"duckdb_path: defaults.db\n"+
		"spool_dir: defaults-spool\n"+
		"spool_file: defaults.ndjson\n"+
		"dlq_path: defaults-dlq.ndjson\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}

	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, "does-not-exist.yaml"))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("load with absent user config: %v", err)
	}
	if cfg.CollectorURL != "http://defaults:9308" {
		t.Fatalf("collector url = %q, want defaults value", cfg.CollectorURL)
	}
}

func TestLoadFallsBackToEmbeddedDefaultsOutsideSourceTree(t *testing.T) {
	isolatedDir := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(isolatedDir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	t.Setenv("LOZA_CLI_DEFAULTS", "")
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(isolatedDir, "nonexistent.yaml"))

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() outside source tree failed: %v", err)
	}
	if cfg.CollectorURL == "" {
		t.Fatal("expected embedded defaults to populate collector_url")
	}
	if cfg.CollectorRepoPath != "collector" {
		t.Fatalf("collector_repo_path = %q, want %q", cfg.CollectorRepoPath, "collector")
	}
}
