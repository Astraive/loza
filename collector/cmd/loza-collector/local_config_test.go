package main

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The local config is mounted by every example/deploy compose file and by the
// quickstart `docker run` snippet. It must load on a fresh clone without any
// API-key or storage encryption secrets.
func TestLocalExampleConfigLoadsWithoutCredentials(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	path := filepath.Join("..", "..", "configs", "loza.local.yaml")
	cfg, err := loadCollectorConfigFromArgs([]string{"-c", path})
	if err != nil {
		t.Fatalf("load %s: %v", path, err)
	}
	if cfg.authEnabled {
		t.Fatal("local example config must not require API keys")
	}
	if cfg.lqlEnabled {
		t.Fatal("local example config must disable LQL by default")
	}
	if !cfg.lqlOptional {
		t.Fatal("local example config should treat LQL compiler as optional")
	}
	for name, got := range map[string]string{
		"ingest":  cfg.ingestPath,
		"health":  cfg.healthPath,
		"ready":   cfg.readyPath,
		"metrics": cfg.metricsPath,
	} {
		want := map[string]string{
			"ingest":  "/events",
			"health":  "/health",
			"ready":   "/readyz",
			"metrics": "/metrics",
		}[name]
		if got != want {
			t.Errorf("route %s = %q, want %q", name, got, want)
		}
	}
}

func TestDevModeConfigLoadsWithEmptyEnvironment(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
		"COLLECTOR_ADDR",
	} {
		t.Setenv(key, "")
	}

	cfg, err := loadCollectorConfigFromArgs([]string{"--dev"})
	if err != nil {
		t.Fatalf("loadCollectorConfigFromArgs(--dev): %v", err)
	}
	if !cfg.devMode {
		t.Fatal("expected devMode to be true")
	}
	if cfg.addr != "127.0.0.1:9308" {
		t.Fatalf("dev mode addr = %q, want 127.0.0.1:9308", cfg.addr)
	}
	if cfg.serverConfig.HTTP.Addr != "127.0.0.1:9308" {
		t.Fatalf("dev mode HTTP addr = %q, want 127.0.0.1:9308", cfg.serverConfig.HTTP.Addr)
	}
	if cfg.authEnabled {
		t.Fatal("dev mode must disable auth")
	}
	if !cfg.lqlOptional {
		t.Fatal("dev mode must mark LQL optional")
	}
	if cfg.storageEncryptionKey != "" {
		t.Fatalf("expected empty storage encryption key, got %q", cfg.storageEncryptionKey)
	}
}

func TestDevModeAllowsExplicitAddrOverride(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	cfg, err := loadCollectorConfigFromArgs([]string{"--dev", "--addr", "127.0.0.1:19308"})
	if err != nil {
		t.Fatalf("loadCollectorConfigFromArgs(--dev --addr): %v", err)
	}
	if cfg.addr != "127.0.0.1:19308" {
		t.Fatalf("addr = %q, want 127.0.0.1:19308", cfg.addr)
	}
	if cfg.serverConfig.HTTP.Addr != "127.0.0.1:19308" {
		t.Fatalf("HTTP addr = %q, want 127.0.0.1:19308", cfg.serverConfig.HTTP.Addr)
	}
}

func TestProductionConfigRemainsFailClosedWithoutSecrets(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	// Default production posture (no --dev) must fail closed when secrets are unset.
	_, err := loadCollectorConfigFromArgs([]string{})
	if err == nil {
		t.Fatal("expected default production config without secrets to fail validation")
	}
	if !strings.Contains(err.Error(), "secret") && !strings.Contains(err.Error(), "encryption_key") && !strings.Contains(err.Error(), "LOZA_STORAGE_ENCRYPTION_KEY") {
		t.Fatalf("expected secret/encryption validation error, got: %v", err)
	}

	// Even with auth disabled, non-dev config without allow_unencrypted/allow_ephemeral_key must reject empty LOZA_STORAGE_ENCRYPTION_KEY.
	cfgPath := filepath.Join(t.TempDir(), "prod-no-auth.yaml")
	content := "version: \"1.0\"\nauth:\n  enabled: false\n  server_secret: \"\"\n  keys: []\nstorage:\n  primary: duckdb\n  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY\n"
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	_, err = loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err == nil || !strings.Contains(err.Error(), "LOZA_STORAGE_ENCRYPTION_KEY") {
		t.Fatalf("expected LOZA_STORAGE_ENCRYPTION_KEY validation error, got: %v", err)
	}
}

func TestLocalExampleConfigGeneratesEphemeralKeyWithWarningWhenUnset(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	var buf bytes.Buffer
	origOutput := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(origOutput) })

	path := filepath.Join("..", "..", "configs", "loza.local.yaml")
	cfg, err := loadCollectorConfigFromArgs([]string{"-c", path})
	if err != nil {
		t.Fatalf("load %s without LOZA_STORAGE_ENCRYPTION_KEY: %v", path, err)
	}
	if strings.TrimSpace(cfg.storageEncryptionKey) == "" {
		t.Fatal("expected generated ephemeral storage encryption key, got empty")
	}
	if cfg.lqlEnabled {
		t.Fatal("local example config must disable LQL by default")
	}
	logged := buf.String()
	if !strings.Contains(logged, "storage_ephemeral_encryption_key") || !strings.Contains(logged, "local development only") {
		t.Fatalf("expected prominent ephemeral key warning in logs, got: %q", logged)
	}
}

func TestProductionDefaultsRequireExplicitEncryptionKey(t *testing.T) {
	t.Setenv("COLLECTOR_AUTH_SERVER_SECRET", "test-auth-server-secret")
	t.Setenv("COLLECTOR_INGEST_KEY_SECRET", "test-ingest-key-secret")
	t.Setenv("COLLECTOR_ADMIN_KEY_SECRET", "test-admin-key-secret")
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "")

	defaultsPath := filepath.Join("..", "..", "loza-collector.defaults.yaml")
	if _, err := os.Stat(defaultsPath); err != nil {
		t.Fatalf("defaults file missing: %v", err)
	}
	_, err := loadCollectorConfigFromArgs([]string{"-c", defaultsPath})
	if err == nil {
		t.Fatal("expected error when LOZA_STORAGE_ENCRYPTION_KEY is unset with production defaults")
	}
	if !strings.Contains(err.Error(), "LOZA_STORAGE_ENCRYPTION_KEY") {
		t.Fatalf("expected error to explicitly name LOZA_STORAGE_ENCRYPTION_KEY, got: %v", err)
	}
}

func TestDevModeDiscoversLQLBinaryFromPath(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	binDir := t.TempDir()
	fakeLQL := filepath.Join(binDir, "lql")
	if err := os.WriteFile(fakeLQL, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write fake lql: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	cfg, err := loadCollectorConfigFromArgs([]string{"--dev"})
	if err != nil {
		t.Fatalf("loadCollectorConfigFromArgs(--dev): %v", err)
	}
	if !cfg.lqlEnabled {
		t.Fatal("expected dev mode to enable LQL when lql binary is on PATH")
	}
	if !cfg.lqlOptional {
		t.Fatal("expected dev mode to keep LQL optional")
	}
	if _, statErr := os.Stat("/usr/local/bin/lql"); statErr != nil && cfg.lqlBinary != fakeLQL {
		t.Fatalf("lqlBinary = %q, want %q", cfg.lqlBinary, fakeLQL)
	}
}

func TestConfigFlagAliasAndConflictRejection(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	path := filepath.Join("..", "..", "configs", "loza.local.yaml")

	cfg, err := loadCollectorConfigFromArgs([]string{"--config", path})
	if err != nil {
		t.Fatalf("loadCollectorConfigFromArgs(--config %s): %v", path, err)
	}
	if cfg.configFile != path {
		t.Fatalf("configFile = %q, want %q", cfg.configFile, path)
	}
	if cfg.authEnabled {
		t.Fatal("expected authEnabled=false from --config loza.local.yaml")
	}

	// Matching -c and --config values should succeed.
	cfgBoth, err := loadCollectorConfigFromArgs([]string{"-c", path, "--config", path})
	if err != nil {
		t.Fatalf("loadCollectorConfigFromArgs matching -c and --config: %v", err)
	}
	if cfgBoth.configFile != path {
		t.Fatalf("configFile = %q, want %q", cfgBoth.configFile, path)
	}

	// Conflicting -c and --config values must be rejected.
	_, err = loadCollectorConfigFromArgs([]string{"-c", path, "--config", "other.yaml"})
	if err == nil || !strings.Contains(err.Error(), "conflicting config file flags") {
		t.Fatalf("expected conflicting config file flags error, got: %v", err)
	}

	// loadPrintableConfig should also support --config and reject conflicts.
	if _, err := loadPrintableConfig([]string{"--config", path}); err != nil {
		t.Fatalf("loadPrintableConfig(--config %s): %v", path, err)
	}
	if _, err := loadPrintableConfig([]string{"-c", path, "--config", "other.yaml"}); err == nil || !strings.Contains(err.Error(), "conflicting config file flags") {
		t.Fatalf("loadPrintableConfig expected conflicting flags error, got: %v", err)
	}
}

func TestMinimalAuthDisabledConfigSkipsInheritedAuthSecrets(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(key, "")
	}

	// Minimal local config that disables auth without clearing inherited
	// auth.server_secret or auth.keys from loza-collector.defaults.yaml.
	cfgPath := filepath.Join(t.TempDir(), "loza.local.yaml")
	content := strings.Join([]string{
		`version: "1.0"`,
		`collector:`,
		`  addr: "127.0.0.1:9308"`,
		`  server:`,
		`    http:`,
		`      addr: "127.0.0.1:9308"`,
		`auth:`,
		`  enabled: false`,
		`storage:`,
		`  primary: "duckdb"`,
		`  allow_ephemeral_key: true`,
		`duckdb:`,
		`  path: "loza.db"`,
		`lql:`,
		`  enabled: false`,
		`  optional: true`,
		``,
	}, "\n")
	if err := os.WriteFile(cfgPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write minimal config: %v", err)
	}

	cfg, err := loadCollectorConfigFromArgs([]string{"--config", cfgPath})
	if err != nil {
		t.Fatalf("loadCollectorConfigFromArgs minimal auth.enabled=false config: %v", err)
	}
	if cfg.authEnabled {
		t.Fatal("expected authEnabled=false")
	}
	if cfg.addr != "127.0.0.1:9308" || cfg.serverConfig.HTTP.Addr != "127.0.0.1:9308" {
		t.Fatalf("expected loopback bind 127.0.0.1:9308, got addr=%q http=%q", cfg.addr, cfg.serverConfig.HTTP.Addr)
	}
	if strings.TrimSpace(cfg.storageEncryptionKey) == "" {
		t.Fatal("expected ephemeral storage encryption key to be generated")
	}

	// Strict validation must still fail closed when auth.enabled is true.
	authEnabledPath := filepath.Join(t.TempDir(), "auth-enabled.yaml")
	enabledContent := strings.Replace(content, "enabled: false", "enabled: true", 1)
	if err := os.WriteFile(authEnabledPath, []byte(enabledContent), 0o600); err != nil {
		t.Fatalf("write auth-enabled config: %v", err)
	}
	if _, err := loadCollectorConfigFromArgs([]string{"--config", authEnabledPath}); err == nil {
		t.Fatal("expected auth.enabled=true without secrets to fail validation")
	}
}
