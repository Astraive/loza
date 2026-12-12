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
// API-key or storage secrets beyond the documented dev encryption key.
func TestLocalExampleConfigLoadsWithoutCredentials(t *testing.T) {
	for _, key := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"COLLECTOR_API_KEY",
	} {
		t.Setenv(key, "")
	}
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "dev-only-not-for-production")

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
