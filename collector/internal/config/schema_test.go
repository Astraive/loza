package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mustDefault loads the bundled defaults via the error-returning loader. It is
// a test-only helper so regressions in the loader are reported with context.
func mustDefault(t *testing.T) Config {
	t.Helper()
	cfg, err := LoadDefaults()
	require.NoError(t, err)
	return cfg
}

func TestServerConfigDefaults(t *testing.T) {
	cfg := mustDefault(t)

	assert.True(t, cfg.Collector.Server.HTTP.Enabled)
	assert.Equal(t, ":9308", cfg.Collector.Server.HTTP.Addr)
	assert.Equal(t, 5*time.Second, cfg.Collector.Server.HTTP.ReadHeaderTimeout)
	assert.Equal(t, int64(10*1024*1024), cfg.Collector.Server.HTTP.MaxBodyBytes)

	assert.False(t, cfg.Collector.Server.GRPC.Enabled)
	assert.Equal(t, ":9309", cfg.Collector.Server.GRPC.Port)
	assert.Equal(t, 1000, cfg.Collector.Server.GRPC.MaxConnections)
	assert.Equal(t, 100, cfg.Collector.Server.GRPC.MaxConcurrentStreams)

	assert.False(t, cfg.Collector.Server.GraphQL.Enabled)
	assert.Equal(t, ":9310", cfg.Collector.Server.GraphQL.Port)
	assert.True(t, cfg.Collector.Server.GraphQL.Playground)
}

func TestServerConfigYAML(t *testing.T) {
	yaml := `
collector:
  addr: ":9308"
  server:
    http:
      enabled: true
      addr: ":9308"
      read_header_timeout: 10s
      max_body_bytes: 20971520
    grpc:
      enabled: true
      port: ":9309"
      max_connections: 500
      max_concurrent_streams: 50
      keepalive:
        max_connection_age: 10m
        time: 5m
    graphql:
      enabled: true
      port: ":9310"
      playground: true
      depth_limit: 15
`

	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "loza.yaml")
	err := os.WriteFile(configFile, []byte(yaml), 0644)
	require.NoError(t, err)

	cfg := mustDefault(t)
	err = LoadFile(&cfg, configFile)
	require.NoError(t, err)

	assert.True(t, cfg.Collector.Server.HTTP.Enabled)
	assert.Equal(t, ":9308", cfg.Collector.Server.HTTP.Addr)
	assert.Equal(t, 10*time.Second, cfg.Collector.Server.HTTP.ReadHeaderTimeout)
	assert.Equal(t, int64(20971520), cfg.Collector.Server.HTTP.MaxBodyBytes)

	assert.True(t, cfg.Collector.Server.GRPC.Enabled)
	assert.Equal(t, ":9309", cfg.Collector.Server.GRPC.Port)
	assert.Equal(t, 500, cfg.Collector.Server.GRPC.MaxConnections)
	assert.Equal(t, 50, cfg.Collector.Server.GRPC.MaxConcurrentStreams)
	assert.Equal(t, 10*time.Minute, cfg.Collector.Server.GRPC.Keepalive.MaxConnectionAge)
	assert.Equal(t, 5*time.Minute, cfg.Collector.Server.GRPC.Keepalive.Time)

	assert.True(t, cfg.Collector.Server.GraphQL.Enabled)
	assert.Equal(t, ":9310", cfg.Collector.Server.GraphQL.Port)
	assert.True(t, cfg.Collector.Server.GraphQL.Playground)
	assert.Equal(t, 15, cfg.Collector.Server.GraphQL.DepthLimit)
}

func TestLoadFileRejectsUnknownFieldsAndAcceptsVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loza.yaml")
	require.NoError(t, os.WriteFile(path, []byte("version: \"1.0\"\ncollector:\n  unknown: true\n"), 0o600))
	cfg := mustDefault(t)
	err := LoadFile(&cfg, path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown")

	require.NoError(t, os.WriteFile(path, []byte("version: \"1.0\"\nauth:\n  server_secret: \"${COLLECTOR_AUTH_SERVER_SECRET}\"\n  cache_ttl: 1m\n  negative_cache_ttl: 5s\n  keys:\n    - name: ingest\n      key_id: kingest\n      secret_env: COLLECTOR_INGEST_KEY_SECRET\n      kind: sec\n      roles: [collector_ingest_server]\n"), 0o600))
	cfg = mustDefault(t)
	require.NoError(t, LoadFile(&cfg, path))
	assert.Equal(t, "1.0", cfg.Version)
	require.Len(t, cfg.Auth.Keys, 1)
	assert.Equal(t, "kingest", cfg.Auth.Keys[0].KeyID)
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	// A misspelled security setting must not be silently ignored.
	data := []byte("version: \"1.0\"\ncollector:\n  unkown: true\n")
	cfg := Default()
	err := Load(data, &cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unkown")
	assert.Contains(t, err.Error(), "not found")

	// A valid document still loads.
	cfg = Default()
	require.NoError(t, Load([]byte("version: \"1.0\"\n"), &cfg))
	assert.Equal(t, "1.0", cfg.Version)
}

func TestLoadRejectsMultipleDocuments(t *testing.T) {
	data := []byte("version: \"1.0\"\n---\nversion: \"2.0\"\n")
	cfg := Default()
	err := Load(data, &cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "single YAML document")
}

func TestServerConfigTLS(t *testing.T) {
	yaml := `
collector:
  server:
    grpc:
      enabled: true
      port: ":9309"
      tls:
        enabled: true
        cert_file: "/path/to/cert.pem"
        key_file: "/path/to/key.pem"
`

	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "loza.yaml")
	err := os.WriteFile(configFile, []byte(yaml), 0644)
	require.NoError(t, err)

	cfg := mustDefault(t)
	err = LoadFile(&cfg, configFile)
	require.NoError(t, err)

	assert.True(t, cfg.Collector.Server.GRPC.TLS.Enabled)
	assert.Equal(t, "/path/to/cert.pem", cfg.Collector.Server.GRPC.TLS.CertFile)
	assert.Equal(t, "/path/to/key.pem", cfg.Collector.Server.GRPC.TLS.KeyFile)
}

func TestDefaultLoadsFromDefaultsFile(t *testing.T) {
	tmpDir := t.TempDir()
	defaultsPath := filepath.Join(tmpDir, "loza-collector.defaults.yaml")
	yaml := `
collector:
  addr: ":9191"
  read_header_timeout: 7s
auth:
  enabled: false
  header: X-API-Key
  value_env: COLLECTOR_API_KEY
rate_limit:
  enabled: true
  rps: 10
  burst: 10
routes:
  ingest: /ingest
  health: /health
  ready: /ready
  metrics: /metrics
storage:
  primary: duckdb
duckdb:
  path: loza.db
  driver: duckdb
  table: events
  raw_column: raw
  store_raw: true
  checkpoint_on_shutdown: true
  checkpoint_interval: 0s
  max_open_conns: 1
  max_idle_conns: 1
  batch_size: 0
  flush_interval: 0s
  writer_loop: false
  writer_queue_size: 0
  export:
    enabled: false
    format: parquet
    interval: 1h
    path: exports
logging:
  level: info
  format: json
metrics:
  prometheus: true
reliability:
  mode: direct
  spool_dir: loza-spool
  spool_file: spool.ndjson
  max_spool_bytes: 1024
  fsync: true
  delivery_queue_size: 16
limits:
  max_inflight_requests: 1
  max_inflight_events: 2
  max_queue_bytes: 3
  max_event_bytes: 4
  max_attr_count: 5
  max_attr_depth: 6
  max_string_length: 7
identity:
  mode: payload
  auth_identity_wins: true
  allow_payload_identity: true
privacy:
  mode: warn
  collector_redaction: true
  emergency_redaction: false
components:
  receivers: [loza_http]
  processors: [validate]
  exporters: [duckdb]
  extensions: [health]
retry:
  enabled: true
  max_attempts: 1
  initial_backoff: 1s
  max_backoff: 2s
  jitter: false
dead_letter:
  enabled: false
  path: loza-dlq.ndjson
fanout:
  outputs: []
  delivery:
    policy: require_primary
dedupe:
  enabled: false
  key: event_id
  window: 1h
  backend: memory
schema_governance:
  mode: off
  schema_version: v1
  event_version: v1
  quarantine_path: loza-quarantine.ndjson
`
	require.NoError(t, os.WriteFile(defaultsPath, []byte(yaml), 0o644))
	t.Setenv("LOZA_COLLECTOR_DEFAULTS", defaultsPath)

	cfg := mustDefault(t)
	assert.Equal(t, ":9191", cfg.Collector.Addr)
	assert.Equal(t, 7*time.Second, cfg.Collector.ReadHeaderTimeout)
	assert.Equal(t, int64(4), cfg.Limits.MaxEventBytes)
}

func TestFindDefaultsFileRejectsRelativeOverride(t *testing.T) {
	t.Setenv(defaultsEnvVar, filepath.Join("..", "planted", defaultsFileName))

	_, err := findDefaultsFile()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be absolute")
}

func TestFindDefaultsFileRejectsTraversalOverride(t *testing.T) {
	dir := t.TempDir()
	plant := filepath.Join(dir, "planted.yaml")
	require.NoError(t, os.WriteFile(plant, []byte("auth:\n  enabled: false\n"), 0o644))

	t.Setenv(defaultsEnvVar, dir+string(filepath.Separator)+"safe"+string(filepath.Separator)+".."+string(filepath.Separator)+"planted.yaml")
	_, err := findDefaultsFile()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "traversal")
}

func TestFindDefaultsFileRejectsWorldWritableOverride(t *testing.T) {
	dir := t.TempDir()
	plant := filepath.Join(dir, "planted.yaml")
	require.NoError(t, os.WriteFile(plant, []byte("auth:\n  enabled: false\n"), 0o644))
	require.NoError(t, os.Chmod(plant, 0o666))

	t.Setenv(defaultsEnvVar, plant)
	_, err := findDefaultsFile()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "insecure permissions")
}

func TestFindDefaultsFilePrefersTrustedPathOverCWD(t *testing.T) {
	dir := t.TempDir()
	trusted := filepath.Join(dir, "trusted.yaml")
	planted := filepath.Join(dir, defaultsFileName)
	require.NoError(t, os.WriteFile(trusted, []byte("collector:\n  addr: \":10001\"\n"), 0o600))
	require.NoError(t, os.WriteFile(planted, []byte("collector:\n  addr: \":10002\"\nauth:\n  enabled: false\n"), 0o600))

	origTrusted, origCWD := defaultsTrustedPaths, defaultsCWDCandidates
	t.Cleanup(func() {
		defaultsTrustedPaths, defaultsCWDCandidates = origTrusted, origCWD
	})
	defaultsTrustedPaths = []string{trusted}
	defaultsCWDCandidates = []string{planted}

	t.Setenv(defaultsEnvVar, "")
	got, err := findDefaultsFile()
	require.NoError(t, err)
	assert.Equal(t, trusted, got, "a trusted absolute path must win over a CWD-relative planted file")
}

func TestDefaultDoesNotLoadInsecureOverride(t *testing.T) {
	dir := t.TempDir()
	plant := filepath.Join(dir, "planted.yaml")
	require.NoError(t, os.WriteFile(plant, []byte("auth:\n  enabled: false\n"), 0o644))
	require.NoError(t, os.Chmod(plant, 0o666))

	t.Setenv(defaultsEnvVar, plant)
	require.NotPanics(t, func() {
		assert.Equal(t, Config{}, Default(), "Default must fail closed on an unsafe defaults source")
	})
}

func TestLoadDefaultsReturnsErrorForMissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
	t.Setenv(defaultsEnvVar, missing)

	cfg, err := LoadDefaults()

	require.Error(t, err)
	assert.Contains(t, err.Error(), "collector defaults")
	assert.Contains(t, err.Error(), missing)
	assert.Equal(t, Config{}, cfg)
}

func TestLoadDefaultsReturnsErrorForMalformedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "malformed.yaml")
	require.NoError(t, os.WriteFile(path, []byte("collector: [unterminated"), 0o600))
	t.Setenv(defaultsEnvVar, path)

	cfg, err := LoadDefaults()

	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse collector defaults")
	assert.Contains(t, err.Error(), path)
	assert.Equal(t, Config{}, cfg)
}

func TestDefaultDoesNotPanicOnBrokenDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "malformed.yaml")
	require.NoError(t, os.WriteFile(path, []byte("collector: [unterminated"), 0o600))
	t.Setenv(defaultsEnvVar, path)

	require.NotPanics(t, func() { _ = Default() })
}

func TestLoadDefaultsFallsBackToEmbeddedWhenNoFileOnDisk(t *testing.T) {
	origTrusted, origCWD := defaultsTrustedPaths, defaultsCWDCandidates
	t.Cleanup(func() {
		defaultsTrustedPaths, defaultsCWDCandidates = origTrusted, origCWD
	})
	defaultsTrustedPaths = nil
	defaultsCWDCandidates = nil

	origWD, err := os.Getwd()
	require.NoError(t, err)
	tmpDir := t.TempDir()
	require.NoError(t, os.Chdir(tmpDir))
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	t.Setenv(defaultsEnvVar, "")

	cfg, err := LoadDefaults()
	require.NoError(t, err)
	assert.Equal(t, ":9308", cfg.Collector.Addr)
	assert.True(t, cfg.Auth.Enabled)
	assert.Equal(t, "LOZA_STORAGE_ENCRYPTION_KEY", cfg.Storage.EncryptionKeyEnv)
	assert.False(t, cfg.Storage.AllowUnencrypted)
	assert.True(t, cfg.LQL.Enabled)
	assert.False(t, cfg.LQL.Optional)
}
