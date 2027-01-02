package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
)

func TestMain(m *testing.M) {
	for key, value := range map[string]string{
		"COLLECTOR_AUTH_SERVER_SECRET": "test-auth-server-secret",
		"COLLECTOR_INGEST_KEY_SECRET":  "test-ingest-key-secret",
		"COLLECTOR_ADMIN_KEY_SECRET":   "test-admin-key-secret",
		"LOZA_STORAGE_ENCRYPTION_KEY":  "test-storage-encryption-key",
	} {
		if err := os.Setenv(key, value); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

func validFileConfig() fileConfig {
	cfg, err := defaultFileConfig()
	if err != nil {
		panic(err)
	}
	cfg.Storage.EncryptionKey = "test-storage-encryption-key"
	return cfg
}

func TestLoadCollectorConfigFromArgsReportsBrokenDefaults(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing-defaults.yaml")
	t.Setenv("LOZA_COLLECTOR_DEFAULTS", missing)

	_, err := loadCollectorConfigFromArgs(nil)
	if err == nil {
		t.Fatal("expected an error for a missing bundled defaults file")
	}
	if !strings.Contains(err.Error(), "collector defaults") {
		t.Fatalf("expected a descriptive defaults error, got: %v", err)
	}
}

func TestValidateNamedDatabaseConnections(t *testing.T) {
	cfg := validFileConfig()
	cfg.Database.Connections = []collectorconfig.DatabaseConnectionConfig{
		{Name: "local", Type: "duckdb", Enabled: true, Path: filepath.Join(t.TempDir(), "events.db")},
	}
	cfg.Storage.Connection = "local"
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("valid named DuckDB connection rejected: %v", err)
	}
}

func TestValidateNamedPostgresConnectionRequiresSecrets(t *testing.T) {
	cfg := validFileConfig()
	cfg.Database.Connections = []collectorconfig.DatabaseConnectionConfig{
		{Name: "pg", Type: "postgres", Enabled: true, Host: "localhost", Database: "loza", UsernameEnv: "MISSING_USER", PasswordEnv: "MISSING_PASSWORD"},
	}
	cfg.Storage.Primary = "postgres"
	cfg.Storage.Connection = "pg"
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "username_env") {
		t.Fatalf("expected missing postgres secret error, got %v", err)
	}
}

func TestLoadCollectorConfigFromArgsPrecedence(t *testing.T) {
	t.Setenv("COLLECTOR_ADDR", ":9001")
	t.Setenv("DUCKDB_BATCH_SIZE", "20")
	t.Setenv("COLLECTOR_API_KEY", "lz_sec_live_klegacy_envsecret")

	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  addr: ":9000"
duckdb:
  path: "from-file.db"
  batch_size: 10
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := loadCollectorConfigFromArgs([]string{
		"-c", path,
		"--addr", ":9002",
		"--duckdb-path", "from-flag.db",
		"--batch-size", "30",
	})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	if cfg.addr != ":9002" {
		t.Fatalf("addr precedence mismatch: %q", cfg.addr)
	}
	if cfg.duckDBPath != "from-flag.db" {
		t.Fatalf("duckdb path precedence mismatch: %q", cfg.duckDBPath)
	}
	if cfg.duckDBBatchSize != 30 {
		t.Fatalf("batch size precedence mismatch: %d", cfg.duckDBBatchSize)
	}
	if cfg.apiKey != "lz_sec_live_klegacy_envsecret" || !cfg.authEnabled {
		t.Fatalf("expected env API key to enable auth")
	}
}

func TestValidateFileConfigLQLMaxConcurrentRequests(t *testing.T) {
	for _, invalid := range []int{-1, 0, maxLQLConcurrentRequests + 1} {
		cfg := validFileConfig()
		cfg.LQL.MaxConcurrentRequests = invalid
		if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "lql.max_concurrent_requests") || !strings.Contains(err.Error(), "between 1 and 64") {
			t.Fatalf("expected validation error for max_concurrent_requests=%d, got %v", invalid, err)
		}
	}
	for _, valid := range []int{1, 4, maxLQLConcurrentRequests} {
		cfg := validFileConfig()
		cfg.LQL.MaxConcurrentRequests = valid
		if err := validateFileConfig(cfg); err != nil {
			t.Fatalf("expected pooled LQL max_concurrent_requests=%d to pass validation, got %v", valid, err)
		}
	}
}

func TestLoadCollectorConfigFromArgsFailFastInvalidEnv(t *testing.T) {
	t.Setenv("COLLECTOR_MAX_EVENTS", "abc")
	if _, err := loadCollectorConfigFromArgs(nil); err == nil || !strings.Contains(err.Error(), "COLLECTOR_MAX_EVENTS") {
		t.Fatalf("expected invalid env parse error, got: %v", err)
	}
}

func TestLoadCollectorConfigFromArgsFailFastInvalidFlag(t *testing.T) {
	if _, err := loadCollectorConfigFromArgs([]string{"--max-body-bytes", "0"}); err == nil || !strings.Contains(err.Error(), "collector.max_body_bytes must be > 0") {
		t.Fatalf("expected max body validation error, got: %v", err)
	}
}

func TestLoadCollectorConfigFromArgsExplicitEmptyFlagOverridesEnv(t *testing.T) {
	t.Setenv("COLLECTOR_API_KEY", "lz_sec_live_klegacy_envsecret")
	cfg, err := loadCollectorConfigFromArgs([]string{"--api-key="})
	if err != nil {
		t.Fatalf("explicit empty legacy key should leave configured auth keys usable: %v", err)
	}
	if cfg.apiKey != "" {
		t.Fatalf("expected explicit empty API key to override env, got %q", cfg.apiKey)
	}
}

func TestLoadCollectorConfigFromArgsRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  addr: ":9191"
  extra_field: true
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if _, err := loadCollectorConfigFromArgs([]string{"-c", path}); err == nil {
		t.Fatalf("expected active loader to reject an unknown field")
	}
}

func TestLoadCollectorConfigFromArgsSecureDefaultsRequireSecrets(t *testing.T) {
	t.Setenv("COLLECTOR_AUTH_SERVER_SECRET", "")
	t.Setenv("COLLECTOR_INGEST_KEY_SECRET", "")
	t.Setenv("COLLECTOR_ADMIN_KEY_SECRET", "")
	t.Setenv("LOZA_STORAGE_ENCRYPTION_KEY", "")
	if _, err := loadCollectorConfigFromArgs(nil); err == nil {
		t.Fatal("expected secure defaults to reject missing credentials and encryption key")
	}
}

func TestLoadCollectorConfigFromArgsResolvesConfiguredKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
auth:
  enabled: true
  server_secret: ${COLLECTOR_AUTH_SERVER_SECRET}
  cache_ttl: 1m
  negative_cache_ttl: 10s
  keys:
    - name: public-ingest
      key_id: kpublic
      secret_env: COLLECTOR_INGEST_KEY_SECRET
      kind: pub
      roles: [collector_ingest_public]
      allowed_origins: [https://console.example.test]
    - name: administrator
      key_id: kadmin
      secret_env: COLLECTOR_ADMIN_KEY_SECRET
      kind: sec
      roles: [project_admin]
storage:
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := loadCollectorConfigFromArgs([]string{"-c", path})
	if err != nil {
		t.Fatalf("load secure config: %v", err)
	}
	if cfg.authServerSecret != "test-auth-server-secret" || len(cfg.authKeys) != 2 {
		t.Fatalf("resolved auth configuration was not carried to runtime: %+v", cfg)
	}
	if cfg.authKeys[0].secret != "test-ingest-key-secret" || cfg.authKeys[1].kind != auth.KeyKindSecret {
		t.Fatalf("configured key secrets or kind were not resolved")
	}
	if cfg.authDefaultCollector != "default" {
		t.Fatalf("legacy root routes must retain the implicit default collector, got %q", cfg.authDefaultCollector)
	}
}

func TestLoadCollectorConfigFromArgsResolvesScopedConfiguredKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
auth:
  enabled: true
  server_secret: ${COLLECTOR_AUTH_SERVER_SECRET}
  cache_ttl: 1m
  negative_cache_ttl: 10s
  collectors:
    - slug: checkout
  keys:
    - name: checkout-writer
      key_id: kcheckoutwriter
      secret_env: COLLECTOR_INGEST_KEY_SECRET
      kind: sec
      collector: checkout
      permissions: [events:write]
      allowed_envs: [prod]
storage:
  encryption_key_env: LOZA_STORAGE_ENCRYPTION_KEY
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := loadCollectorConfigFromArgs([]string{"-c", path})
	if err != nil {
		t.Fatalf("load scoped key configuration: %v", err)
	}
	if len(cfg.authKeys) != 1 || cfg.authKeys[0].collector != "checkout" {
		t.Fatalf("scoped key was not carried to runtime: %+v", cfg.authKeys)
	}
	if got := cfg.authKeys[0].permissions; len(got) != 1 || got[0] != auth.PermEventsWrite {
		t.Fatalf("scoped key permissions = %v, want events:write", got)
	}
	if len(cfg.authCollectors) != 1 || cfg.authCollectors[0] != "checkout" {
		t.Fatalf("configured collector was not carried to runtime: %v", cfg.authCollectors)
	}
}

func TestResolveCollectorAuthGrantsBuildsPrivateAndPublicCredentials(t *testing.T) {
	publicID := "lz_pub_0123456789abcdefghijklmnopqrstuv"
	t.Setenv("COLLECTOR_PRIVATE_GRANT_PASSWORD", "private-grant-password")
	t.Setenv("COLLECTOR_PUBLIC_ACCESS_ID", publicID)
	cfg := validFileConfig()
	cfg.Auth.Collectors = []collectorconfig.AuthCollectorConfig{{Slug: "browser-events"}}
	cfg.Auth.DefaultCollector = "browser-events"
	cfg.Auth.Grants = []collectorconfig.AuthGrantConfig{
		{
			Name:        "service",
			Collector:   "browser-events",
			Username:    "service-writer",
			PasswordEnv: "COLLECTOR_PRIVATE_GRANT_PASSWORD",
			Permissions: []string{"events:write"},
			AllowedEnvs: []string{"prod"},
		},
		{
			Name:           "browser",
			Collector:      "browser-events",
			PublicIDEnv:    "COLLECTOR_PUBLIC_ACCESS_ID",
			Permissions:    []string{"events:write"},
			AllowedEnvs:    []string{"prod"},
			AllowedOrigins: []string{"https://console.example.test"},
		},
	}

	collectors, grants, err := resolveCollectorAuthGrants(cfg)
	if err != nil {
		t.Fatalf("resolve grants: %v", err)
	}
	if len(collectors) != 1 || collectors[0] != "browser-events" || len(grants) != 2 {
		t.Fatalf("unexpected resolved grants: collectors=%v grants=%+v", collectors, grants)
	}
	if grants[0].kind != auth.KeyKindSecret || grants[0].secret != "private-grant-password" || grants[0].keyID != "service-writer" {
		t.Fatalf("private grant was not resolved: %+v", grants[0])
	}
	if grants[1].kind != auth.KeyKindPublic || grants[1].secret != "" || grants[1].keyID != publicID {
		t.Fatalf("public grant was not constructed as a passwordless capability: %+v", grants[1])
	}
}

func TestResolveAuthConfigBuildsCollectorScopedKey(t *testing.T) {
	cfg := validFileConfig()
	cfg.Auth.Collectors = []collectorconfig.AuthCollectorConfig{{Slug: "orders"}}
	cfg.Auth.Keys = []collectorconfig.AuthKeyConfig{{
		Name:        "orders-operator",
		KeyID:       "korders",
		SecretEnv:   "COLLECTOR_INGEST_KEY_SECRET",
		Kind:        "sec",
		Collector:   "orders",
		Permissions: []string{"events:read", "events:write", "events:delete"},
		AllowedEnvs: []string{"production"},
	}}

	_, keys, err := resolveAuthConfig(cfg)
	if err != nil {
		t.Fatalf("resolve scoped key: %v", err)
	}
	if len(keys) != 1 || keys[0].collector != "orders" {
		t.Fatalf("scoped key collector was not resolved: %+v", keys)
	}
	if got := keys[0].permissions; len(got) != 3 || got[0] != auth.PermEventsRead || got[1] != auth.PermEventsWrite || got[2] != auth.PermEventsDelete {
		t.Fatalf("scoped key permissions = %v, want read/write/delete", got)
	}

	cfg.Auth.Keys[0].Roles = []string{"project_admin"}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "roles must not be configured for a collector-scoped key") {
		t.Fatalf("expected scoped key roles rejection, got %v", err)
	}
	cfg.Auth.Keys[0].Roles = nil

	cfg.Auth.Keys[0].Permissions = nil
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "auth.keys[0].permissions") {
		t.Fatalf("expected scoped key permissions rejection, got %v", err)
	}
	cfg.Auth.Keys[0].Permissions = []string{"events:write"}
	cfg.Auth.Keys[0].Collector = "unknown"
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "configured collector") {
		t.Fatalf("expected unknown scoped key collector rejection, got %v", err)
	}
}

func TestValidateFileConfigRejectsInvalidCollectorGrantConfiguration(t *testing.T) {
	publicID := "lz_pub_0123456789abcdefghijklmnopqrstuv"
	t.Setenv("COLLECTOR_PUBLIC_ACCESS_ID", publicID)
	cfg := validFileConfig()
	cfg.Auth.Collectors = []collectorconfig.AuthCollectorConfig{{Slug: "web"}, {Slug: "web"}}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "duplicates") {
		t.Fatalf("expected duplicate collector rejection, got %v", err)
	}

	cfg = validFileConfig()
	cfg.Auth.Collectors = []collectorconfig.AuthCollectorConfig{{Slug: "Not_valid"}}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "valid collector slug") {
		t.Fatalf("expected invalid collector slug rejection, got %v", err)
	}

	cfg = validFileConfig()
	cfg.Auth.Collectors = []collectorconfig.AuthCollectorConfig{{Slug: "web"}}
	cfg.Auth.Grants = []collectorconfig.AuthGrantConfig{{
		Collector:      "unknown",
		PublicIDEnv:    "COLLECTOR_PUBLIC_ACCESS_ID",
		Permissions:    []string{"events:write"},
		AllowedEnvs:    []string{"prod"},
		AllowedOrigins: []string{"https://console.example.test"},
	}}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "configured collector") {
		t.Fatalf("expected unknown collector rejection, got %v", err)
	}

	cfg.Auth.Grants[0].Collector = "web"
	t.Setenv("COLLECTOR_PUBLIC_ACCESS_ID", "lz_pub_invalid")
	if err := validateFileConfig(cfg); err == nil || strings.Contains(err.Error(), "lz_pub_invalid") {
		t.Fatalf("expected redacted malformed public ID rejection, got %v", err)
	}
}

func TestValidateFileConfigRejectsInvalidConfiguredAuth(t *testing.T) {
	cfg := validFileConfig()
	cfg.Auth.Enabled = true
	cfg.Auth.ServerSecret = "${COLLECTOR_AUTH_SERVER_SECRET}"
	cfg.Auth.CacheTTL = time.Minute
	cfg.Auth.NegativeCacheTTL = time.Second
	cfg.Storage.EncryptionKey = "test-storage-encryption-key"
	cfg.Auth.Keys = []collectorconfig.AuthKeyConfig{
		{KeyID: "duplicate", SecretEnv: "COLLECTOR_INGEST_KEY_SECRET", Kind: "sec", Roles: []string{"collector_ingest_server"}},

		{KeyID: "duplicate", SecretEnv: "COLLECTOR_ADMIN_KEY_SECRET", Kind: "sec", Roles: []string{"not-a-role"}},
	}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "must be unique") {
		t.Fatalf("expected duplicate configured key rejection, got %v", err)
	}
	cfg.Auth.Keys = []collectorconfig.AuthKeyConfig{
		{KeyID: "public", SecretEnv: "COLLECTOR_INGEST_KEY_SECRET", Kind: "pub", Roles: []string{"collector_ingest_public"}},
	}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "allowed_origins") {
		t.Fatalf("expected public origin restriction validation, got %v", err)
	}
	cfg.Auth.Keys[0].AllowedOrigins = []string{"https://console.example.test"}
	cfg.Auth.Keys[0].Roles = []string{"not-a-role"}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "not recognized") {
		t.Fatalf("expected configured role validation, got %v", err)
	}
	cfg.Auth.Keys[0].KeyID = "invalid_key_id"
	cfg.Auth.Keys[0].Roles = []string{"collector_ingest_public"}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "must not contain underscores") {
		t.Fatalf("expected token-safe key ID validation error, got %v", err)
	}
}

func TestResolveAuthTokensBuildsRBACCredentials(t *testing.T) {
	t.Setenv("COLLECTOR_ADMIN_TOKEN", "lxt_private_admin_token")
	cfg := validFileConfig()
	cfg.Auth.Tokens = []collectorconfig.AuthTokenConfig{{
		Name:        "admin-token",
		TokenEnv:    "COLLECTOR_ADMIN_TOKEN",
		Mode:        "private",
		Roles:       []string{"client"},
		Collector:   "logs",
		Permissions: []string{"logs:write"},
		AllowedEnvs: []string{"prod"},
	}}

	tokens, err := resolveAuthTokens(cfg)
	if err != nil {
		t.Fatalf("resolve token: %v", err)
	}
	if len(tokens) != 1 || tokens[0].mode != auth.ModePrivate || len(tokens[0].roles) != 1 || tokens[0].roles[0] != auth.RoleClient {
		t.Fatalf("token RBAC configuration was not resolved: %+v", tokens)
	}
	if len(tokens[0].permissions) != 1 || tokens[0].permissions[0] != auth.PermLogsWrite {
		t.Fatalf("token log scope was not resolved: %+v", tokens[0])
	}

	cfg.Auth.Tokens[0].Roles = []string{"admin"}
	cfg.Auth.Tokens[0].Mode = "public"
	if _, err := resolveAuthTokens(cfg); err == nil || !strings.Contains(err.Error(), "public credentials") {
		t.Fatalf("expected privileged public token rejection, got %v", err)
	}
}

func TestValidateFileConfigRejectsInvalidValues(t *testing.T) {
	cfg := validFileConfig()
	cfg.DuckDB.Table = "events;drop"
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected invalid table name error")
	}

	cfg = validFileConfig()
	cfg.Collector.MaxBodyBytes = 0
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected max body validation error")
	}

	cfg = validFileConfig()
	cfg.Auth.Enabled = true
	cfg.Auth.Value = ""
	cfg.Auth.ValueEnv = ""
	cfg.Auth.Keys = nil
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected auth validation error")
	}

	cfg = validFileConfig()
	cfg.Reliability.Mode = "spool"
	cfg.Reliability.MaxSpoolBytes = 0
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected spool max bytes validation error")
	}

	cfg = validFileConfig()
	cfg.Retry.Enabled = true
	cfg.Retry.MaxAttempts = 0
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected retry validation error")
	}

	cfg = validFileConfig()
	cfg.DeadLetter.Enabled = true
	cfg.DeadLetter.Path = ""
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected dlq path validation error")
	}

	cfg = validFileConfig()
	cfg.DuckDB.WriterQueueSize = -1
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected writer queue size validation error")
	}

	cfg = validFileConfig()
	cfg.DuckDB.Export.Enabled = true
	cfg.DuckDB.Export.Format = "json"
	if err := validateFileConfig(cfg); err == nil {
		t.Fatalf("expected export format validation error")
	}

	cfg = validFileConfig()
	cfg.Components.Processors = append(cfg.Components.Processors, "whoops")
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "unknown component") {
		t.Fatalf("expected unknown component validation error, got: %v", err)
	}
}

func TestConfigCommandPrint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  addr: ":9191"
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	out1 := runConfigCommandCaptureOutput(t, []string{"print", "-c", path})
	if !strings.Contains(out1, `addr: :9191`) {
		t.Fatalf("unexpected config output: %s", out1)
	}
	out2 := runConfigCommandCaptureOutput(t, []string{"print", "-c", path})
	if out1 != out2 {
		t.Fatalf("expected stable config print output")
	}
}

func TestMarshalPrintableConfigRedactsEveryCredential(t *testing.T) {
	cfg := validFileConfig()

	secrets := map[string]string{
		"auth.value":                 "CANARY_AUTH_VALUE",
		"auth.server_secret":         "CANARY_AUTH_SERVER_SECRET",
		"fanout.clickhouse.password": "CANARY_CH_PASSWORD",
		"fanout.postgres.dsn":        "CANARY_PG_DSN",
		"fanout.s3.access_key":       "CANARY_S3_ACCESS_KEY",
		"fanout.s3.secret_key":       "CANARY_S3_SECRET_KEY",
		"dedupe.redis_password":      "CANARY_REDIS_PASSWORD",
		"cortex_bridge.api_key":      "CANARY_CORTEX_API_KEY",
		"eventbus.redis.password":    "CANARY_EB_REDIS_PASSWORD",
		"eventbus.nats.password":     "CANARY_EB_NATS_PASSWORD",
	}

	cfg.Auth.Value = secrets["auth.value"]
	cfg.Auth.ServerSecret = secrets["auth.server_secret"]
	cfg.Fanout.Outputs = []collectorconfig.FanoutOutputConfig{{
		Name:       "test",
		Type:       "s3",
		Enabled:    true,
		ClickHouse: collectorconfig.FanoutClickHouseConfig{Password: secrets["fanout.clickhouse.password"]},
		Postgres:   collectorconfig.FanoutPostgresConfig{DSN: secrets["fanout.postgres.dsn"]},
		S3: collectorconfig.FanoutS3Config{
			AccessKey: secrets["fanout.s3.access_key"],
			SecretKey: secrets["fanout.s3.secret_key"],
		},
	}}
	cfg.Dedupe.RedisPassword = secrets["dedupe.redis_password"]
	cfg.CortexBridge.APIKey = secrets["cortex_bridge.api_key"]
	cfg.EventBus.Redis.Password = secrets["eventbus.redis.password"]
	cfg.EventBus.NATS.Password = secrets["eventbus.nats.password"]

	out, err := marshalPrintableConfig(cfg)
	if err != nil {
		t.Fatalf("marshal printable config: %v", err)
	}
	printed := string(out)
	for field, secret := range secrets {
		if strings.Contains(printed, secret) {
			t.Errorf("config print leaked %s value %q", field, secret)
		}
	}
	if got := strings.Count(printed, collectorconfig.RedactedMarker); got < len(secrets) {
		t.Errorf("expected at least %d redaction markers, got %d:\n%s", len(secrets), got, printed)
	}

	// Redaction must not mutate the caller's config (fanout outputs are a slice).
	if cfg.Auth.Value != secrets["auth.value"] ||
		cfg.Auth.ServerSecret != secrets["auth.server_secret"] ||
		cfg.Fanout.Outputs[0].S3.SecretKey != secrets["fanout.s3.secret_key"] ||
		cfg.EventBus.Redis.Password != secrets["eventbus.redis.password"] {
		t.Fatalf("redaction mutated the source config")
	}
}

func TestConfigCommandPrintRedactsEnvSecret(t *testing.T) {
	const apiKey = "lz_sec_live_canary_secret_value"
	t.Setenv("COLLECTOR_API_KEY", apiKey)

	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  addr: ":9191"
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	out := runConfigCommandCaptureOutput(t, []string{"print", "-c", path})
	if strings.Contains(out, apiKey) {
		t.Fatalf("config print leaked API key: %s", out)
	}
	if !strings.Contains(out, collectorconfig.RedactedMarker) {
		t.Fatalf("expected redacted marker in config print output: %s", out)
	}
}

func TestConfigCommandValidate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  shutdown_timeout: 3s
duckdb:
  flush_interval: 250ms
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if err := configCommand([]string{"validate", "-c", path}); err != nil {
		t.Fatalf("config validate: %v", err)
	}
}

func TestConfigCommandValidateFailFast(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
collector:
  max_body_bytes: 0
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	err := configCommand([]string{"validate", "-c", path})
	if err == nil || !strings.Contains(err.Error(), "invalid config: collector.max_body_bytes must be > 0") {
		t.Fatalf("expected fail-fast validation error, got: %v", err)
	}
}

func TestLoadCollectorConfigFromArgsExplicitMissingConfigFileFails(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
	_, err := loadCollectorConfigFromArgs([]string{"-c", missing})
	if err == nil {
		t.Fatal("expected an explicit -c pointing at a missing file to fail")
	}
	if !strings.Contains(err.Error(), "config file") || !strings.Contains(err.Error(), missing) {
		t.Fatalf("expected an error identifying the missing config file, got: %v", err)
	}
}

func TestLoadCollectorConfigFromArgsNoConfigFileUsesDefaults(t *testing.T) {
	// The package working directory has no loza.yaml. Without an explicit -c,
	// the loader must keep falling back to built-in defaults instead of failing.
	if _, err := os.Stat("loza.yaml"); err == nil {
		t.Skip("loza.yaml present in package directory; cannot exercise a missing default")
	}
	cfg, err := loadCollectorConfigFromArgs(nil)
	if err != nil {
		t.Fatalf("missing default config file should fall back to defaults: %v", err)
	}
	if cfg.duckDBPath == "" {
		t.Fatal("expected built-in defaults to be applied when no -c is supplied")
	}
}

func TestConfigCommandValidateExplicitMissingConfigFileFails(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
	err := configCommand([]string{"validate", "-c", missing})
	if err == nil {
		t.Fatal("config validate must fail when -c points at a missing file")
	}
	if !strings.Contains(err.Error(), missing) {
		t.Fatalf("expected the error to name the missing config file, got: %v", err)
	}
}

func TestConfigCommandPrintExplicitMissingConfigFileFails(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist.yaml")
	err := configCommand([]string{"print", "-c", missing})
	if err == nil {
		t.Fatal("config print must fail when -c points at a missing file")
	}
	if !strings.Contains(err.Error(), "config file") {
		t.Fatalf("expected a config file error, got: %v", err)
	}
}

func TestLoadCollectorConfigFromArgsFlushInterval(t *testing.T) {
	cfg, err := loadCollectorConfigFromArgs([]string{"--flush-interval", "500ms"})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.duckDBFlushInterval != 500*time.Millisecond {
		t.Fatalf("unexpected flush interval: %s", cfg.duckDBFlushInterval)
	}
}

func TestLoadCollectorConfigWithWriterLoopAndExport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.yaml")
	raw := `
duckdb:
  writer_loop: true
  writer_queue_size: 256
  checkpoint_interval: 1m
  export:
    enabled: true
    format: parquet
    interval: 2m
    path: ./exports
`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := loadCollectorConfigFromArgs([]string{"-c", path})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if !cfg.duckDBWriterLoop || cfg.duckDBWriterQueueSize != 256 {
		t.Fatalf("writer loop config not mapped")
	}
	if cfg.duckDBCheckpointIntvl != time.Minute {
		t.Fatalf("checkpoint interval mismatch: %s", cfg.duckDBCheckpointIntvl)
	}
	if !cfg.duckDBExportEnabled || cfg.duckDBExportInterval != 2*time.Minute || cfg.duckDBExportPath != "./exports" {
		t.Fatalf("export config mismatch")
	}
}

func TestLoadCollectorConfigDuckDBNewOptions(t *testing.T) {
	// ensure CLI flags and env vars map to new duckdb options
	t.Setenv("DUCKDB_USE_APPENDER", "true")
	t.Setenv("DUCKDB_WRITE_TIMEOUT", "5s")
	t.Setenv("DUCKDB_RETRY_ATTEMPTS", "3")
	t.Setenv("DUCKDB_RETRY_BACKOFF", "100ms")

	cfg, err := loadCollectorConfigFromArgs([]string{"--use-appender", "--write-timeout", "10s", "--retry-attempts", "5", "--retry-backoff", "200ms"})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	// CLI flags should override env
	if !cfg.duckDBUseAppender {
		t.Fatalf("expected use_appender from flag to be true")
	}
	if cfg.duckDBWriteTimeout != 10*time.Second {
		t.Fatalf("unexpected write timeout: %s", cfg.duckDBWriteTimeout)
	}
	if cfg.duckDBRetryAttempts != 5 {
		t.Fatalf("unexpected retry attempts: %d", cfg.duckDBRetryAttempts)
	}
	if cfg.duckDBRetryBackoff != 200*time.Millisecond {
		t.Fatalf("unexpected retry backoff: %s", cfg.duckDBRetryBackoff)
	}
}

func runConfigCommandCaptureOutput(t *testing.T, args []string) string {
	t.Helper()
	orig := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	defer func() { os.Stdout = orig }()

	done := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, r)
		done <- buf.String()
	}()

	if err := configCommand(args); err != nil {
		t.Fatalf("config command: %v", err)
	}
	_ = w.Close()
	return <-done
}

func TestValidateFileConfigFanoutDeliveryPolicy(t *testing.T) {
	cfg := validFileConfig()
	cfg.Fanout.Delivery.Policy = "invalid"
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "fanout.delivery.policy") {
		t.Fatalf("expected fanout policy validation error, got: %v", err)
	}
}

func TestValidateFileConfigFanoutFallbackRequiresOutput(t *testing.T) {
	cfg := validFileConfig()
	cfg.Fanout.Delivery.Fallback.Enabled = true
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "requires exactly one enabled fallback output") {
		t.Fatalf("expected fallback output validation error, got: %v", err)
	}
}

func TestValidateFileConfigFanoutOutputValidation(t *testing.T) {
	cfg := validFileConfig()
	cfg.Storage.EncryptionKey = "test-storage-encryption-key"
	cfg.Fanout.Outputs = []collectorconfig.FanoutOutputConfig{
		{
			Name:    "secondary-copy",
			Role:    "secondary",
			Type:    "duckdb",
			Enabled: true,
			DuckDB: collectorconfig.FanoutDuckDBConfig{
				Path:  "copy.db",
				Table: "events_copy",
			},
		},
		{
			Name:    "fallback-copy",
			Role:    "fallback",
			Type:    "duckdb",
			Enabled: true,
			DuckDB: collectorconfig.FanoutDuckDBConfig{
				Path: "fallback.db",
			},
		},
	}
	cfg.Fanout.Delivery.Fallback.Enabled = true
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("expected valid fanout config, got: %v", err)
	}
}

func TestValidateFileConfigPostgresFanoutOutputValidation(t *testing.T) {
	cfg := validFileConfig()
	cfg.Storage.EncryptionKey = "test-storage-encryption-key"
	cfg.Fanout.Outputs = []collectorconfig.FanoutOutputConfig{
		{
			Name:    "pg-copy",
			Role:    "secondary",
			Type:    "postgres",
			Enabled: true,
			Postgres: collectorconfig.FanoutPostgresConfig{
				DSN:       "postgres://user:pass@localhost:5432/loza?sslmode=disable",
				Table:     "events_copy",
				RawColumn: "raw_payload",
			},
		},
	}
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("expected valid postgres fanout config, got: %v", err)
	}
}

func TestValidateFileConfigQueueModeRequiresKafka(t *testing.T) {
	cfg := validFileConfig()
	cfg.Reliability.Mode = "queue"
	cfg.Kafka.Brokers = nil
	cfg.Kafka.Topic = ""
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "kafka.brokers") {
		t.Fatalf("expected kafka broker validation error, got: %v", err)
	}
}

func TestValidateFileConfigRejectsInvalidKafkaAcks(t *testing.T) {
	cfg := validFileConfig()
	cfg.Kafka.Acks = "leader"
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "kafka.acks") {
		t.Fatalf("expected kafka.acks validation error, got: %v", err)
	}
}

func TestValidateFileConfigRedisDedupeRequiresRedisAddr(t *testing.T) {
	cfg := validFileConfig()
	cfg.Dedupe.Enabled = true
	cfg.Dedupe.Backend = "redis"
	cfg.Dedupe.RedisAddr = ""
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "dedupe.redis_addr") {
		t.Fatalf("expected dedupe.redis_addr validation error, got: %v", err)
	}
}

// TestMarshalPrintableConfigRedactsAllSecrets is the regression test for the
// cleartext credential disclosure in `config print`. Every secret-bearing
// field is populated with a unique sentinel; none of those sentinels may
// appear in the printable output.
func TestMarshalPrintableConfigRedactsAllSecrets(t *testing.T) {
	cfg := validFileConfig()

	// Auth secrets (including values resolved from env at load time).
	cfg.Auth.ValueEnv = "SENTINEL_AUTH_VALUE_ENV"
	cfg.Auth.Value = "SENTINEL_AUTH_VALUE"
	cfg.Auth.ServerSecret = "SENTINEL_AUTH_SERVER_SECRET"
	cfg.Auth.Grants = []collectorconfig.AuthGrantConfig{{
		Name: "grant", Collector: "c",
		PasswordEnv: "SENTINEL_GRANT_PASSWORD_ENV",
		PublicIDEnv: "SENTINEL_GRANT_PUBLIC_ID_ENV",
	}}
	cfg.Auth.Keys = []collectorconfig.AuthKeyConfig{{
		Name: "key", KeyID: "kid",
		SecretEnv: "SENTINEL_KEY_SECRET_ENV",
	}}
	cfg.Auth.Tokens = []collectorconfig.AuthTokenConfig{{
		Name: "token", TokenEnv: "SENTINEL_TOKEN_ENV",
	}}

	// Storage encryption key (the resolved value is yaml:"-" but the env
	// reference is printable, so redact both).
	cfg.Storage.EncryptionKeyEnv = "SENTINEL_STORAGE_ENCRYPTION_KEY_ENV"
	cfg.Storage.EncryptionKey = "SENTINEL_STORAGE_ENCRYPTION_KEY"

	// Database connection credentials.
	cfg.Database.Connections = []collectorconfig.DatabaseConnectionConfig{{
		Name: "pg", Type: "postgres",
		UsernameEnv: "SENTINEL_DB_USERNAME_ENV",
		PasswordEnv: "SENTINEL_DB_PASSWORD_ENV",
	}}

	// Fanout destination credentials.
	cfg.Fanout.Outputs = []collectorconfig.FanoutOutputConfig{{
		Name: "out", Type: "clickhouse",
		ClickHouse: collectorconfig.FanoutClickHouseConfig{Password: "SENTINEL_CH_PASSWORD"},
		Postgres:   collectorconfig.FanoutPostgresConfig{DSN: "SENTINEL_PG_DSN"},
		S3: collectorconfig.FanoutS3Config{
			AccessKey: "SENTINEL_S3_ACCESS_KEY", SecretKey: "SENTINEL_S3_SECRET_KEY",
		},
		GCS: collectorconfig.FanoutGCSConfig{CredentialsFile: "SENTINEL_GCS_CREDS_FILE"},
	}}

	// Dedupe, cortex bridge and event bus secrets.
	cfg.Dedupe.Key = "SENTINEL_DEDUPE_KEY"
	cfg.Dedupe.RedisPassword = "SENTINEL_DEDUPE_REDIS_PASSWORD"
	cfg.CortexBridge.APIKey = "SENTINEL_CORTEX_API_KEY"
	cfg.EventBus.Redis.Password = "SENTINEL_EVENTBUS_REDIS_PASSWORD"
	cfg.EventBus.NATS.Password = "SENTINEL_EVENTBUS_NATS_PASSWORD"

	secrets := []string{
		"SENTINEL_AUTH_VALUE_ENV", "SENTINEL_AUTH_VALUE", "SENTINEL_AUTH_SERVER_SECRET",
		"SENTINEL_GRANT_PASSWORD_ENV", "SENTINEL_GRANT_PUBLIC_ID_ENV",
		"SENTINEL_KEY_SECRET_ENV", "SENTINEL_TOKEN_ENV",
		"SENTINEL_STORAGE_ENCRYPTION_KEY_ENV", "SENTINEL_STORAGE_ENCRYPTION_KEY",
		"SENTINEL_DB_USERNAME_ENV", "SENTINEL_DB_PASSWORD_ENV",
		"SENTINEL_CH_PASSWORD", "SENTINEL_PG_DSN",
		"SENTINEL_S3_ACCESS_KEY", "SENTINEL_S3_SECRET_KEY", "SENTINEL_GCS_CREDS_FILE",
		"SENTINEL_DEDUPE_KEY", "SENTINEL_DEDUPE_REDIS_PASSWORD",
		"SENTINEL_CORTEX_API_KEY", "SENTINEL_EVENTBUS_REDIS_PASSWORD",
		"SENTINEL_EVENTBUS_NATS_PASSWORD",
	}
	for _, secret := range secrets {
		if secret == "" {
			t.Fatal("test sentinel must be non-empty")
		}
	}

	out, err := marshalPrintableConfig(cfg)
	if err != nil {
		t.Fatalf("marshal printable config: %v", err)
	}
	printed := string(out)

	for _, secret := range secrets {
		if strings.Contains(printed, secret) {
			t.Errorf("secret %q leaked into config print output:\n%s", secret, printed)
		}
	}
	if !strings.Contains(printed, collectorconfig.RedactedMarker) {
		t.Errorf("expected %q marker in printable output", collectorconfig.RedactedMarker)
	}

	// Non-secret fields must still be present, and the source config must not
	// be mutated by redaction.
	if cfg.Auth.ServerSecret != "SENTINEL_AUTH_SERVER_SECRET" {
		t.Fatal("source config was mutated by redaction")
	}
	if !strings.Contains(printed, cfg.Collector.Addr) {
		t.Errorf("non-secret field collector.addr missing from printable output")
	}
}

func TestLoadCollectorConfigQueueModeFromEnv(t *testing.T) {
	t.Setenv("COLLECTOR_RELIABILITY_MODE", "queue")
	t.Setenv("COLLECTOR_KAFKA_BROKERS", "k1:9092, k2:9092")
	t.Setenv("COLLECTOR_KAFKA_TOPIC", "loza-events")
	t.Setenv("LOZA_WORKER_CONSUMER_GROUP", "loza-worker-test")
	t.Setenv("LOZA_WORKER_POLL_TIMEOUT", "3s")

	cfg, err := loadCollectorConfigFromArgs(nil)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.reliabilityMode != "queue" {
		t.Fatalf("expected queue mode, got %q", cfg.reliabilityMode)
	}
	if len(cfg.kafkaBrokers) != 2 || cfg.kafkaBrokers[0] != "k1:9092" || cfg.kafkaBrokers[1] != "k2:9092" {
		t.Fatalf("unexpected kafka brokers: %#v", cfg.kafkaBrokers)
	}
	if cfg.kafkaTopic != "loza-events" {
		t.Fatalf("unexpected kafka topic: %q", cfg.kafkaTopic)
	}
	if cfg.workerConsumerGroup != "loza-worker-test" {
		t.Fatalf("unexpected worker group: %q", cfg.workerConsumerGroup)
	}
	if cfg.workerPollTimeout != 3*time.Second {
		t.Fatalf("unexpected worker poll timeout: %s", cfg.workerPollTimeout)
	}
}

func TestValidateFileConfigJWTModeRequiresIssuerAndAudience(t *testing.T) {
	cfg := validFileConfig()
	cfg.Identity.Mode = "jwt"
	cfg.Auth.JWT.Issuer = "https://issuer.loza.test"
	cfg.Auth.JWT.Audience = []string{"loza-collector"}
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("valid jwt identity config rejected: %v", err)
	}

	cfg.Auth.JWT.Issuer = ""
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "auth.jwt.issuer") {
		t.Fatalf("expected jwt issuer validation error, got: %v", err)
	}

	cfg.Auth.JWT.Issuer = "https://issuer.loza.test"
	cfg.Auth.JWT.Audience = []string{"  "}
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "auth.jwt.audience") {
		t.Fatalf("expected jwt audience validation error, got: %v", err)
	}
}

func TestLoadCollectorConfigJWTClaimsFromEnv(t *testing.T) {
	t.Setenv("COLLECTOR_IDENTITY_MODE", "jwt")
	t.Setenv("COLLECTOR_JWT_ISSUER", "https://issuer.loza.test")
	t.Setenv("COLLECTOR_JWT_AUDIENCE", "loza-collector, loza-admin")
	t.Setenv("COLLECTOR_JWT_SUBJECT", "ingest-service")

	cfg, err := loadCollectorConfigFromArgs(nil)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.identityMode != "jwt" {
		t.Fatalf("expected jwt identity mode, got %q", cfg.identityMode)
	}
	if cfg.jwtIssuer != "https://issuer.loza.test" {
		t.Fatalf("unexpected jwt issuer: %q", cfg.jwtIssuer)
	}
	if len(cfg.jwtAudience) != 2 || cfg.jwtAudience[0] != "loza-collector" || cfg.jwtAudience[1] != "loza-admin" {
		t.Fatalf("unexpected jwt audience: %#v", cfg.jwtAudience)
	}
	if cfg.jwtSubject != "ingest-service" {
		t.Fatalf("unexpected jwt subject: %q", cfg.jwtSubject)
	}
}

func TestValidateFileConfigSpoolReplayRecordLimit(t *testing.T) {
	cfg := validFileConfig()
	cfg.Reliability.Mode = "spool"
	cfg.Storage.EncryptionKey = "config-validation-test-key"

	// Default 256 KiB and 16 MiB encrypted events fit within the raised replay ceiling.
	cfg.Limits.MaxEventBytes = 262144
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("default encrypted max_event_bytes rejected: %v", err)
	}
	cfg.Limits.MaxEventBytes = maxSpoolReplayRecordBytes
	if err := validateFileConfig(cfg); err != nil {
		t.Fatalf("16 MiB encrypted max_event_bytes rejected: %v", err)
	}

	// An event whose encrypted stored line exceeds the 64 MiB hard replay ceiling must be rejected.
	cfg.Limits.MaxEventBytes = maxSpoolReplayHardLimitBytes
	if err := validateFileConfig(cfg); err == nil || !strings.Contains(err.Error(), "limits.max_event_bytes") {
		t.Fatalf("expected spool replay ceiling validation error, got: %v", err)
	}
}
