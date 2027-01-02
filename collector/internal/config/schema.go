package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	lozacollector "github.com/astraive/loza/collector"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Version      string                  `yaml:"version"`
	Collector    CollectorConfig         `yaml:"collector"`
	Auth         AuthConfig              `yaml:"auth"`
	RateLimit    RateLimitConfig         `yaml:"rate_limit"`
	Routes       RoutesConfig            `yaml:"routes"`
	Storage      StorageConfig           `yaml:"storage"`
	Database     DatabaseConfig          `yaml:"database"`
	DuckDB       DuckDBConfig            `yaml:"duckdb"`
	LQL          LQLConfig               `yaml:"lql"`
	Retention    RetentionConfig         `yaml:"retention"`
	Kafka        KafkaConfig             `yaml:"kafka"`
	Worker       WorkerConfig            `yaml:"worker"`
	Logging      LoggingConfig           `yaml:"logging"`
	Metrics      MetricsConfig           `yaml:"metrics"`
	Reliability  ReliabilityConfig       `yaml:"reliability"`
	Limits       LimitsConfig            `yaml:"limits"`
	Identity     IdentityConfig          `yaml:"identity"`
	Privacy      PrivacyConfig           `yaml:"privacy"`
	Components   ComponentRegistryConfig `yaml:"components"`
	Retry        RetryConfig             `yaml:"retry"`
	DeadLetter   DeadLetterConfig        `yaml:"dead_letter"`
	Fanout       FanoutConfig            `yaml:"fanout"`
	Dedupe       DedupeConfig            `yaml:"dedupe"`
	Schema       SchemaGovernanceConfig  `yaml:"schema_governance"`
	CortexBridge CortexBridgeConfig      `yaml:"cortex_bridge"`
	EventBus     EventBusConfig          `yaml:"eventbus"`
}

type CollectorConfig struct {
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	MaxBodyBytes      int64         `yaml:"max_body_bytes"`
	MaxEventsPerReq   int           `yaml:"max_events_per_request"`
	Server            ServerConfig  `yaml:"server"`
}

type ServerConfig struct {
	HTTP    HTTPConfig    `yaml:"http"`
	GRPC    GRPCConfig    `yaml:"grpc"`
	GraphQL GraphQLConfig `yaml:"graphql"`
}

type HTTPConfig struct {
	Enabled           bool          `yaml:"enabled"`
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	MaxBodyBytes      int64         `yaml:"max_body_bytes"`
	MaxHeaderBytes    int64         `yaml:"max_header_bytes"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	TLS               TLSConfig     `yaml:"tls"`
	// DevAllowLocalhostOrigins permits loopback origins and Origin-less requests
	// on the tail WebSocket. Development only; keep false in production.
	DevAllowLocalhostOrigins bool `yaml:"dev_allow_localhost_origins"`
}

type GRPCConfig struct {
	Enabled              bool            `yaml:"enabled"`
	Port                 string          `yaml:"port"`
	MaxConnections       int             `yaml:"max_connections"`
	MaxConcurrentStreams int             `yaml:"max_concurrent_streams"`
	MaxRecvMsgSize       int             `yaml:"max_recv_msg_size"`
	MaxSendMsgSize       int             `yaml:"max_send_msg_size"`
	Keepalive            KeepaliveConfig `yaml:"keepalive"`
	TLS                  TLSConfig       `yaml:"tls"`
}

type KeepaliveConfig struct {
	MaxConnectionAge      time.Duration `yaml:"max_connection_age"`
	MaxConnectionAgeGrace time.Duration `yaml:"max_connection_age_grace"`
	Time                  time.Duration `yaml:"time"`
	Timeout               time.Duration `yaml:"timeout"`
}

type TLSConfig struct {
	Enabled           bool   `yaml:"enabled"`
	CertFile          string `yaml:"cert_file"`
	KeyFile           string `yaml:"key_file"`
	ClientCAFile      string `yaml:"client_ca_file"`
	RequireClientCert bool   `yaml:"require_client_cert"`
}

type GraphQLConfig struct {
	Enabled    bool   `yaml:"enabled"`
	Port       string `yaml:"port"`
	Playground bool   `yaml:"playground"`
	DepthLimit int    `yaml:"depth_limit"`
	BatchLimit int    `yaml:"batch_limit"`
}

type AuthConfig struct {
	Enabled           bool                  `yaml:"enabled"`
	Header            string                `yaml:"header"`
	ValueEnv          string                `yaml:"value_env"`
	Value             string                `yaml:"value"`
	AllowLocalDevKeys bool                  `yaml:"allow_local_dev_keys"`
	ServerSecret      string                `yaml:"server_secret"`
	CacheTTL          time.Duration         `yaml:"cache_ttl"`
	NegativeCacheTTL  time.Duration         `yaml:"negative_cache_ttl"`
	JWT               AuthJWTConfig         `yaml:"jwt"`
	DefaultCollector  string                `yaml:"default_collector"`
	Collectors        []AuthCollectorConfig `yaml:"collectors"`
	Grants            []AuthGrantConfig     `yaml:"grants"`
	Keys              []AuthKeyConfig       `yaml:"keys"`
	Tokens            []AuthTokenConfig     `yaml:"tokens"`
}

// AuthJWTConfig declares the protected claims a JWT must carry when
// identity.mode is "jwt". Issuer and Audience are required in that mode;
// Subject is optional and, when set, must match the token's "sub" claim.
// Audience is matched as "any of" the configured values (RFC 7519 aud).
type AuthJWTConfig struct {
	Issuer   string   `yaml:"issuer"`
	Audience []string `yaml:"audience"`
	Subject  string   `yaml:"subject"`
}

// AuthCollectorConfig declares a collector that may be targeted by a grant.
// Slugs are validated by the command configuration loader.
type AuthCollectorConfig struct {
	Slug string `yaml:"slug"`
}

// AuthGrantConfig binds one credential to one named collector. A private grant
// uses username and password_env; a public grant resolves an opaque public ID
// from public_id_env with no password. Public access IDs are bearer capabilities
// and must not be logged or included in validation errors.
type AuthGrantConfig struct {
	Name                 string   `yaml:"name"`
	Collector            string   `yaml:"collector"`
	Username             string   `yaml:"username"`
	PasswordEnv          string   `yaml:"password_env"`
	PublicIDEnv          string   `yaml:"public_id_env"`
	Permissions          []string `yaml:"permissions"`
	AllowedEnvs          []string `yaml:"allowed_envs"`
	AllowedServices      []string `yaml:"allowed_services"`
	AllowedOrigins       []string `yaml:"allowed_origins"`
	AllowedIPs           []string `yaml:"allowed_ips"`
	MaxPayloadBytes      int      `yaml:"max_payload_bytes"`
	MaxRequestsPerMinute int      `yaml:"max_requests_per_minute"`
	MaxEventsPerMinute   int      `yaml:"max_events_per_minute"`
}

// AuthKeyConfig defines an API-key credential. Collector and Permissions bind
// the key to one collector resource for canonical data-plane routes. Both must
// be supplied together; unscoped keys are retained only for legacy root routes.
type AuthKeyConfig struct {
	Name                 string   `yaml:"name"`
	KeyID                string   `yaml:"key_id"`
	SecretEnv            string   `yaml:"secret_env"`
	Kind                 string   `yaml:"kind"`
	Mode                 string   `yaml:"mode"`
	Roles                []string `yaml:"roles"`
	Collector            string   `yaml:"collector"`
	Permissions          []string `yaml:"permissions"`
	AllowedEnvs          []string `yaml:"allowed_envs"`
	AllowedServices      []string `yaml:"allowed_services"`
	AllowedOrigins       []string `yaml:"allowed_origins"`
	AllowedIPs           []string `yaml:"allowed_ips"`
	MaxPayloadBytes      int      `yaml:"max_payload_bytes"`
	MaxRequestsPerMinute int      `yaml:"max_requests_per_minute"`
	MaxEventsPerMinute   int      `yaml:"max_events_per_minute"`
}

// AuthTokenConfig defines an opaque Bearer token. Token values are sourced
// only from an environment variable and are stored by an HMAC-derived ID.
type AuthTokenConfig struct {
	Name                 string   `yaml:"name"`
	TokenEnv             string   `yaml:"token_env"`
	Mode                 string   `yaml:"mode"`
	Roles                []string `yaml:"roles"`
	Collector            string   `yaml:"collector"`
	Permissions          []string `yaml:"permissions"`
	AllowedEnvs          []string `yaml:"allowed_envs"`
	AllowedServices      []string `yaml:"allowed_services"`
	AllowedOrigins       []string `yaml:"allowed_origins"`
	AllowedIPs           []string `yaml:"allowed_ips"`
	MaxPayloadBytes      int      `yaml:"max_payload_bytes"`
	MaxRequestsPerMinute int      `yaml:"max_requests_per_minute"`
	MaxEventsPerMinute   int      `yaml:"max_events_per_minute"`
}

type RateLimitConfig struct {
	Enabled bool    `yaml:"enabled"`
	RPS     float64 `yaml:"rps"`
	Burst   int     `yaml:"burst"`
}

type RoutesConfig struct {
	Ingest  string `yaml:"ingest"`
	Health  string `yaml:"health"`
	Ready   string `yaml:"ready"`
	Metrics string `yaml:"metrics"`
}

type StorageConfig struct {
	Primary           string `yaml:"primary"`
	Connection        string `yaml:"connection"`
	EncryptionKeyEnv  string `yaml:"encryption_key_env"`
	EncryptionKey     string `yaml:"-"`
	AllowUnencrypted  bool   `yaml:"allow_unencrypted"`
	AllowEphemeralKey bool   `yaml:"allow_ephemeral_key"`
	ErrorTriageFile   string `yaml:"error_triage_file"`
}

// DatabaseConfig contains named, Collector-owned query connections.
type DatabaseConfig struct {
	Connections []DatabaseConnectionConfig `yaml:"connections"`
}

// DatabaseConnectionConfig describes one server-side database connection.
// Secret values are referenced by environment variable names and are never
// serialized in runtime metadata.
type DatabaseConnectionConfig struct {
	Name              string            `yaml:"name"`
	Type              string            `yaml:"type"`
	Enabled           bool              `yaml:"enabled"`
	Path              string            `yaml:"path"`
	Driver            string            `yaml:"driver"`
	Host              string            `yaml:"host"`
	Port              int               `yaml:"port"`
	Hosts             []string          `yaml:"hosts"`
	Database          string            `yaml:"database"`
	UsernameEnv       string            `yaml:"username_env"`
	PasswordEnv       string            `yaml:"password_env"`
	SSLMode           string            `yaml:"ssl_mode"`
	TLS               bool              `yaml:"tls"`
	Table             string            `yaml:"table"`
	RawColumn         string            `yaml:"raw_column"`
	StoreRaw          bool              `yaml:"store_raw"`
	Schema            map[string]string `yaml:"schema"`
	ColumnTypes       map[string]string `yaml:"column_types"`
	ConnectionTimeout time.Duration     `yaml:"connection_timeout"`
	QueryTimeout      time.Duration     `yaml:"query_timeout"`
}

type DuckDBConfig struct {
	Path                 string        `yaml:"path"`
	Driver               string        `yaml:"driver"`
	Table                string        `yaml:"table"`
	RawColumn            string        `yaml:"raw_column"`
	StoreRaw             bool          `yaml:"store_raw"`
	CheckpointOnShutdown bool          `yaml:"checkpoint_on_shutdown"`
	CheckpointInterval   time.Duration `yaml:"checkpoint_interval"`
	MaxOpenConns         int           `yaml:"max_open_conns"`
	MaxIdleConns         int           `yaml:"max_idle_conns"`
	BatchSize            int           `yaml:"batch_size"`
	FlushInterval        time.Duration `yaml:"flush_interval"`
	WriterLoop           bool          `yaml:"writer_loop"`
	WriterQueueSize      int           `yaml:"writer_queue_size"`
	// UseAppender enables DuckDB Appender API for higher throughput when available.
	UseAppender bool `yaml:"use_appender"`
	// WriteTimeout bounds background writes when no caller deadline is present.
	WriteTimeout time.Duration `yaml:"write_timeout"`
	// RetryAttempts controls retries for transient DB errors.
	RetryAttempts int `yaml:"retry_attempts"`
	// RetryBackoff is the backoff between retry attempts.
	RetryBackoff time.Duration     `yaml:"retry_backoff"`
	Export       DuckDBExport      `yaml:"export"`
	Schema       map[string]string `yaml:"schema"`
	ColumnTypes  map[string]string `yaml:"column_types"`
}

type LQLConfig struct {
	Enabled                 bool          `yaml:"enabled"`
	Optional                bool          `yaml:"optional"`
	Binary                  string        `yaml:"binary"`
	ExpectedProtocolVersion int           `yaml:"expected_protocol_version"`
	ExpectedCompilerVersion string        `yaml:"expected_compiler_version"`
	ExpectedLanguageVersion string        `yaml:"expected_language_version"`
	StartupTimeout          time.Duration `yaml:"startup_timeout"`
	CompileTimeout          time.Duration `yaml:"compile_timeout"`
	MaxConcurrentRequests   int           `yaml:"max_concurrent_requests"`
}
type DuckDBExport struct {
	Enabled  bool          `yaml:"enabled"`
	Format   string        `yaml:"format"`
	Interval time.Duration `yaml:"interval"`
	Path     string        `yaml:"path"`
}

type RetentionConfig struct {
	Enabled bool  `yaml:"enabled"`
	Days    int   `yaml:"days"`
	MaxSize int64 `yaml:"max_size"`
}

type KafkaConfig struct {
	Brokers           []string      `yaml:"brokers"`
	Topic             string        `yaml:"topic"`
	Acks              string        `yaml:"acks"`               // 0, 1, all (default: all)
	RequestTimeout    time.Duration `yaml:"request_timeout"`    // per-request timeout
	EnableIdempotence bool          `yaml:"enable_idempotence"` // exactly-once semantics
	MaxRetries        int           `yaml:"max_retries"`        // producer retry count
	RetryBackoff      time.Duration `yaml:"retry_backoff"`      // backoff between retries
}

type WorkerConfig struct {
	ConsumerGroup       string        `yaml:"consumer_group"`
	PollTimeout         time.Duration `yaml:"poll_timeout"`
	CommitBatchSize     int           `yaml:"commit_batch_size"`
	CommitFlushInterval time.Duration `yaml:"commit_flush_interval"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type MetricsConfig struct {
	Prometheus bool `yaml:"prometheus"`
}

type ReliabilityConfig struct {
	Mode                  string        `yaml:"mode"`
	SpoolDir              string        `yaml:"spool_dir"`
	SpoolFile             string        `yaml:"spool_file"`
	MaxSpoolBytes         int64         `yaml:"max_spool_bytes"`
	Fsync                 bool          `yaml:"fsync"`
	DeliveryQueueSize     int           `yaml:"delivery_queue_size"`
	QueueDir              string        `yaml:"queue_dir"`               // local queue directory
	QueueBatchSize        int           `yaml:"queue_batch_size"`        // events per batch
	QueueBatchTimeout     time.Duration `yaml:"queue_batch_timeout"`     // batch timeout
	QueueFlushInterval    time.Duration `yaml:"queue_flush_interval"`    // flush interval
	QueueCircuitThreshold int           `yaml:"queue_circuit_threshold"` // failures before circuit opens
	QueueCircuitTimeout   time.Duration `yaml:"queue_circuit_timeout"`   // circuit reset timeout
}

type LimitsConfig struct {
	MaxInflightRequests int   `yaml:"max_inflight_requests"`
	MaxInflightEvents   int   `yaml:"max_inflight_events"`
	MaxQueueBytes       int64 `yaml:"max_queue_bytes"`
	MaxEventBytes       int64 `yaml:"max_event_bytes"`
	MaxAttrCount        int   `yaml:"max_attr_count"`
	MaxAttrDepth        int   `yaml:"max_attr_depth"`
	MaxStringLength     int   `yaml:"max_string_length"`
}

type IdentityConfig struct {
	Mode                  string   `yaml:"mode"`
	AuthIdentityWins      bool     `yaml:"auth_identity_wins"`
	AllowPayloadIdentity  bool     `yaml:"allow_payload_identity"`
	ServiceName           string   `yaml:"service_name"`
	ServiceVersion        string   `yaml:"service_version"`
	DeploymentEnvironment string   `yaml:"deployment_environment"`
	DeploymentRegion      string   `yaml:"deployment_region"`
	TenantID              string   `yaml:"tenant_id"`
	WorkspaceID           string   `yaml:"workspace_id"`
	OrganizationID        string   `yaml:"organization_id"`
	MTLSAllowedCNs        []string `yaml:"mtls_allowed_cns"`
	MTLSAllowedDNS        []string `yaml:"mtls_allowed_dns"`
	MTLSAllowedEmails     []string `yaml:"mtls_allowed_emails"`
	AllowedOrigins        []string `yaml:"allowed_origins"`
	TrustedProxies        []string `yaml:"trusted_proxies"`
}

type PrivacyConfig struct {
	Mode                 string   `yaml:"mode"`
	CollectorRedaction   bool     `yaml:"collector_redaction"`
	EmergencyRedaction   bool     `yaml:"emergency_redaction"`
	Allowlist            []string `yaml:"allowlist"`
	Blocklist            []string `yaml:"blocklist"`
	SecretScan           bool     `yaml:"secret_scan"`
	RightToDeleteEnabled bool     `yaml:"right_to_delete_enabled"`
}

type ComponentRegistryConfig struct {
	Receivers  []string `yaml:"receivers"`
	Processors []string `yaml:"processors"`
	Exporters  []string `yaml:"exporters"`
	Extensions []string `yaml:"extensions"`
}

type RetryConfig struct {
	Enabled        bool          `yaml:"enabled"`
	MaxAttempts    int           `yaml:"max_attempts"`
	InitialBackoff time.Duration `yaml:"initial_backoff"`
	MaxBackoff     time.Duration `yaml:"max_backoff"`
	Jitter         bool          `yaml:"jitter"`
}

type DeadLetterConfig struct {
	Enabled bool   `yaml:"enabled"`
	Path    string `yaml:"path"`
}

type FanoutConfig struct {
	Outputs  []FanoutOutputConfig       `yaml:"outputs"`
	Delivery FanoutDeliveryPolicyConfig `yaml:"delivery"`
}

type FanoutOutputConfig struct {
	Name       string                 `yaml:"name"`
	Role       string                 `yaml:"role"`
	Type       string                 `yaml:"type"`
	Connection string                 `yaml:"connection"`
	Enabled    bool                   `yaml:"enabled"`
	DuckDB     FanoutDuckDBConfig     `yaml:"duckdb"`
	Loki       FanoutLokiConfig       `yaml:"loki"`
	OTLP       FanoutOTLPConfig       `yaml:"otlp"`
	ClickHouse FanoutClickHouseConfig `yaml:"clickhouse"`
	Postgres   FanoutPostgresConfig   `yaml:"postgres"`
	S3         FanoutS3Config         `yaml:"s3"`
	GCS        FanoutGCSConfig        `yaml:"gcs"`
}

type FanoutDuckDBConfig struct {
	Path      string `yaml:"path"`
	Table     string `yaml:"table"`
	RawColumn string `yaml:"raw_column"`
	StoreRaw  *bool  `yaml:"store_raw"`
}

type FanoutLokiConfig struct {
	URL           string            `yaml:"url"`
	TenantID      string            `yaml:"tenant_id"`
	Labels        map[string]string `yaml:"labels"`
	BatchSize     int               `yaml:"batch_size"`
	FlushInterval time.Duration     `yaml:"flush_interval"`
	Timeout       time.Duration     `yaml:"timeout"`
}

type FanoutOTLPConfig struct {
	Endpoint string        `yaml:"endpoint"`
	Insecure bool          `yaml:"insecure"`
	Protocol string        `yaml:"protocol"`
	Timeout  time.Duration `yaml:"timeout"`
	Logger   string        `yaml:"logger"`
}

type FanoutClickHouseConfig struct {
	Addrs     []string          `yaml:"addrs"`
	Database  string            `yaml:"database"`
	Username  string            `yaml:"username"`
	Password  string            `yaml:"password"`
	Table     string            `yaml:"table"`
	Schema    map[string]string `yaml:"schema"`
	StoreRaw  bool              `yaml:"store_raw"`
	RawColumn string            `yaml:"raw_column"`
}

type FanoutPostgresConfig struct {
	DSN       string            `yaml:"dsn"`
	Table     string            `yaml:"table"`
	Schema    map[string]string `yaml:"schema"`
	StoreRaw  bool              `yaml:"store_raw"`
	RawColumn string            `yaml:"raw_column"`
}

type FanoutS3Config struct {
	Bucket        string            `yaml:"bucket"`
	Prefix        string            `yaml:"prefix"`
	Region        string            `yaml:"region"`
	Endpoint      string            `yaml:"endpoint"`
	AccessKey     string            `yaml:"access_key"`
	SecretKey     string            `yaml:"secret_key"`
	Schema        map[string]string `yaml:"schema"`
	BatchSize     int               `yaml:"batch_size"`
	FlushInterval time.Duration     `yaml:"flush_interval"`
}

type FanoutGCSConfig struct {
	Bucket          string            `yaml:"bucket"`
	Prefix          string            `yaml:"prefix"`
	CredentialsFile string            `yaml:"credentials_file"`
	Schema          map[string]string `yaml:"schema"`
	BatchSize       int               `yaml:"batch_size"`
	FlushInterval   time.Duration     `yaml:"flush_interval"`
}

type FanoutDeliveryPolicyConfig struct {
	Policy   string               `yaml:"policy"`
	Fallback FanoutFallbackConfig `yaml:"fallback"`
	DLQ      FanoutDLQConfig      `yaml:"dlq"`
}

type FanoutFallbackConfig struct {
	Enabled            bool `yaml:"enabled"`
	OnPrimaryFailure   bool `yaml:"on_primary_failure"`
	OnSecondaryFailure bool `yaml:"on_secondary_failure"`
	OnPolicyFailure    bool `yaml:"on_policy_failure"`
}

type FanoutDLQConfig struct {
	OnPrimaryFailure   bool `yaml:"on_primary_failure"`
	OnSecondaryFailure bool `yaml:"on_secondary_failure"`
	OnFallbackFailure  bool `yaml:"on_fallback_failure"`
	OnPolicyFailure    bool `yaml:"on_policy_failure"`
}

type DedupeConfig struct {
	Enabled       bool          `yaml:"enabled"`
	Key           string        `yaml:"key"`
	Window        time.Duration `yaml:"window"`
	Backend       string        `yaml:"backend"`
	RedisAddr     string        `yaml:"redis_addr"`
	RedisPassword string        `yaml:"redis_password"`
	RedisDB       int           `yaml:"redis_db"`
	RedisPrefix   string        `yaml:"redis_prefix"`
}

type SchemaGovernanceConfig struct {
	Mode           string                `yaml:"mode"`
	SchemaVersion  string                `yaml:"schema_version"`
	EventVersion   string                `yaml:"event_version"`
	RegistryFile   string                `yaml:"registry_file"`
	Registry       []SchemaRegistryEntry `yaml:"registry"`
	QuarantinePath string                `yaml:"quarantine_path"`
}

type SchemaRegistryEntry struct {
	SchemaVersion  string   `yaml:"schema_version"`
	EventVersion   string   `yaml:"event_version"`
	RequiredFields []string `yaml:"required_fields"`
}

type CortexBridgeConfig struct {
	Enabled       bool          `yaml:"enabled"`
	Mode          string        `yaml:"mode"`
	Endpoint      string        `yaml:"endpoint"`
	Insecure      bool          `yaml:"insecure"`
	Timeout       time.Duration `yaml:"timeout"`
	BatchSize     int           `yaml:"batch_size"`
	FlushInterval time.Duration `yaml:"flush_interval"`
	QueueSize     int           `yaml:"queue_size"`
	Header        string        `yaml:"header"`
	APIKey        string        `yaml:"api_key"`
}

type EventBusConfig struct {
	Type          string         `yaml:"type"`
	Topic         string         `yaml:"topic"`
	DLQTopic      string         `yaml:"dlq_topic"`
	ConsumerGroup string         `yaml:"consumer_group"`
	Memory        EBMemoryConfig `yaml:"memory"`
	Redis         EBRedisConfig  `yaml:"redis"`
	NATS          EBNATSConfig   `yaml:"nats"`
	Kafka         EBKafkaConfig  `yaml:"kafka"`
}

type EBMemoryConfig struct {
	BufferSize int `yaml:"buffer_size"`
}

type EBRedisConfig struct {
	Addr              string `yaml:"addr"`
	Password          string `yaml:"password"`
	DB                int    `yaml:"db"`
	Stream            string `yaml:"stream"`
	Group             string `yaml:"group"`
	MaxLen            int64  `yaml:"max_len"`
	FetchCount        int64  `yaml:"fetch_count"`
	PendingClaimCount int64  `yaml:"pending_claim_count"`
}

type EBNATSConfig struct {
	URL             string `yaml:"url"`
	Stream          string `yaml:"stream"`
	Subject         string `yaml:"subject"`
	Durable         string `yaml:"durable"`
	Username        string `yaml:"username"`
	Password        string `yaml:"password"`
	PullMaxMessages int    `yaml:"pull_max_messages"`
}

type EBKafkaConfig struct {
	Brokers           []string `yaml:"brokers"`
	Topic             string   `yaml:"topic"`
	ConsumerGroup     string   `yaml:"consumer_group"`
	Acks              string   `yaml:"acks"`
	EnableIdempotence bool     `yaml:"enable_idempotence"`
	MaxRetries        int      `yaml:"max_retries"`
	Compression       string   `yaml:"compression"`
	Partitions        int      `yaml:"partitions"`
	ReplicationFactor int      `yaml:"replication_factor"`
}

const (
	defaultsEnvVar   = "LOZA_COLLECTOR_DEFAULTS"
	defaultsFileName = "loza-collector.defaults.yaml"
)

var errDefaultsFileNotFound = errors.New("collector defaults file not found")

// defaultsTrustedPaths are deployment-controlled absolute locations for the
// collector defaults file. They are searched before anything derived from the
// current working directory.
var defaultsTrustedPaths = []string{"/app/config.yaml"}

// defaultsCWDCandidates are relative locations kept for source-checkout use
// (development and tests). They are a last resort and are skipped entirely
// for privileged processes, where the working directory may not be trusted.
var defaultsCWDCandidates = []string{
	defaultsFileName,
	filepath.Join("..", defaultsFileName),
	filepath.Join("..", "..", defaultsFileName),
}

// LoadDefaults reads and parses the bundled collector defaults file, falling
// back to the embedded loza-collector.defaults.yaml when no on-disk defaults
// file exists and LOZA_COLLECTOR_DEFAULTS is not set. Explicit overrides or
// malformed files still fail closed with a descriptive error.
func LoadDefaults() (Config, error) {
	path, err := findDefaultsFile()
	if err != nil {
		if errors.Is(err, errDefaultsFileNotFound) {
			var cfg Config
			if unmarshalErr := yaml.Unmarshal(lozacollector.DefaultConfigYAML, &cfg); unmarshalErr != nil {
				return Config{}, fmt.Errorf("parse embedded collector defaults: %w", unmarshalErr)
			}
			return cfg, nil
		}
		return Config{}, fmt.Errorf("resolve collector defaults: %w", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read collector defaults %s: %w", path, err)
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse collector defaults %s: %w", path, err)
	}
	return cfg, nil
}

// loadStrict parses exactly one YAML config document into cfg, rejecting
// unknown fields so that misspelled (e.g. security-related) settings are
// never silently dropped.
func loadStrict(data []byte, cfg *Config) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return err
	}
	var extra Config
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return fmt.Errorf("config must contain a single YAML document")
		}
		return err
	}
	return nil
}

// Load strictly parses one YAML config document into cfg. It mirrors LoadFile
// so that both entry points reject unknown fields and multiple documents.
func Load(data []byte, cfg *Config) error {
	return loadStrict(data, cfg)
}

// LoadFile reads and strictly parses one YAML config document into cfg.
func LoadFile(cfg *Config, path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config file %s: %w", path, err)
	}
	if err := loadStrict(raw, cfg); err != nil {
		return fmt.Errorf("parse config file %s: %w", path, err)
	}
	return nil
}

// findDefaultsFile resolves the file that supplies the collector's defaults.
// Those defaults include security-sensitive settings (auth.enabled and the
// route/sink definitions), so resolution is deliberately conservative:
//
//   - the LOZA_COLLECTOR_DEFAULTS override must be a clean absolute path with
//     no traversal segments and must point to a file with safe permissions;
//   - deployment-controlled absolute paths and locations derived from the
//     executable are preferred over anything relative to the working directory;
//   - working-directory-relative candidates are skipped for privileged
//     processes, so an attacker-controlled CWD cannot inject a defaults file.
func findDefaultsFile() (string, error) {
	if override := strings.TrimSpace(os.Getenv(defaultsEnvVar)); override != "" {
		path, err := cleanAbsolutePath(override)
		if err != nil {
			return "", fmt.Errorf("invalid %s: %w", defaultsEnvVar, err)
		}
		if err := verifyDefaultsFile(path); err != nil {
			return "", err
		}
		return path, nil
	}

	for _, candidate := range defaultsTrustedPaths {
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
			if err := verifyDefaultsFile(candidate); err == nil {
				return candidate, nil
			}
		}
	}

	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		for i := 0; i < 5; i++ {
			candidate := filepath.Join(dir, defaultsFileName)
			if info, statErr := os.Stat(candidate); statErr == nil && info.Mode().IsRegular() {
				if err := verifyDefaultsFile(candidate); err == nil {
					return candidate, nil
				}
			}
			dir = filepath.Dir(dir)
		}
	}

	if !runningPrivileged() {
		for _, candidate := range defaultsCWDCandidates {
			if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() {
				if err := verifyDefaultsFile(candidate); err == nil {
					return candidate, nil
				}
			}
		}
	}

	return "", fmt.Errorf("%w: %q not found in a trusted location (set %s to an absolute path)", errDefaultsFileNotFound, defaultsFileName, defaultsEnvVar)
}

// cleanAbsolutePath validates and normalizes a caller-supplied path. Relative
// paths and ".." traversal segments are rejected so the override cannot be
// used to point the collector at an arbitrary defaults file.
func cleanAbsolutePath(raw string) (string, error) {
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("path %q must be absolute", raw)
	}
	for _, segment := range strings.Split(filepath.ToSlash(raw), "/") {
		if segment == ".." {
			return "", fmt.Errorf("path %q must not contain traversal segments", raw)
		}
	}
	return filepath.Clean(raw), nil
}

// verifyDefaultsFile rejects files that other users can modify, because a
// planted defaults file could otherwise rewrite the entire security config.
func verifyDefaultsFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat collector defaults %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("collector defaults %s is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o022 != 0 {
		return fmt.Errorf("collector defaults %s has insecure permissions %o (must not be group- or world-writable)", path, perm)
	}
	return nil
}

// runningPrivileged reports whether the process has elevated (root)
// privileges. It returns false on platforms without that concept.
func runningPrivileged() bool {
	return os.Geteuid() == 0
}
