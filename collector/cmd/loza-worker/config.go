package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/astraive/loza/collector/internal/fanout"
)

var (
	workerConfigIdentPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

type workerFileConfig = collectorconfig.Config

type workerConfig struct {
	shutdownTimeout                time.Duration
	storageEncryptionKey           string
	duckDBPath                     string
	duckDBDriver                   string
	duckDBTable                    string
	duckDBRawColumn                string
	duckDBStoreRaw                 bool
	duckDBMaxOpenConns             int
	duckDBMaxIdleConns             int
	duckDBBatchSize                int
	duckDBFlushInterval            time.Duration
	duckDBWriterLoop               bool
	duckDBWriterQueueSize          int
	duckDBUseAppender              bool
	duckDBWriteTimeout             time.Duration
	duckDBRetryAttempts            int
	duckDBRetryBackoff             time.Duration
	duckDBSchema                   map[string]string
	duckDBColumnTypes              map[string]string
	kafkaBrokers                   []string
	kafkaTopic                     string
	workerConsumerGroup            string
	workerPollTimeout              time.Duration
	workerCommitBatchSize          int
	workerCommitFlushInterval      time.Duration
	retryEnabled                   bool
	retryMaxAttempts               int
	retryInitialBackoff            time.Duration
	retryMaxBackoff                time.Duration
	retryJitter                    bool
	dlqEnabled                     bool
	dlqPath                        string
	fanoutOutputs                  []fanout.Output
	deliveryPolicy                 string
	fallbackEnabled                bool
	fallbackOnPrimaryFail          bool
	fallbackOnSecondaryFail        bool
	fallbackOnPolicyFail           bool
	dlqOnPrimaryFail               bool
	dlqOnSecondaryFail             bool
	dlqOnFallbackFail              bool
	dlqOnPolicyFail                bool
	dedupeEnabled                  bool
	dedupeKey                      string
	dedupeWindow                   time.Duration
	dedupeBackend                  string
	dedupeRedisAddr                string
	dedupeRedisPassword            string
	dedupeRedisDB                  int
	dedupeRedisPrefix              string
	eventBusType                   string
	eventBusTopic                  string
	eventBusDLQTopic               string
	eventBusConsumerGroup          string
	eventBusMemoryBuffer           int
	eventBusRedisAddr              string
	eventBusRedisPassword          string
	eventBusRedisDB                int
	eventBusRedisStream            string
	eventBusRedisGroup             string
	eventBusRedisMaxLen            int64
	eventBusRedisFetchCount        int64
	eventBusRedisPendingClaimCount int64
	eventBusNATSURL                string
	eventBusNATSStream             string
	eventBusNATSSubject            string
	eventBusNATSDurable            string
	eventBusNATSPullMaxMessages    int
	eventBusKafkaBrokers           []string
	eventBusKafkaTopic             string
	eventBusKafkaGroup             string
	eventBusKafkaAcks              string
	eventBusKafkaIdempotent        bool
	eventBusKafkaMaxRetries        int
	eventBusKafkaCompress          string
	eventBusKafkaPartitions        int
	eventBusKafkaReplicationFactor int
}

func (c *workerConfig) buildEventBusConfig() eventbus.Config {
	cfg := eventbus.Config{
		Type:          c.eventBusType,
		Topic:         c.eventBusTopic,
		DLQTopic:      c.eventBusDLQTopic,
		ConsumerGroup: c.eventBusConsumerGroup,
		Memory: eventbus.MemoryConfig{
			BufferSize: c.eventBusMemoryBuffer,
		},
		Redis: eventbus.RedisConfig{
			Addr:              c.eventBusRedisAddr,
			Password:          c.eventBusRedisPassword,
			DB:                c.eventBusRedisDB,
			Stream:            c.eventBusRedisStream,
			Group:             c.eventBusRedisGroup,
			MaxLen:            c.eventBusRedisMaxLen,
			FetchCount:        c.eventBusRedisFetchCount,
			PendingClaimCount: c.eventBusRedisPendingClaimCount,
		},
		NATS: eventbus.NATSConfig{
			URL:             c.eventBusNATSURL,
			Stream:          c.eventBusNATSStream,
			Subject:         c.eventBusNATSSubject,
			Durable:         c.eventBusNATSDurable,
			PullMaxMessages: c.eventBusNATSPullMaxMessages,
		},
		Kafka: eventbus.KafkaConfig{
			Brokers:           c.eventBusKafkaBrokers,
			Topic:             c.eventBusKafkaTopic,
			ConsumerGroup:     c.eventBusKafkaGroup,
			Acks:              c.eventBusKafkaAcks,
			EnableIdempotence: c.eventBusKafkaIdempotent,
			MaxRetries:        c.eventBusKafkaMaxRetries,
			Compression:       c.eventBusKafkaCompress,
			Partitions:        c.eventBusKafkaPartitions,
			ReplicationFactor: c.eventBusKafkaReplicationFactor,
		},
	}
	if cfg.Topic == "" {
		cfg.Topic = "loza.events.raw"
	}
	if cfg.ConsumerGroup == "" {
		cfg.ConsumerGroup = "loza-worker"
	}
	return cfg
}

// loadWorkerFileConfig overlays path on top of fc. An explicitly supplied -c
// is mandatory: any stat, read, or parse failure is returned instead of being
// silently ignored in favour of defaults. Without -c the previous best-effort
// behaviour is kept, tolerating a missing default file.
func loadWorkerFileConfig(fc *workerFileConfig, path string, cfgFileExplicit bool) error {
	if _, err := os.Stat(path); err != nil {
		if cfgFileExplicit {
			return fmt.Errorf("config file %q: %w", path, err)
		}
		return nil
	}
	return collectorconfig.LoadFile(fc, path)
}

func loadWorkerConfigFromArgs(args []string) (workerConfig, error) {
	cfgFile := "loza.yaml"
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.StringVar(&cfgFile, "c", cfgFile, "path to config file")
	duckDBUseAppender := fs.Bool("use-appender", false, "enable duckdb appender (overrides config)")
	duckDBWriteTimeout := fs.Duration("write-timeout", 0, "duckdb write timeout (overrides config)")
	duckDBRetryAttempts := fs.Int("retry-attempts", -1, "duckdb retry attempts (overrides config)")
	duckDBRetryBackoff := fs.Duration("retry-backoff", 0, "duckdb retry backoff (overrides config)")
	if err := fs.Parse(args); err != nil {
		return workerConfig{}, err
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) {
		set[f.Name] = true
	})

	fc, err := collectorconfig.LoadDefaults()
	if err != nil {
		return workerConfig{}, err
	}
	if err := loadWorkerFileConfig(&fc, cfgFile, set["c"]); err != nil {
		return workerConfig{}, err
	}
	if err := applyWorkerEnvOverrides(&fc); err != nil {
		return workerConfig{}, err
	}
	if set["use-appender"] {
		fc.DuckDB.UseAppender = *duckDBUseAppender
	}
	if set["write-timeout"] {
		fc.DuckDB.WriteTimeout = *duckDBWriteTimeout
	}
	if set["retry-attempts"] && *duckDBRetryAttempts >= 0 {
		fc.DuckDB.RetryAttempts = *duckDBRetryAttempts
	}
	if set["retry-backoff"] {
		fc.DuckDB.RetryBackoff = *duckDBRetryBackoff
	}
	if fc.Storage.EncryptionKey == "" && strings.TrimSpace(fc.Storage.EncryptionKeyEnv) != "" {
		fc.Storage.EncryptionKey = os.Getenv(fc.Storage.EncryptionKeyEnv)
	}
	if err := validateWorkerConfig(fc); err != nil {
		return workerConfig{}, err
	}
	return workerRuntimeConfig(fc), nil
}

func applyWorkerEnvOverrides(fc *workerFileConfig) error {
	get := func(key string) (string, bool) {
		v, ok := os.LookupEnv(key)
		if !ok {
			return "", false
		}
		v = strings.TrimSpace(v)
		if v == "" {
			return "", false
		}
		return v, true
	}
	setDuration := func(key string, dst *time.Duration) error {
		v, ok := get(key)
		if !ok {
			return nil
		}
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("%s: invalid duration %q", key, v)
		}
		*dst = d
		return nil
	}
	setString := func(key string, dst *string) {
		if v, ok := get(key); ok {
			*dst = v
		}
	}
	parseCSV := func(v string) []string {
		parts := strings.Split(v, ",")
		out := make([]string, 0, len(parts))
		for _, part := range parts {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	}
	setCSV := func(key string, dst *[]string) {
		if v, ok := get(key); ok {
			*dst = parseCSV(v)
		}
	}
	// resolveEnvWithAlias resolves a setting from a canonical env name and a
	// deprecated backward-compatible alias. The canonical name always wins and
	// every fallback or conflict is logged so precedence is never silent.
	resolveEnvWithAlias := func(canonical, alias, field string) (string, bool) {
		canonicalValue, hasCanonical := get(canonical)
		aliasValue, hasAlias := get(alias)
		switch {
		case hasCanonical && hasAlias:
			log.Printf("config: %s and deprecated alias %s both set for %s; using %s=%q", canonical, alias, field, canonical, canonicalValue)
			return canonicalValue, true
		case hasCanonical:
			return canonicalValue, true
		case hasAlias:
			log.Printf("config: using deprecated alias %s for %s; prefer %s", alias, field, canonical)
			return aliasValue, true
		default:
			return "", false
		}
	}
	setInt := func(key string, dst *int) error {
		v, ok := get(key)
		if !ok {
			return nil
		}
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("%s: invalid int %q", key, v)
		}
		*dst = n
		return nil
	}
	setInt64 := func(key string, dst *int64) error {
		v, ok := get(key)
		if !ok {
			return nil
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("%s: invalid int64 %q", key, v)
		}
		*dst = n
		return nil
	}
	setBool := func(key string, dst *bool) error {
		v, ok := get(key)
		if !ok {
			return nil
		}
		b, err := strconv.ParseBool(strings.ToLower(v))
		if err != nil {
			return fmt.Errorf("%s: invalid bool %q", key, v)
		}
		*dst = b
		return nil
	}
	setStringLower := func(key string, dst *string) {
		if v, ok := get(key); ok {
			*dst = strings.ToLower(v)
		}
	}

	setString("DUCKDB_PATH", &fc.DuckDB.Path)
	if err := setBool("DUCKDB_USE_APPENDER", &fc.DuckDB.UseAppender); err != nil {
		return err
	}
	if err := setDuration("DUCKDB_WRITE_TIMEOUT", &fc.DuckDB.WriteTimeout); err != nil {
		return err
	}
	if err := setInt("DUCKDB_RETRY_ATTEMPTS", &fc.DuckDB.RetryAttempts); err != nil {
		return err
	}
	if err := setDuration("DUCKDB_RETRY_BACKOFF", &fc.DuckDB.RetryBackoff); err != nil {
		return err
	}
	setCSV("COLLECTOR_KAFKA_BROKERS", &fc.Kafka.Brokers)
	setString("COLLECTOR_KAFKA_TOPIC", &fc.Kafka.Topic)
	setString("COLLECTOR_DEDUPE_REDIS_ADDR", &fc.Dedupe.RedisAddr)
	setString("COLLECTOR_DEDUPE_REDIS_PASSWORD", &fc.Dedupe.RedisPassword)
	setString("LOZA_WORKER_CONSUMER_GROUP", &fc.Worker.ConsumerGroup)
	if err := setDuration("LOZA_WORKER_POLL_TIMEOUT", &fc.Worker.PollTimeout); err != nil {
		return err
	}
	if err := setInt("LOZA_WORKER_COMMIT_BATCH_SIZE", &fc.Worker.CommitBatchSize); err != nil {
		return err
	}
	if err := setDuration("LOZA_WORKER_COMMIT_FLUSH_INTERVAL", &fc.Worker.CommitFlushInterval); err != nil {
		return err
	}
	// Eventbus env overrides
	setStringLower("LOZA_EVENTBUS", &fc.EventBus.Type)
	setString("LOZA_EVENTBUS_TOPIC", &fc.EventBus.Topic)
	setString("LOZA_EVENTBUS_DLQ_TOPIC", &fc.EventBus.DLQTopic)
	setString("LOZA_EVENTBUS_GROUP", &fc.EventBus.ConsumerGroup)
	if err := setInt("LOZA_EVENTBUS_MEMORY_BUFFER", &fc.EventBus.Memory.BufferSize); err != nil {
		return err
	}
	setString("LOZA_EVENTBUS_REDIS_ADDR", &fc.EventBus.Redis.Addr)
	setString("LOZA_EVENTBUS_REDIS_PASSWORD", &fc.EventBus.Redis.Password)
	if err := setInt("LOZA_EVENTBUS_REDIS_DB", &fc.EventBus.Redis.DB); err != nil {
		return err
	}
	setString("LOZA_EVENTBUS_REDIS_STREAM", &fc.EventBus.Redis.Stream)
	setString("LOZA_EVENTBUS_REDIS_GROUP", &fc.EventBus.Redis.Group)
	if err := setInt64("LOZA_EVENTBUS_REDIS_MAX_LEN", &fc.EventBus.Redis.MaxLen); err != nil {
		return err
	}
	if err := setInt64("LOZA_EVENTBUS_REDIS_FETCH_COUNT", &fc.EventBus.Redis.FetchCount); err != nil {
		return err
	}
	if err := setInt64("LOZA_EVENTBUS_REDIS_PENDING_CLAIM_COUNT", &fc.EventBus.Redis.PendingClaimCount); err != nil {
		return err
	}
	setString("LOZA_EVENTBUS_NATS_URL", &fc.EventBus.NATS.URL)
	setString("LOZA_EVENTBUS_NATS_STREAM", &fc.EventBus.NATS.Stream)
	setString("LOZA_EVENTBUS_NATS_SUBJECT", &fc.EventBus.NATS.Subject)
	setString("LOZA_EVENTBUS_NATS_DURABLE", &fc.EventBus.NATS.Durable)
	if err := setInt("LOZA_EVENTBUS_NATS_PULL_MAX_MESSAGES", &fc.EventBus.NATS.PullMaxMessages); err != nil {
		return err
	}
	// LOZA_EVENTBUS_KAFKA_* is the canonical name; LOZA_KAFKA_* is a deprecated
	// alias kept for backward compatibility (see resolveEnvWithAlias).
	if v, ok := resolveEnvWithAlias("LOZA_EVENTBUS_KAFKA_BROKERS", "LOZA_KAFKA_BROKERS", "eventbus.kafka.brokers"); ok {
		fc.EventBus.Kafka.Brokers = parseCSV(v)
	}
	if v, ok := resolveEnvWithAlias("LOZA_EVENTBUS_KAFKA_TOPIC", "LOZA_KAFKA_TOPIC", "eventbus.kafka.topic"); ok {
		fc.EventBus.Kafka.Topic = v
	}
	if v, ok := resolveEnvWithAlias("LOZA_EVENTBUS_KAFKA_GROUP", "LOZA_KAFKA_GROUP", "eventbus.kafka.consumer_group"); ok {
		fc.EventBus.Kafka.ConsumerGroup = v
	}
	if err := setInt("LOZA_EVENTBUS_KAFKA_PARTITIONS", &fc.EventBus.Kafka.Partitions); err != nil {
		return err
	}
	if err := setInt("LOZA_EVENTBUS_KAFKA_REPLICATION_FACTOR", &fc.EventBus.Kafka.ReplicationFactor); err != nil {
		return err
	}
	return nil
}

func validateWorkerConfig(fc workerFileConfig) error {
	// Skip kafka.brokers validation when eventbus is configured
	busType := strings.ToLower(strings.TrimSpace(fc.EventBus.Type))
	if busType == "" {
		if len(fc.Kafka.Brokers) == 0 {
			return errors.New("kafka.brokers must include at least one broker")
		}
		for i, broker := range fc.Kafka.Brokers {
			if strings.TrimSpace(broker) == "" {
				return fmt.Errorf("kafka.brokers[%d] must not be empty", i)
			}
		}
	}
	if strings.TrimSpace(fc.Kafka.Topic) == "" {
		return errors.New("kafka.topic must not be empty")
	}
	if strings.TrimSpace(fc.Worker.ConsumerGroup) == "" {
		return errors.New("worker.consumer_group must not be empty")
	}
	if fc.Worker.PollTimeout <= 0 {
		return errors.New("worker.poll_timeout must be > 0")
	}
	if fc.Worker.CommitBatchSize < 0 {
		return errors.New("worker.commit_batch_size must be >= 0")
	}
	if fc.Worker.CommitFlushInterval < 0 {
		return errors.New("worker.commit_flush_interval must be >= 0")
	}
	if fc.EventBus.Redis.FetchCount < 0 {
		return errors.New("eventbus.redis.fetch_count must be >= 0")
	}
	if fc.EventBus.Redis.PendingClaimCount < 0 {
		return errors.New("eventbus.redis.pending_claim_count must be >= 0")
	}
	if fc.EventBus.NATS.PullMaxMessages < 0 {
		return errors.New("eventbus.nats.pull_max_messages must be >= 0")
	}
	if fc.EventBus.Kafka.Partitions < 0 {
		return errors.New("eventbus.kafka.partitions must be >= 0")
	}
	if fc.EventBus.Kafka.ReplicationFactor < 0 {
		return errors.New("eventbus.kafka.replication_factor must be >= 0")
	}
	if strings.TrimSpace(fc.DuckDB.Path) == "" {
		return errors.New("duckdb.path must not be empty")
	}
	if strings.TrimSpace(fc.DuckDB.Driver) == "" {
		return errors.New("duckdb.driver must not be empty")
	}
	if !validWorkerTableName(fc.DuckDB.Table) {
		return fmt.Errorf("invalid duckdb.table %q", fc.DuckDB.Table)
	}
	if !workerConfigIdentPattern.MatchString(fc.DuckDB.RawColumn) {
		return fmt.Errorf("invalid duckdb.raw_column %q", fc.DuckDB.RawColumn)
	}
	if fc.DuckDB.UseAppender && fc.DuckDB.MaxOpenConns < 2 {
		return errors.New("duckdb.max_open_conns must be >= 2 when duckdb.use_appender is true")
	}
	if fc.Retry.Enabled {
		if fc.Retry.MaxAttempts <= 0 {
			return errors.New("retry.max_attempts must be > 0")
		}
		if fc.Retry.InitialBackoff <= 0 || fc.Retry.MaxBackoff <= 0 {
			return errors.New("retry backoff durations must be > 0")
		}
	}
	if fc.DeadLetter.Enabled && strings.TrimSpace(fc.DeadLetter.Path) == "" {
		return errors.New("dead_letter.path must not be empty when dead_letter.enabled is true")
	}
	if fc.Dedupe.Enabled {
		switch strings.ToLower(strings.TrimSpace(fc.Dedupe.Backend)) {
		case "", "memory":
		case "redis":
			if strings.TrimSpace(fc.Dedupe.RedisAddr) == "" {
				return errors.New("dedupe.redis_addr must be configured when dedupe.backend is redis")
			}
		default:
			return errors.New("dedupe.backend must be memory or redis")
		}
	}
	if err := validateWorkerDatabaseConnections(fc); err != nil {
		return err
	}
	return nil
}
func validateWorkerDatabaseConnections(fc workerFileConfig) error {
	seen := make(map[string]string, len(fc.Database.Connections))
	for index, connection := range fc.Database.Connections {
		name := strings.TrimSpace(connection.Name)
		backend := strings.ToLower(strings.TrimSpace(connection.Type))
		if name == "" {
			return fmt.Errorf("database.connections[%d].name must not be empty", index)
		}
		if _, exists := seen[name]; exists {
			return fmt.Errorf("database.connections[%d].name %q is duplicated", index, name)
		}
		if backend == "postgresql" {
			backend = fanout.SinkPostgres
		}
		if backend != fanout.SinkDuckDB && backend != fanout.SinkPostgres && backend != fanout.SinkClickHouse {
			return fmt.Errorf("database.connections[%d].type %q is unsupported", index, connection.Type)
		}
		seen[name] = backend
	}
	for index, output := range fc.Fanout.Outputs {
		if strings.TrimSpace(output.Connection) == "" {
			continue
		}
		referenceType, ok := seen[strings.TrimSpace(output.Connection)]
		if !ok {
			return fmt.Errorf("fanout.outputs[%d].connection %q is not configured", index, output.Connection)
		}
		outputType := strings.ToLower(strings.TrimSpace(output.Type))
		if outputType == "" {
			outputType = fanout.SinkDuckDB
		}
		if outputType != referenceType {
			return fmt.Errorf("fanout.outputs[%d].connection type %q does not match output type %q", index, referenceType, outputType)
		}
	}
	return nil
}

func workerRuntimeConfig(fc workerFileConfig) workerConfig {
	return workerConfig{
		shutdownTimeout:                fc.Collector.ShutdownTimeout,
		storageEncryptionKey:           fc.Storage.EncryptionKey,
		duckDBPath:                     fc.DuckDB.Path,
		duckDBDriver:                   fc.DuckDB.Driver,
		duckDBTable:                    fc.DuckDB.Table,
		duckDBRawColumn:                fc.DuckDB.RawColumn,
		duckDBStoreRaw:                 fc.DuckDB.StoreRaw,
		duckDBMaxOpenConns:             fc.DuckDB.MaxOpenConns,
		duckDBMaxIdleConns:             fc.DuckDB.MaxIdleConns,
		duckDBBatchSize:                fc.DuckDB.BatchSize,
		duckDBFlushInterval:            fc.DuckDB.FlushInterval,
		duckDBWriterLoop:               fc.DuckDB.WriterLoop,
		duckDBWriterQueueSize:          fc.DuckDB.WriterQueueSize,
		duckDBUseAppender:              fc.DuckDB.UseAppender,
		duckDBWriteTimeout:             fc.DuckDB.WriteTimeout,
		duckDBRetryAttempts:            fc.DuckDB.RetryAttempts,
		duckDBRetryBackoff:             fc.DuckDB.RetryBackoff,
		duckDBSchema:                   fc.DuckDB.Schema,
		duckDBColumnTypes:              fc.DuckDB.ColumnTypes,
		kafkaBrokers:                   append([]string(nil), fc.Kafka.Brokers...),
		kafkaTopic:                     strings.TrimSpace(fc.Kafka.Topic),
		workerConsumerGroup:            strings.TrimSpace(fc.Worker.ConsumerGroup),
		workerPollTimeout:              fc.Worker.PollTimeout,
		workerCommitBatchSize:          fc.Worker.CommitBatchSize,
		workerCommitFlushInterval:      fc.Worker.CommitFlushInterval,
		retryEnabled:                   fc.Retry.Enabled,
		retryMaxAttempts:               fc.Retry.MaxAttempts,
		retryInitialBackoff:            fc.Retry.InitialBackoff,
		retryMaxBackoff:                fc.Retry.MaxBackoff,
		retryJitter:                    fc.Retry.Jitter,
		dlqEnabled:                     fc.DeadLetter.Enabled,
		dlqPath:                        fc.DeadLetter.Path,
		fanoutOutputs:                  fanoutOutputsFromFileWithConnections(fc.Fanout.Outputs, fc.Database.Connections),
		deliveryPolicy:                 strings.ToLower(fc.Fanout.Delivery.Policy),
		fallbackEnabled:                fc.Fanout.Delivery.Fallback.Enabled,
		fallbackOnPrimaryFail:          fc.Fanout.Delivery.Fallback.OnPrimaryFailure,
		fallbackOnSecondaryFail:        fc.Fanout.Delivery.Fallback.OnSecondaryFailure,
		fallbackOnPolicyFail:           fc.Fanout.Delivery.Fallback.OnPolicyFailure,
		dlqOnPrimaryFail:               fc.Fanout.Delivery.DLQ.OnPrimaryFailure,
		dlqOnSecondaryFail:             fc.Fanout.Delivery.DLQ.OnSecondaryFailure,
		dlqOnFallbackFail:              fc.Fanout.Delivery.DLQ.OnFallbackFailure,
		dlqOnPolicyFail:                fc.Fanout.Delivery.DLQ.OnPolicyFailure,
		dedupeEnabled:                  fc.Dedupe.Enabled,
		dedupeKey:                      fc.Dedupe.Key,
		dedupeWindow:                   fc.Dedupe.Window,
		dedupeBackend:                  strings.ToLower(fc.Dedupe.Backend),
		dedupeRedisAddr:                strings.TrimSpace(fc.Dedupe.RedisAddr),
		dedupeRedisPassword:            fc.Dedupe.RedisPassword,
		dedupeRedisDB:                  fc.Dedupe.RedisDB,
		dedupeRedisPrefix:              strings.TrimSpace(fc.Dedupe.RedisPrefix),
		eventBusType:                   strings.ToLower(strings.TrimSpace(fc.EventBus.Type)),
		eventBusTopic:                  strings.TrimSpace(fc.EventBus.Topic),
		eventBusDLQTopic:               strings.TrimSpace(fc.EventBus.DLQTopic),
		eventBusConsumerGroup:          strings.TrimSpace(fc.EventBus.ConsumerGroup),
		eventBusMemoryBuffer:           fc.EventBus.Memory.BufferSize,
		eventBusRedisAddr:              strings.TrimSpace(fc.EventBus.Redis.Addr),
		eventBusRedisPassword:          fc.EventBus.Redis.Password,
		eventBusRedisDB:                fc.EventBus.Redis.DB,
		eventBusRedisStream:            strings.TrimSpace(fc.EventBus.Redis.Stream),
		eventBusRedisGroup:             strings.TrimSpace(fc.EventBus.Redis.Group),
		eventBusRedisMaxLen:            fc.EventBus.Redis.MaxLen,
		eventBusRedisFetchCount:        fc.EventBus.Redis.FetchCount,
		eventBusRedisPendingClaimCount: fc.EventBus.Redis.PendingClaimCount,
		eventBusNATSURL:                strings.TrimSpace(fc.EventBus.NATS.URL),
		eventBusNATSStream:             strings.TrimSpace(fc.EventBus.NATS.Stream),
		eventBusNATSSubject:            strings.TrimSpace(fc.EventBus.NATS.Subject),
		eventBusNATSDurable:            strings.TrimSpace(fc.EventBus.NATS.Durable),
		eventBusNATSPullMaxMessages:    fc.EventBus.NATS.PullMaxMessages,
		eventBusKafkaBrokers:           append([]string(nil), fc.EventBus.Kafka.Brokers...),
		eventBusKafkaTopic:             strings.TrimSpace(fc.EventBus.Kafka.Topic),
		eventBusKafkaGroup:             strings.TrimSpace(fc.EventBus.Kafka.ConsumerGroup),
		eventBusKafkaAcks:              strings.ToLower(strings.TrimSpace(fc.EventBus.Kafka.Acks)),
		eventBusKafkaIdempotent:        fc.EventBus.Kafka.EnableIdempotence,
		eventBusKafkaMaxRetries:        fc.EventBus.Kafka.MaxRetries,
		eventBusKafkaCompress:          strings.ToLower(strings.TrimSpace(fc.EventBus.Kafka.Compression)),
		eventBusKafkaPartitions:        fc.EventBus.Kafka.Partitions,
		eventBusKafkaReplicationFactor: fc.EventBus.Kafka.ReplicationFactor,
	}
}

func validWorkerTableName(name string) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	for _, part := range strings.Split(name, ".") {
		if !workerConfigIdentPattern.MatchString(part) {
			return false
		}
	}
	return true
}
