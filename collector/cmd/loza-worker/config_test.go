package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
)

// clearEventBusKafkaEnv makes both the canonical LOZA_EVENTBUS_KAFKA_* names
// and the deprecated LOZA_KAFKA_* aliases absent for the duration of a test.
// Empty values are ignored by applyWorkerEnvOverrides' get helper.
func clearEventBusKafkaEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"LOZA_EVENTBUS_KAFKA_BROKERS", "LOZA_EVENTBUS_KAFKA_TOPIC", "LOZA_EVENTBUS_KAFKA_GROUP",
		"LOZA_KAFKA_BROKERS", "LOZA_KAFKA_TOPIC", "LOZA_KAFKA_GROUP",
	} {
		t.Setenv(key, "")
	}
}

func TestApplyWorkerEnvOverridesEventBusKafkaCanonicalWins(t *testing.T) {
	clearEventBusKafkaEnv(t)
	t.Setenv("LOZA_EVENTBUS_KAFKA_BROKERS", "canonical-a:9092, canonical-b:9092")
	t.Setenv("LOZA_EVENTBUS_KAFKA_TOPIC", "canonical-topic")
	t.Setenv("LOZA_EVENTBUS_KAFKA_GROUP", "canonical-group")
	t.Setenv("LOZA_KAFKA_BROKERS", "alias-a:9092")
	t.Setenv("LOZA_KAFKA_TOPIC", "alias-topic")
	t.Setenv("LOZA_KAFKA_GROUP", "alias-group")

	fc, err := collectorconfig.LoadDefaults()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if err := applyWorkerEnvOverrides(&fc); err != nil {
		t.Fatalf("apply overrides: %v", err)
	}
	if want := []string{"canonical-a:9092", "canonical-b:9092"}; !slices.Equal(fc.EventBus.Kafka.Brokers, want) {
		t.Errorf("brokers = %#v, want %#v (canonical must win)", fc.EventBus.Kafka.Brokers, want)
	}
	if fc.EventBus.Kafka.Topic != "canonical-topic" {
		t.Errorf("topic = %q, want %q (canonical must win)", fc.EventBus.Kafka.Topic, "canonical-topic")
	}
	if fc.EventBus.Kafka.ConsumerGroup != "canonical-group" {
		t.Errorf("consumer group = %q, want %q (canonical must win)", fc.EventBus.Kafka.ConsumerGroup, "canonical-group")
	}
}

func TestApplyWorkerEnvOverridesEventBusKafkaCanonicalOnly(t *testing.T) {
	clearEventBusKafkaEnv(t)
	t.Setenv("LOZA_EVENTBUS_KAFKA_BROKERS", "canonical:9092")
	t.Setenv("LOZA_EVENTBUS_KAFKA_TOPIC", "canonical-topic")
	t.Setenv("LOZA_EVENTBUS_KAFKA_GROUP", "canonical-group")

	fc, err := collectorconfig.LoadDefaults()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if err := applyWorkerEnvOverrides(&fc); err != nil {
		t.Fatalf("apply overrides: %v", err)
	}
	if want := []string{"canonical:9092"}; !slices.Equal(fc.EventBus.Kafka.Brokers, want) {
		t.Errorf("brokers = %#v, want %#v", fc.EventBus.Kafka.Brokers, want)
	}
	if fc.EventBus.Kafka.Topic != "canonical-topic" {
		t.Errorf("topic = %q, want %q", fc.EventBus.Kafka.Topic, "canonical-topic")
	}
	if fc.EventBus.Kafka.ConsumerGroup != "canonical-group" {
		t.Errorf("consumer group = %q, want %q", fc.EventBus.Kafka.ConsumerGroup, "canonical-group")
	}
}

func TestApplyWorkerEnvOverridesEventBusKafkaDeprecatedAlias(t *testing.T) {
	clearEventBusKafkaEnv(t)
	t.Setenv("LOZA_KAFKA_BROKERS", "alias-a:9092, alias-b:9092")
	t.Setenv("LOZA_KAFKA_TOPIC", "alias-topic")
	t.Setenv("LOZA_KAFKA_GROUP", "alias-group")

	fc, err := collectorconfig.LoadDefaults()
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if err := applyWorkerEnvOverrides(&fc); err != nil {
		t.Fatalf("apply overrides: %v", err)
	}
	if want := []string{"alias-a:9092", "alias-b:9092"}; !slices.Equal(fc.EventBus.Kafka.Brokers, want) {
		t.Errorf("brokers = %#v, want %#v (alias must remain supported)", fc.EventBus.Kafka.Brokers, want)
	}
	if fc.EventBus.Kafka.Topic != "alias-topic" {
		t.Errorf("topic = %q, want %q (alias must remain supported)", fc.EventBus.Kafka.Topic, "alias-topic")
	}
	if fc.EventBus.Kafka.ConsumerGroup != "alias-group" {
		t.Errorf("consumer group = %q, want %q (alias must remain supported)", fc.EventBus.Kafka.ConsumerGroup, "alias-group")
	}
}

func TestWorkerBatchingConfigDefaultsYAMLAndEnvOverrides(t *testing.T) {
	// 1. Defaults loaded from loza-collector.defaults.yaml.
	defaults, err := loadWorkerConfigFromArgs(nil)
	if err != nil {
		t.Fatalf("load defaults: %v", err)
	}
	if defaults.workerCommitBatchSize != 128 {
		t.Fatalf("default workerCommitBatchSize = %d, want 128", defaults.workerCommitBatchSize)
	}
	if defaults.workerCommitFlushInterval != 100*time.Millisecond {
		t.Fatalf("default workerCommitFlushInterval = %s, want 100ms", defaults.workerCommitFlushInterval)
	}
	if defaults.eventBusRedisFetchCount != 64 {
		t.Fatalf("default eventBusRedisFetchCount = %d, want 64", defaults.eventBusRedisFetchCount)
	}
	if defaults.eventBusRedisPendingClaimCount != 64 {
		t.Fatalf("default eventBusRedisPendingClaimCount = %d, want 64", defaults.eventBusRedisPendingClaimCount)
	}
	if defaults.eventBusNATSPullMaxMessages != 100 {
		t.Fatalf("default eventBusNATSPullMaxMessages = %d, want 100", defaults.eventBusNATSPullMaxMessages)
	}
	if defaults.eventBusKafkaPartitions != 1 {
		t.Fatalf("default eventBusKafkaPartitions = %d, want 1", defaults.eventBusKafkaPartitions)
	}
	if defaults.eventBusKafkaReplicationFactor != 1 {
		t.Fatalf("default eventBusKafkaReplicationFactor = %d, want 1", defaults.eventBusKafkaReplicationFactor)
	}

	// 2. YAML overrides.
	cfgPath := filepath.Join(t.TempDir(), "worker.yaml")
	yamlBody := `
worker:
  commit_batch_size: 256
  commit_flush_interval: 250ms
eventbus:
  redis:
    fetch_count: 32
    pending_claim_count: 16
  nats:
    pull_max_messages: 50
  kafka:
    partitions: 6
    replication_factor: 3
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	fromYAML, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load yaml config: %v", err)
	}
	if fromYAML.workerCommitBatchSize != 256 || fromYAML.workerCommitFlushInterval != 250*time.Millisecond {
		t.Fatalf("yaml worker commit config = (%d, %s), want (256, 250ms)", fromYAML.workerCommitBatchSize, fromYAML.workerCommitFlushInterval)
	}
	yamlEB := fromYAML.buildEventBusConfig()
	if yamlEB.Redis.FetchCount != 32 || yamlEB.Redis.PendingClaimCount != 16 {
		t.Fatalf("yaml redis fetch config = (%d, %d), want (32, 16)", yamlEB.Redis.FetchCount, yamlEB.Redis.PendingClaimCount)
	}
	if yamlEB.NATS.PullMaxMessages != 50 {
		t.Fatalf("yaml NATS.PullMaxMessages = %d, want 50", yamlEB.NATS.PullMaxMessages)
	}
	if yamlEB.Kafka.Partitions != 6 || yamlEB.Kafka.ReplicationFactor != 3 {
		t.Fatalf("yaml kafka topic config = (%d, %d), want (6, 3)", yamlEB.Kafka.Partitions, yamlEB.Kafka.ReplicationFactor)
	}

	// 3. Environment variable overrides beat YAML.
	t.Setenv("LOZA_WORKER_COMMIT_BATCH_SIZE", "512")
	t.Setenv("LOZA_WORKER_COMMIT_FLUSH_INTERVAL", "50ms")
	t.Setenv("LOZA_EVENTBUS_REDIS_FETCH_COUNT", "128")
	t.Setenv("LOZA_EVENTBUS_REDIS_PENDING_CLAIM_COUNT", "48")
	t.Setenv("LOZA_EVENTBUS_NATS_PULL_MAX_MESSAGES", "200")
	t.Setenv("LOZA_EVENTBUS_KAFKA_PARTITIONS", "12")
	t.Setenv("LOZA_EVENTBUS_KAFKA_REPLICATION_FACTOR", "2")

	fromEnv, err := loadWorkerConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load env config: %v", err)
	}
	if fromEnv.workerCommitBatchSize != 512 || fromEnv.workerCommitFlushInterval != 50*time.Millisecond {
		t.Fatalf("env worker commit config = (%d, %s), want (512, 50ms)", fromEnv.workerCommitBatchSize, fromEnv.workerCommitFlushInterval)
	}
	envEB := fromEnv.buildEventBusConfig()
	if envEB.Redis.FetchCount != 128 || envEB.Redis.PendingClaimCount != 48 {
		t.Fatalf("env redis fetch config = (%d, %d), want (128, 48)", envEB.Redis.FetchCount, envEB.Redis.PendingClaimCount)
	}
	if envEB.NATS.PullMaxMessages != 200 {
		t.Fatalf("env NATS.PullMaxMessages = %d, want 200", envEB.NATS.PullMaxMessages)
	}
	if envEB.Kafka.Partitions != 12 || envEB.Kafka.ReplicationFactor != 2 {
		t.Fatalf("env kafka topic config = (%d, %d), want (12, 2)", envEB.Kafka.Partitions, envEB.Kafka.ReplicationFactor)
	}
}

func TestValidateWorkerConfigRejectsNegativeBatchSettings(t *testing.T) {
	base := func() workerFileConfig {
		fc, err := collectorconfig.LoadDefaults()
		if err != nil {
			t.Fatalf("load defaults: %v", err)
		}
		return fc
	}

	cases := []struct {
		name   string
		mutate func(*workerFileConfig)
	}{
		{"negative commit_batch_size", func(c *workerFileConfig) { c.Worker.CommitBatchSize = -1 }},
		{"negative commit_flush_interval", func(c *workerFileConfig) { c.Worker.CommitFlushInterval = -time.Millisecond }},
		{"negative redis fetch_count", func(c *workerFileConfig) { c.EventBus.Redis.FetchCount = -1 }},
		{"negative redis pending_claim_count", func(c *workerFileConfig) { c.EventBus.Redis.PendingClaimCount = -1 }},
		{"negative nats pull_max_messages", func(c *workerFileConfig) { c.EventBus.NATS.PullMaxMessages = -1 }},
		{"negative kafka partitions", func(c *workerFileConfig) { c.EventBus.Kafka.Partitions = -1 }},
		{"negative kafka replication_factor", func(c *workerFileConfig) { c.EventBus.Kafka.ReplicationFactor = -1 }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := base()
			tc.mutate(&fc)
			if err := validateWorkerConfig(fc); err == nil {
				t.Fatalf("validateWorkerConfig(%s) = nil, want error", tc.name)
			}
		})
	}
}
