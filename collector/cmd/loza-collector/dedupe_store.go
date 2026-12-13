package main

import (
	"fmt"
	"strings"

	processing "github.com/astraive/loza/collector/internal/processing"
)

type dedupeStore = processing.DedupeStore

func newRedisDedupeStore(cfg collectorConfig) (dedupeStore, error) {
	backend := strings.ToLower(strings.TrimSpace(cfg.dedupeBackend))
	switch backend {
	case "", "memory":
		return nil, nil
	case "redis":
		// continue
	default:
		return nil, fmt.Errorf("unsupported dedupe.backend %q", cfg.dedupeBackend)
	}
	if strings.TrimSpace(cfg.dedupeRedisAddr) == "" {
		return nil, fmt.Errorf("dedupe.redis_addr must be configured when dedupe.backend=redis")
	}

	return processing.NewRedisDedupeStore(processing.RedisDedupeOptions{
		Addr:     cfg.dedupeRedisAddr,
		Password: cfg.dedupeRedisPassword,
		DB:       cfg.dedupeRedisDB,
		Prefix:   cfg.dedupeRedisPrefix,
	})
}

func redisDedupeKey(prefix, value string) string {
	return processing.RedisDedupeKey(prefix, value)
}
