package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type dedupeStore interface {
	IsDuplicate(ctx context.Context, value string) (bool, error)
	Record(ctx context.Context, value string, window time.Duration) error
	Close() error
}

type redisDedupeStore struct {
	client *redis.Client
	prefix string
}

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

	client := redis.NewClient(&redis.Options{
		Addr:                  cfg.dedupeRedisAddr,
		Password:              cfg.dedupeRedisPassword,
		DB:                    cfg.dedupeRedisDB,
		ContextTimeoutEnabled: true,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect redis dedupe store: %w", err)
	}
	return &redisDedupeStore{
		client: client,
		prefix: cfg.dedupeRedisPrefix,
	}, nil
}

func (s *redisDedupeStore) IsDuplicate(ctx context.Context, value string) (bool, error) {
	key := redisDedupeKey(s.prefix, value)
	exists, err := s.client.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return exists > 0, nil
}

func (s *redisDedupeStore) Record(ctx context.Context, value string, window time.Duration) error {
	key := redisDedupeKey(s.prefix, value)
	return s.client.Set(ctx, key, "1", window).Err()
}

func redisDedupeKey(prefix, value string) string {
	sum := sha256.Sum256([]byte(value))
	key := hex.EncodeToString(sum[:])
	if strings.TrimSpace(prefix) != "" {
		key = prefix + key
	}
	return key
}

func (s *redisDedupeStore) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}
