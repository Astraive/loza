package processing

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrDedupeInFlight indicates another attempt currently holds an active
// in-flight deduplication reservation for the same key. Callers should treat
// this as retryable rather than acknowledging the event as a confirmed duplicate.
var ErrDedupeInFlight = errors.New("event deduplication in flight")

// DedupeStatus is the outcome of a DedupeStore.Reserve call.
type DedupeStatus int

const (
	// DedupeReserved means the caller acquired an exclusive in-flight lease
	// for the key and must call Commit on success or Release on failure.
	DedupeReserved DedupeStatus = iota
	// DedupeDuplicate means the key has already been committed within the
	// active deduplication window.
	DedupeDuplicate
	// DedupeInFlight means another attempt currently holds an active
	// in-flight lease for the key.
	DedupeInFlight
)

// DefaultDedupeLeaseTTL is the default upper bound for an in-flight
// deduplication reservation lease so a crashed collector does not block
// retries for the entire deduplication window.
const DefaultDedupeLeaseTTL = 30 * time.Second

// DefaultRedisDedupeTimeout bounds each Redis deduplication operation so a
// slow or hung Redis cannot block ingest or processing indefinitely.
const DefaultRedisDedupeTimeout = 3 * time.Second

// DedupeStore coordinates two-phase reserve/commit/release deduplication across
// all collector ingest paths.
type DedupeStore interface {
	Reserve(ctx context.Context, key string, token string, window time.Duration, leaseTTL time.Duration) (DedupeStatus, error)
	Commit(ctx context.Context, key string, token string, window time.Duration) error
	Release(ctx context.Context, key string, token string) error
	Close() error
}

// EffectiveDedupeLeaseTTL returns a bounded lease duration that is shorter than
// window whenever window > 0.
func EffectiveDedupeLeaseTTL(window, leaseTTL time.Duration) time.Duration {
	if leaseTTL <= 0 {
		leaseTTL = DefaultDedupeLeaseTTL
	}
	if window > 0 && leaseTTL >= window {
		half := window / 2
		if half <= 0 {
			return window
		}
		return half
	}
	return leaseTTL
}

var (
	dedupeTokenPrefix = initDedupeTokenPrefix()
	dedupeTokenSeq    atomic.Uint64
)

func initDedupeTokenPrefix() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err == nil {
		return hex.EncodeToString(buf[:])
	}
	return strconv.FormatInt(time.Now().UTC().UnixNano(), 16)
}

// nextDedupeTokenSeq returns a process-unique monotonically increasing non-zero
// token sequence number without allocating.
func nextDedupeTokenSeq() uint64 {
	if seq := dedupeTokenSeq.Add(1); seq != 0 {
		return seq
	}
	return dedupeTokenSeq.Add(1)
}

// NewDedupeToken returns a process-unique, globally unique owner token for a
// single deduplication attempt.
func NewDedupeToken() string {
	seq := dedupeTokenSeq.Add(1)
	var buf [64]byte
	b := append(buf[:0], dedupeTokenPrefix...)
	b = append(b, '-')
	b = strconv.AppendUint(b, seq, 16)
	return string(b)
}

const (
	redisInFlightPrefix = "inflight:"
	redisCommittedValue = "committed"
)

var (
	// redisReserveScript atomically reserves a key if absent, reports in-flight
	// if another attempt holds an active lease, or reports duplicate if already
	// committed (including legacy "1" values during rolling upgrades).
	//
	// Returns:
	//   0 -> DedupeReserved
	//   1 -> DedupeDuplicate
	//   2 -> DedupeInFlight
	redisReserveScript = redis.NewScript(`
local current = redis.call("GET", KEYS[1])
if not current then
	redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[2]))
	return 0
end
if string.sub(current, 1, 9) == "inflight:" then
	return 2
end
return 1
`)

	// redisCommitScript transitions an in-flight key to committed only if the
	// stored value matches the caller's owner token.
	redisCommitScript = redis.NewScript(`
local current = redis.call("GET", KEYS[1])
if current == ARGV[1] then
	redis.call("SET", KEYS[1], ARGV[2], "PX", tonumber(ARGV[3]))
	return 1
end
return 0
`)

	// redisReleaseScript deletes an in-flight key only if the stored value
	// matches the caller's owner token.
	redisReleaseScript = redis.NewScript(`
local current = redis.call("GET", KEYS[1])
if current == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)
)

// RedisDedupeOptions configures a RedisDedupeStore.
type RedisDedupeOptions struct {
	Addr     string
	Password string
	DB       int
	Prefix   string
}

// RedisDedupeStore implements DedupeStore on top of Redis using short-lived
// in-flight reservation leases and token-checked Lua scripts for Commit and
// Release.
type RedisDedupeStore struct {
	client *redis.Client
	prefix string
}

// NewRedisDedupeStore connects to Redis, verifies connectivity with a bounded
// Ping, and returns a RedisDedupeStore with ContextTimeoutEnabled enabled.
func NewRedisDedupeStore(opts RedisDedupeOptions) (*RedisDedupeStore, error) {
	if strings.TrimSpace(opts.Addr) == "" {
		return nil, errors.New("dedupe redis addr is required when dedupe backend is redis")
	}

	client := redis.NewClient(&redis.Options{
		Addr:     opts.Addr,
		Password: opts.Password,
		DB:       opts.DB,
		// Required so contexts passed to Redis commands actually cancel socket I/O.
		ContextTimeoutEnabled: true,
	})
	pingCtx, cancel := context.WithTimeout(context.Background(), DefaultRedisDedupeTimeout)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect redis dedupe store: %w", err)
	}
	return &RedisDedupeStore{
		client: client,
		prefix: opts.Prefix,
	}, nil
}

// NewRedisDedupeStoreWithClient constructs a RedisDedupeStore around an
// existing Redis client (primarily for testing).
func NewRedisDedupeStoreWithClient(client *redis.Client, prefix string) *RedisDedupeStore {
	return &RedisDedupeStore{
		client: client,
		prefix: prefix,
	}
}

// Client returns the underlying Redis client (used for testing/inspection).
func (s *RedisDedupeStore) Client() *redis.Client {
	if s == nil {
		return nil
	}
	return s.client
}

// RedisDedupeKey hashes the raw deduplication value with SHA-256 and prepends
// prefix so all ingest paths use one consistent, bounded-length Redis key
// format that never embeds untrusted raw event IDs.
func RedisDedupeKey(prefix, value string) string {
	sum := sha256.Sum256([]byte(value))
	key := hex.EncodeToString(sum[:])
	if strings.TrimSpace(prefix) != "" {
		key = prefix + key
	}
	return key
}

func durationToRedisMS(d time.Duration) int64 {
	ms := d.Milliseconds()
	if ms <= 0 {
		return 1
	}
	return ms
}

func (s *RedisDedupeStore) Reserve(ctx context.Context, value, token string, window, leaseTTL time.Duration) (DedupeStatus, error) {
	if strings.TrimSpace(value) == "" {
		return DedupeReserved, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	opCtx, cancel := context.WithTimeout(ctx, DefaultRedisDedupeTimeout)
	defer cancel()

	key := RedisDedupeKey(s.prefix, value)
	effectiveLease := EffectiveDedupeLeaseTTL(window, leaseTTL)
	res, err := redisReserveScript.Run(opCtx, s.client, []string{key}, redisInFlightPrefix+token, durationToRedisMS(effectiveLease)).Int()
	if err != nil {
		return DedupeReserved, err
	}
	switch res {
	case 0:
		return DedupeReserved, nil
	case 1:
		return DedupeDuplicate, nil
	case 2:
		return DedupeInFlight, nil
	default:
		return DedupeReserved, fmt.Errorf("unexpected redis reserve status %d", res)
	}
}

func (s *RedisDedupeStore) Commit(ctx context.Context, value, token string, window time.Duration) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	opCtx, cancel := context.WithTimeout(baseCtx, DefaultRedisDedupeTimeout)
	defer cancel()

	key := RedisDedupeKey(s.prefix, value)
	_, err := redisCommitScript.Run(opCtx, s.client, []string{key}, redisInFlightPrefix+token, redisCommittedValue, durationToRedisMS(window)).Int()
	return err
}

func (s *RedisDedupeStore) Release(ctx context.Context, value, token string) error {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	opCtx, cancel := context.WithTimeout(baseCtx, DefaultRedisDedupeTimeout)
	defer cancel()

	key := RedisDedupeKey(s.prefix, value)
	_, err := redisReleaseScript.Run(opCtx, s.client, []string{key}, redisInFlightPrefix+token).Int()
	return err
}

func (s *RedisDedupeStore) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}
