package processing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// redisRoundTripHook counts single-command executions vs pipelined executions
// so tests and benchmarks can assert single-round-trip batch deduplication.
type redisRoundTripHook struct {
	singleCmds         atomic.Int64
	pipelineRoundTrips atomic.Int64
}

func (h *redisRoundTripHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *redisRoundTripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.singleCmds.Add(1)
		return next(ctx, cmd)
	}
}

func (h *redisRoundTripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.pipelineRoundTrips.Add(1)
		return next(ctx, cmds)
	}
}

func (h *redisRoundTripHook) reset() {
	h.singleCmds.Store(0)
	h.pipelineRoundTrips.Store(0)
}

func newTestRedisProcessor(t *testing.T, mr *miniredis.Miniredis, cfg Config, sink *trackingBatchSink) (*Processor, *redisRoundTripHook) {
	t.Helper()
	cfg.DedupeEnabled = true
	cfg.DedupeBackend = "redis"
	cfg.DedupeRedisAddr = mr.Addr()
	if cfg.DedupeKey == "" {
		cfg.DedupeKey = "event_id"
	}
	if cfg.DedupeWindow == 0 {
		cfg.DedupeWindow = time.Minute
	}
	p, err := New(cfg, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new redis processor: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	hook := &redisRoundTripHook{}
	p.redisClient.AddHook(hook)
	return p, hook
}

func mustParseEvents(t *testing.T, raws [][]byte) []*ParsedEvent {
	t.Helper()
	events := make([]*ParsedEvent, len(raws))
	for i, raw := range raws {
		ev, err := ParseEventObject(raw)
		if err != nil {
			t.Fatalf("parse event[%d]: %v", i, err)
		}
		events[i] = ev
	}
	return events
}

func TestProcessBatchRedisDedupePipelined(t *testing.T) {
	t.Run("unique_keys_single_roundtrip", func(t *testing.T) {
		const batchSize = 100
		for _, parsed := range []bool{false, true} {
			name := "ProcessBatch"
			if parsed {
				name = "ProcessParsedBatch"
			}
			t.Run(name, func(t *testing.T) {
				mr := miniredis.RunT(t)
				sink := &trackingBatchSink{name: "primary"}
				p, hook := newTestRedisProcessor(t, mr, Config{
					DedupeRedisPrefix:   "dedupe:",
					ValidateJSONObjects: true,
				}, sink)

				raws := make([][]byte, batchSize)
				for i := range raws {
					raws[i] = []byte(fmt.Sprintf(`{"event_id":"evt-%d","service":"api"}`, i))
				}

				var results []Result
				if parsed {
					results = p.ProcessParsedBatch(context.Background(), mustParseEvents(t, raws))
				} else {
					results = p.ProcessBatch(context.Background(), raws)
				}

				if len(results) != batchSize {
					t.Fatalf("len(results) = %d, want %d", len(results), batchSize)
				}
				for i, res := range results {
					if !res.Accepted || res.Deduped || res.Err != nil {
						t.Fatalf("result[%d] = %+v, want accepted non-deduped", i, res)
					}
				}
				if got := hook.singleCmds.Load(); got != 0 {
					t.Fatalf("redis single commands = %d, want 0 (must pipeline)", got)
				}
				if got := hook.pipelineRoundTrips.Load(); got != 1 {
					t.Fatalf("redis pipeline round-trips = %d, want 1", got)
				}
				if got := sink.totalEvents(); got != batchSize {
					t.Fatalf("sink delivered %d events, want %d", got, batchSize)
				}
				for i := 0; i < batchSize; i++ {
					key := fmt.Sprintf("dedupe:evt-%d", i)
					if !mr.Exists(key) {
						t.Fatalf("expected redis key %q to exist", key)
					}
				}
			})
		}
	})

	t.Run("preexisting_and_intrabatch_duplicates", func(t *testing.T) {
		for _, parsed := range []bool{false, true} {
			name := "ProcessBatch"
			if parsed {
				name = "ProcessParsedBatch"
			}
			t.Run(name, func(t *testing.T) {
				mr := miniredis.RunT(t)
				if err := mr.Set("dedupe:evt-existing", "1"); err != nil {
					t.Fatalf("seed miniredis: %v", err)
				}
				sink := &trackingBatchSink{name: "primary"}
				p, hook := newTestRedisProcessor(t, mr, Config{
					DedupeRedisPrefix:   "dedupe:",
					ValidateJSONObjects: true,
				}, sink)

				raws := [][]byte{
					[]byte(`{"event_id":"evt-existing","seq":0}`), // pre-existing in Redis -> deduped
					[]byte(`{"event_id":"evt-new-1","seq":1}`),    // new -> delivered
					[]byte(`{"event_id":"evt-new-2","seq":2}`),    // new -> delivered
					[]byte(`{"event_id":"evt-new-1","seq":3}`),    // intra-batch dupe -> deduped
					[]byte(`{"event_id":"evt-existing","seq":4}`), // intra-batch dupe of pre-existing -> deduped
					[]byte(`{"service":"api","seq":5}`),           // no dedupe key -> delivered
				}

				var results []Result
				if parsed {
					results = p.ProcessParsedBatch(context.Background(), mustParseEvents(t, raws))
				} else {
					results = p.ProcessBatch(context.Background(), raws)
				}

				wantDeduped := []bool{true, false, false, true, true, false}
				for i, want := range wantDeduped {
					res := results[i]
					if !res.Accepted || res.Err != nil || res.Deduped != want {
						t.Fatalf("result[%d] = %+v, want Accepted=true Deduped=%v Err=nil", i, res, want)
					}
				}
				if got := hook.singleCmds.Load(); got != 0 {
					t.Fatalf("redis single commands = %d, want 0", got)
				}
				if got := hook.pipelineRoundTrips.Load(); got != 1 {
					t.Fatalf("redis pipeline round-trips = %d, want 1", got)
				}
				if got := sink.totalEvents(); got != 3 {
					t.Fatalf("sink delivered %d events, want 3", got)
				}
				// Verify deterministic order: seq 1, seq 2, seq 5 delivered in order.
				delivered := sink.batches[0]
				wantSeqs := []string{`"seq":1`, `"seq":2`, `"seq":5`}
				for i, sub := range wantSeqs {
					if !strings.Contains(string(delivered[i]), sub) {
						t.Fatalf("delivered[%d] = %s, want substring %s", i, string(delivered[i]), sub)
					}
				}
			})
		}
	})

	t.Run("mixed_invalid_and_quarantined_never_claim_redis_keys", func(t *testing.T) {
		mr := miniredis.RunT(t)
		dir := t.TempDir()
		dlqPath := filepath.Join(dir, "dlq.jsonl")
		quarantinePath := filepath.Join(dir, "quarantine.jsonl")
		sink := &trackingBatchSink{name: "primary"}

		p, hook := newTestRedisProcessor(t, mr, Config{
			DedupeRedisPrefix:   "dedupe:",
			ValidateJSONObjects: true,
			DLQEnabled:          true,
			DLQPath:             dlqPath,
			Schema: SchemaConfig{
				Mode:           "quarantine",
				SchemaVersion:  "v1",
				EventVersion:   "v1",
				QuarantinePath: quarantinePath,
				Registry: []SchemaRegistryEntry{
					{SchemaVersion: "v1", EventVersion: "v1", RequiredFields: []string{"event_id", "service"}},
				},
			},
			Privacy: PrivacyConfig{
				Mode:      "enforce",
				Blocklist: []string{"email"},
			},
		}, sink)

		raws := [][]byte{
			[]byte(`not-json`),                                                    // invalid JSON -> DLQ
			[]byte(`{"event_id":"evt-quarantined"}`),                              // missing service -> quarantine, must NOT claim Redis key
			[]byte(`{"event_id":"evt-ok","service":"api","email":"a@b.com"}`),     // valid -> delivered & redacted
			[]byte(`{"event_id":"evt-ok","service":"api","email":"dup@b.com"}`),   // intra-batch dupe -> deduped
			[]byte(`{"event_id":"evt-quarantined","service":"api","email":"ok"}`), // valid event with same ID as quarantined -> MUST NOT be deduped
		}

		results := p.ProcessBatch(context.Background(), raws)
		if !results[0].Invalid || !results[0].DLQWritten || !errors.Is(results[0].Err, ErrInvalidEvent) {
			t.Fatalf("result[0] = %+v, want Invalid DLQWritten ErrInvalidEvent", results[0])
		}
		if !results[1].Accepted || !results[1].Quarantined {
			t.Fatalf("result[1] = %+v, want Accepted Quarantined", results[1])
		}
		if !results[2].Accepted || results[2].Deduped || results[2].Err != nil {
			t.Fatalf("result[2] = %+v, want Accepted non-deduped", results[2])
		}
		if !results[3].Accepted || !results[3].Deduped || results[3].Err != nil {
			t.Fatalf("result[3] = %+v, want Accepted Deduped", results[3])
		}
		if !results[4].Accepted || results[4].Deduped || results[4].Err != nil {
			t.Fatalf("result[4] = %+v, want Accepted non-deduped (quarantined event must not have claimed key)", results[4])
		}
		if got := hook.singleCmds.Load(); got != 0 {
			t.Fatalf("redis single commands = %d, want 0", got)
		}
		if got := hook.pipelineRoundTrips.Load(); got != 1 {
			t.Fatalf("redis pipeline round-trips = %d, want 1", got)
		}
		if got := sink.totalEvents(); got != 2 {
			t.Fatalf("sink delivered %d events, want 2", got)
		}
		for i, payload := range sink.batches[0] {
			if strings.Contains(string(payload), "a@b.com") {
				t.Fatalf("delivered[%d] was not redacted: %s", i, string(payload))
			}
		}

		dlqData, err := os.ReadFile(dlqPath)
		if err != nil || !strings.Contains(string(dlqData), "not-json") {
			t.Fatalf("expected invalid JSON in DLQ, err=%v data=%q", err, string(dlqData))
		}
		qData, err := os.ReadFile(quarantinePath)
		if err != nil || !strings.Contains(string(qData), "evt-quarantined") {
			t.Fatalf("expected quarantined event in quarantine file, err=%v data=%q", err, string(qData))
		}
	})

	t.Run("redis_failure_returns_err_dedupe_unavailable", func(t *testing.T) {
		for _, parsed := range []bool{false, true} {
			name := "ProcessBatch"
			if parsed {
				name = "ProcessParsedBatch"
			}
			t.Run(name, func(t *testing.T) {
				mr := miniredis.RunT(t)
				sink := &trackingBatchSink{name: "primary"}
				p, _ := newTestRedisProcessor(t, mr, Config{
					ValidateJSONObjects: true,
				}, sink)

				// Shut down miniredis so the pipeline fails.
				mr.Close()

				raws := [][]byte{
					[]byte(`{"event_id":"evt-1"}`),
					[]byte(`{"event_id":"evt-1"}`), // intra-batch dupe of failed key must also report ErrDedupeUnavailable
					[]byte(`{"service":"api"}`),    // no dedupe key -> still delivered
				}

				var results []Result
				if parsed {
					results = p.ProcessParsedBatch(context.Background(), mustParseEvents(t, raws))
				} else {
					results = p.ProcessBatch(context.Background(), raws)
				}

				for i := 0; i < 2; i++ {
					if results[i].Accepted || results[i].Deduped || !errors.Is(results[i].Err, ErrDedupeUnavailable) {
						t.Fatalf("result[%d] = %+v, want ErrDedupeUnavailable", i, results[i])
					}
				}
				if !results[2].Accepted || results[2].Err != nil {
					t.Fatalf("result[2] = %+v, want Accepted for event without dedupe key", results[2])
				}
				if got := sink.totalEvents(); got != 1 {
					t.Fatalf("sink delivered %d events, want 1", got)
				}
			})
		}
	})

	t.Run("canceled_context_aborts_pipeline", func(t *testing.T) {
		mr := miniredis.RunT(t)
		sink := &trackingBatchSink{name: "primary"}
		p, _ := newTestRedisProcessor(t, mr, Config{
			ValidateJSONObjects: true,
		}, sink)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		results := p.ProcessBatch(ctx, [][]byte{
			[]byte(`{"event_id":"evt-cancel-1"}`),
			[]byte(`{"event_id":"evt-cancel-2"}`),
		})
		for i, res := range results {
			if res.Accepted || !errors.Is(res.Err, ErrDedupeUnavailable) {
				t.Fatalf("result[%d] = %+v, want ErrDedupeUnavailable", i, res)
			}
		}
		if mr.Exists("evt-cancel-1") || mr.Exists("evt-cancel-2") {
			t.Fatal("dedupe keys were written despite canceled context")
		}
	})

	t.Run("caller_deadline_bounds_hung_redis_pipeline", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer func() { _ = ln.Close() }()
		go func() {
			for {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					defer func() { _ = c.Close() }()
					buf := make([]byte, 1024)
					for {
						if _, rErr := c.Read(buf); rErr != nil {
							return
						}
					}
				}(conn)
			}
		}()

		client := redis.NewClient(&redis.Options{
			Addr:                  ln.Addr().String(),
			ContextTimeoutEnabled: true,
			MaxRetries:            0,
		})
		defer func() { _ = client.Close() }()

		sink := &trackingBatchSink{name: "primary"}
		p := &Processor{
			cfg: Config{
				DedupeEnabled: true,
				DedupeKey:     "event_id",
				DedupeWindow:  time.Minute,
			},
			primarySink: sink,
			redisClient: client,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()

		start := time.Now()
		results := p.ProcessBatch(ctx, [][]byte{
			[]byte(`{"event_id":"evt-hung-1"}`),
			[]byte(`{"event_id":"evt-hung-2"}`),
		})
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("ProcessBatch took %v, expected bounded timeout near 150ms", elapsed)
		}
		for i, res := range results {
			if res.Accepted || !errors.Is(res.Err, ErrDedupeUnavailable) {
				t.Fatalf("result[%d] = %+v, want ErrDedupeUnavailable", i, res)
			}
		}
	})
}

func TestPrepareForDeliverySingleParseDLQ(t *testing.T) {
	dir := t.TempDir()
	dlqPath := filepath.Join(dir, "dlq.jsonl")
	sink := &capturingSink{}

	p, err := New(Config{
		ValidateJSONObjects: true,
		DLQEnabled:          true,
		DLQPath:             dlqPath,
		DedupeEnabled:       true,
		DedupeKey:           "event_id",
		DedupeWindow:        time.Minute,
		Schema: SchemaConfig{
			Mode:          "enforce",
			SchemaVersion: "v1",
			EventVersion:  "v1",
			Registry: []SchemaRegistryEntry{
				{SchemaVersion: "v1", EventVersion: "v1", RequiredFields: []string{"event_id"}},
			},
		},
		Privacy: PrivacyConfig{
			Mode:      "enforce",
			Blocklist: []string{"email"},
		},
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	invalidPayloads := [][]byte{
		[]byte(``),
		[]byte(`   `),
		[]byte(`not json`),
		[]byte(`[1, 2, 3]`),
		[]byte(`"just a string"`),
		[]byte(`null`),
		[]byte(`{"unterminated": 1`),
		[]byte(`{"a":1} trailing`),
	}

	for i, raw := range invalidPayloads {
		_, res, ready := p.prepareForDelivery(context.Background(), raw)
		if ready {
			t.Fatalf("invalid[%d] (%q) unexpectedly ready", i, string(raw))
		}
		if !res.Invalid || !res.DLQWritten || !errors.Is(res.Err, ErrInvalidEvent) {
			t.Fatalf("invalid[%d] (%q) = %+v, want Invalid=true DLQWritten=true Err=ErrInvalidEvent", i, string(raw), res)
		}
	}

	dlqBytes, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(dlqBytes)), "\n")
	if len(lines) != len(invalidPayloads) {
		t.Fatalf("dlq lines = %d, want %d", len(lines), len(invalidPayloads))
	}

	// Valid JSON object must pass single-parse path and redact PII.
	prepared, res, ready := p.prepareForDelivery(context.Background(), []byte(`{"event_id":"evt-1","email":"a@b.com"}`))
	if !ready || res.Err != nil {
		t.Fatalf("valid payload failed: ready=%v res=%+v", ready, res)
	}
	if strings.Contains(string(prepared), "a@b.com") || !strings.Contains(string(prepared), "[REDACTED]") {
		t.Fatalf("expected redacted payload, got %s", string(prepared))
	}
}

func TestDirectStructLiteralConcurrentRuleCompilation(t *testing.T) {
	// Construct Processor directly without New to verify lazy sync.Once fallback
	// compiles privacy rules and schema registry safely under concurrent access.
	p := &Processor{
		cfg: Config{
			Schema: SchemaConfig{
				Mode:          "ENFORCE",
				SchemaVersion: "v1",
				EventVersion:  "v1",
				Registry: []SchemaRegistryEntry{
					// First-match precedence: this entry requires "event_id" only.
					{SchemaVersion: "v1", EventVersion: "v1", RequiredFields: []string{"event_id"}},
					// Second duplicate entry requires "must_not_be_checked".
					{SchemaVersion: "v1", EventVersion: "v1", RequiredFields: []string{"event_id", "must_not_be_checked"}},
				},
			},
			Privacy: PrivacyConfig{
				Mode:      "ENFORCE",
				Blocklist: []string{"Email", "http.Authorization", "user.secret*", "password[.*"},
			},
		},
	}

	const goroutines = 32
	const iterations = 50
	var wg sync.WaitGroup
	wg.Add(goroutines)

	payload := []byte(`{"event_id":"evt-1","user":{"email":"a@b.com","secret_key":"s1","name":"Alice"},"http":{"authorization":"Bearer tok","method":"GET"},"password[.foo":"bar"}`)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if _, err := p.validateSchema(payload); err != nil {
					t.Errorf("validateSchema failed (first-match precedence broken?): %v", err)
					return
				}
				redacted, err := p.redactPII(payload)
				if err != nil {
					t.Errorf("redactPII failed: %v", err)
					return
				}
				var decoded map[string]any
				if err := json.Unmarshal(redacted, &decoded); err != nil {
					t.Errorf("unmarshal redacted: %v", err)
					return
				}
				user := decoded["user"].(map[string]any)
				if user["email"] != "[REDACTED]" || user["secret_key"] != "[REDACTED]" || user["name"] != "Alice" {
					t.Errorf("unexpected user redaction: %#v", user)
					return
				}
				httpObj := decoded["http"].(map[string]any)
				if httpObj["authorization"] != "[REDACTED]" || httpObj["method"] != "GET" {
					t.Errorf("unexpected http redaction: %#v", httpObj)
					return
				}
				if decoded["password[.foo"] != "[REDACTED]" {
					t.Errorf("expected metacharacter wildcard to redact, got %#v", decoded["password[.foo"])
					return
				}
			}
		}()
	}
	wg.Wait()
}
