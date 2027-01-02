package processing

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
)

type noopBenchSink struct {
	name string
}

func (s *noopBenchSink) Name() string                                                    { return s.name }
func (s *noopBenchSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error { return nil }
func (s *noopBenchSink) Flush(context.Context) error                                     { return nil }
func (s *noopBenchSink) Close(context.Context) error                                     { return nil }

var benchProcessingEvent = []byte(`{"event_id":"evt_proc_001","event_name":"payment.completed","schema_version":"v1","event_version":"v1","timestamp":"2026-01-01T00:00:00Z","service":"checkout-api","level":"info","outcome":"success","duration_ms":142,"user":{"id":"usr_123","email":"user@example.com","ssn":"123-45-6789"},"http":{"method":"POST","path":"/api/payments","status":200,"authorization":"Bearer secret-token"}}`)

func BenchmarkProcessorValidation(b *testing.B) {
	p, err := New(Config{
		ValidateJSONObjects: true,
		Schema: SchemaConfig{
			Mode:          "enforce",
			SchemaVersion: "v1",
			EventVersion:  "v1",
			Registry: []SchemaRegistryEntry{
				{
					SchemaVersion:  "v1",
					EventVersion:   "v1",
					RequiredFields: []string{"event_id", "event_name", "timestamp", "service"},
				},
			},
		},
	}, &noopBenchSink{name: "primary"}, nil, nil, rand.New(rand.NewSource(1)))
	if err != nil {
		b.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		res := p.Process(ctx, benchProcessingEvent)
		if !res.Accepted || res.Err != nil {
			b.Fatalf("unexpected result: %+v", res)
		}
	}
}

func BenchmarkProcessorPrivacyRedaction(b *testing.B) {
	cases := []struct {
		name    string
		privacy PrivacyConfig
	}{
		{
			name: "blocklist",
			privacy: PrivacyConfig{
				Mode:      "enforce",
				Blocklist: []string{"email", "ssn", "http.authorization", "user.secret*"},
			},
		},
		{
			name: "allowlist",
			privacy: PrivacyConfig{
				Mode:      "enforce",
				Allowlist: []string{"event_id", "event_name", "schema_version", "event_version", "timestamp", "service", "level", "outcome", "duration_ms", "http.method", "http.path", "http.status"},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			p, err := New(Config{
				Privacy: tc.privacy,
			}, &noopBenchSink{name: "primary"}, nil, nil, rand.New(rand.NewSource(1)))
			if err != nil {
				b.Fatalf("new processor: %v", err)
			}
			defer func() { _ = p.Close() }()

			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				res := p.Process(ctx, benchProcessingEvent)
				if !res.Accepted || res.Err != nil {
					b.Fatalf("unexpected result: %+v", res)
				}
			}
		})
	}
}

func BenchmarkProcessorDeduplication(b *testing.B) {
	b.Run("duplicate", func(b *testing.B) {
		p, err := New(Config{
			DedupeEnabled: true,
			DedupeKey:     "event_id",
			DedupeWindow:  time.Minute,
		}, &noopBenchSink{name: "primary"}, nil, nil, rand.New(rand.NewSource(1)))
		if err != nil {
			b.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		ctx := context.Background()
		// Prime the dedupe map so subsequent iterations exercise the duplicate hit path.
		if res := p.Process(ctx, benchProcessingEvent); !res.Accepted {
			b.Fatalf("prime failed: %+v", res)
		}

		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			res := p.Process(ctx, benchProcessingEvent)
			if !res.Deduped || res.Err != nil {
				b.Fatalf("expected deduped result, got %+v", res)
			}
		}
	})

	b.Run("unique", func(b *testing.B) {
		p, err := New(Config{
			DedupeEnabled: true,
			DedupeKey:     "event_id",
			DedupeWindow:  time.Minute,
		}, &noopBenchSink{name: "primary"}, nil, nil, rand.New(rand.NewSource(1)))
		if err != nil {
			b.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		const poolSize = 256
		payloads := make([][]byte, poolSize)
		for i := range payloads {
			payloads[i] = []byte(fmt.Sprintf(`{"event_id":"evt_unique_%d","event_name":"payment.completed","service":"checkout-api"}`, i))
		}

		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			idx := i % poolSize
			if idx == 0 && i > 0 {
				b.StopTimer()
				p.dedupeCache = NewMemoryDedupeCache(maxDedupeEntries)
				b.StartTimer()
			}
			res := p.Process(ctx, payloads[idx])
			if !res.Accepted || res.Deduped || res.Err != nil {
				b.Fatalf("expected accepted unique event, got %+v", res)
			}
		}
	})
}

func BenchmarkProcessorSinkRouting(b *testing.B) {
	secondary := []NamedSink{
		{Name: "secondary-1", Sink: &noopBenchSink{name: "secondary-1"}},
		{Name: "secondary-2", Sink: &noopBenchSink{name: "secondary-2"}},
	}
	fallback := &NamedSink{Name: "fallback", Sink: &noopBenchSink{name: "fallback"}}

	p, err := New(Config{
		DeliveryPolicy: "require_all",
	}, &noopBenchSink{name: "primary"}, secondary, fallback, rand.New(rand.NewSource(1)))
	if err != nil {
		b.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		res := p.Process(ctx, benchProcessingEvent)
		if !res.Accepted || res.Outcome.SecondarySuccess != 2 || res.Err != nil {
			b.Fatalf("unexpected routing result: %+v", res)
		}
	}
}

func BenchmarkProcessorFullPipeline(b *testing.B) {
	secondary := []NamedSink{
		{Name: "secondary-1", Sink: &noopBenchSink{name: "secondary-1"}},
	}
	p, err := New(Config{
		DeliveryPolicy:      "require_all",
		ValidateJSONObjects: true,
		DedupeEnabled:       true,
		DedupeKey:           "event_id",
		DedupeWindow:        time.Minute,
		Schema: SchemaConfig{
			Mode:          "enforce",
			SchemaVersion: "v1",
			EventVersion:  "v1",
			Registry: []SchemaRegistryEntry{
				{
					SchemaVersion:  "v1",
					EventVersion:   "v1",
					RequiredFields: []string{"event_id", "event_name", "timestamp", "service"},
				},
			},
		},
		Privacy: PrivacyConfig{
			Mode:      "enforce",
			Blocklist: []string{"email", "ssn", "http.authorization"},
		},
	}, &noopBenchSink{name: "primary"}, secondary, nil, rand.New(rand.NewSource(1)))
	if err != nil {
		b.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	const poolSize = 256
	payloads := make([][]byte, poolSize)
	for i := range payloads {
		payloads[i] = []byte(fmt.Sprintf(`{"event_id":"evt_full_%d","event_name":"payment.completed","schema_version":"v1","event_version":"v1","timestamp":"2026-01-01T00:00:00Z","service":"checkout-api","level":"info","outcome":"success","user":{"id":"usr_123","email":"user@example.com","ssn":"123-45-6789"},"http":{"method":"POST","path":"/api/payments","authorization":"Bearer secret"}}`, i))
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		idx := i % poolSize
		if idx == 0 && i > 0 {
			b.StopTimer()
			p.dedupeCache = NewMemoryDedupeCache(maxDedupeEntries)
			b.StartTimer()
		}
		res := p.Process(ctx, payloads[idx])
		if !res.Accepted || res.Deduped || res.Err != nil {
			b.Fatalf("unexpected pipeline result: %+v", res)
		}
	}
}

type latencyBatchBenchSink struct {
	name       string
	latency    time.Duration
	roundTrips atomic.Int64
}

func (s *latencyBatchBenchSink) Name() string { return s.name }
func (s *latencyBatchBenchSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	s.roundTrips.Add(1)
	if s.latency > 0 {
		time.Sleep(s.latency)
	}
	return nil
}
func (s *latencyBatchBenchSink) WriteBatch(context.Context, [][]byte) error {
	s.roundTrips.Add(1)
	if s.latency > 0 {
		time.Sleep(s.latency)
	}
	return nil
}
func (s *latencyBatchBenchSink) Flush(context.Context) error { return nil }
func (s *latencyBatchBenchSink) Close(context.Context) error { return nil }

// BenchmarkProcessBatchVsProcess measures before-and-after latency, throughput,
// and sink round-trips for 100-event batches across one primary and two
// secondary sinks with simulated network round-trip latency.
func BenchmarkProcessBatchVsProcess(b *testing.B) {
	const (
		batchSize   = 100
		sinkLatency = 100 * time.Microsecond
	)
	batch := make([][]byte, batchSize)
	for i := range batch {
		batch[i] = []byte(fmt.Sprintf(`{"event_id":"evt_batch_%d","event":"checkout.completed","service":"checkout-api"}`, i))
	}

	b.Run("before_sequential_process_100_events", func(b *testing.B) {
		primary := &latencyBatchBenchSink{name: "primary", latency: sinkLatency}
		sec1 := &latencyBatchBenchSink{name: "secondary-1", latency: sinkLatency}
		sec2 := &latencyBatchBenchSink{name: "secondary-2", latency: sinkLatency}
		p, err := New(Config{
			DeliveryPolicy:      "require_all",
			ValidateJSONObjects: true,
		}, primary, []NamedSink{
			{Name: "secondary-1", Sink: sec1},
			{Name: "secondary-2", Sink: sec2},
		}, nil, rand.New(rand.NewSource(1)))
		if err != nil {
			b.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, raw := range batch {
				res := p.Process(ctx, raw)
				if !res.Accepted || res.Err != nil {
					b.Fatalf("unexpected result: %+v", res)
				}
			}
		}
		b.StopTimer()
		totalRT := primary.roundTrips.Load() + sec1.roundTrips.Load() + sec2.roundTrips.Load()
		b.ReportMetric(float64(totalRT)/float64(b.N), "roundtrips/batch")
	})

	b.Run("after_parallel_process_batch_100_events", func(b *testing.B) {
		primary := &latencyBatchBenchSink{name: "primary", latency: sinkLatency}
		sec1 := &latencyBatchBenchSink{name: "secondary-1", latency: sinkLatency}
		sec2 := &latencyBatchBenchSink{name: "secondary-2", latency: sinkLatency}
		p, err := New(Config{
			DeliveryPolicy:      "require_all",
			ValidateJSONObjects: true,
		}, primary, []NamedSink{
			{Name: "secondary-1", Sink: sec1},
			{Name: "secondary-2", Sink: sec2},
		}, nil, rand.New(rand.NewSource(1)))
		if err != nil {
			b.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			results := p.ProcessBatch(ctx, batch)
			if len(results) != batchSize {
				b.Fatalf("unexpected results len: %d", len(results))
			}
			for _, res := range results {
				if !res.Accepted || res.Err != nil {
					b.Fatalf("unexpected result: %+v", res)
				}
			}
		}
		b.StopTimer()
		totalRT := primary.roundTrips.Load() + sec1.roundTrips.Load() + sec2.roundTrips.Load()
		b.ReportMetric(float64(totalRT)/float64(b.N), "roundtrips/batch")
	})
}

// BenchmarkProcessBatchRedisDedupe measures 100-event batch deduplication
// against miniredis and verifies that ProcessBatch executes in a single
// pipelined Redis round-trip per batch.
func BenchmarkProcessBatchRedisDedupe(b *testing.B) {
	const batchSize = 100
	mr := miniredis.RunT(b)

	p, err := New(Config{
		ValidateJSONObjects: true,
		DedupeEnabled:       true,
		DedupeKey:           "event_id",
		DedupeWindow:        time.Minute,
		DedupeBackend:       "redis",
		DedupeRedisAddr:     mr.Addr(),
		DedupeRedisPrefix:   "bench:",
	}, &noopBenchSink{name: "primary"}, nil, nil, rand.New(rand.NewSource(1)))
	if err != nil {
		b.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	hook := &redisRoundTripHook{}
	p.redisClient.AddHook(hook)

	batch := make([][]byte, batchSize)
	for i := range batch {
		batch[i] = []byte(fmt.Sprintf(`{"event_id":"evt_redis_batch_%d","event":"checkout.completed","service":"checkout-api"}`, i))
	}

	ctx := context.Background()
	hook.reset()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 {
			b.StopTimer()
			mr.FlushAll()
			b.StartTimer()
		}
		results := p.ProcessBatch(ctx, batch)
		if len(results) != batchSize {
			b.Fatalf("unexpected results len: %d", len(results))
		}
		for _, res := range results {
			if !res.Accepted || res.Deduped || res.Err != nil {
				b.Fatalf("unexpected result: %+v", res)
			}
		}
	}
	b.StopTimer()
	if got := hook.singleCmds.Load(); got != 0 {
		b.Fatalf("expected 0 single Redis commands, got %d", got)
	}
	b.ReportMetric(float64(hook.pipelineRoundTrips.Load())/float64(b.N), "redis_roundtrips/batch")
}
