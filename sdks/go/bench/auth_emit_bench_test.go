package bench

import (
	"context"
	"testing"

	"github.com/astraive/loza/sdks/go"
)

// BenchmarkEmitWithAuth measures emit latency with API key configured.
func BenchmarkEmitWithAuth(b *testing.B) {
	sink, _ := loza.MemorySink()
	cfg := loza.Test().
		WithSink(sink).
		WithAPIKey(benchAPIKey())
	_ = loza.Configure(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.auth.emit"})
		_ = loza.Finish(ctx, "success")
		_ = loza.Emit(ctx)
	}
}

// BenchmarkEmitWithAuthAndAttrs measures emit with auth + enriched attributes.
func BenchmarkEmitWithAuthAndAttrs(b *testing.B) {
	sink, _ := loza.MemorySink()
	cfg := loza.Test().
		WithSink(sink).
		WithAPIKey(benchAPIKey())
	_ = loza.Configure(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.auth.attrs"})
		_ = loza.Set(ctx, loza.String("http.method", "POST"))
		_ = loza.Set(ctx, loza.String("http.path", "/api/payments"))
		_ = loza.Set(ctx, loza.Int("http.status", 200))
		_ = loza.Set(ctx, loza.Float64("payment.amount", 99.99))
		_ = loza.Set(ctx, loza.Bool("payment.success", true))
		_ = loza.Finish(ctx, "success")
		_ = loza.Emit(ctx)
	}
}

// BenchmarkEmitNoAuthBaseline measures emit latency without auth (baseline).
func BenchmarkEmitNoAuthBaseline(b *testing.B) {
	sink, _ := loza.MemorySink()
	cfg := loza.Test().WithSink(sink)
	_ = loza.Configure(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.baseline"})
		_ = loza.Finish(ctx, "success")
		_ = loza.Emit(ctx)
	}
}

// BenchmarkEmitWithSamplerAuth measures emit with sampler + auth.
func BenchmarkEmitWithSamplerAuth(b *testing.B) {
	sink, _ := loza.MemorySink()
	cfg := loza.Test().
		WithSink(sink).
		WithAPIKey(benchAPIKey()).
		WithSampler(loza.SampleRandom(0.5))
	_ = loza.Configure(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.sampler.auth"})
		_ = loza.Finish(ctx, "success")
		_ = loza.Emit(ctx)
	}
}

// BenchmarkEmitBatch10 measures throughput of emitting 10 events in sequence.
func BenchmarkEmitBatch10(b *testing.B) {
	sink, _ := loza.MemorySink()
	cfg := loza.Test().
		WithSink(sink).
		WithAPIKey(benchAPIKey())
	_ = loza.Configure(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for j := 0; j < 10; j++ {
			ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.batch"})
			_ = loza.Set(ctx, loza.Int("batch.index", j))
			_ = loza.Finish(ctx, "success")
			_ = loza.Emit(ctx)
		}
	}
}

// BenchmarkEmitBatch100 measures throughput of emitting 100 events in sequence.
func BenchmarkEmitBatch100(b *testing.B) {
	sink, _ := loza.MemorySink()
	cfg := loza.Test().
		WithSink(sink).
		WithAPIKey(benchAPIKey())
	_ = loza.Configure(cfg)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		for j := 0; j < 100; j++ {
			ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.batch100"})
			_ = loza.Set(ctx, loza.Int("batch.index", j))
			_ = loza.Finish(ctx, "success")
			_ = loza.Emit(ctx)
		}
	}
}
