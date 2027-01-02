package bench

import (
	"context"
	"testing"

	"github.com/astraive/loza/sdks/go"
)

// TestAllocationCeilings guards against reintroducing redundant event clones,
// map clones, buffer pooling, or timestamp string allocations in the emit and
// encode hot paths. Ceilings leave small headroom for -race instrumentation
// while staying well below the pre-optimization baselines (29 and 43 allocs/op).
func TestAllocationCeilings(t *testing.T) {
	t.Run("Encoder", func(t *testing.T) {
		sink, _ := loza.MemorySink()
		if err := loza.Configure(loza.Test().WithSink(sink)); err != nil {
			t.Fatalf("Configure: %v", err)
		}

		for i := 0; i < 5; i++ {
			ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.encode"})
			_ = loza.Enrich(ctx, loza.String("user.id", "u-1"), loza.Int("status_code", 200))
			_ = loza.Finish(ctx, "success")
			_ = loza.Emit(ctx)
		}

		allocs := testing.AllocsPerRun(50, func() {
			ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.encode"})
			_ = loza.Enrich(ctx, loza.String("user.id", "u-1"), loza.Int("status_code", 200))
			_ = loza.Finish(ctx, "success")
			_ = loza.Emit(ctx)
		})
		// Baseline before optimization was 29 allocs/op (17 before pooled attr arena);
		// optimized is 11 allocs/op (~13 under -race).
		const maxAllocs = 16
		if allocs > maxAllocs {
			t.Fatalf("Encoder allocs/op = %.1f, want <= %d (baseline was 29)", allocs, maxAllocs)
		}
	})

	t.Run("EmitWithAuthAndAttrs", func(t *testing.T) {
		sink, _ := loza.MemorySink()
		cfg := loza.Test().
			WithSink(sink).
			WithAPIKey(benchAPIKey())
		if err := loza.Configure(cfg); err != nil {
			t.Fatalf("Configure: %v", err)
		}

		for i := 0; i < 5; i++ {
			ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.auth.attrs"})
			_ = loza.Set(ctx, loza.String("http.method", "POST"))
			_ = loza.Set(ctx, loza.String("http.path", "/api/payments"))
			_ = loza.Set(ctx, loza.Int("http.status", 200))
			_ = loza.Set(ctx, loza.Float64("payment.amount", 99.99))
			_ = loza.Set(ctx, loza.Bool("payment.success", true))
			_ = loza.Finish(ctx, "success")
			_ = loza.Emit(ctx)
		}

		allocs := testing.AllocsPerRun(50, func() {
			ctx := loza.StartEvent(context.Background(), loza.Params{Event: "bench.auth.attrs"})
			_ = loza.Set(ctx, loza.String("http.method", "POST"))
			_ = loza.Set(ctx, loza.String("http.path", "/api/payments"))
			_ = loza.Set(ctx, loza.Int("http.status", 200))
			_ = loza.Set(ctx, loza.Float64("payment.amount", 99.99))
			_ = loza.Set(ctx, loza.Bool("payment.success", true))
			_ = loza.Finish(ctx, "success")
			_ = loza.Emit(ctx)
		})
		// Baseline before optimization was 43 allocs/op (24 before pooled attr arena);
		// optimized is 16 allocs/op (~18 under -race).
		const maxAllocs = 22
		if allocs > maxAllocs {
			t.Fatalf("EmitWithAuthAndAttrs allocs/op = %.1f, want <= %d (baseline was 43)", allocs, maxAllocs)
		}
	})
}
