package core

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type statsProbe struct {
	mu                  sync.Mutex
	emitCount           int
	deliveryFailedCount int
	drops               []string
	errors              []error
}

func (s *statsProbe) OnEmit(_ *Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.emitCount++
}

func (s *statsProbe) OnDrop(reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drops = append(s.drops, reason)
}

func (s *statsProbe) OnError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errors = append(s.errors, err)
}

func (s *statsProbe) OnDeliveryFailed(_ *Event, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliveryFailedCount++
}

type panickingStatsProbe struct{}

func (panickingStatsProbe) OnEmit(*Event)                  { panic("boom emit") }
func (panickingStatsProbe) OnDrop(string)                  { panic("boom drop") }
func (panickingStatsProbe) OnError(error)                  { panic("boom error") }
func (panickingStatsProbe) OnDeliveryFailed(*Event, error) { panic("boom delivery failed") }

type failingSink struct {
	err error
}

func (s failingSink) Name() string { return "failing" }

func (s failingSink) WriteEvent(_ context.Context, _ []byte, _ *Event) error { return s.err }

func (s failingSink) Flush(_ context.Context) error { return nil }

func (s failingSink) Close(_ context.Context) error { return nil }

func TestEmitUsesFallbackSinkOnPrimaryFailure(t *testing.T) {
	fallback := &captureSink{}
	primaryErr := errors.New("primary write failed")

	cfg := Test()
	cfg.Sinks = []Sink{failingSink{err: primaryErr}}
	cfg.FallbackSink = fallback

	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	ctx := l.StartEvent(context.Background(), Params{Event: "fallback.test"})
	_ = l.Finish(ctx, "success")
	if err := l.Emit(ctx); !errors.Is(err, primaryErr) {
		t.Fatalf("expected primary error, got: %v", err)
	}
	if len(fallback.last) == 0 {
		t.Fatalf("expected fallback sink to receive event")
	}
}

func TestStatsHandlerReceivesEmitDropAndError(t *testing.T) {
	t.Run("drop callback", func(t *testing.T) {
		stats := &statsProbe{}
		cfg := Test()
		cfg.Sampler = SampleNone()
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "drop.test"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			t.Fatalf("emit: %v", err)
		}
		if len(stats.drops) == 0 || stats.drops[0] != "sampled_out" {
			t.Fatalf("expected sampled_out drop callback")
		}
	})

	t.Run("emit callback", func(t *testing.T) {
		stats := &statsProbe{}
		cfg := Test()
		cfg.Sinks = []Sink{NoopSink()}
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "emit.test"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			t.Fatalf("emit: %v", err)
		}
		if stats.emitCount != 1 {
			t.Fatalf("expected one emit callback, got %d", stats.emitCount)
		}
	})

	t.Run("error callback", func(t *testing.T) {
		stats := &statsProbe{}
		expectedErr := errors.New("sink failed")
		cfg := Test()
		cfg.Sinks = []Sink{failingSink{err: expectedErr}}
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "error.test"})
		_ = l.Finish(ctx, "success")
		_ = l.Emit(ctx)
		if len(stats.errors) == 0 || !errors.Is(stats.errors[0], expectedErr) {
			t.Fatalf("expected error callback with sink failure")
		}
		if stats.emitCount != 0 {
			t.Fatalf("expected no emit callback on failed delivery, got %d", stats.emitCount)
		}
		if stats.deliveryFailedCount != 1 {
			t.Fatalf("expected one delivery failure callback, got %d", stats.deliveryFailedCount)
		}
	})
}

func TestFallbackSinkSyncAndAsyncStats(t *testing.T) {
	t.Run("sync primary failure fallback success calls OnEmit", func(t *testing.T) {
		stats := &statsProbe{}
		fallback, store := MemorySink()
		primaryErr := errors.New("primary sync failed")

		cfg := Test()
		cfg.Sinks = []Sink{failingSink{err: primaryErr}}
		cfg.FallbackSink = fallback
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "sync.fallback.ok"})
		_ = l.Finish(ctx, "success")
		_ = l.Emit(ctx)

		if len(store.Events()) != 1 {
			t.Fatalf("expected 1 event in fallback sink, got %d", len(store.Events()))
		}
		if stats.emitCount != 1 {
			t.Fatalf("expected OnEmit=1, got %d", stats.emitCount)
		}
		if stats.deliveryFailedCount != 0 {
			t.Fatalf("expected OnDeliveryFailed=0, got %d", stats.deliveryFailedCount)
		}
	})

	t.Run("sync primary failure fallback failure calls OnDeliveryFailed", func(t *testing.T) {
		stats := &statsProbe{}
		primaryErr := errors.New("primary sync failed")
		fallbackErr := errors.New("fallback sync failed")

		cfg := Test()
		cfg.Sinks = []Sink{failingSink{err: primaryErr}}
		cfg.FallbackSink = failingSink{err: fallbackErr}
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "sync.fallback.fail"})
		_ = l.Finish(ctx, "success")
		_ = l.Emit(ctx)

		if stats.emitCount != 0 {
			t.Fatalf("expected OnEmit=0, got %d", stats.emitCount)
		}
		if stats.deliveryFailedCount != 1 {
			t.Fatalf("expected OnDeliveryFailed=1, got %d", stats.deliveryFailedCount)
		}
	})

	t.Run("async primary failure fallback success calls OnEmit", func(t *testing.T) {
		stats := &statsProbe{}
		fallback, store := MemorySink()
		primaryErr := errors.New("primary async failed")

		cfg := Test()
		cfg.Async.Enabled = true
		cfg.Async.Workers = 1
		cfg.Sinks = []Sink{failingSink{err: primaryErr}}
		cfg.FallbackSink = fallback
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "async.fallback.ok"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			t.Fatalf("emit: %v", err)
		}
		if err := l.Shutdown(context.Background()); err != nil {
			t.Fatalf("shutdown: %v", err)
		}

		if len(store.Events()) != 1 {
			t.Fatalf("expected 1 event in fallback sink, got %d", len(store.Events()))
		}
		stats.mu.Lock()
		defer stats.mu.Unlock()
		if stats.emitCount != 1 {
			t.Fatalf("expected OnEmit=1, got %d", stats.emitCount)
		}
		if stats.deliveryFailedCount != 0 {
			t.Fatalf("expected OnDeliveryFailed=0, got %d", stats.deliveryFailedCount)
		}
	})

	t.Run("async primary failure fallback failure calls OnDeliveryFailed", func(t *testing.T) {
		stats := &statsProbe{}
		primaryErr := errors.New("primary async failed")
		fallbackErr := errors.New("fallback async failed")

		cfg := Test()
		cfg.Async.Enabled = true
		cfg.Async.Workers = 1
		cfg.Sinks = []Sink{failingSink{err: primaryErr}}
		cfg.FallbackSink = failingSink{err: fallbackErr}
		cfg.StatsHandler = stats

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "async.fallback.fail"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			t.Fatalf("emit: %v", err)
		}
		_ = l.Shutdown(context.Background())

		stats.mu.Lock()
		defer stats.mu.Unlock()
		if stats.deliveryFailedCount != 1 {
			t.Fatalf("expected OnDeliveryFailed=1, got %d", stats.deliveryFailedCount)
		}
		if len(stats.errors) < 2 {
			t.Fatalf("expected primary and fallback errors recorded, got %d", len(stats.errors))
		}
	})

	t.Run("panicking stats handler does not crash emit or async worker", func(t *testing.T) {
		cfg := Test()
		cfg.Async.Enabled = true
		cfg.Async.Workers = 1
		cfg.Sinks = []Sink{failingSink{err: errors.New("boom")}}
		cfg.FallbackSink = failingSink{err: errors.New("fallback boom")}
		cfg.StatsHandler = panickingStatsProbe{}

		l, err := New(cfg)
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := l.StartEvent(context.Background(), Params{Event: "panic.stats"})
		_ = l.Finish(ctx, "success")
		if err := l.Emit(ctx); err != nil {
			t.Fatalf("emit should not fail due to stats panic: %v", err)
		}
		_ = l.Shutdown(context.Background())
	})
}
