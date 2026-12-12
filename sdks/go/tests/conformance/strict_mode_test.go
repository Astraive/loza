package conformance_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/core"
)

type recordingStatsHandler struct {
	emits  int
	drops  []string
	errors []error
}

func (h *recordingStatsHandler) OnEmit(_ *loza.Event) { h.emits++ }
func (h *recordingStatsHandler) OnDrop(reason string) { h.drops = append(h.drops, reason) }
func (h *recordingStatsHandler) OnError(err error)    { h.errors = append(h.errors, err) }

func TestStrictModeWarnPreservesCanonicalAndDropsCollidingAttr(t *testing.T) {
	sink, store := loza.MemorySink()
	stats := &recordingStatsHandler{}
	logger, err := loza.New(
		loza.Test().
			WithService("payments").
			WithSink(sink).
			WithStatsHandler(stats).
			WithStrictMode(loza.StrictModeWarn),
	)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), loza.Params{
		Event:   "payment.processed",
		Service: "payments",
		TraceID: "trace-canonical",
	})
	_ = logger.Enrich(ctx,
		loza.String("service", "spoofed-service"),
		loza.String("trace_id", "spoofed-trace"),
		loza.String("http.method", "POST"),
		loza.String("user.id", "u-42"),
		loza.String("custom_tag", "ok"),
	)
	_ = logger.Finish(ctx, "success")
	if err := logger.Emit(ctx); err != nil {
		t.Fatalf("emit in warn mode should succeed, got: %v", err)
	}

	if got := store.Len(); got != 1 {
		t.Fatalf("expected 1 emitted event, got %d", got)
	}
	if len(stats.errors) != 0 {
		t.Fatalf("expected no stats errors in warn mode, got %v", stats.errors)
	}

	var payload map[string]any
	if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got := payload["service"]; got != "payments" {
		t.Fatalf("expected canonical service 'payments', got %#v", got)
	}
	if got := payload["trace_id"]; got != "trace-canonical" {
		t.Fatalf("expected canonical trace_id 'trace-canonical', got %#v", got)
	}
	if attrs, ok := payload["attrs"].(map[string]any); ok {
		if _, exists := attrs["service"]; exists {
			t.Fatalf("colliding service attr should be dropped, got %#v", attrs)
		}
		if _, exists := attrs["trace_id"]; exists {
			t.Fatalf("colliding trace_id attr should be dropped, got %#v", attrs)
		}
		if got := attrs["custom_tag"]; got != "ok" {
			t.Fatalf("expected custom_tag 'ok', got %#v", got)
		}
	} else {
		t.Fatalf("expected attrs map in payload, got %#v", payload["attrs"])
	}
}

func TestStrictModeEnforceRejectsCollisionAndCallsStatsHandler(t *testing.T) {
	sink, store := loza.MemorySink()
	stats := &recordingStatsHandler{}
	logger, err := loza.New(
		loza.Test().
			WithService("payments").
			WithSink(sink).
			WithStatsHandler(stats).
			WithStrictMode(loza.StrictModeEnforce),
	)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), loza.Params{
		Event:   "payment.processed",
		Service: "payments",
	})
	_ = logger.Enrich(ctx, loza.String("service", "spoofed-service"))
	_ = logger.Finish(ctx, "success")
	err = logger.Emit(ctx)
	if err == nil {
		t.Fatalf("expected duplicate field error in enforce mode")
	}
	var dupErr *loza.DuplicateFieldError
	if !errors.As(err, &dupErr) {
		t.Fatalf("expected DuplicateFieldError, got %T: %v", err, err)
	}
	if got := store.Len(); got != 0 {
		t.Fatalf("expected 0 emitted events in enforce mode, got %d", got)
	}
	if len(stats.errors) != 1 {
		t.Fatalf("expected StatsHandler.OnError called once, got %d", len(stats.errors))
	}
}

func TestStrictModeEnforceAllowsNestedCanonicalObjects(t *testing.T) {
	sink, store := loza.MemorySink()
	logger, err := loza.New(
		loza.Test().
			WithService("payments").
			WithSink(sink).
			WithStrictMode(loza.StrictModeEnforce),
	)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), loza.Params{
		Event:   "http.request",
		Service: "payments",
	})
	_ = logger.Enrich(ctx,
		loza.String("http.method", "GET"),
		loza.String("user.id", "u-123"),
		loza.String("custom_service_name", "checkout"),
	)
	_ = logger.Finish(ctx, "success")
	if err := logger.Emit(ctx); err != nil {
		t.Fatalf("nested canonical objects should be allowed in enforce mode, got: %v", err)
	}
	if got := store.Len(); got != 1 {
		t.Fatalf("expected 1 emitted event, got %d", got)
	}
}

func TestStrictModeOffProtectsCanonicalFieldsSilently(t *testing.T) {
	sink, store := loza.MemorySink()
	stats := &recordingStatsHandler{}
	logger, err := loza.New(
		loza.Test().
			WithService("payments").
			WithSink(sink).
			WithStatsHandler(stats).
			WithStrictMode(loza.StrictModeOff),
	)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), loza.Params{
		Event:   "payment.processed",
		Service: "payments",
	})
	_ = logger.Enrich(ctx, loza.String("service", "spoofed"), loza.String("custom", "val"))
	_ = logger.Finish(ctx, "success")
	if err := logger.Emit(ctx); err != nil {
		t.Fatalf("emit in off mode should succeed, got: %v", err)
	}
	if got := store.Len(); got != 1 {
		t.Fatalf("expected 1 emitted event, got %d", got)
	}
	var payload map[string]any
	if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got := payload["service"]; got != "payments" {
		t.Fatalf("canonical service must be protected even in off mode, got %#v", got)
	}
	if attrs, ok := payload["attrs"].(map[string]any); ok {
		if _, exists := attrs["service"]; exists {
			t.Fatalf("colliding attr must be dropped even in off mode, got %#v", attrs)
		}
	}
}

func TestStrictModeEnvAndLegacyAdaptersAndValidation(t *testing.T) {
	t.Run("LOZA_STRICT_MODE env var", func(t *testing.T) {
		t.Setenv("LOZA_STRICT_MODE", "enforce")
		cfg, err := core.LoadFromEnvE(core.Test().WithService("payments"))
		if err != nil {
			t.Fatalf("LoadFromEnvE: %v", err)
		}
		if cfg.EffectiveStrictMode() != core.StrictModeEnforce {
			t.Fatalf("expected enforce, got %q", cfg.EffectiveStrictMode())
		}
	})

	t.Run("invalid strictMode fails validation", func(t *testing.T) {
		_, err := loza.New(loza.Test().WithService("payments").WithStrictMode("invalid_mode"))
		if err == nil {
			t.Fatalf("expected config validation error for invalid strictMode")
		}
	})

	t.Run("invalid LOZA_DUPLICATE_POLICY fails env load and validation", func(t *testing.T) {
		t.Setenv("LOZA_DUPLICATE_POLICY", "bogus_policy")
		cfg, err := core.LoadFromEnvE(core.Test().WithService("payments"))
		if err == nil {
			t.Fatalf("expected error from LoadFromEnvE for unknown LOZA_DUPLICATE_POLICY")
		}
		if vErr := cfg.Validate(); vErr == nil {
			t.Fatalf("expected Validate() error for unknown LOZA_DUPLICATE_POLICY")
		}
	})

	t.Run("legacy strict=true maps to enforce", func(t *testing.T) {
		sink, store := loza.MemorySink()
		logger, err := loza.New(loza.Test().WithService("payments").WithSink(sink).WithStrict(true)) //nolint:staticcheck // Intentionally testing deprecated legacy adapter.
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := logger.StartEvent(context.Background(), loza.Params{Event: "legacy.strict", Service: "payments"})
		_ = logger.Enrich(ctx, loza.String("service", "override"))
		_ = logger.Finish(ctx, "success")
		if err := logger.Emit(ctx); err == nil {
			t.Fatalf("expected legacy strict=true to reject canonical collision")
		}
		if store.Len() != 0 {
			t.Fatalf("expected 0 emitted events, got %d", store.Len())
		}
	})

	t.Run("legacy duplicate_policy=error_on_duplicate maps to enforce", func(t *testing.T) {
		sink, store := loza.MemorySink()
		logger, err := loza.New(loza.Test().WithService("payments").WithSink(sink).WithDuplicatePolicy(loza.ErrorOnDuplicate)) //nolint:staticcheck // Intentionally testing deprecated legacy adapter.
		if err != nil {
			t.Fatalf("new logger: %v", err)
		}
		ctx := logger.StartEvent(context.Background(), loza.Params{Event: "legacy.policy", Service: "payments"})
		_ = logger.Enrich(ctx, loza.String("trace_id", "override"))
		_ = logger.Finish(ctx, "success")
		if err := logger.Emit(ctx); err == nil {
			t.Fatalf("expected legacy ErrorOnDuplicate to reject canonical collision")
		}
		if store.Len() != 0 {
			t.Fatalf("expected 0 emitted events, got %d", store.Len())
		}
	})
}
