package conformance_test

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/core"
)

var uuidv7Pattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

type fixedIDGen struct {
	id string
}

func (g fixedIDGen) NewID() string { return g.id }

type failingSink struct{}

func (failingSink) Name() string { return "failing" }
func (failingSink) WriteEvent(context.Context, []byte, *core.Event) error {
	return errors.New("sink write boom")
}
func (failingSink) Flush(context.Context) error { return nil }
func (failingSink) Close(context.Context) error { return nil }

type slowCloseSink struct {
	delay time.Duration
}

func (s slowCloseSink) Name() string                                          { return "slow_close" }
func (s slowCloseSink) WriteEvent(context.Context, []byte, *core.Event) error { return nil }
func (s slowCloseSink) Flush(context.Context) error                           { return nil }
func (s slowCloseSink) Close(ctx context.Context) error {
	select {
	case <-time.After(s.delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type rawCaptureSink struct {
	events [][]byte
}

func (s *rawCaptureSink) Name() string { return "raw_capture" }
func (s *rawCaptureSink) WriteEvent(_ context.Context, raw []byte, _ *core.Event) error {
	cp := make([]byte, len(raw))
	copy(cp, raw)
	s.events = append(s.events, cp)
	return nil
}
func (s *rawCaptureSink) Flush(context.Context) error { return nil }
func (s *rawCaptureSink) Close(context.Context) error { return nil }

type countingStatsHandler struct {
	emits atomic.Int64
}

func (h *countingStatsHandler) OnEmit(*core.Event) { h.emits.Add(1) }
func (h *countingStatsHandler) OnDrop(string)      {}
func (h *countingStatsHandler) OnError(error)      {}

func TestLifecycleParityUUIDv7AndCustomHook(t *testing.T) {
	sink, _ := loza.MemorySink()
	l, err := core.New(core.Test().WithSink(sink))
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() { _ = l.Shutdown(context.Background()) }()

	ids := make([]string, 32)
	seen := make(map[string]struct{}, len(ids))
	prefixes := make([]string, len(ids))
	for i := range ids {
		ctx := l.StartEvent(context.Background(), core.Params{Event: "id.check"})
		ev, ok := core.FromContext(ctx)
		if !ok {
			t.Fatal("missing event in context")
		}
		if !uuidv7Pattern.MatchString(ev.EventID) {
			t.Fatalf("event_id %q is not RFC 9562 UUIDv7", ev.EventID)
		}
		if _, dup := seen[ev.EventID]; dup {
			t.Fatalf("duplicate event_id %q", ev.EventID)
		}
		seen[ev.EventID] = struct{}{}
		ids[i] = ev.EventID
		prefixes[i] = ev.EventID[:18]
	}
	sorted := append([]string(nil), prefixes...)
	sort.Strings(sorted)
	for i := range prefixes {
		if prefixes[i] != sorted[i] {
			t.Fatalf("event_id timestamp/sequence prefixes not monotonic: %v", prefixes)
		}
	}

	cfg := core.Test().WithSink(sink)
	cfg.IDGen = fixedIDGen{id: "evt_custom_fixed"}
	customLogger, err := core.New(cfg)
	if err != nil {
		t.Fatalf("new custom id logger: %v", err)
	}
	cctx := customLogger.StartEvent(context.Background(), core.Params{Event: "id.custom"})
	cev, _ := core.FromContext(cctx)
	if cev.EventID != "evt_custom_fixed" {
		t.Fatalf("expected custom event_id, got %q", cev.EventID)
	}
}

func TestLifecycleParityZeroDurationMS(t *testing.T) {
	sink := &rawCaptureSink{}
	cfg := core.Test().WithSink(sink)
	cfg.Clock = fixedClock{now: time.Date(2026, 5, 12, 0, 0, 0, 0, time.UTC)}
	l, err := core.New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() { _ = l.Shutdown(context.Background()) }()

	ctx := l.StartEvent(context.Background(), core.Params{Event: "fast.op"})
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("emit: %v", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 emitted event, got %d", len(sink.events))
	}
	var payload map[string]any
	if err := json.Unmarshal(sink.events[0], &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	rawDur, ok := payload["duration_ms"]
	if !ok {
		t.Fatalf("expected duration_ms to be serialized for finished sub-ms event, payload=%v", payload)
	}
	if rawDur != float64(0) {
		t.Fatalf("expected duration_ms=0, got %v", rawDur)
	}
}

func TestLifecycleParityPostFinishImmutability(t *testing.T) {
	sink, _ := loza.MemorySink()
	l, err := core.New(core.Test().WithSink(sink))
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() { _ = l.Shutdown(context.Background()) }()

	ctx := l.StartEvent(context.Background(), core.Params{Event: "immutable.op"})
	ev, _ := core.FromContext(ctx)
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}

	var closedErr *core.EventClosedError
	if err := l.Enrich(ctx, core.String("after", "nope")); !errors.As(err, &closedErr) {
		t.Fatalf("expected EventClosedError on post-Finish Enrich, got %v", err)
	}
	if err := ev.Checkpoint("after"); !errors.As(err, &closedErr) {
		t.Fatalf("expected EventClosedError on post-Finish Checkpoint, got %v", err)
	}
	if _, err := ev.StartProcess("after"); !errors.As(err, &closedErr) {
		t.Fatalf("expected EventClosedError on post-Finish StartProcess, got %v", err)
	}
	if _, err := ev.StartGroup("after"); !errors.As(err, &closedErr) {
		t.Fatalf("expected EventClosedError on post-Finish StartGroup, got %v", err)
	}
	if _, err := ev.StartTimer("after"); !errors.As(err, &closedErr) {
		t.Fatalf("expected EventClosedError on post-Finish StartTimer, got %v", err)
	}

	var alreadyFinished *core.EventAlreadyFinishedError
	if err := l.Finish(ctx, "success"); !errors.As(err, &alreadyFinished) {
		t.Fatalf("expected EventAlreadyFinishedError on double Finish, got %v", err)
	}
}

func TestLifecycleParityCanonicalOutcomeValidation(t *testing.T) {
	sink, _ := loza.MemorySink()
	l, err := core.New(core.Test().WithSink(sink))
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() { _ = l.Shutdown(context.Background()) }()

	ctx := l.StartEvent(context.Background(), core.Params{Event: "outcome.check"})
	if err := l.Finish(ctx, "not_a_canonical_outcome"); err == nil {
		t.Fatal("expected non-canonical outcome to be rejected")
	}
	// Failed finish must leave event mutable so a valid finish still works.
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("expected canonical outcome to succeed after rejected finish, got %v", err)
	}
}

func TestLifecycleParityIdempotentReemitAndFailedReemit(t *testing.T) {
	sink, store := loza.MemorySink()
	stats := &countingStatsHandler{}
	cfg := core.Test().WithSink(sink)
	cfg.StatsHandler = stats
	l, err := core.New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() { _ = l.Shutdown(context.Background()) }()

	ctx := l.StartEvent(context.Background(), core.Params{Event: "reemit.ok"})
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("first emit: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("second emit should be idempotent no-op, got %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("expected 1 emitted event, got %d", store.Len())
	}
	if got := stats.emits.Load(); got != 1 {
		t.Fatalf("expected OnEmit count=1, got %d", got)
	}

	failLogger, err := core.New(core.Test().WithSink(failingSink{}))
	if err != nil {
		t.Fatalf("new failing logger: %v", err)
	}
	fctx := failLogger.StartEvent(context.Background(), core.Params{Event: "reemit.fail"})
	if err := failLogger.Finish(fctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := failLogger.Emit(fctx); err == nil {
		t.Fatal("expected first emit to fail")
	}
	var closedErr *core.EventClosedError
	if err := failLogger.Emit(fctx); !errors.As(err, &closedErr) {
		t.Fatalf("expected EventClosedError on re-emit after delivery failure, got %v", err)
	}
}

func TestLifecycleParityShutdownIdempotencyTimeoutAndGuards(t *testing.T) {
	// Sync logger
	syncSink, syncStore := loza.MemorySink()
	syncLogger, err := core.New(core.Test().WithSink(syncSink))
	if err != nil {
		t.Fatalf("new sync logger: %v", err)
	}
	if err := syncLogger.Shutdown(context.Background()); err != nil {
		t.Fatalf("first sync shutdown: %v", err)
	}
	if err := syncLogger.Shutdown(context.Background()); err != nil {
		t.Fatalf("second sync shutdown should be idempotent: %v", err)
	}
	sctx := syncLogger.StartEvent(context.Background(), core.Params{Event: "after.shutdown.sync"})
	if err := syncLogger.Finish(sctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := syncLogger.Emit(sctx); !errors.Is(err, core.ErrPipelineClosed) {
		t.Fatalf("expected ErrPipelineClosed on post-shutdown sync emit, got %v", err)
	}
	if syncStore.Len() != 0 {
		t.Fatalf("expected 0 events written after shutdown, got %d", syncStore.Len())
	}

	// Async logger
	asyncSink, _ := loza.MemorySink()
	asyncCfg := core.Test().WithSink(asyncSink)
	asyncCfg.Async.Enabled = true
	asyncLogger, err := core.New(asyncCfg)
	if err != nil {
		t.Fatalf("new async logger: %v", err)
	}
	if err := asyncLogger.Shutdown(context.Background()); err != nil {
		t.Fatalf("first async shutdown: %v", err)
	}
	if err := asyncLogger.Shutdown(context.Background()); err != nil {
		t.Fatalf("second async shutdown should be idempotent: %v", err)
	}
	actx := asyncLogger.StartEvent(context.Background(), core.Params{Event: "after.shutdown.async"})
	if err := asyncLogger.Finish(actx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := asyncLogger.Emit(actx); !errors.Is(err, core.ErrPipelineClosed) {
		t.Fatalf("expected ErrPipelineClosed on post-shutdown async emit, got %v", err)
	}

	// Bounded shutdown timeout
	slowLogger, err := core.New(core.Test().WithSink(slowCloseSink{delay: 250 * time.Millisecond}))
	if err != nil {
		t.Fatalf("new slow logger: %v", err)
	}
	timeoutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := slowLogger.Shutdown(timeoutCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on slow shutdown, got %v", err)
	}
}
