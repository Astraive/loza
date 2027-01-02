package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

type conformanceRichError struct {
	msg       string
	code      string
	retriable bool
	stack     string
	cause     error
}

func (e *conformanceRichError) Error() string      { return e.msg }
func (e *conformanceRichError) Code() string       { return e.code }
func (e *conformanceRichError) Retriable() bool    { return e.retriable }
func (e *conformanceRichError) StackTrace() string { return e.stack }
func (e *conformanceRichError) Unwrap() error      { return e.cause }

type conformancePanicSampler struct{}

func (conformancePanicSampler) ShouldSample(*Event) bool {
	panic("sampler exploded")
}

type conformancePanicSink struct{}

func (conformancePanicSink) Name() string { return "panic_sink" }
func (conformancePanicSink) WriteEvent(context.Context, []byte, *Event) error {
	panic("sink exploded")
}
func (conformancePanicSink) Flush(context.Context) error { return nil }
func (conformancePanicSink) Close(context.Context) error { return nil }

type conformanceFailSink struct {
	err error
}

func (s *conformanceFailSink) Name() string { return "fail_sink" }
func (s *conformanceFailSink) WriteEvent(context.Context, []byte, *Event) error {
	return s.err
}
func (s *conformanceFailSink) Flush(context.Context) error { return nil }
func (s *conformanceFailSink) Close(context.Context) error { return nil }

type conformanceStatsCapture struct {
	mu              sync.Mutex
	errors          []error
	deliveryFailure []error
}

func (s *conformanceStatsCapture) OnEmit(*Event) {}
func (s *conformanceStatsCapture) OnDrop(string) {}
func (s *conformanceStatsCapture) OnError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errors = append(s.errors, err)
}
func (s *conformanceStatsCapture) OnDeliveryFailed(_ *Event, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliveryFailure = append(s.deliveryFailure, err)
}

func TestErrorConformance_FinishErrorCanonicalFieldsAndStackLimit(t *testing.T) {
	sink, store := MemorySink()
	cfg := Test().WithService("checkout").WithSink(sink).WithAsync(false)
	cfg.IncludeSource = true
	logger, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	oversizedStack := strings.Repeat("frame\n", 4000) // 24000 bytes > 16384
	richErr := &conformanceRichError{
		msg:       "payment gateway timeout",
		code:      "PAYMENT_TIMEOUT",
		retriable: true,
		stack:     oversizedStack,
		cause:     errors.New("dial tcp timeout"),
	}

	ctx := logger.StartEvent(context.Background(), Params{
		Service: "checkout",
		Event:   "payment.charge",
		Kind:    "event",
	})
	if err := logger.FinishError(ctx, richErr, Retryable(true)); err != nil {
		t.Fatalf("FinishError: %v", err)
	}

	// Second FinishError must fail without mutating the recorded error.
	if err := logger.FinishError(ctx, errors.New("second error")); err == nil {
		t.Fatal("expected second FinishError to return an error")
	}

	if err := logger.Emit(ctx); err != nil {
		t.Fatalf("Emit: %v", err)
	}

	if len(store.Raw()) != 1 {
		t.Fatalf("expected 1 emitted event, got %d", len(store.Raw()))
	}
	var payload map[string]any
	if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload["level"] != "error" {
		t.Fatalf("expected level=error, got %v", payload["level"])
	}
	if payload["outcome"] != "error" {
		t.Fatalf("expected outcome=error, got %v", payload["outcome"])
	}

	errObj, ok := payload["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected error object, got %T", payload["error"])
	}
	if errObj["message"] != "payment gateway timeout" {
		t.Fatalf("expected original error message preserved, got %v", errObj["message"])
	}
	if errObj["code"] != "PAYMENT_TIMEOUT" {
		t.Fatalf("expected code=PAYMENT_TIMEOUT, got %v", errObj["code"])
	}
	if errObj["retriable"] != true {
		t.Fatalf("expected canonical retriable=true, got %v", errObj["retriable"])
	}
	if _, hasLegacy := errObj["retryable"]; hasLegacy {
		t.Fatalf("did not expect legacy retryable key in error payload: %v", errObj)
	}
	if errObj["cause"] != "dial tcp timeout" {
		t.Fatalf("expected cause=dial tcp timeout, got %v", errObj["cause"])
	}
	stack, _ := errObj["stack"].(string)
	if len(stack) == 0 || len(stack) > MaxErrorStackLength {
		t.Fatalf("expected stack length in (0, %d], got %d", MaxErrorStackLength, len(stack))
	}

	if Retryable(true).Key != "error.retriable" {
		t.Fatalf("expected Retryable attr key to be error.retriable, got %q", Retryable(true).Key)
	}
}

func TestErrorConformance_SyncSinkFailurePropagates(t *testing.T) {
	stats := &conformanceStatsCapture{}
	sinkErr := errors.New("sync sink failure")
	logger, err := New(Test().
		WithService("checkout").
		WithSink(&conformanceFailSink{err: sinkErr}).
		WithStatsHandler(stats).
		WithAsync(false))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), Params{Event: "payment.charge"})
	if err := logger.Finish(ctx, "success"); err != nil {
		t.Fatalf("Finish: %v", err)
	}

	err = logger.Emit(ctx)
	if !errors.Is(err, sinkErr) {
		t.Fatalf("expected Emit to return sync sink error, got %v", err)
	}
	ev, ok := FromContext(ctx)
	if !ok || ev.State() != EventStateDeliveryFailed {
		t.Fatalf("expected EventStateDeliveryFailed, got %s", ev.State())
	}
	stats.mu.Lock()
	defer stats.mu.Unlock()
	if len(stats.deliveryFailure) != 1 {
		t.Fatalf("expected 1 OnDeliveryFailed callback, got %d", len(stats.deliveryFailure))
	}
}

func TestErrorConformance_EmitRecoversFromPanic(t *testing.T) {
	stats := &conformanceStatsCapture{}
	logger, err := New(Test().
		WithService("checkout").
		WithSampler(conformancePanicSampler{}).
		WithStatsHandler(stats).
		WithAsync(false))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), Params{Event: "panic.sampler"})
	if err := logger.Finish(ctx, "success"); err != nil {
		t.Fatalf("Finish: %v", err)
	}

	emitErr := logger.Emit(ctx)
	if emitErr == nil || !strings.Contains(emitErr.Error(), "sampler exploded") {
		t.Fatalf("expected recovered panic error, got %v", emitErr)
	}
	ev, ok := FromContext(ctx)
	if !ok || ev.State() != EventStateDeliveryFailed {
		t.Fatalf("expected EventStateDeliveryFailed after panic, got %s", ev.State())
	}
	stats.mu.Lock()
	defer stats.mu.Unlock()
	if len(stats.errors) == 0 {
		t.Fatal("expected StatsHandler.OnError to be called on Emit panic")
	}
}

func TestErrorConformance_PipelineWorkerRecoversFromPanic(t *testing.T) {
	stats := &conformanceStatsCapture{}
	logger, err := New(Test().
		WithService("checkout").
		WithSink(conformancePanicSink{}).
		WithStatsHandler(stats).
		WithAsync(true))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx := logger.StartEvent(context.Background(), Params{Event: "panic.worker"})
	if err := logger.Finish(ctx, "success"); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if err := logger.Emit(ctx); err != nil {
		t.Fatalf("async Emit enqueue: %v", err)
	}

	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := logger.Shutdown(flushCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	stats.mu.Lock()
	defer stats.mu.Unlock()
	found := false
	for _, err := range stats.errors {
		if strings.Contains(err.Error(), "sink exploded") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected StatsHandler.OnError to receive worker panic error, got %v", stats.errors)
	}
}

func TestErrorConformance_MultiByteStackTruncationAndStackToggle(t *testing.T) {
	multiByteStack := strings.Repeat("フレーム🚀\n", 4000)

	t.Run("IncludeErrorStack captures and truncates multi-byte stack on UTF-8 boundary", func(t *testing.T) {
		sink, store := MemorySink()
		cfg := Test().WithService("checkout").WithSink(sink).WithAsync(false).WithIncludeErrorStack(true)
		logger, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx := logger.StartEvent(context.Background(), Params{Event: "payment.charge"})
		if err := logger.FinishError(ctx, &conformanceRichError{
			msg:   "multibyte failure",
			stack: multiByteStack,
		}); err != nil {
			t.Fatalf("FinishError: %v", err)
		}
		if err := logger.Emit(ctx); err != nil {
			t.Fatalf("Emit: %v", err)
		}
		var payload map[string]any
		if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		errObj := payload["error"].(map[string]any)
		stack, _ := errObj["stack"].(string)
		if len(stack) == 0 || len(stack) > MaxErrorStackLength {
			t.Fatalf("expected stack byte length in (0, %d], got %d", MaxErrorStackLength, len(stack))
		}
		if !utf8.ValidString(stack) {
			t.Fatalf("truncated stack is not valid UTF-8")
		}
	})

	t.Run("IncludeErrorStack false omits stack even when IncludeSource is true", func(t *testing.T) {
		sink, store := MemorySink()
		cfg := Test().WithService("checkout").WithSink(sink).WithAsync(false)
		cfg.IncludeSource = true
		cfg = cfg.WithIncludeErrorStack(false)
		logger, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx := logger.StartEvent(context.Background(), Params{Event: "payment.charge"})
		if err := logger.FinishError(ctx, &conformanceRichError{
			msg:   "no stack please",
			stack: multiByteStack,
		}); err != nil {
			t.Fatalf("FinishError: %v", err)
		}
		if err := logger.Emit(ctx); err != nil {
			t.Fatalf("Emit: %v", err)
		}
		var payload map[string]any
		if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		errObj := payload["error"].(map[string]any)
		if _, hasStack := errObj["stack"]; hasStack {
			t.Fatalf("expected error.stack to be omitted when IncludeErrorStack is false, got %v", errObj["stack"])
		}
	})

	t.Run("IncludeSource fallback still captures stack when IncludeErrorStack is unset", func(t *testing.T) {
		sink, store := MemorySink()
		cfg := Test().WithService("checkout").WithSink(sink).WithAsync(false)
		cfg.IncludeSource = true
		logger, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx := logger.StartEvent(context.Background(), Params{Event: "payment.charge"})
		if err := logger.FinishError(ctx, &conformanceRichError{
			msg:   "fallback stack",
			stack: "line1\nline2",
		}); err != nil {
			t.Fatalf("FinishError: %v", err)
		}
		if err := logger.Emit(ctx); err != nil {
			t.Fatalf("Emit: %v", err)
		}
		var payload map[string]any
		if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		errObj := payload["error"].(map[string]any)
		if errObj["stack"] != "line1\nline2" {
			t.Fatalf("expected fallback stack preserved, got %v", errObj["stack"])
		}
	})

	t.Run("custom ErrorExtractor still truncates oversized multi-byte stacks", func(t *testing.T) {
		sink, store := MemorySink()
		cfg := Test().WithService("checkout").WithSink(sink).WithAsync(false).WithErrorExtractor(func(err error) *ErrorInfo {
			return &ErrorInfo{
				Type:      "CustomExtracted",
				Message:   err.Error(),
				Code:      "CUSTOM_CODE",
				Retriable: true,
				Stack:     multiByteStack,
			}
		})
		logger, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx := logger.StartEvent(context.Background(), Params{Event: "payment.charge"})
		if err := logger.FinishError(ctx, errors.New("custom boom")); err != nil {
			t.Fatalf("FinishError: %v", err)
		}
		if err := logger.Emit(ctx); err != nil {
			t.Fatalf("Emit: %v", err)
		}
		var payload map[string]any
		if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		errObj := payload["error"].(map[string]any)
		if errObj["type"] != "CustomExtracted" || errObj["code"] != "CUSTOM_CODE" || errObj["retriable"] != true {
			t.Fatalf("unexpected custom extracted error: %v", errObj)
		}
		stack, _ := errObj["stack"].(string)
		if len(stack) == 0 || len(stack) > MaxErrorStackLength || !utf8.ValidString(stack) {
			t.Fatalf("expected valid UTF-8 truncated stack <= %d bytes, got len=%d valid=%v", MaxErrorStackLength, len(stack), utf8.ValidString(stack))
		}
	})
}
