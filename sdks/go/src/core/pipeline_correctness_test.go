package core

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type pipelineCtxKey struct{}

// ctxCaptureSink records the context used for batch writes.
type ctxCaptureSink struct {
	seen chan context.Context
}

func (s *ctxCaptureSink) WriteEvent(context.Context, []byte, *Event) error { return nil }
func (s *ctxCaptureSink) Flush(context.Context) error                      { return nil }
func (s *ctxCaptureSink) Close(context.Context) error                      { return nil }
func (s *ctxCaptureSink) WriteBatch(ctx context.Context, _ []PipelineItem) error {
	s.seen <- ctx
	return nil
}

func TestPipelinePropagatesCallerContextToWrite(t *testing.T) {
	sink := &ctxCaptureSink{seen: make(chan context.Context, 4)}
	p := NewPipeline(PipelineConfig{
		QueueSize:     8,
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{sink},
	})

	caller := context.WithValue(context.Background(), pipelineCtxKey{}, "caller-42")
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("event"), Ctx: caller}); err != nil || !ok {
		t.Fatalf("enqueue: ok=%v err=%v", ok, err)
	}

	select {
	case got := <-sink.seen:
		if value := got.Value(pipelineCtxKey{}); value != "caller-42" {
			t.Fatalf("caller context value = %v, want caller-42", value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sink did not receive a batch write")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

// cancelBlockingSink blocks until the write context is canceled.
type cancelBlockingSink struct {
	entered chan struct{}
	once    sync.Once
}

func (s *cancelBlockingSink) WriteEvent(ctx context.Context, _ []byte, _ *Event) error {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return ctx.Err()
}
func (s *cancelBlockingSink) Flush(context.Context) error { return nil }
func (s *cancelBlockingSink) Close(context.Context) error { return nil }

func TestPipelineHonorsCallerCancellation(t *testing.T) {
	sink := &cancelBlockingSink{entered: make(chan struct{})}
	p := NewPipeline(PipelineConfig{
		QueueSize:     8,
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{sink},
	})

	caller, cancel := context.WithCancel(context.Background())
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("event"), Ctx: caller}); err != nil || !ok {
		t.Fatalf("enqueue: ok=%v err=%v", ok, err)
	}
	select {
	case <-sink.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start the write")
	}
	cancel()

	ctx, done := context.WithTimeout(context.Background(), 2*time.Second)
	defer done()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown after caller cancellation: %v", err)
	}
}

// flushConcurrencySink detects overlapping Flush calls.
type flushConcurrencySink struct {
	active    atomic.Int64
	maxActive atomic.Int64
	flushes   atomic.Int64
}

func (s *flushConcurrencySink) WriteEvent(context.Context, []byte, *Event) error { return nil }
func (s *flushConcurrencySink) Flush(context.Context) error {
	n := s.active.Add(1)
	for {
		m := s.maxActive.Load()
		if n <= m || s.maxActive.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(time.Millisecond) // widen the window for a race to be observed
	s.flushes.Add(1)
	s.active.Add(-1)
	return nil
}
func (s *flushConcurrencySink) Close(context.Context) error { return nil }

func TestPipelineSerializesFlushAndStopsFlusher(t *testing.T) {
	sink := &flushConcurrencySink{}
	p := NewPipeline(PipelineConfig{
		QueueSize:     16,
		Workers:       2,
		FlushInterval: time.Millisecond,
		Sinks:         []SinkWriter{sink},
	})

	var callers sync.WaitGroup
	for range 16 {
		callers.Add(1)
		go func() {
			defer callers.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := p.Flush(ctx); err != nil {
				t.Errorf("concurrent flush: %v", err)
			}
		}()
	}
	callers.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if got := sink.maxActive.Load(); got != 1 {
		t.Fatalf("maximum concurrent Flush calls = %d, want 1", got)
	}

	// The flusher goroutine is tracked by Shutdown and must no longer flush.
	before := sink.flushes.Load()
	time.Sleep(20 * time.Millisecond)
	if after := sink.flushes.Load(); after != before {
		t.Fatalf("flusher still running after shutdown: flushes %d -> %d", before, after)
	}
}

// closeOnErrorSink blocks a write and counts finalization calls.
type closeOnErrorSink struct {
	entered     chan struct{}
	block       chan struct{}
	closed      atomic.Int32
	flushes     atomic.Int32
	enteredOnce sync.Once
	releaseOnce sync.Once
}

func (s *closeOnErrorSink) WriteEvent(context.Context, []byte, *Event) error {
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.block
	return nil
}
func (s *closeOnErrorSink) Flush(context.Context) error {
	s.flushes.Add(1)
	return nil
}
func (s *closeOnErrorSink) Close(context.Context) error {
	s.closed.Add(1)
	return nil
}

func TestPipelineShutdownDoesNotCloseSinksWhenDrainFails(t *testing.T) {
	sink := &closeOnErrorSink{
		entered: make(chan struct{}),
		block:   make(chan struct{}),
	}
	releaseWrite := func() {
		sink.releaseOnce.Do(func() { close(sink.block) })
	}
	defer releaseWrite()

	p := NewPipeline(PipelineConfig{
		QueueSize:     4,
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{sink},
	})
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("blocked")}); err != nil || !ok {
		t.Fatalf("enqueue: ok=%v err=%v", ok, err)
	}
	select {
	case <-sink.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start the write")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	err := p.Shutdown(ctx)
	cancel()
	if err == nil {
		t.Fatal("shutdown should report the drain failure")
	}
	if got := sink.closed.Load(); got != 0 {
		t.Fatalf("sink Close calls while write is blocked = %d, want 0", got)
	}
	if got := sink.flushes.Load(); got != 0 {
		t.Fatalf("sink Flush calls while write is blocked = %d, want 0", got)
	}

	releaseWrite()
	retryCtx, retryCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer retryCancel()
	if err := p.Shutdown(retryCtx); err != nil {
		t.Fatalf("retry shutdown: %v", err)
	}
	if got := sink.flushes.Load(); got != 1 {
		t.Fatalf("sink Flush calls after retry = %d, want 1", got)
	}
	if got := sink.closed.Load(); got != 1 {
		t.Fatalf("sink Close calls after retry = %d, want 1", got)
	}
}

type directWriteAdmissionSink struct {
	workerEntered chan struct{}
	directEntered chan struct{}
	workerGate    chan struct{}
	directGate    chan struct{}
	flushes       atomic.Int32
	closeCalls    atomic.Int32
}

func (s *directWriteAdmissionSink) WriteEvent(_ context.Context, encoded []byte, _ *Event) error {
	switch string(encoded) {
	case "blocker":
		close(s.workerEntered)
		<-s.workerGate
	case "direct":
		close(s.directEntered)
		<-s.directGate
	}
	return nil
}

func (s *directWriteAdmissionSink) Flush(context.Context) error {
	s.flushes.Add(1)
	return nil
}

func (s *directWriteAdmissionSink) Close(context.Context) error {
	s.closeCalls.Add(1)
	return nil
}

func TestPipelineShutdownWaitsForAdmittedDirectWrite(t *testing.T) {
	sink := &directWriteAdmissionSink{
		workerEntered: make(chan struct{}),
		directEntered: make(chan struct{}),
		workerGate:    make(chan struct{}),
		directGate:    make(chan struct{}),
	}
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Hour,
		Backpressure:  SyncFallback,
		Sinks:         []SinkWriter{sink},
	})

	var releaseWorkerOnce, releaseDirectOnce sync.Once
	releaseWorker := func() { releaseWorkerOnce.Do(func() { close(sink.workerGate) }) }
	releaseDirect := func() { releaseDirectOnce.Do(func() { close(sink.directGate) }) }
	t.Cleanup(func() {
		releaseDirect()
		releaseWorker()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			t.Errorf("cleanup shutdown: %v", err)
		}
	})

	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("blocker")}); err != nil || !ok {
		t.Fatalf("blocker enqueue: ok=%v err=%v", ok, err)
	}
	select {
	case <-sink.workerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start blocker write")
	}
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("filler")}); err != nil || !ok {
		t.Fatalf("filler enqueue: ok=%v err=%v", ok, err)
	}

	producerDone := make(chan error, 1)
	go func() {
		ok, err := p.Enqueue(PipelineItem{Encoded: []byte("direct")})
		if err == nil && !ok {
			err = errors.New("direct fallback enqueue was rejected")
		}
		producerDone <- err
	}()
	select {
	case <-sink.directEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("SyncFallback did not start its direct write")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer cancel()
	shutdownDone := make(chan error, 1)
	shutdownStarted := time.Now()
	go func() { shutdownDone <- p.Shutdown(ctx) }()
	var shutdownErr error
	select {
	case shutdownErr = <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not respect its deadline while a direct write was active")
	}
	if !errors.Is(shutdownErr, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v, want context deadline exceeded", shutdownErr)
	}
	if elapsed := time.Since(shutdownStarted); elapsed > time.Second {
		t.Fatalf("Shutdown returned after %v, want a bounded deadline response", elapsed)
	}
	select {
	case err := <-producerDone:
		t.Fatalf("direct write ended before its gate was released: %v", err)
	default:
	}
	if got := sink.flushes.Load(); got != 0 {
		t.Fatalf("sink Flush calls before admitted write drained = %d, want 0", got)
	}
	if got := sink.closeCalls.Load(); got != 0 {
		t.Fatalf("sink Close calls before admitted write drained = %d, want 0", got)
	}

	releaseDirect()
	select {
	case err := <-producerDone:
		if err != nil {
			t.Fatalf("direct fallback enqueue: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("direct write did not finish after releasing its gate")
	}
	releaseWorker()

	retryCtx, retryCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer retryCancel()
	if err := p.Shutdown(retryCtx); err != nil {
		t.Fatalf("shutdown retry: %v", err)
	}
	if got := sink.flushes.Load(); got != 1 {
		t.Fatalf("sink Flush calls after retry = %d, want 1", got)
	}
	if got := sink.closeCalls.Load(); got != 1 {
		t.Fatalf("sink Close calls after retry = %d, want 1", got)
	}
}

type finalizationOrderingSink struct {
	firstFlushEntered chan struct{}
	releaseFirstFlush chan struct{}
	flushes           atomic.Int32
	activeFlushes     atomic.Int32
	closeDuringFlush  atomic.Int32
	closeCalls        atomic.Int32
}

func (s *finalizationOrderingSink) WriteEvent(context.Context, []byte, *Event) error {
	return nil
}

func (s *finalizationOrderingSink) Flush(context.Context) error {
	s.activeFlushes.Add(1)
	if s.flushes.Add(1) == 1 {
		close(s.firstFlushEntered)
		<-s.releaseFirstFlush
	}
	s.activeFlushes.Add(-1)
	return nil
}

func (s *finalizationOrderingSink) Close(context.Context) error {
	if s.activeFlushes.Load() != 0 {
		s.closeDuringFlush.Add(1)
	}
	s.closeCalls.Add(1)
	return nil
}

func TestPipelineShutdownSerializesFinalFlushAndClose(t *testing.T) {
	sink := &finalizationOrderingSink{
		firstFlushEntered: make(chan struct{}),
		releaseFirstFlush: make(chan struct{}),
	}
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{sink},
	})
	var releaseOnce sync.Once
	releaseFirstFlush := func() { releaseOnce.Do(func() { close(sink.releaseFirstFlush) }) }
	t.Cleanup(func() {
		releaseFirstFlush()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			t.Errorf("cleanup shutdown: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	flushDone := make(chan error, 1)
	go func() { flushDone <- p.Flush(ctx) }()
	select {
	case <-sink.firstFlushEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("public Flush did not enter the sink")
	}

	startShutdown := make(chan struct{})
	shutdownDone := make(chan error, 2)
	for range 2 {
		go func() {
			<-startShutdown
			shutdownDone <- p.Shutdown(ctx)
		}()
	}
	close(startShutdown)
	if got := sink.closeCalls.Load(); got != 0 {
		t.Fatalf("sink Close calls during active public Flush = %d, want 0", got)
	}

	releaseFirstFlush()
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("public Flush: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("public Flush did not finish after release")
	}
	for range 2 {
		select {
		case err := <-shutdownDone:
			if err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("concurrent Shutdown did not finish")
		}
	}

	if got := sink.flushes.Load(); got != 2 {
		t.Fatalf("sink Flush calls = %d, want one public and one final flush", got)
	}
	if got := sink.closeDuringFlush.Load(); got != 0 {
		t.Fatalf("sink Close overlapped %d Flush calls", got)
	}
	if got := sink.closeCalls.Load(); got != 1 {
		t.Fatalf("sink Close calls = %d, want 1", got)
	}
	if err := p.Flush(ctx); !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("Flush after shutdown error = %v, want ErrPipelineClosed", err)
	}
	if got := sink.flushes.Load(); got != 2 {
		t.Fatalf("sink Flush calls after shutdown = %d, want 2", got)
	}
}

func TestPipelineShutdownWaitingForFlushHonorsDeadline(t *testing.T) {
	sink := &finalizationOrderingSink{
		firstFlushEntered: make(chan struct{}),
		releaseFirstFlush: make(chan struct{}),
	}
	p := NewPipeline(PipelineConfig{
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{sink},
	})
	var releaseOnce sync.Once
	releaseFlush := func() { releaseOnce.Do(func() { close(sink.releaseFirstFlush) }) }
	t.Cleanup(func() {
		releaseFlush()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			t.Errorf("cleanup Shutdown: %v", err)
		}
	})

	flushCtx, cancelFlush := context.WithTimeout(context.Background(), time.Second)
	defer cancelFlush()
	flushDone := make(chan error, 1)
	go func() { flushDone <- p.Flush(flushCtx) }()
	select {
	case <-sink.firstFlushEntered:
	case <-time.After(time.Second):
		t.Fatal("public Flush did not enter sink")
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelShutdown()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- p.Shutdown(shutdownCtx) }()
	select {
	case err := <-shutdownDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown waiting for Flush = %v, want context deadline exceeded", err)
		}
	case <-time.After(time.Second):
		releaseFlush()
		t.Fatal("Shutdown did not honor its deadline waiting for Flush")
	}
	if got := sink.closeCalls.Load(); got != 0 {
		t.Fatalf("sink Close calls during public Flush = %d, want 0", got)
	}

	releaseFlush()
	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("public Flush: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("public Flush did not finish after release")
	}
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), time.Second)
	defer cancelRetry()
	if err := p.Shutdown(retryCtx); err != nil {
		t.Fatalf("Shutdown retry: %v", err)
	}
	if sink.closeCalls.Load() != 1 || sink.closeDuringFlush.Load() != 0 {
		t.Fatalf("Close calls = %d, Close/Flush overlap = %d", sink.closeCalls.Load(), sink.closeDuringFlush.Load())
	}
	flushesBefore := sink.flushes.Load()
	if err := p.Flush(context.Background()); !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("Flush after shutdown = %v, want ErrPipelineClosed", err)
	}
	if sink.flushes.Load() != flushesBefore {
		t.Fatal("Flush after Close called sink")
	}
}
