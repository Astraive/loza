package core

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type nopSinkWriter struct{}

func (nopSinkWriter) WriteEvent(context.Context, []byte, *Event) error { return nil }
func (nopSinkWriter) Flush(context.Context) error                      { return nil }
func (nopSinkWriter) Close(context.Context) error                      { return nil }

type failingSinkWriter struct{ err error }

func (s failingSinkWriter) WriteEvent(context.Context, []byte, *Event) error { return s.err }
func (failingSinkWriter) Flush(context.Context) error                        { return nil }
func (failingSinkWriter) Close(context.Context) error                        { return nil }

type gateSinkWriter struct {
	entered chan string
	gate    chan struct{}
	mu      sync.Mutex
	writes  []string
}

func newGateSinkWriter() *gateSinkWriter {
	return &gateSinkWriter{
		entered: make(chan string, 8),
		gate:    make(chan struct{}, 8),
	}
}

func (s *gateSinkWriter) WriteEvent(_ context.Context, encoded []byte, _ *Event) error {
	select {
	case s.entered <- string(encoded):
	default:
	}
	<-s.gate
	s.mu.Lock()
	s.writes = append(s.writes, string(encoded))
	s.mu.Unlock()
	return nil
}

func (s *gateSinkWriter) Flush(context.Context) error { return nil }
func (s *gateSinkWriter) Close(context.Context) error { return nil }

func (s *gateSinkWriter) snapshotWrites() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.writes))
	copy(out, s.writes)
	return out
}

type shutdownGateSink struct {
	entered chan struct{}
	release chan struct{}
	closes  atomic.Int64
}

func (s *shutdownGateSink) WriteEvent(context.Context, []byte, *Event) error {
	s.entered <- struct{}{}
	<-s.release
	return nil
}
func (*shutdownGateSink) Flush(context.Context) error { return nil }
func (s *shutdownGateSink) Close(context.Context) error {
	s.closes.Add(1)
	return nil
}

func TestPipelineEnqueueAfterShutdown(t *testing.T) {
	p := NewPipeline(PipelineConfig{
		QueueSize:     8,
		Workers:       1,
		FlushInterval: time.Second,
		Sinks:         []SinkWriter{nopSinkWriter{}},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	_, err := p.Enqueue(PipelineItem{Encoded: []byte(`{}`)})
	if !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("expected ErrPipelineClosed, got %v", err)
	}
}

func TestPipelineWorkerHandlesClosedQueue(t *testing.T) {
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Second,
		Sinks:         []SinkWriter{nopSinkWriter{}},
	})

	close(p.queue)
	p.stopOnce.Do(func() { close(p.done) })

	waitCh := make(chan struct{})
	go func() {
		p.workerWG.Wait()
		close(waitCh)
	}()

	select {
	case <-waitCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("worker did not exit after queue close")
	}
}

func TestP0PipelineDropOldestPreservesNewest(t *testing.T) {
	sink := newGateSinkWriter()
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Hour,
		Backpressure:  DropOldest,
		Sinks:         []SinkWriter{sink},
	})

	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("one")}); err != nil || !ok {
		t.Fatalf("enqueue one failed: ok=%v err=%v", ok, err)
	}

	select {
	case got := <-sink.entered:
		if got != "one" {
			t.Fatalf("expected first write to be one, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("worker did not start first write")
	}

	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("two")}); err != nil || !ok {
		t.Fatalf("enqueue two failed: ok=%v err=%v", ok, err)
	}
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("three")}); err != nil || !ok {
		t.Fatalf("enqueue three failed: ok=%v err=%v", ok, err)
	}

	for i := 0; i < 3; i++ {
		sink.gate <- struct{}{}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	writes := sink.snapshotWrites()
	if len(writes) != 2 {
		t.Fatalf("expected 2 writes after drop-oldest, got %v", writes)
	}
	if writes[0] != "one" || writes[1] != "three" {
		t.Fatalf("expected writes [one three], got %v", writes)
	}
}

func TestPipelineWorkerReportsWriteErrors(t *testing.T) {
	writeErr := errors.New("sink write failed")
	errCh := make(chan error, 4)
	p := NewPipeline(PipelineConfig{
		QueueSize:     2,
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{failingSinkWriter{err: writeErr}},
		OnError: func(err error) {
			errCh <- err
		},
	})

	ok, err := p.Enqueue(PipelineItem{Encoded: []byte("event")})
	if err != nil || !ok {
		t.Fatalf("enqueue failed: ok=%v err=%v", ok, err)
	}

	select {
	case got := <-errCh:
		if !errors.Is(got, writeErr) {
			t.Fatalf("expected write error, got %v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("expected worker write error callback")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
}

// TestPipelineWorkerReportsWriteErrorOnce guards against the worker notifying
// OnError a second time for an error that writeBatch already reported.
func TestPipelineWorkerReportsWriteErrorOnce(t *testing.T) {
	writeErr := errors.New("sink write failed")
	var mu sync.Mutex
	var got []error
	p := NewPipeline(PipelineConfig{
		QueueSize:     2,
		Workers:       1,
		FlushInterval: time.Hour,
		Sinks:         []SinkWriter{failingSinkWriter{err: writeErr}},
		OnError: func(err error) {
			mu.Lock()
			got = append(got, err)
			mu.Unlock()
		},
	})

	ok, err := p.Enqueue(PipelineItem{Encoded: []byte("event")})
	if err != nil || !ok {
		t.Fatalf("enqueue failed: ok=%v err=%v", ok, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("expected exactly one OnError call for the write error, got %d: %v", len(got), got)
	}
	if !errors.Is(got[0], writeErr) {
		t.Fatalf("expected write error, got %v", got[0])
	}
}

// timedFlushErrorSink returns err for the first left Flush calls and nil after.
type timedFlushErrorSink struct {
	err  error
	mu   sync.Mutex
	left int
}

func (s *timedFlushErrorSink) WriteEvent(context.Context, []byte, *Event) error { return nil }
func (s *timedFlushErrorSink) Close(context.Context) error                      { return nil }
func (s *timedFlushErrorSink) Flush(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.left > 0 {
		s.left--
		return s.err
	}
	return nil
}

// TestPipelineFlusherReportsFlushErrorOnce guards against the periodic flusher
// notifying OnError a second time for an error that flushSinks already reported.
func TestPipelineFlusherReportsFlushErrorOnce(t *testing.T) {
	flushErr := errors.New("sink flush failed")
	sink := &timedFlushErrorSink{err: flushErr, left: 1}
	errCh := make(chan error, 8)
	p := NewPipeline(PipelineConfig{
		QueueSize:     2,
		Workers:       1,
		FlushInterval: 10 * time.Millisecond,
		Sinks:         []SinkWriter{sink},
		OnError: func(err error) {
			errCh <- err
		},
	})
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = p.Shutdown(ctx)
	}()

	select {
	case got := <-errCh:
		if !errors.Is(got, flushErr) {
			t.Fatalf("expected flush error, got %v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("expected periodic flusher error callback")
	}

	// The duplicate used to fire back-to-back within the same flush cycle, so a
	// short settling window is enough to catch it without making the test flaky.
	select {
	case dup := <-errCh:
		t.Fatalf("OnError fired more than once for a single flush error: %v", dup)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestPipelineConcurrentEnqueueAndFlushDoesNotLoseDrainWakeup(t *testing.T) {
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       4,
		FlushInterval: time.Hour,
		Backpressure:  Block,
		Sinks:         []SinkWriter{nopSinkWriter{}},
	})

	for round := range 100 {
		var producers sync.WaitGroup
		for range 32 {
			producers.Add(1)
			go func() {
				defer producers.Done()
				ok, err := p.Enqueue(PipelineItem{Encoded: []byte(`{"event":"race"}`)})
				if err != nil || !ok {
					t.Errorf("enqueue failed: ok=%v err=%v", ok, err)
				}
			}()
		}
		producers.Wait()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := p.Flush(ctx); err != nil {
			cancel()
			t.Fatalf("flush round %d failed: %v (pending=%d)", round, err, p.pending.Load())
		}
		cancel()
		if pending := p.pending.Load(); pending != 0 {
			t.Fatalf("flush round %d left pending=%d", round, pending)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
}

// countingSinkWriter records every event delivered to the sink.
type countingSinkWriter struct{ writes atomic.Int64 }

func (s *countingSinkWriter) WriteEvent(context.Context, []byte, *Event) error {
	s.writes.Add(1)
	return nil
}
func (*countingSinkWriter) Flush(context.Context) error { return nil }
func (*countingSinkWriter) Close(context.Context) error { return nil }

func goroutineID() string {
	var stack [64]byte
	n := runtime.Stack(stack[:], false)
	return strings.Fields(string(stack[:n]))[1]
}

func goroutineBlockedInPipelineEnqueue(id string, stack []byte) bool {
	n := runtime.Stack(stack, true)
	prefix := "goroutine " + id + " [select"
	for _, goroutine := range strings.Split(string(stack[:n]), "\n\n") {
		if strings.HasPrefix(goroutine, prefix) && strings.Contains(goroutine, "(*Pipeline).Enqueue(") {
			return true
		}
	}
	return false
}

func TestPipelineShutdownCancelsInFlightEnqueueBeforeDraining(t *testing.T) {
	sink := newGateSinkWriter()
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Hour,
		Backpressure:  Block,
		Sinks:         []SinkWriter{sink},
	})

	var releaseGateOnce sync.Once
	releaseGate := func() {
		releaseGateOnce.Do(func() { close(sink.gate) })
	}
	var shutdownOnce sync.Once
	shutdownDone := make(chan error, 1)
	shutdownFinished := make(chan struct{})
	startShutdown := func(ctx context.Context) {
		shutdownOnce.Do(func() {
			go func() {
				shutdownDone <- p.Shutdown(ctx)
				close(shutdownFinished)
			}()
		})
	}
	var waitForPipelineOnce sync.Once
	pipelineDone := make(chan struct{})
	waitForPipeline := func() {
		waitForPipelineOnce.Do(func() {
			go func() {
				p.workerWG.Wait()
				p.flusherWG.Wait()
				close(pipelineDone)
			}()
		})
	}
	var producerExited chan struct{}
	t.Cleanup(func() {
		releaseGate()
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		startShutdown(cleanupCtx)
		select {
		case <-shutdownFinished:
		case <-time.After(2 * time.Second):
			t.Errorf("Shutdown did not return during bounded cleanup")
		}
		cancel()
		waitForPipeline()
		select {
		case <-pipelineDone:
		case <-time.After(2 * time.Second):
			t.Errorf("pipeline workers or flusher did not exit during bounded cleanup")
		}
		if producerExited != nil {
			select {
			case <-producerExited:
			case <-time.After(2 * time.Second):
				t.Errorf("enqueue producer did not exit during bounded cleanup")
			}
		}
	})

	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("blocker")}); !ok || err != nil {
		t.Fatalf("blocker enqueue failed: ok=%v err=%v", ok, err)
	}
	select {
	case got := <-sink.entered:
		if got != "blocker" {
			t.Fatalf("expected worker to start blocker, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start blocker write")
	}
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("filler")}); !ok || err != nil {
		t.Fatalf("filler enqueue failed: ok=%v err=%v", ok, err)
	}
	if len(p.queue) != cap(p.queue) {
		t.Fatalf("expected queue to be full before blocked enqueue: len=%d cap=%d", len(p.queue), cap(p.queue))
	}

	producerDone := make(chan error, 1)
	producerStarted := make(chan string, 1)
	producerExited = make(chan struct{})
	go func() {
		defer close(producerExited)
		producerStarted <- goroutineID()
		ok, err := p.Enqueue(PipelineItem{Encoded: []byte("blocked")})
		if ok {
			producerDone <- errors.New("blocked producer was unexpectedly accepted")
			return
		}
		producerDone <- err
	}()
	var producerID string
	select {
	case producerID = <-producerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("blocked producer did not start")
	}

	// Observe the producer inside Enqueue's blocking send select, not merely
	// after it reserved pending work. The worker is held in the blocker write
	// and the filler occupies the only queue slot.
	watchdog := time.NewTimer(2 * time.Second)
	defer watchdog.Stop()
	stack := make([]byte, 1<<20)
	for !goroutineBlockedInPipelineEnqueue(producerID, stack) {
		select {
		case <-watchdog.C:
			t.Fatalf("producer did not block on the full queue (pending=%d, queue=%d/%d)", p.pending.Load(), len(p.queue), cap(p.queue))
		default:
			runtime.Gosched()
		}
	}
	if got := p.pending.Load(); got != 3 {
		t.Fatalf("blocked enqueue did not reserve pending work (got %d)", got)
	}
	if len(p.queue) != cap(p.queue) {
		t.Fatalf("queue was not full when producer blocked: len=%d cap=%d", len(p.queue), cap(p.queue))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	startShutdown(ctx)
	var shutdownErr error
	select {
	case shutdownErr = <-shutdownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return before the independent watchdog")
	}
	if !errors.Is(shutdownErr, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline error, got %v", shutdownErr)
	}
	select {
	case err := <-producerDone:
		if !errors.Is(err, ErrPipelineClosed) {
			t.Fatalf("expected blocked enqueue to be canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked producer did not return after shutdown")
	}

	// Release the accepted writes, then verify they drain and both pipeline
	// goroutine groups exit before checking what reached the sink.
	releaseGate()
	waitForPipeline()
	select {
	case <-pipelineDone:
	case <-time.After(2 * time.Second):
		t.Fatal("pipeline workers or flusher did not exit after accepted work drained")
	}
	if writes := sink.snapshotWrites(); len(writes) != 2 || writes[0] != "blocker" || writes[1] != "filler" {
		t.Fatalf("expected only accepted events [blocker filler] to be written, got %v", writes)
	}
}

func TestPipelineEnqueueRacingShutdownNeverLosesAcceptedEvents(t *testing.T) {
	for round := range 200 {
		sink := &countingSinkWriter{}
		p := NewPipeline(PipelineConfig{
			QueueSize:     1,
			Workers:       1,
			FlushInterval: time.Hour,
			Backpressure:  Block,
			Sinks:         []SinkWriter{sink},
		})

		const producers = 8
		var accepted atomic.Int64
		var producersWG sync.WaitGroup
		start := make(chan struct{})
		for range producers {
			producersWG.Add(1)
			go func() {
				defer producersWG.Done()
				<-start
				ok, err := p.Enqueue(PipelineItem{Encoded: []byte(`{"race":true}`)})
				if err != nil && !errors.Is(err, ErrPipelineClosed) {
					t.Errorf("unexpected enqueue error: %v", err)
				}
				if ok && err == nil {
					accepted.Add(1)
				}
			}()
		}
		close(start)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		shutdownErr := p.Shutdown(ctx)
		cancel()
		producersWG.Wait()
		if shutdownErr != nil {
			t.Fatalf("round %d: shutdown failed: %v (pending=%d)", round, shutdownErr, p.pending.Load())
		}
		if want, got := accepted.Load(), sink.writes.Load(); got != want {
			t.Fatalf("round %d: accepted %d events but sink wrote %d", round, want, got)
		}
	}
}
func TestPipelineShutdownDeadlineWithBlockedEnqueue(t *testing.T) {
	sink := newGateSinkWriter()
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Hour,
		Backpressure:  Block,
		Sinks:         []SinkWriter{sink},
	})
	t.Cleanup(func() {
		sink.gate <- struct{}{}
		sink.gate <- struct{}{}
	})

	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("blocked-worker")}); !ok || err != nil {
		t.Fatalf("initial enqueue failed: ok=%v err=%v", ok, err)
	}
	select {
	case <-sink.entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not block in sink write")
	}
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("queued")}); !ok || err != nil {
		t.Fatalf("queue-filling enqueue failed: ok=%v err=%v", ok, err)
	}

	enqueueDone := make(chan error, 1)
	go func() {
		ok, err := p.Enqueue(PipelineItem{Encoded: []byte("blocked-enqueue")})
		if ok && err == nil {
			enqueueDone <- errors.New("blocked enqueue was unexpectedly accepted")
			return
		}
		enqueueDone <- err
	}()
	deadline := time.Now().Add(time.Second)
	for p.pending.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := p.pending.Load(); got != 3 {
		t.Fatalf("blocked enqueue did not reserve pending work (got %d)", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	err := p.Shutdown(ctx)
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Shutdown exceeded its bounded deadline: %v", elapsed)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline error, got %v", err)
	}
	select {
	case err := <-enqueueDone:
		if !errors.Is(err, ErrPipelineClosed) {
			t.Fatalf("expected blocked enqueue to be canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked enqueue did not return after Shutdown closed done")
	}
}

func TestPipelineShutdownDeadlineWithBlockedSyncFallbackWrite(t *testing.T) {
	sink := &shutdownGateSink{
		entered: make(chan struct{}, 4),
		release: make(chan struct{}, 4),
	}
	p := NewPipeline(PipelineConfig{
		QueueSize:     1,
		Workers:       1,
		FlushInterval: time.Hour,
		Backpressure:  SyncFallback,
		Sinks:         []SinkWriter{sink},
	})

	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("worker")}); !ok || err != nil {
		t.Fatalf("initial enqueue failed: ok=%v err=%v", ok, err)
	}
	select {
	case <-sink.entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start sink write")
	}
	if ok, err := p.Enqueue(PipelineItem{Encoded: []byte("queued")}); !ok || err != nil {
		t.Fatalf("queue-filling enqueue failed: ok=%v err=%v", ok, err)
	}
	directDone := make(chan error, 1)
	go func() {
		ok, err := p.Enqueue(PipelineItem{Encoded: []byte("direct")})
		if !ok && err == nil {
			err = errors.New("direct enqueue was not accepted")
		}
		directDone <- err
	}()
	select {
	case <-sink.entered:
	case <-time.After(time.Second):
		t.Fatal("direct write did not start")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	started := time.Now()
	err := p.Shutdown(ctx)
	cancel()
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("Shutdown exceeded its bounded deadline: %v", elapsed)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline error, got %v", err)
	}
	if got := sink.closes.Load(); got != 0 {
		t.Fatalf("sink closed while direct enqueue was active (closes=%d)", got)
	}

	sink.release <- struct{}{}
	sink.release <- struct{}{}
	select {
	case err := <-directDone:
		if err != nil {
			t.Fatalf("direct enqueue failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("direct enqueue did not finish")
	}
	sink.release <- struct{}{}
	retryCtx, retryCancel := context.WithTimeout(context.Background(), time.Second)
	defer retryCancel()
	if err := p.Shutdown(retryCtx); err != nil {
		t.Fatalf("retry shutdown failed: %v", err)
	}
	if got := sink.closes.Load(); got != 1 {
		t.Fatalf("expected sink to close once after retry, got %d", got)
	}
}
