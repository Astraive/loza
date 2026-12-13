package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// SinkWriter is the minimal sink interface used by the pipeline.
// This avoids importing the root loza package from internal/core.
type SinkWriter interface {
	WriteEvent(ctx context.Context, encoded []byte, ev *Event) error
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
}

// BatchSinkWriter optionally accepts a batch of pipeline items in one call.
type BatchSinkWriter interface {
	WriteBatch(ctx context.Context, items []PipelineItem) error
}

// PipelineItem carries encoded event bytes to workers.
type PipelineItem struct {
	Encoded []byte
	Event   *Event
	Level   int // numeric value of a core severity level; used by drop policies
	IsError bool
	// Ctx is the caller context captured at emit time. It is propagated to the
	// sink write so caller cancellation reaches the async write path. A nil Ctx
	// is treated as context.Background().
	Ctx context.Context
}

// pipelineLevel preserves the public Level numeric value in the documented pipeline mapping.
func pipelineLevel(level Level) int {
	return int(level)
}

// PipelineConfig carries the settings the pipeline needs.
type PipelineConfig struct {
	QueueSize        int
	Workers          int
	FlushInterval    time.Duration
	MaxBatchBytes    int
	Backpressure     BackpressurePolicy
	Sinks            []SinkWriter
	Fallback         SinkWriter
	OnDrop           func(reason string)
	OnError          func(err error)
	OnDeliveryFailed func(ev *Event, err error)
}

// Pipeline manages the async event emission queue.
type Pipeline struct {
	// enqueueMu protects shutdown admission registration. Enqueue registers
	// before it can send; Shutdown closes done while holding the same mutex,
	// preventing new registrations while allowing blocked sends to be canceled.
	enqueueMu     sync.Mutex
	enqueueWG     sync.WaitGroup
	enqueueCount  int
	enqueueIdle   chan struct{}
	shuttingDown  bool
	cfg           PipelineConfig
	queue         chan PipelineItem
	done          chan struct{}
	stopOnce      sync.Once
	workerWG      sync.WaitGroup
	flusherWG     sync.WaitGroup // tracks the background flusher goroutine
	flushGate     chan struct{}  // context-aware serialization of sink flush calls
	sinksClosed   bool           // protected by flushGate
	sinkCloseOnce sync.Once
	sinkCloseErr  error
	pending       atomic.Int64
	drainMu       sync.Mutex
	drainCond     *sync.Cond
}

// ErrPipelineClosed is returned when enqueueing or flushing after shutdown starts.
var ErrPipelineClosed = errors.New("pipeline closed")

// NewPipeline creates and starts the async pipeline.
func NewPipeline(cfg PipelineConfig) *Pipeline {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 8192
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Second
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 4 * 1024 * 1024
	}

	p := &Pipeline{
		cfg:         cfg,
		queue:       make(chan PipelineItem, cfg.QueueSize),
		done:        make(chan struct{}),
		enqueueIdle: make(chan struct{}),
		flushGate:   make(chan struct{}, 1),
	}
	p.flushGate <- struct{}{}
	close(p.enqueueIdle)
	p.drainCond = sync.NewCond(&p.drainMu)
	p.workerWG.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go p.worker()
	}
	p.flusherWG.Add(1)
	go p.flusher()
	return p
}

// Enqueue sends an item to the async queue per the backpressure policy.
func (p *Pipeline) Enqueue(item PipelineItem) (bool, error) {
	// Register admitted sends before releasing the shutdown gate. Shutdown can
	// then close done to cancel blocked sends and wait for their cleanup.
	p.enqueueMu.Lock()
	if p.shuttingDown {
		p.enqueueMu.Unlock()
		return false, ErrPipelineClosed
	}
	p.enqueueWG.Add(1)
	if p.enqueueCount == 0 {
		p.enqueueIdle = make(chan struct{})
	}
	p.enqueueCount++
	p.enqueueMu.Unlock()
	defer p.finishEnqueue()

	select {
	case <-p.done:
		return false, ErrPipelineClosed
	default:
	}

	// Reserve pending work before publishing it. A worker must never be able to
	// finish an item before that item is visible to drain accounting.
	p.reserveItem()
	reserved := true
	defer func() {
		if reserved {
			p.finishItems(1)
		}
	}()

	// Own encoded bytes so callers can safely reuse buffers after Enqueue returns.
	if len(item.Encoded) > 0 {
		item.Encoded = append([]byte(nil), item.Encoded...)
	}

	enqueued := false
	switch p.cfg.Backpressure {
	case Block:
		select {
		case p.queue <- item:
			enqueued = true
		case <-p.done:
			return false, ErrPipelineClosed
		}

	case DropNewest:
		select {
		case p.queue <- item:
			enqueued = true
		case <-p.done:
			return false, ErrPipelineClosed
		default:
			p.notifyDrop("queue_full_drop_newest")
		}

	case DropOldest:
		select {
		case p.queue <- item:
			enqueued = true
		case <-p.done:
			return false, ErrPipelineClosed
		default:
			select {
			case <-p.done:
				return false, ErrPipelineClosed
			case <-p.queue:
				p.finishItems(1)
			default:
			}
			select {
			case p.queue <- item:
				enqueued = true
			case <-p.done:
				return false, ErrPipelineClosed
			default:
				p.notifyDrop("queue_full_drop_oldest")
			}
		}

	case DropDebug:
		if item.Level == int(LevelDebug) { // debug
			select {
			case p.queue <- item:
				enqueued = true
			case <-p.done:
				return false, ErrPipelineClosed
			default:
				p.notifyDrop("queue_full_drop_debug")
			}
		} else {
			select {
			case p.queue <- item:
				enqueued = true
			case <-p.done:
				return false, ErrPipelineClosed
			}
		}

	case DropSampled:
		if item.IsError {
			select {
			case p.queue <- item:
				enqueued = true
			case <-p.done:
				return false, ErrPipelineClosed
			}
		} else {
			select {
			case p.queue <- item:
				enqueued = true
			case <-p.done:
				return false, ErrPipelineClosed
			default:
				p.notifyDrop("queue_full_drop_sampled")
			}
		}

	case SyncFallback:
		select {
		case p.queue <- item:
			enqueued = true
		case <-p.done:
			return false, ErrPipelineClosed
		default:
			if err := p.writeDirect(item); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	if enqueued {
		reserved = false
	}
	return enqueued, nil
}
func (p *Pipeline) finishEnqueue() {
	p.enqueueMu.Lock()
	p.enqueueCount--
	if p.enqueueCount == 0 {
		close(p.enqueueIdle)
	}
	p.enqueueMu.Unlock()
	p.enqueueWG.Done()
}

func (p *Pipeline) reserveItem() {
	p.drainMu.Lock()
	p.pending.Add(1)
	p.drainMu.Unlock()
}

func (p *Pipeline) writeDirect(item PipelineItem) error {
	return p.writeBatch([]PipelineItem{item})
}

// batchContext derives the context used for a batch write from the caller
// contexts carried by its items. Cancellation of any contributing caller
// context aborts the whole batch. The returned cancel function releases the
// registered callbacks and must be called once the write is finished.
func batchContext(items []PipelineItem) (context.Context, context.CancelFunc) {
	base := context.Background()
	for _, item := range items {
		if item.Ctx != nil {
			base = item.Ctx
			break
		}
	}
	ctx, cancel := context.WithCancel(base)
	var stops []func() bool
	for _, item := range items {
		if item.Ctx == nil || item.Ctx == base {
			continue
		}
		stops = append(stops, context.AfterFunc(item.Ctx, cancel))
	}
	release := func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
	return ctx, release
}

func (p *Pipeline) writeBatch(items []PipelineItem) error {
	if len(items) == 0 {
		return nil
	}
	ctx, release := batchContext(items)
	defer release()
	if err := ctx.Err(); err != nil {
		return err
	}
	var last error
	failed := false
	delivered := len(p.cfg.Sinks) == 0
	for _, s := range p.cfg.Sinks {
		if err := writeBatchToSink(ctx, s, items); err != nil {
			failed = true
			p.notifyError(err)
			last = err
		} else {
			delivered = true
		}
	}
	if failed && p.cfg.Fallback != nil {
		if err := writeBatchToSink(ctx, p.cfg.Fallback, items); err != nil {
			p.notifyError(err)
			last = err
		} else {
			delivered = true
		}
	}
	if !delivered && last != nil {
		for _, item := range items {
			p.notifyDeliveryFailed(item.Event, last)
		}
	}
	return last
}

func writeBatchToSink(ctx context.Context, sink SinkWriter, items []PipelineItem) error {
	if len(items) == 0 {
		return nil
	}
	if batchSink, ok := sink.(BatchSinkWriter); ok {
		return batchSink.WriteBatch(ctx, items)
	}
	for _, item := range items {
		if err := sink.WriteEvent(ctx, item.Encoded, item.Event); err != nil {
			return err
		}
	}
	return nil
}

// Flush drains the queue and flushes sinks.
func (p *Pipeline) Flush(ctx context.Context) error {
	if p.isShuttingDown() {
		return ErrPipelineClosed
	}
	if err := p.waitForDrain(ctx); err != nil {
		return err
	}
	return p.flushSinks(ctx)
}

// Shutdown closes the pipeline, waits for admitted enqueues, drain and
// goroutines, then flushes and closes sinks. If the deadline expires while an
// admitted enqueue is active, it returns without touching sinks; a later call
// can finish shutdown after that enqueue exits. All errors are aggregated.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	// Stop admitting sends, then cancel sends already registered below. Unlike
	// waiting for Enqueue's send lock, this preserves the shutdown deadline.
	p.enqueueMu.Lock()
	p.shuttingDown = true
	p.stopOnce.Do(func() { close(p.done) })
	idle := p.enqueueIdle
	if p.enqueueCount == 0 {
		idle = nil
	}
	p.enqueueMu.Unlock()
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
			// Do not flush or close sinks while an admitted direct write may
			// still be using them. A later Shutdown can retry after it exits.
			select {
			case <-idle:
			default:
				return ctx.Err()
			}
		}
	}

	var errs []error
	if err := p.waitForDrain(ctx); err != nil {
		errs = append(errs, err)
	}

	waitCh := make(chan struct{})
	go func() {
		p.workerWG.Wait()
		p.flusherWG.Wait()
		close(waitCh)
	}()

	workersDone := false
	select {
	case <-ctx.Done():
		errs = append(errs, ctx.Err())
		select {
		case <-waitCh:
			workersDone = true
		default:
		}
	case <-waitCh:
		workersDone = true
	}

	if !workersDone {
		return errors.Join(errs...)
	}

	// Keep the final flush and close in one flushGate critical section. This
	// waits for active Flush calls and prevents another shutdown from flushing
	// after the sinks have been closed.
	if err := p.acquireFlushGate(ctx); err != nil {
		errs = append(errs, err)
		return errors.Join(errs...)
	}
	defer p.releaseFlushGate()
	if !p.sinksClosed {
		if err := p.flushSinksLocked(ctx); err != nil {
			errs = append(errs, err)
		}
		p.sinkCloseOnce.Do(func() { p.sinkCloseErr = p.closeSinks(ctx) })
		p.sinksClosed = true
	}
	if p.sinkCloseErr != nil {
		errs = append(errs, p.sinkCloseErr)
	}
	return errors.Join(errs...)
}

// closeSinks closes every configured sink and the fallback, aggregating errors.
func (p *Pipeline) closeSinks(ctx context.Context) error {
	var errs []error
	for _, s := range p.cfg.Sinks {
		if err := s.Close(ctx); err != nil {
			p.notifyError(err)
			errs = append(errs, err)
		}
	}
	if p.cfg.Fallback != nil {
		if err := p.cfg.Fallback.Close(ctx); err != nil {
			p.notifyError(err)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *Pipeline) worker() {
	defer p.workerWG.Done()
	defer func() {
		if r := recover(); r != nil {
			p.notifyError(fmt.Errorf("loza: pipeline worker panic: %v", r))
		}
	}()
	var carry *PipelineItem
	for {
		item, ok := p.nextItem(&carry)
		if !ok {
			return
		}
		batch := p.collectBatch(item, &carry)
		// safeWriteBatch reports each failing sink or recovered panic through OnError.
		p.safeWriteBatch(batch)
		p.finishItems(len(batch))

		select {
		case <-p.done:
			p.enqueueWG.Wait()
			for {
				item, ok := p.tryNextQueuedItem(&carry)
				if !ok {
					return
				}
				batch := p.collectBatch(item, &carry)
				p.safeWriteBatch(batch)
				p.finishItems(len(batch))
			}
		default:
		}
	}
}

func (p *Pipeline) safeWriteBatch(batch []PipelineItem) {
	defer func() {
		if r := recover(); r != nil {
			p.notifyError(fmt.Errorf("loza: pipeline worker panic: %v", r))
		}
	}()
	_ = p.writeBatch(batch)
}

func (p *Pipeline) nextItem(carry **PipelineItem) (PipelineItem, bool) {
	if carry != nil && *carry != nil {
		item := **carry
		*carry = nil
		return item, true
	}
	select {
	case item, ok := <-p.queue:
		return item, ok
	case <-p.done:
		p.enqueueWG.Wait()
		return p.tryNextQueuedItem(carry)
	}
}

func (p *Pipeline) tryNextQueuedItem(carry **PipelineItem) (PipelineItem, bool) {
	if carry != nil && *carry != nil {
		item := **carry
		*carry = nil
		return item, true
	}
	select {
	case item, ok := <-p.queue:
		return item, ok
	default:
		return PipelineItem{}, false
	}
}

func (p *Pipeline) collectBatch(first PipelineItem, carry **PipelineItem) []PipelineItem {
	batch := []PipelineItem{first}
	if p.cfg.MaxBatchBytes <= 0 {
		return batch
	}
	size := len(first.Encoded)
	for {
		next, ok := p.tryNextQueuedItem(carry)
		if !ok {
			return batch
		}
		if len(batch) > 0 && size+len(next.Encoded) > p.cfg.MaxBatchBytes {
			*carry = &next
			return batch
		}
		batch = append(batch, next)
		size += len(next.Encoded)
	}
}

func (p *Pipeline) flusher() {
	defer p.flusherWG.Done()
	t := time.NewTicker(p.cfg.FlushInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			// flushSinks reports each failing sink through OnError; do not notify again here.
			_ = p.flushSinks(context.Background())
		case <-p.done:
			return
		}
	}
}

func (p *Pipeline) isDrained() bool {
	return p.pending.Load() == 0
}

func (p *Pipeline) waitForDrain(ctx context.Context) error {
	p.drainMu.Lock()
	defer p.drainMu.Unlock()
	for !p.isDrained() {
		// Register the cancellation callback BEFORE checking ctx.Err()
		// to avoid a race where cancellation happens between the check and AfterFunc registration.
		stopBroadcast := context.AfterFunc(ctx, func() {
			p.drainMu.Lock()
			p.drainCond.Broadcast()
			p.drainMu.Unlock()
		})
		if err := ctx.Err(); err != nil {
			stopBroadcast()
			return err
		}
		p.drainCond.Wait()
		stopBroadcast()
	}
	return nil
}

func (p *Pipeline) finishItems(count int) {
	if count <= 0 {
		return
	}
	p.drainMu.Lock()
	defer p.drainMu.Unlock()
	if p.pending.Add(int64(-count)) == 0 {
		p.drainCond.Broadcast()
	}
}

func (p *Pipeline) isShuttingDown() bool {
	p.enqueueMu.Lock()
	defer p.enqueueMu.Unlock()
	return p.shuttingDown
}

func (p *Pipeline) acquireFlushGate(ctx context.Context) error {
	select {
	case <-p.flushGate:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		p.releaseFlushGate()
		return err
	}
	return nil
}

func (p *Pipeline) releaseFlushGate() {
	p.flushGate <- struct{}{}
}

func (p *Pipeline) flushSinks(ctx context.Context) error {
	if err := p.acquireFlushGate(ctx); err != nil {
		return err
	}
	defer p.releaseFlushGate()
	if p.isShuttingDown() {
		return ErrPipelineClosed
	}
	if p.sinksClosed {
		return nil
	}
	return p.flushSinksLocked(ctx)
}

func (p *Pipeline) flushSinksLocked(ctx context.Context) error {
	var errs []error
	for _, s := range p.cfg.Sinks {
		if err := s.Flush(ctx); err != nil {
			p.notifyError(err)
			errs = append(errs, err)
		}
	}
	if p.cfg.Fallback != nil {
		if err := p.cfg.Fallback.Flush(ctx); err != nil {
			p.notifyError(err)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *Pipeline) notifyDrop(reason string) {
	if p.cfg.OnDrop != nil {
		safeStatsCall(func() { p.cfg.OnDrop(reason) })
	}
}

func (p *Pipeline) notifyError(err error) {
	if err != nil && p.cfg.OnError != nil {
		safeStatsCall(func() { p.cfg.OnError(err) })
	}
}

func (p *Pipeline) notifyDeliveryFailed(ev *Event, err error) {
	if err != nil && p.cfg.OnDeliveryFailed != nil {
		safeStatsCall(func() { p.cfg.OnDeliveryFailed(ev, err) })
	}
}

func safeStatsCall(fn func()) {
	defer func() {
		_ = recover()
	}()
	fn()
}
