package bufferedsink

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// CloseMode controls how Coordinator.Close handles a failed final flush and
// repeated Close calls.
type CloseMode int

const (
	// CloseModeRetry stops the background loop once and attempts a final flush
	// on every Close call while buffered items remain. If the final flush fails,
	// items are restored so a subsequent Close retries them; once drained,
	// Close is a no-op returning nil.
	CloseModeRetry CloseMode = iota

	// CloseModeOnceRestore stops the background loop and attempts the final
	// flush exactly once via sync.Once, caching the result for all callers.
	// If the final flush fails, items remain restored in the buffer.
	CloseModeOnceRestore

	// CloseModeOnceDrop stops the background loop and attempts the final flush
	// exactly once via sync.Once, caching the result for all callers. If the
	// final flush fails, buffered items are explicitly dropped rather than
	// restored, and the returned error wraps the upload error with the drop
	// count.
	CloseModeOnceDrop
)

// Config configures a Coordinator.
type Config[T any] struct {
	// Name identifies the sink in error messages (for example "gcs", "s3", "loki").
	Name string
	// BatchSize triggers an immediate upload when the buffer reaches this many items.
	// Defaults to 100 when <= 0.
	BatchSize int
	// FlushInterval is the period for background ticker flushes.
	// Defaults to 5s when <= 0.
	FlushInterval time.Duration
	// FlushTimeout bounds each background ticker flush.
	// Defaults to 30s when <= 0.
	FlushTimeout time.Duration
	// CloseMode selects the Close retry/caching/drop contract.
	CloseMode CloseMode
	// ConcurrentUploads, when true, allows Add, AddBatch, and Flush calls to
	// append/drain under mu and execute Upload concurrently without serializing
	// behind uploadMu. When false (default), uploads are serialized under
	// uploadMu so concurrent writes and flushes cannot reorder records.
	ConcurrentUploads bool
	// Upload delivers a drained batch. Required.
	Upload func(context.Context, []T) error
	// OnFlushError, when set, receives errors from background periodic flushes.
	// It is invoked on the background goroutine, so it must return promptly and
	// must not call back into the sink or coordinator.
	OnFlushError func(error)
}

// Coordinator manages buffered batch state, upload serialization, atomic
// in-flight tracking, cancellable periodic flushing, and graceful shutdown
// for buffered collector sinks.
type Coordinator[T any] struct {
	name              string
	batchSize         int
	flushInterval     time.Duration
	flushTimeout      time.Duration
	closeMode         CloseMode
	concurrentUploads bool
	upload            func(context.Context, []T) error
	onFlushError      func(error)
	closedErr         error

	// Lock ordering: closeMu -> uploadMu -> mu.
	closeMu  sync.Mutex
	uploadMu sync.Mutex
	mu       sync.Mutex

	batch  []T
	closed bool

	stop        chan struct{}
	stopOnce    sync.Once
	closeOnce   sync.Once
	closeErr    error
	wg          sync.WaitGroup
	inflight    sync.WaitGroup
	flushCtx    context.Context
	cancelFlush context.CancelFunc
}

// New creates and starts a Coordinator with its background flush loop.
func New[T any](cfg Config[T]) (*Coordinator[T], error) {
	if cfg.Upload == nil {
		return nil, errors.New("bufferedsink: Upload function is required")
	}
	name := cfg.Name
	if name == "" {
		name = "sink"
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	flushInterval := cfg.FlushInterval
	if flushInterval <= 0 {
		flushInterval = 5 * time.Second
	}
	flushTimeout := cfg.FlushTimeout
	if flushTimeout <= 0 {
		flushTimeout = 30 * time.Second
	}

	flushCtx, cancelFlush := context.WithCancel(context.Background())
	c := &Coordinator[T]{
		name:              name,
		batchSize:         batchSize,
		flushInterval:     flushInterval,
		flushTimeout:      flushTimeout,
		closeMode:         cfg.CloseMode,
		concurrentUploads: cfg.ConcurrentUploads,
		upload:            cfg.Upload,
		onFlushError:      cfg.OnFlushError,
		closedErr:         fmt.Errorf("%s: sink closed", name),
		batch:             make([]T, 0, batchSize),
		stop:              make(chan struct{}),
		flushCtx:          flushCtx,
		cancelFlush:       cancelFlush,
	}
	c.wg.Add(1)
	go c.flushLoop()
	return c, nil
}

// Add appends item to the buffer and uploads the batch if BatchSize is reached.
// When ConcurrentUploads is false, the append/drain/upload/restore cycle is
// serialized under uploadMu so concurrent writes and flushes cannot interleave
// or reorder records. When ConcurrentUploads is true, only buffer mutation and
// in-flight registration hold mu while Upload runs concurrently outside locks.
func (c *Coordinator[T]) Add(ctx context.Context, item T) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if !c.concurrentUploads {
		c.uploadMu.Lock()
		defer c.uploadMu.Unlock()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.closedErr
	}
	c.batch = append(c.batch, item)
	if len(c.batch) < c.batchSize {
		c.mu.Unlock()
		return nil
	}
	batch := c.takeBatchLocked()
	c.inflight.Add(1)
	c.mu.Unlock()

	defer c.inflight.Done()
	if err := c.upload(ctx, batch); err != nil {
		c.restore(batch)
		return err
	}
	return nil
}

// AddBatch appends items to the buffer and uploads any full batches produced.
// On upload failure, the failed batch and any remaining unsent drained batches
// are restored to the buffer.
func (c *Coordinator[T]) AddBatch(ctx context.Context, items []T) error {
	if len(items) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if !c.concurrentUploads {
		c.uploadMu.Lock()
		defer c.uploadMu.Unlock()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.closedErr
	}
	var batches [][]T
	for _, item := range items {
		c.batch = append(c.batch, item)
		if len(c.batch) >= c.batchSize {
			batches = append(batches, c.takeBatchLocked())
		}
	}
	if len(batches) == 0 {
		c.mu.Unlock()
		return nil
	}
	c.inflight.Add(1)
	c.mu.Unlock()

	defer c.inflight.Done()
	for i, batch := range batches {
		if err := c.upload(ctx, batch); err != nil {
			for j := len(batches) - 1; j >= i; j-- {
				c.restore(batches[j])
			}
			return err
		}
	}
	return nil
}

// Flush drains any buffered items and uploads them synchronously.
// Checking closed, draining the batch, and registering it as in flight happen
// atomically under mu.
func (c *Coordinator[T]) Flush(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if !c.concurrentUploads {
		c.uploadMu.Lock()
		defer c.uploadMu.Unlock()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.closedErr
	}
	if len(c.batch) == 0 {
		c.mu.Unlock()
		return nil
	}
	batch := c.takeBatchLocked()
	c.inflight.Add(1)
	c.mu.Unlock()

	defer c.inflight.Done()
	if err := c.upload(ctx, batch); err != nil {
		c.restore(batch)
		return err
	}
	return nil
}

// Close stops accepting writes, cancels any in-flight periodic flush, waits
// for the background loop and all in-flight uploads to finish, and executes
// the final flush according to the configured CloseMode.
func (c *Coordinator[T]) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	if c.closeMode == CloseModeRetry {
		c.closeMu.Lock()
		defer c.closeMu.Unlock()
		c.stopLoopAndWait()
		return c.finalFlush(ctx)
	}

	c.closeOnce.Do(func() {
		c.stopLoopAndWait()
		c.closeErr = c.finalFlush(ctx)
	})
	return c.closeErr
}

// Len returns the number of items currently buffered.
func (c *Coordinator[T]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.batch)
}

// Snapshot returns a copy of the currently buffered items.
func (c *Coordinator[T]) Snapshot() []T {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.batch) == 0 {
		return nil
	}
	out := make([]T, len(c.batch))
	copy(out, c.batch)
	return out
}

func (c *Coordinator[T]) stopLoopAndWait() {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		c.cancelFlush()
		close(c.stop)
		c.wg.Wait()
		c.inflight.Wait()
	})
}

func (c *Coordinator[T]) finalFlush(ctx context.Context) error {
	c.uploadMu.Lock()
	defer c.uploadMu.Unlock()

	c.mu.Lock()
	if len(c.batch) == 0 {
		c.mu.Unlock()
		return nil
	}
	batch := c.takeBatchLocked()
	c.mu.Unlock()

	if err := c.upload(ctx, batch); err != nil {
		if c.closeMode == CloseModeOnceDrop {
			return fmt.Errorf("%s: close: dropping %d buffered entries after final flush failed: %w", c.name, len(batch), err)
		}
		c.restore(batch)
		return err
	}
	return nil
}

func (c *Coordinator[T]) flushLoop() {
	defer c.wg.Done()
	t := time.NewTicker(c.flushInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			tickCtx, cancel := context.WithTimeout(c.flushCtx, c.flushTimeout)
			err := c.Flush(tickCtx)
			cancel()
			if err != nil && c.onFlushError != nil && c.flushCtx.Err() == nil && !errors.Is(err, c.closedErr) {
				c.onFlushError(err)
			}
		case <-c.stop:
			return
		}
	}
}

func (c *Coordinator[T]) takeBatchLocked() []T {
	batch := make([]T, len(c.batch))
	copy(batch, c.batch)
	c.batch = c.batch[:0]
	return batch
}

func (c *Coordinator[T]) restore(batch []T) {
	if len(batch) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.batch) > 0 {
		restored := make([]T, 0, len(batch)+len(c.batch))
		restored = append(restored, batch...)
		restored = append(restored, c.batch...)
		c.batch = restored
	} else {
		c.batch = append(c.batch[:0], batch...)
	}
}
