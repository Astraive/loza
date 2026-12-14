package queue

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrQueueFull       = errors.New("queue is full, applying backpressure")
	ErrCircuitOpen     = errors.New("circuit breaker is open")
	ErrQueueClosed     = errors.New("queue is closed")
	ErrSinkUnavailable = errors.New("sink is currently unavailable")
)

type Event struct {
	ID        string         `json:"id"`
	Timestamp time.Time      `json:"timestamp"`
	Payload   []byte         `json:"payload"`
	Attempts  int            `json:"attempts"`
	Metadata  map[string]any `json:"metadata,omitempty"`

	// nextAttempt is the earliest time this event may be retried after a
	// failed flush. It is internal state and is deliberately not serialized.
	nextAttempt time.Time
	// enqueuedAt records when this event entered the queue in-memory buffer
	// so BatchTimeout is measured from the oldest ready event.
	enqueuedAt time.Time
}

type QueueConfig struct {
	Directory               string
	MaxSizeBytes            int64
	MaxEvents               int
	BatchSize               int
	BatchTimeout            time.Duration
	FlushInterval           time.Duration
	Sink                    Sink
	SinkName                string
	RetryEnabled            bool
	RetryMaxAttempts        int
	RetryInitialBackoff     time.Duration
	RetryMaxBackoff         time.Duration
	RetryJitter             bool
	CircuitBreakerThreshold int
	CircuitBreakerTimeout   time.Duration
	CircuitBreakerHalfOpen  bool
}

type Sink interface {
	WriteEvent(ctx context.Context, data []byte, key []byte) error
	WriteBatch(ctx context.Context, events [][]byte) error
	Flush(ctx context.Context) error
	Close(ctx context.Context) error
}

type State struct {
	Enqueued      int64 `json:"enqueued"`
	Flushed       int64 `json:"flushed"`
	Failed        int64 `json:"failed"`
	Retried       int64 `json:"retried"`
	Backpressured int64 `json:"backpressured"`
	InFlight      int64 `json:"in_flight"`
	CircuitOpen   bool  `json:"circuit_open"`
}

type Queue struct {
	cfg    QueueConfig
	events []Event
	// queueBytes accounts for buffered and in-flight accepted payloads. It is
	// guarded by mu and enforces MaxSizeBytes until delivery or permanent drop.
	queueBytes int64
	// oldestEventAt is the enqueue time of the oldest buffered event; it
	// drives the partial-batch flush deadline. Guarded by mu.
	oldestEventAt time.Time
	mu            sync.Mutex
	cond          *sync.Cond
	wakeCh        chan struct{}
	closed        bool

	inflight   map[string]Event
	inflightMu sync.Mutex

	circuitFailures int
	circuitOpenTime time.Time
	halfOpenTrial   bool
	circuitMu       sync.Mutex

	state   State
	stateMu sync.RWMutex

	stopCh    chan struct{}
	flushDone chan struct{}
	wg        sync.WaitGroup
	rng       *rand.Rand
	rngMu     sync.Mutex

	closeOnce sync.Once
	closeErr  error

	flushTimerWakeups atomic.Int64

	wal *wal
}

func NewQueue(cfg QueueConfig) (*Queue, error) {
	if cfg.Directory == "" {
		return nil, errors.New("queue directory is required")
	}
	if cfg.Sink == nil {
		return nil, errors.New("sink is required")
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.BatchTimeout <= 0 {
		cfg.BatchTimeout = 5 * time.Second
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = 10 * time.Second
	}
	if cfg.RetryMaxAttempts <= 0 {
		cfg.RetryMaxAttempts = 3
	}
	if cfg.RetryInitialBackoff <= 0 {
		cfg.RetryInitialBackoff = 100 * time.Millisecond
	}
	if cfg.RetryMaxBackoff <= 0 {
		cfg.RetryMaxBackoff = 10 * time.Second
	}
	if cfg.CircuitBreakerThreshold <= 0 {
		cfg.CircuitBreakerThreshold = 10
	}
	if cfg.CircuitBreakerTimeout <= 0 {
		cfg.CircuitBreakerTimeout = 30 * time.Second
	}

	if err := os.MkdirAll(cfg.Directory, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir queue dir: %w", err)
	}

	w, replayed, err := openWAL(cfg.Directory)
	if err != nil {
		return nil, fmt.Errorf("open queue wal: %w", err)
	}

	q := &Queue{
		cfg:       cfg,
		events:    make([]Event, 0, max(cfg.BatchSize, len(replayed))),
		inflight:  make(map[string]Event, len(replayed)),
		wakeCh:    make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
		flushDone: make(chan struct{}, 1),
		rng:       rand.New(rand.NewSource(time.Now().UnixNano())),
		wal:       w,
	}
	q.cond = sync.NewCond(&q.mu)

	if len(replayed) > 0 {
		now := time.Now()
		q.oldestEventAt = now
		for _, evt := range replayed {
			evt.enqueuedAt = now
			q.events = append(q.events, evt)
			q.queueBytes += int64(len(evt.Payload))
			q.inflight[evt.ID] = evt
		}
		q.state.InFlight = int64(len(q.inflight))
		if len(q.events) >= q.cfg.BatchSize {
			q.notifyFlush()
		}
	}

	q.wg.Add(1)
	go q.flushLoop()

	return q, nil
}

// exceedsSizeLimit reports whether buffering an event with the given payload
// size would push the queue past its MaxSizeBytes limit. A non-positive limit
// disables byte-based backpressure. Callers must hold q.mu.
func (q *Queue) exceedsSizeLimit(payloadBytes int64) bool {
	if q.cfg.MaxSizeBytes <= 0 {
		return false
	}
	// queueBytes never exceeds MaxSizeBytes (additions that would do so are
	// rejected), so this subtraction cannot underflow.
	return payloadBytes > q.cfg.MaxSizeBytes-q.queueBytes
}

func (q *Queue) Enqueue(ctx context.Context, event Event) error {
	if event.ID == "" {
		event.ID = q.generateEventID()
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return ErrQueueClosed
	}

	if q.isCircuitOpen() {
		q.stateMu.Lock()
		q.state.Backpressured++
		q.stateMu.Unlock()
		return ErrCircuitOpen
	}

	if q.cfg.MaxEvents > 0 && len(q.events) >= q.cfg.MaxEvents {
		q.releaseHalfOpenTrial()
		q.stateMu.Lock()
		q.state.Backpressured++
		q.stateMu.Unlock()
		return ErrQueueFull
	}

	payloadBytes := int64(len(event.Payload))
	if q.exceedsSizeLimit(payloadBytes) {
		q.releaseHalfOpenTrial()
		q.stateMu.Lock()
		q.state.Backpressured++
		q.stateMu.Unlock()
		return ErrQueueFull
	}

	if q.wal != nil {
		if err := q.wal.AppendEnqueue(event); err != nil {
			q.releaseHalfOpenTrial()
			return fmt.Errorf("wal enqueue: %w", err)
		}
	}

	now := time.Now()
	if len(q.events) == 0 {
		q.oldestEventAt = now
	}
	event.enqueuedAt = now
	q.events = append(q.events, event)
	q.queueBytes += payloadBytes
	q.stateMu.Lock()
	q.state.Enqueued++
	q.state.InFlight++
	q.stateMu.Unlock()

	q.inflightMu.Lock()
	q.inflight[event.ID] = event
	q.inflightMu.Unlock()

	q.notifyFlush()

	return nil
}

func (q *Queue) EnqueueBatch(ctx context.Context, events []Event) []error {
	if len(events) == 0 {
		return []error{}
	}
	q.mu.Lock()
	defer q.mu.Unlock()

	errors := make([]error, len(events))
	if q.closed {
		for i := range events {
			errors[i] = ErrQueueClosed
		}
		return errors
	}

	if q.isCircuitOpen() {
		for i := range events {
			errors[i] = ErrCircuitOpen
		}
		q.stateMu.Lock()
		q.state.Backpressured += int64(len(events))
		q.stateMu.Unlock()
		return errors
	}

	accepted := make([]Event, 0, len(events))
	acceptedIdx := make([]int, 0, len(events))
	tentativeCount := len(q.events)
	tentativeBytes := q.queueBytes

	for i, event := range events {
		if event.ID == "" {
			event.ID = q.generateEventID()
		}
		if event.Timestamp.IsZero() {
			event.Timestamp = time.Now()
		}

		if q.cfg.MaxEvents > 0 && tentativeCount >= q.cfg.MaxEvents {
			errors[i] = ErrQueueFull
			q.stateMu.Lock()
			q.state.Backpressured++
			q.stateMu.Unlock()
			continue
		}

		payloadBytes := int64(len(event.Payload))
		if q.cfg.MaxSizeBytes > 0 && payloadBytes > q.cfg.MaxSizeBytes-tentativeBytes {
			errors[i] = ErrQueueFull
			q.stateMu.Lock()
			q.state.Backpressured++
			q.stateMu.Unlock()
			continue
		}

		accepted = append(accepted, event)
		acceptedIdx = append(acceptedIdx, i)
		tentativeCount++
		tentativeBytes += payloadBytes
	}

	if len(accepted) > 0 && q.wal != nil {
		if err := q.wal.AppendEnqueueBatch(accepted); err != nil {
			walErr := fmt.Errorf("wal enqueue batch: %w", err)
			for _, idx := range acceptedIdx {
				errors[idx] = walErr
			}
			q.releaseHalfOpenTrial()
			return errors
		}
	}

	now := time.Now()
	for _, event := range accepted {
		if len(q.events) == 0 {
			q.oldestEventAt = now
		}
		event.enqueuedAt = now
		q.events = append(q.events, event)
		q.queueBytes += int64(len(event.Payload))

		q.inflightMu.Lock()
		q.inflight[event.ID] = event
		q.inflightMu.Unlock()
	}

	enqueued := len(accepted)
	q.stateMu.Lock()
	q.state.Enqueued += int64(enqueued)
	q.state.InFlight += int64(enqueued)
	q.stateMu.Unlock()
	if enqueued == 0 {
		q.releaseHalfOpenTrial()
	}

	q.notifyFlush()

	return errors
}

// releaseHalfOpenTrial returns a half-open permit when an event was rejected
// before it could be delivered to the sink.
func (q *Queue) releaseHalfOpenTrial() {
	q.circuitMu.Lock()
	q.halfOpenTrial = false
	q.circuitMu.Unlock()
}

func (q *Queue) flushLoop() {
	defer q.wg.Done()

	ticker := time.NewTicker(q.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		q.mu.Lock()
		if len(q.events) == 0 {
			q.mu.Unlock()
			select {
			case <-q.stopCh:
				q.markClosed()
				return
			case <-ticker.C:
			case <-q.wakeCh:
			}
			continue
		}

		readyCount, wait := q.nextFlushWaitLocked(time.Now())
		overBatchSize := readyCount >= q.cfg.BatchSize
		q.mu.Unlock()

		if overBatchSize {
			select {
			case <-q.stopCh:
				q.markClosed()
				return
			default:
			}
			if err := q.doFlush(); err != nil {
				log.Printf("queue flush error: %v", err)
			}
			continue
		}

		timer := time.NewTimer(wait)
		var timedFlush bool
		select {
		case <-q.stopCh:
			stopTimer(timer)
			q.markClosed()
			return
		case <-ticker.C:
			q.mu.Lock()
			hasReady := len(q.events) > 0 && q.hasReadyEvent()
			q.mu.Unlock()
			if hasReady {
				timedFlush = true
			}
		case <-q.wakeCh:
			// Queue state changed; recompute the next deadline or flush immediately.
		case <-timer.C:
			q.flushTimerWakeups.Add(1)
			timedFlush = true
		}
		stopTimer(timer)

		if timedFlush {
			if err := q.doFlush(); err != nil {
				log.Printf("queue flush error: %v", err)
			}
		}
	}
}

// nextFlushWaitLocked returns the number of currently ready events and how long
// flushLoop should wait before the next timed flush. When ready events exist,
// the wait targets the oldest ready event's BatchTimeout. When only deferred
// events exist, the wait targets the earliest retry deadline (and for partial
// batches, at least BatchTimeout from the oldest queued event). Callers must
// hold q.mu.
func (q *Queue) nextFlushWaitLocked(now time.Time) (int, time.Duration) {
	readyCount := 0
	var oldestReadyAt time.Time
	var oldestAnyAt time.Time

	for _, e := range q.events {
		enq := e.enqueuedAt
		if enq.IsZero() {
			enq = q.oldestEventAt
		}
		if !enq.IsZero() && (oldestAnyAt.IsZero() || enq.Before(oldestAnyAt)) {
			oldestAnyAt = enq
		}
		if !e.nextAttempt.After(now) {
			readyCount++
			if !enq.IsZero() && (oldestReadyAt.IsZero() || enq.Before(oldestReadyAt)) {
				oldestReadyAt = enq
			}
		}
	}

	if readyCount > 0 {
		if oldestReadyAt.IsZero() {
			return readyCount, q.cfg.BatchTimeout
		}
		wait := oldestReadyAt.Add(q.cfg.BatchTimeout).Sub(now)
		if wait < 0 {
			wait = 0
		}
		return readyCount, wait
	}

	earliest := q.earliestRetry()
	if earliest.IsZero() {
		return 0, 0
	}
	deadline := earliest
	if len(q.events) < q.cfg.BatchSize && !oldestAnyAt.IsZero() {
		if batchDeadline := oldestAnyAt.Add(q.cfg.BatchTimeout); batchDeadline.After(deadline) {
			deadline = batchDeadline
		}
	}
	wait := deadline.Sub(now)
	if wait < 0 {
		wait = 0
	}
	return 0, wait
}

// notifyFlush wakes the flush loop after an event is buffered. The wake
// channel is buffered with capacity one so notifications sent while the loop
// is busy are coalesced rather than lost.
func (q *Queue) notifyFlush() {
	if q.cond != nil {
		q.cond.Signal()
	}
	select {
	case q.wakeCh <- struct{}{}:
	default:
	}
}

func (q *Queue) markClosed() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
}

// stopTimer stops t and drains its channel if the timer already fired.
func stopTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

func (q *Queue) doFlush() error {
	q.mu.Lock()
	if len(q.events) == 0 {
		q.mu.Unlock()
		return nil
	}

	// A failed event carries a retry deadline; keep it queued but skip it
	// until its backoff has elapsed. Only ready events go into this batch.
	now := time.Now()
	events := make([]Event, 0, len(q.events))
	deferred := make([]Event, 0)
	for _, e := range q.events {
		if e.nextAttempt.After(now) {
			deferred = append(deferred, e)
		} else {
			events = append(events, e)
		}
	}
	if len(events) == 0 {
		q.mu.Unlock()
		return nil
	}
	q.events = deferred

	// Detached events remain accounted for while delivery is in flight, so
	// concurrent enqueues cannot consume capacity reserved for a possible retry.
	if len(q.events) > 0 {
		// Deferred events remain; restart their batch-timeout clock.
		q.oldestEventAt = time.Now()
	} else {
		q.oldestEventAt = time.Time{}
	}
	q.mu.Unlock()

	batch := make([][]byte, len(events))
	for i, e := range events {
		batch[i] = e.Payload
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var flushErr error
	if err := q.cfg.Sink.WriteBatch(ctx, batch); err != nil {
		flushErr = fmt.Errorf("write batch failed: %w", err)
	} else if err := q.cfg.Sink.Flush(ctx); err != nil {
		flushErr = fmt.Errorf("flush failed: %w", err)
	}

	if flushErr != nil {
		q.recordFailure()
	} else {
		q.recordSuccess()
	}

	// Collect retry events, completed WAL event IDs, and update in-flight/state bookkeeping.
	var retryEvents []Event
	var completedIDs []string

	q.inflightMu.Lock()
	q.stateMu.Lock()

	if flushErr == nil {
		completedIDs = make([]string, 0, len(events))
		for _, e := range events {
			delete(q.inflight, e.ID)
			completedIDs = append(completedIDs, e.ID)
		}
		q.state.Flushed += int64(len(events))
		q.state.InFlight -= int64(len(events))
	} else {
		if q.cfg.RetryEnabled {
			retryEvents = make([]Event, 0, len(events))
			for _, e := range events {
				e.Attempts++
				if e.Attempts < q.cfg.RetryMaxAttempts {
					// Wait out the configured exponential backoff before this
					// event is eligible for another delivery attempt.
					e.nextAttempt = time.Now().Add(q.retryBackoff(e.Attempts))
					retryEvents = append(retryEvents, e)
					// Keep retried events tracked in inflight until final delivery or drop.
					q.inflight[e.ID] = e
					q.state.Retried++
				} else {
					delete(q.inflight, e.ID)
					completedIDs = append(completedIDs, e.ID)
					q.state.InFlight--
					q.state.Failed++
				}
			}
		} else {
			completedIDs = make([]string, 0, len(events))
			for _, e := range events {
				delete(q.inflight, e.ID)
				completedIDs = append(completedIDs, e.ID)
			}
			q.state.InFlight -= int64(len(events))
			q.state.Failed += int64(len(events))
		}
	}

	q.stateMu.Unlock()
	q.inflightMu.Unlock()

	if q.wal != nil && len(completedIDs) > 0 {
		if err := q.wal.AppendComplete(completedIDs); err != nil {
			log.Printf("queue wal complete error: %v", err)
		}
	}

	// Release bytes for delivered or permanently failed events, and requeue
	// retry events without changing their existing reservation.
	q.mu.Lock()
	retryBytes := int64(0)
	for _, e := range retryEvents {
		retryBytes += int64(len(e.Payload))
	}
	for _, e := range events {
		q.queueBytes -= int64(len(e.Payload))
	}
	q.queueBytes += retryBytes
	if len(retryEvents) > 0 {
		if len(q.events) == 0 {
			q.oldestEventAt = time.Now()
		}
		q.events = append(q.events, retryEvents...)
	}
	q.mu.Unlock()
	if len(retryEvents) > 0 {
		q.notifyFlush()
	}

	return flushErr
}

// retryBackoff returns the delay before the next delivery attempt for an
// event that has just failed its attempt-th try. It doubles the configured
// initial backoff for each attempt, caps it at RetryMaxBackoff, and applies
// multiplicative jitter in the [0.8, 1.2) range when RetryJitter is enabled
// (mirroring the sibling processing processor).
func (q *Queue) retryBackoff(attempt int) time.Duration {
	backoff := q.cfg.RetryInitialBackoff
	if backoff <= 0 {
		return 0
	}
	for i := 1; i < attempt; i++ {
		if q.cfg.RetryMaxBackoff > 0 && backoff >= q.cfg.RetryMaxBackoff {
			break
		}
		backoff *= 2
	}
	if q.cfg.RetryMaxBackoff > 0 && backoff > q.cfg.RetryMaxBackoff {
		backoff = q.cfg.RetryMaxBackoff
	}
	if q.cfg.RetryJitter {
		q.rngMu.Lock()
		factor := 0.8 + 0.4*q.rng.Float64()
		q.rngMu.Unlock()
		backoff = time.Duration(float64(backoff) * factor)
	}
	return backoff
}

// hasReadyEvent reports whether any queued event has passed its retry
// deadline. The caller must hold q.mu.
func (q *Queue) hasReadyEvent() bool {
	now := time.Now()
	for _, e := range q.events {
		if !e.nextAttempt.After(now) {
			return true
		}
	}
	return false
}

// earliestRetry returns the soonest future retry deadline among queued
// events, or the zero time if there are none. The caller must hold q.mu.
func (q *Queue) earliestRetry() time.Time {
	now := time.Now()
	var earliest time.Time
	for _, e := range q.events {
		if e.nextAttempt.After(now) && (earliest.IsZero() || e.nextAttempt.Before(earliest)) {
			earliest = e.nextAttempt
		}
	}
	return earliest
}

func (q *Queue) recordFailure() {
	q.circuitMu.Lock()
	defer q.circuitMu.Unlock()

	if q.halfOpenTrial {
		// The trial request failed: reopen the circuit and restart the
		// cooldown rather than sending the sink the full stream again.
		q.halfOpenTrial = false
		q.circuitOpenTime = time.Now()
		q.circuitFailures = q.cfg.CircuitBreakerThreshold
		q.stateMu.Lock()
		q.state.CircuitOpen = true
		q.stateMu.Unlock()
		return
	}

	q.circuitFailures++
	if q.circuitFailures >= q.cfg.CircuitBreakerThreshold {
		q.circuitOpenTime = time.Now()
		q.stateMu.Lock()
		q.state.CircuitOpen = true
		q.stateMu.Unlock()
	}
}

func (q *Queue) recordSuccess() {
	q.circuitMu.Lock()
	defer q.circuitMu.Unlock()

	if q.halfOpenTrial {
		// The trial request succeeded: the sink has recovered, so close the
		// circuit and let traffic flow normally again.
		q.halfOpenTrial = false
		q.circuitOpenTime = time.Time{}
		q.circuitFailures = 0
		q.stateMu.Lock()
		q.state.CircuitOpen = false
		q.stateMu.Unlock()
		return
	}

	if q.circuitFailures > 0 {
		q.circuitFailures--
		if q.circuitFailures == 0 {
			q.stateMu.Lock()
			if q.state.CircuitOpen && time.Since(q.circuitOpenTime) > q.cfg.CircuitBreakerTimeout {
				q.state.CircuitOpen = false
			}
			q.stateMu.Unlock()
		}
	}
}

func (q *Queue) isCircuitOpen() bool {
	q.circuitMu.Lock()
	defer q.circuitMu.Unlock()

	if q.circuitOpenTime.IsZero() {
		return false
	}

	if time.Since(q.circuitOpenTime) <= q.cfg.CircuitBreakerTimeout {
		return true
	}

	// Cooldown elapsed. With half-open enabled, admit exactly one trial
	// request; everyone else stays rejected until the trial's outcome is
	// recorded by recordSuccess or recordFailure.
	if q.cfg.CircuitBreakerHalfOpen {
		if q.halfOpenTrial {
			return true
		}
		q.halfOpenTrial = true
		return false
	}

	q.circuitOpenTime = time.Time{}
	q.circuitFailures = 0
	q.stateMu.Lock()
	q.state.CircuitOpen = false
	q.stateMu.Unlock()
	return false
}

func (q *Queue) State() State {
	q.stateMu.RLock()
	defer q.stateMu.RUnlock()
	return q.state
}

func (q *Queue) Close() error {
	q.closeOnce.Do(func() {
		// Mark closed and signal shutdown while holding q.mu so concurrent
		// Enqueue/EnqueueBatch calls immediately return ErrQueueClosed and
		// flushLoop cannot park in cond.Wait() after the broadcast.
		q.mu.Lock()
		q.closed = true
		close(q.stopCh)
		if q.cond != nil {
			q.cond.Broadcast()
		}
		q.mu.Unlock()

		q.wg.Wait()

		// Final flush of any remaining buffered events
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		flushErr := q.doFlush()

		var walCloseErr error
		if q.wal != nil {
			walCloseErr = q.wal.Close()
		}

		var sinkCloseErr error
		if q.cfg.Sink != nil {
			sinkCloseErr = q.cfg.Sink.Close(ctx)
		}

		q.mu.Lock()
		pendingEvents, pendingBytes := len(q.events), q.queueBytes
		q.mu.Unlock()

		var drainErr error
		if pendingEvents > 0 {
			if flushErr != nil {
				drainErr = fmt.Errorf("incomplete queue close: %d pending events (%d bytes): %w", pendingEvents, pendingBytes, flushErr)
				flushErr = nil
			} else {
				drainErr = fmt.Errorf("incomplete queue close: %d pending events (%d bytes)", pendingEvents, pendingBytes)
			}
		}

		q.closeErr = errors.Join(drainErr, flushErr, walCloseErr, sinkCloseErr)
	})
	return q.closeErr
}

func (q *Queue) generateEventID() string {
	q.rngMu.Lock()
	id := fmt.Sprintf("%d-%s", time.Now().UnixNano(), randomString(q.rng, 16))
	q.rngMu.Unlock()
	return id
}

func randomString(rng *rand.Rand, n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rng.Intn(len(letters))]
	}
	return string(b)
}

type DiskSinkConfig struct {
	Path        string
	MaxFileSize int64
	MaxFiles    int
	EncryptKey  string
}

type DiskSink struct {
	cfg    DiskSinkConfig
	file   *os.File
	mu     sync.Mutex
	pos    int64
	closed bool

	// Unexported test hooks; default to standard os.File / os operations when nil.
	writeFn  func([]byte) (int, error)
	renameFn func(string, string) error
	openFn   func(string, int, os.FileMode) (*os.File, error)
}

func NewDiskSink(cfg DiskSinkConfig) (*DiskSink, error) {
	if cfg.Path == "" {
		return nil, errors.New("disk sink path is required")
	}
	if cfg.MaxFileSize <= 0 {
		cfg.MaxFileSize = 100 * 1024 * 1024 // 100MB
	}
	if cfg.MaxFiles <= 0 {
		cfg.MaxFiles = 10
	}

	dir := filepath.Dir(cfg.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	f, err := os.OpenFile(cfg.Path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		_ = f.Close()
		return nil, err
	}

	s := &DiskSink{cfg: cfg, file: f}
	if st, err := f.Stat(); err == nil {
		s.pos = st.Size()
	}

	return s, nil
}

func (s *DiskSink) openFile(name string, flag int, perm os.FileMode) (*os.File, error) {
	if s.openFn != nil {
		return s.openFn(name, flag, perm)
	}
	return os.OpenFile(name, flag, perm)
}

func (s *DiskSink) renameFile(oldpath, newpath string) error {
	if s.renameFn != nil {
		return s.renameFn(oldpath, newpath)
	}
	return os.Rename(oldpath, newpath)
}

func (s *DiskSink) writePayload(p []byte) (int, error) {
	if s.writeFn != nil {
		return s.writeFn(p)
	}
	return s.file.Write(p)
}

// ensureOpenLocked lazily reopens cfg.Path when s.file is nil (e.g. after a
// transient rotation failure) and restores s.pos from the file size.
func (s *DiskSink) ensureOpenLocked() error {
	if s.closed {
		return os.ErrClosed
	}
	if s.file != nil {
		return nil
	}
	f, err := s.openFile(s.cfg.Path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(s.cfg.Path)); err != nil {
		_ = f.Close()
		return err
	}
	s.file = f
	if st, err := f.Stat(); err == nil {
		s.pos = st.Size()
	} else {
		s.pos = 0
	}
	return nil
}

func (s *DiskSink) WriteEvent(ctx context.Context, data []byte, key []byte) error {
	return s.WriteBatch(ctx, [][]byte{data})
}

func (s *DiskSink) WriteBatch(ctx context.Context, events [][]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureOpenLocked(); err != nil {
		return err
	}

	if s.pos >= s.cfg.MaxFileSize {
		if err := s.rotateFile(); err != nil {
			return err
		}
	}

	var payload []byte
	var marshalErrs []error
	for _, e := range events {
		event := Event{
			Timestamp: time.Now(),
			Payload:   e,
		}
		if cfgKey := s.cfg.EncryptKey; cfgKey != "" {
			encrypted, err := encryptPayload(event.Payload, cfgKey)
			if err != nil {
				marshalErrs = append(marshalErrs, fmt.Errorf("encrypt event payload: %w", err))
				continue
			}
			event.Payload = encrypted
		}
		data, err := json.Marshal(event)
		if err != nil {
			marshalErrs = append(marshalErrs, fmt.Errorf("marshal event %s: %w", event.ID, err))
			continue
		}
		payload = append(payload, data...)
		payload = append(payload, '\n')
	}
	if len(marshalErrs) > 0 {
		return errors.Join(marshalErrs...)
	}

	startPos := s.pos
	n, err := s.writePayload(payload)
	if err != nil || n != len(payload) {
		truncErr := s.file.Truncate(startPos)
		if err == nil {
			err = io.ErrShortWrite
		}
		return errors.Join(err, truncErr)
	}
	s.pos = startPos + int64(n)

	return nil
}

func (s *DiskSink) rotateFile() error {
	filename := s.cfg.Path
	dir := filepath.Dir(filename)
	base := filepath.Base(filename)
	ext := filepath.Ext(base)
	name := base[:len(base)-len(ext)]

	// Backups are numbered .0 (newest) through .(MaxFiles-1) (oldest). Shift
	// each existing backup up by one slot before the active file is renamed to
	// .0, so older generations are retained up to MaxFiles. Iterating in
	// descending order moves a source before the next iteration can overwrite
	// it; the oldest backup is overwritten and thereby discarded.
	for i := s.cfg.MaxFiles - 2; i >= 0; i-- {
		oldPath := filepath.Join(dir, fmt.Sprintf("%s.%d%s", name, i, ext))
		newPath := filepath.Join(dir, fmt.Sprintf("%s.%d%s", name, i+1, ext))
		if err := s.renameFile(oldPath, newPath); err != nil && !os.IsNotExist(err) {
			return err
		}
	}

	currentPath := filepath.Join(dir, fmt.Sprintf("%s.0%s", name, ext))
	if s.file != nil {
		if err := s.file.Sync(); err != nil {
			return err
		}
		closeErr := s.file.Close()
		s.file = nil
		if closeErr != nil {
			return closeErr
		}
	}
	if err := s.renameFile(s.cfg.Path, currentPath); err != nil {
		f, openErr := s.openFile(s.cfg.Path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
		if openErr != nil {
			return err
		}
		s.file = f
		if st, statErr := f.Stat(); statErr == nil {
			s.pos = st.Size()
		}
		return err
	}

	f, err := s.openFile(s.cfg.Path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		_ = syncDir(dir)
		return err
	}
	s.file = f
	s.pos = 0
	if err := syncDir(dir); err != nil {
		return err
	}

	return nil
}

func (s *DiskSink) Flush(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureOpenLocked(); err != nil {
		return err
	}
	return s.file.Sync()
}

func (s *DiskSink) Close(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.file == nil {
		return nil
	}
	syncErr := s.file.Sync()
	closeErr := s.file.Close()
	s.file = nil
	dirErr := syncDir(filepath.Dir(s.cfg.Path))
	return errors.Join(syncErr, closeErr, dirErr)
}

func encryptPayload(payload []byte, key string) ([]byte, error) {
	if key == "" {
		cp := make([]byte, len(payload))
		copy(cp, payload)
		return cp, nil
	}
	derived := sha256.Sum256([]byte(key))
	block, err := aes.NewCipher(derived[:])
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(cryptorand.Reader, nonce); err != nil {
		return nil, err
	}
	sealed := gcm.Seal(nil, nonce, payload, nil)
	buf := append(nonce, sealed...)
	encoded := base64.StdEncoding.EncodeToString(buf)
	return []byte("enc:" + encoded), nil
}
