package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/atrest"
	"github.com/astraive/loza/collector/internal/sinks/internal/projection"
	"github.com/marcboeker/go-duckdb"
)

var identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// DecryptRaw decodes a raw event written with Config.EncryptRaw.
func DecryptRaw(data []byte, key string) ([]byte, error) {
	return atrest.DecryptBytes(data, key)
}

// SortedSchemaColumns returns deterministic sorted schema column names.
func SortedSchemaColumns(schema map[string]string) []string {
	return projection.SortedColumns(schema)
}

func retrySleep(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	// base/2 is zero for a 1ns backoff; rand.Int63n(0) panics and there is
	// no meaningful jitter range at that scale, so return the base directly.
	if base < 2 {
		return base
	}
	return base + time.Duration(rand.Int63n(int64(base/2)))
}

const maxWriterRetryBackoff = 5 * time.Second

type writerRetryScheduler struct {
	base    time.Duration
	max     time.Duration
	current time.Duration
	timer   *time.Timer
	active  bool
}

func newWriterRetryScheduler(base time.Duration) *writerRetryScheduler {
	if base <= 0 {
		base = 50 * time.Millisecond
	}
	maxBackoff := maxWriterRetryBackoff
	if base > maxBackoff {
		maxBackoff = base
	}
	return &writerRetryScheduler{
		base: base,
		max:  maxBackoff,
	}
}

func (r *writerRetryScheduler) schedule() {
	if !r.active {
		r.current = r.base
		r.active = true
	} else {
		next := r.current * 2
		if next <= 0 || next > r.max {
			next = r.max
		}
		r.current = next
	}
	delay := retrySleep(r.current)
	if r.timer == nil {
		r.timer = time.NewTimer(delay)
		return
	}
	r.timer.Reset(delay)
}

func (r *writerRetryScheduler) reset() {
	if r.timer != nil {
		r.timer.Stop()
	}
	r.active = false
	r.current = 0
}

func (r *writerRetryScheduler) C() <-chan time.Time {
	if !r.active || r.timer == nil {
		return nil
	}
	return r.timer.C
}

func (r *writerRetryScheduler) stop() {
	if r.timer != nil {
		r.timer.Stop()
	}
}

// Config controls DuckDB sink behavior.
type Config struct {
	// DB can be supplied by caller. If nil, New opens a DB using Driver and DSN.
	DB *sql.DB
	// Driver defaults to "duckdb" when opening a new connection.
	Driver string
	// DSN is required when DB is nil.
	DSN string

	Table     string
	Schema    map[string]string
	StoreRaw  bool
	RawColumn string
	// BatchSize controls how many events are grouped into a transaction write.
	// Zero or one preserves per-event insert behavior.
	BatchSize int
	// FlushInterval periodically flushes buffered events when batching is enabled.
	// Zero disables periodic flushing.
	FlushInterval time.Duration
	// WriterLoop enables a single-writer queue with prepared-statement reuse.
	// This is optional and disabled by default.
	WriterLoop bool
	// WriterQueueSize controls queue capacity when WriterLoop is enabled.
	// If <= 0, a default is derived from BatchSize.
	WriterQueueSize int
	// WriteTimeout bounds internal write/flush operations that don't carry a caller deadline.
	// Zero means 10s.
	WriteTimeout time.Duration
	// RetryAttempts controls retries for retryable write failures.
	// Zero means no retries.
	RetryAttempts int
	// RetryBackoff controls delay between retries for retryable failures.
	// Zero means 50ms.
	RetryBackoff time.Duration
	// UseAppender enables DuckDB's Appender API for high-performance ingest.
	// Only effective when WriterLoop is enabled.
	UseAppender bool
	// OnDrop is an optional callback invoked whenever buffered events are evicted
	// because retained rows exceed the retention cap during write failures.
	OnDrop     func(dropped int, err error)
	EncryptRaw bool
	EncryptKey string
}

type sink struct {
	db            *sql.DB
	ownsDB        bool
	table         string
	rawColumn     string
	rawColumnName string
	schema        map[string]string
	columns       []string
	projector     *projection.Projector
	rawQuery      string
	schemaQuery   string
	insertQuery   string
	storeRaw      bool
	batchSize     int
	flushEvery    time.Duration
	batchEnabled  bool

	writerLoop      bool
	useAppender     bool
	onDrop          func(dropped int, err error)
	encryptRaw      bool
	encryptKey      string
	writeTimeout    time.Duration
	retryAttempts   int
	retryBackoff    time.Duration
	writerStmt      *sql.Stmt
	appenderNumCols int
	appenderColMap  []int

	mu              sync.Mutex
	inFlight        sync.WaitGroup
	flushMu         chan struct{}
	buffer          [][]any
	maxRetained     int
	closed          bool
	lastErr         error
	lastDropErr     error
	hasErr          atomic.Bool
	workerErr       error
	droppedEvents   atomic.Int64
	closingCh       chan struct{}
	stopCh          chan struct{}
	workerDone      chan struct{}
	stopWG          sync.WaitGroup
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc

	writerCh chan []any
	flushCh  chan chan error
}

// New creates a DuckDB sink.
func New(cfg Config) (collectorevent.Sink, error) {
	if cfg.EncryptRaw && strings.TrimSpace(cfg.EncryptKey) == "" {
		return nil, errors.New("duckdb: encrypt_key must not be empty when encrypt_raw is enabled")
	}
	if cfg.Table == "" {
		cfg.Table = "loza_events"
	}
	if cfg.RawColumn == "" {
		cfg.RawColumn = "raw"
	}
	rawColumnName := strings.TrimSpace(cfg.RawColumn)
	quotedTable, err := quoteTableName(cfg.Table)
	if err != nil {
		return nil, err
	}
	if cfg.WriterLoop && cfg.UseAppender {
		// Fail fast: the Appender cannot address catalog-qualified names, and
		// silently falling back to the wrong table would corrupt data.
		if _, _, err := appenderTableRef(quotedTable); err != nil {
			return nil, err
		}
	}
	quotedRaw, err := quoteIdentifier(rawColumnName)
	if err != nil {
		return nil, fmt.Errorf("duckdb: invalid raw column: %w", err)
	}

	var schema map[string]string
	var columns []string
	var projector *projection.Projector
	var schemaQuery string
	storeRaw := false
	if len(cfg.Schema) > 0 {
		schema = make(map[string]string, len(cfg.Schema))
		for col, path := range cfg.Schema {
			col = strings.TrimSpace(col)
			if _, err := quoteIdentifier(col); err != nil {
				return nil, fmt.Errorf("duckdb: invalid schema column %q", col)
			}
			path = strings.TrimSpace(path)
			if path == "" {
				return nil, fmt.Errorf("duckdb: empty schema path for column %q", col)
			}
			if err := projection.ValidatePath(path); err != nil {
				return nil, fmt.Errorf("duckdb: invalid schema path for column %q: %w", col, err)
			}
			schema[col] = path
		}
		if cfg.StoreRaw {
			if _, exists := schema[rawColumnName]; exists {
				return nil, fmt.Errorf("duckdb: raw column %q conflicts with schema column", rawColumnName)
			}
		}
		projector, err = projection.NewProjector(schema)
		if err != nil {
			return nil, fmt.Errorf("duckdb: compile schema projector: %w", err)
		}
		columns = projector.Columns()
		storeRaw = cfg.StoreRaw
		schemaQuery = buildSchemaInsertQuery(quotedTable, columns, storeRaw, quotedRaw)
	}

	db := cfg.DB
	owns := false
	if db == nil {
		driver := cfg.Driver
		if driver == "" {
			driver = "duckdb"
		}
		if strings.TrimSpace(cfg.DSN) == "" {
			return nil, fmt.Errorf("duckdb: DSN is required when DB is nil")
		}
		db, err = sql.Open(driver, cfg.DSN)
		if err != nil {
			return nil, err
		}
		owns = true
	}

	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())

	s := &sink{
		db:              db,
		ownsDB:          owns,
		table:           quotedTable,
		rawColumn:       quotedRaw,
		rawColumnName:   rawColumnName,
		schema:          schema,
		columns:         columns,
		projector:       projector,
		rawQuery:        fmt.Sprintf("INSERT INTO %s (%s) VALUES (?)", quotedTable, quotedRaw),
		schemaQuery:     schemaQuery,
		storeRaw:        storeRaw,
		batchSize:       cfg.BatchSize,
		flushEvery:      cfg.FlushInterval,
		flushMu:         make(chan struct{}, 1),
		closingCh:       make(chan struct{}),
		stopCh:          make(chan struct{}),
		lifecycleCtx:    lifecycleCtx,
		lifecycleCancel: lifecycleCancel,
		writerLoop:      cfg.WriterLoop,
		useAppender:     cfg.UseAppender,
		onDrop:          cfg.OnDrop,
		encryptRaw:      cfg.EncryptRaw,
		encryptKey:      cfg.EncryptKey,
		writeTimeout:    cfg.WriteTimeout,
		retryAttempts:   cfg.RetryAttempts,
		retryBackoff:    cfg.RetryBackoff,
	}
	if s.writeTimeout <= 0 {
		s.writeTimeout = 10 * time.Second
	}
	if s.retryAttempts < 0 {
		s.retryAttempts = 0
	}
	if s.retryBackoff <= 0 {
		s.retryBackoff = 50 * time.Millisecond
	}
	if s.batchSize <= 0 {
		s.batchSize = 1
	}
	s.insertQuery = s.rawQuery
	if len(s.columns) > 0 {
		s.insertQuery = s.schemaQuery
	}
	s.batchEnabled = s.batchSize > 1 || s.flushEvery > 0 || s.writerLoop
	maxRetained := s.batchSize * 8
	if cfg.WriterQueueSize > maxRetained {
		maxRetained = cfg.WriterQueueSize
	}
	if maxRetained < 1024 {
		maxRetained = 1024
	}
	s.maxRetained = maxRetained
	if s.writerLoop && s.useAppender {
		ctx, cancel := context.WithTimeout(context.Background(), s.writeTimeout)
		err := s.resolveAppenderMapping(ctx)
		cancel()
		if err != nil {
			lifecycleCancel()
			if s.ownsDB && s.db != nil {
				_ = s.db.Close()
			}
			return nil, err
		}
	}
	if s.writerLoop {
		queueSize := cfg.WriterQueueSize
		if queueSize <= 0 {
			queueSize = s.batchSize * 8
			if queueSize < 1024 {
				queueSize = 1024
			}
		}
		s.writerCh = make(chan []any, queueSize)
		s.flushCh = make(chan chan error)
		s.workerDone = make(chan struct{})
		s.stopWG.Add(1)
		go s.writerWorker()
	} else if s.batchEnabled && s.flushEvery > 0 {
		s.stopWG.Add(1)
		go s.periodicFlush()
	}
	return s, nil
}

func (s *sink) Name() string { return "duckdb" }

// DroppedEvents returns the total number of buffered events evicted after
// exceeding the retention cap during write failures.
func (s *sink) DroppedEvents() int64 {
	return s.droppedEvents.Load()
}

func (s *sink) acquireFlush(ctx context.Context, closing bool) error {
	if closing || s.closingCh == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case s.flushMu <- struct{}{}:
			return nil
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.closingCh:
		return errors.New("duckdb sink closed")
	case s.flushMu <- struct{}{}:
		return nil
	}
}

func (s *sink) releaseFlush() {
	<-s.flushMu
}

func (s *sink) setWorkerErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	s.workerErr = err
	s.lastErr = err
	s.hasErr.Store(true)
	s.mu.Unlock()
}

func (s *sink) setFlushErr(flushErr, dropErr error) {
	if flushErr == nil && dropErr == nil {
		return
	}
	s.mu.Lock()
	if flushErr != nil {
		s.lastErr = flushErr
	}
	if dropErr != nil {
		s.lastDropErr = dropErr
	}
	s.hasErr.Store(true)
	s.mu.Unlock()
}

func (s *sink) setPoisonDropErr(dropErr error) {
	s.mu.Lock()
	s.lastErr = nil
	if dropErr != nil {
		if s.lastDropErr != nil {
			s.lastDropErr = errors.Join(s.lastDropErr, dropErr)
		} else {
			s.lastDropErr = dropErr
		}
	}
	// Do not block new WriteEvent calls when no retained rows remain pending
	// retry (unless the worker itself exited with an error).
	s.hasErr.Store(s.workerErr != nil)
	s.mu.Unlock()
}

func (s *sink) getLastDropErr() error {
	s.mu.Lock()
	err := s.lastDropErr
	s.mu.Unlock()
	return err
}

func (s *sink) clearFlushErr() {
	s.mu.Lock()
	s.lastErr = nil
	s.lastDropErr = nil
	s.hasErr.Store(s.workerErr != nil)
	s.mu.Unlock()
}

func (s *sink) stickyErrLocked() error {
	if s.lastErr != nil && s.lastDropErr != nil {
		return errors.Join(s.lastErr, s.lastDropErr)
	}
	if s.lastErr != nil {
		return s.lastErr
	}
	return s.lastDropErr
}

func (s *sink) recordDrop(dropped int, cause error) error {
	if dropped <= 0 {
		return nil
	}
	s.droppedEvents.Add(int64(dropped))
	var dropErr error
	if cause != nil {
		dropErr = fmt.Errorf("duckdb: dropped %d buffered events after retention limit exceeded: %w", dropped, cause)
	} else {
		dropErr = fmt.Errorf("duckdb: dropped %d buffered events after retention limit exceeded", dropped)
	}
	if s.onDrop != nil {
		s.onDrop(dropped, dropErr)
	}
	return dropErr
}

func (s *sink) getWorkerErr() error {
	s.mu.Lock()
	err := s.workerErr
	if err == nil {
		err = s.stickyErrLocked()
	}
	closed := s.closed
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if closed {
		return errors.New("duckdb sink closed")
	}
	return errors.New("duckdb writer worker exited")
}

func (s *sink) restoreBatch(batch [][]any, cause error) error {
	if len(batch) == 0 {
		return nil
	}
	s.mu.Lock()
	combined := make([][]any, 0, len(batch)+len(s.buffer))
	combined = append(combined, batch...)
	combined = append(combined, s.buffer...)
	trimmed, dropped := capRetained(combined, s.maxRetained)
	s.buffer = trimmed
	s.mu.Unlock()

	return s.recordDrop(dropped, cause)
}

func capRetained(rows [][]any, max int) ([][]any, int) {
	if max <= 0 || len(rows) <= max {
		return rows, 0
	}
	drop := len(rows) - max
	trimmed := make([][]any, max)
	copy(trimmed, rows[drop:])
	return trimmed, drop
}

func (s *sink) WriteEvent(ctx context.Context, encoded []byte, _ *collectorevent.Event) error {
	args, err := s.buildArgs(encoded)
	if err != nil {
		return err
	}

	if s.writerLoop {
		s.mu.Lock()
		if s.closed {
			err := s.workerErr
			s.mu.Unlock()
			if err != nil {
				return err
			}
			return errors.New("duckdb sink closed")
		}
		if s.workerErr != nil {
			err := s.workerErr
			s.mu.Unlock()
			return err
		}
		if s.lastErr != nil {
			pendingErr := s.stickyErrLocked()
			s.mu.Unlock()
			return pendingErr
		}
		s.inFlight.Add(1)
		s.mu.Unlock()
		defer s.inFlight.Done()

		select {
		case <-s.workerDone:
			return s.getWorkerErr()
		case <-s.closingCh:
			return s.getWorkerErr()
		default:
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.workerDone:
			return s.getWorkerErr()
		case <-s.closingCh:
			return s.getWorkerErr()
		case <-s.stopCh:
			return s.getWorkerErr()
		case s.writerCh <- args:
			return nil
		}
	}

	if !s.batchEnabled {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return errors.New("duckdb sink closed")
		}
		s.inFlight.Add(1)
		s.mu.Unlock()
		defer s.inFlight.Done()
		return s.execDirect(ctx, args)
	}

	var batch [][]any
	var pendingErr error
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("duckdb sink closed")
	}
	s.inFlight.Add(1)
	pendingErr = s.stickyErrLocked()
	s.buffer = append(s.buffer, args)
	if len(s.buffer) >= s.batchSize {
		batch = s.buffer
		s.buffer = nil
	}
	s.mu.Unlock()
	defer s.inFlight.Done()

	// Always persist a detached full batch, even when an earlier background
	// error is pending. Returning before execBatch would silently drop those
	// events. Surface both the pending and the write error.
	if len(batch) == 0 {
		return pendingErr
	}
	if err := s.acquireFlush(ctx, true); err != nil {
		// The batch was already detached from s.buffer. Restore it so the
		// events are not silently lost when the flush lock cannot be acquired
		// (for example, ctx canceled while waiting on flushMu). Keep the batch
		// ahead of any events buffered concurrently to preserve their order.
		dropErr := s.restoreBatch(batch, err)
		if dropErr != nil {
			s.setFlushErr(nil, dropErr)
		}
		return errors.Join(pendingErr, err, dropErr)
	}
	defer s.releaseFlush()
	if err := s.execBatch(ctx, batch); err != nil {
		dropErr := s.restoreBatch(batch, err)
		if dropErr != nil {
			s.setFlushErr(nil, dropErr)
		}
		return errors.Join(pendingErr, err, dropErr)
	}
	s.clearFlushErr()
	return pendingErr
}

func (s *sink) Flush(ctx context.Context) error {
	if s.writerLoop {
		s.mu.Lock()
		if s.workerErr != nil {
			err := s.workerErr
			s.mu.Unlock()
			return err
		}
		if s.closed {
			pendingErr := s.stickyErrLocked()
			s.mu.Unlock()
			return pendingErr
		}
		s.inFlight.Add(1)
		s.mu.Unlock()
		defer s.inFlight.Done()

		select {
		case <-s.workerDone:
			return s.getWorkerErr()
		case <-s.closingCh:
			return s.getWorkerErr()
		default:
		}

		ack := make(chan error, 1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.workerDone:
			return s.getWorkerErr()
		case <-s.closingCh:
			return s.getWorkerErr()
		case <-s.stopCh:
			return s.getWorkerErr()
		case s.flushCh <- ack:
		}

		select {
		case err := <-ack:
			return err
		default:
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-ack:
			return err
		case <-s.closingCh:
			select {
			case err := <-ack:
				return err
			default:
				return s.getWorkerErr()
			}
		case <-s.workerDone:
			select {
			case err := <-ack:
				return err
			default:
				return s.getWorkerErr()
			}
		}
	}

	s.mu.Lock()
	if s.closed {
		pendingErr := s.stickyErrLocked()
		s.mu.Unlock()
		return pendingErr
	}
	s.inFlight.Add(1)
	s.mu.Unlock()
	defer s.inFlight.Done()

	return s.flushSync(ctx, false)
}

func (s *sink) flushSync(ctx context.Context, closing bool) error {
	pendingErr, writeErr := s.flushSyncInternal(ctx, closing)
	return errors.Join(pendingErr, writeErr)
}

func (s *sink) flushSyncInternal(ctx context.Context, closing bool) (pendingErr, writeErr error) {
	if err := s.acquireFlush(ctx, closing); err != nil {
		return nil, err
	}
	defer s.releaseFlush()

	s.mu.Lock()
	batch := s.buffer
	s.buffer = nil
	pendingErr = s.stickyErrLocked()
	s.mu.Unlock()

	// Always persist the detached batch, even when an earlier background error
	// is pending. Returning before execBatch would silently drop the buffered
	// events, including on Close. Surface both the pending and write errors.
	if len(batch) > 0 {
		if err := s.execBatch(ctx, batch); err != nil {
			var dropErr error
			if !closing {
				dropErr = s.restoreBatch(batch, err)
			}
			if dropErr != nil {
				s.setFlushErr(nil, dropErr)
			}
			return pendingErr, errors.Join(err, dropErr)
		}
	}
	s.clearFlushErr()
	return pendingErr, nil
}

func (s *sink) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.closed {
		workerErr := s.workerErr
		s.mu.Unlock()
		return workerErr
	}
	s.closed = true
	if s.closingCh != nil {
		close(s.closingCh)
	}
	s.mu.Unlock()

	// Phase 1: Wait for in-flight WriteEvent/Flush callers to finish before
	// closing stopCh so no acknowledged event can be orphaned in writerCh.
	inFlightDone := make(chan struct{})
	go func() {
		s.inFlight.Wait()
		close(inFlightDone)
	}()

	var (
		timedOut    bool
		closeCtxErr error
	)
	select {
	case <-inFlightDone:
	default:
		select {
		case <-inFlightDone:
		case <-ctx.Done():
			timedOut = true
			closeCtxErr = ctx.Err()
			s.lifecycleCancel()
		}
	}

	// Phase 2: Signal background workers to drain and exit.
	close(s.stopCh)

	waitDone := make(chan struct{})
	go func() {
		s.stopWG.Wait()
		close(waitDone)
	}()

	if !timedOut {
		select {
		case <-waitDone:
			s.lifecycleCancel()
		default:
			select {
			case <-waitDone:
				s.lifecycleCancel()
			case <-ctx.Done():
				timedOut = true
				closeCtxErr = ctx.Err()
				s.lifecycleCancel()
			}
		}
	}

	var last error
	if s.writerLoop {
		s.mu.Lock()
		workerErr := s.workerErr
		pendingErr := s.stickyErrLocked()
		s.lastErr = nil
		s.lastDropErr = nil
		s.hasErr.Store(workerErr != nil)
		s.mu.Unlock()
		if workerErr != nil && pendingErr == workerErr {
			last = workerErr
		} else {
			last = errors.Join(workerErr, pendingErr)
		}
		last = errors.Join(closeCtxErr, last)
	} else if timedOut {
		s.mu.Lock()
		pendingErr := s.stickyErrLocked()
		s.lastErr = nil
		s.lastDropErr = nil
		s.hasErr.Store(false)
		s.mu.Unlock()
		last = errors.Join(closeCtxErr, pendingErr)
	} else {
		if err := s.flushSync(ctx, true); err != nil {
			last = err
		}
	}
	if s.ownsDB && s.db != nil {
		if timedOut {
			// Do not close s.db while timed-out in-flight callers or background
			// workers are still using it; defer closure until both finish.
			go func() {
				<-inFlightDone
				<-waitDone
				_ = s.db.Close()
			}()
		} else if err := s.db.Close(); err != nil {
			last = errors.Join(last, err)
		}
	}
	return last
}

func (s *sink) periodicFlush() {
	defer s.stopWG.Done()
	t := time.NewTicker(s.flushEvery)
	defer t.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(s.lifecycleCtx, s.writeTimeout)
			_, writeErr := s.flushSyncInternal(ctx, false)
			cancel()
			if writeErr != nil && s.lifecycleCtx.Err() == nil {
				s.setFlushErr(writeErr, nil)
			}
		}
	}
}

func (s *sink) writerWorker() {
	defer s.stopWG.Done()
	defer close(s.workerDone)

	if s.useAppender {
		s.writerWorkerAppender()
		return
	}

	if stmt, err := s.db.PrepareContext(s.lifecycleCtx, s.insertQuery); err != nil {
		s.setWorkerErr(err)
		return
	} else {
		s.writerStmt = stmt
		defer stmt.Close()
	}

	var ticker *time.Ticker
	if s.flushEvery > 0 {
		ticker = time.NewTicker(s.flushEvery)
		defer ticker.Stop()
	}

	retry := newWriterRetryScheduler(s.retryBackoff)
	defer retry.stop()

	batch := make([][]any, 0, s.batchSize)
	flushBatch := func() error {
		if len(batch) == 0 {
			retry.reset()
			return nil
		}
		ctx, cancel := context.WithTimeout(s.lifecycleCtx, s.writeTimeout)
		err := s.execBatchPrepared(ctx, s.writerStmt, batch)
		if err != nil && isPoisonRowError(err) {
			var (
				remaining    [][]any
				poisonCount  int
				poisonErr    error
				nonPoisonErr error
			)
			if len(batch) == 1 {
				poisonCount = 1
				poisonErr = err
			} else {
				remaining, poisonCount, poisonErr, nonPoisonErr = s.isolatePoisonRows(
					ctx,
					batch,
					func(rowCtx context.Context, row []any) error {
						return s.execBatchPrepared(rowCtx, s.writerStmt, [][]any{row})
					},
				)
			}
			cancel()
			poisonDropErr := s.recordDrop(poisonCount, poisonErr)
			if nonPoisonErr == nil && len(remaining) == 0 {
				batch = batch[:0]
				retry.reset()
				s.setPoisonDropErr(poisonDropErr)
				return poisonDropErr
			}
			var retainDropped int
			remaining, retainDropped = capRetained(remaining, s.maxRetained)
			batch = remaining
			retainDropErr := s.recordDrop(retainDropped, nonPoisonErr)
			dropErr := errors.Join(poisonDropErr, retainDropErr)
			s.setFlushErr(nonPoisonErr, dropErr)
			if len(batch) > 0 {
				retry.schedule()
			} else {
				retry.reset()
			}
			return errors.Join(nonPoisonErr, dropErr)
		}
		cancel()
		if err != nil {
			var dropped int
			batch, dropped = capRetained(batch, s.maxRetained)
			dropErr := s.recordDrop(dropped, err)
			s.setFlushErr(err, dropErr)
			if len(batch) > 0 {
				retry.schedule()
			} else {
				retry.reset()
			}
			return errors.Join(err, dropErr)
		}
		batch = batch[:0]
		retry.reset()
		s.clearFlushErr()
		return nil
	}

	for {
		var tick <-chan time.Time
		if ticker != nil {
			tick = ticker.C
		}
		select {
		case <-s.stopCh:
			flushFailed := false
			for {
				if s.lifecycleCtx.Err() != nil {
					return
				}
				select {
				case args := <-s.writerCh:
					batch = append(batch, args)
					if len(batch) >= s.batchSize && !flushFailed {
						if err := flushBatch(); err != nil && len(batch) > 0 {
							flushFailed = true
						}
					}
				default:
					if !flushFailed && s.lifecycleCtx.Err() == nil {
						_ = flushBatch()
					}
					return
				}
			}
		case args := <-s.writerCh:
			batch = append(batch, args)
			if len(batch) >= s.batchSize {
				_ = flushBatch()
			}
		case ack := <-s.flushCh:
			var flushErr error
			flushFailed := false
			queued := len(s.writerCh)
		drainFlush:
			for i := 0; i < queued; i++ {
				select {
				case args := <-s.writerCh:
					batch = append(batch, args)
					if len(batch) >= s.batchSize && !flushFailed {
						if err := flushBatch(); err != nil {
							flushErr = errors.Join(flushErr, err)
							if len(batch) > 0 {
								flushFailed = true
								break drainFlush
							}
						}
					}
				default:
					break drainFlush
				}
			}
			if !flushFailed {
				if err := flushBatch(); err != nil {
					flushErr = errors.Join(flushErr, err)
				}
			}
			if flushErr == nil {
				flushErr = s.getLastDropErr()
			}
			ack <- flushErr
		case <-tick:
			_ = flushBatch()
		case <-retry.C():
			_ = flushBatch()
		}
	}
}

func (s *sink) expectedColumns() []string {
	if len(s.columns) == 0 {
		return []string{s.rawColumnName}
	}
	cols := make([]string, 0, len(s.columns)+1)
	cols = append(cols, s.columns...)
	if s.storeRaw {
		cols = append(cols, s.rawColumnName)
	}
	return cols
}

type physicalColumn struct {
	name       string
	isNullable bool
}

func (s *sink) resolveAppenderMapping(ctx context.Context) error {
	schemaName, tableName, err := appenderTableRef(s.table)
	if err != nil {
		return err
	}

	rows, err := s.db.QueryContext(
		ctx,
		`SELECT column_name, is_nullable
		 FROM information_schema.columns
		 WHERE table_catalog = current_database()
		   AND table_schema = COALESCE(NULLIF(?, ''), current_schema())
		   AND table_name = ?
		 ORDER BY ordinal_position ASC`,
		schemaName,
		tableName,
	)
	if err != nil {
		return fmt.Errorf("duckdb: appender schema introspection failed for table %s: %w", s.table, err)
	}
	defer rows.Close()

	var physCols []physicalColumn
	for rows.Next() {
		var name, isNullable string
		if err := rows.Scan(&name, &isNullable); err != nil {
			return fmt.Errorf("duckdb: appender schema introspection scan failed for table %s: %w", s.table, err)
		}
		physCols = append(physCols, physicalColumn{
			name:       name,
			isNullable: strings.EqualFold(strings.TrimSpace(isNullable), "YES"),
		})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("duckdb: appender schema introspection rows failed for table %s: %w", s.table, err)
	}
	if len(physCols) == 0 {
		return fmt.Errorf("duckdb: appender could not find table %s in information_schema.columns", s.table)
	}

	exactIdx := make(map[string]int, len(physCols))
	lowerIdx := make(map[string]int, len(physCols))
	for i, col := range physCols {
		exactIdx[col.name] = i
		lowerIdx[strings.ToLower(col.name)] = i
	}

	expected := s.expectedColumns()
	colMap := make([]int, len(expected))
	mapped := make([]bool, len(physCols))
	for i, col := range expected {
		physIdx, ok := exactIdx[col]
		if !ok {
			physIdx, ok = lowerIdx[strings.ToLower(col)]
		}
		if !ok {
			return fmt.Errorf("duckdb: appender expected column %q not found in table %s", col, s.table)
		}
		colMap[i] = physIdx
		mapped[physIdx] = true
	}

	for i, col := range physCols {
		if !mapped[i] && !col.isNullable {
			return fmt.Errorf("duckdb: appender table %s has unmapped non-nullable column %q", s.table, col.name)
		}
	}

	s.appenderNumCols = len(physCols)
	s.appenderColMap = colMap
	return nil
}

func mapAppenderArgs(dst []driver.Value, src []any, colMap []int) {
	for i, v := range src {
		dst[colMap[i]] = v
	}
}

func (s *sink) writerWorkerAppender() {
	// We need a dedicated connection for the Appender.
	conn, err := s.db.Conn(s.lifecycleCtx)
	if err != nil {
		s.setWorkerErr(err)
		return
	}
	defer conn.Close()

	openAppender := func() (*duckdb.Appender, error) {
		var app *duckdb.Appender
		err := conn.Raw(func(driverConn any) error {
			dxc, ok := driverConn.(driver.Conn)
			if !ok {
				return fmt.Errorf("duckdb: not a driver.Conn")
			}
			// NewAppenderFromConn expects unquoted schema and table names. Its C
			// API only understands schema.table, so catalog-qualified names are
			// rejected rather than silently appending to the wrong table.
			schema, table, err := appenderTableRef(s.table)
			if err != nil {
				return err
			}
			app, err = duckdb.NewAppenderFromConn(dxc, schema, table)
			return err
		})
		if err != nil {
			return nil, err
		}
		return app, nil
	}

	appender, err := openAppender()
	if err != nil {
		s.setWorkerErr(err)
		return
	}
	defer func() {
		if appender != nil {
			if closeErr := appender.Close(); closeErr != nil {
				s.setFlushErr(closeErr, nil)
			}
		}
	}()

	var ticker *time.Ticker
	if s.flushEvery > 0 {
		ticker = time.NewTicker(s.flushEvery)
		defer ticker.Stop()
	}

	retry := newWriterRetryScheduler(s.retryBackoff)
	defer retry.stop()

	dargs := make([]driver.Value, s.appenderNumCols)
	pending := make([][]any, 0, s.batchSize)
	count := 0
	needsReplay := false

	closeAppender := func() {
		if appender != nil {
			_ = appender.Close()
			appender = nil
		}
	}

	recreateAppender := func() error {
		closeAppender()
		needsReplay = true
		app, openErr := openAppender()
		if openErr != nil {
			return openErr
		}
		appender = app
		return nil
	}

	appendOne := func(args []any) error {
		pending = append(pending, args)
		count = len(pending)
		if needsReplay || appender == nil {
			var dropped int
			pending, dropped = capRetained(pending, s.maxRetained)
			count = len(pending)
			if dropped > 0 {
				s.mu.Lock()
				cause := s.lastErr
				s.mu.Unlock()
				dropErr := s.recordDrop(dropped, cause)
				s.setFlushErr(nil, dropErr)
			}
			return nil
		}
		mapAppenderArgs(dargs, args, s.appenderColMap)
		if err := appender.AppendRow(dargs...); err != nil {
			// Closing the appender flushes any previously accepted rows in
			// pending[:len(pending)-1]. If Close succeeds, those prior rows are
			// already committed, so retain only the rejected row to avoid
			// re-inserting or falsely flagging already-committed rows.
			var closeErr error
			if appender != nil {
				closeErr = appender.Close()
				appender = nil
			}
			if closeErr == nil && len(pending) > 1 {
				pending = pending[len(pending)-1:]
			}
			needsReplay = true
			if app, openErr := openAppender(); openErr == nil {
				appender = app
			}
			var dropped int
			pending, dropped = capRetained(pending, s.maxRetained)
			count = len(pending)
			dropErr := s.recordDrop(dropped, err)
			s.setFlushErr(err, dropErr)
			return errors.Join(err, dropErr)
		}
		return nil
	}

	flushBatch := func() error {
		if count == 0 {
			retry.reset()
			return nil
		}
		if !needsReplay && appender != nil {
			err := appender.Flush()
			if err == nil {
				pending = pending[:0]
				count = 0
				retry.reset()
				s.clearFlushErr()
				return nil
			}
			// Close the failed appender and fall through to replay and
			// connection-scoped SQL fallback so buffered rows can still persist.
			closeAppender()
			needsReplay = true
		}

		// Replay pending rows into a fresh appender, falling back to a
		// connection-scoped transactional SQL batch if the appender cannot be
		// recreated or flushed.
		if appender == nil {
			_ = recreateAppender()
		}
		if appender != nil {
			var replayErr error
			for _, row := range pending {
				mapAppenderArgs(dargs, row, s.appenderColMap)
				if err := appender.AppendRow(dargs...); err != nil {
					replayErr = err
					break
				}
			}
			if replayErr == nil {
				replayErr = appender.Flush()
			}
			if replayErr == nil {
				pending = pending[:0]
				count = 0
				needsReplay = false
				retry.reset()
				s.clearFlushErr()
				return nil
			}
			// Close the active appender before running SQL fallback on conn.
			closeAppender()
		}

		ctx, cancel := context.WithTimeout(s.lifecycleCtx, s.writeTimeout)
		err := s.execBatchOnConn(ctx, conn, pending)
		if err != nil && isPoisonRowError(err) {
			var (
				remaining    [][]any
				poisonCount  int
				poisonErr    error
				nonPoisonErr error
			)
			if len(pending) == 1 {
				poisonCount = 1
				poisonErr = err
			} else {
				remaining, poisonCount, poisonErr, nonPoisonErr = s.isolatePoisonRows(
					ctx,
					pending,
					func(rowCtx context.Context, row []any) error {
						return s.execBatchOnConn(rowCtx, conn, [][]any{row})
					},
				)
			}
			cancel()
			poisonDropErr := s.recordDrop(poisonCount, poisonErr)
			if nonPoisonErr == nil && len(remaining) == 0 {
				pending = pending[:0]
				count = 0
				needsReplay = false
				retry.reset()
				s.setPoisonDropErr(poisonDropErr)
				if s.lifecycleCtx.Err() == nil {
					if app, openErr := openAppender(); openErr == nil {
						appender = app
					}
				}
				return poisonDropErr
			}
			var retainDropped int
			remaining, retainDropped = capRetained(remaining, s.maxRetained)
			pending = remaining
			count = len(pending)
			retainDropErr := s.recordDrop(retainDropped, nonPoisonErr)
			dropErr := errors.Join(poisonDropErr, retainDropErr)
			s.setFlushErr(nonPoisonErr, dropErr)
			if count > 0 {
				retry.schedule()
			} else {
				retry.reset()
			}
			return errors.Join(nonPoisonErr, dropErr)
		}
		cancel()
		if err != nil {
			var dropped int
			pending, dropped = capRetained(pending, s.maxRetained)
			count = len(pending)
			dropErr := s.recordDrop(dropped, err)
			s.setFlushErr(err, dropErr)
			if count > 0 {
				retry.schedule()
			} else {
				retry.reset()
			}
			return errors.Join(err, dropErr)
		}
		pending = pending[:0]
		count = 0
		needsReplay = false
		retry.reset()
		s.clearFlushErr()
		if s.lifecycleCtx.Err() == nil {
			if app, openErr := openAppender(); openErr == nil {
				appender = app
			}
		}
		return nil
	}

	for {
		var tick <-chan time.Time
		if ticker != nil {
			tick = ticker.C
		}
		select {
		case <-s.stopCh:
			flushFailed := false
			for {
				if s.lifecycleCtx.Err() != nil {
					return
				}
				select {
				case args := <-s.writerCh:
					_ = appendOne(args)
					if count >= s.batchSize && !flushFailed {
						if err := flushBatch(); err != nil && count > 0 {
							flushFailed = true
						}
					}
				default:
					if !flushFailed && s.lifecycleCtx.Err() == nil {
						_ = flushBatch()
					}
					return
				}
			}
		case args := <-s.writerCh:
			if err := appendOne(args); err == nil {
				if count >= s.batchSize {
					_ = flushBatch()
				}
			} else if count > 0 {
				retry.schedule()
			}
		case ack := <-s.flushCh:
			var flushErr error
			flushFailed := false
			queued := len(s.writerCh)
		drainAppenderFlush:
			for i := 0; i < queued; i++ {
				select {
				case args := <-s.writerCh:
					if err := appendOne(args); err != nil {
						flushErr = errors.Join(flushErr, err)
					}
					if count >= s.batchSize && !flushFailed {
						if err := flushBatch(); err != nil {
							flushErr = errors.Join(flushErr, err)
							if count > 0 {
								flushFailed = true
								break drainAppenderFlush
							}
						}
					}
				default:
					break drainAppenderFlush
				}
			}
			if !flushFailed {
				if err := flushBatch(); err != nil {
					flushErr = errors.Join(flushErr, err)
				}
			}
			if flushErr == nil {
				flushErr = s.getLastDropErr()
			}
			ack <- flushErr
		case <-tick:
			_ = flushBatch()
		case <-retry.C():
			_ = flushBatch()
		}
	}
}

func (s *sink) buildArgs(encoded []byte) ([]any, error) {
	if len(s.columns) == 0 {
		if s.encryptRaw {
			enc, err := atrest.EncryptString(encoded, s.encryptKey)
			if err != nil {
				return nil, err
			}
			return []any{enc}, nil
		}
		return []any{string(encoded)}, nil
	}

	var (
		values []any
		err    error
	)
	if s.projector != nil {
		values, err = s.projector.ProjectValues(encoded)
	} else {
		values, err = projection.ProjectValues(encoded, s.schema, s.columns)
	}
	if err != nil {
		return nil, err
	}
	args := make([]any, 0, len(values)+1)
	args = append(args, values...)
	if s.storeRaw {
		if s.encryptRaw {
			enc, err := atrest.EncryptString(encoded, s.encryptKey)
			if err != nil {
				return nil, err
			}
			args = append(args, enc)
		} else {
			args = append(args, string(encoded))
		}
	}
	return args, nil
}

func (s *sink) execDirect(ctx context.Context, args []any) error {
	ctx, cancel := s.contextWithWriteTimeout(ctx)
	defer cancel()
	var last error
	for attempt := 0; attempt <= s.retryAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, err := s.db.ExecContext(ctx, s.insertQuery, args...)
		if err == nil {
			return nil
		}
		last = err
		if !isRetryableError(err) || attempt == s.retryAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retrySleep(s.retryBackoff)):
		}
	}
	return last
}

func (s *sink) execBatch(ctx context.Context, batch [][]any) error {
	return s.execBatchWithBegin(ctx, batch, s.db.BeginTx)
}

func (s *sink) execBatchOnConn(ctx context.Context, conn *sql.Conn, batch [][]any) error {
	return s.execBatchWithBegin(ctx, batch, conn.BeginTx)
}

func (s *sink) execBatchWithBegin(ctx context.Context, batch [][]any, beginTx func(context.Context, *sql.TxOptions) (*sql.Tx, error)) error {
	ctx, cancel := s.contextWithWriteTimeout(ctx)
	defer cancel()
	var last error
	for attempt := 0; attempt <= s.retryAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := s.execBatchOnceWithBegin(ctx, batch, beginTx)
		if err == nil {
			return nil
		}
		last = err
		if !isRetryableError(err) || attempt == s.retryAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retrySleep(s.retryBackoff)):
		}
	}
	return last
}

func (s *sink) execBatchOnceWithBegin(ctx context.Context, batch [][]any, beginTx func(context.Context, *sql.TxOptions) (*sql.Tx, error)) error {
	tx, err := beginTx(ctx, nil)
	if err != nil {
		return err
	}

	stmt, err := tx.PrepareContext(ctx, s.insertQuery)
	if err != nil {
		_ = tx.Rollback()
		return err
	}

	for _, args := range batch {
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			tx = nil
			return err
		}
	}

	if err := stmt.Close(); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *sink) execBatchPrepared(ctx context.Context, stmt *sql.Stmt, batch [][]any) error {
	ctx, cancel := s.contextWithWriteTimeout(ctx)
	defer cancel()
	var last error
	for attempt := 0; attempt <= s.retryAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := s.execBatchPreparedOnce(ctx, stmt, batch)
		if err == nil {
			return nil
		}
		last = err
		if !isRetryableError(err) || attempt == s.retryAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retrySleep(s.retryBackoff)):
		}
	}
	return last
}

func (s *sink) execBatchPreparedOnce(ctx context.Context, stmt *sql.Stmt, batch [][]any) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	txStmt := tx.StmtContext(ctx, stmt)
	for _, args := range batch {
		if _, err := txStmt.ExecContext(ctx, args...); err != nil {
			_ = txStmt.Close()
			_ = tx.Rollback()
			return err
		}
	}

	if err := txStmt.Close(); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *sink) contextWithWriteTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), s.writeTimeout)
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline || s.writeTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, s.writeTimeout)
}

func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "busy") ||
		strings.Contains(msg, "locked") ||
		strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "temporar")
}

// isPoisonRowError reports whether err is a deterministic row-level data or
// constraint violation (unique, not-null, check, foreign key, or type
// conversion error) that will fail every batch transaction until the offending
// row is isolated. Non-poison outages (permanent write failure, disk full,
// lock/timeout, cancellation, I/O errors) always return false.
func isPoisonRowError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if isRetryableError(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "no space") ||
		strings.Contains(msg, "disk full") ||
		strings.Contains(msg, "out of memory") ||
		strings.Contains(msg, "read-only") ||
		strings.Contains(msg, "readonly") ||
		strings.Contains(msg, "i/o error") ||
		strings.Contains(msg, "connection") {
		return false
	}
	return strings.Contains(msg, "constraint error") ||
		strings.Contains(msg, "constraint failed") ||
		strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "primary key constraint") ||
		strings.Contains(msg, "duplicate key") ||
		strings.Contains(msg, "not null constraint") ||
		strings.Contains(msg, "check constraint") ||
		strings.Contains(msg, "foreign key constraint") ||
		strings.Contains(msg, "conversion error") ||
		strings.Contains(msg, "could not convert") ||
		strings.Contains(msg, "cannot convert") ||
		strings.Contains(msg, "datatype mismatch") ||
		strings.Contains(msg, "type mismatch") ||
		strings.Contains(msg, "out of range error") ||
		strings.Contains(msg, "invalid input error")
}

func (s *sink) isolatePoisonRows(
	ctx context.Context,
	rows [][]any,
	execOne func(context.Context, []any) error,
) (remaining [][]any, poisonCount int, poisonErr error, nonPoisonErr error) {
	for i, row := range rows {
		if ctx.Err() != nil {
			remaining = append(remaining, rows[i:]...)
			return remaining, poisonCount, poisonErr, ctx.Err()
		}
		err := execOne(ctx, row)
		if err == nil {
			continue
		}
		if isPoisonRowError(err) {
			poisonCount++
			if poisonErr == nil {
				poisonErr = err
			}
			continue
		}
		remaining = append(remaining, rows[i:]...)
		return remaining, poisonCount, poisonErr, err
	}
	return nil, poisonCount, poisonErr, nil
}

func quoteTableName(table string) (string, error) {
	table = strings.TrimSpace(table)
	if table == "" {
		return "", fmt.Errorf("duckdb: table is required")
	}
	parts := strings.Split(table, ".")
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		if !identPattern.MatchString(part) {
			return "", fmt.Errorf("duckdb: invalid table identifier %q", table)
		}
		quoted = append(quoted, `"`+part+`"`)
	}
	return strings.Join(quoted, "."), nil
}

// appenderTableRef converts a (possibly quoted) table name into the schema and
// unqualified table name accepted by duckdb.NewAppenderFromConn. The Appender
// C API takes only a schema and a table (it has no catalog parameter), so a
// catalog-qualified three-part name cannot be addressed through it. Such names
// are rejected explicitly instead of silently appending to the wrong table.
func appenderTableRef(table string) (schema, name string, err error) {
	parts := strings.Split(strings.ReplaceAll(strings.TrimSpace(table), `"`, ""), ".")
	switch len(parts) {
	case 1:
		return "", parts[0], nil
	case 2:
		return parts[0], parts[1], nil
	default:
		return "", "", fmt.Errorf("duckdb: appender does not support catalog-qualified table name %q; use a one- or two-part name or disable UseAppender", table)
	}
}

func quoteIdentifier(ident string) (string, error) {
	ident = strings.TrimSpace(ident)
	if !identPattern.MatchString(ident) {
		return "", fmt.Errorf("invalid identifier %q", ident)
	}
	return `"` + ident + `"`, nil
}

func buildSchemaInsertQuery(table string, columns []string, storeRaw bool, rawColumn string) string {
	quotedCols := make([]string, 0, len(columns)+1)
	for _, c := range columns {
		quotedCols = append(quotedCols, `"`+c+`"`)
	}
	if storeRaw {
		quotedCols = append(quotedCols, rawColumn)
	}
	placeholders := make([]string, len(quotedCols))
	for i := range placeholders {
		placeholders[i] = "?"
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s)",
		table,
		strings.Join(quotedCols, ", "),
		strings.Join(placeholders, ", "),
	)
}
