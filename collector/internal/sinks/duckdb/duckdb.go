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

// maxBatchInsertParams bounds the number of bind parameters in a single
// multi-row INSERT statement so batches stay safely below both SQLite's
// conservative 999-parameter limit and DuckDB's parameter limits.
const maxBatchInsertParams = 900

// DecryptRaw decodes a raw event written with Config.EncryptRaw.
func DecryptRaw(data []byte, key string) ([]byte, error) {
	return atrest.DecryptBytes(data, key)
}

// RawDecryptor decodes raw events written with Config.EncryptRaw using a cached
// AEAD cipher handle so multi-row scans avoid per-row key derivation.
type RawDecryptor struct {
	cipher *atrest.Cipher
}

// NewRawDecryptor constructs a reusable decryptor for raw DuckDB payloads.
// When key is empty, Decrypt passes plaintext through and rejects encrypted
// blobs, matching DecryptRaw.
func NewRawDecryptor(key string) (*RawDecryptor, error) {
	if strings.TrimSpace(key) == "" {
		return &RawDecryptor{}, nil
	}
	c, err := atrest.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return &RawDecryptor{cipher: c}, nil
}

// Decrypt decodes a single raw event payload.
func (d *RawDecryptor) Decrypt(data []byte) ([]byte, error) {
	if d == nil || d.cipher == nil {
		return atrest.DecryptBytes(data, "")
	}
	return d.cipher.DecryptBytes(data)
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
	db             *sql.DB
	ownsDB         bool
	table          string
	rawColumn      string
	rawColumnName  string
	schema         map[string]string
	columns        []string
	projector      *projection.Projector
	rawQuery       string
	schemaQuery    string
	insertQuery    string
	insertPrefix   string
	rowPlaceholder string
	colsPerRow     int
	fullChunkRows  int
	fullChunkQuery string
	storeRaw       bool
	batchSize      int
	flushEvery     time.Duration
	batchEnabled   bool

	writerLoop    bool
	useAppender   bool
	onDrop        func(dropped int, err error)
	encryptRaw    bool
	cipher        *atrest.Cipher
	writeTimeout  time.Duration
	retryAttempts int
	retryBackoff  time.Duration
	writerStmt    *sql.Stmt

	mu              sync.Mutex
	writeMu         sync.RWMutex
	flushMu         chan struct{}
	buffer          [][]any
	maxRetained     int
	closed          bool
	lastErr         error
	lastDropErr     error
	workerErr       error
	droppedEvents   atomic.Int64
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
	var encCipher *atrest.Cipher
	if cfg.EncryptRaw {
		if strings.TrimSpace(cfg.EncryptKey) == "" {
			return nil, errors.New("duckdb: encrypt_key must not be empty when encrypt_raw is enabled")
		}
		var err error
		encCipher, err = atrest.NewCipher(cfg.EncryptKey)
		if err != nil {
			return nil, fmt.Errorf("duckdb: initialize encryption cipher: %w", err)
		}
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
		stopCh:          make(chan struct{}),
		lifecycleCtx:    lifecycleCtx,
		lifecycleCancel: lifecycleCancel,
		writerLoop:      cfg.WriterLoop,
		useAppender:     cfg.UseAppender,
		onDrop:          cfg.OnDrop,
		encryptRaw:      cfg.EncryptRaw,
		cipher:          encCipher,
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
	s.insertPrefix = fmt.Sprintf("INSERT INTO %s (%s) VALUES ", quotedTable, quotedRaw)
	s.rowPlaceholder = "(?)"
	s.colsPerRow = 1
	if len(s.columns) > 0 {
		s.insertQuery = s.schemaQuery
		s.insertPrefix, s.rowPlaceholder, s.colsPerRow = buildSchemaInsertParts(quotedTable, s.columns, s.storeRaw, quotedRaw)
	}
	if s.batchSize > 1 {
		fullRows := s.batchSize
		if maxRows := s.maxRowsPerInsert(); fullRows > maxRows {
			fullRows = maxRows
		}
		s.fullChunkRows = fullRows
		s.fullChunkQuery = s.buildMultiRowInsertQuery(fullRows)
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

func (s *sink) acquireFlush(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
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
	s.mu.Unlock()
}

func (s *sink) clearFlushErr() {
	s.mu.Lock()
	s.lastErr = nil
	s.lastDropErr = nil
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

	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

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
		if pendingErr := s.stickyErrLocked(); pendingErr != nil {
			s.mu.Unlock()
			return pendingErr
		}
		s.mu.Unlock()

		select {
		case <-s.workerDone:
			return s.getWorkerErr()
		default:
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.workerDone:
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
		s.mu.Unlock()
		return s.execDirect(ctx, args)
	}

	var batch [][]any
	var pendingErr error
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("duckdb sink closed")
	}
	pendingErr = s.stickyErrLocked()
	s.buffer = append(s.buffer, args)
	if len(s.buffer) >= s.batchSize {
		batch = s.buffer
		s.buffer = nil
	}
	s.mu.Unlock()

	// Always persist a detached full batch, even when an earlier background
	// error is pending. Returning before execBatch would silently drop those
	// events. Surface both the pending and the write error.
	if len(batch) == 0 {
		return pendingErr
	}
	if err := s.acquireFlush(ctx); err != nil {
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
	s.writeMu.RLock()
	defer s.writeMu.RUnlock()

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
		s.mu.Unlock()

		select {
		case <-s.workerDone:
			return s.getWorkerErr()
		default:
		}

		ack := make(chan error, 1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.workerDone:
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
	s.mu.Unlock()

	return s.flushSync(ctx, false)
}

func (s *sink) flushSync(ctx context.Context, closing bool) error {
	pendingErr, writeErr := s.flushSyncInternal(ctx, closing)
	return errors.Join(pendingErr, writeErr)
}

func (s *sink) flushSyncInternal(ctx context.Context, closing bool) (pendingErr, writeErr error) {
	if err := s.acquireFlush(ctx); err != nil {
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

	s.writeMu.Lock()
	s.mu.Lock()
	if s.closed {
		workerErr := s.workerErr
		s.mu.Unlock()
		s.writeMu.Unlock()
		return workerErr
	}
	s.closed = true
	s.mu.Unlock()

	close(s.stopCh)
	s.writeMu.Unlock()

	waitDone := make(chan struct{})
	go func() {
		s.stopWG.Wait()
		close(waitDone)
	}()

	var (
		timedOut    bool
		closeCtxErr error
	)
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

	var last error
	if s.writerLoop {
		s.mu.Lock()
		workerErr := s.workerErr
		pendingErr := s.stickyErrLocked()
		s.lastErr = nil
		s.lastDropErr = nil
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
		s.mu.Unlock()
		last = errors.Join(closeCtxErr, pendingErr)
	} else {
		if err := s.flushSync(ctx, true); err != nil {
			last = err
		}
	}
	if s.ownsDB && s.db != nil {
		if timedOut {
			// Do not close s.db while a timed-out background worker is still
			// using it; defer closure until all workers have exited.
			go func() {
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

	batch := make([][]any, 0, s.batchSize)
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(s.lifecycleCtx, s.writeTimeout)
		err := s.execBatchPrepared(ctx, s.writerStmt, batch)
		cancel()
		if err != nil {
			var dropped int
			batch, dropped = capRetained(batch, s.maxRetained)
			dropErr := s.recordDrop(dropped, err)
			s.setFlushErr(err, dropErr)
			return errors.Join(err, dropErr)
		}
		batch = batch[:0]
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
						if err := flushBatch(); err != nil {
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
							flushFailed = true
							break drainFlush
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
			ack <- flushErr
		case <-tick:
			_ = flushBatch()
		}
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

	// NewAppenderFromConn expects unquoted schema and table names. Its C
	// API only understands schema.table, so catalog-qualified names are
	// rejected rather than silently appending to the wrong table.
	schema, table, err := appenderTableRef(s.table)
	if err != nil {
		s.setWorkerErr(err)
		return
	}

	var (
		slotToOrdinal []int
		rowBuf        []driver.Value
	)

	openAppender := func() (*duckdb.Appender, error) {
		numTableCols, mapping, layoutErr := s.resolveAppenderLayout(conn, schema, table)
		if layoutErr != nil {
			return nil, layoutErr
		}
		var app *duckdb.Appender
		err := conn.Raw(func(driverConn any) error {
			dxc, ok := driverConn.(driver.Conn)
			if !ok {
				return fmt.Errorf("duckdb: not a driver.Conn")
			}
			app, err = duckdb.NewAppenderFromConn(dxc, schema, table)
			return err
		})
		if err != nil {
			return nil, err
		}
		slotToOrdinal = mapping
		if len(rowBuf) != numTableCols {
			rowBuf = make([]driver.Value, numTableCols)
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

	appendRow := func(args []any) error {
		clear(rowBuf)
		for i, v := range args {
			rowBuf[slotToOrdinal[i]] = v
		}
		return appender.AppendRow(rowBuf...)
	}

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
		if err := appendRow(args); err != nil {
			var dropped int
			pending, dropped = capRetained(pending, s.maxRetained)
			count = len(pending)
			dropErr := s.recordDrop(dropped, err)
			s.setFlushErr(err, dropErr)
			_ = recreateAppender()
			return errors.Join(err, dropErr)
		}
		return nil
	}

	flushBatch := func() error {
		if count == 0 {
			return nil
		}
		if !needsReplay && appender != nil {
			err := appender.Flush()
			if err == nil {
				pending = pending[:0]
				count = 0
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
				if err := appendRow(row); err != nil {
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
				s.clearFlushErr()
				return nil
			}
			// Close the active appender before running SQL fallback on conn.
			closeAppender()
		}

		ctx, cancel := context.WithTimeout(s.lifecycleCtx, s.writeTimeout)
		err := s.execBatchOnConn(ctx, conn, pending)
		cancel()
		if err != nil {
			var dropped int
			pending, dropped = capRetained(pending, s.maxRetained)
			count = len(pending)
			dropErr := s.recordDrop(dropped, err)
			s.setFlushErr(err, dropErr)
			return errors.Join(err, dropErr)
		}
		pending = pending[:0]
		count = 0
		needsReplay = false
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
						if err := flushBatch(); err != nil {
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
			if err := appendOne(args); err == nil && count >= s.batchSize {
				_ = flushBatch()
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
							flushFailed = true
							break drainAppenderFlush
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
			ack <- flushErr
		case <-tick:
			_ = flushBatch()
		}
	}
}

func (s *sink) logicalColumns() []string {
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

func (s *sink) resolveAppenderLayout(conn *sql.Conn, schema, table string) (int, []int, error) {
	ctx, cancel := context.WithTimeout(s.lifecycleCtx, s.writeTimeout)
	defer cancel()

	var (
		rows *sql.Rows
		err  error
	)
	if schema == "" {
		rows, err = conn.QueryContext(ctx,
			`SELECT column_name
			 FROM information_schema.columns
			 WHERE table_catalog = current_catalog()
			   AND table_schema = current_schema()
			   AND table_name = ?
			 ORDER BY ordinal_position`,
			table,
		)
	} else {
		rows, err = conn.QueryContext(ctx,
			`SELECT column_name
			 FROM information_schema.columns
			 WHERE table_catalog = current_catalog()
			   AND table_schema = ?
			   AND table_name = ?
			 ORDER BY ordinal_position`,
			schema, table,
		)
	}
	if err != nil {
		return 0, nil, fmt.Errorf("duckdb: appender inspect columns for %s: %w", s.table, err)
	}
	defer rows.Close()

	exactIdx := make(map[string]int)
	lowerIdx := make(map[string]int)
	numCols := 0
	for rows.Next() {
		var colName string
		if err := rows.Scan(&colName); err != nil {
			return 0, nil, fmt.Errorf("duckdb: appender scan column for %s: %w", s.table, err)
		}
		if _, exists := exactIdx[colName]; !exists {
			exactIdx[colName] = numCols
		}
		lower := strings.ToLower(colName)
		if _, exists := lowerIdx[lower]; !exists {
			lowerIdx[lower] = numCols
		}
		numCols++
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("duckdb: appender iterate columns for %s: %w", s.table, err)
	}
	if numCols == 0 {
		return 0, nil, fmt.Errorf("duckdb: appender found no columns for table %s", s.table)
	}

	logicalCols := s.logicalColumns()
	slotToOrdinal := make([]int, len(logicalCols))
	for i, col := range logicalCols {
		if ord, ok := exactIdx[col]; ok {
			slotToOrdinal[i] = ord
			continue
		}
		if ord, ok := lowerIdx[strings.ToLower(col)]; ok {
			slotToOrdinal[i] = ord
			continue
		}
		return 0, nil, fmt.Errorf("duckdb: appender table %s is missing column %q", s.table, col)
	}
	return numCols, slotToOrdinal, nil
}

func (s *sink) buildArgs(encoded []byte) ([]any, error) {
	if len(s.columns) == 0 {
		if s.encryptRaw {
			enc, err := s.cipher.EncryptString(encoded)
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
			enc, err := s.cipher.EncryptString(encoded)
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
	if len(batch) == 0 {
		return nil
	}
	tx, err := beginTx(ctx, nil)
	if err != nil {
		return err
	}

	maxRows := s.maxRowsPerInsert()
	chunkCap := maxRows
	if len(batch) < chunkCap {
		chunkCap = len(batch)
	}
	flatArgs := make([]any, 0, chunkCap*s.colsPerRow)

	for start := 0; start < len(batch); start += maxRows {
		end := start + maxRows
		if end > len(batch) {
			end = len(batch)
		}
		chunk := batch[start:end]
		flatArgs = flatArgs[:0]
		for _, row := range chunk {
			flatArgs = append(flatArgs, row...)
		}
		query := s.multiRowInsertQuery(len(chunk))
		if _, err := tx.ExecContext(ctx, query, flatArgs...); err != nil {
			_ = tx.Rollback()
			return err
		}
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

func (s *sink) execBatchPreparedOnce(ctx context.Context, _ *sql.Stmt, batch [][]any) error {
	return s.execBatchOnceWithBegin(ctx, batch, s.db.BeginTx)
}

func (s *sink) maxRowsPerInsert() int {
	cols := s.colsPerRow
	if cols <= 0 {
		cols = 1
	}
	rows := maxBatchInsertParams / cols
	if rows < 1 {
		return 1
	}
	return rows
}

func (s *sink) multiRowInsertQuery(rowCount int) string {
	if rowCount <= 1 {
		return s.insertQuery
	}
	if rowCount == s.fullChunkRows && s.fullChunkQuery != "" {
		return s.fullChunkQuery
	}
	return s.buildMultiRowInsertQuery(rowCount)
}

func (s *sink) buildMultiRowInsertQuery(rowCount int) string {
	if rowCount <= 1 {
		return s.insertQuery
	}
	var b strings.Builder
	b.Grow(len(s.insertPrefix) + rowCount*(len(s.rowPlaceholder)+2))
	b.WriteString(s.insertPrefix)
	for i := 0; i < rowCount; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(s.rowPlaceholder)
	}
	return b.String()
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

func buildSchemaInsertParts(table string, columns []string, storeRaw bool, rawColumn string) (prefix, rowPlaceholder string, colCount int) {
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
	prefix = fmt.Sprintf("INSERT INTO %s (%s) VALUES ", table, strings.Join(quotedCols, ", "))
	rowPlaceholder = "(" + strings.Join(placeholders, ", ") + ")"
	return prefix, rowPlaceholder, len(quotedCols)
}

func buildSchemaInsertQuery(table string, columns []string, storeRaw bool, rawColumn string) string {
	prefix, rowPlaceholder, _ := buildSchemaInsertParts(table, columns, storeRaw, rawColumn)
	return prefix + rowPlaceholder
}
