package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	lozacollector "github.com/astraive/loza/collector"
	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/astraive/loza/collector/internal/fanout"
	processing "github.com/astraive/loza/collector/internal/processing"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	_ "github.com/marcboeker/go-duckdb"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	workerCommitTimeout = 5 * time.Second

	// Bounds used to throttle consecutive poll errors. A persistent broker or
	// deserialization error must not be retried in a tight loop.
	workerPollErrorBackoff    = 50 * time.Millisecond
	workerPollErrorMaxBackoff = 2 * time.Second
)

type queueRecord struct {
	value            []byte
	commit           func(context.Context) error
	nack             func(context.Context, error) error
	abortBatchOnNack bool
	kafkaRec         *kgo.Record
	kafkaAborted     *atomic.Bool
	busMsg           eventbus.Message
	settleBatch      func(error)
}

type queueReader interface {
	Poll(context.Context, time.Duration) ([]queueRecord, error)
	CommitBatch(context.Context, []queueRecord) error
	Close() error
}

// closeOnceReader guarantees the wrapped reader is closed at most once. Both
// the deferred cleanup and the explicit graceful-shutdown call invoke Close on
// this wrapper; without the guard the Kafka reader would call kgo.Client.Close
// twice, which is not idempotent. The guard also keeps the deferred cleanup
// effective on early error returns while preserving shutdown ordering.
type closeOnceReader struct {
	queueReader
	once sync.Once
	err  error
}

func (r *closeOnceReader) Close() error {
	r.once.Do(func() { r.err = r.queueReader.Close() })
	return r.err
}

type kafkaClient interface {
	PollFetches(ctx context.Context) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
	Close()
}

type kafkaQueueReader struct {
	client kafkaClient
}

func newKafkaQueueReader(cfg workerConfig) (*kafkaQueueReader, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.kafkaBrokers...),
		kgo.ConsumeTopics(cfg.kafkaTopic),
		kgo.ConsumerGroup(cfg.workerConsumerGroup),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, err
	}
	return &kafkaQueueReader{client: client}, nil
}

func (r *kafkaQueueReader) Poll(ctx context.Context, timeout time.Duration) ([]queueRecord, error) {
	pollCtx := ctx
	cancel := func() {}
	if timeout > 0 {
		pollCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()

	fetches := r.client.PollFetches(pollCtx)
	if err := pollCtx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}

	if err := firstFetchErr(fetches.Errors()); err != nil {
		return nil, err
	}

	var batchRecs []*kgo.Record
	var values [][]byte
	fetches.EachRecord(func(rec *kgo.Record) {
		values = append(values, append([]byte(nil), rec.Value...))
		batchRecs = append(batchRecs, &kgo.Record{
			Topic:       rec.Topic,
			Partition:   rec.Partition,
			Offset:      rec.Offset,
			LeaderEpoch: rec.LeaderEpoch,
		})
	})

	var batchAborted atomic.Bool
	records := make([]queueRecord, 0, len(batchRecs))
	for i, commitRec := range batchRecs {
		idx := i
		rec := commitRec
		records = append(records, queueRecord{
			value:            values[idx],
			abortBatchOnNack: true,
			kafkaRec:         rec,
			kafkaAborted:     &batchAborted,
			commit: func(commitCtx context.Context) error {
				if batchAborted.Load() {
					return errors.New("kafka batch aborted after earlier uncommitted failure")
				}
				return r.client.CommitRecords(commitCtx, rec)
			},
			nack: func(_ context.Context, _ error) error {
				batchAborted.Store(true)
				rewind := make(map[string]map[int32]kgo.EpochOffset)
				for _, rem := range batchRecs[idx:] {
					parts, ok := rewind[rem.Topic]
					if !ok {
						parts = make(map[int32]kgo.EpochOffset)
						rewind[rem.Topic] = parts
					}
					if cur, exists := parts[rem.Partition]; !exists || rem.Offset < cur.Offset {
						parts[rem.Partition] = kgo.EpochOffset{
							Epoch:  rem.LeaderEpoch,
							Offset: rem.Offset,
						}
					}
				}
				r.client.SetOffsets(rewind)
				return nil
			},
		})
	}
	return records, nil
}

// CommitBatch commits only the highest contiguously completed offset per
// (topic, partition) in a single CommitRecords call.
func (r *kafkaQueueReader) CommitBatch(ctx context.Context, records []queueRecord) error {
	if len(records) == 0 {
		return nil
	}
	type topicPartition struct {
		topic     string
		partition int32
	}
	watermarks := make(map[topicPartition]*kgo.Record)
	order := make([]topicPartition, 0)
	for _, rec := range records {
		if rec.kafkaAborted != nil && rec.kafkaAborted.Load() {
			return errors.New("kafka batch aborted after earlier uncommitted failure")
		}
		if rec.kafkaRec == nil {
			continue
		}
		tp := topicPartition{topic: rec.kafkaRec.Topic, partition: rec.kafkaRec.Partition}
		if cur, ok := watermarks[tp]; !ok {
			watermarks[tp] = rec.kafkaRec
			order = append(order, tp)
		} else if rec.kafkaRec.Offset > cur.Offset {
			watermarks[tp] = rec.kafkaRec
		}
	}
	if len(order) == 0 {
		return nil
	}
	commitRecs := make([]*kgo.Record, 0, len(order))
	for _, tp := range order {
		commitRecs = append(commitRecs, watermarks[tp])
	}
	return r.client.CommitRecords(ctx, commitRecs...)
}

func (r *kafkaQueueReader) Close() error {
	r.client.Close()
	return nil
}

func firstFetchErr(errs []kgo.FetchError) error {
	parts := make([]string, 0, len(errs))
	for _, fetchErr := range errs {
		if fetchErr.Err == nil {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s[%d]: %v", fetchErr.Topic, fetchErr.Partition, fetchErr.Err))
	}
	if len(parts) == 0 {
		return nil
	}
	return errors.New(strings.Join(parts, "; "))
}

type workerState struct {
	cfg       workerConfig
	processor *processing.Processor
}

var version = lozacollector.Version

func main() {
	if err := executeWorkerCLI(os.Args[1:]); err != nil {
		log.Fatalf("worker: %v", err)
	}
}

func executeWorkerCLI(args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "run":
			args = args[1:]
		case "version", "-v", "--version":
			fmt.Println("loza-worker version", version)
			return nil
		default:
			if !strings.HasPrefix(args[0], "-") {
				return fmt.Errorf("unknown command %q", args[0])
			}
		}
	}
	cfg, err := loadWorkerConfigFromArgs(args)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if err := runWorker(cfg); err != nil {
		return fmt.Errorf("run: %w", err)
	}
	return nil
}

func runWorker(cfg workerConfig) error {
	db, err := sql.Open(cfg.duckDBDriver, cfg.duckDBPath)
	if err != nil {
		return fmt.Errorf("failed to open duckdb: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(cfg.duckDBMaxOpenConns)
	db.SetMaxIdleConns(cfg.duckDBMaxIdleConns)

	if err := ensureSchema(db, cfg); err != nil {
		return fmt.Errorf("failed to initialize schema: %w", err)
	}

	primarySink, err := duckdb.New(buildWorkerDuckDBSinkConfig(db, cfg, cfg.duckDBTable, cfg.duckDBRawColumn, cfg.duckDBStoreRaw))
	if err != nil {
		return fmt.Errorf("failed to create duckdb sink: %w", err)
	}

	secondarySinks, fallbackSink, fanoutDBs, err := createFanoutSinks(cfg)
	if err != nil {
		return err
	}
	defer func() {
		for _, fanoutDB := range fanoutDBs {
			_ = fanoutDB.Close()
		}
	}()

	processor, err := processing.New(processing.Config{
		DeliveryPolicy:          cfg.deliveryPolicy,
		ConcurrentFanout:        true,
		RetryEnabled:            cfg.retryEnabled,
		RetryMaxAttempts:        cfg.retryMaxAttempts,
		RetryInitialBackoff:     cfg.retryInitialBackoff,
		RetryMaxBackoff:         cfg.retryMaxBackoff,
		RetryJitter:             cfg.retryJitter,
		FallbackEnabled:         cfg.fallbackEnabled,
		FallbackOnPrimaryFail:   cfg.fallbackOnPrimaryFail,
		FallbackOnSecondaryFail: cfg.fallbackOnSecondaryFail,
		FallbackOnPolicyFail:    cfg.fallbackOnPolicyFail,
		DLQEnabled:              cfg.dlqEnabled,
		DLQPath:                 cfg.dlqPath,
		DLQOnPrimaryFail:        cfg.dlqOnPrimaryFail,
		DLQOnSecondaryFail:      cfg.dlqOnSecondaryFail,
		DLQOnFallbackFail:       cfg.dlqOnFallbackFail,
		DLQOnPolicyFail:         cfg.dlqOnPolicyFail,
		DedupeEnabled:           cfg.dedupeEnabled,
		DedupeKey:               cfg.dedupeKey,
		DedupeWindow:            cfg.dedupeWindow,
		DedupeBackend:           cfg.dedupeBackend,
		DedupeRedisAddr:         cfg.dedupeRedisAddr,
		DedupeRedisPassword:     cfg.dedupeRedisPassword,
		DedupeRedisDB:           cfg.dedupeRedisDB,
		DedupeRedisPrefix:       cfg.dedupeRedisPrefix,
		ValidateJSONObjects:     true,
	}, primarySink, secondarySinks, fallbackSink, nil)
	if err != nil {
		return err
	}
	defer func() { _ = processor.Close() }()

	var reader queueReader
	busType := cfg.eventBusType
	if busType != "" {
		// New eventbus path
		busCfg := cfg.buildEventBusConfig()
		bus, busErr := eventbus.New(context.Background(), busCfg)
		if busErr != nil {
			return fmt.Errorf("failed to create eventbus: %w", busErr)
		}
		topic := busCfg.Topic
		if topic == "" {
			topic = "loza.events.raw"
		}
		reader = newEventbusQueueReader(bus, topic, cfg.workerConsumerGroup)
		logJSON("info", "worker_eventbus_initialized", map[string]any{
			"type":  busType,
			"topic": topic,
			"group": cfg.workerConsumerGroup,
		})
	} else {
		// Legacy Kafka path
		var kErr error
		reader, kErr = newKafkaQueueReader(cfg)
		if kErr != nil {
			return fmt.Errorf("failed to create kafka reader: %w", kErr)
		}
	}
	reader = &closeOnceReader{queueReader: reader}
	defer func() { _ = reader.Close() }()

	state := &workerState{cfg: cfg, processor: processor}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopSignals, _ := watchSignals(ctx, cancel, syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	logJSON("info", "worker_start", map[string]any{
		"eventbus_type":  busType,
		"kafka_topic":    cfg.kafkaTopic,
		"consumer_group": cfg.workerConsumerGroup,
		"duckdb_path":    cfg.duckDBPath,
	})
	if err := state.run(ctx, reader); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}

	// Graceful shutdown: flush pending records before closing sinks
	logJSON("info", "worker_shutdown_begin", nil)
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer shutdownCancel()

	// Commit any remaining offsets before closing
	if err := reader.Close(); err != nil {
		logJSON("error", "worker_kafka_close_failed", map[string]any{"error": err.Error()})
	}

	for _, sink := range fanout.SinksForShutdown(primarySink, secondarySinks, fallbackSink) {
		if err := sink.Sink.Flush(shutdownCtx); err != nil {
			logJSON("error", "worker_sink_flush_failed", map[string]any{"sink": sink.Name, "error": err.Error()})
		}
		if err := sink.Sink.Close(shutdownCtx); err != nil {
			logJSON("error", "worker_sink_close_failed", map[string]any{"sink": sink.Name, "error": err.Error()})
		}
	}
	logJSON("info", "worker_shutdown_complete", nil)
	return nil
}

// watchSignals calls cancel when one of signals is delivered. The returned stop
// function unregisters signal delivery and blocks until the watching goroutine
// has exited. The goroutine also exits when ctx is canceled by another path or
// when stop is called, so it cannot be leaked when shutdown happens without a
// signal being delivered.
func watchSignals(ctx context.Context, cancel context.CancelFunc, signals ...os.Signal) (stop func(), exited <-chan struct{}) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, signals...)
	done := make(chan struct{})
	exitedCh := make(chan struct{})
	go func() {
		defer close(exitedCh)
		select {
		case <-quit:
			cancel()
		case <-ctx.Done():
		case <-done:
		}
	}()
	return func() {
		signal.Stop(quit)
		close(done)
		<-exitedCh
	}, exitedCh
}

// sleepWithContext waits for d or until ctx is done. It is a variable so tests
// can replace it with a deterministic implementation.
var sleepWithContext = sleepWithContextReal

func sleepWithContextReal(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// nextPollErrorBackoff grows the backoff exponentially but never past the cap.
func nextPollErrorBackoff(current time.Duration) time.Duration {
	if current >= workerPollErrorMaxBackoff {
		return workerPollErrorMaxBackoff
	}
	next := current * 2
	if next > workerPollErrorMaxBackoff {
		return workerPollErrorMaxBackoff
	}
	return next
}

type recordOutcome uint8

const (
	recordCommitted recordOutcome = iota
	recordNacked
	recordCanceled
)

func shouldCommitResult(result processing.Result) bool {
	if errors.Is(result.Err, context.Canceled) {
		return false
	}
	if result.Accepted && result.Err == nil {
		return true
	}
	if result.Accepted && result.Quarantined {
		return true
	}
	if result.Invalid {
		return true
	}
	if result.DLQWritten {
		return true
	}
	return false
}

func (s *workerState) shutdownCommitTimeout() time.Duration {
	if s.cfg.shutdownTimeout > 0 && s.cfg.shutdownTimeout < workerCommitTimeout {
		return s.cfg.shutdownTimeout
	}
	return workerCommitTimeout
}

func (s *workerState) shouldFlushCommitsByTime(lastFlush time.Time) bool {
	if s.cfg.workerCommitFlushInterval <= 0 {
		return false
	}
	return time.Since(lastFlush) >= s.cfg.workerCommitFlushInterval
}

func (s *workerState) flushCommits(reader queueReader, records []queueRecord, timeout time.Duration) {
	if len(records) == 0 {
		return
	}
	commitCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if reader != nil {
		if err := reader.CommitBatch(commitCtx, records); err != nil {
			logJSON("error", "worker_offset_commit_failed", map[string]any{"error": err.Error()})
		}
		return
	}
	for _, rec := range records {
		if rec.commit == nil {
			continue
		}
		if err := rec.commit(commitCtx); err != nil {
			logJSON("error", "worker_offset_commit_failed", map[string]any{"error": err.Error()})
		}
	}
}

func (s *workerState) run(ctx context.Context, reader queueReader) error {
	backoff := workerPollErrorBackoff
	nackBackoff := workerPollErrorBackoff
	var pendingCommits []queueRecord
	lastCommitFlush := time.Now()
	defer func() {
		if len(pendingCommits) > 0 {
			s.flushCommits(reader, pendingCommits, s.shutdownCommitTimeout())
			pendingCommits = nil
		}
	}()

	flushNow := func() {
		if len(pendingCommits) == 0 {
			return
		}
		s.flushCommits(reader, pendingCommits, workerCommitTimeout)
		pendingCommits = pendingCommits[:0]
		lastCommitFlush = time.Now()
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		records, err := reader.Poll(ctx, s.cfg.workerPollTimeout)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return err
			}
			logJSON("error", "worker_kafka_poll_failed", map[string]any{
				"error":      err.Error(),
				"backoff_ms": backoff.Milliseconds(),
			})
			// Wait before retrying so a persistent error cannot spin.
			if waitErr := sleepWithContext(ctx, backoff); waitErr != nil {
				return waitErr
			}
			backoff = nextPollErrorBackoff(backoff)
			continue
		}
		// A successful poll clears the consecutive-failure streak.
		backoff = workerPollErrorBackoff
		if len(records) == 0 {
			if len(pendingCommits) > 0 && s.shouldFlushCommitsByTime(lastCommitFlush) {
				flushNow()
			}
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		committedAny, batchAborted, batchErr := s.handleRecordsWithPending(ctx, reader, records, &pendingCommits, &lastCommitFlush)
		if batchErr != nil {
			return batchErr
		}
		if committedAny {
			nackBackoff = workerPollErrorBackoff
		}
		if len(pendingCommits) > 0 {
			shouldFlush := batchAborted ||
				s.cfg.workerCommitBatchSize <= 0 ||
				len(pendingCommits) >= s.cfg.workerCommitBatchSize ||
				s.shouldFlushCommitsByTime(lastCommitFlush)
			if shouldFlush {
				flushNow()
			}
		}
		if batchAborted {
			if waitErr := sleepWithContext(ctx, nackBackoff); waitErr != nil {
				return waitErr
			}
			nackBackoff = nextPollErrorBackoff(nackBackoff)
		}
	}
}

func (s *workerState) handleRecord(ctx context.Context, record queueRecord) recordOutcome {
	result := s.processor.Process(ctx, record.value)
	return s.handleRecordResult(ctx, record, result)
}

func (s *workerState) handleRecords(ctx context.Context, records []queueRecord) (committedAny bool, aborted bool, err error) {
	var pending []queueRecord
	lastFlush := time.Now()
	committedAny, aborted, err = s.handleRecordsWithPending(ctx, nil, records, &pending, &lastFlush)
	if len(pending) > 0 {
		s.flushCommits(nil, pending, workerCommitTimeout)
	}
	return committedAny, aborted, err
}

func (s *workerState) handleRecordsWithPending(
	ctx context.Context,
	reader queueReader,
	records []queueRecord,
	pendingCommits *[]queueRecord,
	lastCommitFlush *time.Time,
) (committedAny bool, aborted bool, err error) {
	if len(records) == 0 {
		return false, false, nil
	}
	rawEvents := make([][]byte, len(records))
	for i, record := range records {
		rawEvents[i] = record.value
	}
	results := s.processor.ProcessBatch(ctx, rawEvents)
	for i, record := range records {
		if ctx.Err() != nil {
			return committedAny, aborted, ctx.Err()
		}
		result := results[i]
		logRecordResult(result)
		if ctx.Err() != nil || errors.Is(result.Err, context.Canceled) {
			if ctx.Err() != nil {
				return committedAny, aborted, ctx.Err()
			}
			if record.abortBatchOnNack {
				return committedAny, true, nil
			}
			continue
		}
		if shouldCommitResult(result) {
			*pendingCommits = append(*pendingCommits, record)
			committedAny = true
			continue
		}
		// Flush any contiguously completed records before nacking/rewinding
		// so previously completed offsets are committed before any rewind.
		if len(*pendingCommits) > 0 {
			s.flushCommits(reader, *pendingCommits, workerCommitTimeout)
			*pendingCommits = (*pendingCommits)[:0]
			*lastCommitFlush = time.Now()
		}
		nackRecord(record, result)
		if record.abortBatchOnNack {
			return committedAny, true, nil
		}
	}
	return committedAny, false, nil
}

func logRecordResult(result processing.Result) {
	if result.Invalid {
		logJSON("warn", "worker_event_invalid", nil)
	}
	if failures := result.Outcome.FailureCount(); failures > 0 {
		logJSON("error", "worker_sink_write_failed", map[string]any{"failures": failures})
	}
	if result.Deduped {
		logJSON("info", "worker_event_deduped", nil)
	}
	if result.Err != nil {
		logJSON("error", "worker_event_process_failed", map[string]any{"error": result.Err.Error()})
	}
}

func nackRecord(record queueRecord, result processing.Result) {
	if record.nack == nil {
		return
	}
	cause := result.Err
	if cause == nil {
		cause = result.Outcome.FirstError()
	}
	if cause == nil {
		cause = errors.New("record processing failed")
	}
	nackCtx, cancel := context.WithTimeout(context.Background(), workerCommitTimeout)
	defer cancel()
	if err := record.nack(nackCtx, cause); err != nil {
		logJSON("error", "worker_record_nack_failed", map[string]any{"error": err.Error()})
	}
}

func (s *workerState) handleRecordResult(ctx context.Context, record queueRecord, result processing.Result) recordOutcome {
	logRecordResult(result)

	if ctx.Err() != nil || errors.Is(result.Err, context.Canceled) {
		return recordCanceled
	}

	if shouldCommitResult(result) {
		if record.commit == nil {
			return recordCommitted
		}
		commitCtx, cancel := context.WithTimeout(context.Background(), workerCommitTimeout)
		defer cancel()
		if err := record.commit(commitCtx); err != nil {
			logJSON("error", "worker_offset_commit_failed", map[string]any{"error": err.Error()})
		}
		return recordCommitted
	}

	nackRecord(record, result)
	return recordNacked
}

func logJSON(level, message string, fields map[string]any) {
	body := map[string]any{
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		"level":     level,
		"message":   message,
	}
	for k, v := range fields {
		body[k] = v
	}
	b, err := json.Marshal(body)
	if err != nil {
		log.Printf(`{"level":"error","message":"worker_log_encode_failed","error":"%s"}`, err.Error())
		return
	}
	log.Print(string(b))
}
