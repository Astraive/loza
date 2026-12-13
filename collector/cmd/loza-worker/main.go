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
}

type queueReader interface {
	Poll(context.Context, time.Duration) ([]queueRecord, error)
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
	sinks     []processing.NamedSink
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

	primarySink, err := duckdb.New(duckdb.Config{
		DB:              db,
		Driver:          cfg.duckDBDriver,
		Table:           cfg.duckDBTable,
		StoreRaw:        cfg.duckDBStoreRaw,
		RawColumn:       cfg.duckDBRawColumn,
		Schema:          cfg.duckDBSchema,
		BatchSize:       cfg.duckDBBatchSize,
		FlushInterval:   cfg.duckDBFlushInterval,
		WriterLoop:      cfg.duckDBWriterLoop,
		WriterQueueSize: cfg.duckDBWriterQueueSize,
		EncryptRaw:      true,
		EncryptKey:      cfg.storageEncryptionKey,
	})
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

	activeSinks := fanout.SinksForShutdown(primarySink, secondarySinks, fallbackSink)
	state := &workerState{cfg: cfg, processor: processor, sinks: activeSinks}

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

func (s *workerState) run(ctx context.Context, reader queueReader) error {
	backoff := workerPollErrorBackoff
	nackBackoff := workerPollErrorBackoff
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
		committed, batchAborted, _ := s.processBatch(ctx, records)
		if committed > 0 {
			nackBackoff = workerPollErrorBackoff
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if batchAborted {
			if waitErr := sleepWithContext(ctx, nackBackoff); waitErr != nil {
				return waitErr
			}
			nackBackoff = nextPollErrorBackoff(nackBackoff)
		}
	}
}

func (s *workerState) flushTimeout() time.Duration {
	if s.cfg.shutdownTimeout > 0 {
		return s.cfg.shutdownTimeout
	}
	return workerCommitTimeout
}

func (s *workerState) flushSinks() error {
	if len(s.sinks) == 0 {
		return nil
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), s.flushTimeout())
	defer cancel()
	for _, sink := range s.sinks {
		if sink.Sink == nil {
			continue
		}
		if err := sink.Sink.Flush(flushCtx); err != nil {
			logJSON("error", "worker_sink_flush_failed", map[string]any{"sink": sink.Name, "error": err.Error()})
			return err
		}
	}
	return nil
}

func (s *workerState) commitRecord(record queueRecord) {
	if record.commit == nil {
		return
	}
	commitCtx, cancel := context.WithTimeout(context.Background(), workerCommitTimeout)
	defer cancel()
	if err := record.commit(commitCtx); err != nil {
		logJSON("error", "worker_offset_commit_failed", map[string]any{"error": err.Error()})
	}
}

func (s *workerState) nackRecord(record queueRecord, reason error) {
	if record.nack == nil {
		return
	}
	nackCtx, cancel := context.WithTimeout(context.Background(), workerCommitTimeout)
	defer cancel()
	if err := record.nack(nackCtx, reason); err != nil {
		logJSON("error", "worker_record_nack_failed", map[string]any{"error": err.Error()})
	}
}

func (s *workerState) nackBatchTail(records []queueRecord, reason error) bool {
	aborted := false
	for _, rec := range records {
		s.nackRecord(rec, reason)
		if rec.abortBatchOnNack {
			aborted = true
			break
		}
	}
	return aborted
}

func (s *workerState) processBatch(ctx context.Context, records []queueRecord) (committed int, batchAborted bool, lastOutcome recordOutcome) {
	if len(records) == 0 {
		return 0, false, recordCommitted
	}

	pendingCommits := make([]queueRecord, 0, len(records))
	needsFlush := false
	var failErr error
	failIndex := -1

	if len(records) > 1 && s.processor.SupportsBatchDelivery() {
		if ctx.Err() != nil {
			return 0, false, recordCanceled
		}
		raws := make([][]byte, len(records))
		for i, record := range records {
			raws[i] = record.value
		}
		results := s.processor.ProcessBatch(ctx, raws)
		for i, record := range records {
			if ctx.Err() != nil {
				lastOutcome = recordCanceled
				break
			}
			outcome, delivered, err := s.handleRecordResult(ctx, record, results[i])
			lastOutcome = outcome
			if outcome == recordCanceled {
				if ctx.Err() != nil {
					break
				}
				if record.abortBatchOnNack {
					batchAborted = true
					break
				}
				continue
			}
			if outcome == recordNacked {
				failErr = err
				failIndex = i
				break
			}
			pendingCommits = append(pendingCommits, record)
			if delivered {
				needsFlush = true
			}
		}
	} else {
		for i, record := range records {
			if ctx.Err() != nil {
				lastOutcome = recordCanceled
				break
			}
			outcome, delivered, err := s.processRecord(ctx, record)
			lastOutcome = outcome
			if outcome == recordCanceled {
				if ctx.Err() != nil {
					break
				}
				if record.abortBatchOnNack {
					batchAborted = true
					break
				}
				continue
			}
			if outcome == recordNacked {
				failErr = err
				failIndex = i
				break
			}
			pendingCommits = append(pendingCommits, record)
			if delivered {
				needsFlush = true
			}
		}
	}

	if len(pendingCommits) > 0 {
		if needsFlush {
			if flushErr := s.flushSinks(); flushErr != nil {
				lastOutcome = recordNacked
				if ctx.Err() == nil {
					if s.nackBatchTail(records, flushErr) {
						batchAborted = true
					}
				}
				return 0, batchAborted, lastOutcome
			}
		}
		for _, rec := range pendingCommits {
			s.commitRecord(rec)
			committed++
		}
	}

	if failIndex >= 0 && ctx.Err() == nil {
		reason := failErr
		if reason == nil {
			reason = errors.New("record processing failed")
		}
		if s.nackBatchTail(records[failIndex:], reason) {
			batchAborted = true
		}
	}

	return committed, batchAborted, lastOutcome
}

func (s *workerState) processRecord(ctx context.Context, record queueRecord) (outcome recordOutcome, delivered bool, err error) {
	result := s.processor.Process(ctx, record.value)
	return s.handleRecordResult(ctx, record, result)
}

func (s *workerState) handleRecordResult(ctx context.Context, record queueRecord, result processing.Result) (outcome recordOutcome, delivered bool, err error) {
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

	if ctx.Err() != nil || errors.Is(result.Err, context.Canceled) {
		cancelErr := ctx.Err()
		if cancelErr == nil {
			cancelErr = result.Err
		}
		return recordCanceled, false, cancelErr
	}

	if shouldCommitResult(result) {
		delivered = result.Accepted && !result.Quarantined && !result.Deduped && result.Err == nil
		return recordCommitted, delivered, nil
	}

	cause := result.Err
	if cause == nil {
		cause = result.Outcome.FirstError()
	}
	if cause == nil {
		cause = errors.New("record processing failed")
	}
	return recordNacked, false, cause
}

func (s *workerState) handleRecord(ctx context.Context, record queueRecord) recordOutcome {
	_, _, outcome := s.processBatch(ctx, []queueRecord{record})
	return outcome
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
