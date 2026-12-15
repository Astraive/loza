package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	processing "github.com/astraive/loza/collector/internal/processing"
)

const (
	maxSpoolReplayRecordBytes       = 16 * 1024 * 1024
	defaultSpoolRetryInitialBackoff = 50 * time.Millisecond
	defaultSpoolRetryMaxBackoff     = 5 * time.Second
	defaultSpoolCheckpointBatchSize = 64
	defaultSpoolCheckpointInterval  = 250 * time.Millisecond
)

type spoolProcessOutcome int

const (
	spoolOutcomeDone spoolProcessOutcome = iota
	spoolOutcomeRetry
	spoolOutcomeShutdown
)

var (
	errSpoolCapacity         = errors.New("spool capacity exceeded")
	errDeliveryQueueCapacity = errors.New("delivery queue bytes exceeded")
	errProcessorClosed       = errors.New("processor is closed")
	errSpoolClosed           = errors.New("spool is closed")
)

type spoolDelivery struct {
	payload     []byte
	startOffset int64
	endOffset   int64
	skip        bool
	owned       bool
	hasSlot     bool
}

type spoolPreparedRecord struct {
	payload []byte
	stored  []byte
	origIdx int
}

type spoolCommitRequest struct {
	records  []spoolPreparedRecord
	items    []spoolDelivery
	errs     []error
	seq      uint64
	hasSeq   bool
	isLeader bool
	done     chan struct{}
}

func (s *collectorState) initReliability() error {
	if s.config().reliabilityMode != "spool" && s.config().reliabilityMode != "hybrid" {
		return nil
	}
	s.ingestCtx, s.ingestCancel = context.WithCancel(context.Background())
	s.deliveryCtx, s.deliveryCancel = context.WithCancel(context.Background())
	s.ingestClosed = false
	if err := os.MkdirAll(s.config().spoolDir, 0o755); err != nil {
		return fmt.Errorf("mkdir spool dir: %w", err)
	}

	spoolPath := filepath.Join(s.config().spoolDir, s.config().spoolFile)
	f, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open spool file: %w", err)
	}
	s.spoolFile = f

	posFilePath := spoolPath + ".pos"
	s.spoolPosFile = posFilePath
	s.spoolBadFile = spoolPath + ".bad.ndjson"

	if err := s.loadSpoolPosition(); err != nil {
		logJSON("warn", "spool_position_load_failed", map[string]any{"error": err.Error()})
		s.spoolProcessedPos = 0
	}

	if st, err := f.Stat(); err == nil {
		currentSize := st.Size()
		s.spoolWriteOffset = currentSize
		s.spoolWriteOffsetInit = true
		s.metrics.spoolBytes.Store(currentSize)
		if currentSize > s.config().maxSpoolBytes {
			s.spoolHealthy.Store(false)
		} else if s.spoolProcessedPos >= currentSize {
			s.metrics.spoolBytes.Store(0)
			s.spoolHealthy.Store(true)
		} else {
			s.spoolHealthy.Store(true)
		}
	}

	s.spoolCommitCond = sync.NewCond(&s.spoolCommitMu)
	s.deliveryOrderCond = sync.NewCond(&s.deliveryOrderMu)
	queueSize := s.config().deliveryQueueSize
	if queueSize <= 0 {
		queueSize = 1
	}
	s.deliveryQueue = make(chan spoolDelivery, queueSize)
	s.deliverySlots = make(chan struct{}, queueSize)
	s.deliverySpace = make(chan struct{}, 1)
	s.deliveryStop = make(chan struct{})
	s.deliveryWG.Add(1)
	go s.deliveryWorker()

	if err := s.replaySpool(); err != nil {
		logJSON("error", "spool_replay_failed", map[string]any{"error": err.Error()})
	}

	return nil
}

func (s *collectorState) checkpointBatchSize() int {
	if s.spoolCheckpointBatchSize > 0 {
		return s.spoolCheckpointBatchSize
	}
	return defaultSpoolCheckpointBatchSize
}

func (s *collectorState) checkpointInterval() time.Duration {
	if s.spoolCheckpointInterval > 0 {
		return s.spoolCheckpointInterval
	}
	return defaultSpoolCheckpointInterval
}

func (s *collectorState) syncSpoolFileLocked() error {
	s.spoolFileSyncs.Add(1)
	if s.spoolSyncHook != nil {
		return s.spoolSyncHook(s.spoolFile)
	}
	return s.spoolFile.Sync()
}

func (s *collectorState) ensureSpoolWriteOffsetLocked() error {
	if s.spoolWriteOffsetInit {
		return nil
	}
	offset, err := s.spoolFile.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	s.spoolWriteOffset = offset
	s.spoolWriteOffsetInit = true
	return nil
}

func (s *collectorState) flushSpoolPositionLocked(now time.Time) error {
	if err := s.saveSpoolPosition(); err != nil {
		return err
	}
	s.spoolPosDirty = false
	s.spoolPosPendingCount = 0
	s.spoolPosLastSaved = now
	return nil
}

func (s *collectorState) loadSpoolPosition() error {
	posData, err := os.ReadFile(s.spoolPosFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var pos struct {
		ProcessedPos int64 `json:"processed_pos"`
		EventCount   int64 `json:"event_count"`
	}
	if err := json.Unmarshal(posData, &pos); err != nil {
		return err
	}
	if pos.ProcessedPos < 0 {
		pos.ProcessedPos = 0
	}
	s.spoolProcessedPos = pos.ProcessedPos
	s.metrics.spoolReplayCount.Store(pos.EventCount)
	return nil
}

func (s *collectorState) saveSpoolPosition() error {
	if s.spoolPosFile == "" {
		return nil
	}
	pos := struct {
		ProcessedPos int64 `json:"processed_pos"`
		EventCount   int64 `json:"event_count"`
	}{
		ProcessedPos: s.spoolProcessedPos,
		EventCount:   s.metrics.spoolReplayCount.Load(),
	}
	data, err := json.Marshal(pos)
	if err != nil {
		return err
	}
	tmpPath := s.spoolPosFile + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if s.config().spoolFsync {
		s.spoolPosSyncs.Add(1)
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		_ = os.Remove(s.spoolPosFile)
	}
	if err := os.Rename(tmpPath, s.spoolPosFile); err != nil {
		return err
	}
	if s.config().spoolFsync {
		dir, err := os.Open(filepath.Dir(s.spoolPosFile))
		if err != nil {
			return err
		}
		syncErr := dir.Sync()
		closeErr := dir.Close()
		if syncErr != nil {
			return syncErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	s.spoolPosSaves.Add(1)
	return nil
}

func (s *collectorState) cancelIngest() {
	if s.ingestCancel != nil {
		s.ingestCancel()
	}
}

func (s *collectorState) closeReliability() {
	s.closeOnce.Do(func() {
		// 1. Cancel ingest admission first without holding any mutex so all
		// producers blocked on deliverySpace or deliverySlots exit immediately.
		s.cancelIngest()

		// 2. Signal deliveryWorker retry backoff loops to exit so shutdown
		// does not stall on retry timers while keeping deliveryCtx active for
		// healthy in-flight and queued deliveries.
		if s.deliveryStop != nil {
			close(s.deliveryStop)
		}

		// 3. Stop accepting new group commits and wait for all in-flight commits to flush.
		s.spoolCommitMu.Lock()
		s.spoolClosing = true
		if s.spoolCommitCond == nil {
			s.spoolCommitCond = sync.NewCond(&s.spoolCommitMu)
		}
		for s.spoolCommitActive || len(s.spoolPending) > 0 {
			s.spoolCommitCond.Wait()
		}
		s.spoolCommitMu.Unlock()

		// 4. Wait for all committed groups to finish enqueueing into deliveryQueue
		// while deliveryWorker is still draining it.
		s.spoolMu.Lock()
		finalSeq := s.spoolNextCommitSeq
		s.spoolMu.Unlock()

		s.deliveryOrderMu.Lock()
		if s.deliveryOrderCond == nil {
			s.deliveryOrderCond = sync.NewCond(&s.deliveryOrderMu)
		}
		for s.deliveryNextSeq < finalSeq {
			s.deliveryOrderCond.Wait()
		}
		s.deliveryOrderMu.Unlock()

		// 5. Mark ingest closed and close deliveryQueue under enqueueMu so no
		// producer can send on a closed channel.
		s.enqueueMu.Lock()
		s.ingestClosed = true
		hasQueue := s.deliveryQueue != nil
		if hasQueue {
			close(s.deliveryQueue)
		}
		s.enqueueMu.Unlock()

		// 6. Wait for deliveryWorker to finish draining all already-enqueued
		// items while deliveryCtx remains active.
		if hasQueue {
			s.deliveryWG.Wait()
		}
		s.deliveryStop = nil

		// 7. Flush final .pos checkpoint before closing spool file and sinks.
		s.spoolMu.Lock()
		if s.spoolPosDirty && s.spoolFile != nil {
			if err := s.flushSpoolPositionLocked(time.Now()); err != nil {
				logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
			}
		}
		s.spoolMu.Unlock()

		// 8. Cancel deliveryCtx after deliveryWorker has exited.
		if s.deliveryCancel != nil {
			s.deliveryCancel()
		}

		// 5. Close spoolFile under spoolMu.
		s.spoolMu.Lock()
		if s.spoolFile != nil {
			if err := s.spoolFile.Close(); err != nil {
				logJSON("error", "spool_close_failed", map[string]any{"error": err.Error()})
			}
			s.spoolFile = nil
		}
		s.spoolMu.Unlock()

		// 6. Close processor under processorMu.
		// Hold the write lock for the whole teardown so it is mutually
		// exclusive with the RLock-held Process/WriteDLQ call sites. Closing
		// the processor while a request holds a reference to it would either
		// use an already-closed processor or race with its internal state.
		s.processorMu.Lock()
		if s.processor != nil {
			if err := s.processor.Close(); err != nil {
				logJSON("error", "processor_close_failed", map[string]any{"error": err.Error()})
			}
			s.processor = nil
		}
		s.processorClosed = true
		s.processorMu.Unlock()
	})
}

func prepareSpoolRecord(raw []byte, encKey string) (spoolPreparedRecord, error) {
	if encryptionEnabled(encKey) {
		enc, err := encryptBlob(raw, encKey)
		if err != nil {
			return spoolPreparedRecord{}, err
		}
		stored := append(enc, '\n')
		payload := make([]byte, len(raw))
		copy(payload, raw)
		return spoolPreparedRecord{
			payload: payload,
			stored:  stored,
		}, nil
	}
	buf := make([]byte, len(raw)+1)
	copy(buf, raw)
	buf[len(raw)] = '\n'
	return spoolPreparedRecord{
		payload: buf[:len(raw):len(raw)],
		stored:  buf,
	}, nil
}

func (s *collectorState) appendSpool(raw []byte) (spoolDelivery, error) {
	rec, err := prepareSpoolRecord(raw, s.config().storageEncryptionKey)
	if err != nil {
		return spoolDelivery{}, err
	}
	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()
	return s.appendPreparedSpoolLocked(rec)
}

func (s *collectorState) appendAndEnqueueSpool(ctx context.Context, raw []byte) error {
	errs := s.appendAndEnqueueSpoolBatch(ctx, [][]byte{raw})
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

func (s *collectorState) appendAndEnqueueSpoolBatch(ctx context.Context, raws [][]byte) []error {
	if len(raws) == 0 {
		return nil
	}
	errs := make([]error, len(raws))
	encKey := s.config().storageEncryptionKey
	prepared := make([]spoolPreparedRecord, 0, len(raws))

	// Validate, encrypt, and frame all records outside spoolMu.
	for i, raw := range raws {
		if err := s.validateDeliveryPayload(raw); err != nil {
			errs[i] = err
			continue
		}
		rec, err := prepareSpoolRecord(raw, encKey)
		if err != nil {
			errs[i] = err
			continue
		}
		rec.origIdx = i
		prepared = append(prepared, rec)
	}
	if len(prepared) == 0 {
		return errs
	}
	if s.deliveryQueue == nil {
		initErr := errors.New("delivery queue is not initialized")
		for _, rec := range prepared {
			errs[rec.origIdx] = initErr
		}
		return errs
	}

	// Reserve capacity for the first record before committing to spool so
	// request cancellation or shutdown aborts promptly without writing orphaned
	// records to disk while the delivery queue is saturated.
	firstSize := int64(len(prepared[0].payload))
	if err := s.reserveDeliveryCapacity(ctx, firstSize, false); err != nil {
		enqErr := fmt.Errorf("enqueue durable spool record: %w", err)
		for _, rec := range prepared {
			errs[rec.origIdx] = enqErr
		}
		return errs
	}

	req := &spoolCommitRequest{
		records: prepared,
		done:    make(chan struct{}),
	}
	if err := s.submitSpoolCommit(req); err != nil {
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(firstSize)
		for _, rec := range prepared {
			errs[rec.origIdx] = err
		}
		return errs
	}

	// Copy commit errors back and enqueue committed items in offset order outside spoolMu.
	if req.hasSeq {
		s.enqueueDeliveryOrdered(ctx, req.seq, req.items, req.errs, firstSize)
	} else {
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(firstSize)
	}
	for j, rec := range prepared {
		if req.errs[j] != nil {
			errs[rec.origIdx] = req.errs[j]
		}
	}
	return errs
}

func (s *collectorState) submitSpoolCommit(req *spoolCommitRequest) error {
	s.spoolCommitMu.Lock()
	if s.spoolClosing {
		s.spoolCommitMu.Unlock()
		return errSpoolClosed
	}
	s.spoolPending = append(s.spoolPending, req)
	if !s.spoolCommitActive {
		s.spoolCommitActive = true
		req.isLeader = true
		s.spoolCommitMu.Unlock()
	} else {
		s.spoolCommitMu.Unlock()
		<-req.done
		if !req.isLeader {
			return nil
		}
	}

	// Leader path: drain all currently pending requests into one group commit.
	s.spoolCommitMu.Lock()
	batch := s.spoolPending
	s.spoolPending = nil
	s.spoolCommitMu.Unlock()

	s.commitSpoolGroup(batch)

	// Hand off leadership if new requests arrived while we were committing,
	// otherwise mark the coordinator idle and wake any shutdown waiter.
	s.spoolCommitMu.Lock()
	if len(s.spoolPending) > 0 {
		nextLeader := s.spoolPending[0]
		nextLeader.isLeader = true
		close(nextLeader.done)
	} else {
		s.spoolCommitActive = false
		if s.spoolClosing && s.spoolCommitCond != nil {
			s.spoolCommitCond.Broadcast()
		}
	}
	s.spoolCommitMu.Unlock()

	for _, r := range batch {
		if r != req {
			close(r.done)
		}
	}
	return nil
}

func (s *collectorState) commitSpoolGroup(batch []*spoolCommitRequest) {
	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()

	if s.spoolFile == nil {
		initErr := errors.New("spool file is not initialized")
		for _, req := range batch {
			req.errs = make([]error, len(req.records))
			for j := range req.records {
				req.errs[j] = initErr
			}
		}
		return
	}

	if err := s.ensureSpoolWriteOffsetLocked(); err != nil {
		for _, req := range batch {
			req.errs = make([]error, len(req.records))
			for j := range req.records {
				req.errs[j] = err
			}
		}
		return
	}

	groupStartOffset := s.spoolWriteOffset
	cursorOffset := groupStartOffset
	cfg := s.config()
	maxSpoolBytes := cfg.maxSpoolBytes
	spoolFsync := cfg.spoolFsync

	s.spoolWriteBuf = s.spoolWriteBuf[:0]
	for _, req := range batch {
		req.items = make([]spoolDelivery, len(req.records))
		req.errs = make([]error, len(req.records))
		for j, rec := range req.records {
			unprocessedBytes := cursorOffset - s.spoolProcessedPos
			if unprocessedBytes < 0 {
				unprocessedBytes = cursorOffset
			}
			projectedBytes := unprocessedBytes + int64(len(rec.stored))
			if maxSpoolBytes > 0 && projectedBytes > maxSpoolBytes {
				req.errs[j] = fmt.Errorf(
					"%w: current=%d record=%d max=%d",
					errSpoolCapacity,
					unprocessedBytes,
					len(rec.stored),
					maxSpoolBytes,
				)
				continue
			}
			startOffset := cursorOffset
			endOffset := startOffset + int64(len(rec.stored))
			cursorOffset = endOffset
			s.spoolWriteBuf = append(s.spoolWriteBuf, rec.stored...)
			req.items[j] = spoolDelivery{
				payload:     rec.payload,
				startOffset: startOffset,
				endOffset:   endOffset,
				owned:       true,
			}
		}
	}

	if len(s.spoolWriteBuf) == 0 {
		return
	}

	rollback := func(writeErr error) {
		_ = s.spoolFile.Truncate(groupStartOffset)
		_, _ = s.spoolFile.Seek(groupStartOffset, io.SeekStart)
		s.spoolWriteOffset = groupStartOffset
		for _, req := range batch {
			for j := range req.items {
				if req.items[j].endOffset > req.items[j].startOffset {
					req.items[j] = spoolDelivery{}
					req.errs[j] = writeErr
				}
			}
		}
	}

	n, err := s.spoolFile.Write(s.spoolWriteBuf)
	if err != nil {
		rollback(err)
		return
	}
	if n != len(s.spoolWriteBuf) {
		rollback(io.ErrShortWrite)
		return
	}
	if spoolFsync {
		if err := s.syncSpoolFileLocked(); err != nil {
			rollback(err)
			return
		}
	}

	s.spoolWriteOffset = cursorOffset
	unprocessed := s.spoolWriteOffset - s.spoolProcessedPos
	if unprocessed < 0 {
		unprocessed = s.spoolWriteOffset
	}
	s.metrics.spoolBytes.Store(unprocessed)
	s.spoolHealthy.Store(true)

	for _, req := range batch {
		hasCommitted := false
		for j := range req.items {
			if req.items[j].endOffset > req.items[j].startOffset {
				hasCommitted = true
				break
			}
		}
		if hasCommitted {
			req.seq = s.spoolNextCommitSeq
			req.hasSeq = true
			s.spoolNextCommitSeq++
		}
	}
}

func (s *collectorState) enqueueDeliveryOrdered(ctx context.Context, seq uint64, items []spoolDelivery, errs []error, preReservedSize int64) {
	s.deliveryOrderMu.Lock()
	if s.deliveryOrderCond == nil {
		s.deliveryOrderCond = sync.NewCond(&s.deliveryOrderMu)
	}
	for s.deliveryNextSeq != seq {
		s.deliveryOrderCond.Wait()
	}
	s.deliveryOrderMu.Unlock()

	defer func() {
		s.deliveryOrderMu.Lock()
		s.deliveryNextSeq++
		s.deliveryOrderCond.Broadcast()
		s.deliveryOrderMu.Unlock()
	}()

	preReservedConsumed := false
	for j := range items {
		if errs[j] != nil || items[j].endOffset <= items[j].startOffset {
			if j == 0 && !preReservedConsumed {
				preReservedConsumed = true
				s.releaseDeliverySlot()
				s.releaseDeliveryBytes(preReservedSize)
			}
			continue
		}
		if j == 0 && !preReservedConsumed {
			preReservedConsumed = true
			if err := s.sendPreReservedDelivery(ctx, items[j], preReservedSize); err != nil {
				errs[j] = fmt.Errorf("enqueue durable spool record: %w", err)
			}
			continue
		}
		if err := s.enqueueOrderedFollowupDelivery(ctx, items[j]); err != nil {
			errs[j] = fmt.Errorf("enqueue durable spool record: %w", err)
		}
	}
	if !preReservedConsumed {
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(preReservedSize)
	}
}

func (s *collectorState) sendPreReservedDelivery(reqCtx context.Context, item spoolDelivery, reservedSize int64) error {
	if s.deliveryQueue == nil {
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(reservedSize)
		return errors.New("delivery queue is not initialized")
	}
	item.hasSlot = s.deliverySlots != nil
	reqDone := doneChannel(reqCtx)
	ingestDone := doneChannel(s.ingestCtx)
	select {
	case s.deliveryQueue <- item:
		return nil
	case <-reqDone:
		if item.hasSlot {
			s.releaseDeliverySlot()
		}
		s.releaseDeliveryBytes(reservedSize)
		return reqCtx.Err()
	case <-ingestDone:
		if item.hasSlot {
			s.releaseDeliverySlot()
		}
		s.releaseDeliveryBytes(reservedSize)
		return s.ingestCtx.Err()
	}
}

func (s *collectorState) enqueueOrderedFollowupDelivery(reqCtx context.Context, item spoolDelivery) error {
	if err := s.validateDeliveryPayloadForQueue(item); err != nil {
		return err
	}
	if s.deliveryQueue == nil {
		return errors.New("delivery queue is not initialized")
	}
	if err := checkIngestCanceled(reqCtx, s.ingestCtx); err != nil {
		return err
	}

	// Follow-up records in an already-committed batch hold the exclusive
	// deliveryNextSeq turn. Account their bytes in queueBytes without blocking
	// on deliverySpace so pre-spool waiters cannot starve the active sequence
	// holder; deliveryQueue capacity still applies backpressure.
	size := int64(len(item.payload))
	s.metrics.queueBytes.Add(size)

	item.hasSlot = false
	reqDone := doneChannel(reqCtx)
	ingestDone := doneChannel(s.ingestCtx)
	select {
	case s.deliveryQueue <- item:
		return nil
	case <-reqDone:
		s.releaseDeliveryBytes(size)
		return reqCtx.Err()
	case <-ingestDone:
		s.releaseDeliveryBytes(size)
		return s.ingestCtx.Err()
	}
}

func (s *collectorState) appendPreparedSpoolLocked(rec spoolPreparedRecord) (spoolDelivery, error) {
	if s.spoolFile == nil {
		return spoolDelivery{}, errors.New("spool file is not initialized")
	}
	if err := s.ensureSpoolWriteOffsetLocked(); err != nil {
		return spoolDelivery{}, err
	}

	startOffset := s.spoolWriteOffset
	unprocessedBytes := startOffset - s.spoolProcessedPos
	if unprocessedBytes < 0 {
		unprocessedBytes = startOffset
	}
	projectedBytes := unprocessedBytes + int64(len(rec.stored))
	if s.config().maxSpoolBytes > 0 && projectedBytes > s.config().maxSpoolBytes {
		return spoolDelivery{}, fmt.Errorf(
			"%w: current=%d record=%d max=%d",
			errSpoolCapacity,
			unprocessedBytes,
			len(rec.stored),
			s.config().maxSpoolBytes,
		)
	}

	n, err := s.spoolFile.Write(rec.stored)
	if err != nil {
		_ = s.spoolFile.Truncate(startOffset)
		_, _ = s.spoolFile.Seek(startOffset, io.SeekStart)
		return spoolDelivery{}, err
	}
	if n != len(rec.stored) {
		_ = s.spoolFile.Truncate(startOffset)
		_, _ = s.spoolFile.Seek(startOffset, io.SeekStart)
		return spoolDelivery{}, io.ErrShortWrite
	}
	if s.config().spoolFsync {
		if err := s.syncSpoolFileLocked(); err != nil {
			_ = s.spoolFile.Truncate(startOffset)
			_, _ = s.spoolFile.Seek(startOffset, io.SeekStart)
			return spoolDelivery{}, err
		}
	}

	s.spoolWriteOffset = startOffset + int64(n)
	s.metrics.spoolBytes.Store(projectedBytes)
	s.spoolHealthy.Store(true)
	return spoolDelivery{
		payload:     rec.payload,
		startOffset: startOffset,
		endOffset:   startOffset + int64(n),
		owned:       true,
	}, nil
}

func (s *collectorState) validateDeliveryPayload(raw []byte) error {
	if s.config().maxQueueBytes <= 0 || int64(len(raw)) <= s.config().maxQueueBytes {
		return nil
	}
	s.metrics.requestsThrottled.Add(1)
	s.metrics.sinkWriteErrors.Add(1)
	logJSON("warn", "delivery_queue_bytes_exceeded", map[string]any{
		"event_bytes": len(raw),
		"queue_bytes": s.metrics.queueBytes.Load(),
		"max_bytes":   s.config().maxQueueBytes,
	})
	err := fmt.Errorf("%w: event=%d max=%d", errDeliveryQueueCapacity, len(raw), s.config().maxQueueBytes)
	_ = s.maybeWriteDLQ(raw, err)
	return err
}

func doneChannel(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}

func checkIngestCanceled(reqCtx, ingestCtx context.Context) error {
	if reqCtx != nil {
		if err := reqCtx.Err(); err != nil {
			return err
		}
	}
	if ingestCtx != nil {
		if err := ingestCtx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *collectorState) reserveDeliveryBytes(reqCtx context.Context, size int64, allowOversizeWhenEmpty bool) error {
	ingestCtx := s.ingestCtx
	reqDone := doneChannel(reqCtx)
	ingestDone := doneChannel(ingestCtx)

	for {
		if err := checkIngestCanceled(reqCtx, ingestCtx); err != nil {
			return err
		}
		current := s.metrics.queueBytes.Load()
		maxBytes := s.config().maxQueueBytes
		withinLimit := maxBytes <= 0 || current+size <= maxBytes
		durableOversize := allowOversizeWhenEmpty && (current == 0 || len(s.deliveryQueue) == 0)
		if withinLimit || durableOversize {
			if s.metrics.queueBytes.CompareAndSwap(current, current+size) {
				if maxBytes > 0 && current+size < maxBytes && s.deliverySpace != nil {
					select {
					case s.deliverySpace <- struct{}{}:
					default:
					}
				}
				break
			}
			continue
		}

		select {
		case <-s.deliverySpace:
		case <-reqDone:
			return reqCtx.Err()
		case <-ingestDone:
			return ingestCtx.Err()
		}
	}
	return nil
}

func (s *collectorState) reserveDeliveryCapacity(reqCtx context.Context, size int64, allowOversizeWhenEmpty bool) error {
	if err := s.reserveDeliveryBytes(reqCtx, size, allowOversizeWhenEmpty); err != nil {
		return err
	}

	ingestCtx := s.ingestCtx
	reqDone := doneChannel(reqCtx)
	ingestDone := doneChannel(ingestCtx)
	if s.deliverySlots != nil {
		if err := checkIngestCanceled(reqCtx, ingestCtx); err != nil {
			s.releaseDeliveryBytes(size)
			return err
		}
		select {
		case s.deliverySlots <- struct{}{}:
		case <-reqDone:
			s.releaseDeliveryBytes(size)
			return reqCtx.Err()
		case <-ingestDone:
			s.releaseDeliveryBytes(size)
			return ingestCtx.Err()
		}
	}
	return nil
}

func (s *collectorState) releaseDeliverySlot() {
	if s.deliverySlots == nil {
		return
	}
	select {
	case <-s.deliverySlots:
	default:
	}
}

func (s *collectorState) enqueueDelivery(item spoolDelivery) error {
	if !item.owned && len(item.payload) > 0 {
		item.payload = append([]byte(nil), item.payload...)
		item.owned = true
	}
	return s.enqueueDeliveryOwned(context.Background(), item)
}

func (s *collectorState) enqueueDeliveryOwned(ctx context.Context, item spoolDelivery) error {
	if err := s.validateDeliveryPayloadForQueue(item); err != nil {
		return err
	}
	if s.deliveryQueue == nil {
		return errors.New("delivery queue is not initialized")
	}

	size := int64(len(item.payload))
	allowOversize := item.endOffset > item.startOffset
	if err := s.reserveDeliveryCapacity(ctx, size, allowOversize); err != nil {
		return err
	}

	if s.deliverySlots == nil {
		ingestDone := doneChannel(s.ingestCtx)
		select {
		case s.deliveryQueue <- item:
			return nil
		case <-ingestDone:
			s.releaseDeliveryBytes(size)
			return s.ingestCtx.Err()
		}
	}

	item.hasSlot = true
	s.enqueueMu.Lock()
	if s.ingestClosed {
		s.enqueueMu.Unlock()
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(size)
		return context.Canceled
	}
	s.deliveryQueue <- item
	s.enqueueMu.Unlock()
	return nil
}

func (s *collectorState) validateDeliveryPayloadForQueue(item spoolDelivery) error {
	if item.endOffset > item.startOffset {
		return nil
	}
	return s.validateDeliveryPayload(item.payload)
}

func (s *collectorState) releaseDeliveryBytes(size int64) {
	s.metrics.queueBytes.Add(-size)
	if s.deliverySpace == nil {
		return
	}
	select {
	case s.deliverySpace <- struct{}{}:
	default:
	}
}

const maxSpoolDeliveryBatchSize = 100

func (s *collectorState) deliveryWorker() {
	defer s.deliveryWG.Done()
	ticker := time.NewTicker(s.checkpointInterval())
	defer ticker.Stop()
	for {
		select {
		case first, ok := <-s.deliveryQueue:
			if !ok {
				return
			}
			batch := make([]spoolDelivery, 0, maxSpoolDeliveryBatchSize)
			batch = append(batch, first)
		drain:
			for len(batch) < maxSpoolDeliveryBatchSize {
				select {
				case item, ok := <-s.deliveryQueue:
					if !ok {
						break drain
					}
					batch = append(batch, item)
				default:
					break drain
				}
			}

			for _, item := range batch {
				if item.hasSlot {
					s.releaseDeliverySlot()
				}
				s.releaseDeliveryBytes(int64(len(item.payload)))
			}
			if !s.deliverSpoolBatch(batch) {
				return
			}
		case now := <-ticker.C:
			s.maybeFlushSpoolPosition(now)
		}
	}
}

func (s *collectorState) maybeFlushSpoolPosition(now time.Time) {
	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()
	if !s.spoolPosDirty || s.spoolFile == nil {
		return
	}
	if !s.spoolPosLastSaved.IsZero() && now.Sub(s.spoolPosLastSaved) < s.checkpointInterval() {
		return
	}
	if err := s.flushSpoolPositionLocked(now); err != nil {
		logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
	}
}

func (s *collectorState) spoolRetryBackoffBounds() (time.Duration, time.Duration) {
	cfg := s.config()
	initial := cfg.retryInitialBackoff
	if initial <= 0 {
		initial = defaultSpoolRetryInitialBackoff
	}
	maxBackoff := cfg.retryMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultSpoolRetryMaxBackoff
	}
	if maxBackoff < initial {
		maxBackoff = initial
	}
	return initial, maxBackoff
}

func (s *collectorState) retrySpoolItem(item spoolDelivery) bool {
	return s.deliverSpoolItemLoop(item, true)
}

func (s *collectorState) deliverSpoolItemLoop(item spoolDelivery, waitBeforeFirst bool) bool {
	initial, maxBackoff := s.spoolRetryBackoffBounds()
	backoff := initial
	if waitBeforeFirst {
		if !s.waitSpoolRetryBackoff(backoff) {
			return false
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
	for {
		switch s.processSpoolEvent(item) {
		case spoolOutcomeDone:
			return true
		case spoolOutcomeShutdown:
			return false
		case spoolOutcomeRetry:
			if !s.waitSpoolRetryBackoff(backoff) {
				return false
			}
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (s *collectorState) waitSpoolRetryBackoff(d time.Duration) bool {
	ctx := s.deliveryCtx
	var ctxDone <-chan struct{}
	if ctx != nil {
		if ctx.Err() != nil {
			return false
		}
		ctxDone = ctx.Done()
	}
	stop := s.deliveryStop
	if stop != nil {
		select {
		case <-stop:
			return false
		default:
		}
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctxDone:
		return false
	case <-stop:
		return false
	}
}

func (s *collectorState) deliverSpoolBatch(batch []spoolDelivery) bool {
	if s.deliveryCtx != nil && s.deliveryCtx.Err() != nil {
		return false
	}

	deliverRaws := make([][]byte, 0, len(batch))
	for _, item := range batch {
		if !item.skip {
			deliverRaws = append(deliverRaws, item.payload)
		}
	}

	if len(deliverRaws) == 0 {
		for _, item := range batch {
			s.markSpoolDelivered(item)
		}
		return true
	}

	ctx := s.deliveryCtx
	if ctx == nil {
		ctx = context.Background()
	}

	initial, maxBackoff := s.spoolRetryBackoffBounds()
	backoff := initial
	var results []processing.Result
	for {
		var err error
		results, err = s.processBatchWithProcessor(ctx, deliverRaws)
		if err == nil {
			break
		}
		if errors.Is(err, errProcessorClosed) || (s.deliveryCtx != nil && s.deliveryCtx.Err() != nil) {
			return false
		}
		s.metrics.sinkWriteErrors.Add(int64(len(deliverRaws)))
		s.sinkHealthy.Store(false)
		logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": err.Error()})
		if !s.waitSpoolRetryBackoff(backoff) {
			return false
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}

	di := 0
	for _, item := range batch {
		if item.skip {
			s.markSpoolDelivered(item)
			continue
		}
		result := results[di]
		di++
		switch s.handleSpoolResult(item, result) {
		case spoolOutcomeDone:
		case spoolOutcomeShutdown:
			return false
		case spoolOutcomeRetry:
			if !s.retrySpoolItem(item) {
				return false
			}
		}
	}
	return true
}

func (s *collectorState) processSpoolEvent(item spoolDelivery) spoolProcessOutcome {
	if item.skip {
		s.markSpoolDelivered(item)
		return spoolOutcomeDone
	}
	if s.deliveryCtx != nil && s.deliveryCtx.Err() != nil {
		return spoolOutcomeShutdown
	}
	ctx := s.deliveryCtx
	if ctx == nil {
		ctx = context.Background()
	}
	result, err := s.processWithProcessor(ctx, item.payload)
	if err != nil {
		if errors.Is(err, errProcessorClosed) || (s.deliveryCtx != nil && s.deliveryCtx.Err() != nil) {
			return spoolOutcomeShutdown
		}
		s.metrics.sinkWriteErrors.Add(1)
		s.sinkHealthy.Store(false)
		logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": err.Error()})
		return spoolOutcomeRetry
	}
	return s.handleSpoolResult(item, result)
}

func (s *collectorState) handleSpoolResult(item spoolDelivery, result processing.Result) spoolProcessOutcome {
	if failures := result.Outcome.FailureCount(); failures > 0 {
		s.metrics.sinkWriteErrors.Add(int64(failures))
	}

	if result.Quarantined {
		if result.QuarantineErr == nil {
			s.markSpoolDelivered(item)
			return spoolOutcomeDone
		}
		logJSON("error", "spool_quarantine_failed", map[string]any{"error": result.QuarantineErr.Error()})
		if s.deliveryCtx != nil && s.deliveryCtx.Err() != nil {
			return spoolOutcomeShutdown
		}
		return spoolOutcomeRetry
	}

	if result.Err == nil {
		s.sinkHealthy.Store(true)
		s.markSpoolDelivered(item)
		return spoolOutcomeDone
	}

	if result.DLQWritten {
		s.sinkHealthy.Store(false)
		logJSON("error", "spool_delivery_failed", map[string]any{"error": result.Err.Error()})
		s.markSpoolDelivered(item)
		return spoolOutcomeDone
	}

	if (s.deliveryCtx != nil && s.deliveryCtx.Err() != nil) || errors.Is(result.Err, errProcessorClosed) {
		return spoolOutcomeShutdown
	}

	s.sinkHealthy.Store(false)
	logJSON("error", "spool_delivery_failed", map[string]any{"error": result.Err.Error()})

	if errors.Is(result.Err, processing.ErrDedupeUnavailable) {
		return spoolOutcomeRetry
	}

	if result.DLQErr != nil {
		return spoolOutcomeRetry
	}

	dlqErr := s.maybeWriteDLQ(item.payload, result.Err)
	if dlqErr == nil {
		s.markSpoolDelivered(item)
		return spoolOutcomeDone
	}
	if errors.Is(dlqErr, errProcessorClosed) {
		return spoolOutcomeShutdown
	}
	return spoolOutcomeRetry
}

func (s *collectorState) maybeWriteDLQ(raw []byte, err error) error {
	s.processorMu.RLock()
	if s.processorClosed {
		s.processorMu.RUnlock()
		return errProcessorClosed
	}
	proc := s.processor
	if proc != nil {
		// Keep the read lock across the write so a concurrent teardown (which
		// takes the write lock) cannot close the processor out from under us.
		dlqErr := proc.WriteDLQ(raw, err)
		s.processorMu.RUnlock()
		return dlqErr
	}
	s.processorMu.RUnlock()

	if initErr := s.ensureProcessor(); initErr != nil {
		logJSON("error", "collector_dlq_processor_not_initialized", map[string]any{"error": initErr.Error()})
		return initErr
	}
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed || s.processor == nil {
		return errProcessorClosed
	}
	return s.processor.WriteDLQ(raw, err)
}

func (s *collectorState) markSpoolDelivered(item spoolDelivery) {
	if item.endOffset <= item.startOffset {
		return
	}

	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()

	if s.spoolFile == nil {
		return
	}
	if item.startOffset != s.spoolProcessedPos {
		logJSON("warn", "spool_checkpoint_gap", map[string]any{
			"expected_offset": s.spoolProcessedPos,
			"record_start":    item.startOffset,
			"record_end":      item.endOffset,
		})
		return
	}

	if err := s.ensureSpoolWriteOffsetLocked(); err != nil {
		logJSON("error", "spool_truncate_seek_failed", map[string]any{"error": err.Error()})
		return
	}
	currentSize := s.spoolWriteOffset
	if item.endOffset > currentSize {
		logJSON("error", "spool_checkpoint_out_of_bounds", map[string]any{
			"record_end":   item.endOffset,
			"current_size": currentSize,
		})
		return
	}

	s.spoolProcessedPos = item.endOffset
	if s.spoolProcessedPos < currentSize || s.spoolReplaying {
		remaining := currentSize - s.spoolProcessedPos
		if remaining < 0 {
			remaining = 0
		}
		s.metrics.spoolBytes.Store(remaining)
		s.spoolPosDirty = true
		s.spoolPosPendingCount++
		now := time.Now()
		if s.spoolPosLastSaved.IsZero() {
			s.spoolPosLastSaved = now
		}
		if s.spoolPosPendingCount >= s.checkpointBatchSize() || now.Sub(s.spoolPosLastSaved) >= s.checkpointInterval() {
			if err := s.flushSpoolPositionLocked(now); err != nil {
				logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
			}
		}
		return
	}

	_ = s.truncateSpoolLocked()
}

func (s *collectorState) truncateSpoolLocked() error {
	if err := s.spoolFile.Truncate(0); err != nil {
		logJSON("error", "spool_truncate_failed", map[string]any{"error": err.Error()})
		return fmt.Errorf("truncate spool: %w", err)
	}
	if err := s.spoolFile.Sync(); err != nil {
		logJSON("error", "spool_truncate_sync_failed", map[string]any{"error": err.Error()})
		return fmt.Errorf("sync truncated spool: %w", err)
	}
	if _, err := s.spoolFile.Seek(0, io.SeekStart); err != nil {
		logJSON("error", "spool_rewind_failed", map[string]any{"error": err.Error()})
		return fmt.Errorf("rewind truncated spool: %w", err)
	}
	s.spoolWriteOffset = 0
	s.spoolWriteOffsetInit = true
	s.spoolProcessedPos = 0
	s.metrics.spoolBytes.Store(0)
	s.spoolPosDirty = true
	if err := s.flushSpoolPositionLocked(time.Now()); err != nil {
		logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
		return fmt.Errorf("save reset spool position: %w", err)
	}
	return nil
}

func (s *collectorState) replaySpool() (retErr error) {
	s.spoolMu.Lock()
	if s.spoolFile == nil {
		s.spoolMu.Unlock()
		return nil
	}

	spoolFile := s.spoolFile
	fileInfo, err := spoolFile.Stat()
	if err != nil {
		s.spoolMu.Unlock()
		return err
	}
	currentSize := fileInfo.Size()

	if s.spoolProcessedPos >= currentSize {
		prevPos := s.spoolProcessedPos
		if currentSize > 0 {
			if err := s.truncateSpoolLocked(); err != nil {
				s.spoolMu.Unlock()
				return err
			}
		} else if s.spoolProcessedPos != 0 {
			s.spoolWriteOffset = 0
			s.spoolWriteOffsetInit = true
			s.spoolProcessedPos = 0
			s.metrics.spoolBytes.Store(0)
			if err := s.flushSpoolPositionLocked(time.Now()); err != nil {
				logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
				s.spoolMu.Unlock()
				return fmt.Errorf("save reset spool position: %w", err)
			}
		} else {
			s.spoolWriteOffset = 0
			s.spoolWriteOffsetInit = true
			s.metrics.spoolBytes.Store(0)
		}
		s.spoolMu.Unlock()
		logJSON("info", "spool_already_processed", map[string]any{
			"processed_pos": prevPos,
			"current_size":  currentSize,
		})
		return nil
	}

	if !s.spoolWriteOffsetInit {
		s.spoolWriteOffset = currentSize
		s.spoolWriteOffsetInit = true
	}
	replayStart := s.spoolProcessedPos
	s.spoolReplaying = true
	s.spoolMu.Unlock()

	defer func() {
		s.spoolMu.Lock()
		defer s.spoolMu.Unlock()
		s.spoolReplaying = false
		if s.spoolFile == nil {
			return
		}
		st, statErr := s.spoolFile.Stat()
		if statErr != nil {
			logJSON("error", "spool_stat_failed", map[string]any{"error": statErr.Error()})
			if retErr == nil {
				retErr = fmt.Errorf("stat spool after replay: %w", statErr)
			}
			return
		}
		if st.Size() > 0 && s.spoolProcessedPos >= st.Size() {
			if err := s.truncateSpoolLocked(); err != nil && retErr == nil {
				retErr = err
			}
		}
	}()

	nextOffset := replayStart
	replayCount := int64(0)
	skippedCount := int64(0)
	section := io.NewSectionReader(spoolFile, replayStart, currentSize-replayStart)
	sc := bufio.NewScanner(section)
	maxRecordBytes := int(s.config().maxEventBytes)
	if maxRecordBytes <= 0 || maxRecordBytes > maxSpoolReplayRecordBytes {
		maxRecordBytes = maxSpoolReplayRecordBytes
	}
	buf := make([]byte, 0, min(maxRecordBytes, 1024*1024))
	sc.Buffer(buf, maxRecordBytes)

	for sc.Scan() {
		rawLine := sc.Bytes()
		storedBytes := int64(len(rawLine) + 1)
		if remaining := currentSize - nextOffset; storedBytes > remaining {
			storedBytes = remaining
		}
		item := spoolDelivery{
			startOffset: nextOffset,
			endOffset:   nextOffset + storedBytes,
		}
		nextOffset = item.endOffset

		line := bytes.TrimSpace(rawLine)
		if len(line) == 0 {
			item.skip = true
			if err := s.enqueueDelivery(item); err != nil {
				return fmt.Errorf("enqueue skipped spool record: %w", err)
			}
			skippedCount++
			continue
		}

		decoded := append([]byte(nil), line...)
		quarantineReason := ""
		if encryptionEnabled(s.config().storageEncryptionKey) {
			plain, err := decryptBlob(decoded, s.config().storageEncryptionKey)
			if err != nil {
				logJSON("warn", "spool_replay_decrypt_failed", map[string]any{
					"error":        err.Error(),
					"start_offset": item.startOffset,
				})
				quarantineReason = "decryption_failed"
			} else {
				decoded = plain
			}
		}
		if quarantineReason == "" && !json.Valid(decoded) {
			quarantineReason = "invalid_spool_record"
		}
		if quarantineReason != "" {
			s.quarantineBadSpoolLine(decoded, quarantineReason)
			item.skip = true
			if err := s.enqueueDelivery(item); err != nil {
				return fmt.Errorf("enqueue invalid spool record: %w", err)
			}
			skippedCount++
			continue
		}

		item.payload = decoded
		item.owned = true
		if err := s.enqueueDeliveryOwned(context.Background(), item); err != nil {
			return fmt.Errorf("enqueue spool replay: %w", err)
		}
		replayCount++
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("scan spool replay: %w", err)
	}

	totalReplayCount := s.metrics.spoolReplayCount.Add(replayCount)
	logJSON("info", "spool_replay_completed", map[string]any{
		"replayed":    replayCount,
		"skipped":     skippedCount,
		"from_pos":    replayStart,
		"total_count": totalReplayCount,
	})

	return nil
}

func (s *collectorState) quarantineBadSpoolLine(raw []byte, reason string) {
	if s.spoolBadFile == "" || len(bytes.TrimSpace(raw)) == 0 {
		return
	}
	entry := map[string]any{
		"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		"reason":    reason,
		"raw":       string(raw),
	}
	encoded, err := json.Marshal(entry)
	if err != nil {
		logJSON("error", "spool_quarantine_encode_failed", map[string]any{"error": err.Error()})
		return
	}
	f, err := os.OpenFile(s.spoolBadFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		logJSON("error", "spool_quarantine_open_failed", map[string]any{"error": err.Error()})
		return
	}
	defer f.Close()
	if _, err := f.Write(append(encoded, '\n')); err != nil {
		logJSON("error", "spool_quarantine_write_failed", map[string]any{"error": err.Error()})
	}
}
