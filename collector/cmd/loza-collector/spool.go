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
	"time"
)

const maxSpoolReplayRecordBytes = 16 * 1024 * 1024

var (
	errSpoolCapacity         = errors.New("spool capacity exceeded")
	errDeliveryQueueCapacity = errors.New("delivery queue bytes exceeded")
	errProcessorClosed       = errors.New("processor is closed")
)

type spoolDelivery struct {
	payload     []byte
	startOffset int64
	endOffset   int64
	skip        bool
}

func (s *collectorState) initReliability() error {
	if s.config().reliabilityMode != "spool" && s.config().reliabilityMode != "hybrid" {
		return nil
	}
	s.ingestCtx, s.ingestCancel = context.WithCancel(context.Background())
	s.deliveryCtx, s.deliveryCancel = context.WithCancel(context.Background())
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

	queueSize := s.config().deliveryQueueSize
	if queueSize <= 0 {
		queueSize = 1
	}
	s.enqueueMu.Lock()
	s.ingestClosed = false
	s.deliveryQueue = make(chan spoolDelivery, queueSize)
	s.deliverySlots = make(chan struct{}, queueSize)
	s.deliverySpace = make(chan struct{}, 1)
	s.enqueueMu.Unlock()

	s.deliveryWG.Add(1)
	go s.deliveryWorker()

	if err := s.replaySpool(); err != nil {
		logJSON("error", "spool_replay_failed", map[string]any{"error": err.Error()})
	}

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
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.spoolPosFile); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(s.spoolPosFile))
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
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

		// 2. Mark ingest closed and close deliveryQueue under enqueueMu so no
		// producer can send on a closed channel.
		s.enqueueMu.Lock()
		s.ingestClosed = true
		queue := s.deliveryQueue
		if queue != nil {
			close(queue)
		}
		s.enqueueMu.Unlock()

		// 3. Wait for deliveryWorker to finish draining all already-enqueued
		// items while deliveryCtx remains active.
		if queue != nil {
			s.deliveryWG.Wait()
		}

		// 4. Cancel deliveryCtx after deliveryWorker has exited.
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

func (s *collectorState) appendSpool(raw []byte) (spoolDelivery, error) {
	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()
	return s.appendSpoolLocked(raw)
}

func (s *collectorState) appendAndEnqueueSpool(ctx context.Context, raw []byte) error {
	if err := s.validateDeliveryPayload(raw); err != nil {
		return err
	}
	if s.deliveryQueue == nil {
		return errors.New("delivery queue is not initialized")
	}

	size := int64(len(raw))
	if err := s.reserveDeliveryCapacity(ctx, size, false); err != nil {
		return fmt.Errorf("enqueue durable spool record: %w", err)
	}

	s.enqueueMu.Lock()
	if s.ingestClosed {
		s.enqueueMu.Unlock()
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(size)
		return fmt.Errorf("enqueue durable spool record: %w", context.Canceled)
	}

	s.spoolMu.Lock()
	item, err := s.appendSpoolLocked(raw)
	s.spoolMu.Unlock()
	if err != nil {
		s.enqueueMu.Unlock()
		s.releaseDeliverySlot()
		s.releaseDeliveryBytes(size)
		return err
	}

	// The caller holds a deliverySlots permit, so sending to deliveryQueue
	// cannot block while enqueueMu guarantees strict ascending disk offsets.
	s.deliveryQueue <- item
	s.enqueueMu.Unlock()
	return nil
}

func (s *collectorState) appendSpoolLocked(raw []byte) (spoolDelivery, error) {
	if s.spoolFile == nil {
		return spoolDelivery{}, errors.New("spool file is not initialized")
	}

	record := append([]byte(nil), raw...)
	if encryptionEnabled(s.config().storageEncryptionKey) {
		var err error
		record, err = encryptBlob(record, s.config().storageEncryptionKey)
		if err != nil {
			return spoolDelivery{}, err
		}
	}
	stored := append(record, '\n')

	startOffset, err := s.spoolFile.Seek(0, io.SeekEnd)
	if err != nil {
		return spoolDelivery{}, err
	}
	unprocessedBytes := startOffset - s.spoolProcessedPos
	if unprocessedBytes < 0 {
		unprocessedBytes = startOffset
	}
	projectedBytes := unprocessedBytes + int64(len(stored))
	if s.config().maxSpoolBytes > 0 && projectedBytes > s.config().maxSpoolBytes {
		return spoolDelivery{}, fmt.Errorf(
			"%w: current=%d record=%d max=%d",
			errSpoolCapacity,
			unprocessedBytes,
			len(stored),
			s.config().maxSpoolBytes,
		)
	}

	n, err := s.spoolFile.Write(stored)
	if err != nil {
		_ = s.spoolFile.Truncate(startOffset)
		return spoolDelivery{}, err
	}
	if n != len(stored) {
		_ = s.spoolFile.Truncate(startOffset)
		return spoolDelivery{}, io.ErrShortWrite
	}
	if s.config().spoolFsync {
		if err := s.spoolFile.Sync(); err != nil {
			_ = s.spoolFile.Truncate(startOffset)
			_, _ = s.spoolFile.Seek(0, io.SeekEnd)
			return spoolDelivery{}, err
		}
	}

	s.metrics.spoolBytes.Store(projectedBytes)
	s.spoolHealthy.Store(true)
	return spoolDelivery{
		payload:     append([]byte(nil), raw...),
		startOffset: startOffset,
		endOffset:   startOffset + int64(n),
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
	s.maybeWriteDLQ(raw, err)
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

func (s *collectorState) reserveDeliveryCapacity(reqCtx context.Context, size int64, allowOversizeWhenEmpty bool) error {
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
		durableOversize := allowOversizeWhenEmpty && current == 0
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
	item.payload = append([]byte(nil), item.payload...)
	if err := s.validateDeliveryPayloadForQueue(item); err != nil {
		return err
	}
	if s.deliveryQueue == nil {
		return errors.New("delivery queue is not initialized")
	}

	size := int64(len(item.payload))
	allowOversize := item.endOffset > item.startOffset
	if err := s.reserveDeliveryCapacity(context.Background(), size, allowOversize); err != nil {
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
	s.enqueueMu.Lock()
	queue := s.deliveryQueue
	s.enqueueMu.Unlock()
	if queue == nil {
		return
	}
	for {
		first, ok := <-queue
		if !ok {
			return
		}
		batch := make([]spoolDelivery, 0, maxSpoolDeliveryBatchSize)
		batch = append(batch, first)
	drain:
		for len(batch) < maxSpoolDeliveryBatchSize {
			select {
			case item, ok := <-queue:
				if !ok {
					break drain
				}
				batch = append(batch, item)
			default:
				break drain
			}
		}

		for _, item := range batch {
			s.releaseDeliverySlot()
			s.releaseDeliveryBytes(int64(len(item.payload)))
		}
		if !s.processSpoolBatch(batch) {
			return
		}
	}
}

func (s *collectorState) spoolRetryBackoffBounds() (time.Duration, time.Duration) {
	cfg := s.config()
	initial := cfg.retryInitialBackoff
	if initial <= 0 {
		initial = 50 * time.Millisecond
	}
	maxBackoff := cfg.retryMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = time.Second
	}
	if maxBackoff < initial {
		maxBackoff = initial
	}
	return initial, maxBackoff
}

func (s *collectorState) waitForSpoolRetry(d time.Duration) bool {
	ingestCtx := s.ingestCtx
	deliveryCtx := s.deliveryCtx
	if ingestCtx == nil && deliveryCtx == nil {
		return false
	}
	var ingestDone, deliveryDone <-chan struct{}
	if ingestCtx != nil {
		if ingestCtx.Err() != nil {
			return false
		}
		ingestDone = ingestCtx.Done()
	}
	if deliveryCtx != nil {
		if deliveryCtx.Err() != nil {
			return false
		}
		deliveryDone = deliveryCtx.Done()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ingestDone:
		return false
	case <-deliveryDone:
		return false
	case <-timer.C:
		return true
	}
}

func (s *collectorState) processSpoolEvent(item spoolDelivery) bool {
	return s.processSpoolBatch([]spoolDelivery{item})
}

func (s *collectorState) processSpoolBatch(batch []spoolDelivery) bool {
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
	backoff, maxBackoff := s.spoolRetryBackoffBounds()
	results, err := s.processBatchWithProcessor(ctx, deliverRaws)
	if err != nil {
		s.sinkHealthy.Store(false)
		logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": err.Error()})
		for i, item := range batch {
			if item.skip {
				s.markSpoolDelivered(item)
				continue
			}
			s.metrics.sinkWriteErrors.Add(1)
			if s.maybeWriteDLQ(item.payload, err) {
				s.markSpoolDelivered(item)
				continue
			}
			if errors.Is(err, errProcessorClosed) || !s.waitForSpoolRetry(backoff) {
				return false
			}
			if !s.retrySpoolEvent(item, min(backoff*2, maxBackoff), maxBackoff) {
				return false
			}
			if i+1 < len(batch) {
				return s.processSpoolBatch(batch[i+1:])
			}
			return true
		}
		return true
	}

	di := 0
	for _, item := range batch {
		if item.skip {
			s.markSpoolDelivered(item)
			continue
		}
		result := results[di]
		di++
		if failures := result.Outcome.FailureCount(); failures > 0 {
			s.metrics.sinkWriteErrors.Add(int64(failures))
		}
		if result.Err == nil {
			s.sinkHealthy.Store(true)
			s.markSpoolDelivered(item)
			continue
		}

		s.sinkHealthy.Store(false)
		logJSON("error", "spool_delivery_failed", map[string]any{"error": result.Err.Error()})
		if result.DLQWritten || s.maybeWriteDLQ(item.payload, result.Err) {
			s.markSpoolDelivered(item)
			continue
		}
		if !s.waitForSpoolRetry(backoff) {
			return false
		}
		if !s.retrySpoolEvent(item, min(backoff*2, maxBackoff), maxBackoff) {
			return false
		}
	}
	return true
}

func (s *collectorState) retrySpoolEvent(item spoolDelivery, backoff, maxBackoff time.Duration) bool {
	raw := item.payload
	for {
		ctx := s.deliveryCtx
		if ctx == nil {
			ctx = context.Background()
		}
		result, err := s.processWithProcessor(ctx, raw)
		if err != nil {
			s.metrics.sinkWriteErrors.Add(1)
			s.sinkHealthy.Store(false)
			logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": err.Error()})
			if s.maybeWriteDLQ(raw, err) {
				s.markSpoolDelivered(item)
				return true
			}
			if errors.Is(err, errProcessorClosed) || !s.waitForSpoolRetry(backoff) {
				return false
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		if failures := result.Outcome.FailureCount(); failures > 0 {
			s.metrics.sinkWriteErrors.Add(int64(failures))
		}

		if result.Err == nil {
			s.sinkHealthy.Store(true)
			s.markSpoolDelivered(item)
			return true
		}

		s.sinkHealthy.Store(false)
		logJSON("error", "spool_delivery_failed", map[string]any{"error": result.Err.Error()})
		if result.DLQWritten || s.maybeWriteDLQ(raw, result.Err) {
			s.markSpoolDelivered(item)
			return true
		}
		if !s.waitForSpoolRetry(backoff) {
			return false
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (s *collectorState) maybeWriteDLQ(raw []byte, err error) bool {
	s.processorMu.RLock()
	if s.processorClosed {
		s.processorMu.RUnlock()
		return false
	}
	proc := s.processor
	if proc != nil {
		// Keep the read lock across the write so a concurrent teardown (which
		// takes the write lock) cannot close the processor out from under us.
		written := proc.WriteDLQ(raw, err)
		s.processorMu.RUnlock()
		return written
	}
	s.processorMu.RUnlock()

	if initErr := s.ensureProcessor(); initErr != nil {
		logJSON("error", "collector_dlq_processor_not_initialized", map[string]any{"error": initErr.Error()})
		return false
	}
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed || s.processor == nil {
		return false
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

	fileInfo, err := s.spoolFile.Stat()
	if err != nil {
		logJSON("error", "spool_stat_failed", map[string]any{"error": err.Error()})
		return
	}
	currentSize := fileInfo.Size()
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
		if err := s.saveSpoolPosition(); err != nil {
			logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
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
	s.spoolProcessedPos = 0
	s.metrics.spoolBytes.Store(0)
	if err := s.saveSpoolPosition(); err != nil {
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
			s.spoolProcessedPos = 0
			s.metrics.spoolBytes.Store(0)
			if err := s.saveSpoolPosition(); err != nil {
				logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
				s.spoolMu.Unlock()
				return fmt.Errorf("save reset spool position: %w", err)
			}
		} else {
			s.metrics.spoolBytes.Store(0)
		}
		s.spoolMu.Unlock()
		logJSON("info", "spool_already_processed", map[string]any{
			"processed_pos": prevPos,
			"current_size":  currentSize,
		})
		return nil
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
		if err := s.enqueueDelivery(item); err != nil {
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
