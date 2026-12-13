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

const (
	maxSpoolReplayRecordBytes       = 16 * 1024 * 1024
	defaultSpoolCheckpointBatchSize = 256
	defaultSpoolCheckpointInterval  = 250 * time.Millisecond
)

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

type spoolCommitRequest struct {
	raws            [][]byte
	stored          [][]byte
	preErrs         []error
	withEnqueueTurn bool

	items    []spoolDelivery
	itemErrs []error
	err      error
	myTurn   chan struct{}
	nextTurn chan struct{}
	hasTurn  bool

	done chan struct{}
}

type spoolDeliveryMark struct {
	advanced  bool
	truncated bool
}

func (s *collectorState) deliveryContext() context.Context {
	if s.deliveryCtx != nil {
		return s.deliveryCtx
	}
	return context.Background()
}
func (s *collectorState) initReliability() error {
	if s.config().reliabilityMode != "spool" && s.config().reliabilityMode != "hybrid" {
		return nil
	}
	s.ingestCtx, s.ingestCancel = context.WithCancel(context.Background())
	s.deliveryCtx, s.deliveryCancel = context.WithCancel(context.Background())
	closedTurn := make(chan struct{})
	close(closedTurn)
	s.enqueueTail = closedTurn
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
		s.spoolPosPersisted.Store(0)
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
	s.deliveryQueue = make(chan spoolDelivery, queueSize)
	s.deliverySlots = make(chan struct{}, queueSize)
	s.deliverySpace = make(chan struct{}, 1)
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
			s.spoolPosPersisted.Store(0)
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
	s.spoolPosPersisted.Store(pos.ProcessedPos)
	s.metrics.spoolReplayCount.Store(pos.EventCount)
	return nil
}

func (s *collectorState) saveSpoolPosition() error {
	s.spoolMu.Lock()
	pos := s.spoolProcessedPos
	s.spoolMu.Unlock()
	if err := s.saveSpoolPositionValue(pos); err != nil {
		return err
	}
	s.spoolPosPersisted.Store(pos)
	return nil
}

func (s *collectorState) saveSpoolPositionValue(processedPos int64) error {
	if s.spoolPosFile == "" {
		return nil
	}
	s.spoolPosMu.Lock()
	defer s.spoolPosMu.Unlock()

	pos := struct {
		ProcessedPos int64 `json:"processed_pos"`
		EventCount   int64 `json:"event_count"`
	}{
		ProcessedPos: processedPos,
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

func (s *collectorState) flushSpoolPosition() error {
	s.spoolMu.Lock()
	pos := s.spoolProcessedPos
	s.spoolMu.Unlock()
	if err := s.saveSpoolPositionValue(pos); err != nil {
		logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
		return err
	}
	s.spoolPosPersisted.Store(pos)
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
		// producers blocked on enqueue turns, deliverySpace, or deliverySlots
		// exit immediately.
		s.cancelIngest()

		// 2. Mark ingest closed and close deliveryQueue under enqueueMu so no
		// producer can send on a closed channel.
		s.enqueueMu.Lock()
		s.ingestClosed = true
		hasQueue := s.deliveryQueue != nil
		if hasQueue {
			close(s.deliveryQueue)
		}
		s.enqueueMu.Unlock()

		// 3. Wait for deliveryWorker to finish draining all already-enqueued
		// items while deliveryCtx remains active and flush the final .pos checkpoint.
		if hasQueue {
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
	req := s.commitSpoolBatch([][]byte{raw}, false)
	if req.err != nil {
		return spoolDelivery{}, req.err
	}
	if len(req.itemErrs) > 0 && req.itemErrs[0] != nil {
		return spoolDelivery{}, req.itemErrs[0]
	}
	if len(req.items) == 0 {
		return spoolDelivery{}, errors.New("spool append produced no record")
	}
	return req.items[0], nil
}

func (s *collectorState) appendAndEnqueueSpool(ctx context.Context, raw []byte) error {
	errs := s.appendAndEnqueueSpoolBatch(ctx, [][]byte{raw})
	if len(errs) == 0 {
		return nil
	}
	return errs[0]
}

func (s *collectorState) appendAndEnqueueSpoolBatch(ctx context.Context, raws [][]byte) []error {
	if len(raws) == 0 {
		return nil
	}
	errs := make([]error, len(raws))
	validIndices := make([]int, 0, len(raws))
	validRaws := make([][]byte, 0, len(raws))

	for i, raw := range raws {
		if err := s.validateDeliveryPayload(raw); err != nil {
			errs[i] = err
			continue
		}
		validIndices = append(validIndices, i)
		validRaws = append(validRaws, raw)
	}
	if len(validRaws) == 0 {
		return errs
	}

	if s.deliveryQueue == nil {
		err := errors.New("delivery queue is not initialized")
		for _, idx := range validIndices {
			errs[idx] = err
		}
		return errs
	}

	// Wait for delivery capacity before writing to the spool so request
	// cancellation or shutdown under backpressure exits promptly without
	// writing orphaned records to disk. Release the probe immediately before
	// committing so no goroutine holds a slot or byte budget while waiting on
	// an earlier batch's enqueue turn (preventing AB-BA deadlocks when
	// batch size exceeds deliveryQueueSize).
	firstSize := int64(len(validRaws[0]))
	if err := s.reserveDeliveryCapacity(ctx, firstSize, false); err != nil {
		enqueueErr := fmt.Errorf("enqueue durable spool record: %w", err)
		for _, idx := range validIndices {
			errs[idx] = enqueueErr
		}
		return errs
	}
	s.releaseDeliverySlot()
	s.releaseDeliveryBytes(firstSize)

	req := s.commitSpoolBatch(validRaws, true)
	if req.err != nil {
		for _, idx := range validIndices {
			errs[idx] = req.err
		}
		return errs
	}
	for j, idx := range validIndices {
		if j < len(req.itemErrs) && req.itemErrs[j] != nil {
			errs[idx] = req.itemErrs[j]
		}
	}
	if !req.hasTurn {
		return errs
	}

	defer close(req.nextTurn)

	ingestDone := doneChannel(s.ingestCtx)
	select {
	case <-req.myTurn:
	case <-ingestDone:
		enqueueErr := fmt.Errorf("enqueue durable spool record: %w", s.ingestCtx.Err())
		for j, idx := range validIndices {
			if errs[idx] == nil && req.items[j].endOffset > req.items[j].startOffset {
				errs[idx] = enqueueErr
			}
		}
		return errs
	}

	if s.ingestCtx != nil {
		if err := s.ingestCtx.Err(); err != nil {
			enqueueErr := fmt.Errorf("enqueue durable spool record: %w", err)
			for j, idx := range validIndices {
				if errs[idx] == nil && req.items[j].endOffset > req.items[j].startOffset {
					errs[idx] = enqueueErr
				}
			}
			return errs
		}
	}

	for j, idx := range validIndices {
		if errs[idx] != nil {
			continue
		}
		item := req.items[j]
		if item.endOffset <= item.startOffset {
			continue
		}
		itemSize := int64(len(item.payload))
		if err := s.reserveDeliveryCapacity(context.Background(), itemSize, true); err != nil {
			enqueueErr := fmt.Errorf("enqueue durable spool record: %w", err)
			for k := j; k < len(validIndices); k++ {
				kIdx := validIndices[k]
				if errs[kIdx] == nil && req.items[k].endOffset > req.items[k].startOffset {
					errs[kIdx] = enqueueErr
				}
			}
			break
		}
		if err := s.sendReservedDelivery(item, itemSize); err != nil {
			enqueueErr := fmt.Errorf("enqueue durable spool record: %w", err)
			for k := j; k < len(validIndices); k++ {
				kIdx := validIndices[k]
				if errs[kIdx] == nil && req.items[k].endOffset > req.items[k].startOffset {
					errs[kIdx] = enqueueErr
				}
			}
			break
		}
	}
	return errs
}

func (s *collectorState) commitSpoolBatch(raws [][]byte, withEnqueueTurn bool) *spoolCommitRequest {
	cfg := s.config()
	encEnabled := encryptionEnabled(cfg.storageEncryptionKey)
	stored := make([][]byte, len(raws))
	preErrs := make([]error, len(raws))
	for i, raw := range raws {
		record := append([]byte(nil), raw...)
		if encEnabled {
			var err error
			record, err = encryptBlob(record, cfg.storageEncryptionKey)
			if err != nil {
				preErrs[i] = err
				continue
			}
		}
		stored[i] = append(record, '\n')
	}

	req := &spoolCommitRequest{
		raws:            raws,
		stored:          stored,
		preErrs:         preErrs,
		withEnqueueTurn: withEnqueueTurn,
		done:            make(chan struct{}),
	}

	s.spoolCommitMu.Lock()
	s.spoolCommitQueue = append(s.spoolCommitQueue, req)
	if s.spoolCommitActive {
		s.spoolCommitMu.Unlock()
		<-req.done
		return req
	}
	s.spoolCommitActive = true
	s.spoolCommitMu.Unlock()

	s.runSpoolGroupCommitLeader()
	<-req.done
	return req
}

func (s *collectorState) runSpoolGroupCommitLeader() {
	for {
		s.spoolCommitMu.Lock()
		if len(s.spoolCommitQueue) == 0 {
			s.spoolCommitActive = false
			s.spoolCommitMu.Unlock()
			return
		}
		wave := s.spoolCommitQueue
		s.spoolCommitQueue = nil
		s.spoolCommitMu.Unlock()

		s.commitSpoolWave(wave)
	}
}

func (s *collectorState) commitSpoolWave(wave []*spoolCommitRequest) {
	defer func() {
		for _, req := range wave {
			close(req.done)
		}
	}()

	s.spoolMu.Lock()
	defer s.spoolMu.Unlock()
	if s.spoolFile == nil {
		err := errors.New("spool file is not initialized")
		for _, req := range wave {
			req.err = err
		}
		return
	}

	startOffset, err := s.spoolFile.Seek(0, io.SeekEnd)
	if err != nil {
		for _, req := range wave {
			req.err = err
		}
		return
	}

	cfg := s.config()
	unprocessedBytes := startOffset - s.spoolProcessedPos
	if unprocessedBytes < 0 {
		unprocessedBytes = startOffset
	}

	totalToWrite := int64(0)
	for _, req := range wave {
		req.items = make([]spoolDelivery, len(req.raws))
		req.itemErrs = make([]error, len(req.raws))
		for i, rec := range req.stored {
			if req.preErrs[i] != nil {
				req.itemErrs[i] = req.preErrs[i]
				continue
			}
			if len(rec) == 0 {
				continue
			}
			projected := unprocessedBytes + totalToWrite + int64(len(rec))
			if cfg.maxSpoolBytes > 0 && projected > cfg.maxSpoolBytes {
				req.itemErrs[i] = fmt.Errorf(
					"%w: current=%d record=%d max=%d",
					errSpoolCapacity,
					unprocessedBytes+totalToWrite,
					len(rec),
					cfg.maxSpoolBytes,
				)
				continue
			}
			totalToWrite += int64(len(rec))
		}
	}

	if totalToWrite == 0 {
		return
	}

	buf := make([]byte, 0, totalToWrite)
	cursor := startOffset
	for _, req := range wave {
		for i, rec := range req.stored {
			if len(rec) == 0 || req.itemErrs[i] != nil {
				continue
			}
			recStart := cursor
			recEnd := cursor + int64(len(rec))
			buf = append(buf, rec...)
			req.items[i] = spoolDelivery{
				payload:     append([]byte(nil), req.raws[i]...),
				startOffset: recStart,
				endOffset:   recEnd,
			}
			cursor = recEnd
		}
	}

	n, err := s.spoolFile.Write(buf)
	if err != nil {
		_ = s.spoolFile.Truncate(startOffset)
		_, _ = s.spoolFile.Seek(0, io.SeekEnd)
		for _, req := range wave {
			req.err = err
			req.items = nil
		}
		return
	}
	if n != len(buf) {
		_ = s.spoolFile.Truncate(startOffset)
		_, _ = s.spoolFile.Seek(0, io.SeekEnd)
		for _, req := range wave {
			req.err = io.ErrShortWrite
			req.items = nil
		}
		return
	}

	if cfg.spoolFsync {
		if err := s.spoolFile.Sync(); err != nil {
			_ = s.spoolFile.Truncate(startOffset)
			_, _ = s.spoolFile.Seek(0, io.SeekEnd)
			for _, req := range wave {
				req.err = err
				req.items = nil
			}
			return
		}
		s.spoolFsyncs.Add(1)
	}

	s.metrics.spoolBytes.Store(unprocessedBytes + totalToWrite)
	s.spoolHealthy.Store(true)

	// Assign strict offset-ordered enqueue turns while holding spoolMu so
	// concurrent callers enqueue into deliveryQueue in exact file offset order.
	for _, req := range wave {
		if !req.withEnqueueTurn {
			continue
		}
		hasCommitted := false
		for _, item := range req.items {
			if item.endOffset > item.startOffset {
				hasCommitted = true
				break
			}
		}
		if !hasCommitted {
			continue
		}
		if s.enqueueTail == nil {
			closedTurn := make(chan struct{})
			close(closedTurn)
			s.enqueueTail = closedTurn
		}
		req.myTurn = s.enqueueTail
		req.nextTurn = make(chan struct{})
		s.enqueueTail = req.nextTurn
		req.hasTurn = true
	}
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

func (s *collectorState) sendReservedDelivery(item spoolDelivery, size int64) error {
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

	return s.sendReservedDelivery(item, size)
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

type spoolBatchMark struct {
	advanced  int
	truncated bool
}

func (m *spoolBatchMark) record(outcome spoolDeliveryMark) {
	if outcome.truncated {
		m.advanced = 0
		m.truncated = true
	} else if outcome.advanced {
		m.advanced++
	}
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

func (s *collectorState) deliveryWorker() {
	defer s.deliveryWG.Done()

	batchSize := s.checkpointBatchSize()
	ticker := time.NewTicker(s.checkpointInterval())
	defer ticker.Stop()

	pendingCheckpoints := 0
	dirtyPos := false

	flushFinal := func() {
		s.spoolMu.Lock()
		currentPos := s.spoolProcessedPos
		s.spoolMu.Unlock()
		if dirtyPos || s.spoolPosPersisted.Load() != currentPos {
			_ = s.flushSpoolPosition()
		}
	}

	for {
		select {
		case first, ok := <-s.deliveryQueue:
			if !ok {
				flushFinal()
				return
			}
			drainLimit := maxSpoolDeliveryBatchSize
			if remaining := batchSize - pendingCheckpoints; remaining > 0 && remaining < drainLimit {
				drainLimit = remaining
			}
			batch := make([]spoolDelivery, 0, drainLimit)
			batch = append(batch, first)
			closed := false
		drain:
			for len(batch) < drainLimit {
				select {
				case item, ok := <-s.deliveryQueue:
					if !ok {
						closed = true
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
			batchMark := s.processSpoolBatch(batch)
			if batchMark.truncated {
				pendingCheckpoints = 0
				dirtyPos = false
			}
			if batchMark.advanced > 0 {
				pendingCheckpoints += batchMark.advanced
				dirtyPos = true
				if pendingCheckpoints >= batchSize {
					if err := s.flushSpoolPosition(); err == nil {
						pendingCheckpoints = 0
						dirtyPos = false
					}
				}
			}
			if closed {
				flushFinal()
				return
			}
		case <-ticker.C:
			if dirtyPos {
				if err := s.flushSpoolPosition(); err == nil {
					pendingCheckpoints = 0
					dirtyPos = false
				}
			}
		}
	}
}

func (s *collectorState) processSpoolEvent(item spoolDelivery) spoolDeliveryMark {
	mark := s.processSpoolBatch([]spoolDelivery{item})
	return spoolDeliveryMark{
		advanced:  mark.advanced > 0,
		truncated: mark.truncated,
	}
}

func (s *collectorState) processSpoolBatch(batch []spoolDelivery) spoolBatchMark {
	var mark spoolBatchMark
	deliverRaws := make([][]byte, 0, len(batch))
	for _, item := range batch {
		if !item.skip {
			deliverRaws = append(deliverRaws, item.payload)
		}
	}

	if len(deliverRaws) == 0 {
		for _, item := range batch {
			mark.record(s.markSpoolDelivered(item))
		}
		return mark
	}

	ctx := s.deliveryContext()
	results, err := s.processBatchWithProcessor(ctx, deliverRaws)
	if err != nil {
		s.sinkHealthy.Store(false)
		logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": err.Error()})
		for _, item := range batch {
			if item.skip {
				mark.record(s.markSpoolDelivered(item))
				continue
			}
			s.metrics.sinkWriteErrors.Add(1)
			// DLQ fallback for pipeline init failure
			s.maybeWriteDLQ(item.payload, err)
		}
		return mark
	}

	di := 0
	for _, item := range batch {
		if item.skip {
			mark.record(s.markSpoolDelivered(item))
			continue
		}
		result := results[di]
		di++
		if failures := result.Outcome.FailureCount(); failures > 0 {
			s.metrics.sinkWriteErrors.Add(int64(failures))
		}
		if result.Err != nil {
			s.sinkHealthy.Store(false)
			logJSON("error", "spool_delivery_failed", map[string]any{"error": result.Err.Error()})
			s.maybeWriteDLQ(item.payload, result.Err)
			continue
		}
		s.sinkHealthy.Store(true)
		mark.record(s.markSpoolDelivered(item))
	}
	return mark
}

func (s *collectorState) maybeWriteDLQ(raw []byte, err error) {
	s.processorMu.RLock()
	if s.processorClosed {
		s.processorMu.RUnlock()
		return
	}
	proc := s.processor
	if proc != nil {
		// Keep the read lock across the write so a concurrent teardown (which
		// takes the write lock) cannot close the processor out from under us.
		proc.WriteDLQ(raw, err)
		s.processorMu.RUnlock()
		return
	}
	s.processorMu.RUnlock()

	if initErr := s.ensureProcessor(); initErr != nil {
		logJSON("error", "collector_dlq_processor_not_initialized", map[string]any{"error": initErr.Error()})
		return
	}
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	if s.processorClosed || s.processor == nil {
		return
	}
	s.processor.WriteDLQ(raw, err)
}

func (s *collectorState) markSpoolDelivered(item spoolDelivery) spoolDeliveryMark {
	if item.endOffset <= item.startOffset {
		return spoolDeliveryMark{}
	}

	s.spoolMu.Lock()
	if s.spoolFile == nil {
		s.spoolMu.Unlock()
		return spoolDeliveryMark{}
	}
	if item.startOffset != s.spoolProcessedPos {
		logJSON("warn", "spool_checkpoint_gap", map[string]any{
			"expected_offset": s.spoolProcessedPos,
			"record_start":    item.startOffset,
			"record_end":      item.endOffset,
		})
		s.spoolMu.Unlock()
		return spoolDeliveryMark{}
	}

	fileInfo, err := s.spoolFile.Stat()
	if err != nil {
		logJSON("error", "spool_stat_failed", map[string]any{"error": err.Error()})
		s.spoolMu.Unlock()
		return spoolDeliveryMark{}
	}
	currentSize := fileInfo.Size()
	if item.endOffset > currentSize {
		logJSON("error", "spool_checkpoint_out_of_bounds", map[string]any{
			"record_end":   item.endOffset,
			"current_size": currentSize,
		})
		s.spoolMu.Unlock()
		return spoolDeliveryMark{}
	}

	s.spoolProcessedPos = item.endOffset
	if s.spoolProcessedPos < currentSize || s.spoolReplaying {
		remaining := currentSize - s.spoolProcessedPos
		if remaining < 0 {
			remaining = 0
		}
		s.metrics.spoolBytes.Store(remaining)
		s.spoolMu.Unlock()
		return spoolDeliveryMark{advanced: true}
	}

	// Spool is fully caught up (spoolProcessedPos >= currentSize) and not replaying.
	// If a non-zero checkpoint was previously persisted to disk, reset .pos to 0
	// outside spoolMu BEFORE truncating so a crash can never leave .pos > fileSize.
	if s.spoolPosPersisted.Load() > 0 {
		s.spoolMu.Unlock()
		if err := s.saveSpoolPositionValue(0); err != nil {
			logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
			return spoolDeliveryMark{advanced: true}
		}
		s.spoolPosPersisted.Store(0)

		s.spoolMu.Lock()
		if s.spoolFile == nil {
			s.spoolMu.Unlock()
			return spoolDeliveryMark{advanced: true}
		}
		fileInfo, err = s.spoolFile.Stat()
		if err != nil {
			logJSON("error", "spool_stat_failed", map[string]any{"error": err.Error()})
			s.spoolMu.Unlock()
			return spoolDeliveryMark{advanced: true}
		}
		currentSize = fileInfo.Size()
		if s.spoolProcessedPos < currentSize || s.spoolReplaying {
			remaining := currentSize - s.spoolProcessedPos
			if remaining < 0 {
				remaining = 0
			}
			s.metrics.spoolBytes.Store(remaining)
			s.spoolMu.Unlock()
			return spoolDeliveryMark{advanced: true}
		}
	}

	if err := s.truncateSpoolLocked(); err != nil {
		s.spoolMu.Unlock()
		return spoolDeliveryMark{advanced: true}
	}
	s.spoolMu.Unlock()
	return spoolDeliveryMark{advanced: true, truncated: true}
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
			if s.spoolPosPersisted.Load() > 0 || prevPos > 0 {
				s.spoolMu.Unlock()
				if err := s.saveSpoolPositionValue(0); err != nil {
					logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
					return fmt.Errorf("save reset spool position: %w", err)
				}
				s.spoolPosPersisted.Store(0)
				s.spoolMu.Lock()
			}
			if s.spoolFile != nil {
				if err := s.truncateSpoolLocked(); err != nil {
					s.spoolMu.Unlock()
					return err
				}
			}
			s.spoolMu.Unlock()
		} else if s.spoolProcessedPos != 0 {
			s.spoolProcessedPos = 0
			s.metrics.spoolBytes.Store(0)
			s.spoolMu.Unlock()
			if err := s.saveSpoolPositionValue(0); err != nil {
				logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
				return fmt.Errorf("save reset spool position: %w", err)
			}
			s.spoolPosPersisted.Store(0)
		} else {
			s.metrics.spoolBytes.Store(0)
			s.spoolMu.Unlock()
		}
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
		s.spoolReplaying = false
		if s.spoolFile == nil {
			s.spoolMu.Unlock()
			return
		}
		st, statErr := s.spoolFile.Stat()
		if statErr != nil {
			s.spoolMu.Unlock()
			logJSON("error", "spool_stat_failed", map[string]any{"error": statErr.Error()})
			if retErr == nil {
				retErr = fmt.Errorf("stat spool after replay: %w", statErr)
			}
			return
		}
		if st.Size() <= 0 || s.spoolProcessedPos < st.Size() {
			s.spoolMu.Unlock()
			return
		}
		if s.spoolPosPersisted.Load() > 0 {
			s.spoolMu.Unlock()
			if err := s.saveSpoolPositionValue(0); err != nil {
				logJSON("error", "spool_position_save_failed", map[string]any{"error": err.Error()})
				if retErr == nil {
					retErr = fmt.Errorf("save reset spool position: %w", err)
				}
				return
			}
			s.spoolPosPersisted.Store(0)
			s.spoolMu.Lock()
			if s.spoolFile == nil {
				s.spoolMu.Unlock()
				return
			}
			st, statErr = s.spoolFile.Stat()
			if statErr != nil {
				s.spoolMu.Unlock()
				logJSON("error", "spool_stat_failed", map[string]any{"error": statErr.Error()})
				if retErr == nil {
					retErr = fmt.Errorf("stat spool after replay: %w", statErr)
				}
				return
			}
			if st.Size() <= 0 || s.spoolProcessedPos < st.Size() || s.spoolReplaying {
				s.spoolMu.Unlock()
				return
			}
		}
		if err := s.truncateSpoolLocked(); err != nil && retErr == nil {
			retErr = err
		}
		s.spoolMu.Unlock()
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
