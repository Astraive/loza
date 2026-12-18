package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/processing"
	"golang.org/x/time/rate"
)

type capturedSink struct {
	mu     sync.Mutex
	events [][]byte
}

func (s *capturedSink) Name() string { return "captured" }
func (s *capturedSink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	cp := make([]byte, len(encoded))
	copy(cp, encoded)
	s.mu.Lock()
	s.events = append(s.events, cp)
	s.mu.Unlock()
	return nil
}
func (s *capturedSink) Flush(_ context.Context) error { return nil }
func (s *capturedSink) Close(_ context.Context) error { return nil }

func (s *capturedSink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func (s *capturedSink) Events() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, len(s.events))
	for i, ev := range s.events {
		cp := make([]byte, len(ev))
		copy(cp, ev)
		out[i] = cp
	}
	return out
}

type shutdownOrderSink struct {
	started             chan struct{}
	release             chan struct{}
	startOnce           sync.Once
	mu                  sync.Mutex
	closed              bool
	wroteAfterClose     bool
	canceledBeforeDrain bool
	delivered           int
}

func newShutdownOrderSink() *shutdownOrderSink {
	return &shutdownOrderSink{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (s *shutdownOrderSink) Name() string { return "shutdown-order" }

func (s *shutdownOrderSink) WriteEvent(ctx context.Context, _ []byte, _ *collectorevent.Event) error {
	s.startOnce.Do(func() { close(s.started) })
	select {
	case <-s.release:
	case <-ctx.Done():
		s.mu.Lock()
		s.canceledBeforeDrain = true
		s.mu.Unlock()
		return ctx.Err()
	}
	s.mu.Lock()
	if s.closed {
		s.wroteAfterClose = true
	}
	s.delivered++
	s.mu.Unlock()
	return nil
}

func (s *shutdownOrderSink) Flush(_ context.Context) error { return nil }

func (s *shutdownOrderSink) Close(_ context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func (s *shutdownOrderSink) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *shutdownOrderSink) deliveredAfterClose() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wroteAfterClose
}

func (s *shutdownOrderSink) deliveryCanceledBeforeDrain() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.canceledBeforeDrain
}

func (s *shutdownOrderSink) deliveredCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.delivered
}
func TestHandleIngestDedupeWindowExpiry(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = 100 * time.Millisecond

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)

	// first ingest
	state.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-dead","event":"a"}`)))
	if len(sink.events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(sink.events))
	}

	// duplicate immediately should be deduped
	state.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-dead","event":"a"}`)))
	if state.metrics.eventsDeduped.Load() != 1 {
		t.Fatalf("expected 1 deduped, got %d", state.metrics.eventsDeduped.Load())
	}

	// wait for window to expire
	time.Sleep(200 * time.Millisecond)
	state.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"evt-dead","event":"a"}`)))
	if len(sink.events) != 2 {
		t.Fatalf("expected 2 events after expiry, got %d", len(sink.events))
	}
}

func TestReadyFlipsAfterSinkFailure(t *testing.T) {
	cfg := testCollectorConfig()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  errSink{err: context.DeadlineExceeded},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	// initially ready
	rec := httptest.NewRecorder()
	state.handleReady(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	// cause sink failure
	state.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"a"}`)))
	// readiness should flip
	rec = httptest.NewRecorder()
	state.handleReady(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after sink failure, got %d", rec.Code)
	}
}

func TestSpoolCrashReplay(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true

	var state1 collectorState
	state1.setConfig(cfg)
	state1.ingestSink = errSink{err: context.DeadlineExceeded}
	state1.rateLimiter = rate.NewLimiter(rate.Limit(1000), 1000)
	state1.rng = randSourceForTests()
	state1.ready.Store(true)
	state1.sinkHealthy.Store(true)
	state1.spoolHealthy.Store(true)
	state1.diskHealthy.Store(true)
	if err := state1.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	// ingest event with failing sink (spools to disk)
	state1.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"replay-1","event":"a"}`)))
	state1.closeReliability()

	// simulate restart with working sink
	sink := &capturedSink{}
	var state2 collectorState
	state2.setConfig(cfg)
	state2.ingestSink = sink
	state2.rateLimiter = rate.NewLimiter(rate.Limit(1000), 1000)
	state2.rng = randSourceForTests()
	state2.ready.Store(true)
	state2.sinkHealthy.Store(true)
	state2.spoolHealthy.Store(true)
	state2.diskHealthy.Store(true)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability on restart: %v", err)
	}
	defer state2.closeReliability()

	// wait for replay delivery
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := sink.Len(); got != 1 {
		t.Fatalf("expected replayed event, got %d", got)
	}
}

func TestEncryptedSpoolCheckpointUsesStoredRecordLength(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.storageEncryptionKey = "checkpoint-test-key"
	cfg.maxSpoolBytes = 1024 * 1024

	spoolPath := filepath.Join(t.TempDir(), "events.ndjson")
	spoolFile, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open spool: %v", err)
	}
	defer spoolFile.Close()

	state := &collectorState{
		cfg:          cfg,
		spoolFile:    spoolFile,
		spoolPosFile: spoolPath + ".pos",
	}
	first := []byte(`{"event_id":"encrypted-1","event":"first"}`)
	second := []byte(`{"event_id":"encrypted-2","event":"second"}`)
	firstItem, err := state.appendSpool(first)
	if err != nil {
		t.Fatalf("append first record: %v", err)
	}
	if _, err := state.appendSpool(second); err != nil {
		t.Fatalf("append second record: %v", err)
	}

	stored, err := os.ReadFile(spoolPath)
	if err != nil {
		t.Fatalf("read spool: %v", err)
	}
	firstRecordEnd := bytes.IndexByte(stored, '\n') + 1
	if firstRecordEnd <= len(first)+1 {
		t.Fatalf("expected encrypted record expansion, got stored=%d plain=%d", firstRecordEnd, len(first)+1)
	}

	state.markSpoolDelivered(firstItem)
	if got, want := state.spoolProcessedPos, int64(firstRecordEnd); got != want {
		t.Fatalf("processed position = %d, want stored record end %d", got, want)
	}
}

func TestSpoolCheckpointDoesNotAdvanceAcrossGap(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.maxSpoolBytes = 1024 * 1024

	spoolPath := filepath.Join(t.TempDir(), "events.ndjson")
	spoolFile, err := os.OpenFile(spoolPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open spool: %v", err)
	}
	defer spoolFile.Close()

	state := &collectorState{
		cfg:          cfg,
		spoolFile:    spoolFile,
		spoolPosFile: spoolPath + ".pos",
	}
	first, err := state.appendSpool([]byte(`{"event":"first"}`))
	if err != nil {
		t.Fatalf("append first record: %v", err)
	}
	second, err := state.appendSpool([]byte(`{"event":"second"}`))
	if err != nil {
		t.Fatalf("append second record: %v", err)
	}

	state.markSpoolDelivered(second)
	if state.spoolProcessedPos != 0 {
		t.Fatalf("checkpoint advanced across undelivered first record to %d", state.spoolProcessedPos)
	}
	state.markSpoolDelivered(first)
	if state.spoolProcessedPos != first.endOffset {
		t.Fatalf("checkpoint = %d, want first record end %d", state.spoolProcessedPos, first.endOffset)
	}
}

func TestShutdownDrainsSpoolBeforeClosingSinks(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 1
	cfg.shutdownTimeout = 2 * time.Second

	sink := newShutdownOrderSink()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("initialize reliability: %v", err)
	}
	defer state.closeReliability()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"shutdown-1","event":"queued"}`))
	state.handleIngest(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status = %d, want 202", rec.Code)
	}
	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("queued delivery did not start")
	}

	shutdownDone := make(chan struct{})
	go func() {
		shutdownCollector(&http.Server{}, nil, state, nil, cfg, nil, &sync.WaitGroup{})
		close(shutdownDone)
	}()

	time.Sleep(50 * time.Millisecond)
	closedBeforeDrain := sink.isClosed()
	close(sink.release)
	select {
	case <-shutdownDone:
	case <-time.After(3 * time.Second):
		t.Fatal("collector shutdown did not complete")
	}

	if closedBeforeDrain || sink.deliveredAfterClose() || sink.deliveryCanceledBeforeDrain() {
		t.Fatal("queued spool delivery was canceled or its sink closed before draining")
	}
}

func TestDeliveryQueueBackpressuresInsteadOfDropping(t *testing.T) {
	cfg := testCollectorConfig()
	state := &collectorState{
		cfg:           cfg,
		ingestSink:    &fakeSink{},
		rng:           randSourceForTests(),
		deliveryQueue: make(chan spoolDelivery, 1),
	}
	if err := state.ensureProcessor(); err != nil {
		t.Fatalf("initialize processor: %v", err)
	}
	defer state.processor.Close()

	first := []byte(`{"event":"first"}`)
	second := []byte(`{"event":"second"}`)
	if err := state.enqueueDelivery(spoolDelivery{payload: first}); err != nil {
		t.Fatalf("enqueue first record: %v", err)
	}

	enqueued := make(chan struct{})
	go func() {
		_ = state.enqueueDelivery(spoolDelivery{payload: second})
		close(enqueued)
	}()

	select {
	case <-enqueued:
		t.Fatal("second enqueue returned before queue capacity was available")
	case <-time.After(50 * time.Millisecond):
	}

	<-state.deliveryQueue
	select {
	case <-enqueued:
	case <-time.After(time.Second):
		t.Fatal("second enqueue did not resume after queue capacity became available")
	}
}

func TestDeliveryQueueReservesBytesBeforePublication(t *testing.T) {
	cfg := testCollectorConfig()
	state := &collectorState{
		cfg:           cfg,
		ingestSink:    &fakeSink{},
		rng:           randSourceForTests(),
		deliveryQueue: make(chan spoolDelivery),
	}
	if err := state.ensureProcessor(); err != nil {
		t.Fatalf("initialize processor: %v", err)
	}
	defer state.processor.Close()

	raw := []byte(`{"event":"reserved"}`)
	enqueued := make(chan struct{})
	go func() {
		_ = state.enqueueDelivery(spoolDelivery{payload: raw})
		close(enqueued)
	}()

	deadline := time.Now().Add(100 * time.Millisecond)
	reserved := false
	for time.Now().Before(deadline) {
		if state.metrics.queueBytes.Load() == int64(len(raw)) {
			reserved = true
			break
		}
		select {
		case <-enqueued:
			if !reserved {
				t.Fatal("enqueue returned before reserving queue bytes")
			}
		default:
		}
		time.Sleep(time.Millisecond)
	}

	select {
	case <-enqueued:
	default:
		<-state.deliveryQueue
		<-enqueued
	}
	if !reserved {
		t.Fatal("queue bytes were not reserved before the item became receivable")
	}
}

func TestDLQContainsRawAndReason(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = true
	cfg.retryMaxAttempts = 2
	cfg.retryInitialBackoff = time.Millisecond
	cfg.retryMaxBackoff = time.Millisecond
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  errSink{err: context.DeadlineExceeded},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	state.handleIngest(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"dlq-1","event":"a"}`)))

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if state.metrics.sinkWriteErrors.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if state.metrics.sinkWriteErrors.Load() == 0 {
		t.Fatalf("sinkWriteErrors never incremented (retry loop may be infinite)")
	}

	// read DLQ file
	rawDLQ, _ := os.ReadFile(cfg.dlqPath)
	lines := strings.Split(strings.TrimSpace(string(rawDLQ)), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatalf("expected DLQ entries")
	}
	var last map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &last); err != nil {
		t.Fatalf("decode dlq: %v", err)
	}
	if last["raw"] == nil {
		t.Fatalf("expected raw event in DLQ")
	}
	if last["error"] == nil {
		t.Fatalf("expected error reason in DLQ")
	}
}

func TestSpoolLimitRejectsBeforeWriting(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 32
	cfg.spoolFsync = true

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  &fakeSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event":"this-payload-is-longer-than-the-spool-limit"}`))
	state.handleIngest(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
	if got := state.metrics.spoolBytes.Load(); got > cfg.maxSpoolBytes {
		t.Fatalf("spool bytes exceeded limit %d: %d", cfg.maxSpoolBytes, got)
	}
	if !state.effectiveSpoolHealthy() {
		t.Fatal("rejected write should not make the existing spool unhealthy")
	}

	ready := httptest.NewRecorder()
	state.handleReady(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusOK {
		t.Fatalf("expected ready collector after rejected write, got %d", ready.Code)
	}
}

func TestEffectiveSpoolHealthHonorsHybridMode(t *testing.T) {
	tests := []struct {
		name              string
		mode              string
		wantWhenUnhealthy bool
	}{
		{name: "spool", mode: "spool", wantWhenUnhealthy: false},
		{name: "hybrid", mode: "hybrid", wantWhenUnhealthy: false},
		{name: "queue", mode: "queue", wantWhenUnhealthy: true},
		{name: "direct", mode: "direct", wantWhenUnhealthy: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state := &collectorState{cfg: testCollectorConfig()}
			state.cfg.reliabilityMode = tc.mode
			state.ready.Store(true)
			state.sinkHealthy.Store(true)
			state.diskHealthy.Store(true)

			// Simulate an over-capacity spool: unhealthy flag with pending bytes.
			state.spoolHealthy.Store(false)
			state.metrics.spoolBytes.Store(128)

			if got := state.effectiveSpoolHealthy(); got != tc.wantWhenUnhealthy {
				t.Fatalf("effectiveSpoolHealthy() with unhealthy spool = %v, want %v", got, tc.wantWhenUnhealthy)
			}
			if got := state.isReady(); got != tc.wantWhenUnhealthy {
				t.Fatalf("isReady() with unhealthy spool = %v, want %v", got, tc.wantWhenUnhealthy)
			}

			// A healthy spool must restore readiness in every mode.
			state.spoolHealthy.Store(true)
			if !state.effectiveSpoolHealthy() {
				t.Fatal("expected healthy spool to be reported healthy")
			}
			if !state.isReady() {
				t.Fatal("expected ready collector with healthy spool")
			}
		})
	}
}

func TestSpoolQueueBytesLimitDropsToDLQ(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.maxQueueBytes = 8
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  &capturedSink{},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	if err := state.enqueueDelivery(spoolDelivery{payload: []byte(`{"event":"payload-too-large-for-queue-budget"}`)}); err == nil {
		t.Fatal("expected oversized delivery to be rejected")
	}

	rawDLQ, err := os.ReadFile(cfg.dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	if !strings.Contains(string(rawDLQ), "delivery queue bytes exceeded") {
		t.Fatalf("expected queue bytes DLQ reason, got %s", string(rawDLQ))
	}
}

func TestSpoolReplaySkipsInvalidLinesAndCompacts(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	if err := os.WriteFile(spoolPath, []byte("not-json\n{\"event_id\":\"replay-valid\",\"event\":\"ok\"}\n"), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}

	sink := &capturedSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 1 && state.metrics.spoolBytes.Load() == 0 {
			quarantinePath := spoolPath + ".bad.ndjson"
			raw, err := os.ReadFile(quarantinePath)
			if err != nil {
				t.Fatalf("expected quarantine file: %v", err)
			}
			if !strings.Contains(string(raw), "invalid_spool_record") || !strings.Contains(string(raw), "not-json") {
				t.Fatalf("expected quarantined invalid spool line, got %s", string(raw))
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected one replayed event and compacted spool, got replayed=%d spool_bytes=%d", sink.Len(), state.metrics.spoolBytes.Load())
}

func TestSpoolReplayQuarantinesDecryptionFailureDistinctly(t *testing.T) {
	plain := []byte(`{"event_id":"decrypt-fail-1","event":"secret"}`)
	sealed, err := encryptBlob(plain, "correct-encryption-key")
	if err != nil {
		t.Fatalf("encrypt blob: %v", err)
	}

	spoolPath := filepath.Join(t.TempDir(), "events.ndjson")
	if err := os.WriteFile(spoolPath, append(append([]byte(nil), sealed...), '\n'), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}
	spoolFile, err := os.OpenFile(spoolPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open spool: %v", err)
	}
	defer spoolFile.Close()

	cfg := testCollectorConfig()
	cfg.storageEncryptionKey = "wrong-encryption-key"
	state := &collectorState{
		cfg:           cfg,
		spoolFile:     spoolFile,
		spoolBadFile:  spoolPath + ".bad.ndjson",
		deliveryQueue: make(chan spoolDelivery, 4),
		deliverySpace: make(chan struct{}, 1),
	}

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	if err := state.replaySpool(); err != nil {
		t.Fatalf("replay spool: %v", err)
	}

	// The undecryptable event must be skipped rather than delivered as raw ciphertext.
	if got := len(state.deliveryQueue); got != 1 {
		t.Fatalf("queued deliveries = %d, want 1", got)
	}
	item := <-state.deliveryQueue
	if !item.skip {
		t.Fatal("undecryptable spool record was not marked as skipped")
	}
	if len(item.payload) != 0 {
		t.Fatalf("undecryptable spool record leaked a payload: %q", item.payload)
	}

	// The quarantine entry must use a distinct reason and retain the raw ciphertext.
	data, err := os.ReadFile(state.spoolBadFile)
	if err != nil {
		t.Fatalf("read quarantine file: %v", err)
	}
	lines := bytes.Split(bytes.TrimSpace(data), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("quarantine entries = %d, want 1: %s", len(lines), data)
	}
	var entry struct {
		Reason string `json:"reason"`
		Raw    string `json:"raw"`
	}
	if err := json.Unmarshal(lines[0], &entry); err != nil {
		t.Fatalf("decode quarantine entry: %v", err)
	}
	if entry.Reason != "decryption_failed" {
		t.Fatalf("quarantine reason = %q, want %q", entry.Reason, "decryption_failed")
	}
	if entry.Raw != string(sealed) {
		t.Fatalf("quarantine raw = %q, want ciphertext %q", entry.Raw, sealed)
	}

	// The decryption failure must be logged instead of being silently swallowed.
	if !strings.Contains(logs.String(), "spool_replay_decrypt_failed") {
		t.Fatalf("expected a decryption failure log entry, got: %s", logs.String())
	}
}

type gatedCaptureSink struct {
	mu      sync.Mutex
	events  [][]byte
	gate    chan struct{}
	entered chan int
	calls   atomic.Int64
}

func newGatedCaptureSink() *gatedCaptureSink {
	return &gatedCaptureSink{
		gate:    make(chan struct{}),
		entered: make(chan int, 16),
	}
}

func (s *gatedCaptureSink) Name() string { return "gated-capture" }

func (s *gatedCaptureSink) WriteEvent(ctx context.Context, encoded []byte, _ *collectorevent.Event) error {
	n := int(s.calls.Add(1))
	s.entered <- n
	select {
	case <-s.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	cp := append([]byte(nil), encoded...)
	s.mu.Lock()
	s.events = append(s.events, cp)
	s.mu.Unlock()
	return nil
}

func (s *gatedCaptureSink) Flush(_ context.Context) error { return nil }
func (s *gatedCaptureSink) Close(_ context.Context) error { return nil }

func (s *gatedCaptureSink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

type failFirstNSink struct {
	failCount atomic.Int64
	err       error
	mu        sync.Mutex
	events    [][]byte
}

func (s *failFirstNSink) Name() string { return "fail-first-n" }

func (s *failFirstNSink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	if s.failCount.Add(-1) >= 0 {
		return s.err
	}
	cp := append([]byte(nil), encoded...)
	s.mu.Lock()
	s.events = append(s.events, cp)
	s.mu.Unlock()
	return nil
}

func (s *failFirstNSink) Flush(_ context.Context) error { return nil }
func (s *failFirstNSink) Close(_ context.Context) error { return nil }

func (s *failFirstNSink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func TestSpoolLargeReplayConcurrentDeliveryInOrder(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 16 * 1024 * 1024
	cfg.deliveryQueueSize = 16
	cfg.spoolFsync = false

	const totalEvents = 300
	padding := strings.Repeat("x", 8100)
	var spoolBuf bytes.Buffer
	for i := 0; i < totalEvents; i++ {
		line := fmt.Sprintf(`{"event_id":"large-replay-%05d","event":"batch","timestamp":"2026-12-12T00:00:00Z","pad":"%s"}`+"\n", i, padding)
		spoolBuf.WriteString(line)
	}
	if spoolBuf.Len() <= 2*1024*1024 {
		t.Fatalf("seeded spool size = %d, want > 2 MiB", spoolBuf.Len())
	}

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	if err := os.WriteFile(spoolPath, spoolBuf.Bytes(), 0o600); err != nil {
		t.Fatalf("seed large spool: %v", err)
	}

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	sink := &capturedSink{}
	var state collectorState
	state.setConfig(cfg)
	state.ingestSink = sink
	state.rateLimiter = rate.NewLimiter(rate.Limit(1000), 1000)
	state.rng = randSourceForTests()
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == totalEvents && state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	state.closeReliability()

	events := sink.Events()
	if len(events) != totalEvents {
		t.Fatalf("delivered events = %d, want %d (spool_bytes=%d)", len(events), totalEvents, state.metrics.spoolBytes.Load())
	}
	for i, raw := range events {
		var payload struct {
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("decode delivered event %d: %v", i, err)
		}
		wantID := fmt.Sprintf("large-replay-%05d", i)
		if payload.EventID != wantID {
			t.Fatalf("event[%d].event_id = %q, want %q", i, payload.EventID, wantID)
		}
	}

	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap warning during large replay: %s", logs.String())
	}

	st, err := os.Stat(spoolPath)
	if err != nil {
		t.Fatalf("stat compacted spool: %v", err)
	}
	if st.Size() != 0 {
		t.Fatalf("compacted spool size = %d, want 0", st.Size())
	}

	posData, err := os.ReadFile(spoolPath + ".pos")
	if err != nil {
		t.Fatalf("read spool pos file: %v", err)
	}
	var pos struct {
		ProcessedPos int64 `json:"processed_pos"`
	}
	if err := json.Unmarshal(posData, &pos); err != nil {
		t.Fatalf("decode spool pos file: %v", err)
	}
	if pos.ProcessedPos != 0 {
		t.Fatalf("persisted processed_pos = %d, want 0", pos.ProcessedPos)
	}
}

func TestSpoolRestartRecoversFromZeroByteSpoolWithStalePos(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	posPath := spoolPath + ".pos"
	if err := os.WriteFile(spoolPath, nil, 0o600); err != nil {
		t.Fatalf("seed empty spool: %v", err)
	}
	if err := os.WriteFile(posPath, []byte(`{"processed_pos":4096,"event_count":10}`), 0o600); err != nil {
		t.Fatalf("seed stale pos file: %v", err)
	}

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	// First restart: 0-byte spool with stale non-zero .pos must reset checkpoint to 0
	// and persist it so newly ingested events survive a second restart.
	var state1 collectorState
	state1.setConfig(cfg)
	state1.ingestSink = errSink{err: context.DeadlineExceeded}
	state1.rateLimiter = rate.NewLimiter(rate.Limit(1000), 1000)
	state1.rng = randSourceForTests()
	state1.ready.Store(true)
	state1.sinkHealthy.Store(true)
	state1.spoolHealthy.Store(true)
	state1.diskHealthy.Store(true)
	if err := state1.initReliability(); err != nil {
		t.Fatalf("init reliability (restart 1): %v", err)
	}

	state1.spoolMu.Lock()
	resetPos := state1.spoolProcessedPos
	state1.spoolMu.Unlock()
	if resetPos != 0 {
		state1.closeReliability()
		t.Fatalf("spoolProcessedPos after recovery = %d, want 0", resetPos)
	}

	posData, err := os.ReadFile(posPath)
	if err != nil {
		state1.closeReliability()
		t.Fatalf("read reset pos file: %v", err)
	}
	var pos struct {
		ProcessedPos int64 `json:"processed_pos"`
	}
	if err := json.Unmarshal(posData, &pos); err != nil {
		state1.closeReliability()
		t.Fatalf("decode reset pos file: %v", err)
	}
	if pos.ProcessedPos != 0 {
		state1.closeReliability()
		t.Fatalf("persisted processed_pos after recovery = %d, want 0", pos.ProcessedPos)
	}

	for _, id := range []string{"stale-recover-1", "stale-recover-2"} {
		rec := httptest.NewRecorder()
		body := fmt.Sprintf(`{"event_id":%q,"event":"after-reset"}`, id)
		state1.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body)))
		if rec.Code != http.StatusAccepted {
			state1.closeReliability()
			t.Fatalf("ingest %s status = %d, want 202", id, rec.Code)
		}
	}
	state1.closeReliability()

	// Second restart with a healthy sink must deliver all newly ingested events.
	sink := &capturedSink{}
	var state2 collectorState
	state2.setConfig(cfg)
	state2.ingestSink = sink
	state2.rateLimiter = rate.NewLimiter(rate.Limit(1000), 1000)
	state2.rng = randSourceForTests()
	state2.ready.Store(true)
	state2.sinkHealthy.Store(true)
	state2.spoolHealthy.Store(true)
	state2.diskHealthy.Store(true)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability (restart 2): %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 2 && state2.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	state2.closeReliability()

	events := sink.Events()
	if len(events) != 2 {
		t.Fatalf("delivered events after second restart = %d, want 2", len(events))
	}
	wantIDs := []string{"stale-recover-1", "stale-recover-2"}
	for i, raw := range events {
		var payload struct {
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("decode event %d: %v", i, err)
		}
		if payload.EventID != wantIDs[i] {
			t.Fatalf("event[%d].event_id = %q, want %q", i, payload.EventID, wantIDs[i])
		}
	}
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap warning: %s", logs.String())
	}
}

func TestSpoolBackpressureDoesNotDeadlockDeliveryWorker(t *testing.T) {
	t.Run("concurrent_handle_ingest_exceeds_queue_slots", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.deliveryQueueSize = 1

		sink := newShutdownOrderSink()
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
			rng:         randSourceForTests(),
		}
		state.ready.Store(true)
		state.sinkHealthy.Store(true)
		state.spoolHealthy.Store(true)
		state.diskHealthy.Store(true)
		if err := state.initReliability(); err != nil {
			t.Fatalf("initialize reliability: %v", err)
		}
		defer state.closeReliability()

		var logs bytes.Buffer
		origLogOutput := log.Writer()
		log.SetOutput(&logs)
		t.Cleanup(func() { log.SetOutput(origLogOutput) })

		// First event enters the blocking sink so deliveryWorker is paused.
		firstRec := httptest.NewRecorder()
		firstReq := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"bp-init","event":"backpressure-init"}`))
		state.handleIngest(firstRec, firstReq)
		if firstRec.Code != http.StatusAccepted {
			t.Fatalf("initial ingest status = %d, want 202", firstRec.Code)
		}
		select {
		case <-sink.started:
		case <-time.After(time.Second):
			t.Fatal("initial queued delivery did not start")
		}

		const concurrent = 6
		codes := make([]int, concurrent)
		var wg sync.WaitGroup
		for i := 0; i < concurrent; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				body := fmt.Sprintf(`{"event_id":"bp-%d","event":"backpressure-item"}`, idx)
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(body))
				state.handleIngest(rec, req)
				codes[idx] = rec.Code
			}(i)
		}

		// Give concurrent producers time to block on full deliverySlots.
		time.Sleep(50 * time.Millisecond)
		close(sink.release)

		allDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(allDone)
		}()
		select {
		case <-allDone:
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent ingest deadlocked under spool backpressure")
		}

		for i, code := range codes {
			if code != http.StatusAccepted {
				t.Fatalf("concurrent ingest[%d] status = %d, want 202", i, code)
			}
		}

		wantDelivered := 1 + concurrent
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if sink.deliveredCount() == wantDelivered && state.metrics.spoolBytes.Load() == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := sink.deliveredCount(); got != wantDelivered {
			t.Fatalf("delivered = %d, want %d", got, wantDelivered)
		}
		if got := state.metrics.spoolBytes.Load(); got != 0 {
			t.Fatalf("spoolBytes = %d, want 0 after truncation", got)
		}

		state.spoolMu.Lock()
		processedPos := state.spoolProcessedPos
		state.spoolMu.Unlock()
		if processedPos != 0 {
			t.Fatalf("spoolProcessedPos = %d, want 0 after truncation", processedPos)
		}
		if strings.Contains(logs.String(), "spool_checkpoint_gap") {
			t.Fatalf("unexpected spool_checkpoint_gap warning in logs: %s", logs.String())
		}
	})

	t.Run("concurrent_append_exceeds_queue_bytes_and_slots", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = t.TempDir()
		cfg.maxSpoolBytes = 1024 * 1024
		cfg.deliveryQueueSize = 1
		// Each payload is ~50 bytes, so maxQueueBytes=64 forces producers to wait
		// on deliverySpace as well as deliverySlots while deliveryWorker is paused.
		cfg.maxQueueBytes = 64

		sink := newShutdownOrderSink()
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
			rng:         randSourceForTests(),
		}
		state.ready.Store(true)
		state.sinkHealthy.Store(true)
		state.spoolHealthy.Store(true)
		state.diskHealthy.Store(true)
		if err := state.initReliability(); err != nil {
			t.Fatalf("initialize reliability: %v", err)
		}
		defer state.closeReliability()

		var logs bytes.Buffer
		origLogOutput := log.Writer()
		log.SetOutput(&logs)
		t.Cleanup(func() { log.SetOutput(origLogOutput) })

		if err := state.appendAndEnqueueSpool(context.Background(), []byte(`{"event_id":"qb-init","event":"backpressure-init"}`)); err != nil {
			t.Fatalf("initial appendAndEnqueueSpool: %v", err)
		}
		select {
		case <-sink.started:
		case <-time.After(time.Second):
			t.Fatal("initial queued delivery did not start")
		}

		const concurrent = 6
		errs := make([]error, concurrent)
		var wg sync.WaitGroup
		for i := 0; i < concurrent; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				payload := []byte(fmt.Sprintf(`{"event_id":"qb-%d","event":"backpressure-item"}`, idx))
				errs[idx] = state.appendAndEnqueueSpool(context.Background(), payload)
			}(i)
		}

		time.Sleep(50 * time.Millisecond)
		close(sink.release)

		allDone := make(chan struct{})
		go func() {
			wg.Wait()
			close(allDone)
		}()
		select {
		case <-allDone:
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent appendAndEnqueueSpool deadlocked under maxQueueBytes backpressure")
		}

		for i, err := range errs {
			if err != nil {
				t.Fatalf("concurrent appendAndEnqueueSpool[%d]: %v", i, err)
			}
		}

		wantDelivered := 1 + concurrent
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if sink.deliveredCount() == wantDelivered && state.metrics.spoolBytes.Load() == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := sink.deliveredCount(); got != wantDelivered {
			t.Fatalf("delivered = %d, want %d", got, wantDelivered)
		}
		if got := state.metrics.spoolBytes.Load(); got != 0 {
			t.Fatalf("spoolBytes = %d, want 0 after truncation", got)
		}

		state.spoolMu.Lock()
		processedPos := state.spoolProcessedPos
		state.spoolMu.Unlock()
		if processedPos != 0 {
			t.Fatalf("spoolProcessedPos = %d, want 0 after truncation", processedPos)
		}
		if strings.Contains(logs.String(), "spool_checkpoint_gap") {
			t.Fatalf("unexpected spool_checkpoint_gap warning in logs: %s", logs.String())
		}
	})
}

func TestSpoolBackpressureShutdownCompletesCleanly(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 1
	cfg.shutdownTimeout = 3 * time.Second

	sink := newShutdownOrderSink()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("initialize reliability: %v", err)
	}
	defer state.closeReliability()

	// 1st event enters the sink and blocks deliveryWorker.
	rec1 := httptest.NewRecorder()
	state.handleIngest(rec1, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"sd-1","event":"inflight"}`)))
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first ingest status = %d, want 202", rec1.Code)
	}
	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("in-flight delivery did not start")
	}

	// 2nd event fills the single deliveryQueue slot.
	rec2 := httptest.NewRecorder()
	state.handleIngest(rec2, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"sd-2","event":"queued"}`)))
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("second ingest status = %d, want 202", rec2.Code)
	}

	// 3rd event blocks on full deliveryQueue / deliverySlots.
	blockedRec := httptest.NewRecorder()
	blockedDone := make(chan struct{})
	go func() {
		defer close(blockedDone)
		state.handleIngest(blockedRec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"sd-3","event":"blocked"}`)))
	}()

	select {
	case <-blockedDone:
		t.Fatalf("third ingest returned early with status %d while queue was full", blockedRec.Code)
	case <-time.After(50 * time.Millisecond):
	}

	shutdownStart := time.Now()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		shutdownCollector(&http.Server{}, nil, state, nil, cfg, nil, &sync.WaitGroup{})
	}()

	// Blocked ingest must unblock immediately with 503 even before sink release.
	select {
	case <-blockedDone:
	case <-time.After(time.Second):
		t.Fatal("blocked ingest did not unblock when shutdown started")
	}
	if blockedRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("blocked ingest status = %d, want 503", blockedRec.Code)
	}

	closedBeforeDrain := sink.isClosed()
	close(sink.release)

	select {
	case <-shutdownDone:
	case <-time.After(cfg.shutdownTimeout):
		t.Fatal("shutdownCollector did not complete before shutdownTimeout")
	}
	if elapsed := time.Since(shutdownStart); elapsed >= cfg.shutdownTimeout/2 {
		t.Fatalf("shutdownCollector took %v, expected well below shutdownTimeout %v", elapsed, cfg.shutdownTimeout)
	}
	if closedBeforeDrain || sink.deliveredAfterClose() || sink.deliveryCanceledBeforeDrain() {
		t.Fatal("queued spool delivery was canceled or its sink closed before draining")
	}
	if got := sink.deliveredCount(); got != 2 {
		t.Fatalf("delivered = %d, want 2 (in-flight + queued)", got)
	}
}

func TestSpoolBackpressureRespectsRequestContextCancel(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 1

	sink := newShutdownOrderSink()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("initialize reliability: %v", err)
	}
	defer state.closeReliability()

	// 1st event blocks in sink; 2nd event fills the single deliveryQueue slot.
	rec1 := httptest.NewRecorder()
	state.handleIngest(rec1, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"ctx-1","event":"inflight"}`)))
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first ingest status = %d, want 202", rec1.Code)
	}
	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("in-flight delivery did not start")
	}

	rec2 := httptest.NewRecorder()
	state.handleIngest(rec2, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"ctx-2","event":"queued"}`)))
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("second ingest status = %d, want 202", rec2.Code)
	}

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	beforeCancel, err := os.ReadFile(spoolPath)
	if err != nil {
		t.Fatalf("read spool before cancel: %v", err)
	}

	reqCtx, cancel := context.WithCancel(context.Background())
	req3 := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"ctx-orphaned","event":"should-not-spool"}`)).WithContext(reqCtx)
	rec3 := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		state.handleIngest(rec3, req3)
	}()

	select {
	case <-done:
		t.Fatalf("third ingest returned early with status %d while queue was full", rec3.Code)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("blocked ingest did not return promptly after request context cancellation")
	}
	if rec3.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled ingest status = %d, want 503", rec3.Code)
	}

	afterCancel, err := os.ReadFile(spoolPath)
	if err != nil {
		t.Fatalf("read spool after cancel: %v", err)
	}
	if len(afterCancel) != len(beforeCancel) || strings.Contains(string(afterCancel), "ctx-orphaned") {
		t.Fatalf("canceled request wrote an orphaned record to spool: before=%d after=%d", len(beforeCancel), len(afterCancel))
	}

	close(sink.release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.deliveredCount() == 2 && state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := sink.deliveredCount(); got != 2 {
		t.Fatalf("delivered = %d, want 2", got)
	}
}

func TestSpoolBackpressureDoesNotDeadlockDeliveryOrShutdown(t *testing.T) {
	payload := []byte(`{"event_id":"bp-evt","payload":"12345678901234567890"}`)

	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 1
	cfg.maxQueueBytes = int64(len(payload)) // exactly 1 queued payload at a time

	sink := newGatedCaptureSink()
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	// 1st event enters deliveryWorker and blocks in sink.WriteEvent.
	if err := state.appendAndEnqueueSpool(context.Background(), payload); err != nil {
		t.Fatalf("enqueue first event: %v", err)
	}
	select {
	case <-sink.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("delivery worker did not start first event")
	}

	// 2nd event fills both deliveryQueue (size 1) and maxQueueBytes.
	if err := state.appendAndEnqueueSpool(context.Background(), payload); err != nil {
		t.Fatalf("enqueue second event: %v", err)
	}

	// 3rd event blocks on capacity reservation without holding spoolMu.
	thirdErr := make(chan error, 1)
	go func() {
		thirdErr <- state.appendAndEnqueueSpool(context.Background(), payload)
	}()

	select {
	case err := <-thirdErr:
		t.Fatalf("expected 3rd appendAndEnqueueSpool to block under backpressure, got %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	// Release only the 1st event: deliveryWorker must acquire spoolMu in
	// markSpoolDelivered without deadlocking against the blocked 3rd enqueue.
	sink.gate <- struct{}{}

	// Wait for 2nd event to enter sink (proving 1st finished markSpoolDelivered)
	// and for 3rd event to enter the freed queue slot.
	select {
	case <-sink.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("delivery worker deadlocked waiting for spoolMu after 1st delivery")
	}
	select {
	case err := <-thirdErr:
		if err != nil {
			t.Fatalf("3rd appendAndEnqueueSpool failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("3rd appendAndEnqueueSpool did not resume after queue space freed")
	}

	// Now block a 4th event on full deliveryQueue + maxQueueBytes and invoke
	// closeReliability concurrently to verify clean shutdown without deadlock.
	fourthErr := make(chan error, 1)
	go func() {
		fourthErr <- state.appendAndEnqueueSpool(context.Background(), payload)
	}()
	time.Sleep(30 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		state.closeReliability()
		close(closeDone)
	}()

	select {
	case err := <-fourthErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected blocked enqueue to abort with context.Canceled on shutdown, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked appendAndEnqueueSpool did not exit on closeReliability")
	}

	// Allow in-flight 2nd and queued 3rd events to drain so closeReliability finishes.
	close(sink.gate)
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("closeReliability did not return within timeout")
	}
}

func TestSpoolDLQHandoffAdvancesCheckpointAndCompacts(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = false
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

	sink := &failFirstNSink{err: errors.New("sink rejected first event")}
	sink.failCount.Store(1)

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	events := []string{
		`{"event_id":"dlq-head-1","event":"fail"}`,
		`{"event_id":"dlq-ok-2","event":"ok"}`,
		`{"event_id":"dlq-ok-3","event":"ok"}`,
	}
	for _, ev := range events {
		rec := httptest.NewRecorder()
		state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(ev)))
		if rec.Code != http.StatusAccepted {
			t.Fatalf("ingest %s: status=%d want 202", ev, rec.Code)
		}
	}

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 2 && state.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := sink.Len(); got != 2 {
		t.Fatalf("delivered events = %d, want 2", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d, want 0 after compaction", got)
	}
	st, err := os.Stat(spoolPath)
	if err != nil {
		t.Fatalf("stat spool: %v", err)
	}
	if st.Size() != 0 {
		t.Fatalf("spool file size = %d, want 0", st.Size())
	}
	rawDLQ, err := os.ReadFile(cfg.dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	if !strings.Contains(string(rawDLQ), "dlq-head-1") {
		t.Fatalf("expected failed event in DLQ, got %s", string(rawDLQ))
	}
	state.closeReliability()
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap in logs: %s", logs.String())
	}
}

func TestSpoolFailureWithoutDLQRetainsForReplayWithoutCheckpointGap(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.dlqEnabled = false
	cfg.retryEnabled = false
	cfg.retryInitialBackoff = 10 * time.Millisecond
	cfg.retryMaxBackoff = 20 * time.Millisecond

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	state1 := &collectorState{
		cfg:         cfg,
		ingestSink:  errSink{err: errors.New("sink outage")},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state1.ready.Store(true)
	state1.sinkHealthy.Store(true)
	state1.spoolHealthy.Store(true)
	state1.diskHealthy.Store(true)
	if err := state1.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	for _, ev := range []string{
		`{"event_id":"nodlq-1","event":"a"}`,
		`{"event_id":"nodlq-2","event":"b"}`,
	} {
		rec := httptest.NewRecorder()
		state1.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(ev)))
		if rec.Code != http.StatusAccepted {
			t.Fatalf("ingest %s: status=%d want 202", ev, rec.Code)
		}
	}

	// Wait for at least two failed attempts on the head record to prove it retries
	// instead of advancing to the second record and causing a checkpoint gap.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if state1.metrics.sinkWriteErrors.Load() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state1.metrics.sinkWriteErrors.Load() < 2 {
		t.Fatalf("expected head-of-line retries while sink is failing, got sinkWriteErrors=%d", state1.metrics.sinkWriteErrors.Load())
	}

	closeDone := make(chan struct{})
	go func() {
		state1.closeReliability()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("closeReliability hung while retrying failed event without DLQ")
	}

	if state1.spoolProcessedPos != 0 {
		t.Fatalf("spoolProcessedPos = %d, want 0", state1.spoolProcessedPos)
	}
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap before restart: %s", logs.String())
	}

	// Restart with a healthy sink and verify both records replay in order and compact.
	sink := &capturedSink{}
	state2 := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state2.ready.Store(true)
	state2.sinkHealthy.Store(true)
	state2.spoolHealthy.Store(true)
	state2.diskHealthy.Store(true)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability on restart: %v", err)
	}
	defer state2.closeReliability()

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 2 && state2.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := sink.Len(); got != 2 {
		t.Fatalf("replayed events = %d, want 2", got)
	}
	state2.closeReliability()
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap after restart: %s", logs.String())
	}
}

func TestLargeSpoolStartupReplayWithProcessorInitDeliversAllOnceAndCompacts(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 10 * 1024 * 1024
	cfg.deliveryQueueSize = 4
	cfg.spoolFsync = false

	const recordCount = 200
	pad := strings.Repeat("x", 512)
	var seeded bytes.Buffer
	for i := 0; i < recordCount; i++ {
		fmt.Fprintf(&seeded, `{"event_id":"bulk-%03d","pad":"%s"}`+"\n", i, pad)
	}
	if seeded.Len() <= 64*1024 {
		t.Fatalf("seeded spool size = %d, expected > 64KB scanner buffer", seeded.Len())
	}

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	if err := os.WriteFile(spoolPath, seeded.Bytes(), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}

	sink := &capturedSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	// Match server.go startup order: construct state.processor before initReliability.
	proc, err := processing.New(processing.Config{
		DeliveryPolicy: cfg.deliveryPolicy,
		DLQEnabled:     cfg.dlqEnabled,
		DLQPath:        cfg.dlqPath,
	}, sink, nil, nil, state.rng)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	state.processor = proc

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == recordCount && state.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := sink.Len(); got != recordCount {
		t.Fatalf("delivered events = %d, want %d", got, recordCount)
	}
	st, err := os.Stat(spoolPath)
	if err != nil {
		t.Fatalf("stat spool: %v", err)
	}
	if st.Size() != 0 {
		t.Fatalf("spool file size = %d, want 0 after compaction", st.Size())
	}

	seen := make(map[string]int, recordCount)
	sink.mu.Lock()
	for _, raw := range sink.events {
		var parsed struct {
			EventID string `json:"event_id"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil {
			sink.mu.Unlock()
			t.Fatalf("unmarshal delivered event: %v", err)
		}
		seen[parsed.EventID]++
	}
	sink.mu.Unlock()

	for i := 0; i < recordCount; i++ {
		id := fmt.Sprintf("bulk-%03d", i)
		if seen[id] != 1 {
			t.Fatalf("event %s delivered %d times, want 1", id, seen[id])
		}
	}
	state.closeReliability()
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap during startup replay: %s", logs.String())
	}
}

func TestSpoolRetryWithDedupeEnabledDoesNotDiscardFailedRecord(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.spoolFile = "events.spool"
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 16
	cfg.maxQueueBytes = 1024 * 1024
	cfg.dlqEnabled = false
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute
	cfg.retryEnabled = false
	cfg.retryInitialBackoff = 5 * time.Millisecond
	cfg.retryMaxBackoff = 20 * time.Millisecond

	sink := &failFirstNSink{err: errors.New("transient sink outage")}
	sink.failCount.Store(2)

	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	ev := []byte(`{"event_id":"dedupe-retry-1","event":"must-not-drop"}`)
	if err := state.appendAndEnqueueSpool(context.Background(), ev); err != nil {
		t.Fatalf("appendAndEnqueueSpool: %v", err)
	}

	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 1 && state.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if gotDelivered := sink.Len(); gotDelivered != 1 {
		t.Fatalf("delivered = %d, want 1 (failed write's dedupe reservation must not discard record)", gotDelivered)
	}
	if sink.failCount.Load() >= 0 {
		t.Fatalf("expected at least 2 transient failures before delivery, remaining failCount=%d", sink.failCount.Load())
	}
	st, err := os.Stat(spoolPath)
	if err != nil {
		t.Fatalf("stat spool: %v", err)
	}
	if st.Size() != 0 {
		t.Fatalf("spool file size = %d, want 0 after confirmed delivery", st.Size())
	}

	// A subsequent duplicate with the same event_id after confirmed delivery must still be deduped.
	dupRes, err := state.processWithProcessor(context.Background(), ev)
	if err != nil {
		t.Fatalf("processWithProcessor duplicate: %v", err)
	}
	if !dupRes.Accepted || !dupRes.Deduped {
		t.Fatalf("expected post-delivery duplicate to be deduped, got %+v", dupRes)
	}
}

func TestSpoolStartupReplayWithUncommittedDedupeMarkerDoesNotCheckpoint(t *testing.T) {
	mr := miniredis.RunT(t)

	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.spoolFile = "events.spool"
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 16
	cfg.maxQueueBytes = 1024 * 1024
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute
	cfg.dedupeBackend = "redis"
	cfg.dedupeRedisAddr = mr.Addr()
	cfg.dedupeRedisPrefix = "replay:dedupe:"
	cfg.retryEnabled = false
	cfg.retryInitialBackoff = 10 * time.Millisecond
	cfg.retryMaxBackoff = 20 * time.Millisecond

	ev := `{"event_id":"startup-uncommitted-1","event":"must-not-checkpoint-unconfirmed"}`
	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	if err := os.WriteFile(spoolPath, []byte(ev+"\n"), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}

	// Simulate a crashed process that reserved the dedupe key in Redis before
	// sink delivery completed (uncommitted pending marker).
	if err := mr.Set("replay:dedupe:startup-uncommitted-1", "pending:crashed-instance:1"); err != nil {
		t.Fatalf("seed pending redis marker: %v", err)
	}

	sink := &capturedSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	// Wait through several retry cycles: startup replay must NOT advance the
	// checkpoint or dump the in-flight record to DLQ while the marker is pending.
	time.Sleep(80 * time.Millisecond)
	if got := sink.Len(); got != 0 {
		t.Fatalf("expected 0 deliveries while pending marker is active, got %d", got)
	}
	if got := state.metrics.spoolBytes.Load(); got == 0 {
		t.Fatalf("startup replay must not checkpoint uncommitted record while pending marker is active")
	}
	if _, err := os.Stat(cfg.dlqPath); err == nil {
		rawDLQ, _ := os.ReadFile(cfg.dlqPath)
		if len(bytes.TrimSpace(rawDLQ)) > 0 {
			t.Fatalf("in-flight dedupe conflict must not prematurely write to DLQ, got %s", string(rawDLQ))
		}
	}

	// Once the stale pending marker expires/clears, startup replay must deliver
	// the record once, commit the dedupe marker, and compact the spool.
	mr.Del("replay:dedupe:startup-uncommitted-1")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 1 && state.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := sink.Len(); got != 1 {
		t.Fatalf("sink deliveries = %d, want 1 after pending marker cleared", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d, want 0 after confirmed delivery", got)
	}
	if val, err := mr.Get("replay:dedupe:startup-uncommitted-1"); err != nil || val != "committed" {
		t.Fatalf("expected committed redis marker after delivery, got val=%q err=%v", val, err)
	}
}

func TestSpoolStartupReplayWithCommittedDedupeMarkerCheckpointsWithoutRedelivery(t *testing.T) {
	mr := miniredis.RunT(t)

	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.spoolFile = "events.spool"
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 16
	cfg.maxQueueBytes = 1024 * 1024
	cfg.dlqEnabled = false
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute
	cfg.dedupeBackend = "redis"
	cfg.dedupeRedisAddr = mr.Addr()
	cfg.dedupeRedisPrefix = "replay:dedupe:"
	cfg.retryEnabled = false

	ev := `{"event_id":"startup-committed-1","event":"already-delivered-before-crash"}`
	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	if err := os.WriteFile(spoolPath, []byte(ev+"\n"), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}

	// Simulate a crash after durable sink delivery committed the dedupe marker
	// but before .pos was flushed.
	if err := mr.Set("replay:dedupe:startup-committed-1", "committed"); err != nil {
		t.Fatalf("seed committed redis marker: %v", err)
	}

	sink := &capturedSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if state.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := sink.Len(); got != 0 {
		t.Fatalf("sink deliveries = %d, want 0 (already committed before crash)", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d, want 0 after checkpointing committed replay", got)
	}
}

func TestSpoolStartupReplayWithLegacyRedisMarkerCheckpointsWithoutRedelivery(t *testing.T) {
	mr := miniredis.RunT(t)

	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.spoolFile = "events.spool"
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.deliveryQueueSize = 16
	cfg.maxQueueBytes = 1024 * 1024
	cfg.dlqEnabled = false
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = time.Minute
	cfg.dedupeBackend = "redis"
	cfg.dedupeRedisAddr = mr.Addr()
	cfg.dedupeRedisPrefix = "replay:dedupe:"
	cfg.retryEnabled = false

	ev := `{"event_id":"startup-legacy-1","event":"already-delivered-by-old-worker"}`
	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	if err := os.WriteFile(spoolPath, []byte(ev+"\n"), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}

	// Simulate an older worker (pre-PR) that confirmed delivery by writing "1"
	// to the canonical Redis dedupe key.
	if err := mr.Set("replay:dedupe:startup-legacy-1", "1"); err != nil {
		t.Fatalf("seed legacy redis marker: %v", err)
	}

	sink := &capturedSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if state.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := sink.Len(); got != 0 {
		t.Fatalf("sink deliveries = %d, want 0 (already confirmed by legacy worker)", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d, want 0 after checkpointing legacy-confirmed replay", got)
	}
}

func TestSpoolDLQHandoffFailureDoesNotAdvanceCheckpointEarly(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.dlqEnabled = true
	dlqDir := filepath.Join(t.TempDir(), "dlq-sub")
	cfg.dlqPath = filepath.Join(dlqDir, "dlq.ndjson")
	cfg.retryEnabled = false
	cfg.retryInitialBackoff = 10 * time.Millisecond
	cfg.retryMaxBackoff = 20 * time.Millisecond

	var logs bytes.Buffer
	origLogOutput := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origLogOutput) })

	state1 := &collectorState{
		cfg:         cfg,
		ingestSink:  errSink{err: errors.New("sink outage")},
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state1.ready.Store(true)
	state1.sinkHealthy.Store(true)
	state1.spoolHealthy.Store(true)
	state1.diskHealthy.Store(true)
	if err := state1.ensureProcessor(); err != nil {
		t.Fatalf("ensure processor: %v", err)
	}
	// Simulate an unpersistable DLQ by removing its directory and forcing a
	// failed RewriteDLQ reopen so WriteDLQ returns false.
	if err := os.RemoveAll(dlqDir); err != nil {
		t.Fatalf("remove dlq dir: %v", err)
	}
	if err := state1.processor.RewriteDLQ(func() (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected RewriteDLQ reopen to fail after removing dlq dir")
	}

	if err := state1.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	for _, ev := range []string{
		`{"event_id":"dlq-fail-1","event":"a"}`,
		`{"event_id":"dlq-fail-2","event":"b"}`,
	} {
		rec := httptest.NewRecorder()
		state1.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(ev)))
		if rec.Code != http.StatusAccepted {
			t.Fatalf("ingest %s: status=%d want 202", ev, rec.Code)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if state1.metrics.sinkWriteErrors.Load() >= 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state1.metrics.sinkWriteErrors.Load() < 4 {
		t.Fatalf("expected failed sink + DLQ handoff attempts, got sinkWriteErrors=%d", state1.metrics.sinkWriteErrors.Load())
	}

	state1.closeReliability()

	if state1.spoolProcessedPos != 0 {
		t.Fatalf("spoolProcessedPos = %d, want 0 when DLQ persistence fails", state1.spoolProcessedPos)
	}
	if _, err := os.Stat(cfg.dlqPath); !os.IsNotExist(err) {
		t.Fatalf("expected DLQ file to remain absent on failed handoff, stat err=%v", err)
	}
	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	st, err := os.Stat(spoolPath)
	if err != nil {
		t.Fatalf("stat spool: %v", err)
	}
	if st.Size() == 0 {
		t.Fatal("spool was truncated early despite failed DLQ handoff")
	}
	if strings.Contains(logs.String(), "spool_checkpoint_gap") {
		t.Fatalf("unexpected spool_checkpoint_gap in logs: %s", logs.String())
	}

	// Restart with a healthy sink and verify both events replay and compact.
	sink := &capturedSink{}
	state2 := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Limit(1000), 1000),
		rng:         randSourceForTests(),
	}
	state2.ready.Store(true)
	state2.sinkHealthy.Store(true)
	state2.spoolHealthy.Store(true)
	state2.diskHealthy.Store(true)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability on restart: %v", err)
	}
	defer state2.closeReliability()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 2 && state2.metrics.spoolBytes.Load() == 0 {
			if st, err := os.Stat(spoolPath); err == nil && st.Size() == 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := sink.Len(); got != 2 {
		t.Fatalf("replayed deliveries = %d, want 2", got)
	}
	if got := state2.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d, want 0 after replay compaction", got)
	}
}
