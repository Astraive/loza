package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	collectorevent "github.com/astraive/loza/collector/internal/event"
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

type shutdownOrderSink struct {
	started             chan struct{}
	release             chan struct{}
	startOnce           sync.Once
	mu                  sync.Mutex
	closed              bool
	wroteAfterClose     bool
	canceledBeforeDrain bool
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
	s.wroteAfterClose = s.closed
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
func TestHandleIngestDedupeWindowExpiry(t *testing.T) {
	sink := &fakeSink{}
	cfg := testCollectorConfig()
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = 100 * time.Millisecond

	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		dedupeSeenAt: make(map[string]time.Time),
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
	state1.dedupeSeenAt = make(map[string]time.Time)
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
	state2.dedupeSeenAt = make(map[string]time.Time)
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
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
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
		dedupeSeenAt:  make(map[string]time.Time),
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
		dedupeSeenAt:  make(map[string]time.Time),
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
		cfg:          cfg,
		ingestSink:   errSink{err: context.DeadlineExceeded},
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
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
		cfg:          cfg,
		ingestSink:   &fakeSink{},
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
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
		cfg:          cfg,
		ingestSink:   &capturedSink{},
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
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
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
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

type switchableSink struct {
	mu          sync.Mutex
	failNext    int
	failIDs     map[string]bool
	failAll     bool
	err         error
	events      [][]byte
	attempts    int
	onAttemptCh chan struct{}
}

func (s *switchableSink) Name() string { return "switchable" }

func (s *switchableSink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	s.mu.Lock()
	s.attempts++
	notify := s.onAttemptCh
	var ev map[string]any
	_ = json.Unmarshal(encoded, &ev)
	id, _ := ev["event_id"].(string)
	shouldFail := s.failAll || (s.failIDs != nil && s.failIDs[id])
	if !shouldFail && s.failNext > 0 {
		s.failNext--
		shouldFail = true
	}
	failErr := s.err
	if !shouldFail {
		cp := append([]byte(nil), encoded...)
		s.events = append(s.events, cp)
	}
	s.mu.Unlock()
	if notify != nil {
		select {
		case notify <- struct{}{}:
		default:
		}
	}
	if shouldFail {
		if failErr == nil {
			failErr = context.DeadlineExceeded
		}
		return failErr
	}
	return nil
}

func (s *switchableSink) Flush(_ context.Context) error { return nil }
func (s *switchableSink) Close(_ context.Context) error { return nil }

func (s *switchableSink) SetFailAll(fail bool) {
	s.mu.Lock()
	s.failAll = fail
	s.mu.Unlock()
}

func (s *switchableSink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}

func (s *switchableSink) Attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts
}

func TestSpoolDLQAdvancesCheckpointAndCompacts(t *testing.T) {
	for _, mode := range []string{"spool", "hybrid"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testCollectorConfig()
			cfg.reliabilityMode = mode
			cfg.spoolDir = t.TempDir()
			// Tight spool capacity: enough for 2-3 records, far smaller than 10 records.
			cfg.maxSpoolBytes = 160
			cfg.spoolFsync = true
			cfg.retryEnabled = true
			cfg.retryMaxAttempts = 2
			cfg.retryInitialBackoff = time.Millisecond
			cfg.retryMaxBackoff = time.Millisecond
			cfg.dlqEnabled = true
			cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

			sink := &switchableSink{
				failIDs: map[string]bool{"fail-1": true},
				err:     context.DeadlineExceeded,
			}
			state := &collectorState{
				cfg:          cfg,
				ingestSink:   sink,
				rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
				rng:          randSourceForTests(),
				dedupeSeenAt: make(map[string]time.Time),
			}
			state.ready.Store(true)
			state.sinkHealthy.Store(true)
			state.spoolHealthy.Store(true)
			state.diskHealthy.Store(true)
			if err := state.initReliability(); err != nil {
				t.Fatalf("init reliability: %v", err)
			}
			defer state.closeReliability()

			// Ingest failing event.
			rec := httptest.NewRecorder()
			state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"fail-1","event":"bad"}`)))
			if rec.Code != http.StatusAccepted {
				t.Fatalf("failing event ingest status = %d, want 202", rec.Code)
			}

			// Wait for durable DLQ write and spool compaction.
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if state.metrics.spoolBytes.Load() == 0 && state.metrics.sinkWriteErrors.Load() >= 1 {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if got := state.metrics.spoolBytes.Load(); got != 0 {
				t.Fatalf("spoolBytes = %d after durable DLQ write, want 0", got)
			}

			// Verify exactly one DLQ entry (no duplicate between Process and processSpoolEvent).
			rawDLQ, err := os.ReadFile(cfg.dlqPath)
			if err != nil {
				t.Fatalf("read dlq: %v", err)
			}
			dlqLines := strings.Split(strings.TrimSpace(string(rawDLQ)), "\n")
			if len(dlqLines) != 1 || dlqLines[0] == "" {
				t.Fatalf("DLQ entry count = %d, want 1; content: %q", len(dlqLines), string(rawDLQ))
			}
			var dlqEntry struct {
				Raw string `json:"raw"`
			}
			if err := json.Unmarshal([]byte(dlqLines[0]), &dlqEntry); err != nil {
				t.Fatalf("decode DLQ entry: %v", err)
			}
			if !strings.Contains(dlqEntry.Raw, `"event_id":"fail-1"`) {
				t.Fatalf("unexpected DLQ entry raw: %s", dlqEntry.Raw)
			}

			// Sustained ingestion after the failed event must keep returning 202 and compacting.
			const okCount = 10
			for i := 0; i < okCount; i++ {
				payload := `{"event_id":"ok-` + string(rune('a'+i)) + `","event":"good-payload"}`
				rec := httptest.NewRecorder()
				state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(payload)))
				if rec.Code != http.StatusAccepted {
					t.Fatalf("event %d ingest status = %d, want 202 (body: %s)", i, rec.Code, rec.Body.String())
				}
				wait := time.Now().Add(2 * time.Second)
				for time.Now().Before(wait) {
					if sink.Len() >= i+1 && state.metrics.spoolBytes.Load() == 0 {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
			}

			if got := sink.Len(); got != okCount {
				t.Fatalf("delivered events = %d, want %d", got, okCount)
			}
			if got := state.metrics.spoolBytes.Load(); got != 0 {
				t.Fatalf("final spoolBytes = %d, want 0", got)
			}
			spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
			st, err := os.Stat(spoolPath)
			if err != nil {
				t.Fatalf("stat spool: %v", err)
			}
			if st.Size() != 0 {
				t.Fatalf("spool file size = %d, want 0", st.Size())
			}
		})
	}
}

func TestSpoolDLQDisabledPreservesEventUntilRecovery(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = false
	cfg.retryInitialBackoff = 5 * time.Millisecond
	cfg.retryMaxBackoff = 10 * time.Millisecond
	cfg.dlqEnabled = false

	sink := &switchableSink{
		failAll: true,
		err:     context.DeadlineExceeded,
	}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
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
	state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"retain-1","event":"a"}`)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status = %d, want 202", rec.Code)
	}

	// Wait for at least 2 retry attempts while sink is down.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Attempts() >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if sink.Attempts() < 2 {
		t.Fatalf("expected in-place retries while sink is down, got %d attempts", sink.Attempts())
	}

	// Checkpoint must remain pinned at 0 and spool must retain the event.
	state.spoolMu.Lock()
	pos := state.spoolProcessedPos
	state.spoolMu.Unlock()
	if pos != 0 {
		t.Fatalf("spoolProcessedPos advanced to %d while DLQ is disabled", pos)
	}
	if state.metrics.spoolBytes.Load() == 0 {
		t.Fatal("spoolBytes truncated to 0 while DLQ is disabled")
	}

	// Recover the sink; the pinned event must be delivered and the spool compacted.
	sink.SetFailAll(false)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 1 && state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := sink.Len(); got != 1 {
		t.Fatalf("delivered events after recovery = %d, want 1", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes after recovery = %d, want 0", got)
	}
}

func TestSpoolUnwritableDLQPreservesEventUntilRecovery(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = false
	cfg.retryInitialBackoff = 5 * time.Millisecond
	cfg.retryMaxBackoff = 10 * time.Millisecond
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

	sink := &switchableSink{
		failAll: true,
		err:     context.DeadlineExceeded,
	}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	// Initialize processor and break its DLQ file handle by removing the parent
	// directory and triggering a RewriteDLQ reopen failure.
	if err := state.ensureProcessor(); err != nil {
		t.Fatalf("ensure processor: %v", err)
	}
	dlqDir := filepath.Dir(cfg.dlqPath)
	if err := os.RemoveAll(dlqDir); err != nil {
		t.Fatalf("remove dlq dir: %v", err)
	}
	if err := state.processor.RewriteDLQ(func() (bool, error) { return true, nil }); err == nil {
		t.Fatal("expected RewriteDLQ reopen to fail after removing DLQ directory")
	}

	rec := httptest.NewRecorder()
	state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"unwritable-dlq-1","event":"a"}`)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status = %d, want 202", rec.Code)
	}

	// Wait for multiple attempts with unwritable DLQ.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Attempts() >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if sink.Attempts() < 2 {
		t.Fatalf("expected retries when DLQ write fails, got %d attempts", sink.Attempts())
	}

	state.spoolMu.Lock()
	pos := state.spoolProcessedPos
	state.spoolMu.Unlock()
	if pos != 0 {
		t.Fatalf("spoolProcessedPos advanced to %d despite unwritable DLQ", pos)
	}
	if state.metrics.spoolBytes.Load() == 0 {
		t.Fatal("spoolBytes truncated to 0 despite unwritable DLQ")
	}

	// Once sink recovers, the pinned event must be delivered and spool compacted.
	sink.SetFailAll(false)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 1 && state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := sink.Len(); got != 1 {
		t.Fatalf("delivered events after recovery = %d, want 1", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes after recovery = %d, want 0", got)
	}
}

func TestSpoolQuarantinedRecordAdvancesCheckpoint(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.schemaMode = "quarantine"
	cfg.schemaSchemaVersion = "1.0"
	cfg.schemaEventVersion = "1.0"
	cfg.schemaQuarantinePath = filepath.Join(t.TempDir(), "quarantine.ndjson")
	cfg.schemaRegistry = []collectorconfig.SchemaRegistryEntry{{
		SchemaVersion:  "1.0",
		EventVersion:   "1.0",
		RequiredFields: []string{"event_id", "timestamp", "required_field"},
	}}

	sink := &capturedSink{}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}
	defer state.closeReliability()

	// Append directly to spool (bypassing HTTP schema pre-check) so the processor's
	// quarantine path handles record 1 and delivers record 2.
	invalidRaw := []byte(`{"event_id":"q-1","timestamp":"2026-01-01T00:00:00Z","schema_version":"1.0","event_version":"1.0"}`)
	validRaw := []byte(`{"event_id":"q-2","timestamp":"2026-01-01T00:00:00Z","schema_version":"1.0","event_version":"1.0","required_field":"ok"}`)
	if err := state.appendAndEnqueueSpool(invalidRaw); err != nil {
		t.Fatalf("append invalid record: %v", err)
	}
	if err := state.appendAndEnqueueSpool(validRaw); err != nil {
		t.Fatalf("append valid record: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink.Len() == 1 && state.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := sink.Len(); got != 1 {
		t.Fatalf("delivered valid events = %d, want 1", got)
	}
	if got := state.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes = %d after quarantine + valid delivery, want 0", got)
	}

	qRaw, err := os.ReadFile(cfg.schemaQuarantinePath)
	if err != nil {
		t.Fatalf("read quarantine file: %v", err)
	}
	var qEntry struct {
		Raw string `json:"raw"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(qRaw), &qEntry); err != nil {
		t.Fatalf("decode quarantine entry: %v (content: %q)", err, string(qRaw))
	}
	if !strings.Contains(qEntry.Raw, `"event_id":"q-1"`) {
		t.Fatalf("expected quarantined record in quarantine file, got %q", qEntry.Raw)
	}
}

func TestSpoolShutdownDuringRetryBackoffSkipsDLQAndPreservesRecord(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = t.TempDir()
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = true
	cfg.retryMaxAttempts = 3
	cfg.retryInitialBackoff = 5 * time.Second
	cfg.retryMaxBackoff = 5 * time.Second
	cfg.dlqEnabled = true
	cfg.dlqPath = filepath.Join(t.TempDir(), "dlq.ndjson")

	attemptCh := make(chan struct{}, 4)
	sink := &switchableSink{
		failAll:     true,
		err:         context.DeadlineExceeded,
		onAttemptCh: attemptCh,
	}
	state := &collectorState{
		cfg:          cfg,
		ingestSink:   sink,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)
	if err := state.initReliability(); err != nil {
		t.Fatalf("init reliability: %v", err)
	}

	rec := httptest.NewRecorder()
	state.handleIngest(rec, httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"event_id":"shutdown-backoff-1","event":"a"}`)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status = %d, want 202", rec.Code)
	}

	// Wait until the first delivery attempt fails and enters the 5s retry backoff.
	select {
	case <-attemptCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first delivery attempt")
	}

	// Trigger shutdown cancellation during retry backoff.
	start := time.Now()
	state.reliabilityCancel()
	state.closeReliability()
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("shutdown during retry backoff took %v, expected immediate exit", elapsed)
	}

	// DLQ must be empty because shutdown interrupted retry backoff.
	rawDLQ, err := os.ReadFile(cfg.dlqPath)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("read dlq: %v", err)
	}
	if strings.TrimSpace(string(rawDLQ)) != "" {
		t.Fatalf("unexpected DLQ write during shutdown backoff: %q", string(rawDLQ))
	}

	// Spool checkpoint must remain at 0 and spool file must still contain the record.
	if state.spoolProcessedPos != 0 {
		t.Fatalf("spoolProcessedPos = %d, want 0", state.spoolProcessedPos)
	}
	spoolPath := filepath.Join(cfg.spoolDir, cfg.spoolFile)
	spoolData, err := os.ReadFile(spoolPath)
	if err != nil {
		t.Fatalf("read spool: %v", err)
	}
	if !strings.Contains(string(spoolData), `"event_id":"shutdown-backoff-1"`) {
		t.Fatalf("record lost from spool on shutdown: %q", string(spoolData))
	}
}

func TestSpoolCrashRecoveryAfterDLQAndDeliveredRecords(t *testing.T) {
	spoolDir := t.TempDir()
	dlqPath := filepath.Join(t.TempDir(), "dlq.ndjson")

	cfg := testCollectorConfig()
	cfg.reliabilityMode = "spool"
	cfg.spoolDir = spoolDir
	cfg.maxSpoolBytes = 1024 * 1024
	cfg.spoolFsync = true
	cfg.retryEnabled = true
	cfg.retryMaxAttempts = 1
	cfg.retryInitialBackoff = time.Millisecond
	cfg.retryMaxBackoff = time.Millisecond
	cfg.dlqEnabled = true
	cfg.dlqPath = dlqPath

	// Seed spool with 3 records:
	// 1. fail-1 (fails -> DLQ)
	// 2. ok-2 (succeeds -> delivered)
	// 3. pending-3 (remains unprocessed when collector stops)
	spoolPath := filepath.Join(spoolDir, cfg.spoolFile)
	r1 := `{"event_id":"fail-1","event":"first"}` + "\n"
	r2 := `{"event_id":"ok-2","event":"second"}` + "\n"
	r3 := `{"event_id":"pending-3","event":"third"}` + "\n"
	if err := os.WriteFile(spoolPath, []byte(r1+r2+r3), 0o600); err != nil {
		t.Fatalf("seed spool: %v", err)
	}

	// Run instance 1: open spool and process only records 1 and 2 via processSpoolEvent
	// (simulating a crash right after record 2 completes and updates .pos, before record 3).
	sink1 := &switchableSink{
		failIDs: map[string]bool{"fail-1": true},
		err:     context.DeadlineExceeded,
	}
	spoolFile, err := os.OpenFile(spoolPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open spool: %v", err)
	}
	state1 := &collectorState{
		cfg:          cfg,
		ingestSink:   sink1,
		spoolFile:    spoolFile,
		spoolPosFile: spoolPath + ".pos",
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state1.reliabilityCtx, state1.reliabilityCancel = context.WithCancel(context.Background())

	item1 := spoolDelivery{
		payload:     []byte(strings.TrimSpace(r1)),
		startOffset: 0,
		endOffset:   int64(len(r1)),
	}
	item2 := spoolDelivery{
		payload:     []byte(strings.TrimSpace(r2)),
		startOffset: int64(len(r1)),
		endOffset:   int64(len(r1) + len(r2)),
	}
	if outcome := state1.processSpoolEvent(item1); outcome != spoolOutcomeDone {
		t.Fatalf("record 1 outcome = %v, want spoolOutcomeDone", outcome)
	}
	if outcome := state1.processSpoolEvent(item2); outcome != spoolOutcomeDone {
		t.Fatalf("record 2 outcome = %v, want spoolOutcomeDone", outcome)
	}
	state1.closeReliability()

	if got := sink1.Len(); got != 1 {
		t.Fatalf("instance 1 delivered = %d, want 1", got)
	}
	rawDLQ, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read dlq: %v", err)
	}
	if lines := strings.Split(strings.TrimSpace(string(rawDLQ)), "\n"); len(lines) != 1 {
		t.Fatalf("DLQ lines = %d, want 1", len(lines))
	}

	// Restart as instance 2 with a healthy sink; replaySpool must read the persisted .pos
	// and deliver ONLY pending-3 (zero replay of fail-1 or ok-2).
	sink2 := &capturedSink{}
	state2 := &collectorState{
		cfg:          cfg,
		ingestSink:   sink2,
		rateLimiter:  rate.NewLimiter(rate.Limit(1000), 1000),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state2.ready.Store(true)
	state2.sinkHealthy.Store(true)
	state2.spoolHealthy.Store(true)
	state2.diskHealthy.Store(true)
	if err := state2.initReliability(); err != nil {
		t.Fatalf("init reliability on restart: %v", err)
	}
	defer state2.closeReliability()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sink2.Len() == 1 && state2.metrics.spoolBytes.Load() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	if got := sink2.Len(); got != 1 {
		t.Fatalf("replayed events on restart = %d, want 1 (only pending-3)", got)
	}
	sink2.mu.Lock()
	replayed := string(sink2.events[0])
	sink2.mu.Unlock()
	if !strings.Contains(replayed, `"event_id":"pending-3"`) {
		t.Fatalf("unexpected replayed event: %s", replayed)
	}
	if got := state2.metrics.spoolBytes.Load(); got != 0 {
		t.Fatalf("spoolBytes after restart replay = %d, want 0", got)
	}
}
