package core

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetricsCollectorExportsPrometheusText(t *testing.T) {
	mc := NewMetricsCollector("loza_test", 8)
	mc.OnEventCreated()
	mc.OnRetry(12)
	mc.OnBackpressure()

	rec := httptest.NewRecorder()
	mc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	body := rec.Body.String()
	if !strings.Contains(body, `loza_test_events_created_total 1`) {
		t.Fatalf("expected events_created_total in metrics output, got %s", body)
	}
	if !strings.Contains(body, `loza_test_retry_total{attempt="12"} 1`) {
		t.Fatalf("expected retry_total label in metrics output, got %s", body)
	}
	if !strings.Contains(body, `loza_test_backpressure_total 1`) {
		t.Fatalf("expected backpressure_total in metrics output, got %s", body)
	}
}

func TestPrometheusStatsHandlerExposesMetrics(t *testing.T) {
	h := NewPrometheusStatsHandler("loza_obs", 4)
	h.OnEmit(nil)
	h.OnDeliveryFailed(nil, nil)

	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	body := rec.Body.String()
	if !strings.Contains(body, `loza_obs_events_emitted_total{status="success"} 1`) {
		t.Fatalf("expected emitted success metric, got %s", body)
	}
	if !strings.Contains(body, `loza_obs_events_emitted_total{status="failure"} 1`) {
		t.Fatalf("expected emitted failure metric, got %s", body)
	}
}

// TestValidationErrorDoesNotLeakBufferSize reproduces the case where an event
// is tracked by OnEventCreated but fails strict validation (and therefore only
// reports through OnError). Without a matching decrement, buffer_size drifts
// upward forever even though no event is queued for delivery.
func TestValidationErrorDoesNotLeakBufferSize(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_errbuf", 4)
	cfg := Test()
	cfg.Strict = true
	cfg.Service = "test"
	cfg.StatsHandler = stats

	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	// The invalid custom attr key is rejected by strict validation, which
	// reports through OnError without emitting or dropping the event.
	ctx := l.StartEvent(context.Background(), Params{
		Event:  "validation.error",
		Custom: []Attr{String("bad key", "x")},
	})
	_ = l.Finish(ctx, "success")
	if err := l.Emit(ctx); err == nil {
		t.Fatalf("expected strict validation to reject the event")
	}

	rec := httptest.NewRecorder()
	stats.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, "loza_errbuf_events_created_total 1") {
		t.Fatalf("expected the event to be tracked as created, got %s", body)
	}
	if !strings.Contains(body, "loza_errbuf_buffer_size 0") {
		t.Fatalf("expected buffer_size to return to 0 after a validation error, got %s", body)
	}
}

func TestDeliveryFailureDoesNotDecrementAnotherLiveEvent(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_deliverybuf", 4)
	cfg := Test()
	cfg.Sinks = []Sink{
		failingSink{err: context.DeadlineExceeded},
		failingSink{err: context.Canceled},
	}
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	live := l.StartEvent(context.Background(), Params{Event: "still.live"})
	defer func() {
		if err := l.Finish(live, "success"); err != nil {
			t.Errorf("finish live event: %v", err)
		}
	}()
	failed := l.StartEvent(context.Background(), Params{Event: "delivery.failure"})
	_ = l.Finish(failed, "failure")
	if err := l.Emit(failed); err == nil {
		t.Fatal("expected sink delivery failure")
	}

	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after multiple sink failures and one live event = %d, want 1", got)
	}
}

func TestPrometheusOnErrorDoesNotDecrementBuffer(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_observebuf", 4)
	stats.OnEventCreated()
	stats.OnError(context.DeadlineExceeded)
	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after error observation = %d, want 1", got)
	}
}

type failingEventEncoder struct{}

func (failingEventEncoder) EncodeEvent([]byte, *Event) ([]byte, error) {
	return nil, context.DeadlineExceeded
}

func TestEncodingErrorReleasesOnlyItsBufferSlot(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_encodebuf", 4)
	cfg := Test()
	cfg.Encoder = failingEventEncoder{}
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	failed := l.StartEvent(context.Background(), Params{Event: "encoding.failure"})
	_ = l.Finish(failed, "failure")
	if err := l.Emit(failed); err == nil {
		t.Fatal("expected encoding failure")
	}
	live := l.StartEvent(context.Background(), Params{Event: "still.live"})
	defer func() {
		if err := l.Finish(live, "success"); err != nil {
			t.Errorf("finish live event: %v", err)
		}
	}()

	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after one encoding failure and one live event = %d, want 1", got)
	}
}

func TestMarkEmittedReleasesBufferSlotOnce(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_markemittedbuf", 4)
	cfg := Test()
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := l.StartEvent(context.Background(), Params{Event: "mark.emitted"})
	ev, ok := FromContext(ctx)
	if !ok {
		t.Fatal("expected event in context")
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size before MarkEmitted = %d, want 1", got)
	}
	if !ev.MarkEmitted() {
		t.Fatal("expected first MarkEmitted call to transition event")
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
		t.Fatalf("buffer size after MarkEmitted = %d, want 0", got)
	}
	if ev.MarkEmitted() {
		t.Fatal("expected repeated MarkEmitted call to be idempotent")
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
		t.Fatalf("buffer size after repeated MarkEmitted = %d, want 0", got)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("expected Emit after MarkEmitted to be idempotent, got error: %v", err)
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
		t.Fatalf("buffer size after duplicate Emit = %d, want 0", got)
	}
}

type blockingEventSink struct {
	entered chan struct{}
	release chan struct{}
}

func (s *blockingEventSink) Name() string { return "blocking" }

func (s *blockingEventSink) WriteEvent(context.Context, []byte, *Event) error {
	close(s.entered)
	<-s.release
	return nil
}

func (s *blockingEventSink) Flush(context.Context) error { return nil }

func (s *blockingEventSink) Close(context.Context) error { return nil }

func TestMarkEmittedDuringEmitDoesNotReleaseBufferSlot(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_markemittingbuf", 4)
	sink := &blockingEventSink{entered: make(chan struct{}), release: make(chan struct{})}
	cfg := Test()
	cfg.Sinks = []Sink{sink}
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := l.StartEvent(context.Background(), Params{Event: "mark.emitting"})
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	emitDone := make(chan error, 1)
	go func() { emitDone <- l.Emit(ctx) }()

	<-sink.entered
	ev, ok := FromContext(ctx)
	if !ok {
		t.Fatal("expected event in context")
	}
	if ev.MarkEmitted() {
		t.Fatal("MarkEmitted must not transition an event while Emit is delivering")
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size while sink is blocked = %d, want 1", got)
	}

	close(sink.release)
	if err := <-emitDone; err != nil {
		t.Fatalf("emit: %v", err)
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
		t.Fatalf("buffer size after Emit completion = %d, want 0", got)
	}
}

func TestDecrementBufferSizeClampsAtZero(t *testing.T) {
	mc := NewMetricsCollector("loza_clamp", 8)
	for i := 0; i < 5; i++ {
		mc.OnEventDropped("clamp")
		if got := mc.currentBufferSize.Load(); got != 0 {
			t.Fatalf("decrement %d: currentBufferSize=%d, want 0", i, got)
		}
		if gauge := testutil.ToFloat64(mc.bufferSize); gauge != 0 {
			t.Fatalf("decrement %d: gauge=%v, want 0", i, gauge)
		}
	}
}

func TestDecrementBufferSizeDoesNotLoseConcurrentIncrements(t *testing.T) {
	const (
		rounds     = 500
		increments = 8
		decrements = 4
	)

	// With more increments than decrements, a correct clamp-at-zero counter
	// can never finish below increments-decrements, regardless of interleaving:
	// every decrement removes at most one from the count (clamping removes
	// less), while every increment is counted. The old Add(-1)/Store(0) pair
	// could overwrite an increment landing in its window and drop below this
	// floor, losing the update from both the counter and the gauge.
	const minSize = int64(increments - decrements)

	for round := 0; round < rounds; round++ {
		mc := NewMetricsCollector("loza_concurrent", 16)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(increments + decrements)

		for i := 0; i < decrements; i++ {
			go func() {
				defer wg.Done()
				<-start
				mc.OnEventDropped("race")
			}()
		}
		for i := 0; i < increments; i++ {
			go func() {
				defer wg.Done()
				<-start
				mc.OnEventCreated()
			}()
		}

		close(start)
		wg.Wait()

		if got := mc.currentBufferSize.Load(); got < minSize {
			t.Fatalf("round %d: lost concurrent increment: currentBufferSize=%d, want >= %d", round, got, minSize)
		}
	}
}
func TestBufferSizeGaugePublishesLatestConcurrentValue(t *testing.T) {
	mc := NewMetricsCollector("loza_publish", 8)
	blocking := &blockingBufferGauge{
		Gauge:          mc.bufferSize,
		firstEntered:   make(chan struct{}),
		firstRelease:   make(chan struct{}),
		secondEntered:  make(chan struct{}),
		secondRelease:  make(chan struct{}),
		secondComplete: make(chan struct{}),
	}
	mc.bufferSize = blocking

	firstDone := make(chan struct{})
	go func() {
		mc.OnEventCreated()
		close(firstDone)
	}()
	<-blocking.firstEntered

	terminalDone := make(chan struct{})
	go func() {
		mc.OnEventDropped("race")
		close(terminalDone)
	}()

	// If the terminal update can reach Gauge.Set while the creation's Set is
	// paused, publish the terminal value first and the older creation value
	// last. A correctly serialized update cannot reach its Set until the first
	// publication is released, so the timeout only serves as a deadlock escape
	// for that path.
	timer := time.NewTimer(time.Second)
	select {
	case <-blocking.secondEntered:
		close(blocking.secondRelease)
		<-blocking.secondComplete
		close(blocking.firstRelease)
	case <-timer.C:
		select {
		case <-blocking.secondEntered:
			close(blocking.secondRelease)
			<-blocking.secondComplete
			close(blocking.firstRelease)
		default:
			close(blocking.firstRelease)
			<-blocking.secondEntered
			close(blocking.secondRelease)
			<-blocking.secondComplete
		}
	}
	timer.Stop()
	<-firstDone
	<-terminalDone

	want := mc.currentBufferSize.Load()
	rec := httptest.NewRecorder()
	mc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if body := rec.Body.String(); !strings.Contains(body, "loza_publish_buffer_size 0") || want != 0 {
		t.Fatalf("Prometheus scrape = %q; buffer size = %d, want exported buffer size 0", body, want)
	}
	if got := testutil.ToFloat64(mc.bufferSize); got != float64(want) {
		t.Fatalf("buffer size gauge = %v, want current counter value %d", got, want)
	}
}

type blockingBufferGauge struct {
	prometheus.Gauge
	firstEntered   chan struct{}
	firstRelease   chan struct{}
	secondEntered  chan struct{}
	secondRelease  chan struct{}
	secondComplete chan struct{}
	calls          atomic.Int64
}

func (g *blockingBufferGauge) Set(value float64) {
	switch g.calls.Add(1) {
	case 1:
		close(g.firstEntered)
		<-g.firstRelease
	case 2:
		close(g.secondEntered)
		<-g.secondRelease
		g.Gauge.Set(value)
		close(g.secondComplete)
		return
	}
	g.Gauge.Set(value)
}

func TestLoggerFeedsPrometheusStatsHandler(t *testing.T) {
	sink, _ := MemorySink()
	stats := NewPrometheusStatsHandler("loza_hook", 4)
	l, err := New(Test().WithSink(sink).WithStatsHandler(stats))
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := l.StartEvent(context.Background(), Params{Event: "metrics.test"})
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("emit: %v", err)
	}

	rec := httptest.NewRecorder()
	stats.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	body := rec.Body.String()
	if !strings.Contains(body, `loza_hook_events_created_total 1`) {
		t.Fatalf("expected created counter in metrics output, got %s", body)
	}
	if !strings.Contains(body, `loza_hook_events_finished_total 1`) {
		t.Fatalf("expected finished counter in metrics output, got %s", body)
	}
	if !strings.Contains(body, `loza_hook_emit_duration_seconds_count 1`) {
		t.Fatalf("expected emit duration histogram in metrics output, got %s", body)
	}
}

type gaugeBlockingSink struct {
	entered chan struct{}
	release <-chan struct{}
}

func (s *gaugeBlockingSink) Name() string { return "gauge-blocking" }

func (s *gaugeBlockingSink) WriteEvent(context.Context, []byte, *Event) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return nil
}

func (s *gaugeBlockingSink) Flush(context.Context) error { return nil }

func (s *gaugeBlockingSink) Close(context.Context) error { return nil }

func TestAsyncQueueDropReleasesOnlyDroppedEventBufferSlot(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_async_dropbuf", 4)
	release := make(chan struct{})
	sink := &gaugeBlockingSink{
		entered: make(chan struct{}, 1),
		release: release,
	}
	cfg := Test()
	cfg.Sinks = []Sink{sink}
	cfg.Async = AsyncConfig{
		Enabled:      true,
		QueueSize:    1,
		Workers:      1,
		Backpressure: DropNewest,
	}
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() {
		close(release)
		if err := l.Close(); err != nil {
			t.Errorf("close logger: %v", err)
		}
	}()

	first := l.StartEvent(context.Background(), Params{Event: "queue.blocker"})
	_ = l.Finish(first, "success")
	if err := l.Emit(first); err != nil {
		t.Fatalf("emit first event: %v", err)
	}
	select {
	case <-sink.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first event did not reach the blocking sink")
	}

	queued := l.StartEvent(context.Background(), Params{Event: "queue.queued"})
	_ = l.Finish(queued, "success")
	if err := l.Emit(queued); err != nil {
		t.Fatalf("emit queued event: %v", err)
	}

	live := l.StartEvent(context.Background(), Params{Event: "queue.live"})
	rejected := l.StartEvent(context.Background(), Params{Event: "queue.rejected"})
	_ = l.Finish(rejected, "failure")
	if err := l.Emit(rejected); err != nil {
		t.Fatalf("emit rejected event: %v", err)
	}

	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after queue rejection with one live event = %d, want 1", got)
	}
	_ = l.Finish(live, "success")
}

func TestConcurrentDuplicateEmitPreservesLiveBufferSlot(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_duplicate_emitbuf", 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseSink := func() { releaseOnce.Do(func() { close(release) }) }
	sink := &gaugeBlockingSink{
		entered: make(chan struct{}, 1),
		release: release,
	}
	cfg := Test()
	cfg.Sinks = []Sink{sink}
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer func() {
		releaseSink()
		if err := l.Close(); err != nil {
			t.Errorf("close logger: %v", err)
		}
	}()

	emitting := l.StartEvent(context.Background(), Params{Event: "emit.concurrent"})
	_ = l.Finish(emitting, "success")
	live := l.StartEvent(context.Background(), Params{Event: "emit.neighbor"})
	done := make(chan error, 1)
	go func() {
		done <- l.Emit(emitting)
	}()
	select {
	case <-sink.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("winning emit did not reach the blocking sink")
	}

	if err := l.Emit(emitting); err == nil {
		t.Fatal("concurrent duplicate emit unexpectedly succeeded")
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 2 {
		t.Fatalf("buffer size while winning emit is live = %d, want 2", got)
	}

	releaseSink()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("winning emit: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("winning emit did not finish")
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after duplicate emit with one live neighbor = %d, want 1", got)
	}
	_ = l.Finish(live, "success")
}

type gatedValidationStats struct {
	*PrometheusStatsHandler
	entered chan struct{}
	release <-chan struct{}
}

func (s *gatedValidationStats) OnError(error) {
	s.entered <- struct{}{}
	<-s.release
}

func TestConcurrentValidationFailureReleasesBufferOnce(t *testing.T) {
	baseStats := NewPrometheusStatsHandler("loza_validation_racebuf", 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
	stats := &gatedValidationStats{
		PrometheusStatsHandler: baseStats,
		entered:                make(chan struct{}, 2),
		release:                release,
	}
	cfg := Test()
	cfg.Strict = true
	cfg.Service = "test"
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	defer releaseGate()

	ctx := l.StartEvent(context.Background(), Params{
		Event:  "validation.concurrent",
		Custom: []Attr{String("bad key", "x")},
	})
	_ = l.Finish(ctx, "success")

	results := make(chan error, 2)
	for range 2 {
		go func() { results <- l.Emit(ctx) }()
	}
	for range 2 {
		select {
		case <-stats.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("both emit calls did not reach validation error callback")
		}
	}
	releaseGate()
	for range 2 {
		select {
		case err := <-results:
			if err == nil {
				t.Fatal("invalid event passed validation")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("validation emit did not finish")
		}
	}

	if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
		t.Fatalf("buffer size after concurrent validation failures = %d, want 0", got)
	}
}

func TestManualEmitDoesNotReleaseStartEventBufferSlot(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_manual_emitbuf", 4)
	cfg := Test()
	cfg.Service = "test"
	cfg.Sinks = []Sink{NoopSink()}
	cfg.StatsHandler = stats
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	live := l.StartEvent(context.Background(), Params{Event: "start.live"})
	manual := &Event{Event: "manual.emit", Service: "test"}
	if err := l.EmitEvent(manual); err != nil {
		t.Fatalf("emit manually constructed event: %v", err)
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after manual event with one live reservation = %d, want 1", got)
	}

	_ = l.Finish(live, "success")
	if err := l.Emit(live); err != nil {
		t.Fatalf("emit reserved event: %v", err)
	}
	if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
		t.Fatalf("buffer size after reserved event terminates = %d, want 0", got)
	}
}

func TestCrossLoggerEmissionReleasesCreatingLoggerReservation(t *testing.T) {
	statsA := NewPrometheusStatsHandler("loza_cross_logger_a", 4)
	cfgA := Test()
	cfgA.Service = "test"
	cfgA.Sinks = []Sink{NoopSink()}
	cfgA.StatsHandler = statsA
	loggerA, err := New(cfgA)
	if err != nil {
		t.Fatalf("new logger A: %v", err)
	}

	statsB := NewPrometheusStatsHandler("loza_cross_logger_b", 4)
	cfgB := Test()
	cfgB.Service = "test"
	cfgB.Sinks = []Sink{NoopSink()}
	cfgB.StatsHandler = statsB
	loggerB, err := New(cfgB)
	if err != nil {
		t.Fatalf("new logger B: %v", err)
	}

	reservedCtx := loggerA.StartEvent(context.Background(), Params{Event: "owned.by.a"})
	_ = loggerA.Finish(reservedCtx, "success")
	reserved := loadEvent(reservedCtx)
	liveA := loggerA.StartEvent(context.Background(), Params{Event: "live.in.a"})
	liveB := loggerB.StartEvent(context.Background(), Params{Event: "live.in.b"})

	if err := loggerB.EmitEvent(reserved.Clone()); err != nil {
		t.Fatalf("emit clone through logger B: %v", err)
	}
	if got := statsA.Metrics().currentBufferSize.Load(); got != 2 {
		t.Fatalf("logger A buffer size after emitting an unreserved clone = %d, want 2", got)
	}
	if got := statsB.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("logger B buffer size after emitting an unreserved clone = %d, want 1", got)
	}

	if err := loggerB.EmitEvent(reserved); err != nil {
		t.Fatalf("emit logger A event through logger B: %v", err)
	}
	if got := statsA.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("logger A buffer size after cross-logger emission = %d, want 1", got)
	}
	if got := statsB.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("logger B buffer size after cross-logger emission = %d, want 1", got)
	}

	_ = loggerA.Finish(liveA, "success")
	_ = loggerB.Finish(liveB, "success")
}
func TestTerminalEventStateCannotBeOverwritten(t *testing.T) {
	for _, terminalState := range []EventState{
		EventStateEmitted,
		EventStateDeliveryFailed,
		EventStateFailedValidation,
	} {
		ev := &Event{}
		if !ev.markTerminalState(terminalState) {
			t.Fatalf("initial transition to %q failed", terminalState)
		}
		if ev.markTerminalState(EventStateEmitted) {
			t.Fatalf("terminal state %q was overwritten", terminalState)
		}
		if got := ev.State(); got != terminalState {
			t.Fatalf("state after attempted overwrite = %q, want %q", got, terminalState)
		}
	}
}
func TestMarkEmittedPreservesTerminalFailureAndSlotRelease(t *testing.T) {
	tests := []struct {
		name     string
		state    EventState
		terminal func(*Event) bool
	}{
		{
			name:  "delivery_failed",
			state: EventStateDeliveryFailed,
			terminal: func(ev *Event) bool {
				return ev.markDeliveryFailed()
			},
		},
		{
			name:  "validation_failed",
			state: EventStateFailedValidation,
			terminal: func(ev *Event) bool {
				return ev.markValidationFailed()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stats := NewPrometheusStatsHandler("loza_terminal_guard", 4)
			stats.OnEventCreated()
			ev := &Event{bufferSlotOwner: stats}
			if !tt.terminal(ev) {
				t.Fatalf("transition to %q failed", tt.state)
			}
			notifyEventTerminated(stats, ev)

			if ev.MarkEmitted() {
				t.Fatalf("MarkEmitted overwrote terminal state %q", tt.state)
			}
			if got := ev.State(); got != tt.state {
				t.Fatalf("state after MarkEmitted = %q, want %q", got, tt.state)
			}

			notifyEventTerminated(stats, ev)
			if got := stats.Metrics().currentBufferSize.Load(); got != 0 {
				t.Fatalf("buffer size after repeated terminal callbacks = %d, want 0", got)
			}
		})
	}
}
