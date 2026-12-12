package prometheus

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/sdks/go"
	prom "github.com/prometheus/client_golang/prometheus"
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

func TestPrometheusOnErrorDoesNotDecrementBuffer(t *testing.T) {
	stats := NewPrometheusStatsHandler("loza_observebuf", 4)
	stats.OnEventCreated()
	stats.OnError(context.DeadlineExceeded)
	if got := stats.Metrics().currentBufferSize.Load(); got != 1 {
		t.Fatalf("buffer size after error observation = %d, want 1", got)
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
	prom.Gauge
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
	sink, _ := loza.MemorySink()
	stats := NewPrometheusStatsHandler("loza_hook", 4)
	l, err := loza.New(loza.Test().WithSink(sink).WithStatsHandler(stats))
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := l.StartEvent(context.Background(), loza.Params{Event: "metrics.test"})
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
