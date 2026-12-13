package otlp_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/processing"
	"github.com/astraive/loza/collector/internal/sinks/otlp"
)

type memorySink struct {
	name   string
	mu     sync.Mutex
	events []string
}

func (m *memorySink) Name() string { return m.name }

func (m *memorySink) WriteEvent(_ context.Context, encoded []byte, _ *collectorevent.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, string(encoded))
	return nil
}

func (*memorySink) Flush(context.Context) error { return nil }
func (*memorySink) Close(context.Context) error { return nil }

func (m *memorySink) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.events)
}

func TestProcessorSecondaryOTLPFailureTriggersFallbackAndDLQ(t *testing.T) {
	var failOTLP atomic.Bool
	failOTLP.Store(true)
	var deliveredRequests atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failOTLP.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		deliveredRequests.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	otlpSink, err := otlp.New(context.Background(), otlp.Config{
		Endpoint: srv.URL,
		Protocol: "http",
		Insecure: true,
		Timeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("otlp.New: %v", err)
	}
	defer func() { _ = otlpSink.Close(context.Background()) }()

	primary := &memorySink{name: "primary"}
	fallback := &memorySink{name: "fallback"}
	dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")

	proc, err := processing.New(
		processing.Config{
			DeliveryPolicy:          "require_all",
			RetryEnabled:            true,
			RetryMaxAttempts:        2,
			RetryInitialBackoff:     5 * time.Millisecond,
			RetryMaxBackoff:         10 * time.Millisecond,
			FallbackEnabled:         true,
			FallbackOnSecondaryFail: true,
			DLQEnabled:              true,
			DLQPath:                 dlqPath,
			DLQOnSecondaryFail:      true,
		},
		primary,
		[]processing.NamedSink{{Name: "otlp-secondary", Sink: otlpSink}},
		&processing.NamedSink{Name: "fallback", Sink: fallback},
		nil,
	)
	if err != nil {
		t.Fatalf("processing.New: %v", err)
	}
	defer func() { _ = proc.Close() }()

	payload := []byte(`{"event":"order.created","event_id":"evt-otlp-1"}`)
	res := proc.Process(context.Background(), payload)
	if res.Accepted {
		t.Fatalf("expected event not to be accepted under require_all while OTLP secondary is down")
	}
	if len(res.Outcome.SecondaryFailures) != 1 || res.Outcome.SecondaryFailures[0].Name != "otlp-secondary" {
		t.Fatalf("expected OTLP secondary failure, got %+v", res.Outcome.SecondaryFailures)
	}
	if !res.Outcome.FallbackAttempted || fallback.count() == 0 {
		t.Fatalf("expected fallback sink delivery on OTLP secondary failure, fallback count=%d", fallback.count())
	}
	if !res.DLQWritten {
		t.Fatalf("expected DLQ write on OTLP secondary failure")
	}
	dlqData, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("read DLQ file: %v", err)
	}
	if !strings.Contains(string(dlqData), "evt-otlp-1") {
		t.Fatalf("expected DLQ file to contain failed event, got %s", string(dlqData))
	}

	// Recover the OTLP endpoint and reprocess; the event must be delivered once
	// with no duplicate left behind from the failed attempts.
	failOTLP.Store(false)
	recovered := proc.Process(context.Background(), payload)
	if !recovered.Accepted || recovered.Err != nil {
		t.Fatalf("expected event to succeed after OTLP recovery, got accepted=%t err=%v", recovered.Accepted, recovered.Err)
	}
	if got := deliveredRequests.Load(); got != 1 {
		t.Fatalf("expected exactly 1 OTLP delivery after recovery, got %d", got)
	}
}
