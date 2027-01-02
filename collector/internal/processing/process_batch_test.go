package processing

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
)

type trackingBatchSink struct {
	name            string
	mu              sync.Mutex
	writeEventCalls int
	writeBatchCalls int
	batches         [][][]byte
	errs            []error
	onBatch         func(ctx context.Context, events [][]byte) error
}

func (s *trackingBatchSink) Name() string { return s.name }

func (s *trackingBatchSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	s.mu.Lock()
	s.writeEventCalls++
	s.mu.Unlock()
	return nil
}

func (s *trackingBatchSink) WriteBatch(ctx context.Context, events [][]byte) error {
	s.mu.Lock()
	idx := s.writeBatchCalls
	s.writeBatchCalls++
	cp := make([][]byte, len(events))
	for i, e := range events {
		cp[i] = append([]byte(nil), e...)
	}
	s.batches = append(s.batches, cp)
	var err error
	if idx < len(s.errs) {
		err = s.errs[idx]
	}
	fn := s.onBatch
	s.mu.Unlock()

	if fn != nil {
		return fn(ctx, events)
	}
	return err
}

func (s *trackingBatchSink) Flush(context.Context) error { return nil }
func (s *trackingBatchSink) Close(context.Context) error { return nil }

func (s *trackingBatchSink) counts() (eventCalls, batchCalls int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeEventCalls, s.writeBatchCalls
}

func (s *trackingBatchSink) totalEvents() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, b := range s.batches {
		total += len(b)
	}
	return total
}

// TestProcessBatchUsesWriteBatchAndParallelFanoutRegression fails if
// ProcessBatch reverts to sequential sink writes or single-event WriteEvent
// calls on a BatchSink.
func TestProcessBatchUsesWriteBatchAndParallelFanoutRegression(t *testing.T) {
	const (
		totalSinks = 3 // 1 primary + 2 secondary
		batchSize  = 100
	)

	var arrived atomic.Int32
	allArrived := make(chan struct{})
	barrierFn := func(ctx context.Context, _ [][]byte) error {
		if arrived.Add(1) == totalSinks {
			close(allArrived)
		}
		select {
		case <-allArrived:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			return errors.New("timed out waiting for parallel sink fanout: writes appear sequential")
		}
	}

	primary := &trackingBatchSink{name: "primary", onBatch: barrierFn}
	sec1 := &trackingBatchSink{name: "sec-1", onBatch: barrierFn}
	sec2 := &trackingBatchSink{name: "sec-2", onBatch: barrierFn}

	p, err := New(Config{
		DeliveryPolicy:      "require_all",
		ValidateJSONObjects: true,
	}, primary, []NamedSink{
		{Name: "sec-1", Sink: sec1},
		{Name: "sec-2", Sink: sec2},
	}, nil, rand.New(rand.NewSource(1)))
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	raws := make([][]byte, batchSize)
	for i := range raws {
		raws[i] = []byte(fmt.Sprintf(`{"event_id":"evt-%d","event":"checkout"}`, i))
	}

	results := p.ProcessBatch(context.Background(), raws)
	if len(results) != batchSize {
		t.Fatalf("len(results) = %d, want %d", len(results), batchSize)
	}
	for i, res := range results {
		if !res.Accepted || res.Err != nil || res.Outcome.SecondarySuccess != 2 {
			t.Fatalf("result[%d] = %+v, want accepted with 2 secondary successes", i, res)
		}
	}

	for _, s := range []*trackingBatchSink{primary, sec1, sec2} {
		evCalls, batchCalls := s.counts()
		if evCalls != 0 {
			t.Fatalf("sink %s received %d WriteEvent calls, want 0 (must use WriteBatch)", s.name, evCalls)
		}
		if batchCalls != 1 {
			t.Fatalf("sink %s received %d WriteBatch calls, want 1", s.name, batchCalls)
		}
		if got := s.totalEvents(); got != batchSize {
			t.Fatalf("sink %s received %d events, want %d", s.name, got, batchSize)
		}
	}
}

func TestProcessBatchMixedOutcomesMatchProcess(t *testing.T) {
	newTestProc := func(t *testing.T, sink collectorevent.Sink) *Processor {
		t.Helper()
		dir := t.TempDir()
		p, err := New(Config{
			DeliveryPolicy:      "require_primary",
			ValidateJSONObjects: true,
			DedupeEnabled:       true,
			DedupeKey:           "event_id",
			DedupeWindow:        time.Minute,
			DLQEnabled:          true,
			DLQPath:             filepath.Join(dir, "dlq.jsonl"),
			Schema: SchemaConfig{
				Mode:           "quarantine",
				SchemaVersion:  "v1",
				EventVersion:   "v1",
				QuarantinePath: filepath.Join(dir, "quarantine.jsonl"),
				Registry: []SchemaRegistryEntry{
					{SchemaVersion: "v1", EventVersion: "v1", RequiredFields: []string{"event_id", "service"}},
				},
			},
			Privacy: PrivacyConfig{
				Mode:      "enforce",
				Blocklist: []string{"email"},
			},
		}, sink, nil, nil, rand.New(rand.NewSource(7)))
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}

	raws := [][]byte{
		[]byte(`{"event_id":"evt-1","service":"api","email":"a@example.com"}`), // valid (redacted)
		[]byte(`not-an-object`),                                                // invalid JSON -> DLQ
		[]byte(`{"event_id":"evt-q"}`),                                         // missing required field -> quarantined
		[]byte(`{"event_id":"evt-1","service":"api"}`),                         // duplicate of evt-1
		[]byte(`{"event_id":"evt-2","service":"api","email":"b@example.com"}`), // valid (redacted)
	}

	seqSink := &trackingBatchSink{name: "seq"}
	batchSink := &trackingBatchSink{name: "batch"}
	pSeq := newTestProc(t, seqSink)
	pBatch := newTestProc(t, batchSink)

	seqResults := make([]Result, len(raws))
	for i, raw := range raws {
		seqResults[i] = pSeq.Process(context.Background(), raw)
	}
	batchResults := pBatch.ProcessBatch(context.Background(), raws)

	if len(batchResults) != len(seqResults) {
		t.Fatalf("len(batchResults) = %d, want %d", len(batchResults), len(seqResults))
	}
	for i := range raws {
		got, want := batchResults[i], seqResults[i]
		if got.Accepted != want.Accepted ||
			got.Invalid != want.Invalid ||
			got.Quarantined != want.Quarantined ||
			got.Deduped != want.Deduped ||
			got.DLQWritten != want.DLQWritten ||
			(got.Err == nil) != (want.Err == nil) {
			t.Fatalf("index %d mismatch:\ngot:  %+v\nwant: %+v", i, got, want)
		}
	}

	// Only the 2 valid non-deduped events should reach batchSink in a single WriteBatch call,
	// with PII already redacted.
	evCalls, batchCalls := batchSink.counts()
	if evCalls != 0 || batchCalls != 1 {
		t.Fatalf("batchSink calls = (event=%d, batch=%d), want (0, 1)", evCalls, batchCalls)
	}
	if batchSink.totalEvents() != 2 {
		t.Fatalf("batchSink received %d events, want 2", batchSink.totalEvents())
	}
	for i, payload := range batchSink.batches[0] {
		if strings.Contains(string(payload), "@example.com") {
			t.Fatalf("batch payload[%d] was not redacted: %s", i, string(payload))
		}
	}
}

func TestProcessBatchSecondaryFailuresDeterministicOrder(t *testing.T) {
	primary := &trackingBatchSink{name: "primary"}
	// Make sec-0 sleep slightly longer than sec-2 so sec-2 finishes first.
	sec0 := &trackingBatchSink{
		name: "sec-0",
		onBatch: func(context.Context, [][]byte) error {
			time.Sleep(15 * time.Millisecond)
			return errors.New("sec-0 failed")
		},
	}
	sec1 := &trackingBatchSink{name: "sec-1"}
	sec2 := &trackingBatchSink{
		name: "sec-2",
		onBatch: func(context.Context, [][]byte) error {
			return errors.New("sec-2 failed")
		},
	}

	p, err := New(Config{
		DeliveryPolicy:      "require_primary",
		ValidateJSONObjects: true,
	}, primary, []NamedSink{
		{Name: "sec-0", Sink: sec0},
		{Name: "sec-1", Sink: sec1},
		{Name: "sec-2", Sink: sec2},
	}, nil, rand.New(rand.NewSource(1)))
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	results := p.ProcessBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"1"}`),
		[]byte(`{"event_id":"2"}`),
	})
	for i, res := range results {
		if !res.Accepted || res.Err != nil {
			t.Fatalf("result[%d] expected accepted under require_primary, got %+v", i, res)
		}
		if res.Outcome.SecondarySuccess != 1 {
			t.Fatalf("result[%d] SecondarySuccess = %d, want 1", i, res.Outcome.SecondarySuccess)
		}
		gotNames := make([]string, len(res.Outcome.SecondaryFailures))
		for j, f := range res.Outcome.SecondaryFailures {
			gotNames[j] = f.Name
		}
		wantNames := []string{"sec-0", "sec-2"}
		if !reflect.DeepEqual(gotNames, wantNames) {
			t.Fatalf("result[%d] SecondaryFailures order = %v, want %v", i, gotNames, wantNames)
		}
	}
}

func TestProcessBatchRetryFallbackDLQAndOnDiskFull(t *testing.T) {
	t.Run("fallback succeeds stops retries and skips DLQ", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		diskFullCalls := 0

		primary := &trackingBatchSink{
			name: "primary",
			errs: []error{
				errors.New("no space left on device"),
				errors.New("still failing"),
			},
		}
		fallback := &trackingBatchSink{
			name: "fallback",
		}

		p, err := New(Config{
			DeliveryPolicy:        "require_primary",
			RetryEnabled:          true,
			RetryMaxAttempts:      2,
			RetryInitialBackoff:   time.Millisecond,
			RetryMaxBackoff:       2 * time.Millisecond,
			RetryJitter:           true,
			FallbackEnabled:       true,
			FallbackOnPrimaryFail: true,
			DLQEnabled:            true,
			DLQPath:               dlqPath,
			DLQOnPrimaryFail:      true,
			ValidateJSONObjects:   true,
			OnDiskFull: func() {
				diskFullCalls++
			},
		}, primary, nil, &NamedSink{Name: "fallback", Sink: fallback}, rand.New(rand.NewSource(42)))
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raws := [][]byte{
			[]byte(`{"event_id":"evt-1"}`),
			[]byte(`{"event_id":"evt-2"}`),
		}
		results := p.ProcessBatch(context.Background(), raws)
		if len(results) != 2 {
			t.Fatalf("len(results) = %d, want 2", len(results))
		}
		for i, res := range results {
			if !res.Accepted || res.Err != nil {
				t.Fatalf("result[%d] expected accepted after fallback success, got %+v", i, res)
			}
			if !res.Outcome.FallbackAttempted || res.Outcome.FallbackErr != nil {
				t.Fatalf("result[%d] expected fallback attempted without error, got %+v", i, res.Outcome)
			}
			if res.DLQWritten {
				t.Fatalf("result[%d] expected DLQWritten=false after fallback recovery", i)
			}
		}
		if _, batchCalls := primary.counts(); batchCalls != 1 {
			t.Fatalf("primary WriteBatch calls = %d, want 1", batchCalls)
		}
		if _, fbCalls := fallback.counts(); fbCalls != 1 {
			t.Fatalf("fallback WriteBatch calls = %d, want 1", fbCalls)
		}
		if diskFullCalls != 1 {
			t.Fatalf("OnDiskFull calls = %d, want 1", diskFullCalls)
		}

		dlqBytes, err := os.ReadFile(dlqPath)
		if err != nil && !os.IsNotExist(err) {
			t.Fatalf("read dlq: %v", err)
		}
		if strings.TrimSpace(string(dlqBytes)) != "" {
			t.Fatalf("expected empty DLQ on fallback recovery, got %q", string(dlqBytes))
		}
	})

	t.Run("fallback fails retries and writes DLQ", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		diskFullCalls := 0

		primary := &trackingBatchSink{
			name: "primary",
			errs: []error{
				errors.New("no space left on device"),
				errors.New("still failing"),
			},
		}
		fallback := &trackingBatchSink{
			name: "fallback",
			errs: []error{
				errors.New("fallback attempt 1 failed"),
				errors.New("fallback attempt 2 failed"),
			},
		}

		p, err := New(Config{
			DeliveryPolicy:        "require_primary",
			RetryEnabled:          true,
			RetryMaxAttempts:      2,
			RetryInitialBackoff:   time.Millisecond,
			RetryMaxBackoff:       2 * time.Millisecond,
			RetryJitter:           true,
			FallbackEnabled:       true,
			FallbackOnPrimaryFail: true,
			DLQEnabled:            true,
			DLQPath:               dlqPath,
			DLQOnPrimaryFail:      true,
			DLQOnFallbackFail:     true,
			ValidateJSONObjects:   true,
			OnDiskFull: func() {
				diskFullCalls++
			},
		}, primary, nil, &NamedSink{Name: "fallback", Sink: fallback}, rand.New(rand.NewSource(42)))
		if err != nil {
			t.Fatalf("new processor: %v", err)
		}
		defer func() { _ = p.Close() }()

		raws := [][]byte{
			[]byte(`{"event_id":"evt-1"}`),
			[]byte(`{"event_id":"evt-2"}`),
		}
		results := p.ProcessBatch(context.Background(), raws)
		if len(results) != 2 {
			t.Fatalf("len(results) = %d, want 2", len(results))
		}
		for i, res := range results {
			if res.Accepted || res.Err == nil {
				t.Fatalf("result[%d] expected failure when fallback fails, got %+v", i, res)
			}
			if !res.Outcome.FallbackAttempted || res.Outcome.FallbackErr == nil {
				t.Fatalf("result[%d] expected fallback attempted with error, got %+v", i, res.Outcome)
			}
			if !res.DLQWritten {
				t.Fatalf("result[%d] expected DLQWritten=true when fallback fails", i)
			}
		}
		if _, batchCalls := primary.counts(); batchCalls != 2 {
			t.Fatalf("primary WriteBatch calls = %d, want 2", batchCalls)
		}
		if _, fbCalls := fallback.counts(); fbCalls != 2 {
			t.Fatalf("fallback WriteBatch calls = %d, want 2", fbCalls)
		}
		if diskFullCalls != 1 {
			t.Fatalf("OnDiskFull calls = %d, want 1", diskFullCalls)
		}

		dlqBytes, err := os.ReadFile(dlqPath)
		if err != nil {
			t.Fatalf("read dlq: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(dlqBytes)), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 DLQ lines, got %d", len(lines))
		}
	})
}

func TestProcessBatchBestEffortAndNonBatchSinkFallback(t *testing.T) {
	primary := &trackingBatchSink{
		name: "primary",
		errs: []error{errors.New("primary down")},
	}
	// fakeSink implements Sink only (not BatchSink).
	secondary := &fakeSink{}

	p, err := New(Config{
		DeliveryPolicy:      "best_effort",
		ValidateJSONObjects: true,
	}, primary, []NamedSink{{Name: "sec-single", Sink: secondary}}, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = p.Close() }()

	results := p.ProcessBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"1"}`),
		[]byte(`{"event_id":"2"}`),
		[]byte(`{"event_id":"3"}`),
	})
	for i, res := range results {
		if !res.Accepted || res.Err != nil {
			t.Fatalf("result[%d] expected accepted under best_effort, got %+v", i, res)
		}
		if res.Outcome.PrimaryErr == nil || res.Outcome.SecondarySuccess != 1 {
			t.Fatalf("result[%d] unexpected outcome: %+v", i, res.Outcome)
		}
	}
	if got := secondary.Writes(); got != 3 {
		t.Fatalf("non-BatchSink secondary WriteEvent calls = %d, want 3", got)
	}
}
