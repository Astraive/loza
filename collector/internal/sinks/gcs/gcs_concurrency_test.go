package gcs

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
)

func newConcurrencyTestSink(t *testing.T, batchSize int, flushInterval time.Duration) *sink {
	t.Helper()
	got, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "test-bucket",
		ObjectKeyFn:   func() string { return "archive/test.ndjson" },
		BatchSize:     batchSize,
		FlushInterval: flushInterval,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := got.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

// TestWriteEventAndWriteBatchDoNotBlockOnInFlightPut verifies that concurrent
// WriteEvent and WriteBatch calls append to the buffer without blocking on an
// in-flight GCS upload.
func TestWriteEventAndWriteBatchDoNotBlockOnInFlightPut(t *testing.T) {
	entered := make(chan struct{})
	var enteredOnce sync.Once
	release := make(chan struct{})

	s := newConcurrencyTestSink(t, 100, time.Hour)
	s.putObjectFn = func(_ context.Context, _ []byte) error {
		enteredOnce.Do(func() { close(entered) })
		<-release
		return nil
	}
	ctx := context.Background()

	if err := s.WriteEvent(ctx, []byte(`{"id":"rec1"}`), nil); err != nil {
		t.Fatalf("seed write failed: %v", err)
	}

	flushDone := make(chan error, 1)
	go func() { flushDone <- s.Flush(ctx) }()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("flush upload did not start")
	}

	writeDone := make(chan error, 1)
	go func() { writeDone <- s.WriteEvent(ctx, []byte(`{"id":"rec2"}`), nil) }()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("concurrent WriteEvent failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("WriteEvent blocked on an in-flight GCS upload")
	}

	batchDone := make(chan error, 1)
	go func() {
		batchDone <- s.WriteBatch(ctx, [][]byte{
			[]byte(`{"id":"rec3"}`),
			[]byte(`{"id":"rec4"}`),
		})
	}()
	select {
	case err := <-batchDone:
		if err != nil {
			t.Fatalf("concurrent WriteBatch failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("WriteBatch blocked on an in-flight GCS upload")
	}

	close(release)

	select {
	case err := <-flushDone:
		if err != nil {
			t.Fatalf("flush failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not complete")
	}

	got := s.bufferedPayload()
	want := "{\"id\":\"rec2\"}\n{\"id\":\"rec3\"}\n{\"id\":\"rec4\"}\n"
	if got != want {
		t.Fatalf("unexpected buffer after concurrent writes:\ngot:  %q\nwant: %q", got, want)
	}
}

// TestConcurrentRestoresPreserveNDJSONAndFlushOnClose verifies that concurrent
// failed uploads restore intact NDJSON records without corrupting line
// boundaries and that Close flushes all restored records.
func TestConcurrentRestoresPreserveNDJSONAndFlushOnClose(t *testing.T) {
	var mu sync.Mutex
	var uploaded []string
	var calls atomic.Int32

	got, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "test-bucket",
		ObjectKeyFn:   func() string { return "archive/test.ndjson" },
		BatchSize:     2,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := got.(*sink)
	s.putObjectFn = func(_ context.Context, payload []byte) error {
		if calls.Add(1) <= 2 {
			return errors.New("simulated concurrent gcs failure")
		}
		mu.Lock()
		uploaded = append(uploaded, string(payload))
		mu.Unlock()
		return nil
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = s.WriteBatch(context.Background(), [][]byte{
			[]byte(`{"id":"a1"}`),
			[]byte(`{"id":"a2"}`),
		})
	}()
	go func() {
		defer wg.Done()
		_ = s.WriteBatch(context.Background(), [][]byte{
			[]byte(`{"id":"b1"}`),
			[]byte(`{"id":"b2"}`),
		})
	}()
	wg.Wait()

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(uploaded) != 1 {
		t.Fatalf("expected 1 final flush upload, got %d", len(uploaded))
	}
	lines := strings.Split(strings.TrimSpace(uploaded[0]), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 intact NDJSON lines, got %d: %q", len(lines), uploaded[0])
	}
	seen := make(map[string]bool, 4)
	for _, line := range lines {
		seen[line] = true
	}
	for _, want := range []string{`{"id":"a1"}`, `{"id":"a2"}`, `{"id":"b1"}`, `{"id":"b2"}`} {
		if !seen[want] {
			t.Fatalf("missing restored record %s in final flush %q", want, uploaded[0])
		}
	}
}

func TestWriteBatchAppliesSchemaProjection(t *testing.T) {
	gotSink, err := New(Config{
		Client: &storage.Client{},
		Bucket: "test-bucket",
		Schema: map[string]string{
			"id":     "event_id",
			"status": "status_code",
		},
		BatchSize:     10,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := gotSink.(*sink)
	s.putObjectFn = func(context.Context, []byte) error { return nil }
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	err = s.WriteBatch(context.Background(), [][]byte{
		[]byte(`{"event_id":"e1","status_code":200,"ignored":"x"}`),
		[]byte(`{"event_id":"e2","status_code":201,"ignored":"y"}`),
	})
	if err != nil {
		t.Fatalf("WriteBatch failed: %v", err)
	}

	got := s.bufferedPayload()
	if !strings.Contains(got, `"id":"e1"`) || !strings.Contains(got, `"status":200`) ||
		!strings.Contains(got, `"id":"e2"`) || !strings.Contains(got, `"status":201`) {
		t.Fatalf("projected payload missing fields: %s", got)
	}
	if strings.Contains(got, "ignored") {
		t.Fatalf("payload still contains ignored field: %s", got)
	}
}

func TestWriteBatchEmptyNoOp(t *testing.T) {
	s := newConcurrencyTestSink(t, 10, time.Hour)
	s.putObjectFn = func(context.Context, []byte) error { return nil }

	if err := s.WriteBatch(context.Background(), nil); err != nil {
		t.Fatalf("WriteBatch(nil) failed: %v", err)
	}
	if s.bufferedCount() != 0 {
		t.Fatalf("expected 0 buffered records, got %d", s.bufferedCount())
	}
}

func TestConcurrentWriteBatchFlushCloseRace(t *testing.T) {
	var delivered atomic.Int32
	gotSink, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "test-bucket",
		BatchSize:     3,
		FlushInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := gotSink.(*sink)
	s.putObjectFn = func(_ context.Context, payload []byte) error {
		delivered.Add(int32(strings.Count(string(payload), "\n")))
		return nil
	}

	var accepted atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if (id+i)%2 == 0 {
					if err := s.WriteBatch(context.Background(), [][]byte{
						[]byte(`{"event":"b1"}`),
						[]byte(`{"event":"b2"}`),
					}); err == nil {
						accepted.Add(2)
					}
				} else {
					if err := s.WriteEvent(context.Background(), []byte(`{"event":"e1"}`), nil); err == nil {
						accepted.Add(1)
					}
				}
				if i%5 == 0 {
					_ = s.Flush(context.Background())
				}
			}
		}(g)
	}

	time.Sleep(5 * time.Millisecond)
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()

	if got, want := delivered.Load(), accepted.Load(); got != want {
		t.Fatalf("delivered = %d, accepted = %d", got, want)
	}
}
