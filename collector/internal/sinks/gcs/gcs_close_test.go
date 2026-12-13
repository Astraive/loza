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

func newCloseTestSink(t *testing.T) *sink {
	t.Helper()
	gotSink, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "bucket",
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := gotSink.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func TestCloseRetriesFinalFlushAfterFailure(t *testing.T) {
	s := newCloseTestSink(t)

	uploadErr := errors.New("simulated upload failure")
	var attempts atomic.Int32
	var uploaded [][]byte
	s.putObjectFn = func(_ context.Context, payload []byte) error {
		if attempts.Add(1) == 1 {
			return uploadErr
		}
		uploaded = append(uploaded, append([]byte(nil), payload...))
		return nil
	}

	if err := s.WriteEvent(context.Background(), []byte(`{"event":"retry-me"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	// The first Close cannot upload; the batch must remain buffered for a retry.
	if err := s.Close(context.Background()); !errors.Is(err, uploadErr) {
		t.Fatalf("first Close error = %v, want %v", err, uploadErr)
	}
	if s.bufferedCount() != 1 || !strings.Contains(s.bufferedPayload(), "retry-me") {
		t.Fatalf("batch was not restored after failed close flush: count=%d buf=%q", s.bufferedCount(), s.bufferedPayload())
	}

	// A second Close must retry the restored batch instead of reporting success.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("upload attempts = %d, want 2", attempts.Load())
	}
	if len(uploaded) != 1 || !strings.Contains(string(uploaded[0]), "retry-me") {
		t.Fatalf("unexpected uploaded payloads: %q", uploaded)
	}
	if s.bufferedCount() != 0 || len(s.bufferedPayload()) != 0 {
		t.Fatalf("buffer not drained after successful retry: count=%d buf=%q", s.bufferedCount(), s.bufferedPayload())
	}

	// Once drained, further Close calls are no-ops and never re-upload.
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("third Close: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("upload attempts after drained Close = %d, want 2", attempts.Load())
	}
}

func TestCloseFlushesBufferedDataOnce(t *testing.T) {
	s := newCloseTestSink(t)
	var attempts atomic.Int32
	s.putObjectFn = func(context.Context, []byte) error {
		attempts.Add(1)
		return nil
	}

	if err := s.WriteEvent(context.Background(), []byte(`{"event":"flush-on-close"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("upload attempts = %d, want 1", attempts.Load())
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("upload attempts after drained Close = %d, want 1", attempts.Load())
	}
}

// newFailingFlushSink builds a sink whose final flush fails deterministically
// without any network access.
func newFailingFlushSink(t *testing.T) *sink {
	t.Helper()
	gotSink, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "bucket",
		BatchSize:     10,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := gotSink.(*sink)
	s.putObjectFn = func(context.Context, []byte) error {
		return errors.New("object name is not valid UTF-8")
	}
	if err := s.WriteEvent(context.Background(), []byte(`{"event_id":"e1"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}
	return s
}

func assertFlushError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected Close to return the final flush error, got nil")
	}
	if !strings.Contains(err.Error(), "not valid UTF-8") {
		t.Fatalf("expected final flush error from the GCS writer, got %v", err)
	}
}

func TestCloseReturnsFlushErrorToEveryCaller(t *testing.T) {
	t.Run("subsequent callers", func(t *testing.T) {
		s := newFailingFlushSink(t)
		ctx := context.Background()

		first := s.Close(ctx)
		assertFlushError(t, first)

		for i := 0; i < 3; i++ {
			err := s.Close(ctx)
			assertFlushError(t, err)
			if err.Error() != first.Error() {
				t.Fatalf("caller %d got a different error: got %v, want %v", i+1, err, first)
			}
		}
	})

	t.Run("concurrent callers", func(t *testing.T) {
		s := newFailingFlushSink(t)
		const callers = 8
		start := make(chan struct{})
		errs := make([]error, callers)
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				errs[i] = s.Close(context.Background())
			}(i)
		}
		close(start)
		wg.Wait()

		for i, err := range errs {
			assertFlushError(t, err)
			if i > 0 && err.Error() != errs[0].Error() {
				t.Fatalf("caller %d got a different error: got %v, want %v", i, err, errs[0])
			}
		}
	})
}

func TestCloseWaitsForInFlightFlushAndFlushesRestoredRecord(t *testing.T) {
	s := newCloseTestSink(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	var attempts atomic.Int32
	var mu sync.Mutex
	var uploaded []string

	s.putObjectFn = func(_ context.Context, payload []byte) error {
		if attempts.Add(1) == 1 {
			startOnce.Do(func() { close(started) })
			<-release
			return errors.New("transient gcs failure")
		}
		mu.Lock()
		uploaded = append(uploaded, string(payload))
		mu.Unlock()
		return nil
	}

	if err := s.WriteEvent(context.Background(), []byte(`{"id":"in-flight"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	flushErr := make(chan error, 1)
	go func() { flushErr <- s.Flush(context.Background()) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight flush did not start")
	}

	closeErr := make(chan error, 1)
	go func() { closeErr <- s.Close(context.Background()) }()

	select {
	case err := <-closeErr:
		close(release)
		t.Fatalf("Close returned before in-flight flush completed: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	close(release)

	if err := <-flushErr; err == nil {
		t.Fatal("expected in-flight flush to fail")
	}
	if err := <-closeErr; err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(uploaded) != 1 || !strings.Contains(uploaded[0], "in-flight") {
		t.Fatalf("restored record was not uploaded by Close: %q", uploaded)
	}
}

func TestCloseReturnsWhenPeriodicFlushStalls(t *testing.T) {
	started := make(chan struct{})
	var startOnce sync.Once
	var calls atomic.Int32

	gotSink, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "bucket",
		BatchSize:     100,
		FlushInterval: 10 * time.Millisecond,
		FlushTimeout:  time.Minute,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := gotSink.(*sink)
	s.putObjectFn = func(ctx context.Context, _ []byte) error {
		if calls.Add(1) == 1 {
			startOnce.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}

	if err := s.WriteEvent(context.Background(), []byte(`{"id":"stalled"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("periodic flush did not start")
	}

	done := make(chan error, 1)
	go func() { done <- s.Close(context.Background()) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung while periodic flush was stalled")
	}
}

func TestConcurrentWriteFlushCloseRace(t *testing.T) {
	var delivered atomic.Int32
	gotSink, err := New(Config{
		Client:        &storage.Client{},
		Bucket:        "bucket",
		BatchSize:     3,
		FlushInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := gotSink.(*sink)
	s.putObjectFn = func(_ context.Context, payload []byte) error {
		lines := strings.Count(string(payload), "\n")
		delivered.Add(int32(lines))
		return nil
	}

	var accepted atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if err := s.WriteEvent(context.Background(), []byte(`{"event":"x"}`), nil); err == nil {
					accepted.Add(1)
				}
				if i%5 == 0 {
					_ = s.Flush(context.Background())
				}
			}
		}()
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
