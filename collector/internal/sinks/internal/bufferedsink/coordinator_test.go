package bufferedsink

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCloseModeRetryRestoresAndRetries(t *testing.T) {
	uploadErr := errors.New("temporary failure")
	var attempts atomic.Int32
	var uploaded [][]string
	var mu sync.Mutex

	c, err := New(Config[string]{
		Name:          "test",
		BatchSize:     10,
		FlushInterval: time.Hour,
		CloseMode:     CloseModeRetry,
		Upload: func(_ context.Context, batch []string) error {
			if attempts.Add(1) == 1 {
				return uploadErr
			}
			mu.Lock()
			uploaded = append(uploaded, append([]string(nil), batch...))
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.Add(context.Background(), "a"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := c.Close(context.Background()); !errors.Is(err, uploadErr) {
		t.Fatalf("first Close = %v, want %v", err, uploadErr)
	}
	if got := c.Len(); got != 1 {
		t.Fatalf("Len after failed Close = %d, want 1", got)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if got := c.Len(); got != 0 {
		t.Fatalf("Len after retry Close = %d, want 0", got)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("third Close = %v, want nil", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(uploaded) != 1 || len(uploaded[0]) != 1 || uploaded[0][0] != "a" {
		t.Fatalf("unexpected uploaded batches: %v", uploaded)
	}
}

func TestCloseModeOnceRestoreCachesError(t *testing.T) {
	uploadErr := errors.New("permanent failure")
	var attempts atomic.Int32

	c, err := New(Config[string]{
		Name:          "test",
		BatchSize:     10,
		FlushInterval: time.Hour,
		CloseMode:     CloseModeOnceRestore,
		Upload: func(context.Context, []string) error {
			attempts.Add(1)
			return uploadErr
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.Add(context.Background(), "a"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := c.Close(context.Background()); !errors.Is(err, uploadErr) {
			t.Fatalf("Close %d = %v, want %v", i, err, uploadErr)
		}
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts = %d, want 1", attempts.Load())
	}
	if got := c.Len(); got != 1 {
		t.Fatalf("Len = %d, want 1 (restored)", got)
	}
}

func TestCloseModeOnceDropDropsExplicitly(t *testing.T) {
	uploadErr := errors.New("upstream down")
	var attempts atomic.Int32

	c, err := New(Config[string]{
		Name:          "loki",
		BatchSize:     10,
		FlushInterval: time.Hour,
		CloseMode:     CloseModeOnceDrop,
		Upload: func(context.Context, []string) error {
			attempts.Add(1)
			return uploadErr
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.Add(context.Background(), "a"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := c.Add(context.Background(), "b"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	for i := 0; i < 3; i++ {
		err := c.Close(context.Background())
		if !errors.Is(err, uploadErr) || !strings.Contains(err.Error(), "dropping 2 buffered entries") {
			t.Fatalf("Close %d = %v, want wrapped drop error", i, err)
		}
	}
	if attempts.Load() != 1 {
		t.Fatalf("attempts = %d, want 1", attempts.Load())
	}
	if got := c.Len(); got != 0 {
		t.Fatalf("Len = %d, want 0 (dropped)", got)
	}
}

func TestCloseCancelsStalledPeriodicFlush(t *testing.T) {
	started := make(chan struct{})
	var startOnce sync.Once
	var calls atomic.Int32

	c, err := New(Config[string]{
		Name:          "test",
		BatchSize:     10,
		FlushInterval: 10 * time.Millisecond,
		FlushTimeout:  time.Minute,
		CloseMode:     CloseModeOnceRestore,
		Upload: func(ctx context.Context, _ []string) error {
			if calls.Add(1) == 1 {
				startOnce.Do(func() { close(started) })
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.Add(context.Background(), "item"); err != nil {
		t.Fatalf("Add: %v", err)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("periodic flush did not start")
	}

	done := make(chan error, 1)
	go func() { done <- c.Close(context.Background()) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung on stalled periodic flush")
	}
}

func TestConcurrentFlushFailureRestoresBeforeCloseFinalFlush(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	var calls atomic.Int32
	var delivered []string
	var mu sync.Mutex

	c, err := New(Config[string]{
		Name:          "test",
		BatchSize:     10,
		FlushInterval: time.Hour,
		CloseMode:     CloseModeOnceRestore,
		Upload: func(_ context.Context, batch []string) error {
			if calls.Add(1) == 1 {
				startOnce.Do(func() { close(started) })
				<-release
				return errors.New("transient flush error")
			}
			mu.Lock()
			delivered = append(delivered, batch...)
			mu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.Add(context.Background(), "item-1"); err != nil {
		t.Fatalf("Add: %v", err)
	}

	flushErr := make(chan error, 1)
	go func() { flushErr <- c.Flush(context.Background()) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("Flush did not start upload")
	}

	closeErr := make(chan error, 1)
	go func() { closeErr <- c.Close(context.Background()) }()

	select {
	case err := <-closeErr:
		close(release)
		t.Fatalf("Close returned before in-flight Flush completed: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	close(release)

	if err := <-flushErr; err == nil {
		t.Fatal("expected in-flight Flush to fail")
	}
	if err := <-closeErr; err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(delivered) != 1 || delivered[0] != "item-1" {
		t.Fatalf("delivered = %v, want [item-1]", delivered)
	}
}

func TestConcurrentAddFlushCloseRace(t *testing.T) {
	var delivered atomic.Int32
	c, err := New(Config[int]{
		Name:          "race",
		BatchSize:     3,
		FlushInterval: 5 * time.Millisecond,
		FlushTimeout:  time.Second,
		CloseMode:     CloseModeOnceRestore,
		Upload: func(_ context.Context, batch []int) error {
			delivered.Add(int32(len(batch)))
			return nil
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var accepted atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if err := c.Add(context.Background(), id*100+i); err == nil {
					accepted.Add(1)
				}
				if i%7 == 0 {
					_ = c.Flush(context.Background())
				}
			}
		}(g)
	}

	time.Sleep(5 * time.Millisecond)
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()

	if got, want := delivered.Load(), accepted.Load(); got != want {
		t.Fatalf("delivered = %d, accepted = %d (mismatch)", got, want)
	}
	if got := c.Len(); got != 0 {
		t.Fatalf("Len after Close = %d, want 0", got)
	}
}

func TestPeriodicFlushReportsErrors(t *testing.T) {
	errCh := make(chan error, 1)
	c, err := New(Config[string]{
		Name:          "test",
		BatchSize:     10,
		FlushInterval: 10 * time.Millisecond,
		FlushTimeout:  time.Second,
		CloseMode:     CloseModeOnceDrop,
		Upload: func(context.Context, []string) error {
			return fmt.Errorf("upload boom")
		},
		OnFlushError: func(err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = c.Close(context.Background()) }()

	if err := c.Add(context.Background(), "x"); err != nil {
		t.Fatalf("Add: %v", err)
	}

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "upload boom") {
			t.Fatalf("unexpected error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("periodic flush error was not reported")
	}
}
