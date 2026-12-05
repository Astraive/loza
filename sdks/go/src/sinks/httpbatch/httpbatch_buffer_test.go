package httpbatch

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSinkBoundsBufferOnOverflow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	var drops atomic.Int64
	got, err := New(Config{
		URL:           server.URL,
		BatchSize:     1000,
		FlushInterval: time.Hour,
		MaxBufferSize: 3,
		OnDrop:        func(string) { drops.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	impl := got.(*sink)
	for i := 0; i < 10; i++ {
		if err := got.WriteEvent(context.Background(), []byte(fmt.Sprintf("event-%d\n", i)), nil); err != nil {
			t.Fatalf("WriteEvent %d: %v", i, err)
		}
	}
	if n := impl.Size(); n != 3 {
		t.Fatalf("buffered events = %d, want MaxBufferSize 3", n)
	}
	if n := impl.DroppedCount(); n != 7 {
		t.Fatalf("dropped count = %d, want 7", n)
	}
	if n := drops.Load(); n != 7 {
		t.Fatalf("OnDrop notifications = %d, want 7", n)
	}
	_ = got.Close(context.Background())
}

func TestSinkBoundsRetainedFailedBatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "retry", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	got, err := New(Config{
		URL:           server.URL,
		BatchSize:     1,
		FlushInterval: time.Hour,
		MaxBufferSize: 2,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	impl := got.(*sink)
	for i := 0; i < 6; i++ {
		_ = got.WriteEvent(context.Background(), []byte("event\n"), nil)
	}
	if n := impl.Size(); n > 2 {
		t.Fatalf("buffered events = %d, want <= MaxBufferSize 2", n)
	}
	if impl.DroppedCount() == 0 {
		t.Fatal("expected dropped-event metrics under sustained collector failure")
	}
	_ = got.Close(context.Background())
}

func TestSinkWriteBatchAppliesConfiguredBufferCap(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			close(entered)
			<-release
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	var drops atomic.Int64
	got, err := New(Config{
		URL:           server.URL,
		BatchSize:     100,
		FlushInterval: time.Hour,
		MaxBufferSize: 2,
		OnDrop:        func(string) { drops.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		unblock()
		_ = got.Close(context.Background())
	})
	impl := got.(*sink)

	first := make(chan error, 1)
	go func() {
		first <- impl.WriteBatch(context.Background(), [][]byte{[]byte("a\n")}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		unblock()
		t.Fatal("first batch did not start delivery")
	}

	second := make(chan error, 1)
	go func() {
		second <- impl.WriteBatch(context.Background(), [][]byte{
			[]byte("b\n"),
			[]byte("c\n"),
			[]byte("d\n"),
		}, nil)
	}()
	deadline := time.Now().Add(time.Second)
	for impl.Size() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	buffered := impl.Size()
	dropped := impl.DroppedCount()
	unblock()

	if err := <-first; err != nil {
		t.Fatalf("first WriteBatch: %v", err)
	}
	if err := <-second; err != nil {
		t.Fatalf("second WriteBatch: %v", err)
	}
	if buffered != 2 {
		t.Fatalf("waiting batch buffered %d events, want MaxBufferSize 2", buffered)
	}
	if dropped != 1 || impl.DroppedCount() != 1 {
		t.Fatalf("dropped count = %d, want 1", impl.DroppedCount())
	}
	if drops.Load() != 1 {
		t.Fatalf("OnDrop notifications = %d, want 1", drops.Load())
	}
}

func TestSinkFailedRestoreUsesConfiguredMaxBufferSize(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			close(entered)
			<-release
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)

	var drops atomic.Int64
	var errors atomic.Int64
	got, err := New(Config{
		URL:           server.URL,
		BatchSize:     100,
		FlushInterval: time.Hour,
		MaxBufferSize: 2,
		OnDrop:        func(string) { drops.Add(1) },
		OnError:       func(error) { errors.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		unblock()
		_ = got.Close(context.Background())
	})
	impl := got.(*sink)

	first := make(chan error, 1)
	go func() {
		first <- impl.WriteBatch(context.Background(), [][]byte{
			[]byte("a\n"),
			[]byte("b\n"),
		}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		unblock()
		t.Fatal("failed batch did not start delivery")
	}
	for _, event := range [][]byte{[]byte("c\n"), []byte("d\n")} {
		if err := got.WriteEvent(context.Background(), event, nil); err != nil {
			t.Fatalf("buffer event: %v", err)
		}
	}
	unblock()
	if err := <-first; err == nil {
		t.Fatal("expected failed batch response")
	}

	if got := impl.Size(); got != 2 {
		t.Fatalf("restored buffer = %d, want MaxBufferSize 2", got)
	}
	if got := impl.DroppedCount(); got != 2 {
		t.Fatalf("dropped count = %d, want 2", got)
	}
	if got := drops.Load(); got != 2 {
		t.Fatalf("OnDrop notifications = %d, want 2", got)
	}
	if got := errors.Load(); got != 1 {
		t.Fatalf("OnError notifications = %d, want 1", got)
	}
}

func TestSinkWriteEventUsesCallerContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	got, err := New(Config{URL: server.URL, BatchSize: 1, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := got.WriteEvent(ctx, []byte("event\n"), nil); err == nil {
		t.Fatal("WriteEvent with canceled caller context unexpectedly succeeded")
	}
	_ = got.Close(context.Background())
}
