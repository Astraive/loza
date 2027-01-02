package core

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

func failingCollector(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "retry", http.StatusServiceUnavailable)
	}))
}

func TestHTTPBatchSinkBoundsBufferOnOverflow(t *testing.T) {
	server := failingCollector(t)
	defer server.Close()

	var drops atomic.Int64
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      server.URL,
		BatchSize:     1000, // avoid automatic flushes during this test
		FlushInterval: time.Hour,
		MaxBufferSize: 3,
		OnDrop:        func(string) { drops.Add(1) },
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink: %v", err)
	}
	impl := sink.(*httpBatchSink)
	for i := 0; i < 10; i++ {
		if err := sink.WriteEvent(context.Background(), []byte(fmt.Sprintf("event-%d\n", i)), nil); err != nil {
			t.Fatalf("WriteEvent %d: %v", i, err)
		}
	}
	if got := impl.Size(); got != 3 {
		t.Fatalf("buffered events = %d, want MaxBufferSize 3", got)
	}
	if got := impl.DroppedCount(); got != 7 {
		t.Fatalf("dropped count = %d, want 7", got)
	}
	if got := drops.Load(); got != 7 {
		t.Fatalf("OnDrop notifications = %d, want 7", got)
	}
	_ = sink.Close(context.Background())
}

func TestHTTPBatchSinkFailedRestoreUsesConfiguredMaxBufferSize(t *testing.T) {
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
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:       server.URL,
		BatchSize:      100,
		FlushInterval:  time.Hour,
		MaxBufferSize:  2,
		DisableRetries: true,
		OnDrop:         func(string) { drops.Add(1) },
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink: %v", err)
	}
	t.Cleanup(func() {
		unblock()
		_ = sink.Close(context.Background())
	})
	impl := sink.(*httpBatchSink)

	first := make(chan error, 1)
	go func() {
		first <- impl.WriteBatch(context.Background(), [][]byte{[]byte("a\n"), []byte("b\n")}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		unblock()
		t.Fatal("failed batch did not start delivery")
	}

	for _, event := range [][]byte{[]byte("c\n"), []byte("d\n")} {
		if err := sink.WriteEvent(context.Background(), event, nil); err != nil {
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
	impl.mu.Lock()
	retained := [2]string{string(impl.buf[0]), string(impl.buf[1])}
	impl.mu.Unlock()
	if retained != [2]string{"c\n", "d\n"} {
		t.Fatalf("retained events = %q, want newest events [c d]", retained)
	}
}

func TestHTTPBatchSinkWriteBatchAppliesBufferCap(t *testing.T) {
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
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      server.URL,
		BatchSize:     100,
		FlushInterval: time.Hour,
		MaxBufferSize: 2,
		OnDrop:        func(string) { drops.Add(1) },
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink: %v", err)
	}
	t.Cleanup(func() {
		unblock()
		_ = sink.Close(context.Background())
	})
	impl := sink.(*httpBatchSink)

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

func TestHTTPBatchSinkReleasesFlushLockBeforeDropCallback(t *testing.T) {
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

	var impl *httpBatchSink
	var callbackCanFlush atomic.Bool
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:       server.URL,
		BatchSize:      100,
		FlushInterval:  time.Hour,
		MaxBufferSize:  1,
		DisableRetries: true,
		OnDrop: func(string) {
			if impl.flushMu.TryLock() {
				callbackCanFlush.Store(true)
				impl.flushMu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink: %v", err)
	}
	impl = sink.(*httpBatchSink)
	t.Cleanup(func() {
		unblock()
		_ = sink.Close(context.Background())
	})

	first := make(chan error, 1)
	go func() {
		first <- impl.WriteBatch(context.Background(), [][]byte{[]byte("first\n")}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		unblock()
		t.Fatal("first batch did not start delivery")
	}

	if err := impl.WriteEvent(context.Background(), []byte("second\n"), nil); err != nil {
		t.Fatalf("WriteEvent while first batch is sending: %v", err)
	}
	unblock()

	if err := <-first; err == nil {
		t.Fatal("first batch succeeded; wanted failed delivery and restoration")
	}
	if !callbackCanFlush.Load() {
		t.Fatal("OnDrop ran before the flush lock was released")
	}
}

func TestHTTPBatchSinkWriteEventUsesCallerContext(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      server.URL,
		BatchSize:     1,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already-canceled caller context must abort the write
	if err := sink.WriteEvent(ctx, []byte("event\n"), nil); err == nil {
		t.Fatal("WriteEvent with canceled caller context unexpectedly succeeded")
	}
	_ = sink.Close(context.Background())
}
