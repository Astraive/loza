package httpbatch

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSinkBoundsRetainedFailedBatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "retry", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	got, err := New(Config{
		URL:            server.URL,
		BatchSize:      1,
		FlushInterval:  time.Hour,
		MaxBufferSize:  2,
		DisableRetries: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	inspector, ok := got.(bufferInspector)
	if !ok {
		t.Fatalf("sink %T does not expose Size/DroppedCount", got)
	}
	for i := 0; i < 6; i++ {
		_ = got.WriteEvent(context.Background(), []byte("event\n"), nil)
	}
	if n := inspector.Size(); n > 2 {
		t.Fatalf("buffered events = %d, want <= MaxBufferSize 2", n)
	}
	if inspector.DroppedCount() == 0 {
		t.Fatal("expected dropped-event metrics under sustained collector failure")
	}
	_ = got.Close(context.Background())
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
		URL:            server.URL,
		BatchSize:      100,
		FlushInterval:  time.Hour,
		MaxBufferSize:  2,
		DisableRetries: true,
		OnDrop:         func(string) { drops.Add(1) },
		OnError:        func(error) { errors.Add(1) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		unblock()
		_ = got.Close(context.Background())
	})
	bw, ok := got.(batchWriter)
	if !ok {
		t.Fatalf("sink %T does not implement WriteBatch", got)
	}
	inspector, ok := got.(bufferInspector)
	if !ok {
		t.Fatalf("sink %T does not expose Size/DroppedCount", got)
	}

	first := make(chan error, 1)
	go func() {
		first <- bw.WriteBatch(context.Background(), [][]byte{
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

	if gotSize := inspector.Size(); gotSize != 2 {
		t.Fatalf("restored buffer = %d, want MaxBufferSize 2", gotSize)
	}
	if gotDrops := inspector.DroppedCount(); gotDrops != 2 {
		t.Fatalf("dropped count = %d, want 2", gotDrops)
	}
	if gotDrops := drops.Load(); gotDrops != 2 {
		t.Fatalf("OnDrop notifications = %d, want 2", gotDrops)
	}
	if gotErrors := errors.Load(); gotErrors != 1 {
		t.Fatalf("OnError notifications = %d, want 1", gotErrors)
	}
}
