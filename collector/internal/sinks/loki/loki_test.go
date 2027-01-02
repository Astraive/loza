package loki

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
)

func TestNewRejectsInvalidURL(t *testing.T) {
	_, err := New(Config{URL: "://bad"})
	if err == nil {
		t.Fatalf("expected invalid URL error")
	}
	if !strings.Contains(err.Error(), "invalid URL") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestFlushPushesLokiPayload(t *testing.T) {
	var receivedBody []byte
	var receivedTenant string
	var reqCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCount.Add(1)
		if r.URL.Path != "/loki/api/v1/push" {
			http.Error(w, "unexpected Loki push path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		receivedTenant = r.Header.Get("X-Scope-OrgID")
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		receivedBody = append([]byte(nil), body...)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	rawSink, err := New(Config{
		URL:           srv.URL + "/loki/api/v1/push",
		TenantID:      "tenant-a",
		Labels:        map[string]string{"service": "checkout"},
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	defer func() { _ = s.Close(context.Background()) }()

	ev := &collectorevent.Event{Timestamp: time.Unix(1, 42)}
	if err := s.WriteEvent(context.Background(), []byte(`{"event":"checkout.request"}`), ev); err != nil {
		t.Fatalf("write event: %v", err)
	}
	if reqCount.Load() != 0 {
		t.Fatalf("expected no push before flush, got %d", reqCount.Load())
	}
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if reqCount.Load() != 1 {
		t.Fatalf("expected 1 push after flush, got %d", reqCount.Load())
	}
	if receivedTenant != "tenant-a" {
		t.Fatalf("unexpected tenant header: %q", receivedTenant)
	}

	var payload lokiPushPayload
	if err := json.Unmarshal(receivedBody, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if len(payload.Streams) != 1 {
		t.Fatalf("expected one stream, got %d", len(payload.Streams))
	}
	if payload.Streams[0].Stream["service"] != "checkout" {
		t.Fatalf("unexpected stream labels: %+v", payload.Streams[0].Stream)
	}
	if len(payload.Streams[0].Values) != 1 {
		t.Fatalf("expected one value, got %d", len(payload.Streams[0].Values))
	}
	if got := payload.Streams[0].Values[0][1]; got != `{"event":"checkout.request"}` {
		t.Fatalf("unexpected pushed line: %q", got)
	}
	if got := payload.Streams[0].Values[0][0]; got != "1000000042" {
		t.Fatalf("unexpected timestamp value: %q", got)
	}
}

func TestFlushRestoreOnFailure(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("upstream down"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	rawSink, err := New(Config{
		URL:           srv.URL,
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	defer func() { _ = s.Close(context.Background()) }()

	if err := s.WriteEvent(context.Background(), []byte(`{"event":"retry-me"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}
	if err := s.Flush(context.Background()); err != nil {
		t.Fatalf("expected flush to retry and succeed, got: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 push attempts, got %d", calls.Load())
	}
}

// TestCloseFinalFlushFailureDropsExplicitly reproduces the reported defect:
// a failed final push during Close used to be restored into s.batch after the
// flush loop was stopped, leaving entries stranded in a sink that can never
// flush them again. The fix reports the drop explicitly and keeps the sink
// free of unflushable entries.
func TestCloseFinalFlushFailureDropsExplicitly(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream down"))
	}))
	defer srv.Close()

	rawSink, err := New(Config{
		URL:           srv.URL,
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

	if err := s.WriteEvent(context.Background(), []byte(`{"event":"stranded"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	err = s.Close(context.Background())
	if err == nil {
		t.Fatal("expected Close to report the failed final flush")
	}
	if !strings.Contains(err.Error(), "dropping 1 buffered entries") {
		t.Fatalf("Close must explicitly report the dropped entries, got: %v", err)
	}

	if remaining := s.coord.Len(); remaining != 0 {
		t.Fatalf("closed sink must not retain unflushable entries, got %d", remaining)
	}
}

func TestPeriodicFlushErrorIsSurfaced(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("loki unavailable"))
	}))
	defer srv.Close()

	errCh := make(chan error, 8)
	rawSink, err := New(Config{
		URL:           srv.URL,
		BatchSize:     10,
		FlushInterval: 10 * time.Millisecond,
		Timeout:       200 * time.Millisecond,
		Client:        srv.Client(),
		OnFlushError: func(err error) {
			errCh <- err
		},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

	defer func() { _ = s.Close(context.Background()) }()

	if err := s.WriteEvent(context.Background(), []byte(`{"event":"periodic"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	select {
	case got := <-errCh:
		if got == nil {
			t.Fatalf("expected a non-nil flush error")
		}
		if !strings.Contains(got.Error(), "push batch failed") {
			t.Fatalf("unexpected flush error: %v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("periodic flush error was not surfaced through OnFlushError")
	}

	// Stop the background loop before inspecting the batch so the assertion
	// does not race with a concurrent flush. Close's final flush is expected
	// to fail here because the test server never accepts a push; a failed
	// final flush explicitly drops the unflushable entries rather than
	// stranding them in a sink that can no longer flush.
	_ = s.Close(context.Background())
	if retained := s.coord.Len(); retained != 0 {
		t.Fatalf("expected the failed final flush to drop all entries, got %d entries", retained)
	}
}

// TestCloseWaitsForInflightPush verifies that Close waits for a push already
// in flight before performing the final flush, so a failed in-flight push has
// been restored and its entries are picked up by the final flush.
func TestCloseWaitsForInflightPush(t *testing.T) {
	pushStarted := make(chan struct{})
	releasePush := make(chan struct{})
	var once sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		once.Do(func() { close(pushStarted) })
		<-releasePush
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	rawSink, err := New(Config{
		URL: srv.URL,
		// BatchSize 1 makes appendEntry hand the batch straight to WriteEvent,
		// which then blocks in an in-flight push.
		BatchSize:     1,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

	writeCtx, cancelWrite := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWrite()
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- s.WriteEvent(writeCtx, []byte(`{"event":"inflight"}`), nil)
	}()

	select {
	case <-pushStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("push did not start")
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- s.Close(context.Background()) }()

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before the in-flight push completed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(releasePush)

	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("write event: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("write did not complete")
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("close did not complete")
	}
}

// closeInflightTransport blocks the first push (the in-flight WriteEvent)
// until released, fails the first three pushes (WriteEvent's three attempts)
// and makes later pushes succeed. It records whether the entry was ever
// successfully pushed.
type closeInflightTransport struct {
	mu        sync.Mutex
	calls     int
	started   chan struct{}
	release   chan struct{}
	startOnce sync.Once
	wantLine  string

	okWithEntry bool
}

func (tr *closeInflightTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(req.Body)
	_ = req.Body.Close()

	tr.mu.Lock()
	tr.calls++
	n := tr.calls
	tr.mu.Unlock()

	if n == 1 {
		tr.startOnce.Do(func() { close(tr.started) })
		<-tr.release
	}

	status := http.StatusServiceUnavailable
	if n > 3 {
		status = http.StatusNoContent
		if strings.Contains(string(body), tr.wantLine) {
			tr.mu.Lock()
			tr.okWithEntry = true
			tr.mu.Unlock()
		}
	}
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

func TestCloseWaitsForInflightWriteEvent(t *testing.T) {
	const line = `{"event":"inflight"}`
	tr := &closeInflightTransport{
		started:  make(chan struct{}),
		release:  make(chan struct{}),
		wantLine: "inflight", // JSON-escaped quotes make the full line unreliable to match
	}

	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     1, // appendEntry hands off a batch on the first event
		FlushInterval: time.Hour,
		Client:        &http.Client{Transport: tr},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

	writeErr := make(chan error, 1)
	go func() {
		writeErr <- s.WriteEvent(context.Background(), []byte(line), nil)
	}()

	select {
	case <-tr.started:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight WriteEvent push never started")
	}

	// Close while the WriteEvent is still pushing. With the fix, Close blocks
	// in inflight.Wait(); without it, Close does an empty final Flush and
	// returns right away. Wait for whichever happens before releasing the push.
	closeErr := make(chan error, 1)
	closeDone := make(chan struct{})
	go func() {
		closeErr <- s.Close(context.Background())
		close(closeDone)
	}()

	select {
	case <-closeDone:
		// Buggy path: Close returned before the in-flight push/restore.
	case <-time.After(300 * time.Millisecond):
		// Fixed path: Close is waiting for the in-flight WriteEvent.
	}

	close(tr.release)

	select {
	case err := <-writeErr:
		if err == nil {
			t.Fatal("expected the in-flight WriteEvent push to fail")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WriteEvent did not return")
	}
	select {
	case err := <-closeErr:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}

	tr.mu.Lock()
	defer tr.mu.Unlock()
	if !tr.okWithEntry {
		t.Fatalf("restored batch was never pushed by Close's final Flush (calls=%d)", tr.calls)
	}
}

func TestCloseReturnsFlushErrorToAllCallers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("upstream down"))
	}))
	defer srv.Close()

	rawSink, err := New(Config{
		URL:           srv.URL,
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

	// Leave a batch pending so the flush performed by Close fails upstream.
	if err := s.WriteEvent(context.Background(), []byte(`{"event":"close.flush"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	const callers = 8
	start := make(chan struct{})
	errs := make([]error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = s.Close(context.Background())
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err == nil {
			t.Errorf("Close caller %d got nil; want flush error propagated to every caller", i)
			continue
		}
		if !strings.Contains(err.Error(), "502") {
			t.Errorf("Close caller %d got unexpected error: %v", i, err)
		}
	}
}

type stallOnceRoundTripper struct {
	started   chan struct{}
	startOnce sync.Once
	calls     atomic.Int32
}

func (rt *stallOnceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.calls.Add(1) == 1 {
		rt.startOnce.Do(func() { close(rt.started) })
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Status:     "204 No Content",
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

func TestCloseReturnsWhenPeriodicFlushStalls(t *testing.T) {
	rt := &stallOnceRoundTripper{started: make(chan struct{})}

	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     100,
		FlushInterval: 10 * time.Millisecond,
		Timeout:       30 * time.Second,
		Client:        &http.Client{Transport: rt},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	if err := rawSink.WriteEvent(context.Background(), []byte(`{"event":"stalled"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	select {
	case <-rt.started:
	case <-time.After(2 * time.Second):
		t.Fatal("periodic flush did not start")
	}

	done := make(chan error, 1)
	go func() { done <- rawSink.Close(context.Background()) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close hung while periodic flush was stalled")
	}
}

func TestPushBatchRetryExitsImmediatelyOnContextCancel(t *testing.T) {
	var attempts atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			// Cancel context shortly after the first attempt fails so the
			// retry backoff timer is interrupted rather than sleeping.
			go func() {
				time.Sleep(10 * time.Millisecond)
				cancel()
			}()
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	rawSink, err := New(Config{
		URL:           srv.URL,
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	defer func() { _ = rawSink.Close(context.Background()) }()

	if err := rawSink.WriteEvent(context.Background(), []byte(`{"event":"cancel-retry"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	start := time.Now()
	err = rawSink.Flush(ctx)
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("expected context canceled error, got %v", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected retry loop to abort before second attempt, got %d attempts", attempts.Load())
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("Flush took %v after context cancel; expected prompt exit", elapsed)
	}
}

func TestCloseWaitsForInflightFlush(t *testing.T) {
	tr := &closeInflightTransport{
		started:  make(chan struct{}),
		release:  make(chan struct{}),
		wantLine: "inflight-flush",
	}

	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        &http.Client{Transport: tr},
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	if err := rawSink.WriteEvent(context.Background(), []byte(`{"event":"inflight-flush"}`), nil); err != nil {
		t.Fatalf("write event: %v", err)
	}

	flushErr := make(chan error, 1)
	go func() { flushErr <- rawSink.Flush(context.Background()) }()

	select {
	case <-tr.started:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Flush did not start")
	}

	closeErr := make(chan error, 1)
	go func() { closeErr <- rawSink.Close(context.Background()) }()

	select {
	case err := <-closeErr:
		close(tr.release)
		t.Fatalf("Close returned before in-flight Flush completed: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	close(tr.release)

	if err := <-flushErr; err == nil {
		t.Fatal("expected in-flight Flush to fail")
	}
	if err := <-closeErr; err != nil {
		t.Fatalf("Close returned error: %v", err)
	}

	tr.mu.Lock()
	defer tr.mu.Unlock()
	if !tr.okWithEntry {
		t.Fatalf("restored batch was never pushed by Close's final flush (calls=%d)", tr.calls)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func lokiOKResponse(req *http.Request) *http.Response {
	return &http.Response{
		StatusCode: http.StatusNoContent,
		Status:     "204 No Content",
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}
}

// TestWriteEventAndWriteBatchDoNotBlockOnInFlightPush verifies that concurrent
// WriteEvent and WriteBatch calls append to the buffer without blocking on an
// in-flight Loki HTTP push.
func TestWriteEventAndWriteBatchDoNotBlockOnInFlightPush(t *testing.T) {
	entered := make(chan struct{})
	var enteredOnce sync.Once
	release := make(chan struct{})

	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return lokiOKResponse(req), nil
		}),
	}

	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     100,
		FlushInterval: time.Hour,
		Client:        client,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	ctx := context.Background()
	if err := s.WriteEvent(ctx, []byte(`{"id":"rec1"}`), nil); err != nil {
		t.Fatalf("seed write failed: %v", err)
	}

	flushDone := make(chan error, 1)
	go func() { flushDone <- s.Flush(ctx) }()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("flush push did not start")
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
		t.Fatal("WriteEvent blocked on an in-flight Loki push")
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
		t.Fatal("WriteBatch blocked on an in-flight Loki push")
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

	snapshot := s.coord.Snapshot()
	if len(snapshot) != 3 {
		t.Fatalf("expected 3 buffered entries after concurrent writes, got %d", len(snapshot))
	}
	wantLines := []string{`{"id":"rec2"}`, `{"id":"rec3"}`, `{"id":"rec4"}`}
	for i, want := range wantLines {
		if snapshot[i].Line != want {
			t.Fatalf("buffered entry %d = %q, want %q", i, snapshot[i].Line, want)
		}
	}
}

// TestConcurrentRestoresPreserveEntriesAndFlushOnClose verifies that concurrent
// failed pushes restore intact entries and that Close flushes all restored
// entries.
func TestConcurrentRestoresPreserveEntriesAndFlushOnClose(t *testing.T) {
	var failRequests atomic.Bool
	failRequests.Store(true)

	var mu sync.Mutex
	var uploaded []lokiPushPayload

	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			_ = req.Body.Close()
			if failRequests.Load() {
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Status:     "500 Internal Server Error",
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("err")),
					Request:    req,
				}, nil
			}
			var payload lokiPushPayload
			if err := json.Unmarshal(body, &payload); err != nil {
				return nil, err
			}
			mu.Lock()
			uploaded = append(uploaded, payload)
			mu.Unlock()
			return lokiOKResponse(req), nil
		}),
	}

	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     2,
		FlushInterval: time.Hour,
		Client:        client,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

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

	failRequests.Store(false)
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(uploaded) != 1 {
		t.Fatalf("expected 1 final flush push, got %d", len(uploaded))
	}
	if len(uploaded[0].Streams) != 1 {
		t.Fatalf("expected 1 stream in final push, got %d", len(uploaded[0].Streams))
	}
	values := uploaded[0].Streams[0].Values
	if len(values) != 4 {
		t.Fatalf("expected 4 restored entries, got %d", len(values))
	}
	seen := make(map[string]bool, 4)
	for _, v := range values {
		if len(v) != 2 {
			t.Fatalf("unexpected loki value tuple: %v", v)
		}
		seen[v[1]] = true
	}
	for _, want := range []string{`{"id":"a1"}`, `{"id":"a2"}`, `{"id":"b1"}`, `{"id":"b2"}`} {
		if !seen[want] {
			t.Fatalf("missing restored entry %s in final flush %+v", want, values)
		}
	}
}

func TestWriteBatchValidationAndEmptyNoOp(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return lokiOKResponse(req), nil
		}),
	}
	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     10,
		FlushInterval: time.Hour,
		Client:        client,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	if err := s.WriteBatch(context.Background(), nil); err != nil {
		t.Fatalf("WriteBatch(nil) failed: %v", err)
	}
	if s.coord.Len() != 0 {
		t.Fatalf("expected 0 buffered entries after empty batch, got %d", s.coord.Len())
	}

	err = s.WriteBatch(context.Background(), [][]byte{
		[]byte(`{"ok":true}`),
		[]byte("   \t\n "),
	})
	if err == nil || !strings.Contains(err.Error(), "empty encoded event") {
		t.Fatalf("expected empty encoded event error, got %v", err)
	}
	if s.coord.Len() != 0 {
		t.Fatalf("expected 0 buffered entries after invalid batch, got %d", s.coord.Len())
	}
}

func TestConcurrentWriteFlushCloseRace(t *testing.T) {
	var delivered atomic.Int32
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			_ = req.Body.Close()
			var payload lokiPushPayload
			if err := json.Unmarshal(body, &payload); err != nil {
				return nil, err
			}
			for _, stream := range payload.Streams {
				delivered.Add(int32(len(stream.Values)))
			}
			return lokiOKResponse(req), nil
		}),
	}

	rawSink, err := New(Config{
		URL:           "http://loki.example/loki/api/v1/push",
		BatchSize:     3,
		FlushInterval: 5 * time.Millisecond,
		Client:        client,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := rawSink.(*sink)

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
