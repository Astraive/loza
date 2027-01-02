package httpbatch

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/sdks/go/src/core"
)

type bufferInspector interface {
	Size() int
	DroppedCount() int64
}

type batchWriter interface {
	WriteBatch(ctx context.Context, encoded [][]byte, events []*core.Event) error
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// drainTrackingBody records whether the HTTP client consumed the response to
// EOF and closed it, which is what http.Transport requires to reuse a
// connection.
type drainTrackingBody struct {
	reader  io.Reader
	mu      sync.Mutex
	drained bool
	closed  bool
}

func (b *drainTrackingBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	if err == io.EOF {
		b.mu.Lock()
		b.drained = true
		b.mu.Unlock()
	}
	return n, err
}

func (b *drainTrackingBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}

func TestNewRejectsMissingURL(t *testing.T) {
	if _, err := New(Config{}); err == nil || !strings.Contains(err.Error(), "URL is required") {
		t.Fatalf("New empty URL error = %v", err)
	}
}

func TestBatchSinkAppliesDefaultsAndFlushesOnTicker(t *testing.T) {
	requests := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests <- struct{}{}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	defaultSink, err := New(Config{URL: server.URL})
	if err != nil {
		t.Fatalf("New defaults: %v", err)
	}
	if err := defaultSink.Close(context.Background()); err != nil {
		t.Fatalf("Close defaults: %v", err)
	}

	sink, err := New(Config{URL: server.URL, FlushInterval: time.Millisecond})
	if err != nil {
		t.Fatalf("New ticker: %v", err)
	}
	if err := sink.WriteEvent(context.Background(), []byte("tick\n"), nil); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}
	select {
	case <-requests:
	case <-time.After(time.Second):
		t.Fatal("ticker did not flush buffered event")
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestBatchSinkReturnsRequestErrors(t *testing.T) {
	malformed, err := New(Config{URL: "://invalid", BatchSize: 1, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("New malformed URL: %v", err)
	}
	if err := malformed.WriteEvent(context.Background(), []byte("invalid\n"), nil); err == nil {
		t.Fatal("WriteEvent with malformed URL returned nil")
	}
	_ = malformed.Close(context.Background())

	transportError := errors.New("transport unavailable")
	failed, err := New(Config{
		URL:           "http://collector.invalid",
		BatchSize:     1,
		FlushInterval: time.Hour,
		Client:        &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, transportError })},
	})
	if err != nil {
		t.Fatalf("New transport error sink: %v", err)
	}
	if err := failed.WriteEvent(context.Background(), []byte("fails\n"), nil); !errors.Is(err, transportError) {
		t.Fatalf("transport error = %v, want %v", err, transportError)
	}
	_ = failed.Close(context.Background())
}

func TestBatchSinkFlushesBatchesAndHonorsHeaders(t *testing.T) {
	var mu sync.Mutex
	var methods []string
	var bodies [][]byte
	var encodings []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			return
		}
		if r.Header.Get("Content-Type") != "application/x-ndjson" {
			t.Errorf("content type = %q", r.Header.Get("Content-Type"))
		}
		if r.Header.Get("X-Test") != "yes" {
			t.Errorf("X-Test = %q", r.Header.Get("X-Test"))
		}
		mu.Lock()
		methods = append(methods, r.Method)
		bodies = append(bodies, body)
		encodings = append(encodings, r.Header.Get("Content-Encoding"))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	got, err := New(Config{
		URL:                server.URL,
		Method:             http.MethodPut,
		Headers:            map[string]string{"X-Test": "yes"},
		BatchSize:          2,
		FlushInterval:      time.Hour,
		DisableCompression: true,
		NDJSON:             true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if got.Name() != "httpbatch" {
		t.Fatalf("Name = %q", got.Name())
	}
	if err := got.WriteEvent(ctx, []byte("one\n"), nil); err != nil {
		t.Fatalf("first WriteEvent: %v", err)
	}
	if err := got.WriteEvent(ctx, []byte("two\n"), nil); err != nil {
		t.Fatalf("second WriteEvent: %v", err)
	}
	impl, ok := got.(batchWriter)
	if !ok {
		t.Fatalf("sink %T does not implement WriteBatch", got)
	}
	if err := impl.WriteBatch(ctx, nil, nil); err != nil {
		t.Fatalf("empty WriteBatch: %v", err)
	}
	if err := impl.WriteBatch(ctx, [][]byte{[]byte("three\n")}, nil); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := got.Flush(ctx); err != nil {
		t.Fatalf("empty Flush: %v", err)
	}
	if err := got.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("request count = %d, want 2", len(bodies))
	}
	if methods[0] != http.MethodPut || methods[1] != http.MethodPut {
		t.Fatalf("request methods = %v, want [%s %s]", methods, http.MethodPut, http.MethodPut)
	}
	if string(bodies[0]) != "one\ntwo\n" || string(bodies[1]) != "three\n" {
		t.Fatalf("request bodies = %q and %q", bodies[0], bodies[1])
	}
	if encodings[0] != "" || encodings[1] != "" {
		t.Fatalf("unexpected content encodings: %v", encodings)
	}
}

func TestBatchSinkGzipAndStatusErrors(t *testing.T) {
	var received []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reader, err := gzip.NewReader(r.Body)
		if err != nil {
			http.Error(w, "bad gzip", http.StatusBadRequest)
			return
		}
		received, _ = io.ReadAll(reader)
		_ = reader.Close()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	sink, err := New(Config{URL: server.URL, Gzip: true, BatchSize: 1, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("New gzip: %v", err)
	}
	if err := sink.WriteEvent(context.Background(), []byte("compressed\n"), nil); err != nil {
		t.Fatalf("gzip WriteEvent: %v", err)
	}
	if err := sink.Close(context.Background()); err != nil {
		t.Fatalf("gzip Close: %v", err)
	}
	if string(received) != "compressed\n" {
		t.Fatalf("decompressed payload = %q", received)
	}

	failure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "failure", http.StatusBadGateway)
	}))
	defer failure.Close()
	bad, err := New(Config{URL: failure.URL, BatchSize: 1, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("New failure sink: %v", err)
	}
	if err := bad.WriteEvent(context.Background(), []byte("fails\n"), nil); err == nil || !strings.Contains(err.Error(), "unexpected status 502") {
		t.Fatalf("status error = %v", err)
	}
	if err := bad.Close(context.Background()); err == nil || !strings.Contains(err.Error(), "unexpected status 502") {
		t.Fatalf("Close after failed WriteEvent = %v, want retained-batch error", err)
	}
}

func TestBatchSinkRetainsFailedBatchAheadOfNewEvents(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	fail := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(body))
		shouldFail := fail
		mu.Unlock()
		if shouldFail {
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	got, err := New(Config{
		URL:                server.URL,
		BatchSize:          1,
		FlushInterval:      time.Hour,
		DisableCompression: true,
		NDJSON:             true,
		DisableRetries:     true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := got.WriteEvent(context.Background(), []byte("first\n"), nil); err == nil {
		t.Fatal("first delivery unexpectedly succeeded")
	}

	mu.Lock()
	fail = false
	mu.Unlock()
	if err := got.WriteEvent(context.Background(), []byte("second\n"), nil); err != nil {
		t.Fatalf("retry delivery: %v", err)
	}
	if err := got.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("request bodies = %q, want two attempts", bodies)
	}
	if bodies[0] != "first\n" || bodies[1] != "first\nsecond\n" {
		t.Fatalf("request bodies = %q, failed batch was not retried first", bodies)
	}
}

func TestBatchSinkWriteBatchPreservesOrderAfterFailedFlush(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	fail := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(body))
		shouldFail := fail
		mu.Unlock()
		if shouldFail {
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	// Large BatchSize and FlushInterval keep the timer/batch-size paths out of
	// the way so the only flush is the one we drive explicitly below.
	got, err := New(Config{
		URL:                server.URL,
		BatchSize:          100,
		FlushInterval:      time.Hour,
		DisableCompression: true,
		NDJSON:             true,
		DisableRetries:     true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	if err := got.WriteEvent(ctx, []byte("first\n"), nil); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}
	// Force a failed flush so "first\n" is retained at the head of the buffer.
	if err := got.Flush(ctx); err == nil {
		t.Fatal("first Flush unexpectedly succeeded")
	}

	mu.Lock()
	fail = false
	mu.Unlock()

	impl, ok := got.(batchWriter)
	if !ok {
		t.Fatalf("sink %T does not implement WriteBatch", got)
	}
	if err := impl.WriteBatch(ctx, [][]byte{[]byte("second\n")}, nil); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := got.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("request bodies = %q, want two attempts (retained batch must precede newer WriteBatch payload)", bodies)
	}
	if bodies[0] != "first\n" || bodies[1] != "first\nsecond\n" {
		t.Fatalf("request bodies = %q, WriteBatch payload overtook retained events", bodies)
	}
}

// TestBatchSinkCapsBufferOnSustainedFailures reproduces the unbounded growth
// reported in mass-scan finding MASS-0514: every failed send used to fold all
// concurrently buffered events back into the retained batch with no size cap.
func TestBatchSinkCapsBufferOnSustainedFailures(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var mu sync.Mutex
	var delivered string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if fail.Load() {
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		mu.Lock()
		delivered += string(body)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	const events = 200
	const maxBuffer = 4
	dropped := make(chan struct{}, events)
	got, err := New(Config{
		URL:                server.URL,
		BatchSize:          2,
		FlushInterval:      time.Hour,
		MaxBufferSize:      maxBuffer,
		DisableCompression: true,
		NDJSON:             true,
		DisableRetries:     true,
		OnDrop:             func(string) { dropped <- struct{}{} },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = got.Close(context.Background()) }()

	for i := 0; i < events; i++ {
		// Every send fails, so the old implementation retained all events.
		_ = got.WriteEvent(context.Background(), []byte(fmt.Sprintf("event-%03d\n", i)), nil)
	}

	inspector, ok := got.(bufferInspector)
	if !ok {
		t.Fatalf("sink %T does not expose Size/DroppedCount", got)
	}
	buffered := inspector.Size()
	if buffered > maxBuffer {
		t.Fatalf("buffered events = %d, want <= cap %d (unbounded growth on sustained failures)", buffered, maxBuffer)
	}
	if len(dropped) == 0 {
		t.Fatal("no OnDrop notification for dropped events")
	}
	if gotDrops := inspector.DroppedCount(); gotDrops != int64(len(dropped)) {
		t.Fatalf("DroppedCount = %d, want %d OnDrop notifications", gotDrops, len(dropped))
	}

	fail.Store(false)
	if err := got.Flush(context.Background()); err != nil {
		t.Fatalf("Flush after recovery: %v", err)
	}
	mu.Lock()
	gotDelivered := delivered
	mu.Unlock()
	wantNewest := fmt.Sprintf("event-%03d\n", events-1)
	if !strings.HasSuffix(gotDelivered, wantNewest) {
		t.Fatalf("delivered retained events = %q, want suffix %q (oldest should be dropped first)", gotDelivered, wantNewest)
	}
}

func TestBatchFlushUsesCallerContext(t *testing.T) {
	type ctxKey struct{}
	const want = "caller-value"
	ctx := context.WithValue(context.Background(), ctxKey{}, want)

	var got string
	transport := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		got, _ = r.Context().Value(ctxKey{}).(string)
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Body:       io.NopCloser(strings.NewReader("")),
			Header:     make(http.Header),
		}, nil
	})

	gotSink, err := New(Config{
		URL:           "http://collector.invalid",
		BatchSize:     1,
		FlushInterval: time.Hour,
		Client:        &http.Client{Transport: transport},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := gotSink.WriteEvent(ctx, []byte("event\n"), nil); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}
	if got != want {
		t.Fatalf("batch-triggered flush request context value = %q, want %q: caller context was not propagated", got, want)
	}
	if err := gotSink.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestBatchSinkReportsTimerFailures(t *testing.T) {
	reported := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "retry", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	got, err := New(Config{
		URL:            server.URL,
		BatchSize:      100,
		FlushInterval:  time.Millisecond,
		DisableRetries: true,
		OnError: func(err error) {
			reported <- err
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := got.WriteEvent(context.Background(), []byte("timer\n"), nil); err != nil {
		t.Fatalf("WriteEvent: %v", err)
	}
	select {
	case err := <-reported:
		if !strings.Contains(err.Error(), "unexpected status 503") {
			t.Fatalf("timer error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timer failure was not reported")
	}
	if err := got.Close(context.Background()); err == nil {
		t.Fatal("Close should report the retained failed batch")
	}
}

func TestBatchSinkDrainsResponseBodyForConnectionReuse(t *testing.T) {
	for _, tc := range []struct {
		name       string
		statusCode int
		wantErr    bool
		wantCalls  int
	}{
		{name: "success", statusCode: http.StatusNoContent, wantCalls: 1},
		{name: "error status", statusCode: http.StatusBadGateway, wantErr: true, wantCalls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			var bodies []*drainTrackingBody
			client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
				calls++
				payload := `{"status":"accepted","accepted":1}`
				if tc.wantErr {
					payload = "collector response payload"
				}
				body := &drainTrackingBody{reader: strings.NewReader(payload)}
				bodies = append(bodies, body)
				return &http.Response{
					StatusCode: tc.statusCode,
					Body:       body,
					Header:     make(http.Header),
				}, nil
			})}
			got, err := New(Config{
				URL:           "http://collector.invalid/ingest",
				BatchSize:     1,
				FlushInterval: time.Hour,
				Client:        client,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			if tc.wantErr {
				if err := got.WriteEvent(context.Background(), []byte("event\n"), nil); err == nil || !strings.Contains(err.Error(), "502") {
					t.Fatalf("WriteEvent error = %v, want 502", err)
				}
				if calls != 1 {
					t.Fatalf("requests after WriteEvent = %d, want 1", calls)
				}
				if err := got.Close(context.Background()); err == nil || !strings.Contains(err.Error(), "502") {
					t.Fatalf("Close error = %v, want 502", err)
				}
			} else {
				bw, ok := got.(batchWriter)
				if !ok {
					t.Fatalf("sink %T does not implement WriteBatch", got)
				}
				if err := bw.WriteBatch(context.Background(), [][]byte{[]byte("event\n")}, nil); err != nil {
					t.Fatalf("WriteBatch: %v", err)
				}
				if err := got.Close(context.Background()); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}

			if calls != tc.wantCalls {
				t.Fatalf("request count = %d, want %d", calls, tc.wantCalls)
			}
			for i, body := range bodies {
				body.mu.Lock()
				drained, closed := body.drained, body.closed
				body.mu.Unlock()
				if !drained {
					t.Errorf("response body %d was not read to EOF; connection cannot be reused", i+1)
				}
				if !closed {
					t.Errorf("response body %d was not closed", i+1)
				}
			}
		})
	}
}

func TestNewRejectsRemotePlaintextCredentialsAndEmbeddedUserinfo(t *testing.T) {
	cases := []struct {
		name    string
		url     string
		headers map[string]string
		wantErr string
	}{
		{
			name:    "remote bearer http",
			url:     "http://collector.example.com/events",
			headers: map[string]string{"Authorization": "Bearer lz_sec_live_secret"},
			wantErr: "require TLS",
		},
		{
			name:    "remote bearer uppercase HTTP",
			url:     "HTTP://collector.example.com/events",
			headers: map[string]string{"authorization": "bearer lz_sec_live_secret"},
			wantErr: "require TLS",
		},
		{
			name:    "remote basic http",
			url:     "http://collector.example.com/events",
			headers: map[string]string{"Authorization": "Basic dXNlcjpwYXNz"},
			wantErr: "require TLS",
		},
		{
			name:    "remote basic uppercase HTTP",
			url:     "HTTP://collector.example.com/events",
			headers: map[string]string{"authorization": "basic dXNlcjpwYXNz"},
			wantErr: "require TLS",
		},
		{
			name:    "embedded userinfo on remote http",
			url:     "http://user:pass@collector.example.com/events",
			wantErr: "must not be embedded",
		},
		{
			name:    "embedded userinfo on remote https",
			url:     "https://user:pass@collector.example.com/events",
			wantErr: "must not be embedded",
		},
		{
			name:    "embedded userinfo on loopback http",
			url:     "http://user:pass@localhost:9308/events",
			wantErr: "must not be embedded",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := New(Config{
				URL:           tc.url,
				Headers:       tc.headers,
				FlushInterval: time.Hour,
			})
			if got != nil {
				_ = got.Close(context.Background())
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("New(%q) error = %v, want substring %q", tc.url, err, tc.wantErr)
			}
		})
	}
}

func TestNewAllowsCredentialedLoopbackAndHTTPS(t *testing.T) {
	endpoints := []string{
		"http://localhost:9308/events",
		"HTTP://LOCALHOST:9308/events",
		"http://127.0.0.1:9308/events",
		"http://[::1]:9308/events",
		"https://collector.example.com/events",
	}
	headersList := []map[string]string{
		{"Authorization": "Bearer lz_sec_local_secret"},
		{"Authorization": "Basic dXNlcjpwYXNz"},
	}

	for _, endpoint := range endpoints {
		for _, headers := range headersList {
			got, err := New(Config{
				URL:           endpoint,
				Headers:       headers,
				FlushInterval: time.Hour,
			})
			if err != nil {
				t.Fatalf("New(%q, %v) error = %v, want allowed", endpoint, headers, err)
			}
			if err := got.Close(context.Background()); err != nil {
				t.Fatalf("Close(%q): %v", endpoint, err)
			}
		}
	}
}
