package s3

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// scriptedHTTPClient intercepts PutObject without touching the network so a
// test can hold an upload in flight and observe concurrent buffer access.
type scriptedHTTPClient struct {
	do func(*http.Request) (*http.Response, error)
}

func (c *scriptedHTTPClient) Do(req *http.Request) (*http.Response, error) {
	if c.do != nil {
		return c.do(req)
	}
	return putObjectOKResponse(), nil
}

func putObjectOKResponse() *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Header:     http.Header{"ETag": []string{`"test-etag"`}},
		Body:       io.NopCloser(strings.NewReader("")),
	}
}

func newMockSink(t *testing.T, httpClient *scriptedHTTPClient, batchSize int) *sink {
	t.Helper()
	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("key", "secret", ""),
		HTTPClient:  httpClient,
	})
	got, err := New(Config{
		Client:        client,
		Bucket:        "test-bucket",
		ObjectKeyFn:   func() string { return "archive/test.ndjson" },
		BatchSize:     batchSize,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := got.(*sink)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func bufferContents(s *sink) string {
	return s.bufferedPayload()
}

// TestWriteEventAndWriteBatchDoNotBlockOnInFlightPut verifies that concurrent
// WriteEvent and WriteBatch calls only acquire s.mu for buffer appends/drains
// and do not block waiting for an in-flight PutObject network call.
func TestWriteEventAndWriteBatchDoNotBlockOnInFlightPut(t *testing.T) {
	entered := make(chan struct{})
	var enteredOnce sync.Once
	release := make(chan struct{})

	httpClient := &scriptedHTTPClient{
		do: func(_ *http.Request) (*http.Response, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return putObjectOKResponse(), nil
		},
	}
	s := newMockSink(t, httpClient, 100) // large batch: only Flush uploads here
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

	// While Flush is blocked in PutObject, both WriteEvent and WriteBatch must
	// append to the buffer immediately without blocking on the network call.
	writeDone := make(chan error, 1)
	go func() { writeDone <- s.WriteEvent(ctx, []byte(`{"id":"rec2"}`), nil) }()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("concurrent WriteEvent failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("WriteEvent blocked on an in-flight PutObject")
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
		t.Fatal("WriteBatch blocked on an in-flight PutObject")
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

	got := bufferContents(s)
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
	var failCalls int

	httpClient := &scriptedHTTPClient{
		do: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			mu.Lock()
			failCalls++
			call := failCalls
			mu.Unlock()
			// Fail the first two concurrent uploads so both trigger restore().
			if call <= 2 {
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Status:     "500 Internal Server Error",
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader("err")),
				}, nil
			}
			mu.Lock()
			uploaded = append(uploaded, string(body))
			mu.Unlock()
			return putObjectOKResponse(), nil
		},
	}

	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("key", "secret", ""),
		HTTPClient:  httpClient,
		Retryer:     func() aws.Retryer { return aws.NopRetryer{} },
	})
	got, err := New(Config{
		Client:        client,
		Bucket:        "test-bucket",
		ObjectKeyFn:   func() string { return "archive/test.ndjson" },
		BatchSize:     2,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}
	s := got.(*sink)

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

func TestConcurrentWriteFlushCloseRace(t *testing.T) {
	var delivered atomic.Int32
	httpClient := &scriptedHTTPClient{
		do: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			delivered.Add(int32(strings.Count(string(body), "\n")))
			return putObjectOKResponse(), nil
		},
	}
	client := s3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("key", "secret", ""),
		HTTPClient:  httpClient,
	})
	got, err := New(Config{
		Client:        client,
		Bucket:        "test-bucket",
		ObjectKeyFn:   func() string { return "archive/test.ndjson" },
		BatchSize:     3,
		FlushInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new sink: %v", err)
	}

	var accepted atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if err := got.WriteEvent(context.Background(), []byte(`{"event":"x"}`), nil); err == nil {
					accepted.Add(1)
				}
				if i%5 == 0 {
					_ = got.Flush(context.Background())
				}
			}
		}()
	}

	time.Sleep(5 * time.Millisecond)
	if err := got.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()

	if got, want := delivered.Load(), accepted.Load(); got != want {
		t.Fatalf("delivered = %d, accepted = %d", got, want)
	}
}
