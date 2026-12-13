package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// underlyingHTTPTransport returns the net/http.Transport created by
// NewHTTPTransport when no custom client is configured.
func underlyingHTTPTransport(t *testing.T, transport *HTTPTransport) *http.Transport {
	t.Helper()
	inner, ok := transport.Client().Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", transport.Client().Transport)
	}
	return inner
}

func TestNewHTTPTransport_DefaultConfig(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{})

	if transport.maxRetries != 3 {
		t.Errorf("expected default maxRetries=3, got %d", transport.maxRetries)
	}
	if transport.maxBackoff != 30*time.Second {
		t.Errorf("expected default maxBackoff=30s, got %s", transport.maxBackoff)
	}
	// Timeout configuration is consumed by the generated client rather than
	// being duplicated as unused state on HTTPTransport.
	if got := transport.Client().Timeout; got != 10*time.Second {
		t.Errorf("expected default client timeout=10s, got %s", got)
	}
	inner := underlyingHTTPTransport(t, transport)
	if got := inner.ResponseHeaderTimeout; got != 10*time.Second {
		t.Errorf("expected default response header timeout=10s, got %s", got)
	}
	if got := inner.TLSHandshakeTimeout; got != 5*time.Second {
		t.Errorf("expected default connection timeout=5s, got %s", got)
	}
}

func TestNewHTTPTransport_CustomConfig(t *testing.T) {
	cfg := HTTPTransportConfig{
		MaxRetries:        5,
		MaxBackoff:        60 * time.Second,
		Timeout:           20 * time.Second,
		ConnectionTimeout: 10 * time.Second,
	}
	transport := NewHTTPTransport(cfg)

	if transport.maxRetries != 5 {
		t.Errorf("expected maxRetries=5, got %d", transport.maxRetries)
	}
	if transport.maxBackoff != 60*time.Second {
		t.Errorf("expected maxBackoff=60s, got %s", transport.maxBackoff)
	}
	if got := transport.Client().Timeout; got != 20*time.Second {
		t.Errorf("expected client timeout=20s, got %s", got)
	}
	inner := underlyingHTTPTransport(t, transport)
	if got := inner.ResponseHeaderTimeout; got != 20*time.Second {
		t.Errorf("expected response header timeout=20s, got %s", got)
	}
	if got := inner.TLSHandshakeTimeout; got != 10*time.Second {
		t.Errorf("expected connection timeout=10s, got %s", got)
	}
}

// TestHTTPTransport_NoStoredTimeoutState guards the regression from issue #654:
// HTTPTransport used to store timeout and connectionTimeout fields that were
// assigned in the constructor but never read by production code. The effective
// values belong only on the generated HTTP client.
func TestHTTPTransport_NoStoredTimeoutState(t *testing.T) {
	typ := reflect.TypeOf(HTTPTransport{})
	for _, name := range []string{"timeout", "connectionTimeout"} {
		if _, ok := typ.FieldByName(name); ok {
			t.Errorf("HTTPTransport still stores the unused %q field", name)
		}
	}

	transport := NewHTTPTransport(HTTPTransportConfig{
		Timeout:           7 * time.Second,
		ConnectionTimeout: 3 * time.Second,
	})
	if got := transport.Client().Timeout; got != 7*time.Second {
		t.Errorf("expected client timeout=7s, got %s", got)
	}
	inner := underlyingHTTPTransport(t, transport)
	if got := inner.TLSHandshakeTimeout; got != 3*time.Second {
		t.Errorf("expected connection timeout=3s, got %s", got)
	}
}

func TestHTTPTransport_SuccessfulRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{})
	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("test"))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	if string(resp.Body) != `{"status":"success"}` {
		t.Errorf("unexpected response body: %s", string(resp.Body))
	}
}

func TestHTTPTransport_RetryOn429(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := attempts.Add(1)
		if count < 3 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate limited"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 5 * time.Second,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("test"))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	start := time.Now()
	resp, err := transport.Do(context.Background(), req)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("expected no error after retries, got %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	if attempts.Load() != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts.Load())
	}
	// Should have waited at least 2 seconds (2 retries with 1s Retry-After each)
	if elapsed < 2*time.Second {
		t.Errorf("expected at least 2s elapsed for retries, got %s", elapsed)
	}
}

func TestHTTPTransport_RetryOn503(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := attempts.Add(1)
		if count < 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"service unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 5 * time.Second,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("test"))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error after retries, got %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	if attempts.Load() != 2 {
		t.Errorf("expected 2 attempts, got %d", attempts.Load())
	}
}

func TestHTTPTransport_ExhaustedRetries(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 2,
		MaxBackoff: 5 * time.Second,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("test"))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}
	if !strings.Contains(err.Error(), "HTTP 429") {
		t.Errorf("expected HTTP 429 error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected response even on error")
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("expected status 429, got %d", resp.StatusCode)
	}
	// Should attempt: initial + 2 retries = 3 total
	if attempts.Load() != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts.Load())
	}
}

func TestHTTPTransport_NoRetryOn400(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad request"}`))
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("test"))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for 400 status")
	}
	if resp == nil {
		t.Fatal("expected response even on error")
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("expected status 400, got %d", resp.StatusCode)
	}
	// Should not retry on 400
	if attempts.Load() != 1 {
		t.Errorf("expected 1 attempt (no retries), got %d", attempts.Load())
	}
}

func TestHTTPTransport_RetryAfterHeader_Seconds(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := attempts.Add(1)
		if count == 1 {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	start := time.Now()
	resp, err := transport.Do(context.Background(), req)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	// Should wait at least 2 seconds as specified in Retry-After
	if elapsed < 2*time.Second {
		t.Errorf("expected at least 2s wait, got %s", elapsed)
	}
}

func TestHTTPTransport_RetryAfterHeader_HTTPDate(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := attempts.Add(1)
		if count == 1 {
			// Set Retry-After to 2 seconds in the future
			retryTime := time.Now().Add(2 * time.Second).UTC().Format(http.TimeFormat)
			w.Header().Set("Retry-After", retryTime)
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	start := time.Now()
	resp, err := transport.Do(context.Background(), req)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	// Should wait approximately 2 seconds
	if elapsed < 1900*time.Millisecond || elapsed > 2500*time.Millisecond {
		t.Errorf("expected ~2s wait, got %s", elapsed)
	}
}

func TestHTTPTransport_ExponentialBackoff(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 5,
		MaxBackoff: 30 * time.Second,
	})

	// Test backoff calculation for different attempts (canonical 100ms base delay ± 25% jitter)
	testCases := []struct {
		attempt     int
		minExpected time.Duration
		maxExpected time.Duration
	}{
		{0, 75 * time.Millisecond, 125 * time.Millisecond},   // ~100ms ± 25%
		{1, 150 * time.Millisecond, 250 * time.Millisecond},  // ~200ms ± 25%
		{2, 300 * time.Millisecond, 500 * time.Millisecond},  // ~400ms ± 25%
		{3, 600 * time.Millisecond, 1000 * time.Millisecond}, // ~800ms ± 25%
	}

	for _, tc := range testCases {
		backoff := transport.calculateBackoff(tc.attempt, 0)
		if backoff < tc.minExpected || backoff > tc.maxExpected {
			t.Errorf("attempt %d: expected backoff between %s and %s, got %s",
				tc.attempt, tc.minExpected, tc.maxExpected, backoff)
		}
	}
}

func TestNewClientDefaultCollectorSinkUsesCanonicalFlushIntervalAndBaseBackoff(t *testing.T) {
	logger, err := NewClient(Config{
		Service:      "checkout",
		CollectorURL: "http://127.0.0.1:19999",
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = logger.Shutdown(context.Background()) }()

	sink, ok := logger.cfg.Sink.(*httpBatchSink)
	if !ok {
		t.Fatalf("expected default collector sink to be *httpBatchSink, got %T", logger.cfg.Sink)
	}
	if sink.cfg.FlushInterval != 5*time.Second {
		t.Fatalf("expected default collector sink FlushInterval=5s, got %s", sink.cfg.FlushInterval)
	}
	if sink.cfg.BatchSize != 100 {
		t.Fatalf("expected default collector sink BatchSize=100, got %d", sink.cfg.BatchSize)
	}
	backoff := sink.cfg.Transport.calculateBackoff(0, 0)
	if backoff < 75*time.Millisecond || backoff > 125*time.Millisecond {
		t.Fatalf("expected attempt 0 backoff in [75ms, 125ms], got %s", backoff)
	}
}

func TestHTTPTransport_MaxBackoffCap(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 10,
		MaxBackoff: 5 * time.Second,
	})

	// High attempt number should be capped at maxBackoff
	backoff := transport.calculateBackoff(10, 0)
	if backoff > 5*time.Second {
		t.Errorf("expected backoff capped at 5s, got %s", backoff)
	}
}

func TestHTTPTransport_BackoffOverflowAtHighAttempts(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 64,
		MaxBackoff: 30 * time.Second,
	})

	// 1s * 2^34 exceeds MaxInt64. Converting that float64 directly to
	// time.Duration wraps negative, bypassing the maxBackoff cap so
	// time.After fires immediately. Beyond ~1023 math.Pow yields +Inf, which
	// must not turn into NaN once jitter is applied either.
	attempts := []int{33, 34, 35, 62, 100, 1000, 1 << 20}
	for _, attempt := range attempts {
		for i := 0; i < 50; i++ {
			backoff := transport.calculateBackoff(attempt, 0)
			if backoff < 0 {
				t.Fatalf("attempt %d: expected non-negative backoff, got %s", attempt, backoff)
			}
			if backoff > transport.maxBackoff {
				t.Fatalf("attempt %d: expected backoff capped at %s, got %s",
					attempt, transport.maxBackoff, backoff)
			}
		}
	}
}

func TestHTTPTransport_RetryAfterOverridesExponentialBackoff(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 30 * time.Second,
	})

	// Retry-After should override exponential backoff
	retryAfter := 3 * time.Second
	backoff := transport.calculateBackoff(5, retryAfter)
	if backoff != retryAfter {
		t.Errorf("expected backoff=%s (from Retry-After), got %s", retryAfter, backoff)
	}
}

func TestHTTPTransport_RetryAfterCappedAtMaxBackoff(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 10 * time.Second,
	})

	// Retry-After exceeding maxBackoff should be capped
	retryAfter := 60 * time.Second
	backoff := transport.calculateBackoff(0, retryAfter)
	if backoff != 10*time.Second {
		t.Errorf("expected backoff capped at 10s, got %s", backoff)
	}
}

func TestHTTPTransport_ParseRetryAfter_OverflowClamped(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 10 * time.Second,
	})

	// 10^10 seconds overflows int64 nanoseconds when scaled to a
	// time.Duration, producing a negative delay that calculateBackoff would
	// silently ignore. It must be clamped to maxBackoff instead.
	for _, value := range []string{"60", "10000000000"} {
		headers := http.Header{"Retry-After": []string{value}}
		delay := transport.parseRetryAfter(headers)
		if delay != transport.maxBackoff {
			t.Errorf("Retry-After %q: expected clamp to maxBackoff %s, got %s", value, transport.maxBackoff, delay)
		}

		backoff := transport.calculateBackoff(0, delay)
		if backoff != transport.maxBackoff {
			t.Errorf("Retry-After %q: expected backoff capped at %s, got %s", value, transport.maxBackoff, backoff)
		}
	}
}

func TestHTTPTransport_ContextCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 5,
	})
	req, err := http.NewRequest(http.MethodPost, server.URL, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	_, err = transport.Do(ctx, req)
	if err == nil {
		t.Fatal("expected error due to context cancellation")
	}
	if !strings.Contains(err.Error(), "context") {
		t.Errorf("expected context cancellation error, got %v", err)
	}
}

func TestHTTPTransport_NetworkError_Retryable(t *testing.T) {
	// Create a server that closes immediately to simulate network error
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create listener: %v", err)
	}
	addr := listener.Addr().String()
	listener.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries:        2,
		ConnectionTimeout: 100 * time.Millisecond,
		Timeout:           200 * time.Millisecond,
	})
	req, err := http.NewRequest(http.MethodPost, "http://"+addr, nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	_, err = transport.Do(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for network failure")
	}
	if !strings.Contains(err.Error(), "all retries exhausted") {
		t.Errorf("expected retries exhausted error, got %v", err)
	}
}

func TestHTTPTransport_RequestBodyPreservedOnRetry(t *testing.T) {
	var attempts atomic.Int32
	var receivedBodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := attempts.Add(1)
		body, _ := io.ReadAll(r.Body)
		receivedBodies = append(receivedBodies, string(body))

		if count < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
	})

	expectedBody := "test request body"
	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader(expectedBody))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	_, err = transport.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(receivedBodies) != 3 {
		t.Fatalf("expected 3 requests, got %d", len(receivedBodies))
	}
	for i, body := range receivedBodies {
		if body != expectedBody {
			t.Errorf("request %d: expected body %q, got %q", i+1, expectedBody, body)
		}
	}
}

func TestHTTPTransport_CustomClientPreservesRetriesAndMetrics(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			n := attempts.Add(1)
			if n == 1 {
				return &http.Response{
					StatusCode: http.StatusTooManyRequests,
					Body:       io.NopCloser(strings.NewReader(`{"error":"rate limited"}`)),
					Header:     http.Header{"Retry-After": []string{"0"}},
					Request:    req,
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"status":"ok"}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	metrics := &stubMetricsRecorder{}
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 1,
		MaxBackoff: 10 * time.Millisecond,
		Client:     client,
		Metrics:    metrics,
	})

	req, err := http.NewRequest(http.MethodPost, "https://example.com", strings.NewReader("body"))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("expected retry success, got %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after retry, got %d", resp.StatusCode)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts, got %d", attempts.Load())
	}

	if got := metrics.retries.Load(); got != 1 {
		t.Fatalf("expected 1 retry recorded, got %d", got)
	}
	if got := metrics.lastAttempt.Load(); got != 1 {
		t.Fatalf("expected retry attempt 1, got %d", got)
	}
	if got := metrics.backpressure.Load(); got != 1 {
		t.Fatalf("expected 1 backpressure event recorded, got %d", got)
	}
}

type stubMetricsRecorder struct {
	retries      atomic.Int64
	lastAttempt  atomic.Int64
	backpressure atomic.Int64
}

func (s *stubMetricsRecorder) OnEventCreated()                   {}
func (s *stubMetricsRecorder) OnEventFinished()                  {}
func (s *stubMetricsRecorder) OnEventEmitted(bool)               {}
func (s *stubMetricsRecorder) OnEventDropped(string)             {}
func (s *stubMetricsRecorder) ObserveEmitDuration(time.Duration) {}
func (s *stubMetricsRecorder) SetBufferSize(int)                 {}
func (s *stubMetricsRecorder) OnRetry(attempt int) {
	s.retries.Add(1)
	s.lastAttempt.Store(int64(attempt))
}
func (s *stubMetricsRecorder) OnBackpressure() {
	s.backpressure.Add(1)
}

func TestHTTPTransport_NonRetryableError_NoRetries(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			attempts.Add(1)
			// A permanent failure. http.Client.Do wraps this in a *url.Error
			// whose Timeout() is false, so isRetryableError classifies it as
			// non-retryable and the transport must fail fast.
			return nil, errors.New("connection refused")
		}),
	}
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 10 * time.Millisecond,
		Client:     client,
	})

	req, err := http.NewRequest(http.MethodPost, "https://example.com", nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err == nil {
		t.Fatal("expected error for non-retryable failure")
	}
	if resp != nil {
		t.Fatalf("expected nil response for transport error, got %v", resp)
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("expected underlying error in message, got %v", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("expected exactly 1 attempt for non-retryable error, got %d", got)
	}
}

func TestHTTPTransport_RetryableError_StillRetries(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			n := attempts.Add(1)
			if n < 3 {
				// A net.Error with Timeout()==true is retryable even after
				// http.Client.Do wraps it in a *url.Error.
				return nil, &timeoutError{}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"status":"ok"}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	transport := NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 3,
		MaxBackoff: 10 * time.Millisecond,
		Client:     client,
	})

	req, err := http.NewRequest(http.MethodPost, "https://example.com", nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}

	resp, err := transport.Do(context.Background(), req)
	if err != nil {
		t.Fatalf("expected success after retrying timeout errors, got %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}
	if got := attempts.Load(); got != 3 {
		t.Errorf("expected 3 attempts for retryable error, got %d", got)
	}
}

func TestHTTPTransport_TimeoutErrors_RetryThroughHTTPClient(t *testing.T) {
	testCases := []struct {
		name    string
		wrapErr func(error) error
	}{
		{name: "direct", wrapErr: func(err error) error { return err }},
		{name: "fmt wrapped", wrapErr: func(err error) error { return fmt.Errorf("dial context: %w", err) }},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			client := &http.Client{
				Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					if attempts.Add(1) == 1 {
						return nil, tc.wrapErr(&timeoutError{})
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(strings.NewReader(`{"status":"ok"}`)),
						Header:     make(http.Header),
						Request:    req,
					}, nil
				}),
			}
			transport := NewHTTPTransport(HTTPTransportConfig{
				MaxRetries: 1,
				MaxBackoff: time.Millisecond,
				Client:     client,
			})
			req, err := http.NewRequest(http.MethodGet, "http://local-fake.invalid", nil)
			if err != nil {
				t.Fatalf("create request: %v", err)
			}

			resp, err := transport.Do(context.Background(), req)
			if err != nil {
				t.Fatalf("expected success after retrying timeout, got %v", err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
			}
			if got := attempts.Load(); got != 2 {
				t.Fatalf("round trips = %d, want 2", got)
			}
		})
	}
}

func TestHTTPTransport_IsRetryableError(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{})

	testCases := []struct {
		name      string
		err       error
		retryable bool
	}{
		{
			name:      "timeout error",
			err:       &timeoutError{},
			retryable: true,
		},
		{
			name:      "temporary error",
			err:       &temporaryError{},
			retryable: false,
		},
		{
			name:      "wrapped timeout error",
			err:       fmt.Errorf("dial: %w", &timeoutError{}),
			retryable: true,
		},
		{
			name:      "multiply wrapped timeout error",
			err:       fmt.Errorf("request failed: %w", fmt.Errorf("dial: %w", &timeoutError{})),
			retryable: true,
		},
		{
			name:      "wrapped non-timeout network error",
			err:       fmt.Errorf("dial: %w", &temporaryError{}),
			retryable: false,
		},
		{
			name:      "generic error",
			err:       errors.New("generic error"),
			retryable: false,
		},
		{
			name:      "nil error",
			err:       nil,
			retryable: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := transport.isRetryableError(tc.err)
			if result != tc.retryable {
				t.Errorf("expected retryable=%v, got %v", tc.retryable, result)
			}
		})
	}
}

func TestHTTPTransport_IsRetryableStatus(t *testing.T) {
	transport := NewHTTPTransport(HTTPTransportConfig{})

	testCases := []struct {
		status    int
		retryable bool
	}{
		{http.StatusOK, false},
		{http.StatusBadRequest, false},
		{http.StatusUnauthorized, false},
		{http.StatusForbidden, false},
		{http.StatusNotFound, false},
		{http.StatusTooManyRequests, true},
		{http.StatusInternalServerError, false},
		{http.StatusServiceUnavailable, true},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("status_%d", tc.status), func(t *testing.T) {
			result := transport.isRetryableStatus(tc.status)
			if result != tc.retryable {
				t.Errorf("status %d: expected retryable=%v, got %v", tc.status, tc.retryable, result)
			}
		})
	}
}

// Mock error types for testing
type timeoutError struct{}

func (e *timeoutError) Error() string   { return "timeout" }
func (e *timeoutError) Timeout() bool   { return true }
func (e *timeoutError) Temporary() bool { return false }

type temporaryError struct{}

func (e *temporaryError) Error() string   { return "temporary" }
func (e *temporaryError) Timeout() bool   { return false }
func (e *temporaryError) Temporary() bool { return true }

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}
