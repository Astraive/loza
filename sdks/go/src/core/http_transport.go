package core

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"

	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

const maxHTTPTransportResponseBytes = 10 << 20

// HTTPTransport provides HTTP client with retry logic for event delivery.
type HTTPTransport struct {
	client     *http.Client
	maxRetries int
	baseDelay  time.Duration
	maxBackoff time.Duration
	metrics    MetricsRecorder
}

// HTTPTransportConfig configures the HTTP transport.
type HTTPTransportConfig struct {
	MaxRetries        int
	DisableRetries    bool
	BaseDelay         time.Duration
	MaxBackoff        time.Duration
	Timeout           time.Duration
	ConnectionTimeout time.Duration
	Client            *http.Client
	Metrics           MetricsRecorder
}

// NewHTTPTransport creates a new HTTP transport with retry logic.
func NewHTTPTransport(cfg HTTPTransportConfig) *HTTPTransport {
	// Apply defaults
	maxRetries := cfg.MaxRetries
	if cfg.DisableRetries || maxRetries < 0 {
		maxRetries = 0
	} else if maxRetries == 0 {
		maxRetries = speccontract.DefaultMaxRetries
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = time.Duration(speccontract.DefaultBaseDelayMS) * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = time.Duration(speccontract.DefaultMaxDelayMS) * time.Millisecond
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = time.Duration(speccontract.DefaultTimeoutMS) * time.Millisecond
	}
	if cfg.ConnectionTimeout <= 0 {
		cfg.ConnectionTimeout = cfg.Timeout
	}

	client := cfg.Client
	if client == nil {
		// Create HTTP client with custom transport for connection timeout.
		transport := &http.Transport{
			DialContext: (&net.Dialer{
				Timeout: cfg.ConnectionTimeout,
			}).DialContext,
			TLSHandshakeTimeout:   cfg.ConnectionTimeout,
			ResponseHeaderTimeout: cfg.Timeout,
			ExpectContinueTimeout: 1 * time.Second,
		}

		client = &http.Client{
			Timeout:   cfg.Timeout,
			Transport: transport,
		}
	}

	return &HTTPTransport{
		client:     client,
		maxRetries: maxRetries,
		baseDelay:  cfg.BaseDelay,
		maxBackoff: cfg.MaxBackoff,
		metrics:    cfg.Metrics,
	}
}

// HTTPResponse represents the response from an HTTP request.
type HTTPResponse struct {
	StatusCode int
	Body       []byte
	Headers    http.Header
}

// Do executes an HTTP request with retry logic.
// It implements exponential backoff with jitter and honors Retry-After headers.
func (t *HTTPTransport) Do(ctx context.Context, req *http.Request) (*HTTPResponse, error) {
	var lastErr error
	var bodyBytes []byte

	// Read and store the request body if present (for retries)
	if req.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to read request body: %w", err)
		}
		req.Body.Close()
	}

	for attempt := 0; attempt <= t.maxRetries; attempt++ {
		// Restore request body for retry
		if bodyBytes != nil {
			req.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		}

		// Execute request
		resp, err := t.client.Do(req.WithContext(ctx))
		if err != nil {
			lastErr = fmt.Errorf("request failed (attempt %d/%d): %w", attempt+1, t.maxRetries+1, err)

			// Only retry genuinely retryable errors, and only while attempts
			// remain. A non-retryable error (or an exhausted retry budget) must
			// not loop back immediately with zero delay.
			if !t.isRetryableError(err) || attempt >= t.maxRetries {
				break
			}

			if t.metrics != nil {
				t.metrics.OnRetry(attempt + 1)
			}
			backoff := t.calculateBackoff(attempt, 0)
			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return nil, fmt.Errorf("context cancelled during retry backoff: %w", ctx.Err())
			}
		}

		// Read response body
		respBody, err := readHTTPTransportResponse(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("failed to read response body: %w", err)
			continue
		}

		// Check if response indicates success
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if retryable, reason, retryAfterMS := retryableCollectorBody(respBody); retryable && attempt < t.maxRetries {
				retryAfter := t.retryAfterDuration(resp.Header, retryAfterMS)
				backoff := t.calculateBackoff(attempt, retryAfter)
				if t.metrics != nil {
					t.metrics.OnBackpressure()
					t.metrics.OnRetry(attempt + 1)
				}
				lastErr = fmt.Errorf("retryable collector ack %d (%s) (attempt %d/%d)", resp.StatusCode, reason, attempt+1, t.maxRetries+1)
				select {
				case <-time.After(backoff):
					continue
				case <-ctx.Done():
					return nil, fmt.Errorf("context cancelled during retry backoff: %w", ctx.Err())
				}
			}
			return &HTTPResponse{
				StatusCode: resp.StatusCode,
				Body:       respBody,
				Headers:    resp.Header,
			}, nil
		}

		// Handle retryable status codes (429, 503) or retryable collector body
		retryableBody, _, retryAfterMS := retryableCollectorBody(respBody)
		if (t.isRetryableStatus(resp.StatusCode) || retryableBody) && attempt < t.maxRetries {
			retryAfter := t.retryAfterDuration(resp.Header, retryAfterMS)
			backoff := t.calculateBackoff(attempt, retryAfter)
			if t.metrics != nil {
				t.metrics.OnBackpressure()
				t.metrics.OnRetry(attempt + 1)
			}

			lastErr = fmt.Errorf("retryable status %d (attempt %d/%d)", resp.StatusCode, attempt+1, t.maxRetries+1)

			select {
			case <-time.After(backoff):
				continue
			case <-ctx.Done():
				return nil, fmt.Errorf("context cancelled during retry backoff: %w", ctx.Err())
			}
		}

		// Non-retryable error or last attempt
		return &HTTPResponse{
			StatusCode: resp.StatusCode,
			Body:       respBody,
			Headers:    resp.Header,
		}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	// All retries exhausted
	if lastErr != nil {
		return nil, fmt.Errorf("all retries exhausted: %w", lastErr)
	}
	return nil, fmt.Errorf("all retries exhausted")
}

func readHTTPTransportResponse(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxHTTPTransportResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxHTTPTransportResponseBytes {
		return raw[:maxHTTPTransportResponseBytes], fmt.Errorf("response exceeds %d bytes", maxHTTPTransportResponseBytes)
	}
	return raw, nil
}

// isRetryableError determines if an error is retryable.
func (t *HTTPTransport) isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var unknownAuth x509.UnknownAuthorityError
	var hostErr x509.HostnameError
	var certInvalid x509.CertificateInvalidError
	if errors.As(err, &unknownAuth) || errors.As(err, &hostErr) || errors.As(err, &certInvalid) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	// Inspect each wrapper independently: net/http's url.Error implements
	// net.Error, but its Timeout result may not reflect a deeper wrapped
	// timeout error.
	for err != nil {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return true
		}
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			for _, cause := range joined.Unwrap() {
				if t.isRetryableError(cause) {
					return true
				}
			}
			return false
		}
		err = errors.Unwrap(err)
	}
	return false
}

func retryableCollectorBody(raw []byte) (bool, string, *int) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false, "", nil
	}
	parsed, err := speccontract.ParseCollectorResponse(trimmed)
	if err != nil {
		return false, "", nil
	}
	retryable, msg := parsed.RetryableError()
	return retryable, msg, parsed.RetryAfterMS
}

func (t *HTTPTransport) retryAfterDuration(headers http.Header, bodyRetryAfterMS *int) time.Duration {
	if bodyRetryAfterMS != nil {
		clampedMS := speccontract.ClampRetryDelayMS(*bodyRetryAfterMS, int(t.maxBackoff/time.Millisecond))
		return time.Duration(clampedMS) * time.Millisecond
	}
	return t.parseRetryAfter(headers)
}

// isRetryableStatus determines if an HTTP status code is retryable.
func (t *HTTPTransport) isRetryableStatus(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests || // 429
		statusCode == http.StatusServiceUnavailable // 503
}

// parseRetryAfter extracts the retry delay from Retry-After header.
// Returns the delay in milliseconds, or 0 if not present or invalid.
func (t *HTTPTransport) parseRetryAfter(headers http.Header) time.Duration {
	retryAfter := headers.Get("Retry-After")
	if retryAfter == "" {
		return 0
	}

	// Try parsing as seconds (integer)
	if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds > 0 {
		// Scaling seconds to nanoseconds can overflow int64 and wrap to a
		// negative delay, which calculateBackoff would silently ignore. Clamp
		// oversized values to maxBackoff instead of letting them wrap.
		maxSeconds := int64(math.MaxInt64) / int64(time.Second)
		if int64(seconds) > maxSeconds {
			return t.maxBackoff
		}
		delay := time.Duration(seconds) * time.Second
		if delay > t.maxBackoff {
			return t.maxBackoff
		}
		return delay
	}

	// Try parsing as HTTP date
	if t, err := http.ParseTime(retryAfter); err == nil {
		delay := time.Until(t)
		if delay > 0 {
			// HTTP-date Retry-After only has second precision. Round up so we do
			// not retry earlier than the server intended due to sub-second loss.
			return ((delay + time.Second - 1) / time.Second) * time.Second
		}
	}

	return 0
}

// calculateBackoff calculates the backoff duration with exponential backoff and jitter.
// If retryAfter is provided (from Retry-After header), it takes precedence.
func (t *HTTPTransport) calculateBackoff(attempt int, retryAfter time.Duration) time.Duration {
	// Honor Retry-After header if present
	if retryAfter > 0 {
		if retryAfter > t.maxBackoff {
			return t.maxBackoff
		}
		return retryAfter
	}

	// Exponential backoff: base_delay * 2^attempt
	baseDelay := t.baseDelay
	if baseDelay <= 0 {
		baseDelay = time.Duration(speccontract.DefaultBaseDelayMS) * time.Millisecond
	}
	exponentialDelay := float64(baseDelay) * math.Pow(2, float64(attempt))

	// Cap the exponential term before adding jitter. At high attempt counts
	// the float exceeds MaxInt64 and converting it directly to time.Duration
	// wraps negative, slipping past the maxBackoff guard and turning the
	// backoff into an immediate retry. Capping here also keeps math.Pow's
	// +Inf from producing NaN once jitter is applied.
	maxBackoffFloat := float64(t.maxBackoff)
	if exponentialDelay > maxBackoffFloat {
		exponentialDelay = maxBackoffFloat
	}

	// Add jitter (±25% of the delay)
	jitter := exponentialDelay * speccontract.BackoffJitterRatio * (rand.Float64()*2 - 1)
	delayFloat := exponentialDelay + jitter

	// Clamp to [0, maxBackoff] in float space before the duration conversion.
	if delayFloat > maxBackoffFloat {
		delayFloat = maxBackoffFloat
	}
	if delayFloat < 0 {
		delayFloat = 0
	}

	delay := time.Duration(delayFloat)
	if delay > t.maxBackoff {
		delay = t.maxBackoff
	}
	if delay < 0 {
		delay = 0
	}

	return delay
}

// Client returns the underlying HTTP client.
func (t *HTTPTransport) Client() *http.Client {
	return t.client
}

// MaxRetries returns the configured retry budget.
func (t *HTTPTransport) MaxRetries() int {
	return t.maxRetries
}

// BaseDelay returns the configured base backoff delay.
func (t *HTTPTransport) BaseDelay() time.Duration {
	return t.baseDelay
}

// MaxBackoff returns the configured maximum backoff delay.
func (t *HTTPTransport) MaxBackoff() time.Duration {
	return t.maxBackoff
}

// Timeout returns the configured HTTP request timeout.
func (t *HTTPTransport) Timeout() time.Duration {
	if t.client != nil && t.client.Timeout > 0 {
		return t.client.Timeout
	}
	return time.Duration(speccontract.DefaultTimeoutMS) * time.Millisecond
}
