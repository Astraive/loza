package core

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRotatingFileSinkRotateIncludesReopenError(t *testing.T) {
	dir := t.TempDir()
	existingPath := filepath.Join(dir, "existing.log")
	f, err := os.OpenFile(existingPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open test file: %v", err)
	}

	s := &rotatingFileSink{
		cfg: RotatingFileConfig{
			Path: filepath.Join(dir, "missing", "current.log"),
		},
		f: f,
	}

	err = s.rotate()
	if err == nil {
		t.Fatalf("expected rotate error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "rotate") {
		t.Fatalf("expected rotate error context, got %q", msg)
	}
	if !strings.Contains(msg, "reopen") {
		t.Fatalf("expected reopen error context, got %q", msg)
	}
}

func TestRotatingFileSinkRotationsWithinSameSecondDoNotOverwrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")

	s, err := RotatingFileSink(RotatingFileConfig{
		Path:     path,
		MaxBytes: 1024 * 1024,
		MaxAge:   time.Hour,
	})
	if err != nil {
		t.Fatalf("RotatingFileSink() error = %v", err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	rs := s.(*rotatingFileSink)
	writes := []string{"first\n", "second\n", "third\n"}
	for _, content := range writes {
		if _, err := rs.f.WriteString(content); err != nil {
			t.Fatalf("write %q: %v", content, err)
		}
		// Consecutive rotations land in the same second; each must produce a
		// distinct rotated file rather than overwriting the previous one.
		if err := rs.rotate(); err != nil {
			t.Fatalf("rotate() error = %v", err)
		}
	}

	matches, err := filepath.Glob(filepath.Join(dir, "app.log*"))
	if err != nil {
		t.Fatalf("glob rotated files: %v", err)
	}
	if len(matches) < len(writes) {
		t.Fatalf("expected at least %d distinct log files, got %d: %v", len(writes), len(matches), matches)
	}

	contents := make(map[string]string, len(matches))
	for _, match := range matches {
		data, err := os.ReadFile(match)
		if err != nil {
			t.Fatalf("read %q: %v", match, err)
		}
		contents[match] = string(data)
	}
	for _, want := range writes {
		found := 0
		for _, data := range contents {
			found += strings.Count(data, want)
		}
		if found != 1 {
			t.Fatalf("content %q found %d times across %v; log data was lost or duplicated", want, found, contents)
		}
	}
}

func TestCollectorSink_RetriesRetryableResponse(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"errors":[{"code":"rate_limited","message":"retry","retryable":true}]}`))
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	}))
	defer srv.Close()

	sink, err := CollectorSink(CollectorSinkConfig{
		Endpoint:          srv.URL,
		MaxRetries:        2,
		MaxBackoff:        100 * time.Millisecond,
		Timeout:           2 * time.Second,
		ConnectionTimeout: 2 * time.Second,
		Service:           "svc",
	})
	if err != nil {
		t.Fatalf("CollectorSink() error = %v", err)
	}

	ev := &Event{Service: "svc", Event: "test.event"}
	encoded := []byte(`{"event_id":"evt_1","event":"test.event","service":"svc"}`)
	if err := sink.WriteEvent(context.Background(), encoded, ev); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}
	if attempts.Load() < 2 {
		t.Fatalf("expected retry to happen, attempts=%d", attempts.Load())
	}
}

func TestCollectorSink_UsesCustomClientWithRetries(t *testing.T) {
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
				StatusCode: http.StatusAccepted,
				Body:       io.NopCloser(strings.NewReader(`{"status":"accepted"}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}

	sink, err := CollectorSink(CollectorSinkConfig{
		Endpoint:          "https://collector.example",
		Client:            client,
		MaxRetries:        1,
		MaxBackoff:        10 * time.Millisecond,
		Timeout:           2 * time.Second,
		ConnectionTimeout: 2 * time.Second,
		Service:           "svc",
	})
	if err != nil {
		t.Fatalf("CollectorSink() error = %v", err)
	}

	ev := &Event{Service: "svc", Event: "test.event"}
	encoded := []byte(`{"event_id":"evt_1","event":"test.event","service":"svc"}`)
	if err := sink.WriteEvent(context.Background(), encoded, ev); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected custom client retries, attempts=%d", attempts.Load())
	}
}

func TestCollectorSink_FailsOnPartialInvalidBatch(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = w.Write([]byte(`{"status":"partial","accepted":1,"invalid":1,"acks":[{"status":"accepted","reason":"accepted"},{"status":"invalid","reason":"schema_invalid","message":"schema validation failed"}]}`))
	}))
	defer srv.Close()

	sink, err := CollectorSink(CollectorSinkConfig{
		Endpoint:          srv.URL,
		MaxRetries:        0,
		MaxBackoff:        10 * time.Millisecond,
		Timeout:           2 * time.Second,
		ConnectionTimeout: 2 * time.Second,
		Service:           "svc",
	})
	if err != nil {
		t.Fatalf("CollectorSink() error = %v", err)
	}

	ev := &Event{Service: "svc", Event: "test.event"}
	encoded := []byte(`{"event_id":"evt_1","event":"test.event","service":"svc"}`)
	err = sink.WriteEvent(context.Background(), encoded, ev)
	if err == nil {
		t.Fatalf("expected partial invalid batch to fail")
	}
	if !strings.Contains(err.Error(), "schema validation failed") {
		t.Fatalf("expected schema failure in error, got %v", err)
	}
}

func TestCollectorSink_CompressesRequestBodyWhenEnabled(t *testing.T) {
	var contentEncoding string
	var rawBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentEncoding = r.Header.Get("Content-Encoding")
		var err error
		rawBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	}))
	defer srv.Close()

	sink, err := CollectorSink(CollectorSinkConfig{
		Endpoint:          srv.URL,
		MaxRetries:        0,
		MaxBackoff:        10 * time.Millisecond,
		Timeout:           2 * time.Second,
		ConnectionTimeout: 2 * time.Second,
		Service:           "svc",
		EnableCompression: true,
	})
	if err != nil {
		t.Fatalf("CollectorSink() error = %v", err)
	}

	ev := &Event{Service: "svc", Event: "test.event"}
	encoded := []byte(`{"event_id":"evt_1","event":"test.event","service":"svc"}`)
	if err := sink.WriteEvent(context.Background(), encoded, ev); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}

	if contentEncoding != "gzip" {
		t.Fatalf("expected gzip content-encoding, got %q", contentEncoding)
	}
	reader, err := gzip.NewReader(bytes.NewReader(rawBody))
	if err != nil {
		t.Fatalf("NewReader() error = %v", err)
	}
	decompressed, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll() error = %v", err)
	}
	if !bytes.Contains(decompressed, []byte(`"events"`)) {
		t.Fatalf("expected compressed collector envelope, got %s", string(decompressed))
	}
}

func TestHTTPBatchSink_BasicAuthAndSafeEndpoint(t *testing.T) {
	var gotUser, gotPassword string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUser, gotPassword, _ = r.BasicAuth()
		if strings.Contains(r.URL.String(), "dsn-secret") {
			t.Errorf("request URL contains credential material: %q", r.URL.String())
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	endpoint := srv.URL + "/events"
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      endpoint,
		BasicUsername: "dsn-user",
		BasicPassword: "dsn-secret",
		Insecure:      true,
		BatchSize:     1,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink() error = %v", err)
	}
	defer sink.Close(context.Background())
	if err := sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}
	if gotUser != "dsn-user" || gotPassword != "dsn-secret" {
		t.Fatalf("BasicAuth = %q/%q, want DSN credentials", gotUser, gotPassword)
	}
}

func TestHTTPBatchSink_PublicBasicAuthUsesEmptyPassword(t *testing.T) {
	const capability = "lz_pub_6DJvd3D0izOaQx3n5BhKqN"
	var gotUser, gotPassword, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUser, gotPassword, _ = r.BasicAuth()
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      srv.URL + "/collectors/public-collector/events",
		BasicUsername: capability,
		BasicPassword: "",
		Insecure:      true,
		BatchSize:     1,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink() error = %v", err)
	}
	defer sink.Close(context.Background())
	if err := sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}
	if gotUser != capability || gotPassword != "" {
		t.Fatalf("BasicAuth = %q/%q, want public capability with empty password", gotUser, gotPassword)
	}
	if gotPath != "/collectors/public-collector/events" {
		t.Fatalf("request path = %q, want collector-scoped events route", gotPath)
	}
}

func TestHTTPBatchSink_PreservesCaseInsensitiveAuthorizationHeader(t *testing.T) {
	var gotAuthorization string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthorization = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      srv.URL + "/events",
		Headers:       map[string]string{"authorization": "Bearer existing"},
		BasicUsername: "dsn-user",
		BasicPassword: "dsn-secret",
		Insecure:      true,
		BatchSize:     1,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink() error = %v", err)
	}
	defer sink.Close(context.Background())
	if err := sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}
	if gotAuthorization != "Bearer existing" {
		t.Fatalf("Authorization = %q, want existing Bearer header", gotAuthorization)
	}
}

func TestCollectorClient_RejectsRemotePlaintextBasicAuth(t *testing.T) {
	client := NewCollectorClient(CollectorClientConfig{
		Endpoint:      "http://collector.example.com",
		BasicUsername: "dsn-user",
		BasicPassword: "dsn-secret",
	})
	_, err := client.Ingest(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "require TLS") {
		t.Fatalf("Ingest() error = %v, want plaintext Basic-auth rejection", err)
	}
}

func TestHTTPBatchSinkRetainsFailedBatchAheadOfNewEvents(t *testing.T) {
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

	got, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:           server.URL,
		Insecure:           true,
		BatchSize:          1,
		FlushInterval:      time.Hour,
		DisableCompression: true,
		NDJSON:             true,
		DisableRetries:     true,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink: %v", err)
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

func TestHTTPBatchSink_SurfacesCollectorResponseFailures(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string
		wantErr    string
	}{
		{
			name:       "multi-status with invalid ack",
			statusCode: http.StatusMultiStatus,
			body:       `{"status":"partial","accepted":1,"invalid":1,"acks":[{"status":"accepted","reason":"accepted"},{"status":"invalid","reason":"schema_invalid","message":"schema validation failed"}]}`,
			wantErr:    "schema validation failed",
		},
		{
			name:       "ok status with rejected ack",
			statusCode: http.StatusOK,
			body:       `{"status":"rejected","rejected":1,"acks":[{"status":"rejected","reason":"policy","message":"event rejected by collector"}]}`,
			wantErr:    "event rejected by collector",
		},
		{
			name:       "ok status with retryable error",
			statusCode: http.StatusOK,
			body:       `{"errors":[{"code":"rate_limited","message":"slow down","retryable":true}]}`,
			wantErr:    "slow down",
		},
		{
			name:       "quarantined ack matches indexed error without ack index",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"event_id":"event-zero","code":"validation_failed","retryable":false}],"acks":[{"event_id":"event-zero","status":"quarantined","retryable":false}]}`,
		},
		{
			name:       "quarantined ack does not hide unmatched error",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"code":"validation_failed","message":"event invalid","retryable":false}],"acks":[{"index":1,"status":"quarantined","retryable":false}]}`,
			wantErr:    "event invalid",
		},
		{
			name:       "quarantined ack with conflicting event id does not hide error",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"event_id":"error-event","code":"validation_failed","message":"event invalid","retryable":false}],"acks":[{"index":0,"event_id":"ack-event","status":"quarantined","retryable":false}]}`,
			wantErr:    "event invalid",
		},
		{
			name:       "accepted ack does not prevent quarantine error correlation",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","accepted":1,"quarantined":1,"errors":[{"index":1,"code":"validation_failed","retryable":false}],"acks":[{"index":0,"status":"accepted"},{"index":1,"status":"quarantined","retryable":false}]}`,
		},
		{
			name:       "unmatched permanent error is not masked by accepted aggregate counts",
			statusCode: http.StatusOK,
			body:       `{"status":"accepted","accepted":1,"quarantined":1,"errors":[{"index":1,"code":"validation_failed","message":"second event invalid","retryable":false}],"acks":[{"index":0,"status":"quarantined","retryable":false}]}`,
			wantErr:    "second event invalid",
		},
		{
			name:       "quarantined ack does not hide invalid ack without aggregate count",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","accepted":1,"quarantined":1,"errors":[{"index":1,"code":"validation_failed","message":"quarantine detail","retryable":false}],"acks":[{"index":0,"status":"accepted"},{"index":1,"status":"quarantined","retryable":false},{"index":2,"status":"invalid","message":"unaccounted invalid","retryable":false}]}`,
			wantErr:    "unaccounted invalid",
		},
		{
			name:       "quarantined ack does not hide rejected ack without aggregate count",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","accepted":1,"quarantined":1,"errors":[{"index":1,"code":"validation_failed","message":"quarantine detail","retryable":false}],"acks":[{"index":0,"status":"accepted"},{"index":1,"status":"quarantined","retryable":false},{"index":2,"status":"rejected","message":"unaccounted rejection","retryable":false}]}`,
			wantErr:    "unaccounted rejection",
		},
		{
			name:       "one quarantined ack cannot account for multiple errors",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"event_id":"duplicate-event","code":"validation_failed","message":"first invalid","retryable":false},{"index":1,"event_id":"duplicate-event","code":"validation_failed","message":"second invalid","retryable":false}],"acks":[{"index":0,"event_id":"duplicate-event","status":"quarantined","retryable":false}]}`,
			wantErr:    "second invalid",
		},
		{
			name:       "quarantine count limits matched quarantined acks",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"code":"validation_failed","message":"first invalid","retryable":false},{"index":1,"code":"validation_failed","message":"second invalid","retryable":false}],"acks":[{"index":0,"status":"quarantined","retryable":false},{"index":1,"status":"quarantined","retryable":false}]}`,
			wantErr:    "first invalid",
		},
		{
			name:       "one quarantined event accounts for multiple indexed errors",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"event_id":"same-event","code":"validation_failed","message":"first issue","retryable":false},{"index":0,"event_id":"same-event","code":"validation_failed","message":"second issue","retryable":false}],"acks":[{"index":0,"event_id":"same-event","status":"quarantined","retryable":false},{"index":0,"event_id":"same-event","status":"quarantined","retryable":false}]}`,
		},
		{
			name:       "unindexed quarantined ack covers multiple errors at its event index",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"event_id":"event-zero","code":"validation_failed","message":"first issue","retryable":false},{"index":0,"event_id":"event-zero","code":"validation_failed","message":"second issue","retryable":false}],"acks":[{"event_id":"event-zero","status":"quarantined","retryable":false}]}`,
		},
		{
			name:       "event id cannot override conflicting indexes",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":0,"event_id":"same-event","code":"validation_failed","message":"index zero error","retryable":false}],"acks":[{"index":1,"event_id":"same-event","status":"quarantined","retryable":false}]}`,
			wantErr:    "index zero error",
		},
		{
			name:       "indexed quarantined ack cannot hide unidentified error by position",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"code":"validation_failed","message":"unidentified error","retryable":false}],"acks":[{"index":0,"status":"quarantined","retryable":false}]}`,
			wantErr:    "unidentified error",
		},
		{
			name:       "indexless ack order cannot match sparse indexed error",
			statusCode: http.StatusOK,
			body:       `{"status":"partial","quarantined":1,"errors":[{"index":1,"code":"validation_failed","message":"indexed failure","retryable":false}],"acks":[{"index":0,"status":"accepted"},{"status":"quarantined","retryable":false}]}`,
			wantErr:    "indexed failure",
		},
		{
			name:       "quarantined error does not suppress rejected top-level status",
			statusCode: http.StatusOK,
			body:       `{"status":"rejected","quarantined":1,"errors":[{"index":0,"code":"validation_failed","message":"quarantine detail","retryable":false}],"acks":[{"index":0,"status":"quarantined","retryable":false}]}`,
			wantErr:    "quarantine detail",
		},
		{
			name:       "quarantined error does not suppress invalid top-level status",
			statusCode: http.StatusOK,
			body:       `{"status":"invalid","quarantined":1,"errors":[{"index":0,"code":"validation_failed","message":"quarantine detail","retryable":false}],"acks":[{"index":0,"status":"quarantined","retryable":false}]}`,
			wantErr:    "quarantine detail",
		},
		{
			name:       "accepted response",
			statusCode: http.StatusOK,
			body:       `{"status":"accepted","accepted":1}`,
		},
		{
			name:       "empty object response",
			statusCode: http.StatusOK,
			body:       `{}`,
		},
		{
			name:       "empty body response remains accepted",
			statusCode: http.StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
				Endpoint:      srv.URL,
				Insecure:      true,
				BatchSize:     1,
				FlushInterval: time.Hour,
			})
			if err != nil {
				t.Fatalf("HTTPBatchSink() error = %v", err)
			}
			defer sink.Close(context.Background())

			err = sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("WriteEvent() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("WriteEvent() error = nil, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("WriteEvent() error = %q, want containing %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestHTTPBatchSink_AcknowledgementParityAcrossClients(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string
		wantErr    string
	}{
		{
			name:       "207 invalid acknowledgement",
			statusCode: http.StatusMultiStatus,
			body:       `{"status":"partial","invalid":1,"acks":[{"status":"invalid","reason":"schema_invalid","message":"invalid event"}]}`,
			wantErr:    "invalid event",
		},
		{
			name:       "207 rejected acknowledgement",
			statusCode: http.StatusMultiStatus,
			body:       `{"status":"rejected","rejected":1,"acks":[{"status":"rejected","reason":"policy","message":"event rejected"}]}`,
			wantErr:    "event rejected",
		},
		{
			name:       "retryable acknowledgement",
			statusCode: http.StatusOK,
			body:       `{"errors":[{"code":"rate_limited","message":"slow down","retryable":true}]}`,
			wantErr:    "retryable error: slow down",
		},
		{
			name:       "malformed quarantined count",
			statusCode: http.StatusOK,
			body:       `{"status":"accepted","accepted":1,"quarantined":"1","errors":[{"index":0,"code":"validation_failed","message":"event invalid","retryable":false}],"acks":[{"index":0,"status":"quarantined","retryable":false}]}`,
			wantErr:    "malformed collector acknowledgement",
		},
		{
			name:       "malformed acknowledgement index",
			statusCode: http.StatusOK,
			body:       `{"status":"accepted","accepted":1,"quarantined":1,"errors":[{"index":0,"code":"validation_failed","message":"event invalid","retryable":false}],"acks":[{"index":"0","status":"quarantined","retryable":false}]}`,
			wantErr:    "malformed collector acknowledgement",
		},
		{
			name:       "null response with surrounding whitespace",
			statusCode: http.StatusOK,
			body:       " \n\t null \r\n ",
			wantErr:    "malformed collector acknowledgement",
		},
	}

	for _, tc := range tests {
		for _, useTransport := range []bool{false, true} {
			path := "client"
			if useTransport {
				path = "transport"
			}
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				client := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: tc.statusCode,
						Body:       io.NopCloser(strings.NewReader(tc.body)),
						Header:     make(http.Header),
						Request:    req,
					}, nil
				})}
				cfg := HTTPBatchSinkConfig{
					Endpoint:      "https://collector.example/ingest",
					BatchSize:     1,
					FlushInterval: time.Hour,
					Client:        client,
				}
				if useTransport {
					cfg.Transport = NewHTTPTransport(HTTPTransportConfig{Client: client, MaxRetries: 0})
				}
				sink, err := HTTPBatchSink(cfg)
				if err != nil {
					t.Fatalf("HTTPBatchSink() error = %v", err)
				}
				defer sink.Close(context.Background())

				err = sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("WriteEvent() error = %v, want error containing %q", err, tc.wantErr)
				}
			})
		}
	}
}

func TestNewClientBatchSinkChecksTransportAcknowledgements(t *testing.T) {
	logger, err := NewClient(Config{
		Service:       "test-service",
		CollectorURL:  "https://collector.example",
		BatchSize:     1,
		FlushInterval: time.Hour,
		MaxRetries:    0,
	})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	if len(logger.cfg.Sinks) != 1 {
		t.Fatalf("configured sinks = %d, want 1", len(logger.cfg.Sinks))
	}
	sink, ok := logger.cfg.Sinks[0].(*httpBatchSink)
	if !ok {
		t.Fatalf("configured sink has type %T, want *httpBatchSink", logger.cfg.Sinks[0])
	}
	if sink.cfg.Transport == nil {
		t.Fatal("NewClient() did not configure the batch sink transport")
	}
	sink.cfg.Transport = NewHTTPTransport(HTTPTransportConfig{
		MaxRetries: 0,
		Client: &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusMultiStatus,
				Body:       io.NopCloser(strings.NewReader(`{"status":"partial","invalid":1,"acks":[{"status":"invalid","reason":"schema_invalid","message":"invalid event"}]}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		})},
	})
	t.Cleanup(func() { _ = sink.Close(context.Background()) })

	err = sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil)
	if err == nil || !strings.Contains(err.Error(), "invalid event") {
		t.Fatalf("WriteEvent() error = %v, want collector acknowledgement failure", err)
	}
}

func TestHTTPBatchSink_OnErrorReceivesCollectorResponseFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = w.Write([]byte(`{"status":"partial","invalid":1,"acks":[{"status":"invalid","reason":"schema_invalid","message":"schema validation failed"}]}`))
	}))
	defer srv.Close()

	errCh := make(chan error, 1)
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      srv.URL,
		Insecure:      true,
		BatchSize:     10,
		FlushInterval: 20 * time.Millisecond,
		OnError: func(err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink() error = %v", err)
	}
	defer sink.Close(context.Background())

	if err := sink.WriteEvent(context.Background(), []byte(`{"event":"test"}`), nil); err != nil {
		t.Fatalf("WriteEvent() error = %v", err)
	}

	select {
	case got := <-errCh:
		if !strings.Contains(got.Error(), "schema validation failed") {
			t.Fatalf("OnError error = %q, want containing %q", got.Error(), "schema validation failed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnError was not called for the rejected batch")
	}
}

type contextCaptureRoundTripper struct {
	requestContexts chan context.Context
}

func (rt *contextCaptureRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	select {
	case rt.requestContexts <- req.Context():
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	<-req.Context().Done()
	return nil, req.Context().Err()
}

func TestHTTPBatchSink_WriteEventPropagatesContextCancellation(t *testing.T) {
	rt := &contextCaptureRoundTripper{requestContexts: make(chan context.Context, 1)}
	sink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      "http://collector.example.com/ingest",
		BatchSize:     1,
		FlushInterval: time.Hour,
		Client:        &http.Client{Transport: rt},
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer sink.Close(ctx) // canceled before Close runs, so any final flush is canceled
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sink.WriteEvent(ctx, []byte(`{"event":"test"}`), nil)
	}()

	var requestCtx context.Context
	select {
	case requestCtx = <-rt.requestContexts:
	case <-time.After(2 * time.Second):
		t.Fatal("batch request was never sent")
	}
	if requestCtx != ctx {
		t.Fatalf("batch request context = %v, want the caller's context", requestCtx)
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("WriteEvent() error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WriteEvent did not return after the caller context was canceled")
	}
}

func TestStandardSinks_RejectRemotePlaintextBasicAuthorizationHeader(t *testing.T) {
	for _, endpoint := range []string{
		"http://collector.example.com/events",
		"HTTP://collector.example.com/events",
	} {
		for _, insecure := range []bool{false, true} {
			if _, err := CollectorSink(CollectorSinkConfig{
				Endpoint: endpoint,
				Headers:  map[string]string{"Authorization": "Basic dXNlcjpwYXNz"},
				Insecure: insecure,
			}); err == nil || !strings.Contains(err.Error(), "require TLS") {
				t.Fatalf("CollectorSink(%q, insecure=%v) error = %v, want TLS rejection", endpoint, insecure, err)
			}

			if _, err := HTTPBatchSink(HTTPBatchSinkConfig{
				Endpoint: endpoint,
				Headers:  map[string]string{"authorization": "basic dXNlcjpwYXNz"},
				Insecure: insecure,
			}); err == nil || !strings.Contains(err.Error(), "require TLS") {
				t.Fatalf("HTTPBatchSink(%q, insecure=%v) error = %v, want TLS rejection", endpoint, insecure, err)
			}
		}
	}
}

func TestStandardSinks_AllowCredentialedLoopbackWithoutInsecure(t *testing.T) {
	for _, endpoint := range []string{
		"http://localhost:9308/events",
		"HTTP://LOCALHOST:9308/events",
		"http://127.0.0.1:9308/events",
		"http://[::1]:9308/events",
	} {
		cs, err := CollectorSink(CollectorSinkConfig{
			Endpoint: endpoint,
			Headers:  map[string]string{"Authorization": "Basic dXNlcjpwYXNz"},
			Insecure: false,
		})
		if err != nil {
			t.Fatalf("CollectorSink(%q) error = %v, want loopback allowed without Insecure", endpoint, err)
		}
		_ = cs.Close(context.Background())

		hs, err := HTTPBatchSink(HTTPBatchSinkConfig{
			Endpoint:      endpoint,
			BasicUsername: "dsn-user",
			BasicPassword: "dsn-secret",
			Insecure:      false,
			FlushInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("HTTPBatchSink(%q) error = %v, want loopback allowed without Insecure", endpoint, err)
		}
		_ = hs.Close(context.Background())
	}
}

func TestHTTPBatchSink_MethodDefaultsToPostAndSupportsCustomMethod(t *testing.T) {
	var mu sync.Mutex
	var methods []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		methods = append(methods, r.Method)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	defaultSink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      server.URL,
		BatchSize:     1,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink default method: %v", err)
	}
	if err := defaultSink.WriteEvent(context.Background(), []byte(`{"msg":"default"}`), nil); err != nil {
		t.Fatalf("WriteEvent default method: %v", err)
	}
	if err := defaultSink.Close(context.Background()); err != nil {
		t.Fatalf("Close default method: %v", err)
	}

	putSink, err := HTTPBatchSink(HTTPBatchSinkConfig{
		Endpoint:      server.URL,
		Method:        http.MethodPut,
		BatchSize:     1,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("HTTPBatchSink custom method: %v", err)
	}
	if err := putSink.WriteEvent(context.Background(), []byte(`{"msg":"put"}`), nil); err != nil {
		t.Fatalf("WriteEvent custom method: %v", err)
	}
	if err := putSink.Close(context.Background()); err != nil {
		t.Fatalf("Close custom method: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(methods) != 2 || methods[0] != http.MethodPost || methods[1] != http.MethodPut {
		t.Fatalf("methods = %v, want [%s %s]", methods, http.MethodPost, http.MethodPut)
	}
}
