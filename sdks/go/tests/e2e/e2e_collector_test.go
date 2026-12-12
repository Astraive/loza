package e2e

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	loza "github.com/astraive/loza/sdks/go"
)

const defaultCollectorURL = "http://127.0.0.1:9308"

// collectorRequestTimeout bounds every HTTP probe made against the collector
// so a stalled or unresponsive collector fails the E2E test instead of hanging
// indefinitely. A variable so the regression test can shorten it.
var collectorRequestTimeout = 10 * time.Second

// collectorHTTPClient returns a client with a finite timeout for collector
// probes. Go's default client has a zero timeout, which can hang the suite.
func collectorHTTPClient() *http.Client {
	return &http.Client{Timeout: collectorRequestTimeout}
}

// fataler is the subset of testing.TB used by readResponseBody. Keeping it as
// an interface lets the read-error handling be unit tested without a live
// collector.
type fataler interface {
	Helper()
	Fatalf(format string, args ...any)
}

// readResponseBody reads the entire response body and fails the test when the
// read itself fails, so callers never act on a possibly truncated body.
func readResponseBody(t fataler, r io.Reader) []byte {
	t.Helper()
	body, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return body
}

func collectorURL() string {
	if value := strings.TrimRight(os.Getenv("LOZA_TEST_COLLECTOR_URL"), "/"); value != "" {
		return value
	}
	return defaultCollectorURL
}

func ingestAPIKey() string {
	return os.Getenv("LOZA_API_KEY")
}

func adminAPIKey() string {
	return os.Getenv("LOZA_TEST_COLLECTOR_ADMIN_KEY")
}

// newTestClient creates a SDK Logger that auto-installs HTTPBatchSink
// when CollectorURL is set — this is the production path.
func newTestClient(t *testing.T, opts ...loza.ConfigOption) *loza.Logger {
	t.Helper()
	cfg := loza.Config{
		Service:      "e2e-test",
		CollectorURL: collectorURL(),
		APIKey:       ingestAPIKey(),
	}.WithInsecure(true)
	for _, opt := range opts {
		cfg = opt(cfg)
	}
	l, err := loza.NewClient(cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() { l.Shutdown(context.Background()) })
	return l
}

func TestE2E_HTTPBatchSink_BasicEvent(t *testing.T) {
	recorder := newCollectorAckRecorder(t)
	l := newTestClient(t, loza.WithCollectorURL(recorder.endpoint))

	ctx := l.StartEvent(context.Background(), loza.Params{Event: "e2e.batch.basic"})
	eventID := loza.EventID(ctx)
	if err := l.Set(ctx, loza.String("test_id", "batch-001")); err != nil {
		t.Fatalf("set test_id: %v", err)
	}
	if err := l.Set(ctx, loza.String("env", "e2e")); err != nil {
		t.Fatalf("set env: %v", err)
	}
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("emit: %v", err)
	}
	if err := l.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	recorder.waitForAcceptedEvents(t, []string{eventID})
	t.Logf("Collector accepted event %s", eventID)
}

func TestE2E_HTTPBatchSink_WithRedaction(t *testing.T) {
	recorder := newCollectorAckRecorder(t)
	l := newTestClient(t,
		loza.WithCollectorURL(recorder.endpoint),
		loza.WithRedactor(loza.DefaultRedactor()),
	)

	ctx := l.StartEvent(context.Background(), loza.Params{Event: "e2e.batch.redaction"})
	eventID := loza.EventID(ctx)
	if err := l.Set(ctx, loza.String("password", "supersecret")); err != nil {
		t.Fatalf("set password: %v", err)
	}
	if err := l.Set(ctx, loza.String("user_input", "normal value")); err != nil {
		t.Fatalf("set user_input: %v", err)
	}
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("emit: %v", err)
	}
	if err := l.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	recorder.waitForAcceptedEvents(t, []string{eventID})
	t.Logf("Collector accepted redacted event %s", eventID)
}

func TestE2E_HTTPBatchSink_AsyncBatch(t *testing.T) {
	recorder := newCollectorAckRecorder(t)
	l := newTestClient(t,
		loza.WithCollectorURL(recorder.endpoint),
		loza.WithAsync(true),
		loza.WithWorkers(2),
	)

	ctx := context.Background()
	eventIDs := make([]string, 0, 10)
	for i := range 10 {
		eventCtx := l.StartEvent(ctx, loza.Params{Event: "e2e.batch.async"})
		eventIDs = append(eventIDs, loza.EventID(eventCtx))
		if err := l.Set(eventCtx, loza.Int("seq", i)); err != nil {
			t.Fatalf("set seq %d: %v", i, err)
		}
		if err := l.Finish(eventCtx, "success"); err != nil {
			t.Fatalf("finish %d: %v", i, err)
		}
		if err := l.Emit(eventCtx); err != nil {
			t.Fatalf("emit %d: %v", i, err)
		}
	}

	if err := l.Flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	recorder.waitForAcceptedEvents(t, eventIDs)
	t.Logf("Collector accepted %d batch events", len(eventIDs))
}

func TestE2E_HTTPBatchSink_VersionCheck(t *testing.T) {
	_ = newTestClient(t)

	version, err := fetchCollectorVersion(t, collectorHTTPClient(), collectorURL())
	if err != nil {
		t.Fatalf("version: %v", err)
	}
	t.Logf("Collector version: %+v", version)

	if _, ok := version["ingest_api_version"]; !ok {
		t.Fatal("expected ingest_api_version in version response")
	}
}

// fetchCollectorVersion performs the /version probe with the supplied client
// so the request's timeout behavior can be exercised in isolation.
func fetchCollectorVersion(t fataler, client *http.Client, baseURL string) (map[string]any, error) {
	resp, err := client.Get(baseURL + "/version")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body := readResponseBody(t, resp.Body)
	var version map[string]any
	if err := json.Unmarshal(body, &version); err != nil {
		return nil, err
	}
	return version, nil
}

func TestE2E_HTTPBatchSink_MultipleFlushes(t *testing.T) {
	recorder := newCollectorAckRecorder(t)
	l := newTestClient(t, loza.WithCollectorURL(recorder.endpoint))

	ctx := context.Background()
	for batch := range 3 {
		eventIDs := make([]string, 0, 5)
		for i := range 5 {
			eventCtx := l.StartEvent(ctx, loza.Params{Event: "e2e.batch.multi"})
			eventIDs = append(eventIDs, loza.EventID(eventCtx))
			if err := l.Set(eventCtx, loza.Int("batch", batch)); err != nil {
				t.Fatalf("set batch=%d: %v", batch, err)
			}
			if err := l.Set(eventCtx, loza.Int("seq", i)); err != nil {
				t.Fatalf("set seq batch=%d: %v", batch, err)
			}
			if err := l.Finish(eventCtx, "success"); err != nil {
				t.Fatalf("finish batch=%d seq=%d: %v", batch, i, err)
			}
			if err := l.Emit(eventCtx); err != nil {
				t.Fatalf("emit batch=%d seq=%d: %v", batch, i, err)
			}
		}
		if err := l.Flush(ctx); err != nil {
			t.Fatalf("flush batch %d: %v", batch, err)
		}
		recorder.waitForAcceptedEvents(t, eventIDs)
		t.Logf("Collector accepted batch %d (%d events)", batch+1, len(eventIDs))
	}
}

func getCollectorStatus(t *testing.T) []byte {
	t.Helper()
	body, err := fetchCollectorStatus(t, collectorHTTPClient(), collectorURL(), adminAPIKey())
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	return body
}

type collectorAckRecorder struct {
	endpoint string
	mu       sync.Mutex
	acks     []recordedCollectorAck
}

type recordedCollectorAck struct {
	expected []string
	acks     []collectorEventAck
}

type collectorEventAck struct {
	Index   int    `json:"index"`
	EventID string `json:"event_id"`
	Status  string `json:"status"`
}

func newCollectorAckRecorder(t *testing.T) *collectorAckRecorder {
	t.Helper()
	target, err := url.Parse(collectorURL())
	if err != nil {
		t.Fatalf("parse collector URL: %v", err)
	}
	recorder := &collectorAckRecorder{}
	proxy := httputil.NewSingleHostReverseProxy(target)
	defaultDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		defaultDirector(req)
		var (
			ids []string
			err error
		)
		if req.Body == nil {
			err = fmt.Errorf("missing collector request body")
		} else {
			body, readErr := io.ReadAll(req.Body)
			_ = req.Body.Close()
			if readErr != nil {
				err = fmt.Errorf("read collector request: %w", readErr)
			} else {
				req.Body = io.NopCloser(bytes.NewReader(body))
				req.ContentLength = int64(len(body))
				payload := body
				if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
					reader, gzipErr := gzip.NewReader(bytes.NewReader(body))
					if gzipErr != nil {
						err = fmt.Errorf("decode compressed collector request: %w", gzipErr)
					} else {
						payload, err = io.ReadAll(reader)
						_ = reader.Close()
						if err != nil {
							err = fmt.Errorf("read compressed collector request: %w", err)
						}
					}
				}
				if err == nil {
					ids, err = parseCollectorRequestIDs(payload)
				}
			}
		}
		ctx := context.WithValue(req.Context(), collectorExpectedIDsKey{}, collectorRequestIDs{ids: ids, err: err})
		*req = *req.WithContext(ctx)
	}
	proxy.ModifyResponse = func(resp *http.Response) error {
		if request, ok := resp.Request.Context().Value(collectorExpectedIDsKey{}).(collectorRequestIDs); !ok {
			return fmt.Errorf("missing submitted event IDs for collector response")
		} else if request.err != nil {
			return fmt.Errorf("decode submitted collector events: %w", request.err)
		}
		if resp.Body == nil {
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("read collector response: %w", err)
		}
		_ = resp.Body.Close()
		captureBody := body
		if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
			reader, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				return fmt.Errorf("decode compressed collector response: %w", err)
			}
			captureBody, err = io.ReadAll(reader)
			_ = reader.Close()
			if err != nil {
				return fmt.Errorf("read compressed collector response: %w", err)
			}
		}
		var result struct {
			Acks []collectorEventAck `json:"acks"`
		}
		if err := json.Unmarshal(captureBody, &result); err != nil {
			return fmt.Errorf("decode collector acknowledgements: %w", err)
		}
		expected := resp.Request.Context().Value(collectorExpectedIDsKey{}).(collectorRequestIDs).ids
		recorder.mu.Lock()
		recorder.acks = append(recorder.acks, recordedCollectorAck{expected: expected, acks: result.Acks})
		recorder.mu.Unlock()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		resp.Header.Set("Content-Length", fmt.Sprintf("%d", len(body)))
		return nil
	}
	server := httptest.NewServer(proxy)
	recorder.endpoint = server.URL
	t.Cleanup(server.Close)
	return recorder
}

type collectorExpectedIDsKey struct{}

type collectorRequestIDs struct {
	ids []string
	err error
}

func parseCollectorRequestIDs(body []byte) ([]string, error) {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, fmt.Errorf("empty collector request")
	}
	var events []struct {
		EventID string `json:"event_id"`
	}
	if body[0] == '[' {
		if err := json.Unmarshal(body, &events); err != nil {
			return nil, err
		}
	} else {
		var envelope struct {
			Events []struct {
				EventID string `json:"event_id"`
			} `json:"events"`
		}
		if body[0] == '{' && json.Unmarshal(body, &envelope) == nil && len(envelope.Events) > 0 {
			events = envelope.Events
		} else {
			decoder := json.NewDecoder(bytes.NewReader(body))
			for {
				var event struct {
					EventID string `json:"event_id"`
				}
				if err := decoder.Decode(&event); err != nil {
					if err == io.EOF {
						break
					}
					return nil, err
				}
				events = append(events, event)
			}
		}
	}
	if len(events) == 0 {
		return nil, fmt.Errorf("collector request contains no events")
	}
	ids := make([]string, len(events))
	for i, event := range events {
		if event.EventID == "" {
			return nil, fmt.Errorf("collector event %d has no event_id", i)
		}
		ids[i] = event.EventID
	}
	return ids, nil
}

func validateCollectorAcks(expected []string, acks []collectorEventAck) error {
	if len(acks) != len(expected) {
		return fmt.Errorf("got %d acknowledgements for %d submitted events", len(acks), len(expected))
	}
	for i, ack := range acks {
		if ack.Index != i {
			return fmt.Errorf("ack %d has index %d", i, ack.Index)
		}
		if ack.EventID != expected[i] {
			return fmt.Errorf("ack %d has event ID %q, want %q", i, ack.EventID, expected[i])
		}
		if ack.Status != "accepted" {
			return fmt.Errorf("ack %d for %q has status %q, want accepted", i, ack.EventID, ack.Status)
		}
	}
	return nil
}

func (recorder *collectorAckRecorder) waitForAcceptedEvents(t *testing.T, expected []string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		recorder.mu.Lock()
		records := append([]recordedCollectorAck(nil), recorder.acks...)
		recorder.mu.Unlock()
		expectedIDs := make(map[string]struct{}, len(expected))
		for _, id := range expected {
			expectedIDs[id] = struct{}{}
		}
		covered := make(map[string]bool, len(expected))
		var validationErr error
		for _, record := range records {
			relevant := false
			for _, id := range record.expected {
				if _, ok := expectedIDs[id]; ok {
					relevant = true
					break
				}
			}
			if !relevant {
				continue
			}
			if err := validateCollectorAcks(record.expected, record.acks); err != nil {
				validationErr = err
				continue
			}
			for _, id := range record.expected {
				if _, ok := expectedIDs[id]; !ok {
					validationErr = fmt.Errorf("unexpected acknowledged event %q", id)
					continue
				}
				if covered[id] {
					validationErr = fmt.Errorf("event %q was acknowledged more than once", id)
				}
				covered[id] = true
			}
		}
		allAccepted := validationErr == nil && len(covered) == len(expected)
		if allAccepted {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("collector did not acknowledge exactly the expected events with matching accepted index and ID")
}

func TestParseCollectorRequestIDs(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []string
		ok   bool
	}{
		{name: "multi-event NDJSON", body: "{\"event_id\":\"one\"}\n{\"event_id\":\"two\"}\n", want: []string{"one", "two"}, ok: true},
		{name: "JSON array", body: "[{\"event_id\":\"one\"},{\"event_id\":\"two\"}]", want: []string{"one", "two"}, ok: true},
		{name: "malformed NDJSON", body: "{\"event_id\":\"one\"}\nnot-json\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ids, err := parseCollectorRequestIDs([]byte(tt.body))
			if (err == nil) != tt.ok {
				t.Fatalf("parseCollectorRequestIDs() error = %v, want success %v", err, tt.ok)
			}
			if err == nil && strings.Join(ids, ",") != strings.Join(tt.want, ",") {
				t.Fatalf("parseCollectorRequestIDs() = %v, want %v", ids, tt.want)
			}
		})
	}
}

func TestValidateCollectorAcks(t *testing.T) {
	expected := []string{"first", "second"}
	valid := []collectorEventAck{
		{Index: 0, EventID: "first", Status: "accepted"},
		{Index: 1, EventID: "second", Status: "accepted"},
	}
	tests := []struct {
		name string
		acks []collectorEventAck
		ok   bool
	}{
		{name: "matching batch", acks: valid, ok: true},
		{name: "missing acknowledgement", acks: valid[:1]},
		{name: "duplicate acknowledgement", acks: []collectorEventAck{valid[0], valid[0]}},
		{name: "unexpected event", acks: []collectorEventAck{valid[0], {Index: 1, EventID: "other", Status: "accepted"}}},
		{name: "reordered acknowledgements", acks: []collectorEventAck{valid[1], valid[0]}},
		{name: "wrong index", acks: []collectorEventAck{{Index: 1, EventID: "first", Status: "accepted"}, valid[1]}},
		{name: "rejected status", acks: []collectorEventAck{valid[0], {Index: 1, EventID: "second", Status: "rejected"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCollectorAcks(expected, tt.acks)
			if (err == nil) != tt.ok {
				t.Fatalf("validateCollectorAcks() error = %v, want success %v", err, tt.ok)
			}
		})
	}
}

// fetchCollectorStatus performs the /status probe with the supplied client so
// the request's timeout behavior can be exercised in isolation.
func fetchCollectorStatus(t fataler, client *http.Client, baseURL, token string) ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, baseURL+"/status", nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body := readResponseBody(t, resp.Body)
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	return body, nil
}

// TestCollectorHTTPRequestsAreBounded is a regression test for the default
// client's zero timeout: a collector that accepts a connection but never
// answers must not hang the E2E suite forever.
func TestCollectorHTTPRequestsAreBounded(t *testing.T) {
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer stalled.Close()

	originalTimeout := collectorRequestTimeout
	collectorRequestTimeout = 100 * time.Millisecond
	defer func() { collectorRequestTimeout = originalTimeout }()

	client := collectorHTTPClient()
	if client.Timeout <= 0 {
		t.Fatalf("expected a finite client timeout, got %s", client.Timeout)
	}

	start := time.Now()
	if _, err := fetchCollectorVersion(t, client, stalled.URL); err == nil {
		t.Fatal("expected /version request against a stalled collector to fail")
	}
	if _, err := fetchCollectorStatus(t, client, stalled.URL, ""); err == nil {
		t.Fatal("expected /status request against a stalled collector to fail")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("stalled collector requests took %s; expected them to be bounded by the client timeout", elapsed)
	}
}

// recordingFataler captures Fatalf calls so readResponseBody can be exercised
// without a real *testing.T (which would abort the goroutine).
type recordingFataler struct {
	fatal   bool
	message string
}

func (r *recordingFataler) Helper() {}

func (r *recordingFataler) Fatalf(format string, args ...any) {
	r.fatal = true
	r.message = fmt.Sprintf(format, args...)
}

// errReadBody is the sentinel read error used by the regression tests.
var errReadBody = errors.New("simulated read failure")

// failingBodyReader yields a few bytes and then fails, mimicking a truncated
// response body where io.ReadAll surfaces an error alongside partial data.
type failingBodyReader struct {
	remaining int
}

func (r *failingBodyReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, errReadBody
	}
	if len(p) > r.remaining {
		p = p[:r.remaining]
	}
	for i := range p {
		p[i] = 'x'
	}
	r.remaining -= len(p)
	return len(p), nil
}

// Regression test for MASS-0524: a body read failure must be surfaced rather
// than silently discarded, so callers never act on a truncated body.
func TestReadResponseBody_SurfacesReadError(t *testing.T) {
	f := &recordingFataler{}
	got := readResponseBody(f, &failingBodyReader{remaining: 4})
	if !f.fatal {
		t.Fatal("expected the read failure to be reported via Fatalf")
	}
	if !strings.Contains(f.message, errReadBody.Error()) {
		t.Fatalf("expected read error in Fatalf message, got %q", f.message)
	}
	if string(got) != "xxxx" {
		t.Fatalf("expected the bytes read before the failure, got %q", got)
	}
}

func TestReadResponseBody_Success(t *testing.T) {
	f := &recordingFataler{}
	got := readResponseBody(f, strings.NewReader("ok"))
	if f.fatal {
		t.Fatalf("unexpected Fatalf: %s", f.message)
	}
	if string(got) != "ok" {
		t.Fatalf("got %q, want %q", got, "ok")
	}
}
